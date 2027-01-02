"use strict";

const { createHash } = require("node:crypto");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { performance } = require("node:perf_hooks");
const { parseArgs } = require("node:util");
const { context } = require("../collector");
const { id: isId, render, validate, version: isVersion } = require("..");
const { Failure, run, workloads, sample, build } = require("./build");

const fetchSpec = { id: "fetch", metric: "build.fetch", scope: "workspace" };

function record(metadata, spec, samples, failure) {
  const release = spec.metric === "build.release";
  const compiling = release || spec.edit;
  return validate({
    ...metadata, invocation: `build.${spec.id}`, evidence: compiling ? `${spec.id}.html` : null,
    recipe: {
      ...metadata.recipe, name: "build", version: 1, profile: release ? "release" : spec.edit ? "dev" : spec.id,
      members: release && spec.scope !== "workspace" ? "collective-cli" : "default",
      features: spec.feature ?? "default",
    },
    environment: {
      ...metadata.environment, jobs: 4, test_threads: null,
      incremental: spec.edit ? "on" : release ? "off" : "default",
      target_origin: spec.edit ? "existing" : "empty",
      warmed_by: spec.edit ? `prime-${spec.edit.crate}` : null,
      fetch: compiling ? "offline" : metadata.environment.fetch,
    },
    outcome: {
      status: failure ? "failed" : "ok", exit_code: failure?.exit ?? 0, signal: null,
      diagnostic_only: Boolean(failure), phase: failure?.phase ?? null, failure_class: failure?.kind ?? null,
      failed_tests: [], failed_suites: [],
    },
    samples,
  });
}

function publish(out, document) {
  const file = path.join(out, "records", `${document.invocation}.json`);
  fs.writeFileSync(file, JSON.stringify(document), { flag: "wx", mode: 0o600 });
  const summary = render(document);
  console.log(summary);
  if (document.source === "actions") {
    fs.appendFileSync(process.env.GITHUB_STEP_SUMMARY, `\n\`\`\`text\n${summary}\n\`\`\`\n`);
  }
}

function prepare(trial, metadata) {
  const archive = path.join(trial.scratch, "source.tar");
  run("git", ["archive", "--format=tar", `--output=${archive}`, metadata.revision], { ...trial, cwd: process.cwd() });
  fs.mkdirSync(trial.cwd);
  run("tar", ["-xf", archive], trial);
  const source = (file) => fs.readFileSync(path.join(trial.cwd, file));
  const environment = metadata.environment;
  environment.lockfile = createHash("sha256").update(source("Cargo.lock")).digest("hex");
  const pin = /^channel\s*=\s*"(\d+\.\d+\.\d+)"/m.exec(source("rust-toolchain.toml"))?.[1];
  const rust = run("rustc", ["-vV"], trial).stdout;
  const rustc = /^release: (\S+)$/m.exec(rust)?.[1];
  const target = /^host: (\S+)$/m.exec(rust)?.[1];
  environment.rustc = isVersion(rustc) ? rustc : null;
  environment.target = isId(target) ? target : null;
  const cargo = /^cargo (\S+)/.exec(run("cargo", ["--version"], trial).stdout)?.[1];
  environment.cargo = isVersion(cargo) ? cargo : null;
  if (!isVersion(pin) || rustc !== pin || cargo !== pin) throw new Failure("wrong-toolchain", "setup");
  if (metadata.source === "actions" && environment.target !== "x86_64-unknown-linux-gnu") {
    throw new Failure("wrong-build-host", "setup");
  }
}

function fetchWorkspace(trial, metadata) {
  const fetched = run("cargo", ["fetch", "--locked"], trial);
  const downloads = new Set([...fetched.stderr.matchAll(/^\s*Downloaded (\S+) v(\S+)/gm)]
    .map(([, name, version]) => `${name}@${version}`));
  const { packages } = JSON.parse(run("cargo", ["metadata", "--locked", "--offline", "--format-version", "1"], trial).stdout);
  const registry = packages.filter((pkg) => pkg.source?.startsWith("registry+"));
  const hits = registry.filter((pkg) => !downloads.has(`${pkg.name}@${pkg.version}`));
  metadata.environment.fetch = downloads.size ? "downloads" : "unknown";
  const cli = packages.find((pkg) => pkg.name === "collective-cli" && pkg.source === null);
  if (!cli) throw new Failure("missing-cli", "setup");
  const samples = [
    sample("build.fetch", "workspace", fetched.ms, "ms"),
    sample("registry.downloads", "workspace", downloads.size),
    sample("registry.cache_hits", "workspace", hits.length),
  ];
  return { samples, cli };
}

function main() {
  const { values } = parseArgs({ options: { revision: { type: "string" }, "max-seconds": { type: "string" } } });
  const ci = process.env.GITHUB_ACTIONS === "true";
  const prior = ci ? Date.now() - Number(process.env.DX_STARTED) : 0;
  const start = performance.now() - prior;
  // Leave both upload steps and the cost summary inside the job's 20 minutes.
  const seconds = Number(values["max-seconds"] ?? (ci ? 1050 : 1200));
  if (!Number.isFinite(start) || prior < 0 || !(seconds > 0 && seconds <= (ci ? 1050 : 1200))) {
    throw new Error("invalid benchmark budget");
  }
  process.chdir(path.resolve(__dirname, "../../.."));
  const metadata = context();
  metadata.revision = values.revision ?? metadata.revision;
  if (!/^[a-f0-9]{40}$/.test(metadata.revision)) throw new Error("expected a full commit SHA");
  metadata.environment.lockfile = null;
  if (ci) {
    const image = /@sha256:([a-f0-9]{64})$/.exec(process.env.DX_IMAGE)?.[1];
    if (!image || !process.env.DX_JOB) throw new Error("missing Actions provenance");
    Object.assign(metadata, {
      source: "actions", repo: process.env.GITHUB_REPOSITORY, run: process.env.GITHUB_RUN_ID,
      attempt: Number(process.env.GITHUB_RUN_ATTEMPT), job: process.env.DX_JOB,
    });
    Object.assign(metadata.environment, { runner: "ubuntu-24.04", image });
  }
  const out = ci ? path.join(process.env.RUNNER_TEMP, "dx-build") : `target/dx/build-${metadata.run}`;
  const timings = path.join(out, "timings");
  fs.mkdirSync(path.join(out, "records"), { recursive: true, mode: 0o700 });
  fs.mkdirSync(timings, { mode: 0o700 });
  const title = `Build benchmark: ${metadata.revision}`;
  console.log(`${title}\nResults: ${out}`);
  if (ci) fs.appendFileSync(process.env.GITHUB_STEP_SUMMARY, `### ${title}\n`);

  const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "collective-build-"));
  const env = {
    ...process.env, RUSTC_WRAPPER: "", RUSTC_WORKSPACE_WRAPPER: "", CCACHE_DISABLE: "1",
    CARGO_TERM_COLOR: "never", CARGO_TERM_QUIET: "false", CARGO_TARGET_DIR: path.join(scratch, "fetch"),
  };
  for (const key of ["CARGO_BUILD_TARGET", "CARGO_BUILD_BUILD_DIR", "RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS"]) delete env[key];
  const trial = { scratch, cwd: path.join(scratch, "source"), env, timings, deadline: start + seconds * 1000 };
  let pending = [fetchSpec, ...workloads({ features: {} })];
  let failure;
  try {
    prepare(trial, metadata);
    const { samples, cli } = fetchWorkspace(trial, metadata);
    publish(out, record(metadata, fetchSpec, samples));
    pending = workloads(cli);
    while (pending.length) {
      const spec = pending[0];
      console.log(`Measuring ${spec.id}`);
      publish(out, record(metadata, spec, build(spec, trial)));
      pending.shift();
    }
  } catch (error) {
    if (!(error instanceof Failure)) throw error;
    failure = { kind: error.kind, exit: error.exit, phase: pending[0].id, reason: error.message };
    process.exitCode = failure.exit;
    console.error(`collective.dx: ${failure.phase} incomplete (${failure.reason})`);
  } finally {
    fs.rmSync(scratch, { recursive: true, force: true });
  }
  const incomplete = pending.map(({ metric, scope }, index) => ({
    metric, scope, status: index ? "skipped" : "partial",
    reason: index && failure.kind !== "timeout" ? "earlier-failure" : failure.reason,
  }));
  publish(out, record(metadata, { id: "batch" }, [
    sample("build.cost", "workspace", Math.round(performance.now() - start), "ms"), ...incomplete,
  ], failure));
}

if (require.main === module) {
  try {
    main();
  } catch (error) {
    console.error(`collective.dx benchmark: ${error.code ?? (error instanceof SyntaxError ? "invalid JSON" : error.message)}`);
    process.exitCode = 1;
  }
}

module.exports = { record };
