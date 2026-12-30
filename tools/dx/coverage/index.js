"use strict";

const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { performance } = require("node:perf_hooks");
const { parseArgs } = require("node:util");
const { spawnUntil } = require("../budget");
const { context } = require("../collector");
const { render, validate } = require("..");
const { productionScope } = require("./scope");
const { completeCoverage, measure } = require("./report");

function capture(program, args, optional = false) {
  const result = spawnSync(program, args, {
    encoding: "utf8", maxBuffer: 64 * 1024 * 1024, stdio: ["ignore", "pipe", "ignore"],
  });
  if (result.status === 0) return result.stdout;
  if (optional && !result.error && !result.signal) return null;
  throw new Error(`${program} ${args[0]} failed`);
}

function checkRevision(revision) {
  if (!revision || capture("git", ["rev-parse", "--verify", "HEAD"]).trim() !== revision ||
      capture("git", ["status", "--porcelain", "--untracked-files=normal"])) {
    throw new Error("coverage requires a clean checkout of the tested commit");
  }
}

function changes(ref, revision) {
  if (!ref) return { base: null, patch: null };
  const base = capture("git", ["merge-base", "--", ref, revision], true)?.trim() ?? null;
  const patch = base && capture("git", [
    "diff", "--find-renames", "-U0", "--inter-hunk-context=0", "--no-color", "--no-ext-diff", "--no-textconv",
    "--src-prefix=a/", "--dst-prefix=b/", base, revision, "--",
  ]);
  return { base, patch };
}

function checkProfiles(env) {
  const children = new Set(fs.readdirSync(env.COLLECTIVE_DX_CHILDREN));
  const crashes = new Set();
  let ambiguous = false;
  for (const name of children) {
    if (!name.startsWith("crash-")) continue;
    const victim = /^crash-(collective|walkthrough)-([1-9]\d*)$/.exec(name);
    if (!victim) {
      ambiguous = true;
      continue;
    }
    const [, harness, pid] = victim;
    // Session tests re-exec the test binary. Only the walkthrough registers
    // a CLI profile, and its victim cannot stand in for a surviving child.
    if (harness === "walkthrough" && !children.delete(`walkthrough-${pid}`)) ambiguous = true;
    if (crashes.has(pid)) ambiguous = true;
    crashes.add(pid);
    children.delete(name);
  }
  const result = (childProblem) => ({ childProblem, deliberateCrashes: crashes.size });
  if (!fs.existsSync(env.COLLECTIVE_BIN)) return result("missing-cli-binary");
  if (children.has("nested-build")) return result("unverified-nested-build");
  const killedChild = children.delete("killed-child");
  if (ambiguous) return result("ambiguous-child-profile");

  const target = env.CARGO_LLVM_COV_TARGET_DIR;
  const profiles = new Set();
  for (const name of fs.readdirSync(target)) {
    const pid = /^.+-(\d+)\.profraw$/.exec(name)?.[1];
    if (!pid || !fs.statSync(path.join(target, name)).size) continue;
    // The export is already merged. A conflicting profile could have supplied
    // the child-only hit, so it cannot be credited to another process.
    if (crashes.has(pid)) return result("ambiguous-child-profile");
    profiles.add(pid);
  }
  const required = new Set(["cli", "walkthrough", "filesystem"]);
  for (const name of children) {
    const child = /^(\w+)-(\d+)$/.exec(name);
    if (!child || !profiles.has(child[2])) return result("missing-child-profile");
    required.delete(child[1]);
  }
  if (required.size) return result("missing-child-harness");
  return result(killedChild ? "killed-child" : null);
}

function instrument(isolated, execute = spawnSync) {
  const dir = fs.mkdtempSync(path.resolve(os.tmpdir(), "collective-coverage-"));
  try {
    // cargo-llvm-cov sets LLVM_PROFILE_FILE itself and only merges *.profraw
    // directly under its target directory. Override its basename as well.
    const target = path.join(dir, "profiles");
    const build = path.join(dir, "build");
    const output = path.join(dir, "export.json");
    const profile = "%m-%p.profraw";
    const env = {
      ...process.env, CARGO_LLVM_COV_SETUP: "no", CARGO_NET_OFFLINE: "true", CARGO_INCREMENTAL: "0",
      CARGO_LLVM_COV_TARGET_DIR: target, CARGO_TARGET_DIR: target,
      CARGO_LLVM_COV_BUILD_DIR: build, CARGO_BUILD_BUILD_DIR: build,
      LLVM_PROFILE_FILE: path.join(target, profile), LLVM_PROFILE_FILE_NAME: profile,
      COLLECTIVE_BIN: path.join(target, "debug", "collective"),
      COLLECTIVE_DX_CHILDREN: path.join(dir, "children"),
    };
    delete env.CARGO_BUILD_TARGET;
    for (const folder of [target, build, env.COLLECTIVE_DX_CHILDREN]) fs.mkdirSync(folder, { mode: 0o700 });
    // Both directories are private and empty. Cargo refuses to clean them
    // before its first build has created CACHEDIR.TAG.
    const result = execute("cargo", [
      "llvm-cov", "--locked", "--offline", "--workspace", "--json", "--no-clean",
      ...isolated.flatMap((name) => ["--exclude", name]), "--output-path", output,
    ], { env, stdio: "inherit" });
    if (result.error) throw result.error;
    const exported = result.status === 0 && fs.existsSync(output) ? JSON.parse(fs.readFileSync(output)) : null;
    return { exported, status: result.status, signal: result.signal, timedOut: result.timedOut, ...checkProfiles(env) };
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

function timeoutReport(scope) {
  const samples = [...(scope?.crates ?? []), "workspace"].flatMap((name) =>
    ["lines", "regions", "changed_lines"].map((metric) => ({
      metric: `coverage.${metric}`, scope: name, reason: "budget-exhausted",
      status: metric === "changed_lines" ? "missing" : "partial",
    })));
  return { samples, details: ["Coverage incomplete: time budget exhausted."] };
}

function collect(metadata, scope, diff, run, cost) {
  const { exported, status, signal, childProblem } = run;
  const failed = status !== 0;
  const { samples, details } = run.timedOut ? timeoutReport(scope) :
    measure(scope, exported, diff.base ? diff.patch : null, childProblem);
  const tool = exported?.cargo_llvm_cov?.version;
  const record = validate({
    ...metadata, base: diff.base, invocation: "coverage", evidence: `${metadata.run}.txt`,
    recipe: {
      ...metadata.recipe, name: "coverage", version: 1, members: "non-isolated",
      instrumentation: tool ? `cargo-llvm-cov-${tool}` : "cargo-llvm-cov",
    },
    environment: {
      ...metadata.environment, target_origin: "empty", incremental: "off", fetch: "offline",
    },
    outcome: {
      status: failed ? "failed" : "ok", exit_code: status, signal, diagnostic_only: failed,
      phase: failed ? "coverage" : null, failure_class: run.timedOut ? "timeout" : failed ? "unknown" : null,
      failed_suites: [], failed_tests: [],
    },
    samples: [...samples, {
      metric: "coverage.cost", scope: "workspace", status: "ok", unit: "ms", value: Math.round(cost),
    }],
  });
  const report = [render(record), ...details, ""].join("\n");
  const evidence = `${report}Confirmed crash-recovery SIGKILLs: ${run.deliberateCrashes ?? "unavailable"}. ` +
    "Unflushed counters from those processes are omitted; no hits are inferred.\n";
  return { record, details, report, evidence };
}

function trial(metadata, deadline) {
  const execute = (program, args, options) => spawnUntil(deadline, program, args, options);
  const rust = capture("rustc", ["-vV"]);
  const host = /^host: (.+)$/m.exec(rust)[1];
  metadata.environment.target = host;
  metadata.environment.rustc = /^rustc (\d+\.\d+\.\d+)/.exec(rust)[1];
  metadata.environment.cargo = /^cargo (\d+\.\d+\.\d+)/.exec(capture("cargo", ["--version"]))[1];
  if (metadata.source === "actions" && (metadata.environment.rustc !== process.env.RUSTUP_TOOLCHAIN ||
      metadata.environment.cargo !== process.env.RUSTUP_TOOLCHAIN || host !== "x86_64-unknown-linux-gnu")) {
    throw new Error("unexpected coverage toolchain or host");
  }
  const fetch = execute("cargo", ["fetch", "--locked"], { stdio: "inherit" });
  if (fetch.timedOut) return { run: fetch };
  if (fetch.status !== 0) throw new Error("cargo fetch failed");
  const workspace = execute("cargo", [
    "metadata", "--locked", "--offline", "--format-version", "1", "--filter-platform", host,
  ], { encoding: "utf8", maxBuffer: 64 * 1024 * 1024, stdio: ["ignore", "pipe", "inherit"] });
  if (workspace.timedOut) return { run: workspace };
  if (workspace.status !== 0) throw new Error("cargo metadata failed");
  const scope = productionScope(JSON.parse(workspace.stdout), capture("rustc", ["--print", "cfg"]).trim().split("\n"));
  return { scope, run: instrument(scope.isolated, execute) };
}

function actionsContext(metadata, env) {
  const image = /@sha256:([a-f0-9]{64})$/.exec(env.DX_IMAGE)?.[1];
  if (!image || !env.DX_JOB || metadata.revision !== env.DX_REVISION) {
    throw new Error("unexpected coverage Actions provenance");
  }
  Object.assign(metadata, {
    source: "actions", repo: env.GITHUB_REPOSITORY, run: env.GITHUB_RUN_ID,
    attempt: Number(env.GITHUB_RUN_ATTEMPT), job: env.DX_JOB,
  });
  Object.assign(metadata.environment, { runner: "ubuntu-24.04", image });
}

function main(args) {
  const { values } = parseArgs({ args, options: {
    base: { type: "string" }, "max-seconds": { type: "string" }, actions: { type: "boolean" },
  } });
  const ci = values.actions;
  const env = process.env;
  const prior = ci ? Date.now() - Number(env.DX_STARTED) : 0;
  const start = performance.now() - prior;
  const seconds = Number(values["max-seconds"] ?? (ci ? 1020 : 0));
  if (!Number.isFinite(start) || prior < 0 || values.base === "" || (ci && values.base) ||
      ((ci || values["max-seconds"] !== undefined) && !(seconds > 0 && seconds <= (ci ? 1020 : 1200)))) {
    throw new Error("invalid coverage base or budget");
  }
  const deadline = seconds ? start + seconds * 1000 : undefined;
  process.chdir(ci ? path.join(env.RUNNER_TEMP, "coverage-src") : path.resolve(__dirname, "../../.."));
  const metadata = context();
  checkRevision(metadata.revision);
  if (ci) actionsContext(metadata, env);
  const diff = changes(ci ? env.DX_BASE : values.base ?? "origin/main", metadata.revision);
  const { scope, run } = trial(metadata, deadline);
  checkRevision(metadata.revision);
  const end = performance.now();
  if (deadline !== undefined && end >= deadline && run.status === 0) {
    Object.assign(run, { timedOut: true, status: 124, exported: null });
  }
  const { record, report, evidence } = collect(metadata, scope, diff, run, end - start);
  const dir = ci ? path.join(env.RUNNER_TEMP, "dx-coverage") : "target/dx";
  const file = path.join(dir, ci ? "records/coverage.json" : `${record.run}.json`);
  const options = { flag: "wx", mode: 0o600 };
  fs.mkdirSync(path.dirname(file), { recursive: true, mode: 0o700 });
  fs.writeFileSync(file, JSON.stringify(record), options);
  fs.writeFileSync(path.join(dir, record.evidence), evidence, options);
  console.log(`${report}collective.dx: ${file}`);
  process.exitCode = run.status ?? (128 + os.constants.signals[run.signal]);
  if (ci) {
    const status = completeCoverage(record) ? "Complete" : "Incomplete; diagnostic only";
    fs.appendFileSync(env.GITHUB_STEP_SUMMARY, `### Coverage trial: ${record.revision}\n\n` +
      `${status}. Diff base: ${record.base ?? "unavailable"}.\n\n\`\`\`text\n${render(record)}\n\`\`\`\n`);
  }
}

if (require.main === module) {
  try {
    main(process.argv.slice(2));
  } catch (error) {
    const reason = error.code ? "I/O failure" : error instanceof SyntaxError ? "invalid JSON" : error.message;
    console.error(`collective.dx coverage: ${reason}`);
    process.exitCode = 1;
  }
}

module.exports = { actionsContext, changes, instrument, collect };
