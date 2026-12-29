"use strict";

const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { performance } = require("node:perf_hooks");
const { context } = require("../collector");
const { render, validate } = require("..");
const { productionScope } = require("./scope");
const { measure } = require("./report");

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
    const result = execute("cargo", [
      "llvm-cov", "--locked", "--offline", "--workspace", "--json",
      ...isolated.flatMap((name) => ["--exclude", name]), "--output-path", output,
    ], { env, stdio: "inherit" });
    if (result.error) throw result.error;
    const exported = result.status === 0 && fs.existsSync(output) ? JSON.parse(fs.readFileSync(output)) : null;
    return { exported, status: result.status, signal: result.signal, ...checkProfiles(env) };
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

function collect(metadata, scope, diff, run, cost) {
  const { exported, status, signal, childProblem } = run;
  const failed = status !== 0;
  const { samples, details } = measure(scope, exported, diff.base ? diff.patch : null, childProblem);
  const tool = exported?.cargo_llvm_cov?.version;
  const record = validate({
    ...metadata, base: diff.base, invocation: "coverage", evidence: `${metadata.run}.txt`,
    recipe: {
      ...metadata.recipe, name: "coverage", members: "non-isolated",
      instrumentation: tool ? `cargo-llvm-cov-${tool}` : "cargo-llvm-cov",
    },
    environment: {
      ...metadata.environment, target_origin: "empty", incremental: "off", fetch: "offline",
    },
    outcome: {
      status: failed ? "failed" : "ok", exit_code: status, signal, diagnostic_only: failed,
      phase: failed ? "coverage" : null, failure_class: failed ? "unknown" : null,
      failed_suites: [], failed_tests: [],
    },
    samples: [...samples, {
      metric: "coverage.cost", scope: "workspace", status: "ok", unit: "ms", value: Math.round(cost),
    }],
  });
  const report = [render(record), ...details, ""].join("\n");
  const evidence = `${report}Confirmed crash-recovery SIGKILLs: ${run.deliberateCrashes}. ` +
    "Unflushed counters from those processes are omitted; no hits are inferred.\n";
  return { record, details, report, evidence };
}

function main(args) {
  if (args.length && (args.length !== 2 || args[0] !== "--base" || !args[1])) {
    throw new Error("usage: node tools/dx/coverage [--base <ref>]");
  }
  process.chdir(path.resolve(__dirname, "../../.."));
  const start = performance.now();
  const metadata = context();
  checkRevision(metadata.revision);
  const diff = changes(args[1] ?? "origin/main", metadata.revision);
  const rust = capture("rustc", ["-vV"]);
  const host = /^host: (.+)$/m.exec(rust)[1];
  metadata.environment.target = host;
  metadata.environment.rustc = /^rustc (\d+\.\d+\.\d+)/.exec(rust)[1];
  metadata.environment.cargo = /^cargo (\d+\.\d+\.\d+)/.exec(capture("cargo", ["--version"]))[1];
  if (spawnSync("cargo", ["fetch", "--locked"], { stdio: "inherit" }).status !== 0) {
    throw new Error("cargo fetch failed");
  }
  const workspace = JSON.parse(capture("cargo", [
    "metadata", "--locked", "--offline", "--format-version", "1", "--filter-platform", host,
  ]));
  const scope = productionScope(workspace, capture("rustc", ["--print", "cfg"]).trim().split("\n"));
  const run = instrument(scope.isolated);
  checkRevision(metadata.revision);
  const { record, report, evidence } = collect(metadata, scope, diff, run, performance.now() - start);
  const file = `target/dx/${record.run}.json`;
  const options = { flag: "wx", mode: 0o600 };
  fs.mkdirSync("target/dx", { recursive: true, mode: 0o700 });
  fs.writeFileSync(file, JSON.stringify(record), options);
  fs.writeFileSync(`target/dx/${record.evidence}`, evidence, options);
  console.log(`${report}collective.dx: ${file}`);
  process.exitCode = run.status ?? (128 + os.constants.signals[run.signal]);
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

module.exports = { changes, instrument, collect };
