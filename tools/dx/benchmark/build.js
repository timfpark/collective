"use strict";

const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const path = require("node:path");
const { performance } = require("node:perf_hooks");
const { label } = require("..");

const edits = [
  { crate: "collective-cli", target: "collective", file: "main.rs", text: "Show this help", end: "\n" },
  { crate: "collective-fs", target: "collective_fs", file: "draft.rs", text: "relative path exceeds 4096 bytes" },
  { crate: "collective-object", target: "collective_object", file: "cid.rs",
    text: "CID text encoding must use canonical lowercase hexadecimal digits" },
];

class Failure extends Error {
  constructor(reason, kind = "unknown", exit = 1) {
    super(reason);
    this.kind = kind;
    this.exit = exit;
  }
}

function run(program, args, { cwd, env, deadline }) {
  const start = performance.now();
  const remaining = Math.floor(deadline - start);
  if (remaining <= 0) throw new Failure("budget-exhausted", "timeout", 124);
  // In CI, GNU timeout also stops Cargo's rustc, linker and build-script children.
  const group = process.platform === "linux" && program === "cargo";
  const result = spawnSync(group ? "timeout" : program,
    group ? ["--kill-after=1s", `${remaining / 1000}s`, program, ...args] : args, {
      cwd, env, encoding: "utf8", maxBuffer: 64 * 1024 * 1024,
      timeout: remaining + (group ? 1500 : 0), killSignal: "SIGKILL",
    });
  const end = performance.now();
  if (result.error?.code === "ETIMEDOUT" || result.status === 124 || end > deadline) {
    throw new Failure("budget-exhausted", "timeout", 124);
  }
  if (result.error) throw result.error;
  if (result.status !== 0) {
    console.error(result.stderr);
    throw new Failure(`${program}-failed`, args[0] === "build" ? "compile" : "setup", result.status ?? 1);
  }
  return { stdout: result.stdout, stderr: result.stderr, ms: Math.round(end - start) };
}

function workloads(cli) {
  const shipping = { id: "release-cli", scope: "collective-cli", metric: "build.release" };
  const features = Object.keys(cli.features).filter((name) => name !== "default").sort();
  return [
    shipping, { id: "release-workspace", scope: "workspace", metric: "build.release" },
    ...edits.map((edit) => ({ id: `edit-${edit.crate}`, metric: "build.edit", scope: edit.crate, edit })),
    ...features.map((feature) => {
      if (!label(feature) || !/^[\w][\w.-]{0,39}$/.test(feature)) throw new Failure("invalid-cli-feature");
      return { ...shipping, id: `feature-${feature}`, scope: `collective-cli:${feature}`, feature };
    }),
  ];
}

function patch(source, { text, end = "\"" }) {
  const anchor = text + end;
  if (source.indexOf(anchor) < 0 || source.indexOf(anchor) !== source.lastIndexOf(anchor)) {
    throw new Failure("stale-edit");
  }
  return source.replace(anchor, `${text}.${end}`);
}

function verifyBuild(output, stage, target) {
  const messages = output.trim().split("\n").map((line) => JSON.parse(line));
  const artifacts = messages.filter((item) => item.reason === "compiler-artifact");
  const finished = messages.at(-1);
  if (!artifacts.length || finished?.reason !== "build-finished" || !finished.success ||
      artifacts.some((item) => typeof item.fresh !== "boolean")) throw new Failure("missing-build-evidence");
  const rebuilt = artifacts.filter((item) => !item.fresh);
  if (stage === "fresh") {
    if (rebuilt.length) throw new Failure("unprimed-rebuild");
  } else if (!rebuilt.length || (target && !rebuilt.some((item) => item.target.name === target))) {
    throw new Failure("no-recompilation");
  }
  return rebuilt.length;
}

function dependencies(output) {
  const [root, ...packages] = output.trim().split("\n").map((line) => line.replace(/ \(\*\)$/, ""));
  if (!root.startsWith("collective-cli v") || !packages.length) throw new Failure("missing-dependency-tree");
  return new Set(packages.filter((item) => item !== root)).size;
}

function sample(metric, scope, value, unit = "count") {
  return { metric, scope, value, unit, status: "ok" };
}

function build(spec, trial) {
  const dir = fs.mkdtempSync(path.join(trial.scratch, "case-"));
  const target = path.join(dir, "target");
  const intermediate = path.join(dir, "build");
  const env = {
    ...trial.env, CARGO_NET_OFFLINE: "true", CARGO_TARGET_DIR: target, CARGO_BUILD_BUILD_DIR: intermediate,
    CARGO_INCREMENTAL: spec.edit ? "1" : "0",
  };
  const options = { ...trial, env };
  const args = ["build", "--locked", "--offline", "-j", "4", "--timings", "--message-format=json"];
  if (!spec.edit) args.push("--release");
  if (spec.scope.startsWith("collective-cli") && !spec.edit) args.push("-p", "collective-cli", "--bin", "collective");
  if (spec.feature) args.push("--features", spec.feature);

  function compile(stage) {
    const result = run("cargo", args, options);
    const name = stage === "measure" ? spec.id : `${spec.id}-${stage}`;
    const report = path.join(target, "cargo-timings", "cargo-timing.html");
    fs.copyFileSync(report, path.join(trial.timings, `${name}.html`), fs.constants.COPYFILE_EXCL);
    fs.unlinkSync(report);
    const rebuilt = verifyBuild(result.stdout, stage, stage === "measure" ? spec.edit?.target : null);
    return { ms: result.ms, rebuilt };
  }

  try {
    if (spec.edit) {
      // Each prime gets its own unedited source as well as empty Cargo directories.
      options.cwd = path.join(dir, "source");
      fs.cpSync(trial.cwd, options.cwd, { recursive: true });
      compile("prime");
      compile("fresh");
      const file = path.join(options.cwd, "crates", spec.edit.crate, "src", spec.edit.file);
      fs.writeFileSync(file, patch(fs.readFileSync(file, "utf8"), spec.edit));
    }
    const { ms, rebuilt } = compile("measure");
    const samples = [sample(spec.metric, spec.scope, ms, "ms"), sample("build.recompiled", spec.scope, rebuilt)];
    if (spec.id === "release-cli") {
      const bytes = fs.statSync(path.join(target, "release", "collective")).size;
      const tree = run("cargo", ["tree", "--locked", "--offline", "-p", "collective-cli",
        "-e", "normal,build", "--prefix", "none", "--format", "{p}"], options);
      samples.push(sample("build.binary", spec.scope, bytes, "bytes"),
        sample("build.dependencies", spec.scope, dependencies(tree.stdout)));
    }
    return samples;
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

module.exports = { Failure, run, workloads, patch, verifyBuild, dependencies, sample, build };
