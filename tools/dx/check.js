"use strict";

const { spawn } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { performance } = require("node:perf_hooks");
const { StringDecoder } = require("node:string_decoder");

function listen(stream, fd, check, elapsed, capture) {
  const decoder = new StringDecoder();
  let pending = "";
  function receive(text, at) {
    const lines = text.split("\n");
    for (const [index, part] of lines.entries()) {
      if (pending !== null) pending += part;
      if (pending?.length > 8192) {
        check.gap("collector", "line-limit");
        pending = null;
      }
      if (index === lines.length - 1) break;
      if (pending !== null) {
        try {
          check.line(fd, pending, at);
        } catch {
          check.gap("collector", "invalid-observation");
        }
      }
      pending = "";
    }
  }
  stream.on("data", (chunk) => {
    const at = elapsed();
    capture?.(fd, at, chunk);
    if (check) receive(decoder.write(chunk), at);
  });
  stream.on("end", () => {
    if (check) receive(`${decoder.end()}\n`, elapsed());
  });
  stream.on("error", () => check?.gap("collector", "stream-error"));
}

function publish(check, duration, exitCode, signal, directory) {
  const { validate, render } = require("./index");
  const record = validate(check.finish(duration, exitCode, signal));
  console.error(render(record));
  const file = path.join(directory, record.evidence);
  try {
    fs.mkdirSync(directory, { recursive: true, mode: 0o700 });
    fs.writeFileSync(file, JSON.stringify(record), { flag: "wx", mode: 0o600 });
    console.error(`collective.dx: ${file}`);
    return record;
  } catch {
    console.error("collective.dx: could not save record; summary only");
    return null;
  }
}

async function observe({
  command = "./tools/check", args = ["--dx-child"], directory = "target/dx", capture,
} = {}) {
  let check;
  try {
    const { Check } = require("./collector");
    check = new Check();
  } catch {
    console.error("collective.dx: collector unavailable; running checks without timing");
  }

  // Cargo metadata can capture download messages. A newly populated registry
  // cache in CI's fresh Cargo home is independent evidence of a download.
  const cache = process.env.CARGO_HOME && path.join(process.env.CARGO_HOME, "registry", "cache");
  const fresh = cache && !fs.existsSync(cache);
  const start = performance.now();
  const elapsed = () => performance.now() - start;
  const child = spawn(command, args, { stdio: ["inherit", "pipe", "pipe", "pipe"] });
  const forward = (signal) => child.kill(signal);
  const signals = ["SIGINT", "SIGTERM", "SIGHUP"];
  for (const signal of signals) process.on(signal, forward);
  child.stdout.pipe(process.stdout, { end: false });
  child.stderr.pipe(process.stderr, { end: false });
  for (const fd of [1, 2, 3]) listen(child.stdio[fd], fd, check, elapsed, capture);

  let launchError;
  child.on("error", (error) => {
    console.error("error: could not launch check");
    launchError = error.code === "ENOENT" ? 127 : 126;
  });
  const [exitCode, signal] = await new Promise((resolve) => {
    child.on("close", (code, sig) => resolve([launchError ?? code, sig]));
  });
  const duration = elapsed();
  for (const sig of signals) process.off(sig, forward);
  const status = exitCode ?? (128 + os.constants.signals[signal]);
  let record;
  try {
    if (check && fresh && fs.existsSync(cache) && fs.readdirSync(cache, { withFileTypes: true })
      .some((dir) => dir.isDirectory() && fs.readdirSync(path.join(cache, dir.name)).some((f) => f.endsWith(".crate")))) {
      check.metadata.environment.fetch = "downloads";
    }
    if (check) record = publish(check, duration, exitCode, signal, directory);
  } catch {
    console.error("collective.dx: collection or validation failed; check output preserved");
  }
  return { status, duration, record };
}

if (require.main === module) {
  observe().then(({ status }) => { process.exitCode = status; });
}

module.exports = { observe };
