"use strict";

const { spawn } = require("node:child_process");
const { once } = require("node:events");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { performance } = require("node:perf_hooks");
const { setTimeout: sleep } = require("node:timers/promises");

const PAIRS = 20;

function complete(record) {
  const required = [
    "check.total", "lint.markdown", "setup.tools", "lint.links", "test.node", "test.spec", "lint.workspace",
    "lint.fmt", "check.no_std", "lint.clippy", "test.total", "test.build", "test.execution",
    "test.doctests", "test.first_to_exit", "test.suite", "test.nested", "smoke.compare", "history.check",
  ];
  if (record?.outcome.status !== "ok" || record.samples.some((s) => s.status !== "ok") ||
      required.some((metric) => !record.samples.some((s) => s.metric === metric))) {
    throw new Error("expected a complete, successful check record");
  }
  return record.samples.map((s) => {
    const fixed = ["test.build", "test.suite", "test.nested", "smoke.compare"].includes(s.metric);
    return `${s.metric} ${s.scope} ${fixed ? s.value : ""}`;
  }).sort().join("\n");
}

// Both arms use the same producer and original wall-time offsets, not a
// simulated clock. The baseline writes directly to the same output sinks.
async function emit(timed) {
  const chunks = [];
  for await (const chunk of process.stdin) chunks.push(chunk);
  const { events, duration } = JSON.parse(Buffer.concat(chunks));
  const start = performance.now();
  async function waitUntil(offset) {
    const remaining = start + offset - performance.now();
    if (remaining > 0) await sleep(remaining);
  }
  for (const [fd, at, data] of events) {
    await waitUntil(at);
    if (fd === 1 || fd === 2 || (timed && fd === 3)) fs.writeFileSync(fd, Buffer.from(data, "base64"));
  }
  await waitUntil(duration);
}

async function measure(timed, input, directory) {
  const env = { ...process.env };
  if (timed) delete env.COLLECTIVE_DX;
  else env.COLLECTIVE_DX = "0";
  const before = !input && timed ? new Set(fs.readdirSync("target/dx")) : null;
  const start = performance.now();
  const child = input
    ? spawn(process.execPath, [__filename, timed ? "--observe" : "--emit", directory],
      { env, stdio: ["pipe", "ignore", "ignore"] })
    : spawn("./tools/check", [], { env, stdio: "inherit" });
  if (input) child.stdin.end(input);
  const [code] = await once(child, "close");
  const elapsed = performance.now() - start;
  if (code !== 0) throw new Error("check or replay failed");
  if (before) {
    const files = fs.readdirSync("target/dx").filter((file) => !before.has(file));
    if (files.length !== 1) throw new Error("expected one new live check record");
    complete(require("./index").read(path.join("target/dx", files[0])));
  }
  return elapsed;
}

async function pair(index, input, directory) {
  const first = index % 2 === 0;
  const a = await measure(first, input, directory);
  const b = await measure(!first, input, directory);
  const [plain, timed] = first ? [b, a] : [a, b];
  console.log(`pair ${index + 1}: off ${plain.toFixed(1)} ms, on ${timed.toFixed(1)} ms`);
  return { ms: timed - plain, percent: 100 * (timed - plain) / plain };
}

async function replay() {
  const events = [];
  let bytes = 0;
  const { record, duration } = await require("./check").observe({
    capture(fd, at, chunk) {
      bytes += chunk.length;
      if (bytes <= 16 * 1024 * 1024) events.push([fd, at, chunk.toString("base64")]);
    },
  });
  if (bytes > 16 * 1024 * 1024) throw new Error("capture too large; refusing truncated replay");
  const expected = complete(record);
  const input = Buffer.from(JSON.stringify({ events, duration }));
  console.log(`Replaying ${bytes} bytes over ${duration.toFixed(1)} ms per arm`);
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "collective-dx-"));
  try {
    // Stagger the independent pairs so their long idle periods can overlap.
    const results = await Promise.allSettled(Array.from({ length: PAIRS }, async (_, index) => {
      await sleep(index * 1000);
      return pair(index, input, directory);
    }));
    const failure = results.find((result) => result.status === "rejected");
    if (failure) throw failure.reason;
    const files = fs.readdirSync(directory);
    if (files.length !== PAIRS || files.some((file) =>
      complete(require("./index").read(path.join(directory, file))) !== expected)) {
      throw new Error("replay lost observations");
    }
    return results.map((result) => result.value);
  } finally {
    fs.rmSync(directory, { recursive: true, force: true });
  }
}

async function main(mode) {
  if (mode === "--emit" || mode === "--emit-timed") return emit(mode === "--emit-timed");
  if (mode === "--observe") {
    const { record } = await require("./check").observe({
      command: process.execPath, args: [__filename, "--emit-timed"], directory: process.argv[3],
    });
    complete(record);
    return;
  }
  let pairs = [];
  if (mode === "replay") {
    pairs = await replay();
  } else if (mode === "live") {
    fs.mkdirSync("target/dx", { recursive: true, mode: 0o700 });
    for (let i = 0; i < PAIRS; i++) pairs.push(await pair(i));
  } else {
    throw new Error("usage: node tools/dx/overhead.js replay|live");
  }
  const p95 = (key) => pairs.map((p) => p[key]).sort((a, b) => a - b)[Math.ceil(pairs.length * 0.95) - 1];
  const ms = p95("ms");
  const percent = p95("percent");
  console.log(`${mode}: ${pairs.length} pairs, p95 added ${ms.toFixed(2)} ms / ${percent.toFixed(3)}%`);
  if (ms > 2000 || percent > 1) throw new Error("p95 exceeds the ADR 0024 overhead limits");
}

main(process.argv[2]).catch((error) => {
  console.error(`collective.dx overhead: ${error.message}`);
  process.exitCode = 1;
});
