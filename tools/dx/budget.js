"use strict";

const { spawnSync } = require("node:child_process");
const { performance } = require("node:perf_hooks");

// In Linux trial jobs, GNU timeout also stops Cargo's compiler, linker,
// build-script and test children. Leave it time to reap the process group.
function spawnUntil(deadline, program, args, options) {
  if (deadline === undefined) return spawnSync(program, args, options);
  const remaining = Math.floor(deadline - performance.now());
  const expired = { status: 124, signal: null, timedOut: true };
  if (remaining <= 0) return expired;
  const group = process.platform === "linux" && program === "cargo";
  const result = spawnSync(group ? "timeout" : program,
    group ? ["--kill-after=1s", `${remaining / 1000}s`, program, ...args] : args, {
      ...options, timeout: remaining + (group ? 1500 : 0), killSignal: "SIGKILL",
    });
  if (result.error?.code === "ETIMEDOUT" || result.status === 124 || performance.now() > deadline) return expired;
  return result;
}

module.exports = { spawnUntil };
