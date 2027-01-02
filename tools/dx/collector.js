"use strict";

const { spawnSync } = require("node:child_process");
const { createHash, randomUUID } = require("node:crypto");
const fs = require("node:fs");
const os = require("node:os");
const { stripVTControlCharacters } = require("node:util");
const { MAX_FAILURES, MAX_SAMPLES, label, validateSample } = require("./index");
const { CargoTests } = require("./cargo");

const sha256 = (data) => createHash("sha256").update(data).digest("hex");
const threads = (s) => /^[1-9]\d{0,5}$/.test(s) ? Number(s) : null;

function context() {
  const run = randomUUID();
  const git = spawnSync("git", ["rev-parse", "--verify", "HEAD"], {
    encoding: "utf8", stdio: ["ignore", "pipe", "ignore"], timeout: 1000,
  });
  const revision = git.stdout?.trim();
  const target = process.env.CARGO_BUILD_TARGET ?? "host";
  const incremental = process.env.CARGO_INCREMENTAL;
  return {
    schema: "collective.dx", version: 1, repo: "timfpark/collective",
    revision: git.status === 0 && /^(?:[a-f0-9]{40}|[a-f0-9]{64})$/.test(revision) ? revision : null,
    pr: null, head: null, base: null, source: "local", run, job: null, attempt: 1,
    invocation: "check", retry_of: null, time: new Date().toISOString(), evidence: `${run}.json`,
    recipe: {
      name: "check", version: 3, collector: 1, profile: "dev-test", members: "default",
      features: "default", instrumentation: "none",
    },
    environment: {
      os: process.platform, arch: process.arch, runner: "local", cpus: os.availableParallelism(),
      target: /^[a-z0-9_-]{1,64}$/.test(target) && label(target) ? target : null, image: null,
      jobs: threads(process.env.CARGO_BUILD_JOBS), test_threads: threads(process.env.RUST_TEST_THREADS),
      incremental: incremental === undefined ? "default" :
        incremental === "0" ? "off" : incremental === "1" ? "on" : "unknown",
      lockfile: fs.existsSync("Cargo.lock") ? sha256(fs.readFileSync("Cargo.lock")) : null,
      target_origin: fs.existsSync(process.env.CARGO_TARGET_DIR ?? "target") ? "existing" : "empty",
      warmed_by: null, fetch: "unknown",
      rustc: null, cargo: null, node: process.versions.node, rustfmt: null, clippy: null, markdownlint: null,
    },
  };
}

function classify(exit, signal, phase, hints, failures) {
  if (["SIGINT", "SIGTERM", "SIGHUP"].includes(signal) || [129, 130, 143].includes(exit)) return "cancelled";
  if (exit === 124 || hints.timeout) return "timeout";
  if (signal || exit === 137 || hints.infra) return "infra";
  if (exit === 126 || exit === 127 || phase === "setup.tools" || hints.setup) return "setup";
  if (failures.length) return "assertion";
  if (phase?.startsWith("lint.")) return "lint";
  if (phase === "check.no_std" || hints.compile) return "compile";
  return "unknown";
}

class Check {
  samples = new Map();
  tests = new CargoTests();
  budgets = [];
  failedSuites = new Set();
  failedTests = [];
  hints = {};

  constructor(metadata = context()) {
    this.metadata = metadata;
  }

  add(sample) {
    const key = `${sample.metric} ${sample.scope}`;
    if (this.samples.size >= MAX_SAMPLES - 2 && sample.metric !== "check.total") {
      this.samples.set("limit", { metric: "collector", scope: "workspace", status: "partial", reason: "limit" });
      return;
    }
    try {
      validateSample(sample);
    } catch {
      this.gap("collector", "invalid-observation");
      return;
    }
    if (this.samples.has(key)) {
      sample = { metric: sample.metric, scope: sample.scope, status: "partial", reason: "ambiguous-marker" };
    }
    this.samples.set(key, sample);
  }

  ms(metric, elapsed, scope = "workspace") {
    if (elapsed < 0) this.gap(metric, "out-of-order", scope);
    else this.add({ metric, scope, status: "ok", value: Math.round(elapsed), unit: "ms" });
  }

  gap(metric, reason, scope = "workspace", status = reason === "missing-marker" ? "missing" : "partial") {
    this.add({ metric, scope, status, reason });
  }

  failure(suite, names) {
    if (!label(suite)) suite = "unknown";
    if (this.failedSuites.size < MAX_FAILURES) this.failedSuites.add(suite);
    for (const raw of names) {
      if (this.failedTests.length >= MAX_FAILURES) {
        this.gap("collector", "limit", "failed-tests");
        break;
      }
      // Node and doctest titles can contain paths or arbitrary prose.
      const name = label(raw) ? raw : `id-${sha256(raw)}`;
      this.failedTests.push({ suite, name });
    }
  }

  end(at, exit) {
    if (!this.active) return this.gap("collector", "out-of-order");
    const { metric, scope, start } = this.active;
    if (exit) this.failedPhase = this.active;
    this.active = null;
    if (metric === "test.total") this.window = { start, end: at, failed: exit !== 0 };
    if (metric === "lint.clippy" && !exit) this.metadata.environment.warmed_by = metric;
    if (metric === "smoke.compare") {
      if (this.budgets.length !== 1) {
        this.gap(metric, this.budgets.length ? "ambiguous-marker" : "missing-marker");
      } else {
        this.ms(metric, this.budgets[0]);
      }
    } else {
      this.ms(metric, at - start, scope);
    }
  }

  control(line, at) {
    const [event, value, scope = "workspace", extra] = line.split(" ");
    if (event === "start") {
      if (extra !== undefined || !label(value) || !label(scope)) {
        return this.gap("collector", "malformed-marker");
      }
      if (this.active) this.gap(this.active.metric, "missing-marker", this.active.scope);
      this.active = { metric: value, scope, start: at };
    } else if (event === "end" && /^\d{1,3}$/.test(value)) {
      this.end(at, Number(value));
    } else if (event === "budget" && this.active?.metric === "smoke.compare" && /^\d{1,16}$/.test(value)) {
      if (this.budgets.length < 2) this.budgets.push(Number(value) / 1e6);
    } else if (event === "version") {
      const tool = /^version (rustc|cargo|rustfmt|clippy) (\d{1,4}\.\d{1,4}\.\d{1,4})\b/.exec(line);
      if (tool) this.metadata.environment[tool[1]] = tool[2];
    } else {
      this.gap("collector", "malformed-marker");
    }
  }

  line(fd, raw, at) {
    const line = stripVTControlCharacters(raw).trim();
    if (!line) return;
    if (fd === 3) return this.control(line, at);
    const lint = /^markdownlint-cli2 v(\d{1,4}\.\d{1,4}\.\d{1,4})\b/.exec(line);
    if (lint) this.metadata.environment.markdownlint = lint[1];
    if (/^Download(?:ing|ed) /.test(line)) this.metadata.environment.fetch = "downloads";
    if (/^error: (?:missing Stage 2|workspace has non-isolated)/.test(line)) this.hints.setup = true;
    if (/^error: PR smoke suite exceeded runtime budget:/.test(line)) this.hints.timeout = true;
    if (/^error.*(?:No space left on device|failed to download|network failure)/i.test(line)) this.hints.infra = true;
    if (/^error(?:\[E\d+\]|: could not compile)/.test(line)) this.hints.compile = true;
    const phase = this.active?.metric;
    if (phase === "test.node" || phase === "test.spec") {
      const failure = /^(?:not ok \d+ - |\u2716 )(.+?)(?: \([\d.]+ms\))?$/.exec(line);
      if (failure) this.failure(phase, [failure[1]]);
    }
    if (phase === "test.total" || (this.window && !phase)) {
      if (fd === 2) this.tests.cargo(line, at);
      else this.tests.harness(line);
    }
  }

  finish(elapsed, exit, signal = null) {
    const failed = exit !== 0;
    if (this.active) {
      if (failed) this.end(elapsed, exit ?? 1);
      else this.gap(this.active.metric, "missing-marker", this.active.scope);
    }
    if (!this.samples.size) this.gap("collector", "missing-marker");
    if (this.window) this.tests.report(this, this.window.start, this.window.end, this.window.failed);
    if (failed) {
      for (const metric of ["test.total", "smoke.compare", "history.check"]) {
        if (!this.samples.has(`${metric} workspace`)) this.gap(metric, "not-run", "workspace", "skipped");
      }
    }
    this.ms("check.total", elapsed);
    const phase = this.failedPhase?.metric ?? null;
    const failedSuites = failed ? [...this.failedSuites] : [];
    return {
      ...this.metadata,
      outcome: {
        status: failed ? "failed" : "ok", exit_code: exit, signal, diagnostic_only: failed,
        phase, failure_class: failed ? classify(exit, signal, phase, this.hints, failedSuites) : null,
        failed_suites: failedSuites, failed_tests: failed ? this.failedTests : [],
      },
      samples: [...this.samples.values()],
    };
  }
}

module.exports = { Check, context };
