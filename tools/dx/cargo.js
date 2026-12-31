"use strict";

const { MAX_FAILURES, MAX_SAMPLES, label } = require("./index");

const PARITY = "collective-parity:filesystem";

function duration(text) {
  const match = /^(?:(\d+)m )?(\d+(?:\.\d+)?)s$/.exec(text);
  if (!match) return null;
  const ms = Math.round((Number(match[1] ?? 0) * 60 + Number(match[2])) * 1000);
  return Number.isSafeInteger(ms) ? ms : null;
}

function target(line) {
  // Cargo may print a workspace-relative source or a package-relative
  // source with the package in the build directory of the executable.
  const path = /^Running (?:unittests )?(?:(?:.*\/)?crates\/([\w-]+)\/)?(?:tests\/([\w-]+)(?:\/main)?|src\/(lib|main))\.rs(?: \((.*)\))?$/.exec(line);
  if (!path) return null;
  const built = /(?:^|\/)build\/([\w-]+)\/[a-f0-9]+\/out\/[^/]+$/.exec(path[4])?.[1];
  if (built && path[1] && built !== path[1]) return null;
  const pkg = path[1] ?? built;
  if (!pkg) return null;
  const suite = `${pkg}:${path[2] ?? path[3]}`;
  return label(suite) ? suite : null;
}

// Cargo writes the ordered target list to stderr, libtest its results to
// stdout. They can arrive in either order across pipes, even for one binary.
class CargoTests {
  targets = [];
  results = [];
  builds = [];
  nested = [];
  first = null;
  docs = null;
  disorder = false;
  truncated = false;
  failureCount = 0;

  cargo(line, at) {
    const finished = /^Finished `?(test|dev)`? (?:profile )?.*target\(s\) in (.*)$/.exec(line);
    if (finished) {
      if (finished[1] === "test") {
        if (this.first !== null || this.docs !== null) this.disorder = true;
        if (this.builds.length < 2) this.builds.push(duration(finished[2]));
      } else if (this.targets.at(-1)?.suite === PARITY && this.nested.length < 2) {
        this.nested.push(duration(finished[2]));
      }
      return;
    }
    if (!/^(Running|Doc-tests) /.test(line)) return;
    if (this.targets.length >= MAX_SAMPLES) {
      this.truncated = true;
      return;
    }
    if (line.startsWith("Running ")) {
      if (this.docs !== null) this.disorder = true;
      this.first ??= at;
      this.targets.push({ suite: target(line), doc: false });
    } else {
      if (this.first === null) this.disorder = true;
      this.docs ??= at;
      const name = /^Doc-tests ([\w-]+)$/.exec(line)?.[1];
      this.targets.push({ suite: name ? `${name.replaceAll("_", "-")}:doctests` : null, doc: true });
    }
  }

  harness(line) {
    const start = /^running \d+ tests?$/.test(line);
    const failed = /^test (.+?) (?:- should panic )?\.\.\. FAILED$/.exec(line);
    const end = /^test result: (ok|FAILED)\./.exec(line);
    if (!start && !failed && !end) return;
    if (start || !this.results.length || this.results.at(-1).complete) {
      if (this.results.length >= MAX_SAMPLES) {
        this.truncated = true;
        return;
      }
      this.results.push({ failures: [] });
    }
    const result = this.results.at(-1);
    if (failed) {
      if (this.failureCount++ < MAX_FAILURES) result.failures.push(failed[1]);
    }
    if (end) {
      result.complete = true;
      result.failed = end[1] === "FAILED";
      result.ms = duration(/finished in (\S+)$/.exec(line)?.[1]);
    }
  }

  report(check, start, end, failed) {
    const { first, docs, targets, results } = this;
    const disorder = this.disorder || (first !== null && (first < start || first > end)) ||
      (docs !== null && (docs < first || docs > end));
    const unique = (metric, times, scope) => {
      if (disorder) check.gap(metric, "out-of-order", scope);
      else if (times.length > 1) check.gap(metric, "ambiguous-marker", scope);
      else if (!times.length) check.gap(metric, "missing-marker", scope);
      else if (times[0] === null) check.gap(metric, "malformed-marker", scope);
      else check.ms(metric, times[0], scope);
    };
    unique("test.build", this.builds);
    if (first === null || disorder) {
      for (const metric of ["test.execution", "test.doctests", "test.first_to_exit"]) {
        check.gap(metric, disorder ? "out-of-order" : "missing-marker");
      }
    } else {
      if (docs === null && results.length > targets.length) {
        check.gap("test.execution", "ambiguous-marker");
        check.gap("test.doctests", "ambiguous-marker");
      } else {
        check.ms("test.execution", (docs ?? end) - first);
        if (docs !== null) check.ms("test.doctests", end - docs);
        else if (failed) check.gap("test.doctests", "missing-marker");
        else check.gap("test.doctests", "no-doctests", "workspace", "skipped");
      }
      check.ms("test.first_to_exit", end - first);
    }

    if (this.failureCount > MAX_FAILURES) check.gap("collector", "limit", "failed-tests");
    if (targets.some((t) => t.suite === PARITY)) {
      unique("test.nested", this.nested, `${PARITY}:collective-cli`);
    }
    if (this.truncated || disorder || targets.length !== results.length || !targets.length) {
      const reason = this.truncated ? "limit" : disorder ? "out-of-order" :
        !targets.length || !results.length ? "missing-marker" : "ambiguous-marker";
      check.gap("test.suite", reason);
      return;
    }
    for (const [index, { suite, doc }] of targets.entries()) {
      const result = results[index];
      if (failed && (result.failed || result.failures.length)) {
        check.failure(suite ?? "unknown", result.failures);
      }
      if (doc) continue;
      if (!suite) check.gap("test.suite", "unknown-target");
      else if (!result.complete) check.gap("test.suite", "missing-marker", suite);
      else if (result.ms === null) check.gap("test.suite", "malformed-marker", suite);
      else check.ms("test.suite", result.ms, suite);
    }
  }
}

module.exports = { CargoTests };
