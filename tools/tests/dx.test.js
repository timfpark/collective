"use strict";

const assert = require("node:assert/strict");
const { describe, it } = require("node:test");
const { Check, context } = require("../dx/collector");
const { deduplicate, render, validate } = require("../dx");

const metadata = context();
const build = "Finished `test` profile [unoptimized + debuginfo] target(s) in 1m 02s";
const parity = "Running tests/filesystem/main.rs (target/debug/build/collective-parity/f26e4ec7830160c7/out/filesystem-f26e4ec7830160c7)";
const nested = "Finished `dev` profile [unoptimized + debuginfo] target(s) in 3.21s";
const sim = "Running crates/collective-sim-cli/tests/sim_cli_e2e/main.rs (target/debug/deps/sim_cli_e2e-b2)";
const doc = "Doc-tests collective_host";
const result = (s) => `test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in ${s}s`;

function replay(events, exit = 0, signal = null) {
  const check = new Check(structuredClone(metadata));
  for (const [at, fd, line] of events) check.line(fd, line, at);
  return validate(check.finish(200000, exit, signal));
}

function sample(record, metric, scope) {
  const item = record.samples.find((s) => s.metric === metric && (!scope || s.scope === scope));
  assert.ok(item, `missing ${metric}`);
  return item;
}

describe("ordinary check observations", () => {
  it("keeps command, execution, nested build, suite and budget clocks distinct", () => {
    const record = replay([
      [20, 3, "start lint.clippy strict:collective-object:all"],
      [80, 3, "end 0"],
      [100, 3, "start test.total"],
      [62100, 2, build],
      [62200, 2, parity],
      [66600, 2, nested],
      [67000, 2, sim],
      // The first harness result can be delivered after the next stderr marker.
      [67001, 1, result("4.75")],
      [160000, 1, result("92.90")],
      [160100, 2, doc],
      [160200, 1, result("0.09")],
      [160300, 2, "Doc-tests collective_fs"],
      [161000, 1, result("0.67")],
      [161100, 3, "end 0"],
      [162000, 3, "start smoke.compare"],
      [190000, 3, "budget 27900000000"],
      [190010, 3, "end 0"],
      [190020, 3, "start history.check"],
      [190090, 3, "end 0"],
    ]);
    assert.ok(record.samples.every((s) => s.status === "ok"));
    assert.equal(sample(record, "check.total").value, 200000);
    assert.equal(sample(record, "test.total").value, 161000);
    assert.equal(sample(record, "test.build").value, 62000);
    assert.equal(sample(record, "test.execution").value, 97900);
    assert.equal(sample(record, "test.doctests").value, 1000);
    assert.equal(sample(record, "test.first_to_exit").value, 98900);
    assert.equal(sample(record, "test.nested").value, 3210);
    assert.equal(sample(record, "test.suite", "collective-parity:filesystem").value, 4750);
    assert.equal(sample(record, "smoke.compare").value, 27900);
    assert.equal(sample(record, "history.check").value, 70);
    assert.match(render(record), /collective-sim-cli:sim_cli_e2e 92900 ms; collective-parity:filesystem 4750 ms/);
    assert.match(render(record), /CLI build inside execution/);
  });

  it("ends execution at exit without doctests and never substitutes a dev build", () => {
    const record = replay([
      [5, 3, "start test.total"], [20, 2, sim], [50, 2, nested],
      [95, 1, result("0.07")], [100, 3, "end 0"],
    ]);
    assert.equal(sample(record, "test.execution").value, 80);
    assert.equal(sample(record, "test.doctests").reason, "no-doctests");
    assert.equal(sample(record, "test.build").status, "missing");
    assert.ok(!record.samples.some((s) => s.metric === "test.nested"));
  });

  it("does not guess from absent, conflicting or inverted markers", () => {
    const cases = [
      [[], "test.execution", "missing-marker"],
      [[build, build, sim], "test.build", "ambiguous-marker"],
      [[parity, nested, nested], "test.nested", "ambiguous-marker"],
      [[sim, doc, parity], "test.execution", "out-of-order"],
      [[doc, sim], "test.doctests", "out-of-order"],
      [[sim, build], "test.build", "out-of-order"],
    ];
    for (const [markers, metric, reason] of cases) {
      const record = replay([
        [0, 3, "start test.total"], ...markers.map((line, i) => [i + 1, 2, line]), [100, 3, "end 0"],
      ]);
      const item = sample(record, metric);
      assert.equal(item.reason, reason);
      assert.ok(!Object.hasOwn(item, "value"));
      assert.equal(sample(record, "test.total").value, 100);
    }
    const incomplete = replay([
      [0, 3, "start test.total"], [1, 2, sim], [2, 2, parity], [3, 1, result("1")], [4, 3, "end 0"],
      [5, 3, "start smoke.compare"], [6, 3, "end 0"],
    ]);
    assert.equal(sample(incomplete, "test.suite").reason, "ambiguous-marker");
    assert.equal(sample(incomplete, "smoke.compare").status, "missing");
  });

  it("reports failure identities without retaining diagnostics or machine paths", () => {
    const record = replay([
      [0, 3, "start test.total"], [62000, 2, build], [62010, 2, sim],
      [62100, 1, "test scenario::repeats ... FAILED"],
      [62110, 1, "thread panicked at /Users/example/code.rs:3"],
      [62200, 1, "test result: FAILED. 0 passed; 1 failed; finished in 0.19s"],
      [62300, 3, "end 101"],
    ], 101);
    const suite = "collective-sim-cli:sim_cli_e2e";
    assert.equal(record.outcome.failure_class, "assertion");
    assert.deepEqual(record.outcome.failed_suites, [suite]);
    assert.deepEqual(record.outcome.failed_tests, [{ suite, name: "scenario::repeats" }]);
    assert.equal(record.outcome.diagnostic_only, true);
    assert.match(render(record), /exit 101.*diagnostic only/);
    assert.doesNotMatch(JSON.stringify(record), /panicked|Users|target\/debug/);
  });

  it("keeps valid evidence and the command failure when another observation is rejected", () => {
    const record = replay([
      [1, 3, "start lint.markdown"], [12, 3, "end 0"],
      [13, 3, "start lint.clippy /private/path"],
      [20, 3, "start lint.fmt"], [25, 3, "end 17"],
    ], 17);
    assert.equal(record.outcome.exit_code, 17);
    assert.equal(sample(record, "collector").status, "partial");
    assert.equal(sample(record, "lint.markdown").value, 11);
    assert.doesNotMatch(JSON.stringify(record), /private\/path/);
  });

  it("distinguishes non-assertion failures and terminations", () => {
    for (const [phase, exit, signal, line, cause] of [
      ["test.total", 101, null, "error[E0123]: type mismatch", "compile"],
      ["lint.markdown", 1, null, "", "lint"],
      ["setup.tools", 1, null, "", "setup"],
      ["test.total", 101, null, "error: No space left on device", "infra"],
      ["smoke.compare", 1, null, "error: PR smoke suite exceeded runtime budget: 121s > 120s", "timeout"],
      ["test.total", null, "SIGINT", "", "cancelled"],
      ["history.check", 9, null, "", "unknown"],
    ]) {
      const record = replay([[0, 3, `start ${phase}`], [12, 2, line]], exit, signal);
      assert.equal(record.outcome.failure_class, cause);
      assert.equal(record.outcome.exit_code, exit);
      assert.equal(record.outcome.signal, signal);
      assert.equal(sample(record, "check.total").value, 200000);
    }
  });
});

describe("collective.dx v1", () => {
  const record = replay([]);
  const ratio = { metric: "coverage.lines", scope: "collective-cli", status: "ok", value: 4, total: 5, unit: "count" };

  it("deduplicates by invocation, metric and scope, not revision, and rejects conflicting evidence", () => {
    const more = { ...record, samples: [ratio, ratio, { ...ratio, scope: "collective-fs" }] };
    const another = { ...record, attempt: 2 };
    const records = deduplicate([record, structuredClone(record), more, another]);
    assert.equal(records.length, 2);
    assert.equal(records[0].samples.length, record.samples.length + 2);
    assert.match(render(records[0]), /coverage.lines\[collective-cli\] 4\/5 count/);
    assert.throws(() => deduplicate([more, { ...more, samples: [{ ...ratio, value: 3 }] }]), /conflicting sample/);
    assert.throws(() => deduplicate([record, { ...record, pr: 12 }]), /conflicting invocation/);
    assert.throws(() => validate(record, { job: "different-job" }), /provenance/);
  });

  it("rejects unsafe or unbounded fields, unknown schemas and contradictory sample shapes", () => {
    for (const invalid of [
      { schema: "dx" }, { version: 2 }, { run: "a".repeat(1000) }, { log: "raw" },
      { evidence: "/Users/example/check.json" }, { evidence: "../private" }, { run: "ghp_private" },
      { time: "not UTC" }, { environment: { ...record.environment, path: "private" } },
      { outcome: { ...record.outcome, diagnostic_only: true } },
      { samples: Array(1025).fill(ratio) },
    ]) assert.throws(() => validate({ ...record, ...invalid }));
    for (const invalid of [
      { unit: "s" }, { value: -1 }, { value: 6 }, { total: -1 }, { value: Infinity },
      { value: Number.MAX_SAFE_INTEGER + 1 }, { status: "missing" }, { reason: "oops" },
      { scope: "C:\\Users\\example" }, { scope: "github_pat_not_a_token" },
    ]) assert.throws(() => validate({ ...record, samples: [{ ...ratio, ...invalid }] }));
    assert.match(render({ ...record, samples: [{ ...ratio, unit: "bytes" }] }), /4\/5 bytes/);
  });
});
