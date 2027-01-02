"use strict";

const assert = require("node:assert/strict");
const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { describe, it } = require("node:test");
const { Check, context } = require("../dx/collector");
const { finish, report } = require("../dx/ci");
const { deduplicate, read, render, validate } = require("../dx");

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

  describe("Actions check timing", () => {
    const identity = {
      repo: metadata.repo, revision: "1".repeat(40), pr: 9, head: "2".repeat(40), base: "3".repeat(40),
      run: "10", job: "20", attempt: 1, image: "a".repeat(64),
    };
    const job = {
      run_id: 10, id: 20, run_attempt: 1, name: "Repository checks", head_sha: identity.head,
      url: `https://api.github.com/repos/${identity.repo}/actions/jobs/20`,
      created_at: "2026-12-28T00:00:01Z", started_at: "2026-12-28T00:00:07Z",
      status: "in_progress", completed_at: null,
    };
    const stamp = (ms) => ({ ms, boot: "boot", namespace: "clock" });
    const marks = { start: stamp(25), entry: stamp(75), end: stamp(200100) };
    function check(failure = false) {
      const events = [
        [0, 3, "version cargo 1.100.0"], [0, 3, "version rustc 1.100.0"],
        [1, 3, "start test.node"], [2, 1, failure ? "not ok 1 - timing" : "ok 1 - timing"],
        [3, 3, failure ? "end 1" : "end 0"],
      ];
      if (!failure) events.push(
        [4, 3, "start lint.workspace"], [5, 2, "  Downloaded cfg-if v1.0.5"], [6, 3, "end 0"],
        [7, 3, "start lint.clippy strict:collective-object:all"], [8, 3, "end 0"],
      );
      const record = replay(events, failure ? 1 : 0);
      return { ...record, revision: identity.revision };
    }

    it("keeps service, container and check clocks separate and adds completion only for the matching job", () => {
      const live = report(check(), identity, [job], marks);
      assert.equal(sample(live, "ci.queue").value, 6000);
      assert.equal(sample(live, "ci.setup").value, 50);
      assert.equal(sample(live, "ci.devcontainer").value, 200075);
      assert.equal(sample(live, "check.total").value, 200000);
      assert.equal(sample(live, "ci.job").reason, "job-in-progress");
      const completed = { ...job, status: "completed", completed_at: "2026-12-28T00:04:47Z" };
      assert.equal(sample(finish(live, completed), "ci.job").value, 280000);
      assert.throws(() => finish(live, { ...completed, head_sha: identity.revision }), /matching/);
      assert.throws(() => report(check(), { ...identity, revision: identity.head }, [job], marks), /provenance/);
      const unknown = report(check(), identity, [], { ...marks, entry: { ...stamp(75), boot: "other" } });
      assert.equal(sample(unknown, "ci.devcontainer").value, 200075);
      assert.match(render(unknown), /ci.setup missing.*ci.queue missing/);
    });

    it("links only verified retries and counts confirmed test outcomes, not a changed run or setup failure", () => {
      const first = report(check(true), identity, [job], marks);
      assert.equal(sample(first, "ci.not_retried").value, 1);
      assert.match(render(first), /Failed tests: test.node::timing/);
      const retry = { ...identity, job: "21", attempt: 2 };
      const jobs = [{ ...job, status: "completed", conclusion: "failure" }];
      const success = report(check(), retry, jobs, marks, first);
      assert.equal(first.environment.warmed_by, null);
      assert.equal(first.environment.fetch, "unknown");
      assert.equal(success.environment.warmed_by, "lint.clippy");
      assert.equal(success.environment.fetch, "downloads");
      assert.equal(success.retry_of.job, first.job);
      assert.match(render(success), /Retry of: 10\/20 attempt 1/);
      assert.equal(sample(success, "ci.retry_pass").value, 1);
      assert.equal(sample(success, "ci.retry_pass").total, 1);
      assert.equal(sample(success, "ci.not_retried").value, 0);
      const failed = report(check(true), retry, jobs, marks, first);
      assert.equal(sample(failed, "ci.retry_pass").value, 0);
      assert.equal(failed.outcome.exit_code, 1);
      const setup = check();
      setup.outcome = replay([[0, 3, "start setup.tools"]], 127).outcome;
      assert.equal(sample(report(setup, retry, jobs, marks, first), "ci.retry_pass").reason, "no-confirmed-retry");
      const changed = report(check(), { ...retry, image: "b".repeat(64) }, jobs, marks, first);
      assert.equal(changed.retry_of, null);
      assert.equal(sample(changed, "ci.retry_pass").status, "skipped");
      const otherHost = check();
      otherHost.environment.cpus++;
      assert.equal(report(otherHost, retry, jobs, marks, first).retry_of, null);
      assert.equal(report(check(), retry, [], marks, first).retry_of, null);
    });

    function reporter(t, targetOrigin = "empty") {
      const cwd = fs.mkdtempSync(path.join(os.tmpdir(), "dx-report-"));
      t.after(() => fs.rmSync(cwd, { recursive: true, force: true }));
      const local = check(true);
      local.environment.target_origin = targetOrigin;
      fs.mkdirSync(path.join(cwd, "target/dx"), { recursive: true });
      fs.writeFileSync(path.join(cwd, "target/dx", local.evidence), JSON.stringify(local));
      function publish(attempt, revision, summary, cacheKey = "") {
        const tmp = path.join(cwd, attempt);
        fs.mkdirSync(tmp);
        return spawnSync(process.execPath, [require.resolve("../dx/ci"), "report"], {
          cwd, encoding: "utf8", env: {
            GITHUB_REPOSITORY: identity.repo, GITHUB_SHA: revision, GITHUB_RUN_ID: "10", GITHUB_RUN_ATTEMPT: "1",
            DX_JOB: "20", DX_CHECK: "failure", RUNNER_TEMP: tmp, GITHUB_STEP_SUMMARY: path.join(cwd, summary),
            DX_CARGO_CACHE_KEY: cacheKey,
          },
        });
      }
      return { cwd, publish };
    }

    it("distinguishes restored dependencies from cold or unexplained build directories", (t) => {
      const key = `cargo-deps-v1-Linux-X64-${"a".repeat(64)}`;
      for (const [start, matched, expected] of [
        ["existing", key, "restored"], ["empty", "", "empty"],
        ["existing", "", "existing"], ["empty", key, "unknown"],
      ]) {
        const { cwd, publish } = reporter(t, start);
        const result = publish("run", identity.revision, "summary", matched);
        assert.equal(result.status, 0, result.stderr);
        const dir = path.join(cwd, "run", "dx-ci");
        assert.equal(read(path.join(dir, "check.json")).environment.target_origin, expected);
        assert.equal(fs.readFileSync(path.join(dir, "details.txt"), "utf8").includes(key), Boolean(matched));
      }
    });

    it("identifies the pinned base and both recipe files independently of the runner", (t) => {
      const { cwd, publish } = reporter(t);
      const dir = path.join(cwd, ".devcontainer");
      fs.mkdirSync(dir);
      function build(name, base, command = "make", user = "node") {
        fs.writeFileSync(path.join(dir, "Dockerfile"), `FROM ${base}\nRUN ${command}\n`);
        fs.writeFileSync(path.join(dir, "devcontainer.json"), JSON.stringify({
          build: { dockerfile: "Dockerfile" }, remoteUser: user,
        }));
        const result = publish(name, identity.revision, "summary");
        assert.equal(result.status, 0, result.stderr);
        return read(path.join(cwd, name, "dx-ci/check.json"));
      }
      const base = `node:24@sha256:${"a".repeat(64)}`;
      const image = build("first", base).environment.image;
      assert.match(image, /^[a-f0-9]{64}$/);
      assert.equal(build("repeat", base).environment.image, image);
      assert.notEqual(build("base", `node:24@sha256:${"b".repeat(64)}`).environment.image, image);
      assert.notEqual(build("recipe", base, "make all").environment.image, image);
      assert.notEqual(build("config", base, "make", "other").environment.image, image);
      const unpinned = build("tag", "node:24");
      assert.equal(unpinned.environment.image, null);
      assert.equal(sample(unpinned, "ci.image").status, "missing");
    });

    it("replays a failed check offline, retains evidence on summary failure and rejects substituted input", (t) => {
      const { cwd, publish } = reporter(t);
      assert.equal(publish("first", identity.revision, "summary").status, 0);
      const record = read(path.join(cwd, "first/dx-ci/check.json"));
      assert.ok(fs.readFileSync(path.join(cwd, "summary"), "utf8").includes(render(record)));
      assert.equal(record.outcome.exit_code, 1);
      assert.equal(sample(record, "ci.queue").status, "missing");
      assert.notEqual(publish("second", identity.revision, ".").status, 0);
      assert.deepEqual(read(path.join(cwd, "second/dx-ci/check.json")), record);
      const details = (attempt) => fs.readFileSync(path.join(cwd, attempt, "dx-ci/details.txt"), "utf8");
      assert.equal(details("second"), details("first"));
      assert.notEqual(publish("wrong", identity.head, "summary").status, 0);
      assert.ok(!fs.existsSync(path.join(cwd, "wrong/dx-ci/check.json")));
    });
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
