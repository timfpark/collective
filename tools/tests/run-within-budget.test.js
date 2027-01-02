"use strict";

const assert = require("node:assert/strict");
const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { describe, it } = require("node:test");

const { parseArgs, runWithinBudget } = require("../run-within-budget");

const REPO_ROOT = path.resolve(__dirname, "..", "..");
const RUNNER_BIN = path.join(REPO_ROOT, "tools", "run-within-budget");
const CHECK_SCRIPT = path.join(REPO_ROOT, "tools", "check");

function writeExecutable(filePath, content) {
  fs.mkdirSync(path.dirname(filePath), { recursive: true });
  fs.writeFileSync(filePath, content, "utf8");
  fs.chmodSync(filePath, 0o755);
}

function makeFakeClock(timesNs) {
  let idx = 0;
  return () => {
    const value = timesNs[Math.min(idx, timesNs.length - 1)];
    idx += 1;
    return value;
  };
}

function makeBufferStream() {
  const chunks = [];
  return {
    write(chunk) {
      chunks.push(String(chunk));
    },
    toString() {
      return chunks.join("");
    },
  };
}

function withTempCheckRepo(fn) {
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "collective-budget-test-"));
  const repoDir = path.join(tmpRoot, "repo");
  const fakeBinDir = path.join(tmpRoot, "bin");
  const logFile = path.join(tmpRoot, "cargo.log");
  fs.mkdirSync(repoDir, { recursive: true });
  fs.mkdirSync(fakeBinDir, { recursive: true });

  fs.mkdirSync(path.join(repoDir, "tools"), { recursive: true });
  fs.copyFileSync(CHECK_SCRIPT, path.join(repoDir, "tools", "check"));
  fs.chmodSync(path.join(repoDir, "tools", "check"), 0o755);
  fs.copyFileSync(RUNNER_BIN, path.join(repoDir, "tools", "run-within-budget"));
  fs.chmodSync(path.join(repoDir, "tools", "run-within-budget"), 0o755);

  writeExecutable(path.join(repoDir, "tools", "check-markdown-links"), "#!/bin/sh\nexit 0\n");
  writeExecutable(path.join(repoDir, "tools", "check-doc-indexes"), "#!/bin/sh\nexit 0\n");
  writeExecutable(
    path.join(repoDir, "tools", "check-workspace-deps"),
    [
      "#!/bin/sh",
      'printf \'{"has_members":true,"has_non_isolated_members":true,"has_default_members":true,"no_std":[],"strict_clippy":[],"edge_clippy_all_features":[],"edge_clippy_custom":[]}\'',
      "",
    ].join("\n")
  );

  fs.mkdirSync(path.join(repoDir, "crates", "collective-sim-cli"), { recursive: true });
  fs.mkdirSync(path.join(repoDir, "scenarios", "smoke"), { recursive: true });
  fs.mkdirSync(path.join(repoDir, "scenarios", "profiles"), { recursive: true });
  fs.mkdirSync(path.join(repoDir, "scorecard", "baselines"), { recursive: true });
  fs.writeFileSync(path.join(repoDir, "scorecard", "baselines", "smoke.json"), "{}\n", "utf8");
  fs.writeFileSync(path.join(repoDir, "scorecard", "thresholds.json"), "{}\n", "utf8");
  fs.writeFileSync(path.join(repoDir, "README.md"), "# Test\n", "utf8");

  for (const tool of ["markdownlint-cli2", "rustc", "rustfmt"]) {
    writeExecutable(path.join(fakeBinDir, tool), "#!/bin/sh\nexit 0\n");
  }

  writeExecutable(
    path.join(fakeBinDir, "cargo"),
    [
      `#!${process.execPath}`,
      '"use strict";',
      'const fs = require("node:fs");',
      'const path = require("node:path");',
      'const args = process.argv.slice(2);',
      'const logPath = process.env.FAKE_CARGO_LOG;',
      'if (logPath) {',
      '  fs.appendFileSync(logPath, JSON.stringify(args) + "\\n", "utf8");',
      '}',
      'if (args[0] === "test" && process.env.COLLECTIVE_PR_CAPTURE_DIR) {',
      '  const dir = process.env.COLLECTIVE_PR_CAPTURE_DIR;',
      '  if (process.env.FAKE_TEST_MODE !== "skip-audit") {',
      '    fs.writeFileSync(path.join(dir, "scoped_sessions.checked"), "", { flag: "wx" });',
      '  }',
      '  fs.writeFileSync(path.join(dir, "install_to_first_page_steps.json"), "{}", { flag: "wx" });',
      '}',
      'if (args[0] === "test" && process.env.FAKE_TEST_MODE) {',
      '  const failed = process.env.FAKE_TEST_MODE === "fail";',
      '  fs.writeSync(2, "Finished `test` profile [unoptimized] target(s) in 0.01s\\n");',
      '  fs.writeSync(2, "Running crates/collective-sim-cli/tests/probe.rs (target/debug/deps/probe-01)\\n");',
      '  fs.writeSync(1, `test probe ... ${failed ? "FAILED" : "ok"}\\n`);',
      '  fs.writeSync(1, `test result: ${failed ? "FAILED" : "ok"}. finished in 0.02s\\n`);',
      '  process.exitCode = failed ? 37 : 0;',
      '  return;',
      '}',
      'if (args.includes("check-pr")) {',
      '  const dir = args[args.indexOf("--walkthrough-dir") + 1];',
      '  fs.readFileSync(path.join(dir, "install_to_first_page_steps.json"));',
      '  if (process.env.FAKE_PRODUCT_MODE === "fail") {',
      '    process.stderr.write("error: [INVARIANT_FAIL] unexpected peer request\\n");',
      '    process.exit(23);',
      '  }',
      '  process.stdout.write("PR product evidence: performance advisory\\n");',
      '  return;',
      '}',
      'const isSmoke = args.includes("smoke");',
      'const isCompare = args.includes("compare");',
      'const isHistory = args.includes("history");',
      'const isFiltered = args.includes("--scenario");',
      'if (isHistory) {',
      '  const mode = process.env.FAKE_HISTORY_MODE || "pass";',
      '  if (mode === "fail") {',
      '    process.stderr.write("error: scorecard history ledger out of sync\\n");',
      '    process.exit(9);',
      '  }',
      '  process.stdout.write("Verified scorecard/HISTORY.md is in sync.\\n");',
      '  process.exit(0);',
      '}',
      'if (isSmoke && !isFiltered) {',
      '  const mode = process.env.FAKE_SMOKE_MODE || "pass";',
      '  if (mode === "fail") {',
      '    process.stderr.write("error: simulated smoke invariant failure\\n");',
      '    process.exit(42);',
      '  }',
      '  process.stdout.write("smoke-summary-should-be-hidden\\n");',
      '  if (mode === "slow") {',
      '    const delayMs = Number(process.env.FAKE_SMOKE_DELAY_MS || "120");',
      '    setTimeout(() => process.exit(0), delayMs);',
      '    return;',
      '  }',
      '}',
      'if (isCompare) {',
      '  const mode = process.env.FAKE_COMPARE_MODE || "pass";',
      '  const finishCompare = () => {',
      '    if (mode === "fail") {',
      '      process.stdout.write("## Collective Scorecard Comparison (Stage 2)\\n| ttfp_p50_ms | `FLOOR_FAIL` |\\n");',
      '      process.stderr.write("error: simulated Stage 2 floor failure\\n");',
      '      process.exit(7);',
      '    }',
      '    process.stdout.write("## Collective Scorecard Comparison (Stage 2)\\nOverall Verdict: `PASS`\\n");',
      '    process.exit(0);',
      '  };',
      '  if (mode === "slow") {',
      '    const delayMs = Number(process.env.FAKE_COMPARE_DELAY_MS || "120");',
      '    setTimeout(finishCompare, delayMs);',
      '    return;',
      '  }',
      '  finishCompare();',
      '  return;',
      '}',
      'process.exit(0);',
      "",
    ].join("\n")
  );

  try {
    return fn({ repoDir, fakeBinDir, logFile });
  } finally {
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  }
}

describe("run-within-budget unit behavior", () => {
  it("passes at and below the exact 120s monotonic boundary", () => {
    const parsed = parseArgs([
      "--max-seconds",
      "120",
      "--label",
      "PR smoke suite",
      "--",
      "cargo",
      "run",
    ]);
    const stderr = makeBufferStream();
    const outcome = runWithinBudget(parsed, {
      nowNs: makeFakeClock([1_000_000_000n, 121_000_000_000n]),
      spawnSyncFn: () => ({ status: 0, signal: null, error: null }),
      stderr,
    });
    assert.equal(outcome.exitCode, 0);
    assert.equal(outcome.exceededBudget, false);
    assert.equal(stderr.toString(), "");
  });

  it("fails with a clear diagnostic when elapsed monotonic time exceeds budget", () => {
    const parsed = parseArgs([
      "--max-seconds",
      "120",
      "--label",
      "PR smoke suite",
      "--",
      "cargo",
      "run",
    ]);
    const stderr = makeBufferStream();
    const outcome = runWithinBudget(parsed, {
      nowNs: makeFakeClock([10_000_000_000n, 160_250_000_000n]),
      spawnSyncFn: () => ({ status: 0, signal: null, error: null }),
      stderr,
    });
    assert.equal(outcome.exitCode, 1);
    assert.equal(outcome.exceededBudget, true);
    assert.match(
      stderr.toString(),
      /error: PR smoke suite exceeded runtime budget: 150\.250s > 120\.000s/
    );
  });

  it("distinguishes sub-millisecond overruns in the diagnostic message", () => {
    const parsed = parseArgs([
      "--max-seconds",
      "120",
      "--label",
      "PR smoke suite",
      "--",
      "cargo",
    ]);
    const stderr = makeBufferStream();
    const outcome = runWithinBudget(parsed, {
      nowNs: makeFakeClock([0n, 120_000_000_001n]),
      spawnSyncFn: () => ({ status: 0, signal: null, error: null }),
      stderr,
    });
    assert.equal(outcome.exitCode, 1);
    assert.equal(outcome.exceededBudget, true);
    assert.match(
      stderr.toString(),
      /120\.000000001s > 120\.000000000s/
    );
  });

  it("preserves non-zero command exit code even when the command also ran over budget", () => {
    const parsed = parseArgs([
      "--max-seconds",
      "120",
      "--label",
      "PR smoke suite",
      "--",
      "cargo",
    ]);
    const stderr = makeBufferStream();
    const outcome = runWithinBudget(parsed, {
      nowNs: makeFakeClock([0n, 150_000_000_000n]),
      spawnSyncFn: () => ({ status: 2, signal: null, error: null }),
      stderr,
    });
    assert.equal(outcome.exitCode, 2);
    assert.equal(outcome.exceededBudget, true);
    assert.equal(stderr.toString(), "");
  });

  it("reports spawn errors and signal terminations cleanly", () => {
    const parsed = parseArgs(["--max-seconds", "10", "--label", "smoke", "--", "missing-bin"]);

    const errStream = makeBufferStream();
    const enoent = runWithinBudget(parsed, {
      nowNs: makeFakeClock([0n, 1_000_000n]),
      spawnSyncFn: () => ({
        status: null,
        signal: null,
        error: Object.assign(new Error("spawn missing-bin ENOENT"), { code: "ENOENT" }),
      }),
      stderr: errStream,
    });
    assert.equal(enoent.exitCode, 127);
    assert.match(errStream.toString(), /failed to execute smoke \(missing-bin\)/);

    const sigStream = makeBufferStream();
    const sigterm = runWithinBudget(parsed, {
      nowNs: makeFakeClock([0n, 2_500_000_000n]),
      spawnSyncFn: () => ({ status: null, signal: "SIGTERM", error: null }),
      stderr: sigStream,
    });
    assert.equal(sigterm.exitCode, 128 + os.constants.signals.SIGTERM);
    assert.match(sigStream.toString(), /terminated by signal SIGTERM after 2\.500s/);
  });
});

describe("tools/run-within-budget CLI", () => {
  it("succeeds and preserves stdout when command finishes within budget", () => {
    const res = spawnSync(
      RUNNER_BIN,
      [
        "--max-seconds",
        "30",
        "--label",
        "fast check",
        "--",
        process.execPath,
        "-e",
        'process.stdout.write("smoke-ok\\n");',
      ],
      { encoding: "utf8" }
    );
    assert.equal(res.status, 0, res.stderr);
    assert.equal(res.stdout, "smoke-ok\n");
    assert.equal(res.stderr, "");
  });

  it("fails with a diagnostic when command exceeds a short sub-second budget", () => {
    const res = spawnSync(
      RUNNER_BIN,
      [
        "--max-seconds",
        "0.04",
        "--label",
        "PR smoke suite",
        "--",
        process.execPath,
        "-e",
        "setTimeout(() => {}, 120);",
      ],
      { encoding: "utf8" }
    );
    assert.equal(res.status, 1);
    assert.match(
      res.stderr,
      /error: PR smoke suite exceeded runtime budget: 0\.\d+s > 0\.040s/
    );
  });

  it("preserves child exit code and stderr when the wrapped command fails", () => {
    const res = spawnSync(
      RUNNER_BIN,
      [
        "--max-seconds",
        "30",
        "--label",
        "PR smoke suite",
        "--",
        process.execPath,
        "-e",
        'process.stderr.write("error: safety invariant failed\\n"); process.exit(37);',
      ],
      { encoding: "utf8" }
    );
    assert.equal(res.status, 37);
    assert.match(res.stderr, /error: safety invariant failed/);
    assert.doesNotMatch(res.stderr, /exceeded runtime budget/);
  });

  it("rejects invalid CLI arguments with exit code 2", () => {
    for (const badArgs of [
      ["--", process.execPath, "-e", ""],
      ["--max-seconds", "0", "--", process.execPath, "-e", ""],
      ["--max-seconds", "-5", "--", process.execPath, "-e", ""],
      ["--max-seconds", "not-a-number", "--", process.execPath, "-e", ""],
      ["--max-seconds", "10"],
    ]) {
      const res = spawnSync(RUNNER_BIN, badArgs, { encoding: "utf8" });
      assert.equal(res.status, 2, `expected exit 2 for args ${JSON.stringify(badArgs)}`);
      assert.match(res.stderr, /^error: /);
    }
  });
});

describe("tools/check PR smoke runtime budget integration", () => {
  it("observes one unchanged cargo test, reuses the smoke timer and preserves failures even without a writable report", () => {
    withTempCheckRepo(({ repoDir, fakeBinDir, logFile }) => {
      fs.cpSync(path.join(REPO_ROOT, "tools", "dx"), path.join(repoDir, "tools", "dx"), { recursive: true });
      const dir = path.join(repoDir, "target", "dx");
      const env = {
        ...process.env, PATH: `${fakeBinDir}${path.delimiter}${process.env.PATH}`,
        FAKE_CARGO_LOG: logFile, FAKE_TEST_MODE: "pass",
      };
      delete env.COLLECTIVE_DX;
      const run = (extra = {}) => {
        fs.writeFileSync(logFile, "");
        const res = spawnSync("./tools/check", [], { cwd: repoDir, encoding: "utf8", env: { ...env, ...extra } });
        const calls = fs.readFileSync(logFile, "utf8").trim().split("\n").map((line) => JSON.parse(line));
        assert.deepEqual(calls.filter(([cmd]) => cmd === "test"), [["test", "--locked"]]);
        const candidate = calls.find((args) => args.includes("smoke"))?.at(-1);
        const visits = calls.find((args) => args.includes("check-pr"))?.at(-1);
        if (visits) assert.ok(!fs.existsSync(visits), "test captures must be temporary");
        const normalize = (arg) => arg === candidate ? "<candidate>" : arg === visits ? "<visits>" : arg;
        return { ...res, calls: calls.map((args) => args.map(normalize)) };
      };
      const plain = run({ COLLECTIVE_DX: "0" });
      assert.equal(plain.status, 0, plain.stderr);
      assert.equal(fs.existsSync(dir), false);
      const timed = run();
      assert.equal(timed.status, plain.status, timed.stderr);
      assert.deepEqual(timed.calls, plain.calls);
      assert.equal(timed.stdout, plain.stdout);
      assert.match(timed.stderr, /collective\.dx v1/);
      const file = path.join(dir, fs.readdirSync(dir)[0]);
      const report = JSON.parse(fs.readFileSync(file, "utf8"));
      assert.ok(report.samples.some((s) => s.metric === "smoke.compare" && s.value > 0));
      const read = spawnSync(process.execPath, ["tools/dx", file, file], { cwd: repoDir, encoding: "utf8" });
      assert.equal(read.status, 0, read.stderr);
      assert.equal(read.stdout.match(/collective\.dx v1/g).length, 1);

      const failed = run({ FAKE_TEST_MODE: "fail" });
      assert.equal(failed.status, 37, failed.stderr);
      assert.match(failed.stderr, /assertion, exit 37.*diagnostic only/);
      assert.match(failed.stderr, /collective-sim-cli:probe::probe/);
      assert.ok(!failed.calls.some((args) => args.includes("smoke")));
      fs.renameSync(dir, `${dir}-saved`);
      fs.writeFileSync(dir, "not a directory");
      const noReport = run({ FAKE_SMOKE_MODE: "fail" });
      assert.equal(noReport.status, 42, noReport.stderr);
      assert.match(noReport.stderr, /could not save record; summary only/);
    });
  });

  function installShortBudgetWrapper(repoDir, invokedBudgetLog, shortBudgetSeconds) {
    // Wrap the real run-within-budget inside the temp repo to assert tools/check
    // requests the exact 120s budget once, then exercise the real overrun path
    // with a short sub-second budget so the test completes in milliseconds.
    writeExecutable(
      path.join(repoDir, "tools", "run-within-budget"),
      [
        `#!${process.execPath}`,
        '"use strict";',
        'const { spawnSync } = require("node:child_process");',
        'const fs = require("node:fs");',
        'const argv = process.argv.slice(2);',
        `fs.appendFileSync(${JSON.stringify(invokedBudgetLog)}, JSON.stringify(argv) + "\\n", "utf8");`,
        'const idx = argv.indexOf("--max-seconds");',
        'if (idx === -1 || argv[idx + 1] !== "120") {',
        '  process.stderr.write("test assertion failed: expected --max-seconds 120\\n");',
        '  process.exit(99);',
        '}',
        'const forwarded = [...argv];',
        `forwarded[idx + 1] = ${JSON.stringify(String(shortBudgetSeconds))};`,
        `const res = spawnSync(${JSON.stringify(RUNNER_BIN)}, forwarded, { stdio: "inherit" });`,
        'process.exit(res.status ?? 1);',
        "",
      ].join("\n")
    );
  }

  it("checks test captures, unfiltered smoke and Stage 2 compare in one shared budget", () => {
    withTempCheckRepo(({ repoDir, fakeBinDir, logFile }) => {
      const res = spawnSync(path.join(repoDir, "tools", "check"), [], {
        cwd: repoDir,
        encoding: "utf8",
        env: {
          ...process.env,
          PATH: `${fakeBinDir}${path.delimiter}${process.env.PATH || ""}`,
          FAKE_CARGO_LOG: logFile,
          FAKE_SMOKE_MODE: "pass",
          FAKE_COMPARE_MODE: "pass",
        },
      });
      assert.equal(res.status, 0, `stdout:\n${res.stdout}\nstderr:\n${res.stderr}`);
      assert.match(res.stdout, /Required privacy audit: scoped_sessions/);
      assert.match(res.stdout, /PR product evidence: performance advisory/);
      assert.match(res.stdout, /## Collective Scorecard Comparison \(Stage 2\)/);
      assert.doesNotMatch(res.stdout, /smoke-summary-should-be-hidden/);

      const calls = fs
        .readFileSync(logFile, "utf8")
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line));
      const runs = calls.filter(([cmd]) => cmd === "run").map((args) => args.slice(args.indexOf("--") + 1));
      assert.deepEqual(runs.map(([cmd]) => cmd), ["product-evidence", "smoke", "compare"]);
      assert.deepEqual(runs[0].slice(0, -1), ["product-evidence", "check-pr", "--walkthrough-dir"]);
      assert.ok(!fs.existsSync(runs[0].at(-1)));
      const smokeAndCompare = calls.filter(
        (args) => args.includes("smoke") || args.includes("compare")
      );
      assert.equal(smokeAndCompare.length, 2);
      assert.ok(
        smokeAndCompare[0].includes("smoke") &&
          !smokeAndCompare[0].includes("--scenario") &&
          !smokeAndCompare[0].includes("--seeds") &&
          smokeAndCompare[0].includes("--output"),
        "unfiltered smoke should write candidate output"
      );
      const smoke = smokeAndCompare[0];
      const jobs = smoke.indexOf("--jobs");
      assert.ok(jobs > smoke.indexOf("smoke"), "pass the worker count to the simulator, not Cargo");
      assert.equal(smoke[jobs + 1], String(Math.min(8, os.availableParallelism())));
      assert.ok(
        smokeAndCompare[1].includes("compare") &&
          smokeAndCompare[1].includes("scorecard/baselines/smoke.json") &&
          smokeAndCompare[1].includes("scorecard/thresholds.json"),
        "second invocation should compare against Stage 2 smoke baseline and thresholds"
      );
    });
  });

  it("blocks a skipped scoped audit or failed product check before any Stage 2 verdict", () => {
    withTempCheckRepo(({ repoDir, fakeBinDir, logFile }) => {
      for (const [fault, status, message] of [
        [{ FAKE_TEST_MODE: "skip-audit" }, 1, /missing scoped_sessions audit coverage/],
        [{ FAKE_PRODUCT_MODE: "fail" }, 23, /unexpected peer request/],
      ]) {
        fs.writeFileSync(logFile, "");
        const res = spawnSync("./tools/check", [], {
          cwd: repoDir, encoding: "utf8",
          env: {
            ...process.env, PATH: `${fakeBinDir}${path.delimiter}${process.env.PATH}`,
            COLLECTIVE_DX: "0", FAKE_CARGO_LOG: logFile, ...fault,
          },
        });
        assert.equal(res.status, status, res.stderr);
        assert.match(res.stderr, /\[INVARIANT_FAIL\]/);
        assert.match(res.stderr, message);
        assert.doesNotMatch(res.stdout, /PASS|TARGET_MET|IMPROVED/);
        const calls = fs.readFileSync(logFile, "utf8").trim().split("\n").map((line) => JSON.parse(line));
        assert.ok(!calls.some((args) => args.includes("smoke") || args.includes("compare")));
        const product = calls.find((args) => args.includes("check-pr"));
        if (product) assert.ok(!fs.existsSync(product.at(-1)), "remove failed captures too");
      }
    });
  });

  it("preserves smoke CLI failure and stops before Stage 2 compare", () => {
    withTempCheckRepo(({ repoDir, fakeBinDir, logFile }) => {
      const res = spawnSync(path.join(repoDir, "tools", "check"), [], {
        cwd: repoDir,
        encoding: "utf8",
        env: {
          ...process.env,
          PATH: `${fakeBinDir}${path.delimiter}${process.env.PATH || ""}`,
          FAKE_CARGO_LOG: logFile,
          FAKE_SMOKE_MODE: "fail",
        },
      });
      assert.equal(res.status, 42);
      assert.match(res.stderr, /error: simulated smoke invariant failure/);
      assert.doesNotMatch(res.stderr, /exceeded runtime budget/);

      const calls = fs
        .readFileSync(logFile, "utf8")
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line));
      assert.ok(!calls.some((args) => args.includes("compare")), "compare must not run after smoke failure");
    });
  });

  it("preserves Markdown stdout and non-zero exit when Stage 2 compare fails", () => {
    withTempCheckRepo(({ repoDir, fakeBinDir, logFile }) => {
      const res = spawnSync(path.join(repoDir, "tools", "check"), [], {
        cwd: repoDir,
        encoding: "utf8",
        env: {
          ...process.env,
          PATH: `${fakeBinDir}${path.delimiter}${process.env.PATH || ""}`,
          FAKE_CARGO_LOG: logFile,
          FAKE_SMOKE_MODE: "pass",
          FAKE_COMPARE_MODE: "fail",
        },
      });
      assert.equal(res.status, 7);
      assert.match(res.stdout, /## Collective Scorecard Comparison \(Stage 2\)/);
      assert.match(res.stdout, /FLOOR_FAIL/);
      assert.match(res.stderr, /error: simulated Stage 2 floor failure/);
      assert.doesNotMatch(res.stderr, /exceeded runtime budget/);
    });
  });

  it("passes --max-seconds 120 and fails when combined smoke and delayed compare exceed budget", () => {
    withTempCheckRepo(({ repoDir, fakeBinDir, logFile }) => {
      const invokedBudgetLog = path.join(path.dirname(logFile), "budget-args.jsonl");
      installShortBudgetWrapper(repoDir, invokedBudgetLog, "0.12");

      const res = spawnSync(path.join(repoDir, "tools", "check"), [], {
        cwd: repoDir,
        encoding: "utf8",
        env: {
          ...process.env,
          PATH: `${fakeBinDir}${path.delimiter}${process.env.PATH || ""}`,
          FAKE_CARGO_LOG: logFile,
          FAKE_SMOKE_MODE: "slow",
          FAKE_SMOKE_DELAY_MS: "70",
          FAKE_COMPARE_MODE: "slow",
          FAKE_COMPARE_DELAY_MS: "80",
        },
      });
      assert.equal(res.status, 1);
      assert.match(res.stdout, /## Collective Scorecard Comparison \(Stage 2\)/);
      assert.match(
        res.stderr,
        /error: PR smoke suite exceeded runtime budget: 0\.\d+s > 0\.120s/
      );

      const budgetInvocations = fs
        .readFileSync(invokedBudgetLog, "utf8")
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line));
      assert.equal(
        budgetInvocations.length,
        1,
        "smoke and compare must share a single run-within-budget invocation"
      );
      assert.equal(budgetInvocations[0][0], "--max-seconds");
      assert.equal(budgetInvocations[0][1], "120");
      assert.match(budgetInvocations[0].join(" "), /product-evidence check-pr/);

      const calls = fs
        .readFileSync(logFile, "utf8")
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line));
      assert.ok(calls.some((args) => args.includes("smoke")), "smoke should have run");
      assert.ok(calls.some((args) => args.includes("compare")), "compare should have run inside shared budget");
    });
  });

  it("fails the shared 120s budget when smoke alone exceeds the budget", () => {
    withTempCheckRepo(({ repoDir, fakeBinDir, logFile }) => {
      const invokedBudgetLog = path.join(path.dirname(logFile), "budget-args-smoke.jsonl");
      installShortBudgetWrapper(repoDir, invokedBudgetLog, "0.04");

      const res = spawnSync(path.join(repoDir, "tools", "check"), [], {
        cwd: repoDir,
        encoding: "utf8",
        env: {
          ...process.env,
          PATH: `${fakeBinDir}${path.delimiter}${process.env.PATH || ""}`,
          FAKE_CARGO_LOG: logFile,
          FAKE_SMOKE_MODE: "slow",
          FAKE_SMOKE_DELAY_MS: "120",
          FAKE_COMPARE_MODE: "pass",
        },
      });
      assert.equal(res.status, 1);
      assert.match(
        res.stderr,
        /error: PR smoke suite exceeded runtime budget: 0\.\d+s > 0\.040s/
      );
    });
  });

  it("verifies scorecard/HISTORY.md sync when records exist and fails on drift", () => {
    withTempCheckRepo(({ repoDir, fakeBinDir, logFile }) => {
      // Without records or HISTORY.md, history --check is skipped.
      const resNoRecords = spawnSync(path.join(repoDir, "tools", "check"), [], {
        cwd: repoDir,
        encoding: "utf8",
        env: {
          ...process.env,
          PATH: `${fakeBinDir}${path.delimiter}${process.env.PATH || ""}`,
          FAKE_CARGO_LOG: logFile,
        },
      });
      assert.equal(resNoRecords.status, 0, resNoRecords.stderr);
      const callsBefore = fs
        .readFileSync(logFile, "utf8")
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line));
      assert.ok(
        !callsBefore.some((args) => args.includes("history")),
        "history --check should not run when no records or HISTORY.md exist"
      );

      // With a committed milestone record, tools/check invokes history --check.
      fs.mkdirSync(path.join(repoDir, "scorecard", "records"), { recursive: true });
      fs.writeFileSync(
        path.join(repoDir, "scorecard", "records", "0001-stage1-baseline.json"),
        "{}\n",
        "utf8"
      );
      fs.writeFileSync(logFile, "", "utf8");
      const resPass = spawnSync(path.join(repoDir, "tools", "check"), [], {
        cwd: repoDir,
        encoding: "utf8",
        env: {
          ...process.env,
          PATH: `${fakeBinDir}${path.delimiter}${process.env.PATH || ""}`,
          FAKE_CARGO_LOG: logFile,
          FAKE_HISTORY_MODE: "pass",
        },
      });
      assert.equal(resPass.status, 0, resPass.stderr);
      const callsAfter = fs
        .readFileSync(logFile, "utf8")
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line));
      const historyCall = callsAfter.find((args) => args.includes("history"));
      assert.ok(historyCall, "expected tools/check to invoke collective-sim-cli history");
      assert.ok(historyCall.includes("--check"), "tools/check must pass --check");
      assert.ok(historyCall.includes("scorecard/HISTORY.md"));

      // Drift causes tools/check to fail non-zero without mutating Git state.
      const resDrift = spawnSync(path.join(repoDir, "tools", "check"), [], {
        cwd: repoDir,
        encoding: "utf8",
        env: {
          ...process.env,
          PATH: `${fakeBinDir}${path.delimiter}${process.env.PATH || ""}`,
          FAKE_CARGO_LOG: logFile,
          FAKE_HISTORY_MODE: "fail",
        },
      });
      assert.equal(resDrift.status, 9);
      assert.match(resDrift.stderr, /scorecard history ledger out of sync/);
    });
  });
});
