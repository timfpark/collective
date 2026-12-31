"use strict";

const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { test } = require("node:test");
const { compare, read } = require("../dx");
const { record: build } = require("../dx/benchmark");
const { sample, workloads } = require("../dx/benchmark/build");
const { observe } = require("../dx/check");
const { Check } = require("../dx/collector");
const { history: mainHistory, publish } = require("../dx/history");
const { advance, table } = require("../dx/trends");

const sha = (n) => n.toString(16).padStart(8, "0") + "a".repeat(32);
const ms = (value, metric = "test.build") => sample(metric, "workspace", value, "ms");
const window = (make) => Array.from({ length: 20 }, (_, i) => make(i + 1));
const template = new Check().finish(60000, 0);
const environment = {
  ...template.environment, os: "linux", arch: "x64", cpus: 4, target: "host", runner: "ubuntu-latest",
  image: "a".repeat(64), jobs: null, test_threads: null, fetch: "downloads", target_origin: "empty",
  warmed_by: "lint.clippy", incremental: "default", rustc: "1.100.0", cargo: "1.100.0", node: "24.22.3",
  rustfmt: "1.11.0", clippy: "0.1.100", markdownlint: "0.24.2",
};

function check(n, value = 60000) {
  return {
    ...template, source: "actions", revision: sha(n), time: new Date(n * 1000).toISOString(),
    run: String(n), job: String(1000 + n), evidence: "details.txt", samples: [ms(value)],
    environment: { ...environment, lockfile: n.toString(16).padStart(64, "0") },
  };
}

function scratch(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "dx-trends-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  return dir;
}

test("only first, complete, comparable observations on distinct main revisions fill the window", () => {
  const history = window((n) => check(n)).slice(0, 19);
  const candidate = check(40, 78000);
  const other = [
    history[0], { ...check(20, 1), revision: sha(1) }, { ...check(21), source: "local" },
    { ...check(22), attempt: 2 }, { ...check(23), pr: 2, head: sha(22) },
    { ...check(24), outcome: new Check().finish(300, 1).outcome },
    { ...check(25), environment: { ...environment, fetch: "unknown" } },
    { ...check(26), samples: [ms(1), { metric: "collector", scope: "workspace", status: "partial", reason: "limit" }] },
    { ...check(27), invocation: "coverage" }, check(41),
  ];
  const warming = compare(candidate, [...history, ...other]);
  assert.match(warming, /19\/20 samples/);
  assert.match(warming, /1 retry.*1 not main.*1 failed run.*1 unknown conditions.*1 incomplete run/);
  assert.doesNotMatch(warming, /unconfirmed|improvement/);
  const full = compare(candidate, [...other, ...history, check(28, 1000000)]);
  assert.match(full, /60 s .*78 s.*\+18 s \(\+30%\).*unconfirmed.*\[suite rankings: details\.txt\]\(\.\/details\.txt\)/);
  assert.match(compare(check(42, 1), [...history, ...window((n) => check(n + 20, 75000))]), /75 s \(initial 60 s\)/);
});

test("a condition change breaks the series, including when the old conditions return", () => {
  const history = window((n) => check(n));
  for (const [field, value] of [["image", "b".repeat(64)], ["rustc", "1.101.0"], ["runner", "other"],
    ["jobs", 2], ["test_threads", 8], ["cpus", 8], ["target_origin", "existing"]]) {
    const next = { ...check(21), environment: { ...environment, [field]: value } };
    assert.match(compare(next, history), new RegExp(`Baseline break: environment.${field}`));
    assert.match(compare(check(22), [...history, next]), /0\/20 samples/);
  }
  const changed = { ...check(21), recipe: { ...template.recipe, features: "extra" } };
  assert.match(compare(changed, history), /Baseline break: recipe.features/);
  const serialSmoke = history.map((run) => ({ ...run, recipe: { ...run.recipe, version: 1 } }));
  assert.match(compare(check(21), serialSmoke), /Baseline break: recipe.version/);
  assert.match(compare({ ...check(21), environment: { ...environment, image: null } }, history), /unknown conditions/);
});

test("slowdowns require both inclusive margins and independent comparable repeats paired with the base", () => {
  const history = window((n) => check(n));
  const candidate = { ...check(21, 78000), pr: 1, head: sha(120), base: sha(20) };
  function pairs(a, b, base = 60000) {
    return [a, b].map((value, i) => [
      { ...check(22 + i, value), revision: candidate.revision },
      { ...check(24 + i, base), revision: candidate.base },
    ]);
  }
  assert.match(compare(candidate, history, { pairs: pairs(61000, 60000) }), /unconfirmed \(1 of 3\)/);
  assert.match(compare(candidate, history, { pairs: pairs(69000, 60000) }), /confirmed slowdown \(2 of 3\)/);
  assert.match(compare(candidate, history, { pairs: pairs(77000, 79000, 76000) }), /likely runner-wide/);
  const wrong = pairs(77000, 79000);
  wrong[0][1].revision = sha(5);
  assert.match(compare(candidate, history, { pairs: wrong }), /pair excluded[\s\S]*unconfirmed/);
  assert.match(compare(candidate, history, { pairs: [wrong[1], wrong[1]] }), /unconfirmed/);
  assert.doesNotMatch(compare(check(21, 68999), history), /unconfirmed/);
  const short = window((n) => check(n, 20000));
  assert.doesNotMatch(compare(check(21, 24999), short), /unconfirmed/);
  assert.match(compare(check(21, 25000), short), /unconfirmed/);
});

test("drift needs two complete adjacent blocks on main and names the first interval and expensive phase", () => {
  const series = Array.from({ length: 40 }, (_, i) => check(i + 1, i < 20 ? 60000 : 67000 + (i - 20) * 1000));
  const drift = (n) => compare(series[n - 1], series.slice(0, n - 1), { onMain: true });
  assert.doesNotMatch(drift(29), /sustained drift/);
  assert.doesNotMatch(compare(series[29], series.slice(0, 29)), /sustained drift/);
  assert.match(drift(30), /sustained drift; first interval 00000015aaaa\.\.00000019aaaa.*suite rankings/);
  assert.match(drift(40), /75\.5 s \(initial 60 s\)[\s\S]*Likely expensive phases: `test.build`/);
  series.splice(25, 5, ...Array.from({ length: 5 }, (_, i) => check(i + 26)));
  assert.doesNotMatch(drift(35), /sustained drift/);
});

test("warm edits use 500 ms; binary size and dependencies are cost diagnostics, not speed verdicts", () => {
  const [cli, , edit] = workloads({ features: {} });
  const warm = (n, value) => build(check(n), edit, [sample("build.edit", edit.scope, value, "ms")]);
  const history = window((n) => warm(n, 2000));
  assert.doesNotMatch(compare(warm(21, 2499), history), /unconfirmed/);
  assert.match(compare(warm(21, 2500), history), /unconfirmed.*Cargo timings.*\(\.\.\/timings\/edit-collective-cli\.html\)/);
  const size = (n, value) => build(check(n), cli, [
    sample("build.binary", cli.scope, value, "bytes"), sample("build.dependencies", cli.scope, value),
  ]);
  const text = compare(size(21, 50000), window((n) => size(n, 10000)));
  assert.match(text, /\+40000 bytes.*cost diagnostic/);
  assert.match(text, /\+40000 count.*cost diagnostic/);
  assert.doesNotMatch(text, /slowdown|unconfirmed/);
});

test("quiet nights and off-revision dispatches preserve the previous benchmark window and drift anchor", async () => {
  const metadata = check(21);
  const cli = workloads({ features: {} })[0];
  const release = (n, value) => build(check(n), cli, [sample(cli.metric, cli.scope, value, "ms")]);
  const batch = (n, value) => build(check(n), { id: "batch" }, [ms(value, "build.cost")]);
  const prior = [];
  advance(prior, window((n) => [release(n, 60000), batch(n, 180000)]).flat());
  const files = new Map([
    ["build.release-cli.json", release(21, 70000)],
    ["build.batch.json", batch(21, 181000)],
    ["comparison.dx", {
      version: 1, repo: metadata.repo, revision: metadata.revision, run: "21", job: "1021", attempt: 1,
      through: 20, onMain: true, diagnostics: "42", unavailable: false, groups: prior, skipped: "",
    }],
  ]);
  const repository = { full_name: metadata.repo };
  const run = {
    id: 21, repository, head_repository: repository, run_attempt: 1, head_branch: "main", head_sha: sha(21),
    conclusion: "success", event: "schedule", path: ".github/workflows/build-benchmark.yml",
  };
  const responses = new Map([
    ["artifacts?per_page=100", { total_count: 101, artifacts: [] }],
    ["workflows/build-benchmark.yml/runs?branch=main&status=success&per_page=100&page=1", { workflow_runs: [
      { ...run, id: 49, event: "workflow_dispatch", display_title: `Build benchmark ${sha(5)}` },
      { ...run, id: 48, run_attempt: 2 }, ...Array.from({ length: 25 }, (_, i) => ({ ...run, id: 47 - i })),
      run, { ...run, id: 20, head_sha: sha(20) },
    ] }],
    ["runs/21/artifacts?name=dx-build-21-1", { artifacts: [
      { id: 42, name: "dx-build-21-1", size_in_bytes: 2000, workflow_run: run },
    ] }],
    ["runs/21/jobs", { jobs: [{ name: "benchmark", id: 1021, run_id: 21, run_attempt: 1,
      conclusion: "success", head_sha: sha(21) }] }],
    ["artifacts/42/zip", files],
  ]);
  const { groups, through } = await mainHistory(check(50), "build", async (url) => responses.get(url), (data) => data);
  assert.equal(through, 21);
  assert.match(table(release(50, 78000), groups), /60 s \(initial 60 s\).*unconfirmed/);
  assert.match(table(batch(50, 185000), groups), /180 s \| 185 s \| \+5 s \| cost diagnostic/);
});

test("coverage compares per-scope percentages and denominators, not changed-line percentages or partial counts", () => {
  function coverage(n, hits, total) {
    return {
      ...check(n), invocation: "coverage", evidence: `${n}.txt`,
      recipe: { ...template.recipe, name: "coverage", instrumentation: "cargo-llvm-cov-0.8.0" },
      samples: [
        { ...sample("coverage.lines", "workspace", hits), total },
        { ...sample("coverage.regions", "collective-cli", hits * 2), total: total * 2 },
        { ...sample("coverage.changed_lines", "collective-cli", 8), total: 10 },
      ],
    };
  }
  const history = window((n) => coverage(n, 92, 100));
  const candidate = coverage(21, 900, 1000);
  const result = compare(candidate, history);
  assert.match(result, /coverage.lines.*-2 percentage points; denominator \+900.*exclusions and child profiles/);
  assert.match(result, /coverage.regions\[collective-cli\].*-2 percentage points; denominator \+1800/);
  assert.match(result, /coverage.changed_lines.*Not comparable.*2 missed.*changed-line misses.*\(\.\/21.txt\)/);
  candidate.samples[0] = { metric: "coverage.lines", scope: "workspace", status: "partial", reason: "killed-child" };
  candidate.samples[1] = { metric: "coverage.regions", scope: "workspace", status: "missing", reason: "missing-map" };
  candidate.samples[2] = { metric: "coverage.changed_lines", scope: "workspace", status: "skipped", reason: "not-applicable" };
  const partial = compare(candidate, history);
  assert.match(partial, /partial \(killed-child\).*child profiles/);
  assert.match(partial, /missing \(missing-map\).*exclusions/);
  assert.match(partial, /skipped \(not-applicable\)/);
  assert.doesNotMatch(partial, /percentage points/);
});

test("a fresh Cargo home records downloads hidden by metadata, not cache hits on a subsequent check", async (t) => {
  t.mock.method(console, "error", () => {});
  const dir = scratch(t);
  const home = process.env.CARGO_HOME;
  t.after(() => {
    if (home === undefined) delete process.env.CARGO_HOME;
    else process.env.CARGO_HOME = home;
  });
  process.env.CARGO_HOME = dir;
  const options = {
    command: process.execPath, directory: dir,
    args: ["-e", `const fs = require("fs");
      const dir = process.env.CARGO_HOME + "/registry/cache/test";
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(dir + "/sample.crate", "data");`],
  };
  assert.equal((await observe(options)).record.environment.fetch, "downloads");
  assert.equal((await observe(options)).record.environment.fetch, "unknown");
});

test("Actions and offline replay share the same table, anchored drift, provenance checks and fetch gaps", async (t) => {
  const root = scratch(t);
  const artifacts = new Map();
  const repo = template.repo;
  let downloads = 0;
  async function get(endpoint) {
    if (endpoint === "artifacts?per_page=100") return {
      total_count: artifacts.size, artifacts: [...artifacts.keys()].map((id) => ({
        id, name: `dx-check-${id}-1`, size_in_bytes: 512,
        workflow_run: { id, head_branch: "main", head_sha: sha(id) },
      })),
    };
    if (endpoint.startsWith("workflows/")) {
      const params = new URLSearchParams(endpoint.split("?")[1]);
      const size = Number(params.get("per_page"));
      const offset = (Number(params.get("page")) - 1) * size;
      const ids = [...artifacts.keys(), 22].sort((a, b) => b - a);
      return { total_count: ids.length, workflow_runs: ids.slice(offset, offset + size).map((id) => ({
        id, repository: { full_name: repo }, head_repository: { full_name: repo },
        run_attempt: 1, head_branch: "main", head_sha: sha(id), conclusion: "success", event: "push",
        path: ".github/workflows/ci.yml",
      })) };
    }
    const [, number, action] = endpoint.split("/");
    const id = Number(number);
    if (action === "jobs") return { jobs: [{ name: "Repository checks", id: 1000 + id,
      run_id: id, run_attempt: 1, conclusion: "success", head_sha: sha(id) }] };
    if (action === "zip") {
      downloads++;
      return artifacts.get(id);
    }
    throw new Error(`unexpected per-run request: ${endpoint}`);
  }
  async function publishCheck(n, fetch = get) {
    const tmp = path.join(root, String(n));
    const dir = path.join(tmp, "dx-ci");
    fs.mkdirSync(dir, { recursive: true });
    const record = check(n, 78000);
    fs.writeFileSync(path.join(dir, "check.json"), JSON.stringify(record));
    const summary = path.join(tmp, "summary");
    await publish("check", {
      RUNNER_TEMP: tmp, GITHUB_REPOSITORY: repo, GITHUB_RUN_ID: record.run, GITHUB_SHA: record.revision,
      GITHUB_EVENT_NAME: "push", GITHUB_REF: "refs/heads/main", GITHUB_RUN_ATTEMPT: "1", DX_JOB: record.job,
      GITHUB_STEP_SUMMARY: summary, DX_DIAGNOSTICS: "123",
    }, fetch, (archive) => structuredClone(archive));
    artifacts.set(n, new Map([["check.json", read(path.join(dir, "check.json"))],
      ["comparison.dx", JSON.parse(fs.readFileSync(path.join(dir, "comparison.dx")))]]));
    return { dir, text: fs.readFileSync(summary, "utf8") };
  }
  for (const record of window((n) => check(n))) artifacts.set(Number(record.run), new Map([["check.json", record]]));
  const unknown = check(21);
  unknown.environment.fetch = "unknown";
  artifacts.set(21, new Map([["check.json", unknown]]));
  // Run 22 has no artifact. Reaching 20 measurements now requires page two.
  const first = await publishCheck(23);
  assert.equal(downloads, 21);
  assert.match(first.text, /1 missing or skipped artifacts, 1 unknown conditions/);
  assert.match(first.text, /unconfirmed.*\/runs\/23\/artifacts\/123/);
  for (let n = 24; n <= 33; n++) await publishCheck(n);
  const { dir, text } = await publishCheck(34);
  assert.equal(downloads, 32);
  assert.match(text, /78 s \(initial 60 s\).*sustained drift.*00000017aaaa/);
  const offline = execFileSync(process.execPath, [require.resolve("../dx"), "--replay", dir], { encoding: "utf8" });
  assert.equal(offline, text);
  const warnings = t.mock.method(console, "error", () => {});
  artifacts.get(34).get("check.json").job = "12345";
  const invalid = await publishCheck(35);
  assert.match(invalid.text, /history unavailable.*showing this run only/);
  assert.doesNotMatch(invalid.text, /slowdown|unconfirmed|sustained drift/);
  const failed = await publishCheck(36, async () => { throw new Error("offline"); });
  assert.match(failed.text, /fetch failed.*\n\n.*\n.*\n.*78 s.*No comparison/);
  assert.equal(warnings.mock.callCount(), 2);
});
