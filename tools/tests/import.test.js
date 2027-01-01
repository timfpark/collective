"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { test } = require("node:test");
const { record: build } = require("../dx/benchmark");
const { sample, workloads } = require("../dx/benchmark/build");
const { Check } = require("../dx/collector");
const { importRange } = require("../dx/import");

const start = "2026-12-29";
const end = "2026-12-30";
const template = new Check().finish(0, 0);
const repository = { full_name: template.repo, id: 1 };
const workflows = {
  check: ["ci.yml", "Repository checks"],
  build: ["build-benchmark.yml", "benchmark"],
  coverage: ["coverage.yml", "coverage"],
};

function fixture(source, id, time = `${start}T12:00:00.000Z`) {
  const [file, name] = workflows[source];
  const run = {
    id, repository, head_repository: repository, head_branch: "main", head_sha: "a".repeat(40),
    event: source === "check" ? "push" : "schedule", path: `.github/workflows/${file}`,
    run_attempt: 1, status: "completed", conclusion: "success", created_at: time.slice(0, 19) + "Z",
  };
  const job = { id: id + 10000, name, run_id: id, head_sha: run.head_sha, run_attempt: 1, conclusion: "success" };
  const artifact = {
    id: id + 20000, name: `dx-${source}-${id}-1`, size_in_bytes: 1234, expired: false,
    workflow_run: { id, head_sha: run.head_sha, head_branch: "main", repository_id: 1, head_repository_id: 1 },
  };
  const check = {
    ...template, source: "actions", run: String(id), job: String(job.id), revision: run.head_sha, time,
    environment: {
      ...template.environment, image: "b".repeat(64), runner: "ubuntu-latest", target: "host", fetch: "downloads",
      incremental: "default",
      rustc: "1.100.0", cargo: "1.100.0", rustfmt: "1.11.0", clippy: "0.1.100", markdownlint: "0.24.2",
    },
    evidence: "details.txt", samples: [
      sample("check.total", "workspace", 0, "ms"),
      { metric: "ci.job", scope: "workspace", status: "missing", reason: "job-in-progress" },
    ],
  };
  let records = [check];
  if (source === "build") {
    records = [
      build(check, { id: "batch" }, [sample("build.cost", "workspace", 50, "ms")]),
      build(check, { id: "fetch" }, [sample("build.fetch", "workspace", 10, "ms")]),
      ...workloads({ features: {} }).map((spec) => build(check, spec, [sample(spec.metric, spec.scope, 1, "ms")])),
    ];
  } else if (source === "coverage") {
    records = [{
      ...check, invocation: "coverage", evidence: `${id}.txt`,
      recipe: { ...check.recipe, name: "coverage", instrumentation: "cargo-llvm-cov-0.9.4" },
      samples: [
        ...["collective-cli", "workspace"].flatMap((scope) => [
          { ...sample("coverage.lines", scope, 9), total: 10 },
          { ...sample("coverage.regions", scope, 12), total: 14 },
          { metric: "coverage.changed_lines", scope, status: "missing", reason: "missing-merge-base" },
        ]),
        sample("coverage.cost", "workspace", 100, "ms"),
      ],
    }];
  }
  const files = new Map(records.map((r) => [`${r.invocation}.json`, r]));
  return { source, run, jobs: [job], artifacts: [artifact], files };
}

function api(inputs, calls = []) {
  return async (endpoint, archive) => {
    calls.push(endpoint);
    const [resource, query] = endpoint.split("?");
    const [type, id, member] = resource.split("/");
    if (archive) {
      assert.equal(type, "artifacts");
      assert.equal(member, "zip");
      return inputs.find((input) => input.artifacts.some((a) => a.id === Number(id))).files;
    }
    const params = new URLSearchParams(query);
    const size = Number(params.get("per_page"));
    const offset = (Number(params.get("page")) - 1) * size;
    let rows;
    if (type === "workflows") {
      assert.equal(params.get("branch"), "main");
      const [from, to] = params.get("created").split("..").map(Date.parse);
      rows = inputs.filter(({ source, run }) => workflows[source][0] === id &&
        from <= Date.parse(run.created_at) && Date.parse(run.created_at) <= to).map((item) => item.run);
    } else {
      assert.equal(type, "runs");
      rows = inputs.find((item) => item.run.id === Number(id))[member];
    }
    return { total_count: rows.length, [member === "runs" ? "workflow_runs" : member]: rows.slice(offset, offset + size) };
  };
}

function options(t, source = "check") {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "dx-import-test-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  return { start, end, source, out: path.join(dir, "history") };
}

const unzip = (files) => files;
const text = ({ out }, name) => fs.readFileSync(path.join(out, `${name}.jsonl`), "utf8");
function lines(options, name) {
  const data = text(options, name);
  if (!data) return [];
  assert.ok(data.endsWith("\n"));
  return data.slice(0, -1).split("\n").map((line) => JSON.parse(line));
}

test("imports a busy UTC day by measurement time, not SHA, page order or comparison window", async (t) => {
  const inputs = Array.from({ length: 101 }, (_, i) => fixture("check", 1001 + i));
  const first = fixture("check", 9, `${start}T00:00:00.000Z`);
  first.run.created_at = "2026-12-28T23:59:59Z";
  first.artifacts.unshift(...Array.from({ length: 100 }, (_, id) => ({ id: id + 1, name: `dx-details-${id}-1` })));
  first.files.set("comparison.dx", {
    version: 1, repo: template.repo, revision: first.run.head_sha, run: "9", job: "10009", attempt: 1,
    through: 8, onMain: true, diagnostics: null, unavailable: false, skipped: "",
    groups: [{ last: fixture("check", 8).files.get("check.json"), rows: {}, breaks: [] }],
  });
  const next = fixture("check", 10, `${end}T00:00:00.000Z`);
  next.run.created_at = `${start}T23:59:59Z`;
  inputs.push(first, next, structuredClone(inputs[2]), fixture("check", 11, "2026-12-28T23:59:59.999Z"));
  const calls = [];
  const opts = options(t);
  await importRange(opts, api(inputs, calls), unzip);
  const records = lines(opts, "records");
  assert.deepEqual(records[0], first.files.get("check.json"));
  assert.deepEqual(records.slice(1), inputs.slice(0, 101).map((i) => i.files.get("check.json")));
  assert.equal(text(opts, "gaps"), "");
  assert.ok(calls.some((s) => s.startsWith("workflows/ci.yml/") && s.endsWith("page=2")));
  assert.ok(calls.includes("runs/9/artifacts?per_page=100&page=2"));
  assert.equal(calls.filter((s) => s.endsWith("/zip")).length, 104);
  const replay = options(t);
  await importRange(replay, api(inputs.reverse()), unzip);
  assert.equal(text(replay, "records"), text(opts, "records"));
});

test("splits capped Actions searches without dropping either side of midnight", async (t) => {
  const opts = options(t);
  const before = fixture("check", 1, `${start}T00:00:01.000Z`);
  before.run.created_at = "2026-12-28T23:59:59Z";
  const after = fixture("check", 2, `${start}T00:00:00.000Z`);
  const prs = Array.from({ length: 999 }, (_, i) => ({
    source: "check", artifacts: [], run: { ...(i % 2 ? before : after).run, id: i + 3, event: "pull_request" },
  }));
  const calls = [];
  await importRange(opts, api([...prs, before, after], calls), unzip);
  assert.deepEqual(lines(opts, "records").map((r) => r.run), ["2", "1"]);
  assert.ok(calls.some((s) => s.includes(`created=${start}T00:00:00Z..`)));
  assert.ok(!calls.some((s) => s.endsWith("page=11")));
});

test("keeps manual main builds and complete coverage, separating omissions from real zeros", async (t) => {
  const opts = { ...options(t, "all"), end: "2026-12-31" };
  const backfill = fixture("build", 1);
  Object.assign(backfill.run, { event: "workflow_dispatch", display_title: `Build benchmark ${backfill.run.head_sha}` });
  const quiet = fixture("build", 2, `${end}T04:23:00.000Z`);
  quiet.artifacts = [];
  quiet.jobs[0].steps = [{ name: "Measure isolated builds", conclusion: "skipped" }];
  const offRevision = structuredClone(backfill);
  Object.assign(offRevision.run, { id: 3, display_title: `Build benchmark ${"c".repeat(40)}` });
  const coverage = fixture("coverage", 4);
  const partial = fixture("coverage", 5, `${end}T00:00:03.000Z`);
  partial.run.created_at = `${start}T23:59:58Z`;
  partial.files.get("coverage.json").samples.splice(1, 1);
  const retry = fixture("coverage", 6);
  retry.run.run_attempt = 2;
  const pr = fixture("check", 7);
  pr.run.event = "pull_request";
  const other = fixture("check", 8);
  other.run.head_branch = "topic";
  const expired = fixture("check", 9);
  expired.artifacts[0].expired = true;
  const calls = [];
  await importRange(opts, api([quiet, offRevision, partial, expired, pr, retry, backfill, other, coverage], calls), unzip);
  const records = lines(opts, "records");
  assert.deepEqual(new Set(records), new Set([...backfill.files.values(), ...coverage.files.values()]));
  assert.deepEqual(lines(opts, "gaps"), [
    { day: start, source: "check", status: "expired", run: "9" },
    { day: start, source: "coverage", status: "skipped", run: "6" },
    { day: end, source: "build", status: "skipped", run: "2" },
    { day: end, source: "check", status: "missing", run: null },
    { day: end, source: "coverage", status: "partial", run: "5" },
  ]);
  assert.ok(!calls.some((s) => /^runs\/[3678]\/|^artifacts\/20009\//.test(s)));
});

test("an empty source, missing upload, failed check and incomplete batch supply only bounded gaps", async (t) => {
  const failure = fixture("check", 10);
  failure.run.conclusion = failure.jobs[0].conclusion = "failure";
  failure.files.get("check.json").outcome = new Check().finish(1, 1).outcome;
  const missing = fixture("check", 11);
  missing.artifacts = [{ id: 200, name: "dx-details-11-1" }];
  const batch = fixture("build", 12);
  batch.files.get("build.release-cli.json").environment.fetch = "unknown";
  const truncated = fixture("build", 13);
  truncated.files.delete("build.release-workspace.json");
  const opts = options(t, "all");
  await importRange(opts, api([missing, failure, batch, truncated]), unzip);
  assert.equal(text(opts, "records"), "");
  assert.deepEqual(lines(opts, "gaps"), [
    { day: start, source: "build", status: "partial", run: "12" },
    { day: start, source: "build", status: "partial", run: "13" },
    { day: start, source: "check", status: "failed", run: "10" },
    { day: start, source: "check", status: "missing", run: "11" },
    { day: start, source: "coverage", status: "missing", run: null },
  ]);
});

test("rejects mismatched, conflicting or malformed evidence rather than publishing a partial import", async (t) => {
  const opts = options(t);
  for (const change of [
    ({ run }) => { run.head_repository = { full_name: "other/repo" }; },
    ({ run }) => { run.path = ".github/workflows/coverage.yml"; },
    ({ jobs }) => { jobs[0].run_attempt++; },
    ({ jobs }) => { jobs[0].status = "in_progress"; },
    ({ jobs }) => { jobs[0].head_sha = "e".repeat(40); },
    ({ artifacts }) => { artifacts[0].workflow_run.id++; },
    ({ artifacts }) => { artifacts[0].name = "dx-check-1-2"; },
    ({ artifacts }) => { artifacts[0].size_in_bytes = 2 ** 21 + 1; },
    ({ artifacts }) => { artifacts.push({ ...artifacts[0], id: 99 }); },
    (_, doc) => { doc.job = "10002"; },
    (_, doc) => { doc.revision = "f".repeat(40); },
    (_, doc) => { doc.source = "local"; },
    (_, doc) => { doc.pr = 42; },
    (_, doc) => { doc.samples.push({ ...doc.samples[0], value: 1 }); },
    (_, doc) => { doc.extra = "not a v1 field"; },
  ]) {
    const invalid = fixture("check", 1);
    change(invalid, invalid.files.get("check.json"));
    await assert.rejects(importRange(opts, api([fixture("check", 2), invalid]), unzip), /provenance|conflict|invalid/);
    assert.equal(fs.existsSync(opts.out), false);
  }
  const duplicate = fixture("check", 1);
  duplicate.run.head_sha = "b".repeat(40);
  await assert.rejects(importRange(opts, api([fixture("check", 1), duplicate]), unzip), /conflicting/);
});

test("invalid dates, short pages and interrupted downloads cannot replace known history", async (t) => {
  const known = options(t);
  const get = api([fixture("check", 1), fixture("check", 2)]);
  await importRange(known, get, unzip);
  const saved = text(known, "records");
  await assert.rejects(importRange(known, get, unzip), /new output directory/);
  const opts = { ...known, out: `${known.out}-next` };
  for (const bad of [{ start: "2026-11-31" }, { end: start }, { end: "2027-12-31" }, { source: "local" }]) {
    await assert.rejects(importRange({ ...opts, ...bad }, get, unzip), /usage/);
  }
  for (const path of ["workflows/", "runs/2/artifacts", "runs/2/jobs", "artifacts/20002/zip"]) {
    await assert.rejects(importRange(opts, async (endpoint, archive) => {
      const result = await get(endpoint, archive);
      if (endpoint.startsWith(path)) {
        if (archive) throw new Error("interrupted");
        result.total_count++;
      }
      return result;
    }, unzip), /incomplete Actions|Actions request failed/);
    assert.equal(fs.existsSync(opts.out), false);
    assert.equal(text(known, "records"), saved);
  }
});
