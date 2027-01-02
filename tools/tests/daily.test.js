"use strict";

const assert = require("node:assert/strict");
const { execFileSync, spawnSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { test } = require("node:test");
const { record: build } = require("../dx/benchmark");
const { workloads, sample } = require("../dx/benchmark/build");
const { summarize } = require("../dx/daily");

const start = "2026-12-29";
const next = "2026-12-30";
const end = "2026-12-31";
const fixture = (name) => path.join(__dirname, "fixtures/daily", name);
const lines = (name) => fs.readFileSync(fixture(name), "utf8").trimEnd().split("\n").map((s) => JSON.parse(s));
const records = lines("records.jsonl");
const gaps = lines("gaps.jsonl");
const args = [require.resolve("../dx/daily"), "--start", start, "--end", end];
const daily = (input, omissions = []) => summarize({ start, end, records: input, gaps: omissions });
const series = (history, metric, scope = "workspace") =>
  history.segments.filter((s) => s.metric === metric && s.scope === scope);

function record(invocation, id, time = `${start}T12:00:00.000Z`) {
  const template = records.find((r) => r.invocation === invocation);
  return { ...structuredClone(template), time, run: String(id), job: `1${id}`, revision: String(id).padStart(40, "0") };
}

test("offline replay is byte-identical across shuffled records, fields, samples and duplicate gaps", () => {
  const expected = fs.readFileSync(fixture("history.json"), "utf8");
  const output = execFileSync(process.execPath, [
    ...args, "--records", fixture("records.jsonl"), "--gaps", fixture("gaps.jsonl"),
  ], { encoding: "utf8" });
  assert.equal(output, expected);
  const reverse = (value) => Object.fromEntries(Object.entries(value).reverse());
  const shuffled = structuredClone(records).reverse().map((r) => ({
    ...r, recipe: reverse(r.recipe), environment: reverse(r.environment), samples: r.samples.reverse(),
  }));
  const result = daily([...shuffled, ...records], [...gaps.map(reverse).reverse(), ...gaps]);
  assert.equal(`${JSON.stringify(result)}\n`, expected);
  assert.deepEqual(result.gaps.map((g) => g.status), ["partial", "failed", "expired", "skipped", "missing"]);
  assert.deepEqual(series(result, "test.execution")[0].points, [
    { day: start, count: 2, median: 7250.5, runs: ["101", "102"] },
  ]);
  assert.deepEqual(series(result, "coverage.lines")[0].points.map((p) => p.day), [start]);
});

test("medians use the first success per revision and phase within each UTC day, including real zeros", () => {
  const check = (id, time, total) => ({
    ...record("check", id, time), samples: [sample("check.total", "workspace", total, "ms")],
  });
  const a = check(2, `${start}T00:00:00.000Z`, 100);
  const b = check(3, `${start}T23:59:59.999Z`, 9000);
  const c = check(4, undefined, 0);
  c.environment.lockfile = "f".repeat(64);
  const same = { ...check(10, a.time, 500), revision: a.revision };
  same.samples.push(sample("test.build", "workspace", 43, "ms"));
  b.samples.push(sample("test.build", "workspace", 0, "ms"));
  const midnight = { ...check(5, `${next}T00:00:00.000Z`, 0), revision: a.revision };
  const result = daily([midnight, same, b, check(6, `${end}T00:00:00.000Z`, 1), a, c,
    check(1, "2026-12-28T23:59:59.999Z", 1)], [{ ...gaps[0], day: end }]);
  assert.deepEqual(series(result, "check.total")[0].points, [
    { day: start, count: 3, median: 100, runs: ["2", "4", "3"] },
    { day: next, count: 1, median: 0, runs: ["5"] },
  ]);
  assert.deepEqual(series(result, "test.build")[0].points, [
    { day: start, count: 2, median: 21.5, runs: ["10", "3"] },
  ]);
  assert.deepEqual(Object.keys(result.revisions), ["2", "3", "4", "5", "10"]);
  assert.deepEqual(result.gaps, [start, next].flatMap((day) =>
    ["build", "coverage"].map((source) => ({ day, source, status: "missing", run: null }))));
});

test("keeps both clean releases and each primed edit separate, never timing cost or a dirty release", () => {
  const specs = workloads({ features: {} });
  const metadata = record("build.release-cli", 1);
  const batch = specs.map((spec, i) => build(metadata, spec, [sample(spec.metric, spec.scope, i + 1, "ms")]));
  const dirty = record("build.release-cli", 2);
  dirty.environment.target_origin = "restored";
  const cost = build(metadata, { id: "batch" }, [sample("build.cost", "workspace", 999, "ms")]);
  const workspace = record("build.release-workspace", 2);
  const result = daily([cost, dirty, workspace, ...batch]);
  assert.equal(result.segments.length, 5);
  for (const [i, spec] of specs.entries()) {
    const [segment] = series(result, spec.metric, spec.scope);
    if (spec.scope === "workspace") {
      assert.deepEqual(segment.points, [{ day: start, count: 2, median: 33501, runs: ["1", "2"] }]);
    } else {
      assert.deepEqual(segment.points, [{ day: start, count: 1, median: i + 1, runs: ["1"] }]);
    }
  }
  assert.deepEqual(result.gaps[0], { day: start, source: "build", status: "partial", run: "2" });
});

test("selects one last complete coverage snapshot, retaining reported denominators and no stale crates", () => {
  const older = record("coverage", 9);
  older.samples.push(...older.samples.slice(0, 3).map((s) => ({ ...s, scope: "collective-fs" })));
  const chosen = record("coverage", 10);
  chosen.base = "a".repeat(40);
  chosen.samples = chosen.samples.map((s) => s.metric === "coverage.changed_lines" ?
    { ...sample(s.metric, s.scope, 1), total: 1 } : s);
  const partial = record("coverage", 11, `${start}T23:59:59.999Z`);
  partial.samples.splice(1, 1);
  const zero = record("coverage", 12, partial.time);
  Object.assign(zero.samples[0], { value: 0, total: 0 });
  const later = record("coverage", 13, `${next}T00:00:00.000Z`);
  Object.assign(later.samples.find((s) => s.scope === "workspace" && s.metric === "coverage.lines"),
    { value: 29, total: 32 });
  const result = daily([later, chosen, zero, older, partial]);
  assert.deepEqual(series(result, "coverage.lines")[0].points, [
    { day: start, run: "10", hits: 9, total: 10, percent: 90 },
    { day: next, run: "13", hits: 29, total: 32, percent: 90.63 },
  ]);
  assert.equal(series(result, "coverage.lines", "collective-cli")[0].points[0].percent, 66.67);
  assert.equal(series(result, "coverage.regions", "collective-cli")[0].points[0].run, "10");
  assert.equal(result.segments.length, 4);
  assert.deepEqual(result.revisions, { 10: chosen.revision, 13: later.revision });
  assert.deepEqual(result.gaps.filter((g) => g.source === "coverage"), ["11", "12"].map((run) =>
    ({ day: start, source: "coverage", status: "partial", run })));
});

test("labels each condition break, even on return, without publishing free-form labels or diagnostics", () => {
  const a = record("check", 1);
  const change = record("check", 2);
  Object.assign(change.environment, {
    runner: "private-machine", image: "f".repeat(64), rustc: "1.101.0", jobs: 2, target_origin: "restored",
  });
  Object.assign(change.recipe, { version: 3, features: "private-feature" });
  change.evidence = "private-report";
  change.samples.push(sample("test.execution", "private-person", 100, "ms"));
  const coverage = record("coverage", 4);
  coverage.samples.push(...coverage.samples.slice(0, 3).map((s) => ({ ...s, scope: "collective-private-name" })));
  const duplicate = { ...record("check", 5), revision: a.revision };
  const result = daily([coverage, change, record("check", 3), a, duplicate]);
  const [first, second, third] = series(result, "test.execution");
  assert.notEqual(first.series, second.series);
  assert.equal(first.series, third.series);
  assert.deepEqual(third.points[0].runs, ["3"]);
  assert.deepEqual(second.breaks, ["environment.image", "environment.jobs", "environment.runner",
    "environment.rustc", "environment.target_origin", "recipe.features", "recipe.version"]);
  assert.deepEqual(third.breaks, second.breaks);
  assert.equal(second.series, series(daily([change]), "test.execution")[0].series);
  assert.doesNotMatch(JSON.stringify(result), /private|outcome|evidence|failed_tests|samples|\.txt|ubuntu/);
});

test("non-main records, retries, failed checks and unknown conditions cannot supply measurements", () => {
  const failed = record("check", 2);
  Object.assign(failed.outcome, {
    status: "failed", diagnostic_only: true, failure_class: "assertion", exit_code: 1, failed_suites: ["private-suite"],
  });
  const unknown = record("check", 3);
  unknown.environment.image = null;
  const good = record("check", 8);
  const result = daily([
    { ...record("check", 1), pr: 51, head: good.revision }, failed, unknown,
    { ...record("check", 4), retry_of: { run: "2", job: "12", attempt: 1, invocation: "check" } },
    { ...record("check", 5), source: "local" }, { ...record("check", 6), repo: "another/repo" },
    { ...record("check", 7), attempt: 2 }, good,
  ]);
  assert.deepEqual(result.revisions, { 8: good.revision });
  assert.deepEqual(result.gaps.filter((g) => g.run).map((g) => g.status), ["failed", "partial"]);
  assert.doesNotMatch(JSON.stringify(result), /private-suite/);
});

test("validates both streams before filtering, rejecting invalid dates, provenance and conflicting keys", () => {
  const item = record("check", 1);
  for (const range of [{ start: "2026-02-29" }, { end: start }, { start: end }, { end: `${end}T00:00:00Z` }]) {
    assert.throws(() => summarize({ start, end, ...range, records, gaps }), /usage/);
  }
  for (const bad of [{ extra: true }, { day: "2026-11-31" }, { day: "+010000-01" }, { status: "ok" }, { source: "local" },
    { run: 23 }, { run: "user" }, { run: "01" }, { run: undefined }]) {
    assert.throws(() => daily([], [{ ...gaps[0], day: end, ...bad }]), /invalid gap/);
  }
  assert.throws(() => daily([{ ...item, time: `${end}T00:00:00.000Z`, version: 2 }]), /invalid document/);
  assert.throws(() => daily([{ ...item, run: "private-name" }]), /invalid Actions run/);
  const conflict = structuredClone(item);
  conflict.samples[0].value++;
  assert.throws(() => daily([item, conflict]), /conflicting sample/);
  assert.throws(() => daily([item], [{ ...gaps[3], run: item.run }]), /conflicting Actions run/);
  assert.throws(() => daily([], [gaps[0], { ...gaps[0], status: "expired" }]), /conflicting gap/);
});

test("invalid UTF-8 or malformed JSON Lines cannot publish partial history or echo input", (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "dx-daily-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const file = path.join(dir, "private-input");
  for (const content of [Buffer.from([0xff]), "private-content", "\n"]) {
    fs.writeFileSync(file, content);
    const result = spawnSync(process.execPath, [
      ...args, "--records", fixture("records.jsonl"), "--gaps", file,
    ], { encoding: "utf8" });
    assert.equal(result.status, 1);
    assert.equal(result.stdout, "");
    assert.match(result.stderr, /UTF-8|invalid JSON Lines/);
    assert.doesNotMatch(result.stderr, /private/);
  }
});
