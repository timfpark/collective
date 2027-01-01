"use strict";

const assert = require("node:assert/strict");
const { execFileSync, spawnSync } = require("node:child_process");
const { createHash } = require("node:crypto");
const { test } = require("node:test");
const { prepare, render } = require("../../dx/dashboard");
const { comparison, plot, range, sourceStatus, value } = require("../../dx/dashboard/view");
const { fixture } = require("./preview");
const history = require("../fixtures/daily/history.json");

const data = prepare(fixture());
const week = range(data, "7");
const chart = (metric, scope = "workspace") => data.charts.find((c) => c.metric === metric && c.scope === scope);

test("calendar ranges count UTC days, including skipped builds and the missing coverage day", () => {
  for (const [limit, first, count] of [
    ["7", "2026-12-25", 7], ["30", "2026-12-02", 30], ["90", "2026-10-03", 90], ["all", "2026-09-23", 100],
  ]) {
    const view = range(data, limit);
    assert.equal(view.days[0], first);
    assert.equal(view.days.at(-1), "2026-12-31");
    assert.equal(view.days.length, count);
    assert.equal(sourceStatus(data, view, "build", "2027-01-01").count, count - 1);
    assert.equal(sourceStatus(data, view, "coverage", "2027-01-01").count, count - 1);
  }
  const short = prepare(history);
  const view = range(short, "90");
  assert.deepEqual(view.days, ["2026-12-29", "2026-12-30"]);
  assert.deepEqual(sourceStatus(short, view, "coverage", "2026-12-31"), {
    last: "2026-12-29", stale: true, count: 1, summary: "1 expired, 1 missing",
  });
  assert.equal(sourceStatus(short, view, "check", "2027-01-01").stale, true);
});

test("plot and compare only within a segment; retain good samples alongside a partial run", () => {
  const execution = chart("test.execution");
  const { points, max } = plot(execution, week.days);
  assert.deepEqual(points.map((p) => p.join), [false, true, true, false, true, true, true]);
  assert.deepEqual(points[3].point.breaks, ["environment.runner", "recipe.version"]);
  const { point, y } = points.at(-1);
  assert.equal(value(point), "7.6505 s");
  assert.ok(Math.abs((110 - y) * max / 100 - 7.6505) < 1e-10);
  assert.deepEqual(point.runs, ["10991", "10992"]);
  assert.equal(comparison(execution, week.days, point, ""), "-0.6 s vs 2026-12-30 (8.2505 s, n = 2)");
  assert.match(comparison(execution, week.days, point, "2026-12-27"), /Not comparable/);
  assert.equal(week.gaps.get("check 2026-12-30")[0].status, "partial");
});

test("one day can cross conditions twice, even returning to the same series", () => {
  const input = structuredClone(history);
  const [before, changed] = input.segments.filter((s) => s.metric === "test.execution");
  const after = structuredClone(before);
  after.breaks = changed.breaks;
  after.points = [{ day: "2026-12-30", count: 1, median: 0, runs: ["107"] }];
  input.revisions["107"] = "d".repeat(40);
  input.segments.splice(input.segments.indexOf(changed) + 1, 0, after);
  const report = prepare(input);
  const series = report.charts.find((c) => c.metric === "test.execution");
  const { points } = plot(series, report.days);
  assert.deepEqual(points.map((p) => p.join), [false, false, false]);
  assert.equal(points[1].x, points[2].x);
  assert.equal(value(points[2].point), "0 s");
  assert.match(comparison(series, report.days, points[2].point, "2026-12-29"), /Not comparable/);
});

test("coverage preserves hits, denominators and calendar gaps, comparing displayed percentage points", () => {
  const lines = chart("coverage.lines");
  const { points } = plot(lines, week.days);
  assert.deepEqual(points.map((p) => p.join), [false, true, true, true, false, true]);
  assert.equal(points[3].x, 50);
  assert.equal(points[4].point.day, "2026-12-30");
  assert.equal(value(points[5].point), "84.90% (1698/2000)");
  assert.match(comparison(lines, week.days, points[5].point, "2026-12-30"), /^\+0\.10 percentage points/);
  assert.match(comparison(lines, week.days, points[5].point, "2026-12-29"), /No measurement/);
  assert.equal(value(chart("coverage.regions", "collective-cli").days["2026-12-31"][0]), "69.95% (1399/2000)");
});

test("a single point is centered and an empty week has no artificial zeros", () => {
  const single = prepare(fixture("single"));
  const { points } = plot(single.charts[0], single.days);
  assert.equal(points.length, 1);
  assert.equal(points[0].x, 50);
  assert.equal(points[0].join, false);
  const empty = prepare(fixture("empty"));
  assert.equal(sourceStatus(empty, range(empty, "all"), "check", "2027-01-01").last, undefined);
  for (const c of empty.charts) assert.deepEqual(plot(c, empty.days).points, []);
});

test("CLI emits one offline page with an authorized local script, not raw invocation records", () => {
  const cli = require.resolve("../../dx/dashboard");
  const html = execFileSync(process.execPath, [cli, require.resolve("../fixtures/daily/history.json")], { encoding: "utf8" });
  const script = html.match(/<script>([\s\S]+?)<\/script>/)[1];
  const hash = createHash("sha256").update(script).digest("base64");
  assert.ok(html.includes(`script-src 'sha256-${hash}'`));
  assert.doesNotMatch(html, /<script[^>]+src=|<link |api\.github\.com|fetch\(/);
  const bad = spawnSync(process.execPath, [cli, require.resolve("../fixtures/daily/records.jsonl")], { encoding: "utf8" });
  assert.equal(bad.status, 1);
  assert.equal(bad.stdout, "");
  assert.equal(bad.stderr.trim(), "collective.dx: invalid JSON");
});

test("reject untrusted labels, links and inconsistent point shapes before rendering", () => {
  for (const mutate of [
    (h) => h.version++,
    (h) => { h.end = "2026-12-32"; },
    (h) => { h.revisions["103"] = "../issues/1"; },
    (h) => { h.gaps[0].run = "123?redirect=other"; },
    (h) => { h.segments[0].points[0].runs = ["999"]; },
    (h) => { h.segments[0].points[0].count = 2; },
    (h) => { h.segments[0].points[0].extra = "</script>"; },
    (h) => { h.segments[0].scope = "collective-unknown"; },
    (h) => { h.segments.find((s) => s.breaks.length).breaks = ["environment.private"]; },
    (h) => { h.segments.find((s) => s.source === "coverage").points[0].percent = 999; },
  ]) {
    const input = structuredClone(history);
    mutate(input);
    assert.throws(() => render(input), /invalid|unknown/);
  }
});
