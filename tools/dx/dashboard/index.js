"use strict";

const { createHash } = require("node:crypto");
const fs = require("node:fs");
const path = require("node:path");
const { actionsId, digest, fields, revision } = require("..");
const { coveragePercent, coverageScopes, readGaps, validDay } = require("../daily");

const durations = [
  ["build.release", "collective-cli", "Clean release: CLI"],
  ["build.release", "workspace", "Clean release: workspace"],
  ["build.edit", "collective-cli", "Warm edit: collective-cli"],
  ["build.edit", "collective-fs", "Warm edit: collective-fs"],
  ["build.edit", "collective-object", "Warm edit: collective-object"],
  ["test.execution", "workspace", "Test execution"],
  ["test.build", "workspace", "Test compilation"],
  ["test.total", "workspace", "Total test time"],
  ["check.total", "workspace", "Overall verification"],
];
const conditions = new Set([
  "environment.os", "environment.arch", "environment.runner", "environment.cpus", "environment.target",
  "environment.image", "environment.jobs", "environment.test_threads", "environment.incremental",
  "environment.target_origin", "environment.warmed_by", "environment.fetch", "environment.rustc",
  "environment.cargo", "environment.node", "environment.rustfmt", "environment.clippy", "environment.markdownlint",
  "recipe.name", "recipe.version", "recipe.collector", "recipe.profile", "recipe.members", "recipe.features",
  "recipe.instrumentation",
]);
const natural = (n) => Number.isSafeInteger(n) && n >= 0;
const dayMs = 86400000;

function charts() {
  const specs = durations.concat([...coverageScopes].flatMap((scope) => [
    ["coverage.lines", scope, `Line coverage: ${scope}`],
    ["coverage.regions", scope, `Region coverage: ${scope}`],
  ]));
  return specs.map(([metric, scope, title]) => {
    const source = metric.startsWith("build.") ? "build" : metric.startsWith("coverage.") ? "coverage" : "check";
    return { metric, scope, title, source, days: {} };
  });
}

function prepare(history) {
  fields(history, {
    schema: (s) => s === "collective.dx.daily", version: (v) => v === 1,
    start: validDay, end: validDay, segments: Array.isArray, gaps: Array.isArray,
    revisions: (r) => r && typeof r === "object" && !Array.isArray(r),
  }, "history");
  const { start, end, revisions } = history;
  const from = Date.parse(start);
  const length = (Date.parse(end) - from) / dayMs;
  if (length < 1 || length > 36600) throw new Error("invalid history range");
  const days = Array.from({ length }, (_, i) => new Date(from + i * dayMs).toISOString().slice(0, 10));
  const inRange = (day) => validDay(day) && day >= start && day < end;
  const gaps = [...readGaps(history.gaps).values()];
  if (gaps.some((g) => !inRange(g.day))) throw new Error("gap outside history");
  for (const [run, sha] of Object.entries(revisions)) {
    if (!actionsId(run) || !revision(sha)) throw new Error("invalid revision link");
  }

  const catalog = charts();
  const last = new Map();
  const used = new Set();
  const trial = new Map();
  function measured(run) {
    if (!actionsId(run) || !Object.hasOwn(revisions, run)) return false;
    used.add(run);
    return true;
  }
  for (const [id, segment] of history.segments.entries()) {
    const chart = catalog.find((c) => c.metric === segment?.metric && c.scope === segment.scope);
    if (!chart) throw new Error("unknown daily measure");
    const coverage = chart.source === "coverage";
    const prior = last.get(chart);
    fields(segment, {
      source: (s) => s === chart.source, metric: (m) => m === chart.metric, scope: (s) => s === chart.scope,
      unit: (u) => u === (coverage ? "count" : "ms"), series: (s) => digest(s) && s !== prior?.series,
      breaks: (b) => Array.isArray(b) && Boolean(b.length) === Boolean(prior) &&
        b.every((s, i) => conditions.has(s) && (!i || b[i - 1] < s)),
      points: (p) => Array.isArray(p) && p.length,
    }, "segment");
    for (const [i, point] of segment.points.entries()) {
      if (coverage) {
        fields(point, {
          day: inRange, run: measured, hits: natural, total: (t) => natural(t) && t > 0 && t >= point.hits,
          percent: (p) => p === coveragePercent(point.hits, point.total),
        }, "coverage");
        if (trial.has(point.day) && trial.get(point.day) !== point.run) throw new Error("mixed coverage trials");
        trial.set(point.day, point.run);
      } else {
        fields(point, {
          day: inRange, count: (n) => natural(n) && n > 0,
          median: (m) => natural(m) || (typeof m === "number" && m > 0 && m % 1 === 0.5 && point.count % 2 === 0),
          runs: (r) => Array.isArray(r) && r.length === point.count && r.every(measured) &&
            new Set(r.map((run) => revisions[run])).size === r.length,
        }, "duration");
      }
      if (i ? point.day <= segment.points[i - 1].day : prior && point.day < prior.points.at(-1).day) {
        throw new Error("out-of-order daily points");
      }
      // A return to an earlier recipe still starts a distinct comparison window.
      (chart.days[point.day] ??= []).push({ ...point, segment: id, breaks: i ? [] : segment.breaks });
    }
    last.set(chart, segment);
  }
  if (used.size !== Object.keys(revisions).length) throw new Error("unreferenced revision");
  const scopes = new Set(catalog.filter((c) => c.source === "coverage" && last.has(c)).map((c) => c.scope));
  return { days, gaps, revisions, charts: catalog.filter((c) =>
    c.source !== "coverage" || c.scope === "workspace" || scopes.has(c.scope)) };
}

function render(history, example = false) {
  const data = { ...prepare(history), updated: new Date().toISOString(), example };
  const asset = (name) => fs.readFileSync(path.join(__dirname, name), "utf8").replaceAll("\r\n", "\n");
  const script = asset("view.js");
  const hash = createHash("sha256").update(script).digest("base64");
  return asset("page.html").replace("SCRIPT_HASH", hash)
    .replace("HISTORY_JSON", () => JSON.stringify(data).replaceAll("<", "\\u003c"))
    .replace("VIEW_JS", () => script);
}

if (require.main === module) {
  try {
    if (process.argv.length !== 3) throw new Error("usage: node tools/dx/dashboard history.json");
    const file = process.argv[2];
    const stat = fs.statSync(file);
    if (!stat.isFile() || stat.size > 32 * 1024 * 1024) throw new Error("expected a daily history up to 32 MiB");
    const text = new TextDecoder("utf-8", { fatal: true }).decode(fs.readFileSync(file));
    process.stdout.write(render(JSON.parse(text)));
  } catch (error) {
    const reason = error.code ? "cannot read UTF-8 history" : error instanceof SyntaxError ? "invalid JSON" : error.message;
    console.error(`collective.dx: ${reason}`);
    process.exitCode = 1;
  }
}

module.exports = { prepare, render };
