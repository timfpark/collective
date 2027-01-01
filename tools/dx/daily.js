"use strict";

const { createHash } = require("node:crypto");
const fs = require("node:fs");
const { parseArgs } = require("node:util");
const { MAX_BYTES, actionsId, deduplicate } = require("./index");
const { workloads } = require("./benchmark/build");
const { completeCoverage } = require("./coverage/report");
const { changes, conditions, ineligible, median } = require("./trends");

const usage = "usage: node tools/dx/daily.js --start YYYY-MM-DD --end YYYY-MM-DD " +
  "--records records.jsonl --gaps gaps.jsonl";
const sources = ["build", "check", "coverage"];
const statuses = ["failed", "partial", "missing", "skipped", "expired"];
const builds = new Map(workloads({ features: {} }).map((spec) => [`build.${spec.id}`, spec]));
const checks = ["check.total", "test.total", "test.build", "test.execution"];
// A v1 scope can also be a test title. Only publish known production crate names.
const coverageScopes = new Set([
  "workspace", "collective-cli", "collective-fs", "collective-host", "collective-http", "collective-object",
  "collective-runtime", "collective-sim", "collective-sim-cli", "collective-storage", "collective-storage-fs",
  "collective-storage-trial", "collective-tokio", "collective-transport", "collective-working-folder",
]);

const compare = (a, b) => a < b ? -1 : a > b ? 1 : 0;
const byId = (a, b) => a.length - b.length || compare(a, b);
const utcDay = (ms) => new Date(ms).toISOString().slice(0, 10);

function validDay(day) {
  if (typeof day !== "string" || !/^\d{4}-\d{2}-\d{2}$/.test(day)) return false;
  const ms = Date.parse(day);
  return Number.isFinite(ms) && utcDay(ms) === day;
}

function* lines(file) {
  const bytes = fs.readFileSync(file);
  const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
  for (let start = 0; start < bytes.length;) {
    const newline = bytes.indexOf(10, start);
    const end = newline === -1 ? bytes.length : newline;
    if (end - start > MAX_BYTES) throw new Error("oversized JSON line");
    yield JSON.parse(decoder.decode(bytes.subarray(start, end)));
    start = end + 1;
  }
}

function readGaps(gaps) {
  const result = new Map();
  for (const gap of gaps) {
    if (!gap || Object.keys(gap).length !== 4 || !validDay(gap.day) || !sources.includes(gap.source) ||
        !statuses.includes(gap.status) || !(gap.run === null || actionsId(gap.run))) {
      throw new Error("invalid gap");
    }
    const { day, source, status, run } = gap;
    const key = run ?? `${day} ${source}`;
    const prior = result.get(key);
    if (prior && (prior.day !== day || prior.source !== source || prior.status !== status)) {
      throw new Error("conflicting gap replay");
    }
    result.set(key, { day, source, status, run });
  }
  return result;
}

function durations({ recipe, environment, samples }, build) {
  if (recipe.instrumentation !== "none" || (build && environment.fetch !== "offline")) return [];
  if (build?.metric === "build.release" && (recipe.profile !== "release" || environment.target_origin !== "empty" ||
      environment.warmed_by !== null || environment.incremental !== "off")) return [];
  if (build?.edit && (recipe.profile !== "dev" || environment.target_origin !== "existing" ||
      environment.warmed_by !== `prime-${build.scope}` || environment.incremental !== "on")) return [];
  return samples.filter((s) => s.status === "ok" && s.unit === "ms" && s.total === undefined &&
    (build ? s.metric === build.metric && s.scope === build.scope : checks.includes(s.metric) && s.scope === "workspace"));
}

function coveragePercent(hits, total) {
  // Round to the nearest hundredth of a percent before converting to floating point.
  return Number((20000n * BigInt(hits) + BigInt(total)) / (2n * BigInt(total))) / 100;
}

function point(day, entries) {
  const { run, sample } = entries[0];
  if (sample.unit === "ms") {
    const values = entries.map((entry) => entry.sample.value);
    return { day, count: values.length, median: median(values), runs: entries.map((entry) => entry.run) };
  }
  const { value: hits, total } = sample;
  return { day, run, hits, total, percent: coveragePercent(hits, total) };
}

function segments(rows, revisions) {
  const { metric, scope, unit } = rows[0].sample;
  const seen = new Set();
  const periods = [];
  for (const { record, sample } of rows) {
    const day = record.time.slice(0, 10);
    const key = [record.repo, record.source, record.invocation, metric, scope, unit, conditions(record)];
    const series = createHash("sha256").update(JSON.stringify(key)).digest("hex");
    const identity = `${day} ${series} ${record.revision}`;
    if (seen.has(identity)) continue;
    seen.add(identity);

    let period = periods.at(-1);
    if (period?.series !== series) {
      const breaks = period ? changes(period.record, record) : [];
      period = { record, series, breaks, days: new Map() };
      periods.push(period);
    }
    if (!period.days.has(day)) period.days.set(day, []);
    period.days.get(day).push({ run: record.run, sample });
    revisions.set(record.run, record.revision);
  }
  return periods.map(({ record, series, breaks, days }) => {
    const points = Array.from(days, ([day, entries]) => point(day, entries));
    return { source: record.recipe.name, metric, scope, unit, series, breaks, points };
  });
}

function gapStatus(record) {
  if (record.outcome.status === "failed" || record.samples.some((s) => s.status === "failed")) return "failed";
  return record.samples.every((s) => s.status === "skipped") ? "skipped" : "partial";
}

function summarize({ start, end, records, gaps }) {
  if (!validDay(start) || !validDay(end) || start >= end) throw new Error(usage);
  const supplied = readGaps(gaps);
  const ordered = deduplicate(records).sort((a, b) =>
    compare(a.time, b.time) || byId(a.run, b.run) || compare(a.invocation, b.invocation));
  const runs = new Map();
  const latest = new Map();
  const measures = new Map();
  const present = new Set();

  function add(record, samples) {
    present.add(`${record.time.slice(0, 10)} ${record.recipe.name}`);
    for (const sample of samples) {
      const key = `${sample.metric} ${sample.scope}`;
      if (!measures.has(key)) measures.set(key, []);
      measures.get(key).push({ record, sample });
    }
  }

  for (const record of ordered) {
    const { repo, source: origin, run, invocation, recipe, revision, job } = record;
    const source = recipe.name;
    const build = source === "build" && builds.get(invocation);
    if (repo !== "timfpark/collective" || origin !== "actions" || record.pr || record.head ||
        record.attempt !== 1 || record.retry_of || !sources.includes(source) ||
        (source === "build" ? !build : invocation !== source)) continue;
    if (!actionsId(run)) throw new Error("invalid Actions run ID");
    const originRun = runs.get(run) ?? { source, revision, job };
    if (supplied.has(run) || originRun.source !== source || originRun.revision !== revision || originRun.job !== job) {
      throw new Error("conflicting Actions run");
    }
    runs.set(run, originRun);
    const day = record.time.slice(0, 10);
    if (day < start || day >= end) continue;
    const coverage = source === "coverage";
    const samples = coverage ? record.samples : durations(record, build);
    if (ineligible(record) || !samples.length || (coverage && !completeCoverage(record))) {
      // Several workloads can share a run. Keep the most serious gap without dropping valid siblings.
      const status = gapStatus(record);
      if (!originRun.gap || statuses.indexOf(status) < statuses.indexOf(originRun.gap.status)) {
        originRun.gap = { day, source, status, run };
      }
    } else if (coverage) {
      // Select a whole snapshot, not the latest observation of each crate.
      latest.set(day, record);
    } else {
      add(record, samples);
    }
  }
  for (const record of latest.values()) {
    add(record, record.samples.filter((s) => coverageScopes.has(s.scope) &&
      (s.metric === "coverage.lines" || s.metric === "coverage.regions")));
  }

  const missing = [...supplied.values()].filter((g) => start <= g.day && g.day < end);
  for (const { gap } of runs.values()) if (gap) missing.push(gap);
  for (const { day, source } of missing) present.add(`${day} ${source}`);
  const until = Date.parse(end);
  for (let ms = Date.parse(start); ms < until; ms += 86400000) {
    const day = utcDay(ms);
    for (const source of sources) {
      if (!present.has(`${day} ${source}`)) missing.push({ day, source, status: "missing", run: null });
    }
  }
  missing.sort((a, b) => compare(a.day, b.day) || compare(a.source, b.source) || byId(a.run ?? "", b.run ?? ""));
  const revisions = new Map();
  const history = [...measures.keys()].sort().flatMap((key) => segments(measures.get(key), revisions));
  return {
    schema: "collective.dx.daily", version: 1, start, end, segments: history,
    revisions: Object.fromEntries([...revisions].sort(([a], [b]) => byId(a, b))), gaps: missing,
  };
}

if (require.main === module) {
  try {
    const options = Object.fromEntries(["start", "end", "records", "gaps"].map((key) => [key, { type: "string" }]));
    const { start, end, records, gaps } = parseArgs({ options }).values;
    if (!records || !gaps) throw new Error(usage);
    console.log(JSON.stringify(summarize({ start, end, records: lines(records), gaps: lines(gaps) })));
  } catch (error) {
    const reason = error.code?.startsWith("ERR_PARSE_ARGS") ? usage :
      error.code ? "cannot read UTF-8 input" : error instanceof SyntaxError ? "invalid JSON Lines" : error.message;
    console.error(`collective.dx: ${reason}`);
    process.exitCode = 1;
  }
}

module.exports = { summarize, validDay, readGaps, coverageScopes, coveragePercent };
