"use strict";

const fs = require("node:fs");
const path = require("node:path");
const { isDeepStrictEqual, parseArgs } = require("node:util");
const { workloads } = require("./benchmark/build");
const { completeCoverage } = require("./coverage/report");
const { actions, workflows, mainEvent, validRun, checkArtifact, workflowJob, compact } = require("./history");
const { ineligible } = require("./trends");

const repo = "timfpark/collective";
const dayMs = 86400000;
const pageSize = 100;
const usage = "usage: node tools/dx/import.js --start YYYY-MM-DD --end YYYY-MM-DD " +
  "--source check|build|coverage|all --out DIR";
const buildCases = [{ id: "batch", metric: "build.cost" }, { id: "fetch", metric: "build.fetch" },
  ...workloads({ features: {} })];
const day = (ms) => new Date(ms).toISOString().slice(0, 10);
const timestamp = (ms) => new Date(ms).toISOString().replace(".000Z", "Z");

class ImportError extends Error {}

function midnight(date) {
  const ms = Date.parse(date);
  if (!Number.isFinite(ms) || day(ms) !== date) throw new ImportError(usage);
  return ms;
}

function runTime(value) {
  const ms = Date.parse(value);
  if (!Number.isFinite(ms) || (timestamp(ms) !== value && new Date(ms).toISOString() !== value)) {
    throw new ImportError("invalid Actions timestamp");
  }
  return ms;
}

async function pages(get, endpoint, field) {
  const prefix = `${endpoint}${endpoint.includes("?") ? "&" : "?"}per_page=${pageSize}&page=`;
  const items = new Map();
  let total;
  for (let page = 1; ; page++) {
    const response = await get(prefix + page);
    const rows = response?.[field];
    const offset = (page - 1) * pageSize;
    total ??= response?.total_count;
    if (!Number.isSafeInteger(total) || total < 0 || response.total_count !== total ||
        response.incomplete_results || !Array.isArray(rows) || rows.length !== Math.min(pageSize, total - offset)) {
      throw new ImportError(`incomplete Actions ${field} page ${page}`);
    }
    if (field === "workflow_runs" && total >= 1000) return { capped: total };
    const before = items.size;
    for (const item of rows) {
      if (!Number.isSafeInteger(item?.id) || item.id < 1) throw new ImportError(`invalid Actions ${field} ID`);
      if (field !== "workflow_runs" && typeof item.name !== "string") throw new ImportError(`invalid Actions ${field} name`);
      if (items.has(item.id) && !isDeepStrictEqual(items.get(item.id), item)) {
        throw new ImportError(`conflicting Actions ${field} for ID ${item.id}`);
      }
      items.set(item.id, item);
    }
    if (page > 1 && items.size === before) throw new ImportError(`repeated Actions ${field} page`);
    if (offset + rows.length === total) return [...items.values()];
  }
}

async function* discover(get, source, start, end) {
  const created = `${timestamp(start)}..${timestamp(end - 1000)}`;
  const endpoint = `workflows/${workflows[source].file}.yml/runs?branch=main&created=${created}`;
  const runs = await pages(get, endpoint, "workflow_runs");
  if (Array.isArray(runs)) {
    yield* runs;
    return runs.length;
  }
  // Filtered Actions searches expose at most 1,000 runs. Split on whole
  // seconds because both endpoints of GitHub's created range are inclusive.
  const middle = start + Math.floor((end - start) / 2000) * 1000;
  if (middle === start) throw new ImportError("Actions search limit reached within one second");
  const left = yield* discover(get, source, start, middle);
  const right = yield* discover(get, source, middle, end);
  if (left + right < runs.capped) throw new ImportError("incomplete split Actions search");
  return left + right;
}

function complete(source, records) {
  if (records.some((r) => ineligible(r) || !r.samples.some((s) => s.status === "ok"))) return false;
  if (source === "coverage") return completeCoverage(records[0]);
  const timed = (record, metric) => record?.samples.some((s) => s.metric === metric && s.unit === "ms");
  if (source === "check") return timed(records[0], "check.total");
  // A batch can contain valid individual files but lack an entire workload.
  return buildCases.every(({ id, metric }) => timed(records.find((r) => r.invocation === `build.${id}`), metric));
}

async function observation(run, source, get, unzip) {
  if (run.run_attempt > 1 || run.conclusion === "skipped") return { status: "skipped" };
  if (run.conclusion === null) return { status: "partial" };
  if (typeof run.conclusion !== "string" || !run.conclusion || (run.status && run.status !== "completed")) {
    throw new ImportError("invalid Actions run status");
  }
  const failed = run.conclusion !== "success";
  const prefix = `runs/${run.id}`;
  const artifacts = await pages(get, `${prefix}/artifacts`, "artifacts");
  const matches = artifacts.filter((a) => /^dx-(check|build|coverage)-\d/.test(a.name));
  if (matches.length > 1) throw new ImportError(`conflicting compact artifacts for run ${run.id}`);
  const artifact = matches[0];
  if (artifact) {
    checkArtifact(run, source, artifact);
    if (artifact.expired) return { status: "expired" };
  } else if (failed || run.event !== "schedule") {
    return { status: failed ? "failed" : "missing" };
  }

  const jobs = await pages(get, `${prefix}/jobs`, "jobs");
  if (!artifact && !jobs.length) return { status: "missing" };
  const job = workflowJob(run, source, jobs);
  // The nightly job succeeds even when it intentionally runs no measurement.
  // An absent upload alone is not evidence that the revision was unchanged.
  const skipped = run.event === "schedule" &&
    job.steps?.some((s) => s.name === workflows[source].step && s.conclusion === "skipped");
  if (!artifact) return { status: skipped ? "skipped" : "missing" };
  if (skipped) throw new ImportError(`unexpected artifact for skipped run ${run.id}`);
  const bytes = await get(`artifacts/${artifact.id}/zip`, true);
  const { records } = compact(run, source, job, bytes, unzip);
  const time = records.find((r) => r.invocation === "build.batch")?.time ?? records[0].time;
  if (failed || records.some((r) => r.samples.some((s) => s.status === "failed"))) return { status: "failed", time };
  if (records.every((r) => r.samples.every((s) => s.status === "skipped"))) return { status: "skipped", time };
  return complete(source, records) ? { records } : { status: "partial", time };
}

function publish(out, records, gaps) {
  const parent = path.dirname(out);
  fs.mkdirSync(parent, { recursive: true, mode: 0o700 });
  const staging = fs.mkdtempSync(path.join(parent, ".dx-import-"));
  try {
    for (const [name, rows] of [["records", records], ["gaps", gaps]]) {
      const file = fs.openSync(path.join(staging, `${name}.jsonl`), "wx", 0o600);
      try {
        for (const row of rows) fs.writeFileSync(file, `${JSON.stringify(row)}\n`);
      } finally {
        fs.closeSync(file);
      }
    }
    fs.renameSync(staging, out);
  } finally {
    fs.rmSync(staging, { recursive: true, force: true });
  }
}

async function importRange({ start, end, source, out }, request, unzip) {
  const from = midnight(start);
  const to = midnight(end);
  if (to <= from || to - from > 90 * dayMs || !out ||
      (source !== "all" && !Object.hasOwn(workflows, source))) throw new ImportError(usage);
  if (fs.existsSync(out)) throw new ImportError("choose a new output directory");
  if (!request) {
    if (!process.env.GH_TOKEN) throw new ImportError("read-only Actions credentials required");
    request = actions({ GITHUB_REPOSITORY: repo, GH_TOKEN: process.env.GH_TOKEN }, 30000);
  }
  async function get(...args) {
    try {
      return await request(...args);
    } catch (cause) {
      throw new ImportError("Actions request failed", { cause });
    }
  }

  const records = [];
  const gaps = [];
  const seen = new Set();
  for (const kind of source === "all" ? Object.keys(workflows) : [source]) {
    const missing = new Set();
    for (let ms = from; ms < to; ms += dayMs) missing.add(day(ms));
    // A job queued before midnight can start measuring on the requested day.
    for await (const run of discover(get, kind, from - dayMs, to)) {
      if (typeof run.event !== "string" || typeof run.head_branch !== "string") {
        throw new ImportError(`invalid ${kind} trigger for run ${run.id}`);
      }
      if (!mainEvent(run, kind)) continue;
      if (!validRun(run, repo, kind) || seen.has(run.id)) throw new ImportError(`invalid ${kind} run ${run.id}`);
      seen.add(run.id);
      const created = runTime(run.created_at);
      if (created >= to || created < from - dayMs || (run.updated_at && runTime(run.updated_at) < from)) continue;
      const result = await observation(run, kind, get, unzip).catch((cause) => {
        if (cause instanceof ImportError) throw cause;
        throw new ImportError(`invalid or conflicting ${kind} evidence for run ${run.id}`, { cause });
      });
      if (result.status) {
        const date = (result.time ?? run.created_at).slice(0, 10);
        if (date < start || date >= end) continue;
        gaps.push({ day: date, source: kind, status: result.status, run: String(run.id) });
        missing.delete(date);
      } else {
        for (const record of result.records) {
          const date = record.time.slice(0, 10);
          if (date < start || date >= end) continue;
          records.push(record);
          missing.delete(date);
        }
      }
    }
    for (const date of missing) gaps.push({ day: date, source: kind, status: "missing", run: null });
  }
  records.sort((a, b) => a.time.localeCompare(b.time) || a.run - b.run || a.invocation.localeCompare(b.invocation));
  gaps.sort((a, b) => a.day.localeCompare(b.day) || a.source.localeCompare(b.source) || a.run - b.run);
  publish(out, records, gaps);
}

async function main() {
  const options = Object.fromEntries(["start", "end", "source", "out"].map((key) => [key, { type: "string" }]));
  await importRange(parseArgs({ options }).values);
}

if (require.main === module) {
  main().catch((error) => {
    const reason = error instanceof ImportError ? error.message :
      error.code?.startsWith("ERR_PARSE_ARGS") ? usage : "invalid Actions evidence or output error";
    console.error(`collective.dx: import incomplete: ${reason}`);
    process.exitCode = 1;
  });
}

module.exports = { importRange };
