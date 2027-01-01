"use strict";

const { execFileSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { MAX_BYTES, MAX_SAMPLES, read, revision, validate, validateSample } = require("./index");
const { shouldMeasure } = require("./benchmark/plan");
const { completeCoverage } = require("./coverage/report");
const { WINDOW, BLOCK, advance, ineligible, table } = require("./trends");

const LIMIT = 2 ** 21;
const snapshotName = "comparison.dx";
const positive = (n) => Number.isSafeInteger(n) && n > 0;
const actionsId = (s) => typeof s === "string" && /^[1-9]\d{0,19}$/.test(s);
const recordName = (s) => /^(check|coverage|build\.[\w.-]+)\.json$/.test(s);
const workflows = {
  check: { file: "ci", job: "Repository checks" },
  build: { file: "build-benchmark", job: "benchmark", title: "Build benchmark", step: "Measure isolated builds" },
  coverage: {
    file: "coverage", job: "coverage", title: "Coverage trial", step: "Measure coverage within the remaining job budget",
  },
};

function requireData(valid) {
  if (!valid) throw new Error("invalid comparison data or provenance");
}

function checkRow(id, { count, recent, initial, first }) {
  const [metric, scope, unit, kind] = id.split(" ");
  requireData(positive(count) && Array.isArray(recent) && recent.length === Math.min(count, WINDOW) &&
    new Set(recent.map((p) => p[0])).size === recent.length);
  for (const [sha, value, total] of recent) {
    requireData(revision(sha) && (kind === "value" ? total === null : kind === "ratio" && positive(total)));
    validateSample({ metric, scope, status: "ok", unit, value, ...(total === null ? {} : { total }) });
  }
  if (count >= WINDOW && unit === "ms" && !metric.endsWith(".cost")) {
    requireData(Number.isFinite(initial) && initial >= 0 && initial <= Number.MAX_SAFE_INTEGER);
  } else requireData(initial === null);
  if (first !== null) {
    requireData(initial !== null && Array.isArray(first) && positive(first[0]) &&
      first[0] > WINDOW && first[0] <= count && (first[0] - WINDOW) % BLOCK === 0 &&
      revision(first[1]) && revision(first[2]));
  }
}

function checkSnapshot(data, record) {
  requireData(data.version === 1 && data.repo === record.repo && data.run === record.run &&
    data.job === record.job && data.attempt === record.attempt && data.revision === record.revision &&
    typeof data.onMain === "boolean" && typeof data.unavailable === "boolean" &&
    (data.diagnostics === null || actionsId(data.diagnostics)) &&
    (data.through === null || (positive(data.through) && data.through < Number(data.run))) &&
    typeof data.skipped === "string" && /^[a-z0-9 ,]{0,192}$/.test(data.skipped) &&
    Array.isArray(data.groups) && data.groups.length <= 64);
  for (const { last, rows, breaks } of data.groups) {
    validate(last, { repo: data.repo, source: "actions", attempt: 1, retry_of: null, pr: null, head: null });
    requireData(last.outcome.status === "ok" && last.revision && last.job &&
      Number(last.run) <= data.through && Array.isArray(breaks) &&
      breaks.every((s) => /^(recipe|environment)\.[a-z_]+$/.test(s)) &&
      Object.keys(rows).length <= MAX_SAMPLES);
    for (const [id, row] of Object.entries(rows)) checkRow(id, row);
  }
  return data;
}

function localRecords(dir) {
  const records = fs.readdirSync(dir).filter(recordName).sort().map((name) => {
    const file = path.join(dir, name);
    requireData(fs.lstatSync(file).isFile());
    return read(file, { source: "actions", invocation: name.slice(0, -5) });
  });
  requireData(records.length && records.length <= 64);
  return records;
}

function render(records, data) {
  const lines = ["", "### Advisory trends", ""];
  if (!data.diagnostics) lines.push("Diagnostic upload unavailable. See the run log.", "");
  for (const record of records) {
    validate(record, { repo: data.repo, revision: data.revision, run: data.run, job: data.job, attempt: data.attempt });
    lines.push(table(record, data.groups, data), "");
  }
  return lines.join("\n");
}

function replay(dir) {
  const records = localRecords(dir);
  return render(records, checkSnapshot(readSnapshot(path.join(dir, snapshotName)), records[0]));
}

function readSnapshot(file) {
  const stat = fs.lstatSync(file);
  requireData(stat.isFile() && stat.size <= LIMIT);
  return JSON.parse(fs.readFileSync(file, "utf8"));
}

// Never extract an artifact into the checkout. Read only named, size-bounded
// data members on stdout, without forwarding the Actions token to unzip.
function unpack(bytes) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "dx-main-"));
  const file = path.join(dir, "main.zip");
  function unzip(args, maxBuffer) {
    return execFileSync("unzip", args, {
      env: { PATH: process.env.PATH }, encoding: "utf8", maxBuffer, timeout: 2000, stdio: ["ignore", "pipe", "pipe"],
    });
  }
  try {
    fs.writeFileSync(file, bytes, { flag: "wx" });
    const names = unzip(["-Z1", file], 8192).trim().split("\n");
    requireData(names.length <= 65 && names.every((s) => recordName(s) || s === snapshotName));
    const entries = new Map();
    for (const name of names) {
      requireData(!entries.has(name));
      entries.set(name, JSON.parse(unzip(["-p", file, name], name === snapshotName ? LIMIT : MAX_BYTES)));
    }
    return entries;
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

function mainEvent(run, kind) {
  if (run.head_branch !== "main") return false;
  return kind === "check" ? run.event === "push" : run.event === "schedule" ||
    (run.event === "workflow_dispatch" && run.display_title === `${workflows[kind].title} ${run.head_sha}`);
}

function validRun(run, repo, kind) {
  return positive(run.id) && positive(run.run_attempt) && revision(run.head_sha) &&
    run.repository?.full_name === repo && run.head_repository?.full_name === repo &&
    run.path === `.github/workflows/${workflows[kind].file}.yml`;
}

function trustedRun(run, repo, kind) {
  return validRun(run, repo, kind) && mainEvent(run, kind) && run.conclusion === "success" &&
    (kind === "coverage" || run.run_attempt === 1);
}

const artifactName = (run, kind) => `dx-${kind}-${run.id}-${run.run_attempt}`;

function checkArtifact(run, kind, artifact) {
  const origin = artifact.workflow_run;
  requireData(artifact.name === artifactName(run, kind) && positive(artifact.id) &&
    origin?.id === run.id && origin.head_branch === "main" && origin.head_sha === run.head_sha &&
    (origin.repository_id === undefined || origin.repository_id === run.repository.id) &&
    (origin.head_repository_id === undefined || origin.head_repository_id === run.head_repository.id) &&
    (artifact.expired === undefined || typeof artifact.expired === "boolean") &&
    (artifact.expired === true || (positive(artifact.size_in_bytes) && artifact.size_in_bytes <= LIMIT)));
}

function workflowJob(run, kind, jobs) {
  const matches = jobs.filter((j) => j.name === workflows[kind].job);
  const job = matches[0];
  requireData(matches.length === 1 && positive(job.id) && job.run_id === run.id &&
    job.run_attempt === run.run_attempt && job.head_sha === run.head_sha &&
    (job.head_branch === undefined || job.head_branch === "main") &&
    (job.status === undefined || job.status === "completed") &&
    (job.url === undefined || job.url === `https://api.github.com/repos/${run.repository.full_name}/actions/jobs/${job.id}`) &&
    (run.conclusion !== "success" || job.conclusion === "success"));
  return job;
}

function compact(run, kind, job, bytes, unzip = unpack) {
  const entries = unzip(bytes);
  const snapshot = entries.get(snapshotName);
  requireData(entries.has(kind === "build" ? "build.batch.json" : `${kind}.json`));
  const records = [];
  for (const [file, document] of entries) {
    if (file === snapshotName) continue;
    requireData(kind === "build" ? file.startsWith("build.") : file === `${kind}.json`);
    const record = validate(document, {
      repo: run.repository.full_name, source: "actions", revision: run.head_sha, run: String(run.id),
      job: String(job.id), attempt: run.run_attempt, retry_of: null, pr: null, head: null, invocation: file.slice(0, -5),
    });
    requireData(record.recipe.name === kind && (run.conclusion !== "success" || record.outcome.status === "ok"));
    records.push(record);
  }
  if (entries.has(snapshotName)) requireData(checkSnapshot(snapshot, records[0]).onMain);
  return { records, snapshot };
}

async function download(run, kind, index, get, unzip) {
  const prefix = `runs/${run.id}`;
  const name = artifactName(run, kind);
  const matches = (item) => item.name === name && item.workflow_run?.id === run.id;
  let artifact = index.artifacts.find(matches);
  // In a busy repository even yesterday's benchmark may be off the first page.
  if (!artifact && index.total_count > index.artifacts.length) {
    artifact = (await get(`${prefix}/artifacts?name=${name}`)).artifacts.find(matches);
  }
  if (!artifact || artifact.expired) return null;
  checkArtifact(run, kind, artifact);
  const [{ jobs }, bytes] = await Promise.all([get(`${prefix}/jobs`), get(`artifacts/${artifact.id}/zip`, true)]);
  return compact(run, kind, workflowJob(run, kind, jobs), bytes, unzip);
}

async function history(record, kind, get, unzip = unpack) {
  const workflow = workflows[kind].file;
  // A single benchmark page covers the 90-day retention period, including
  // quiet nights. Keep the common PR lookup small and page only across gaps.
  const pageSize = kind === "check" ? WINDOW : 100;
  const list = (page) => get(`workflows/${workflow}.yml/runs?branch=main&status=success&per_page=${pageSize}&page=${page}`);
  const [first, index] = await Promise.all([list(1), get("artifacts?per_page=100")]);
  const records = [];
  const revisions = new Set();
  let groups;
  let through = 0;
  let newest = null;
  let measured = null;
  let missing = 0;
  for (let page = 1; page * pageSize <= 100; page++) {
    const { workflow_runs: runs } = page === 1 ? first : await list(page);
    const trusted = runs.filter((r) => r.id < Number(record.run) && trustedRun(r, record.repo, kind))
      .sort((a, b) => b.id - a.id);
    const pending = kind === "build" ?
      trusted.filter((r, i) => shouldMeasure(r.event, r.head_sha, trusted.slice(i + 1))) : trusted;
    // Usually only the latest snapshot is needed. Bootstrap older records in
    // small batches, counting measured revisions rather than workflow runs.
    while (pending.length && pending[0].id > through && revisions.size < WINDOW) {
      const width = Math.min(records.length || missing ? 4 : 1, WINDOW - revisions.size);
      const batch = pending.splice(0, width).filter((r) => r.id > through);
      const results = await Promise.all(batch.map((run) => download(run, kind, index, get, unzip)));
      for (const [n, prior] of results.entries()) {
        const run = batch[n];
        if (run.id <= through) break;
        if (!prior || (kind === "coverage" && !completeCoverage(prior.records[0]))) {
          missing++;
          continue;
        }
        // A complete retry may establish the nightly marker. advance() still
        // excludes retries from advisory baselines.
        if (kind === "coverage") measured ??= prior.records[0].revision;
        newest ??= run.id;
        records.push(...prior.records);
        if (prior.records.some((r) => !ineligible(r))) revisions.add(run.head_sha);
        if (!groups && prior.snapshot && !prior.snapshot.unavailable) {
          groups = prior.snapshot.groups;
          through = prior.snapshot.through ?? 0;
        }
      }
    }
    const oldest = Math.min(...runs.map((r) => r.id));
    if (runs.length < pageSize || page * pageSize >= first.total_count ||
        revisions.size >= WINDOW || through >= oldest) break;
    if (index.total_count === index.artifacts.length && !index.artifacts.some((a) =>
      a.name.startsWith(`dx-${kind}-`) && a.workflow_run?.head_branch === "main" && a.workflow_run.id < oldest)) break;
  }
  groups ??= [];
  const excluded = advance(groups, records);
  const skipped = [missing && `${missing} missing or skipped artifacts`, excluded].filter(Boolean).join(", ");
  return { groups, skipped, through: newest, unavailable: false, measured };
}

function actions(env, requestTimeout) {
  const deadline = requestTimeout ? null : AbortSignal.timeout(env.GITHUB_REF === "refs/heads/main" ? 10000 : 2000);
  return async (endpoint, archive) => {
    const url = `https://api.github.com/repos/${env.GITHUB_REPOSITORY}/actions/${endpoint}`;
    const signal = deadline ?? AbortSignal.timeout(requestTimeout);
    const response = await fetch(url, { headers: { Authorization: `Bearer ${env.GH_TOKEN}` }, signal });
    if (response.status !== 200) throw new Error(`Actions history HTTP ${response.status}`);
    if (!archive) return response.json();
    const chunks = [];
    let size = 0;
    for await (const chunk of response.body) {
      size += chunk.length;
      requireData(size <= LIMIT);
      chunks.push(chunk);
    }
    return Buffer.concat(chunks);
  };
}

async function loadHistory(record, kind, get, unzip) {
  try {
    return await history(record, kind, get, unzip);
  } catch (error) {
    console.error(`::warning::collective.dx: main history unavailable (${error.name === "TimeoutError" ? "timeout" : error.code ?? error.name})`);
    return { groups: [], skipped: "", through: null, unavailable: true, measured: null };
  }
}

async function publish(kind, env, get = actions(env), unzip = unpack) {
  requireData(Object.hasOwn(workflows, kind));
  const dir = path.join(env.RUNNER_TEMP, kind === "check" ? "dx-ci" : `dx-${kind}/records`);
  const records = localRecords(dir);
  const record = validate(records[0], { repo: env.GITHUB_REPOSITORY, job: env.DX_JOB, run: env.GITHUB_RUN_ID,
    attempt: Number(env.GITHUB_RUN_ATTEMPT), revision: kind === "check" ? env.GITHUB_SHA : env.DX_REVISION });
  const { repo, revision, run, job, attempt } = record;
  const onMain = env.GITHUB_REF === "refs/heads/main" && revision === env.GITHUB_SHA &&
    (kind === "check" ? env.GITHUB_EVENT_NAME === "push" : ["schedule", "workflow_dispatch"].includes(env.GITHUB_EVENT_NAME));
  const { groups, skipped, through, unavailable } = kind === "coverage"
    ? readSnapshot(path.join(env.RUNNER_TEMP, "dx-coverage/prior.dx"))
    : await loadHistory(record, kind, get, unzip);
  const data = checkSnapshot({ version: 1, repo, revision, run, job, attempt, onMain,
    diagnostics: env.DX_DIAGNOSTICS || null, groups, skipped, through, unavailable }, record);
  const text = render(records, data);
  const json = JSON.stringify(data);
  requireData(Buffer.byteLength(json) <= LIMIT);
  fs.writeFileSync(path.join(dir, snapshotName), json, { flag: "wx", mode: 0o600 });
  fs.appendFileSync(env.GITHUB_STEP_SUMMARY, `${text}\n`);
}

if (require.main === module) {
  publish(process.argv[2], process.env).catch((error) => {
    console.error(`::warning::collective.dx: advisory comparison unavailable (${error.code ?? error.name})`);
  });
}

module.exports = {
  actions, history, loadHistory, publish, replay, workflows, mainEvent, validRun, checkArtifact, workflowJob, compact,
};
