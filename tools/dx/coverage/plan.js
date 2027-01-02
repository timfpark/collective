"use strict";

const fs = require("node:fs");
const path = require("node:path");
const { actions, loadHistory } = require("../history");

const commit = (value) => typeof value === "string" && /^[0-9a-f]{40}$/.test(value);

async function plan(env, get = actions(env), unzip) {
  const { GITHUB_REPOSITORY: repo, GITHUB_RUN_ID: run, GITHUB_EVENT_NAME: event, DX_JOB: job } = env;
  const manual = event === "workflow_dispatch";
  const revision = manual ? env.DX_REVISION : env.GITHUB_SHA;
  if (!manual && (event !== "schedule" || env.GITHUB_REF !== "refs/heads/main")) {
    throw new Error("expected a main schedule or explicit dispatch");
  }
  if (!commit(revision) || (manual && env.DX_BASE && !commit(env.DX_BASE))) {
    throw new Error("expected full commit SHAs for revision and optional base");
  }
  const current = await get(`jobs/${job}`);
  const started = Date.parse(current.started_at);
  if (String(current.id) !== job || current.name !== "coverage" || current.head_sha !== env.GITHUB_SHA ||
      String(current.run_id) !== run || String(current.run_attempt) !== env.GITHUB_RUN_ATTEMPT ||
      !Number.isFinite(started) || started > Date.now()) throw new Error("invalid coverage job provenance");

  const { measured, ...prior } = await loadHistory({ repo, run }, "coverage", get, unzip);
  const measure = manual || measured !== revision;
  const base = manual ? env.DX_BASE : measured;
  if (measure) {
    // Reuse these exact inputs for the comparison, without exposing a token
    // to the requested checkout or making another history request afterwards.
    const dir = path.join(env.RUNNER_TEMP, "dx-coverage");
    fs.mkdirSync(dir, { mode: 0o700 });
    fs.writeFileSync(path.join(dir, "prior.dx"), JSON.stringify(prior), { flag: "wx", mode: 0o600 });
  } else {
    fs.appendFileSync(env.GITHUB_STEP_SUMMARY, `Skipped: main is still at measured coverage revision ${revision}.\n`);
  }
  fs.appendFileSync(env.GITHUB_OUTPUT, `started=${started}\nmeasure=${measure}\nrevision=${revision}\nbase=${base ?? ""}\n`);
}

if (require.main === module) {
  plan(process.env).catch((error) => {
    console.error(`collective.dx coverage: ${error.code ?? error.message}`);
    process.exitCode = 1;
  });
}

module.exports = { plan };
