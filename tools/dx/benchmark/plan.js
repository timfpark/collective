"use strict";

const fs = require("node:fs");

function shouldMeasure(event, revision, history) {
  if (!/^[0-9a-f]{40}$/.test(revision)) throw new Error("expected a full commit SHA");
  if (event === "workflow_dispatch") return true;
  if (event !== "schedule") throw new Error("expected schedule or workflow_dispatch");
  // A successful scheduled skip preserves the same measured SHA. A manual
  // run may have measured a different commit from its workflow checkout.
  const last = history.find((run) => run.conclusion === "success" && run.head_branch === "main" &&
    (run.event === "schedule" ||
      (run.event === "workflow_dispatch" && run.display_title === `Build benchmark ${run.head_sha}`)));
  return last?.head_sha !== revision;
}

async function actions(endpoint) {
  const url = `https://api.github.com/repos/${process.env.GITHUB_REPOSITORY}/actions/${endpoint}`;
  const response = await fetch(url, {
    headers: { Authorization: `Bearer ${process.env.GH_TOKEN}` }, signal: AbortSignal.timeout(10000),
  });
  if (!response.ok) throw new Error(`Actions metadata: HTTP ${response.status}`);
  return response.json();
}

async function plan(env) {
  const event = env.GITHUB_EVENT_NAME;
  const revision = env.DX_REVISION;
  const job = await actions(`jobs/${env.DX_JOB}`);
  const started = Date.parse(job.started_at);
  if (String(job.run_id) !== env.GITHUB_RUN_ID || String(job.run_attempt) !== env.GITHUB_RUN_ATTEMPT ||
      !Number.isFinite(started) || started > Date.now()) throw new Error("invalid job start");
  const history = event === "schedule"
    ? (await actions("workflows/build-benchmark.yml/runs?branch=main&status=success&per_page=100")).workflow_runs
    : [];
  const measure = shouldMeasure(event, revision, history);
  fs.appendFileSync(env.GITHUB_OUTPUT, `started=${started}\nrevision=${revision}\nmeasure=${measure}\n`);
  if (!measure) fs.appendFileSync(env.GITHUB_STEP_SUMMARY, `Skipped: main is still at measured revision ${revision}.\n\n`);
}

if (require.main === module) {
  plan(process.env).catch((error) => {
    console.error(`collective.dx benchmark: ${error.message}`);
    process.exitCode = 1;
  });
}

module.exports = { shouldMeasure };
