"use strict";

const { createHash } = require("node:crypto");
const fs = require("node:fs");
const path = require("node:path");
const { isDeepStrictEqual } = require("node:util");
const { label, read, render, validate } = require("./index");

const gap = (metric, reason, status = "missing") => ({ metric, scope: "workspace", status, reason });
const count = (metric, value) => ({ metric, scope: "workspace", status: "ok", unit: "count", value });

function elapsed(metric, start, end, reason) {
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end)) return gap(metric, reason);
  if (end < start) return gap(metric, "out-of-order", "partial");
  return { metric, scope: "workspace", status: "ok", unit: "ms", value: end - start };
}

// Absolute monotonic readings can cross a Linux container boundary only on
// the same boot and in the same time namespace. Never export either ID.
function clock() {
  return {
    ms: Number(process.hrtime.bigint() / 1000000n),
    boot: fs.readFileSync("/proc/sys/kernel/random/boot_id", "utf8").trim(),
    namespace: fs.readlinkSync("/proc/self/ns/time"),
  };
}

// Local image IDs include build timestamps and runner-specific UID layers.
function containerDigest() {
  const dockerfile = fs.readFileSync(".devcontainer/Dockerfile", "utf8");
  const config = fs.readFileSync(".devcontainer/devcontainer.json", "utf8");
  const stages = dockerfile.split(/\r?\n/).filter((line) => /^\s*FROM\s/i.test(line));
  if (JSON.parse(config)?.build?.dockerfile !== "Dockerfile" || stages.length !== 1 ||
      !/^\s*FROM\s+\S+@sha256:[a-f0-9]{64}\s*$/i.test(stages[0])) {
    throw new Error("expected a single pinned dev-container base");
  }
  return createHash("sha256").update(dockerfile).update("\0").update(config).digest("hex");
}

function containerTimes({ start, entry, end }, job) {
  const sameClock = (stamp) => start?.boot && start.namespace &&
    stamp?.boot === start.boot && stamp.namespace === start.namespace;
  const step = job?.steps?.find((s) => s.name === "Run checks in the dev container");
  const combined = sameClock(end)
    ? elapsed("ci.devcontainer", start.ms, end.ms, "missing-clock")
    : elapsed("ci.devcontainer", Date.parse(step?.started_at), Date.parse(step?.completed_at), "missing-step");
  const setup = sameClock(entry) && sameClock(end) && entry.ms <= end.ms
    ? elapsed("ci.setup", start.ms, entry.ms, "missing-clock")
    : gap("ci.setup", "no-shared-clock");
  return [combined, setup];
}

function matchesJob(job, record) {
  // For pull_request the jobs API names the head; checkout tests the merge.
  return job?.name === "Repository checks" && job.run_attempt === record.attempt &&
    String(job.run_id) === record.run && String(job.id) === record.job &&
    job.url === `https://api.github.com/repos/${record.repo}/actions/jobs/${record.job}` &&
    job.head_sha === (record.head ?? record.revision);
}

function jobTimes(job) {
  const start = Date.parse(job?.started_at);
  return [
    elapsed("ci.queue", Date.parse(job?.created_at), start, "missing-job-metadata"),
    elapsed("ci.job", start, Date.parse(job?.completed_at),
      job?.status === "in_progress" ? "job-in-progress" : "missing-job-metadata"),
  ];
}

function finish(record, job) {
  if (record.source !== "actions" || record.invocation !== "check" || !matchesJob(job, record) ||
      job.status !== "completed") throw new Error("expected matching completed Actions job");
  const times = jobTimes(job);
  const samples = record.samples.filter((s) => !times.some((t) => t.metric === s.metric));
  return validate({ ...record, samples: [...samples, ...times] });
}

function failures({ outcome }) {
  if (outcome.failure_class !== "assertion") return [];
  const tests = [...outcome.failed_tests];
  for (const suite of outcome.failed_suites) {
    if (!tests.some((test) => test.suite === suite)) tests.push({ suite });
  }
  return tests;
}

function startingEnvironment({ warmed_by, fetch, ...inputs }) {
  return inputs;
}

function correlate(record, previous) {
  if (record.attempt === 1) {
    const first = failures(record).length;
    if (first) record.samples.push(count("ci.first_failures", first), count("ci.not_retried", first));
    return;
  }
  if (!previous) {
    record.samples.push(gap("ci.retry_pass", "missing-prior-attempt"));
    return;
  }
  const { environment } = record;
  const failed = failures(previous);
  if (!environment.image || !environment.lockfile || !environment.rustc || !environment.cargo ||
      !isDeepStrictEqual(startingEnvironment(previous.environment), startingEnvironment(environment)) ||
      !isDeepStrictEqual(previous.recipe, record.recipe)) {
    record.samples.push(gap("ci.retry_pass", "changed-or-unknown-inputs", "skipped"));
    if (failed.length) record.samples.push(count("ci.not_retried", failed.length));
    return;
  }
  const { run, job, attempt, invocation } = previous;
  record.retry_of = { run, job, attempt, invocation };
  if (!failed.length) {
    record.samples.push(gap("ci.retry_pass", "no-prior-assertion", "skipped"));
    return;
  }

  const again = failures(record);
  let passes = 0;
  let retried = 0;
  for (const { suite, name } of failed) {
    const ran = record.samples.some((s) => s.status === "ok" &&
      ((s.metric === "test.suite" && s.scope === suite) || s.metric === suite ||
       (s.metric === "test.doctests" && suite.endsWith(":doctests"))));
    if (again.some((test) => test.suite === suite && (!name || test.name === name))) {
      retried++;
    } else if (ran && record.outcome.status === "ok") {
      retried++;
      passes++;
    }
  }
  record.samples.push(count("ci.not_retried", failed.length - retried),
    retried ? { ...count("ci.retry_pass", passes), total: retried } : gap("ci.retry_pass", "no-confirmed-retry"));
}

function report(local, identity, jobs, marks, previous) {
  validate(local, { repo: identity.repo, revision: identity.revision, invocation: "check",
    source: "local", attempt: 1, retry_of: null, job: null });
  if (local.recipe.name !== "check" || local.samples.some((s) => s.metric.startsWith("ci.")) ||
      !local.samples.some((s) => s.metric === "check.total" && s.unit === "ms")) {
    throw new Error("not an ordinary check");
  }
  const { image, ...origin } = identity;
  const record = validate({
    ...local, ...origin, source: "actions", evidence: "details.txt",
    environment: { ...local.environment, runner: "ubuntu-latest", image },
  });
  const job = jobs.find((item) => matchesJob(item, record));
  record.samples.push(...containerTimes(marks, job), ...jobTimes(job));
  if (!image) record.samples.push(gap("ci.image", "missing-image"));
  if (previous) {
    const prior = jobs.find((item) => matchesJob(item, previous));
    if (!prior || prior.status !== "completed" ||
        prior.conclusion !== (previous.outcome.status === "ok" ? "success" : "failure")) {
      previous = null;
    } else {
      validate(previous, {
        ...origin, source: "actions", job: String(prior.id), attempt: record.attempt - 1, invocation: "check",
      });
    }
  }
  correlate(record, previous);
  return validate(record);
}

function json(file, limit) {
  const stat = fs.lstatSync(file);
  if (!stat.isFile() || stat.size > limit) throw new Error("unbounded metadata");
  return JSON.parse(fs.readFileSync(file, "utf8"));
}

function optional(name, load) {
  try {
    return load();
  } catch (error) {
    console.error(`collective.dx: ${name} unavailable (${error.code ?? error.name})`);
    return null;
  }
}

function checkFile(file, expected) {
  if (fs.realpathSync(file) !== path.resolve(file)) throw new Error("linked check evidence");
  return read(file, expected);
}

function publish(env) {
  const tmp = fs.realpathSync(env.RUNNER_TEMP);
  const { GITHUB_REPOSITORY: repo, GITHUB_SHA: revision, GITHUB_RUN_ID: run, DX_JOB: job } = env;
  const identity = {
    repo, revision, run, job, attempt: Number(env.GITHUB_RUN_ATTEMPT),
    pr: env.DX_PR ? Number(env.DX_PR) : null, head: env.DX_HEAD || null, base: env.DX_BASE || null,
    image: optional("container recipe", containerDigest),
  };
  const files = fs.readdirSync("target/dx").filter((f) => f.endsWith(".json"));
  if (files.length !== 1) throw new Error("expected one check record");
  const local = checkFile(path.join("target/dx", files[0]), { evidence: files[0] });
  if ((env.DX_CHECK === "success") !== (local.outcome.status === "ok")) {
    throw new Error("unexpected check outcome");
  }
  const cacheKey = env.DX_CARGO_CACHE_KEY;
  if (cacheKey) {
    if (!label(cacheKey)) throw new Error("invalid Cargo cache key");
    local.environment.target_origin = local.environment.target_origin === "existing" ? "restored" : "unknown";
  }
  const jobs = optional("Actions jobs", () => json(path.join(tmp, "dx-jobs.json"), 2 ** 21).jobs);
  const marks = {
    start: optional("start clock", () => json(path.join(tmp, "dx-start"), 512)),
    entry: optional("entry clock", () => json(".dx-entry", 512)),
    end: optional("end clock", () => json(path.join(tmp, "dx-end"), 512)),
  };
  const previous = identity.attempt > 1 ? optional("previous attempt", () =>
    checkFile(path.join(tmp, "dx-previous/check.json"), {
      source: "actions", repo, revision, run, attempt: identity.attempt - 1, invocation: "check",
      pr: identity.pr, head: identity.head, base: identity.base,
    })) : null;
  const record = report(local, identity, Array.isArray(jobs) ? jobs : [], marks, previous);
  const dir = path.join(tmp, "dx-ci");
  fs.mkdirSync(dir, { mode: 0o700 });
  fs.writeFileSync(path.join(dir, "check.json"), JSON.stringify(record), { flag: "wx" });
  const text = render(record);
  console.log(text);
  const details = record.samples.map((s) => `${s.metric} [${s.scope}] ${s.status}: ` +
    (s.status === "ok" ? `${s.value}${s.total === undefined ? "" : `/${s.total}`} ${s.unit}` : s.reason));
  if (cacheKey) details.push(`Matched Cargo cache: ${cacheKey}`);
  fs.writeFileSync(path.join(dir, record.evidence), [text, "", ...details, ""].join("\n"), { flag: "wx" });
  fs.appendFileSync(env.GITHUB_STEP_SUMMARY, `### Repository check timing\n\n\`\`\`text\n${text}\n\`\`\`\n`);
}

if (require.main === module) {
  try {
    const [command, file, job] = process.argv.slice(2);
    if (command === "clock") console.log(JSON.stringify(clock()));
    else if (command === "report") publish(process.env);
    else if (command === "finish" && file && job) console.log(JSON.stringify(finish(read(file), json(job, 2 ** 20))));
    else throw new Error("usage: node tools/dx/ci.js clock|report|finish <check.json> <job.json>");
  } catch (error) {
    console.error(`collective.dx: CI evidence unavailable: ${error.code ?? (error instanceof SyntaxError ? "invalid JSON" : error.message)}`);
    process.exitCode = 1;
  }
}

module.exports = { report, finish };
