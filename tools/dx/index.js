"use strict";

const fs = require("node:fs");
const { isDeepStrictEqual } = require("node:util");

const MAX_BYTES = 256 * 1024;
const MAX_SAMPLES = 512;
const MAX_FAILURES = 64;
const oneOf = (...choices) => (value) => choices.includes(value);
const nullable = (check) => (value) => value === null || check(value);
const matches = (pattern) => (value) => typeof value === "string" && pattern.test(value);
const natural = (n) => Number.isSafeInteger(n) && n >= 0;
const positive = (n) => natural(n) && n > 0;
const actionsId = matches(/^[1-9]\d{0,19}$/);
const revision = matches(/^(?:[a-f0-9]{40}|[a-f0-9]{64})$/);
const digest = matches(/^[a-f0-9]{64}$/);
const version = matches(/^\d{1,4}\.\d{1,4}\.\d{1,4}$/);
const credential = /gh[pousr]_|github_pat_|glpat-|(?:AKIA|ASIA)[A-Z0-9]{16}|sk-[\w-]{16,}|xox[baprs]-|(?:bearer|password|secret|token|api[_-]?key):/i;

// No free text, paths, command lines or environment dumps, including in errors.
function label(value) {
  return typeof value === "string" && /^[\w][\w.,:-]{0,191}$/.test(value) &&
    !value.includes("..") && !credential.test(value);
}

const id = (value) => label(value) && /^[\w][\w.-]{0,63}$/.test(value);
const origin = { run: id, job: nullable(id), attempt: positive, invocation: id };
const key = ["repo", "source", ...Object.keys(origin)];

function fields(value, rules, name) {
  if (!value || typeof value !== "object" || Array.isArray(value) ||
      Object.keys(value).length !== Object.keys(rules).length) {
    throw new Error(`invalid ${name} fields`);
  }
  for (const [field, check] of Object.entries(rules)) {
    if (!Object.hasOwn(value, field) || !check(value[field])) {
      throw new Error(`invalid ${name}.${field}`);
    }
  }
}

const object = (rules, name) => (value) => {
  fields(value, rules, name);
  return true;
};
const identities = (check) => (values) =>
  Array.isArray(values) && values.length <= MAX_FAILURES && values.every(check);

const documentFields = {
  schema: oneOf("collective.dx"), version: oneOf(1),
  repo: (s) => typeof s === "string" && s.split("/").length === 2 && s.split("/").every(id),
  revision: nullable(revision), pr: nullable(positive), head: nullable(revision), base: nullable(revision),
  source: oneOf("local", "actions", "fabrica"), ...origin,
  retry_of: nullable(object(origin, "retry_of")),
  time: (s) => typeof s === "string" && s.length === 24 &&
    Number.isFinite(Date.parse(s)) && new Date(s).toISOString() === s,
  evidence: nullable(id),
  recipe: object({
    name: id, version: positive, collector: positive, profile: id, members: id,
    features: id, instrumentation: id,
  }, "recipe"),
  environment: object({
    os: id, arch: id, runner: id, cpus: positive, target: nullable(id), image: nullable(digest),
    jobs: nullable(positive), test_threads: nullable(positive),
    incremental: oneOf("default", "on", "off", "unknown"),
    lockfile: nullable(digest), target_origin: oneOf("empty", "existing", "restored", "unknown"),
    warmed_by: nullable(id), fetch: oneOf("downloads", "offline", "unknown"),
    rustc: nullable(version), cargo: nullable(version), node: version,
    rustfmt: nullable(version), clippy: nullable(version), markdownlint: nullable(version),
  }, "environment"),
  outcome: object({
    status: oneOf("ok", "failed"), exit_code: nullable((n) => natural(n) && n <= 255),
    signal: nullable(matches(/^SIG[A-Z0-9]{1,10}$/)), phase: nullable(label),
    diagnostic_only: oneOf(true, false),
    failure_class: nullable(oneOf("assertion", "compile", "lint", "setup", "infra", "timeout", "cancelled", "unknown")),
    failed_suites: identities(label),
    failed_tests: identities(object({ suite: label, name: label }, "failed_test")),
  }, "outcome"),
  samples: (items) => Array.isArray(items) && items.length > 0 && items.length <= MAX_SAMPLES,
};

const sampleKey = { metric: (s) => id(s) && /^[a-z][a-z0-9._]*$/.test(s), scope: label };

function validateSample(sample) {
  if (sample?.status === "ok") {
    fields(sample, {
      ...sampleKey, status: oneOf("ok"), value: natural, unit: oneOf("ms", "bytes", "count"),
      ...(Object.hasOwn(sample, "total") ? { total: natural } : {}),
    }, "sample");
    if (sample.total !== undefined && sample.value > sample.total) throw new Error("sample value exceeds total");
  } else {
    fields(sample, {
      ...sampleKey, status: oneOf("failed", "partial", "missing", "skipped"),
      reason: (s) => id(s) && /^[a-z][a-z0-9-]*$/.test(s),
    }, "sample");
  }
}

function deduplicate(documents, expected = {}) {
  const runs = new Map();
  for (const document of documents) {
    fields(document, documentFields, "document");
    const { samples, ...context } = document;
    const result = context.outcome;
    const failed = result.status === "failed";
    if ((result.exit_code === null) !== (result.signal !== null) ||
        (result.exit_code !== 0) !== failed || failed !== result.diagnostic_only ||
        failed !== (result.failure_class !== null) ||
        (!failed && (result.phase || result.failed_tests.length || result.failed_suites.length))) {
      throw new Error("inconsistent outcome");
    }
    for (const [field, value] of Object.entries(expected)) {
      if (!Object.hasOwn(context, field) || !isDeepStrictEqual(value, context[field])) {
        throw new Error("unexpected invocation provenance");
      }
    }
    const identity = JSON.stringify(key.map((field) => context[field]));
    if (!runs.has(identity)) runs.set(identity, { context, observations: new Map() });
    const run = runs.get(identity);
    if (!isDeepStrictEqual(run.context, context)) throw new Error("conflicting invocation replay");
    for (const sample of samples) {
      validateSample(sample);
      const name = JSON.stringify([sample.metric, sample.scope]);
      const previous = run.observations.get(name);
      if (previous && !isDeepStrictEqual(sample, previous)) throw new Error("conflicting sample replay");
      run.observations.set(name, sample);
    }
  }
  return Array.from(runs.values(), ({ context, observations }) => {
    const document = { ...context, samples: [...observations.values()] };
    if (observations.size > MAX_SAMPLES || Buffer.byteLength(JSON.stringify(document)) > MAX_BYTES) {
      throw new Error("oversized invocation");
    }
    return document;
  });
}

function validate(document, expected) {
  return deduplicate([document], expected)[0];
}

function read(file, expected) {
  const stat = fs.statSync(file);
  if (!stat.isFile() || stat.size > MAX_BYTES) throw new Error("expected a bounded JSON file");
  let data;
  try {
    data = JSON.parse(fs.readFileSync(file, "utf8"));
  } catch (error) {
    if (!(error instanceof SyntaxError)) throw error;
    throw new Error("invalid JSON");
  }
  return validate(data, expected);
}

function coverageRatio({ value, total }) {
  return `${value}/${total} count (${(100 * value / total).toFixed(2)}%, ${total - value} missed)`;
}

function rankings(samples) {
  const ranked = { "lint.clippy": [], "test.suite": [] };
  for (const s of samples) {
    if (s.status === "ok" && Object.hasOwn(ranked, s.metric)) ranked[s.metric].push(s);
  }
  for (const items of Object.values(ranked)) items.sort((a, b) => b.value - a.value);
  return ranked;
}

function render(document) {
  const { source, run, job, attempt, invocation, outcome, samples, retry_of: retry } = validate(document);
  const status = outcome.diagnostic_only
    ? `failed (${outcome.failure_class}, ${outcome.signal ?? `exit ${outcome.exit_code}`}); diagnostic only`
    : "ok";
  const origin = `${source} ${run}${job ? `/${job}` : ""} attempt ${attempt}`;
  const lines = [`collective.dx v1 ${origin} ${invocation}: ${status} (1 run, ${samples.length} samples)`];
  if (retry) lines.push(`Retry of: ${retry.run}/${retry.job} attempt ${retry.attempt} ${retry.invocation}`);
  const steps = [];
  const gaps = [];
  const ranked = rankings(samples);
  for (const s of samples) {
    const name = s.scope === "workspace" ? s.metric : `${s.metric}[${s.scope}]`;
    if (s.status !== "ok") {
      if (s.metric === "coverage.changed_lines" && s.reason === "not-applicable") {
        gaps.push(`${name} not applicable`);
      } else {
        const status = s.metric === "coverage.changed_lines" && s.status === "missing" ? "unavailable" : s.status;
        gaps.push(`${name} ${status} (${s.reason})`);
      }
    } else if (Object.hasOwn(ranked, s.metric)) {
      continue;
    } else if (s.metric.startsWith("coverage.") && s.unit === "count" && s.total > 0) {
      steps.push(`${name} ${coverageRatio(s)}`);
    } else {
      const value = s.total === undefined ? s.value : `${s.value}/${s.total}`;
      const nested = s.metric === "test.nested" ? " (CLI build inside execution)" : "";
      steps.push(`${name} ${value} ${s.unit}${nested}`);
    }
  }
  for (let i = 0; i < steps.length; i += 4) lines.push(steps.slice(i, i + 4).join("; "));
  for (const [metric, items] of Object.entries(ranked)) {
    if (!items.length) continue;
    const top = items.slice(0, 3);
    lines.push(`${metric} (slowest of ${items.length}): ` +
      top.map((s) => `${s.scope} ${s.value} ${s.unit}`).join("; "));
  }
  if (outcome.phase) lines.push(`Failed phase: ${outcome.phase}`);
  if (outcome.failed_suites.length) lines.push(`Failed suites: ${outcome.failed_suites.join(", ")}`);
  if (outcome.failed_tests.length) {
    lines.push(`Failed tests: ${outcome.failed_tests.map((t) => `${t.suite}::${t.name}`).join(", ")}`);
  }
  if (gaps.length) lines.push(gaps.join("; "));
  return lines.join("\n");
}

module.exports = {
  MAX_BYTES, MAX_FAILURES, MAX_SAMPLES, id, label, version, actionsId, revision, digest, fields,
  validateSample, validate, deduplicate, read,
  render, coverageRatio, rankings, compare: (...args) => require("./trends").compare(...args),
};

if (require.main === module) {
  try {
    const files = process.argv.slice(2);
    if (!files.length) throw new Error("usage: node tools/dx <record.json> ...");
    if (files[0] === "--compare") {
      console.log(require("./trends").command(files.slice(1)));
    } else if (files[0] === "--replay" && files.length === 2) {
      console.log(require("./history").replay(files[1]));
    } else {
      for (const record of deduplicate(files.map((file) => read(file)))) console.log(render(record));
    }
  } catch (error) {
    console.error(`collective.dx: ${error.code ? "cannot read record" : error instanceof SyntaxError ? "invalid JSON" : error.message}`);
    process.exitCode = 1;
  }
}
