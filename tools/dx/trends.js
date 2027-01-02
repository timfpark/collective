"use strict";

const { deduplicate, rankings, read, revision, validate } = require("./index");

const WINDOW = 20;
const BLOCK = 5;
const coverage = (s) => ["coverage.lines", "coverage.regions", "coverage.changed_lines"].includes(s.metric);
const duration = (s) => s.unit === "ms" && !s.metric.endsWith(".cost");
const key = (s) => `${s.metric} ${s.scope} ${s.unit} ${s.total === undefined ? "value" : "ratio"}`;
const name = (s) => s.scope === "workspace" ? s.metric : `${s.metric}[${s.scope}]`;
const sameSeries = (a, b) => a.repo === b.repo && a.source === b.source && a.invocation === b.invocation;

function conditions(record) {
  const fields = {};
  for (const section of ["environment", "recipe"]) {
    for (const field of Object.keys(record[section]).sort()) {
      if (field !== "lockfile") fields[`${section}.${field}`] = record[section][field];
    }
  }
  return fields;
}

function changes(a, b) {
  const before = conditions(a);
  const after = conditions(b);
  return Object.keys(before).filter((field) => before[field] !== after[field]);
}

function ineligible(record) {
  const { environment: env, recipe, samples } = record;
  if (record.outcome.status !== "ok") return "failed run";
  if (record.attempt !== 1 || record.retry_of) return "retry";
  // Null parallelism means the tool defaults on the recorded CPU count.
  if (!record.revision || !env.target || !env.cargo || !env.rustc ||
      (record.source === "actions" && (!record.job || !env.image)) ||
      (recipe.name === "check" && (!env.rustfmt || !env.clippy || !env.markdownlint)) ||
      (recipe.name === "coverage" && recipe.instrumentation === "cargo-llvm-cov") ||
      Object.values(env).includes("unknown") || Object.values(recipe).includes("unknown")) {
    return "unknown conditions";
  }
  if (samples.some((s) => s.status === "failed" || s.status === "partial" || s.metric === "collector" ||
      (s.status === "missing" && !s.metric.startsWith("ci.") && s.metric !== "coverage.changed_lines"))) {
    return "incomplete run";
  }
  return null;
}

function gap(s) {
  if (s.status !== "ok") return `${s.status} (${s.reason})`;
  if (coverage(s) && (s.unit !== "count" || !s.total)) return "missing coverage denominator";
  return null;
}

function median(numbers) {
  numbers.sort((a, b) => a - b);
  const middle = Math.floor(numbers.length / 2);
  return (numbers[middle] + numbers[numbers.length - 1 - middle]) / 2;
}

function slow(metric, value, prior) {
  const delta = value - prior;
  return prior > 0 && delta * 100 >= prior * 15 && delta >= (metric === "build.edit" ? 500 : 5000);
}

// The rolling window moves on every main observation. Drift instead advances
// in fixed blocks *after* the initial window, even across artifact boundaries.
function append(row, sample, sha) {
  const recent = [...(row?.recent ?? []), [sha, sample.value, sample.total ?? null]].slice(-WINDOW);
  const count = (row?.count ?? 0) + 1;
  let initial = row?.initial ?? null;
  let first = row?.first ?? null;
  if (duration(sample) && count === WINDOW) initial = median(recent.map((p) => p[1]));
  if (initial !== null && count > WINDOW && (count - WINDOW) % BLOCK === 0) {
    const block = recent.slice(-BLOCK);
    first = slow(sample.metric, median(block.map((p) => p[1])), initial)
      ? first ?? [count, block[0][0], sha] : null;
  }
  return { count, recent, initial, first };
}

function advance(groups, records) {
  const skipped = new Map();
  const seen = new Set();
  const ordered = deduplicate(records).sort((a, b) => a.time.localeCompare(b.time) || a.run.localeCompare(b.run));
  for (const record of ordered) {
    const reason = record.pr || record.head ? "not main" : ineligible(record);
    if (reason) {
      skipped.set(reason, (skipped.get(reason) ?? 0) + 1);
      continue;
    }
    const identity = [record.repo, record.source, record.invocation, record.revision].join(" ");
    if (seen.has(identity)) continue;
    seen.add(identity);
    let group = groups.find((g) => sameSeries(g.last, record));
    const breaks = group ? changes(group.last, record) : [];
    if (!group) {
      group = { rows: {}, breaks };
      groups.push(group);
    } else if (breaks.length) {
      group.rows = {};
      group.breaks = breaks;
    }
    group.last = record;
    for (const sample of record.samples) {
      if (gap(sample) || sample.metric === "coverage.changed_lines") continue;
      const id = key(sample);
      const row = group.rows[id];
      if (row?.recent.some(([sha]) => sha === record.revision)) continue;
      group.rows[id] = append(row, sample, record.revision);
    }
  }
  return [...skipped].map(([reason, count]) => `${count} ${reason}`).join(", ");
}

function checkedPairs(candidate, pairs, base) {
  if (pairs.length > 2) throw new Error("expected at most two repeat/base pairs");
  const identity = (r) => JSON.stringify([r.run, r.job, r.invocation]);
  const seen = new Set([identity(candidate)]);
  function check(record, expected) {
    if (seen.has(identity(record)) || !revision(expected) || record.revision !== expected ||
        !sameSeries(candidate, record) || changes(candidate, record).length ||
        record.pr || record.head || ineligible(record)) return null;
    seen.add(identity(record));
    return record;
  }
  return pairs.map(([repeat, control]) => {
    const match = check(validate(repeat), candidate.revision);
    const paired = check(validate(control), base);
    return match && paired && base !== candidate.revision ? [match, paired] : null;
  });
}

function verdict(sample, prior, pairs) {
  const slower = (value) => slow(sample.metric, value, prior);
  let votes = Number(slower(sample.value));
  let observations = 1;
  let runner = 0;
  for (const pair of pairs) {
    if (!pair) continue;
    const [repeat, base] = pair.map((r) => r.samples.find((s) => !gap(s) && key(s) === key(sample)));
    if (!repeat || !base) continue;
    observations++;
    if (slower(repeat.value)) {
      votes++;
      if (slower(base.value)) runner++;
    }
  }
  if (runner) return "unconfirmed; likely runner-wide slowdown (paired base also slow)";
  if (observations === 3 && votes >= 2) return `confirmed slowdown (${votes} of 3)`;
  if (votes) return `unconfirmed (${votes} of ${observations})`;
  return "";
}

const number = (value) => String(Number(value.toFixed(4)));
const signed = (value) => `${value > 0 ? "+" : ""}${number(value)}`;
const seconds = (value) => `${number(value / 1000)} s`;
const percent = (value) => `${number(value)}%`;

function evidence(record, sample, diagnostics) {
  const file = record.evidence ?? `${record.invocation}.json`;
  const label = coverage(sample) ? "changed-line misses" : record.evidence?.endsWith(".html") ? "Cargo timings" :
    record.recipe.name === "check" ? "suite rankings" : "measurements";
  const run = `https://github.com/${record.repo}/actions/runs/${record.run}`;
  const local = file.endsWith(".html") ? `../timings/${file}` : `./${file}`;
  const link = diagnostics === undefined || record.source !== "actions" ? local :
    diagnostics && record.evidence ? `${run}/artifacts/${diagnostics}` : `${run}#artifacts`;
  return `[${label}: ${file}](${link})`;
}

function difference(s, row, pairs) {
  if (coverage(s)) {
    const prior = median(row.recent.map(([, hits, total]) => 100 * hits / total));
    const total = median(row.recent.map((p) => p[2]));
    const delta = 100 * s.value / s.total - prior;
    return {
      prior: `${percent(prior)} (of ${number(total)})`,
      change: `${signed(delta)} percentage points; denominator ${signed(s.total - total)}`,
      note: delta < 0 || total !== s.total ? "check exclusions and child profiles" : "",
    };
  }
  const prior = median(row.recent.map((p) => p[1]));
  const delta = s.value - prior;
  if (s.unit !== "ms") return { prior: `${number(prior)} ${s.unit}`, change: `${signed(delta)} ${s.unit}` };
  const change = `${signed(delta / 1000)} s`;
  if (!duration(s)) return { prior: seconds(prior), change };
  return {
    prior: `${seconds(prior)} (initial ${seconds(row.initial)})`,
    change: change + (prior ? ` (${signed(100 * delta / prior)}%)` : ""),
    note: verdict(s, prior, pairs),
  };
}

function table(record, groups, { onMain, diagnostics, pairs = [], base = record.base, unavailable, skipped } = {}) {
  const group = groups.find((g) => sameSeries(g.last, record));
  const reason = ineligible(record);
  const changed = group && !reason ? changes(group.last, record) : [];
  const rows = changed.length ? {} : group?.rows ?? {};
  const repeats = checkedPairs(record, pairs, base);
  const ranked = rankings(record.samples);
  const lines = [`#### ${record.invocation} advisory comparison`, ""];
  if (unavailable) lines.push("Main history unavailable (fetch failed); showing this run only.", "");
  if (skipped) lines.push(`History excluded: ${skipped}.`, "");
  if (reason) lines.push(`Diagnostic only: ${reason}.`, "");
  if (repeats.includes(null)) lines.push("Incomplete or non-comparable repeat/base pair excluded.", "");
  const breaks = changed.length ? changed : group?.breaks;
  if (breaks?.length && (changed.length || Object.values(rows).some((r) => r.count < WINDOW))) {
    lines.push(`Baseline break: ${breaks.join(", ")}. Gathering a new window.`, "");
  }
  lines.push("| Measure | Prior median (20) | Candidate | Change | Investigate |", "| --- | ---: | ---: | ---: | --- |");
  const phases = [];
  let drift = false;
  for (const s of record.samples) {
    const missing = gap(s);
    const row = rows[key(s)];
    const notes = [];
    let prior = "Not comparable";
    let candidate = missing;
    let change = "No comparison";
    if (!missing) {
      candidate = coverage(s) ? `${s.value}/${s.total} (${percent(100 * s.value / s.total)})` :
        s.unit === "ms" ? seconds(s.value) : `${s.value}${s.total === undefined ? "" : `/${s.total}`} ${s.unit}`;
      if (s.metric === "coverage.changed_lines") {
        change = `${s.total - s.value} missed`;
      } else if (!reason && !((record.pr || record.head) && s.metric === "ci.queue")) {
        const count = row?.recent.length ?? 0;
        prior = `${count}/${WINDOW} samples`;
        if (row?.recent.some(([sha]) => sha === record.revision)) {
          prior = "Already measured";
        } else if (count === WINDOW) {
          const diff = difference(s, row, repeats);
          prior = diff.prior;
          change = diff.change;
          if (diff.note) notes.push(diff.note);
          if (duration(s) && onMain && !record.pr && !record.head) {
            const next = append(row, s, record.revision);
            if (next.first && next.count - next.first[0] >= BLOCK) {
              notes.push(`sustained drift; first interval ${next.first[1].slice(0, 12)}..${next.first[2].slice(0, 12)}`);
              drift = true;
            }
            if (!["ci.job", "ci.devcontainer", "check.total", "test.total", "test.first_to_exit"].includes(s.metric)) {
              const extra = median(next.recent.slice(-2 * BLOCK).map((p) => p[1])) - row.initial;
              if (extra > 0) phases.push({ name: name(s), extra });
            }
          }
        }
        if (!duration(s) && !coverage(s)) notes.push("cost diagnostic");
      }
    } else if (coverage(s) && s.reason !== "not-applicable") {
      notes.push("check exclusions and child profiles");
    }
    if (!missing && !notes.length && Object.hasOwn(ranked, s.metric) && !ranked[s.metric].slice(0, 3).includes(s)) {
      continue;
    }
    notes.push(evidence(record, s, diagnostics));
    lines.push(`| \`${name(s)}\` | ${prior} | ${candidate} | ${change} | ${notes.join("; ")} |`);
  }
  if (drift && phases.length) {
    const ranked = phases.sort((a, b) => b.extra - a.extra).slice(0, 3);
    lines.push("", `Likely expensive phases: ${ranked.map((p) => `\`${p.name}\` (+${seconds(p.extra)})`).join(", ")}.`);
  }
  return lines.join("\n");
}

function compare(document, history = [], options = {}) {
  const record = validate(document);
  if (record.base && options.base && record.base !== options.base) throw new Error("unexpected base revision");
  const groups = [];
  const skipped = advance(groups, history.filter((r) => sameSeries(r, record) &&
    r.revision !== record.revision && r.time <= record.time));
  return table(record, groups, { ...options, skipped });
}

function command([file, ...args]) {
  if (!file) throw new Error("usage: node tools/dx --compare <candidate.json> [<main.json> ...]");
  const history = [];
  const options = { pairs: [] };
  while (args.length) {
    const arg = args.shift();
    if (arg === "--main") options.onMain = true;
    else if (arg === "--base" && revision(args[0])) options.base = args.shift();
    else if (arg === "--pair" && args.length >= 2) options.pairs.push([read(args.shift()), read(args.shift())]);
    else if (arg.startsWith("--")) throw new Error("invalid comparison arguments");
    else history.push(read(arg));
  }
  return compare(read(file), history, options);
}

module.exports = { WINDOW, BLOCK, advance, ineligible, conditions, changes, median, table, compare, command };
