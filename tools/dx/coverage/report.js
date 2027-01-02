"use strict";

const path = require("node:path");
const { coverageRatio } = require("..");

function merge(map, key, count) {
  if (!Number.isSafeInteger(count) || count < 0) throw new Error("invalid LLVM counter");
  map.set(key, count > 0 || map.get(key) === true);
}

// LLVM's line count is the maximum of the region entries on the line and
// the segment wrapping from the previous line. An end marker isn't a hit.
function readLines(file, segments) {
  let previous = 0;
  let wrapped = null;
  for (let i = 0; i < segments.length;) {
    const line = segments[i][0];
    if (!Number.isInteger(line) || line <= previous || line > file.length) {
      throw new Error("invalid LLVM segment line");
    }
    if (wrapped !== null) {
      for (let n = previous + 1; n < line; n++) {
        if (!file.excluded.has(n)) merge(file.lines, n, wrapped);
      }
    }
    const skipped = !segments[i][3] && segments[i][4];
    let count = skipped ? null : wrapped;
    while (i < segments.length && segments[i][0] === line) {
      const [, , hits, mapped, entry, gap] = segments[i++];
      wrapped = mapped && !gap ? hits : null;
      if (wrapped !== null && entry) count = Math.max(count ?? 0, hits);
    }
    if (count !== null && !file.excluded.has(line)) merge(file.lines, line, count);
    previous = line;
  }
}

function readMaps(scope, exported) {
  const files = new Map();
  for (const [name, info] of scope.files) {
    files.set(name, { ...info, lines: new Map(), regions: new Map() });
  }
  if (!exported) return files;
  if (exported.type !== "llvm.coverage.json.export" || !/^[23]\.\d+\.\d+$/.test(exported.version)) {
    throw new Error("unsupported LLVM coverage export");
  }
  const lookup = (name) => files.get(path.relative(scope.root, path.resolve(scope.root, name)));
  for (const data of exported.data ?? []) {
    for (const { filename, segments } of data.files ?? []) {
      const file = lookup(filename);
      if (file && segments) readLines(file, segments);
    }
    for (const { filenames, regions } of data.functions ?? []) {
      const sources = filenames.map(lookup);
      for (const [line, col, end, endCol, hits, id, , kind] of regions) {
        const file = sources[id];
        // Kind 0 is a code region, not a gap, expansion or skipped region.
        if (kind !== 0 || !file) continue;
        if (file.excluded.has(line)) {
          if (file.excluded.get(line) === "cfg(test)") file.excludedTest ??= line;
          continue;
        }
        if (![line, col, end, endCol].every((n) => Number.isSafeInteger(n) && n > 0) ||
            end < line || end > file.length) throw new Error("invalid LLVM region");
        merge(file.regions, `${line}:${col}-${end}:${endCol}`, hits);
      }
    }
  }
  return files;
}

function changedLines(files, patch) {
  let file;
  let header = true;
  for (const line of patch.split("\n")) {
    if (line.startsWith("diff --git ")) {
      file = undefined;
      header = true;
    } else if (header && line.startsWith("+++ b/")) {
      file = files.get(line.slice(6).trimEnd());
      header = false;
    }
    if (!file || !line.startsWith("@@ ")) continue;
    const hunk = /^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@/.exec(line);
    if (!hunk) throw new Error("invalid zero-context diff");
    const start = Number(hunk[1]);
    const end = start + Number(hunk[2] ?? 1);
    if (end > file.length + 1) throw new Error("diff outside tested source");
    file.changed ??= new Set();
    for (let n = start; n < end; n++) file.changed.add(n);
  }
}

const measures = ["lines", "regions", "changed_lines"];
function counts() {
  return Object.fromEntries(measures.map((name) => [name, { value: 0, total: 0 }]));
}

function measure(scope, exported, patch, childProblem) {
  const files = readMaps(scope, exported);
  if (patch !== null) changedLines(files, patch);
  const byCrate = new Map(scope.crates.map((name) => [name, counts()]));
  const details = [
    `Inactive platforms/features: ${scope.inactive.join(", ") || "none"}`,
    `Excluded packages: ${["collective-parity", ...scope.isolated].join(", ")}`,
  ];
  const gaps = new Map();
  if (childProblem) {
    gaps.set("collective-cli", childProblem);
    details.push(`Incomplete CLI profiles: ${childProblem}`);
  }
  for (const [path, file] of files) {
    const { crate, lines, regions, changed, expected, probe } = file;
    if (file.excludedTest) details.push(`Excluded mapped #[cfg(test)] line: ${path}:${file.excludedTest}`);
    if ((expected || lines.size || regions.size) && (!lines.size || !regions.size)) {
      gaps.set(crate, "missing-map");
      if (exported) details.push(`Incomplete map: ${path}`);
    } else if (probe !== undefined && !lines.get(probe)) {
      if (!gaps.has(crate)) gaps.set(crate, "missing-child-counter");
      details.push(`Missing child-only hit: ${path}${probe ? `:${probe}` : ""}`);
    } else if (probe !== undefined && !childProblem) {
      details.push(`Child-only hit: ${path}:${probe}`);
    }
    const totals = byCrate.get(crate);
    totals.lines.total += lines.size;
    totals.regions.total += regions.size;
    for (const [line, hit] of lines) {
      if (hit) totals.lines.value++;
      if (changed?.has(line)) {
        totals.changed_lines.total++;
        if (hit) totals.changed_lines.value++;
      }
    }
    for (const hit of regions.values()) if (hit) totals.regions.value++;
  }

  const workspace = counts();
  const changedGaps = new Map();
  for (const [crate, totals] of byCrate) {
    if (!totals.lines.total || !totals.regions.total) gaps.set(crate, "missing-map");
    // A lost profile can affect the hits, but not which lines are executable.
    // A missing map, in contrast, can hide eligible lines altogether.
    const gap = gaps.get(crate);
    if (gap && (gap === "missing-map" || totals.changed_lines.total)) changedGaps.set(crate, gap);
    for (const name of measures) {
      workspace[name].value += totals[name].value;
      workspace[name].total += totals[name].total;
    }
  }
  byCrate.set("workspace", workspace);
  for (const issues of [gaps, changedGaps]) {
    if (issues.size) issues.set("workspace", issues.values().next().value);
  }
  const samples = [];
  for (const [scope, totals] of byCrate) {
    for (const name of measures) {
      const key = { metric: `coverage.${name}`, scope };
      const changed = name === "changed_lines";
      const reason = changed && patch === null ? "missing-merge-base" : (changed ? changedGaps : gaps).get(scope);
      if (reason) {
        samples.push({ ...key, status: changed ? "missing" : "partial", reason });
        if (totals[name].total) {
          details.push(`Partial ${scope} ${name}: observed ${coverageRatio(totals[name])}, diagnostic only`);
        }
      } else if (!totals[name].total) {
        samples.push({ ...key, status: "skipped", reason: "not-applicable" });
      } else {
        samples.push({ ...key, status: "ok", unit: "count", ...totals[name] });
      }
    }
  }
  for (const [name, file] of files) {
    if (!file.changed) continue;
    const note = changedGaps.has(file.crate) ? "no observed hit (partial)" : "missed changed line";
    for (const line of file.changed) {
      if (file.lines.get(line) === false) details.push(`${name}:${line}: ${note}`);
    }
  }
  return { samples, details };
}

// A successful command alone does not certify that all maps and profiles
// were collected. A first run can be complete without a diff base.
function completeCoverage(record) {
  const { environment, outcome, recipe, samples } = record;
  if (outcome.status !== "ok" || !environment.image || !environment.rustc || !environment.cargo ||
      !environment.target || !recipe.instrumentation.startsWith("cargo-llvm-cov-")) return false;
  const scopes = new Set(samples.map((s) => s.scope));
  if (!scopes.has("collective-cli") || scopes.has("collective-parity") ||
      !samples.some((s) => s.metric === "coverage.cost" && s.scope === "workspace" && s.status === "ok" && s.unit === "ms")) {
    return false;
  }
  for (const scope of scopes) {
    for (const name of measures) {
      const s = samples.find((item) => item.scope === scope && item.metric === `coverage.${name}`);
      if (!s) return false;
      if (name === "changed_lines") {
        if (!record.base) {
          if (s.status !== "missing" || s.reason !== "missing-merge-base") return false;
          continue;
        }
        if (s.status === "skipped" && s.reason === "not-applicable") continue;
      } else if (!s.value) return false;
      if (s.status !== "ok" || s.unit !== "count" || !s.total) return false;
    }
  }
  return true;
}

module.exports = { completeCoverage, measure };
