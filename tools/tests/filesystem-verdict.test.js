"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");
const report = require("../../scorecard/records/fsx-13/comparison.json");

// Check the published reductions only. Never invoke a protected suite in CI.
const batches = ["full_adr", "holdout", "holdout_unseen"];
const networks = ["direct", "tor"];
const { primaries, provenance, verdicts, small_paths, verification } = report;

function row(table, key) {
  const values = table.rows[key];
  assert.equal(values.length, table.columns.length, key);
  return Object.fromEntries(table.columns.map((name, i) => [name, values[i]]));
}

function percentile(values, p) {
  return [...values].sort((a, b) => a - b)[Math.ceil(values.length * p / 100) - 1];
}

function primaryMedian(name, batch, network, arm) {
  const label = primaries[name].arms[arm === "control" ? 0 : 1];
  const size = `${batch}/sizes/${label}/${network}`;
  switch (name) {
    case "chunk-target":
      return row(report.reads.file, size).cold_p95_ns;
    case "inline-cutoff":
      return row(report.reads.page, `${size}/page_4097`).cold_p95_ns;
    case "directory":
      // One listing per seed: the across-seed median of the individual times.
      return row(report.reads.directory, `${batch}/names-256/${label}/first_page`)[`${network}_cold_ns`][0];
    case "chunker":
    case "file-index":
      return row(report.edits.transmitted, `${batch}/${name}/${arm}/${network}/repeat`).TX_B_p50;
    default:
      assert.fail(`Undeclared primary: ${name}`);
  }
}

test("FSX-13 uses one paired change per seed, not a difference of percentiles", () => {
  const seen = new Set();
  for (const batch of batches) {
    const { seeds } = provenance.batches[batch];
    assert.equal(seeds.length, 20);
    for (const seed of seeds) {
      assert(!seen.has(seed));
      seen.add(seed);
    }
    for (const [name, factor] of Object.entries(primaries)) {
      for (const network of networks) {
        const sample = factor.batches[batch][network];
        assert.equal(sample.n, seeds.length);
        for (const arm of ["control", "candidate"]) {
          const values = sample[`${arm}_seeds`];
          assert.equal(values.length, seeds.length);
          assert(values.every(v => Number.isSafeInteger(v) && v > 0));
          assert.deepEqual(sample[arm], [25, 50, 75, 100].map(p => percentile(values, p)));
          assert.equal(sample[arm][1], primaryMedian(name, batch, network, arm));
        }
        const deltas = sample.candidate_seeds.map((v, i) => v - sample.control_seeds[i]);
        assert.equal(sample.delta, percentile(deltas, 50));
        assert(sample.ci95.every(bound => deltas.includes(bound)));
        assert(sample.ci95[0] <= sample.delta && sample.delta <= sample.ci95[1]);
        if (deltas.every(v => Math.sign(v) === Math.sign(sample.delta)) && sample.delta) {
          // Exactly two sign assignments have this extreme a rank sum, even with ties.
          assert.equal(sample.wilcoxon_p, 2 / 2 ** seeds.length);
        }
      }
    }
  }
});

test("FSX-13 requires both networks, both protected directions and the worst cold path", () => {
  for (const name of ["chunk-target", "chunker", "inline-cutoff"]) {
    const factor = primaries[name];
    const gain = networks.every(network => {
      const full = factor.batches.full_adr[network];
      return -10 * full.delta >= full.control[1] &&
        full.ci95[1] < 0 && full.wilcoxon_p < 0.05 && full.w_minus > full.w_plus &&
        batches.slice(1).every(b => factor.batches[b][network].delta < 0);
    });
    assert.equal(verdicts[name] === "eligible", gain, name);
  }

  for (const batch of batches) {
    for (const [arm, verdict] of [
      ["ordered", "ordered-directory-capacity"],
      ["prefix", "directory"],
    ]) {
      const directory = row(small_paths.directories, `${batch}/${arm}`);
      const excess = Math.max(directory.max_extra_hit, directory.max_extra_miss,
        directory.max_extra_first_32, directory.max_extra_all);
      assert.equal(directory.over_cap > 0, excess > 1);
      if (excess > 1) assert.equal(verdicts[verdict], "rejected");
    }
    for (const [arm, verdict] of [
      ["trees/fixed", "fixed-file-index-capacity"],
      ["trees/anchored", "file-index"],
      ["combined/combined", "combined"],
    ]) {
      const paths = Object.keys(small_paths.files.rows)
        .filter(k => k.startsWith(`${batch}/${arm}/one_shot/`))
        .map(k => row(small_paths.files, k));
      assert(paths.length > 0);
      for (const p of paths) {
        assert.equal(p.over_file_cap > 0, p.max_extra_file_total > 2);
        assert.equal(p.over_index_cap > 0, p.max_extra_index > 2);
      }
      if (paths.some(p => p.over_directory_cap || p.over_index_cap || p.over_file_cap)) {
        assert.equal(verdicts[verdict], "rejected");
      }
    }
  }
});

test("FSX-13 does not turn a history difference, unsupported request or injected fault into success", () => {
  for (const [checks, roots, maps, independent] of Object.values(report.controls.history.rows)) {
    assert.equal(independent, checks > 0 && roots === 0 && maps === 0);
    if (!independent) assert.equal(verdicts["history-dependent"], "rejected");
  }
  const scheduled = new Map();
  for (const key of Object.keys(verification.files.rows)) {
    const r = row(verification.files, key);
    const trial = key.slice(0, key.lastIndexOf("/"));
    const total = r.supported_requests + r.unsupported_requests;
    if (!scheduled.has(trial)) scheduled.set(trial, total);
    assert.equal(total, scheduled.get(trial), key);
    assert.equal(r.verified_cold + r.unavailable + r.corrupt_rejected, r.supported_requests);
    assert.equal(r.verified_after_listing, r.supported_requests);
    assert.equal(r.zero_traffic_repeats, r.supported_requests);
  }
  for (const key of Object.keys(verification.combined_faults.rows)) {
    const r = row(verification.combined_faults, key);
    assert.equal(r.verified, 0);
    assert(r.p50_censored && r.p95_censored && r.p50_ns === null && r.p95_ns === null);
    assert.equal(r.verified_after_listing, r.attempts);
  }
});

test("FSX-13 never credits drained traffic or later verified reads to a missed repair", () => {
  const { windows, misses } = report.repair;
  for (const key of Object.keys(windows.rows)) {
    const [batch] = key.split("/");
    const seeds = batch === "smoke" ? [1000, 1001, 1002, 1003, 1004] : provenance.batches[batch].seeds;
    const r = row(windows, key);
    const late = misses[key] ?? [];
    assert.equal(r.reached + late.length, seeds.length);
    assert.equal(new Set(late.map(m => m[0])).size, late.length);
    assert.equal(r.to_target_ns === null, late.length > 0);
    if (r.to_target_ns) assert(r.to_target_ns.every(ns => ns <= 165e9));
    let bytes = 0, requests = 0;
    for (const [seed, shards, indexes, tx, count] of late) {
      assert(seeds.includes(seed) && shards + indexes > 0);
      bytes += tx;
      requests += count;
    }
    assert.equal(r.late_TX_B, bytes);
    assert.equal(r.late_requests, requests);
  }
});
