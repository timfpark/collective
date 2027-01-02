"use strict";

const assert = require("node:assert/strict");
const { createHash } = require("node:crypto");
const { readFileSync } = require("node:fs");
const { test } = require("node:test");

// Check the compact archive without running simulations or consulting a
// newer scorecard. Never round byte-nanoseconds through a JS number.
const text = readFileSync(require.resolve("../../scorecard/records/he-06/comparison.json"), "utf8");
const report = JSON.parse(text, (_, v, ctx) =>
  Number.isInteger(v) && !Number.isSafeInteger(v) ? BigInt(ctx.source) : v);
const { inputs, rules } = report.plan;
const { cells, columns, decisions } = report.results;
const n = inputs.seed_ids.length;
const windowNs = inputs.common.windows.measurement_ns;

function close(actual, expected) {
  assert(Math.abs(actual - expected) < 1e-12, `${actual} vs ${expected}`);
}

function median(values) {
  return [...values].sort((a, b) => a - b)[Math.ceil(values.length / 2) - 1];
}

function checkInterval([mid, low, high], values) {
  close(mid, median(values));
  assert(low <= mid && mid <= high);
  for (const bound of [low, high]) {
    assert(values.some(v => Math.abs(v - bound) < 1e-12));
  }
}

test("HE-06 covers every frozen workload, profile and seed with reconciled bills", () => {
  const exact = JSON.parse(text, (_, v, ctx) => typeof v === "number" ? JSON.rawJSON(ctx.source) : v);
  for (const key of ["plan", "results"]) {
    assert.equal(createHash("sha256").update(JSON.stringify(exact[key])).digest("hex"),
      report[`${key}_sha256`]);
  }
  const cases = ["no-event", "sleep", "departure", "churn", "small-objects",
    "retention-keep", "retention-unpin"];
  const ids = cases.flatMap(c => ["direct", "tor", "dual"].map(p => `${c}/${p}`));
  assert.deepEqual(Object.keys(cells).sort(), ids.sort());
  assert.deepEqual(inputs.seed_ids, Array.from({ length: 20 }, (_, i) => 10000 + i));
  assert(windowNs >= 21600e9);
  for (const { series, totals, means, eligible, n: count } of Object.values(cells)) {
    assert.equal(count, n);
    assert.equal(series.length, n);
    for (const row of series) assert.equal(row.length, columns.length);
    const t = Object.fromEntries(Object.entries(totals).map(([k, v]) => [k, BigInt(v)]));
    columns.forEach((key, i) => {
      assert.equal(series.reduce((sum, row) => sum + BigInt(row[i]), 0n), t[key]);
    });
    assert.equal(t.interface_bytes, t.tx_bytes + t.rx_bytes);
    assert.equal(t.interface_bytes, t.read_bytes + t.initial_bytes + t.edit_bytes + t.maintenance_bytes);
    assert.equal(t.interface_bytes, t.get_bytes + t.has_bytes + t.list_bytes + t.announce_bytes);
    const active = t.current_byte_ns + t.history_byte_ns + t.framing_links_indexes_byte_ns;
    assert.equal(t.durable_byte_ns, active + t.metadata_byte_ns + t.unreclaimed_byte_ns);
    assert.equal(active + t.deficit_byte_ns, t.target_byte_ns + t.surplus_byte_ns);
    assert(t.surplus_byte_ns >= t.pin_surplus_byte_ns + t.volunteer_surplus_byte_ns);
    assert.equal(eligible, rules.exclude_if_nonzero.every(k => t[k] === 0n));
    close(means.traffic_gb_per_gb_day, means.traffic_gb_per_gb * 86400e9 / windowNs);
    close(means.storage_floor_gb_per_gb, Number(t.target_byte_ns + t.pin_surplus_byte_ns) / Number(t.useful_byte_ns));
    close(means.traffic_floor_gb_per_gb, Number(t.read_floor_bytes + t.edit_floor_bytes) / means.useful_bytes / n);
  }
});

test("HE-06 pairs within seeds and requires a supported subset, not just a high ceiling", () => {
  const qualify = { timing: [], coordination: [], inventory: [] };
  const below = new Set(Object.keys(qualify));
  for (const [id, cell] of Object.entries(cells)) {
    const [name, profile] = id.split("/");
    const control = cells[`${inputs.cases[name].control}/${profile}`];
    const cost = (c, i, key) => Number(c.series[i][columns.indexOf(key)]) * n / Number(c.totals.useful_byte_ns);
    for (const [metric, key, scale] of [
      ["storage_gb_per_gb", "durable_byte_ns", 1],
      ["traffic_gb_per_gb", "interface_bytes", windowNs],
    ]) {
      checkInterval(cell.paired_change[metric],
        cell.series.map((_, i) => (cost(cell, i, key) - cost(control, i, key)) * scale));
    }
    for (const [metric, rule] of Object.entries(rules.mapping)) {
      const { family, ceiling, subset, denominator } = rule;
      const upper = [], supported = [];
      for (const row of cell.series) {
        const [hi, sub, bill] = [ceiling, subset, denominator].map(k => BigInt(row[columns.indexOf(k)]));
        assert(0n <= sub && sub <= hi && hi <= bill && bill > 0n);
        upper.push(Number(hi) / Number(bill));
        supported.push(Number(sub) / Number(bill));
      }
      const share = cell.shares[metric];
      close(share.ceiling_p50, median(upper));
      close(share.ceiling_max, Math.max(...upper));
      checkInterval(share.subset, supported);
      if (!cell.eligible || Math.max(...upper) >= 0.05) below.delete(family);
      if (cell.eligible && median(supported) >= 0.10 && share.subset[1] > 0) {
        qualify[family].push(`${id}/${metric}`);
      }
    }
  }
  for (const [family, ids] of Object.entries(qualify)) {
    assert.deepEqual(decisions[family].qualifying.sort(), ids.sort());
    const verdict = ids.length ? "proceed" : below.has(family) ? "no-go" : "inconclusive";
    assert.equal(decisions[family].verdict, verdict);
  }
});
