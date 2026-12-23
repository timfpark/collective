# Scorecard thresholds, baselines, and records

This directory holds versioned evaluation artifacts for Collective's
eight-dimension user-visible scorecard, which tracks opening speed, durability,
hosting cost, edit cost, fairness, attack survival, privacy, and ease of use
separately rather than collapsing them into one composite score
([ADR 0007](../docs/adrs/0007-workspace-layout-and-dependency-rules.md),
[ADR 0008](../docs/adrs/0008-scorecard-for-evaluating-changes.md)).

## Layout

- [`baselines/`](./baselines/README.md) — authoritative canonical JSON
  baselines for each scenario tier.
- [`records/`](./records/README.md) — permanent before/after comparison
  snapshots for accepted ADRs and non-simulated real-machine reports.

## Status

Directory skeleton initialized per
[ADR 0007](../docs/adrs/0007-workspace-layout-and-dependency-rules.md). No
`thresholds.json`, baselines, or comparison records are committed yet; they
will be added when the first runnable simulator stage lands.
