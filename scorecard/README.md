# Scorecard thresholds, baselines, and records

This directory holds versioned evaluation artifacts for Collective's
eight-dimension user-visible scorecard, which tracks opening speed, durability,
hosting cost, edit cost, fairness, attack survival, privacy, and ease of use
separately rather than collapsing them into one composite score
([ADR 0007](../docs/adrs/0007-workspace-layout-and-dependency-rules.md),
[ADR 0008](../docs/adrs/0008-scorecard-for-evaluating-changes.md)).

## Layout

- [`thresholds.json`](./thresholds.json) — active rollout stage (`active_stage
  = 1`), zero-tolerance safety invariant rules, and per-`(scenario, profile,
  metric)` targets, floors, and worst-seed bounds.
- [`baselines/`](./baselines/README.md) — authoritative canonical JSON
  baselines for each scenario tier.
- [`records/`](./records/README.md) — permanent before/after comparison
  snapshots for accepted ADRs and non-simulated real-machine reports.

## Status

Stage 1 ("First score") is active: [`thresholds.json`](./thresholds.json) and
[`baselines/smoke-stage1.json`](./baselines/smoke-stage1.json) govern PR smoke
Opening Speed evaluations across `direct` and `tor` profiles via
[`./tools/check`](../tools/check). Stage 2–4 dimensions stay explicitly marked
`status: "not_yet_active"` until their rollout stages land.
