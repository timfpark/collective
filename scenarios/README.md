# Simulation scenarios and network profiles

This directory holds versioned scenario configurations and calibrated network
profiles loaded by Collective's **deterministic simulator** — a harness where
one integer seed repeats every host event, delivery, and failure in the exact
same order
([ADR 0005](../docs/adrs/0005-deterministic-simulated-network.md),
[ADR 0007](../docs/adrs/0007-workspace-layout-and-dependency-rules.md),
[ADR 0008](../docs/adrs/0008-scorecard-for-evaluating-changes.md)).

## Layout

- [`profiles/`](./profiles/README.md) — calibrated link, latency, bandwidth,
  NAT, Tor, and mixed dual-transport host profiles.
- [`smoke/`](./smoke/README.md) — fast pull-request smoke scenarios.
- [`full/`](./full/README.md) — Stage 2 Full ADR scenario suite (`n = 20`,
  seeds `10000..=10019`, 100–200 host generic Merkle DAG workloads across
  `direct`, `tor`, and `dual`).

## Status

Calibrated link profiles ([`profiles/direct.json`](./profiles/direct.json),
[`profiles/tor.json`](./profiles/tor.json), and
[`profiles/dual.json`](./profiles/dual.json)), the pull-request smoke
scenarios
([`smoke/stage1-opening-speed.json`](./smoke/stage1-opening-speed.json) and
[`smoke/stage2-edits-and-departures.json`](./smoke/stage2-edits-and-departures.json),
run automatically via [`./tools/check`](../tools/check)), and the Stage 2 Full
ADR scenario suite ([`full/`](./full/README.md), executed via
`collective-sim-cli full`) are active. Until the standalone Stage 2 re-baseline
lands, `./tools/check` validates safety invariants, determinism, and the 120 s
PR smoke runtime budget across all `smoke/*.json` scenarios and compares
`--scenario stage1-opening-speed` against the locked Stage 1 baseline.
Protected `holdout/` scenarios will be added in a later scorecard rollout
story.
