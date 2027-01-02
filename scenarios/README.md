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
- [`holdout/`](./holdout/README.md) — protected Stage 2 Holdout acceptance-gate
  scenarios (disjoint seeds `90000..=90019`, never run during routine
  development, `collective-sim-cli smoke`, `collective-sim-cli full`, or
  default `cargo test`).
- [`walkthrough/`](./walkthrough/README.md) — versioned CLI tasks and
  synthetic action traces. The installed preview checks, offline counter
  and [human trial forms](./walkthrough/trials.md) are separate from
  the simulator and all three suites.

## Status

Calibrated link profiles ([`profiles/direct.json`](./profiles/direct.json),
[`profiles/tor.json`](./profiles/tor.json), and
[`profiles/dual.json`](./profiles/dual.json)), the pull-request smoke
scenarios
([`smoke/stage1-opening-speed.json`](./smoke/stage1-opening-speed.json) and
[`smoke/stage2-edits-and-departures.json`](./smoke/stage2-edits-and-departures.json),
run automatically via [`./tools/check`](../tools/check)), the Stage 2 Full ADR
scenario suite ([`full/`](./full/README.md), executed via
`collective-sim-cli full`), and the separated Stage 2 Holdout suite
([`holdout/`](./holdout/README.md), reserved for dedicated acceptance/milestone
gates and Stage 2 baseline locking `#64`, governed by
[ADR 0008](../docs/adrs/0008-scorecard-for-evaluating-changes.md)'s holdout
isolation rules) are active. [`./tools/check`](../tools/check) validates
safety invariants, per-seed trace determinism, and the 120 s PR smoke runtime
budget across all `smoke/*.json` scenarios and compares Dimensions 1–4 against
the locked Stage 2 baseline
([`scorecard/baselines/smoke.json`](../scorecard/baselines/smoke.json)) and
[`scorecard/thresholds.json`](../scorecard/thresholds.json).
