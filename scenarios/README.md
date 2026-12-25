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
  NAT, Tor, and host-churn profiles.
- [`smoke/`](./smoke/README.md) — fast pull-request smoke scenarios.
- [`holdout/`](./holdout/README.md) — protected Stage 2 Holdout acceptance-gate
  scenarios (disjoint seeds `90000..=90019`, never run during routine
  development, `collective-sim-cli smoke`, or default `cargo test`).

## Status

Calibrated link profiles ([`profiles/direct.json`](./profiles/direct.json),
[`profiles/tor.json`](./profiles/tor.json), and
[`profiles/dual.json`](./profiles/dual.json)) and the Stage 1 pull-request
smoke scenario ([`smoke/stage1-opening-speed.json`](./smoke/stage1-opening-speed.json))
are active, with PR smoke running automatically via
[`./tools/check`](../tools/check). The separated Stage 2 Holdout suite lives
under [`holdout/`](./holdout/README.md) for dedicated acceptance/milestone
gates and Stage 2 baseline locking (`#64`), governed by
[ADR 0008](../docs/adrs/0008-scorecard-for-evaluating-changes.md)'s holdout
isolation rules. `full/` scenarios will join as Stage 2 scenario suites
complete.
