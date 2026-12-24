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

## Status

Stage 1 calibrated link profiles ([`profiles/direct.json`](./profiles/direct.json)
and [`profiles/tor.json`](./profiles/tor.json)) and the initial pull-request
smoke scenario ([`smoke/stage1-opening-speed.json`](./smoke/stage1-opening-speed.json))
are active and run automatically via [`./tools/check`](../tools/check).
`full/` and protected `holdout/` scenario tiers will be added in later
scorecard rollout stages.
