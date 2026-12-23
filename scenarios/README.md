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

Directory skeleton initialized per
[ADR 0007](../docs/adrs/0007-workspace-layout-and-dependency-rules.md). No
profiles or scenarios are committed yet. `full/` and protected `holdout/`
scenario tiers will be added as the simulator and scorecard rollout stages
come online.
