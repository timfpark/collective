# Pull-request smoke scenarios

This directory holds fast pull-request smoke scenarios run on every change to
catch regressions, determinism breaks, and scorecard **floor** (hard minimum
quality bar) breaches quickly
([ADR 0005](../../docs/adrs/0005-deterministic-simulated-network.md),
[ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md)).

## Scenarios

- [`stage1-opening-speed.json`](./stage1-opening-speed.json) — Stage 1
  ("First score") 24-host in-memory library cluster across `fiber`,
  `broadband`, `nat_broadband`, and `mobile` cohorts where one branch publishes
  a 3-book collection and cold readers open CID-verified pages across paired
  seeds `1000..=1004` under both `direct` and `tor` link profiles.

Run all smoke scenarios locally via:

```sh
cargo run --locked -p collective-sim-cli -- smoke
```

Any change to a smoke scenario manifest changes `scenario_manifest_sha256` and
requires a standalone re-baseline PR per
[ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md).
