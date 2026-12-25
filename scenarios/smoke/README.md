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
- [`stage2-edits-and-departures.json`](./stage2-edits-and-departures.json) —
  Stage 2 ("Edits & departures") 20-host multi-cohort cluster across `fiber`
  (2), `broadband` (8), `nat_broadband` (6), and `mobile` (4) cohorts — 12
  preservation contributors (`k_target = 3`) paired with 8 reader-mode patrons
  — over a 3-level generic `DagNode` Merkle DAG (`depth = 3`, `fan_out = 2`,
  `8 × 1024 B` leaves, `15` initial objects). Across paired seeds `1000..=1004`
  under unchanged [`direct.json`](../profiles/direct.json) and
  [`tor.json`](../profiles/tor.json) profiles, it exercises Dimensions 1–4:
  - **Opening Speed (Dimension 1):** 35 eligible cold remote reads from
    empty-cache reader-mode patrons across `broadband`, `nat_broadband`, and
    `mobile` cohorts.
  - **Edit Cost (Dimension 4):** two sequential quiet-background single-leaf
    edits (`in_place` on leaf `2` and `64 B` `prepend_insert` on leaf `5`, each
    creating `4` new objects and reusing all `11` unchanged objects).
  - **Hosting Cost (Dimension 3):** continuous durable-storage sampling and
    control-vs.-payload wire accounting across staggered `45 s` temporary
    laptop sleep/wake outages on 5 non-fiber contributor hosts.
  - **Durability (Dimension 2):** a `30%` permanent departure (6 hosts,
    always including original publisher `oak-central`) with a `165 s` repair
    horizon `W_repair`.

  Parameter sources are anchored to
  [ADR 0001](../../docs/adrs/0001-decentralized-local-first-storage.md),
  [ADR 0002](../../docs/adrs/0002-immutable-content-addressed-merkle-dags.md),
  [ADR 0003](../../docs/adrs/0003-storage-objects-and-application-entities.md),
  [ADR 0005](../../docs/adrs/0005-deterministic-simulated-network.md),
  [ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md), and
  [ADR 0011](../../docs/adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md)
  (and recorded in the manifest's `sources` array).

Run all smoke scenarios locally via:

```sh
cargo run --locked -p collective-sim-cli -- smoke
```

Run a single smoke scenario (for example, the Stage 1 comparison subset) via:

```sh
cargo run --locked -p collective-sim-cli -- smoke --scenario stage1-opening-speed
```

Any change to a smoke scenario manifest changes `scenario_manifest_sha256` and
requires a standalone re-baseline PR per
[ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md).
