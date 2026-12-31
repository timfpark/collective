# Protected holdout scenarios

This directory holds Collective's separated Stage 2 **Holdout** simulation
scenarios governed by
[ADR 0005](../../docs/adrs/0005-deterministic-simulated-network.md) and
[ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md).

## Holdout governance (ADR 0008)

Holdout scenarios exist to catch overfitting by humans and coding agents under
unseen cohort mixes, departure waves, link conditions, and Merkle DAG shapes.
Treat this directory as a protected acceptance gate:

- **Protected by CODEOWNERS and human review:** `scenarios/holdout/**` is
  listed in `.fabrica/config.yml` (`merge.require_human_paths`) and mirrored as
  `/scenarios/holdout/` in `.github/CODEOWNERS`, so automated feature PRs cannot
  modify Holdout workloads without mandatory human sign-off.
- **Reserved strictly for acceptance and milestone gates:** Run Holdout only at
  dedicated ADR pre-acceptance gates, milestone checks, and the initial Stage 2
  baseline lock (`#64`). Never iterate on Holdout during routine feature
  development or protocol tuning.
- **Excluded from everyday commands:** `collective-sim-cli smoke`,
  `collective-sim-cli full`, `./tools/check`, and default `cargo test` must
  never execute committed Holdout workloads. `collective-sim-cli` enforces path
  and symlink isolation before opening manifests and rejects `"suite":
  "holdout"` files under `smoke` and `full`. Default `cargo test` runs only
  static schema, canonical-JSON, seed-disjointness, and profile-compatibility
  validation on committed `scenarios/holdout/*.json`.
- **Disjoint seeds and unseen CI seeds:** Committed Holdout manifests use
  `seed_set_id: "holdout-v1"` and seeds `90000..=90019` (`n = 20`), strictly
  disjoint from ADR 0008's reserved PR smoke (`1000..=1099`) and Full ADR
  (`10000..=10999`) tuning ranges. Every manifest consumes
  [`scenarios/profiles/{direct,tor,dual}.json`](../profiles/README.md)
  unchanged, expressing harsher cellular conditions via per-cohort access-link
  overrides on `hosts.cohorts[]` (`max_jitter_ms`, `drop_rate_bps`,
  `mid_stream_drop_rate_bps`).
- **Acceptance verdict and rotation:** Accepting a protocol or storage ADR
  requires clearing every active floor across `direct`, `tor`, and `dual` on
  Holdout while keeping directional agreement with Full ADR gains. Whenever a
  Holdout scenario uncovers a real defect and graduates into `scenarios/full/`,
  replace it with a freshly parameterized Holdout scenario in a standalone
  re-baseline PR. Never mix scenario edits with protocol or storage changes.

## Scenarios

| Manifest | Active dimensions | Focus and independent variations |
| --- | --- | --- |
| [`holdout-mobile-harsh-small-objects.json`](./holdout-mobile-harsh-small-objects.json) | Opening Speed, Hosting Cost | 36-host mobile- and NAT-heavy mix (`14` mobile hosts with `95 ms` jitter, `4.5%` drop, `3.0%` mid-stream drop) reading a deep (`depth = 4`, `fan_out = 3`, `72` leaves of `512–1536 B`) `keyed_envelope` shared Merkle DAG. |
| [`holdout-staggered-correlated-departures.json`](./holdout-staggered-correlated-departures.json) | Durability, Hosting Cost | 24-host asymmetric-budget cluster over an 8-hour (`>= 0.25 day`) steady-state window with repeating sleeping-laptop outages and three staggered departure waves starting with a 4-host correlated publisher/regional outage over a `public` shared DAG. |
| [`holdout-edit-offsets-shared-dag.json`](./holdout-edit-offsets-shared-dag.json) | Edit Cost, Hosting Cost | 20-host rural-weighted cluster running five quiet-background edits mixing `in_place` and byte-shifting `prepend_insert` offsets (`17 B`, `128 B`, `512 B`) across single leaves, seeded-random leaves, and subtrees on a `draft_v1`-compressed `keyed` shared DAG (`1–12 KiB` leaves). |
| [`holdout-retirement-unpin-only.json`](./holdout-retirement-unpin-only.json) | Opening Speed, Hosting Cost, Edit Cost | 16-host tight-budget control scenario pairing two subtree edits with staggered two-edition `unpin_only` retirements and post-grace shared- and edited-leaf reads to expose uncollected physical orphan overhead. |
| [`holdout-retirement-collect-unreferenced.json`](./holdout-retirement-collect-unreferenced.json) | Opening Speed, Hosting Cost, Edit Cost | Matched `collect_unreferenced` counterpart to `holdout-retirement-unpin-only.json` verifying blind mark-and-sweep physical reclamation across staggered retirements while preserving shared children and Edition 2 readability. |

## Running the acceptance / milestone gate

Invoke the Holdout suite only at dedicated acceptance or milestone gates,
injecting freshly drawn unseen CI seeds via `--extra-seeds` (validated to stay
disjoint from `1000..=1099` and `10000..=10999` without modifying committed
manifests):

```sh
cargo run --release --locked -p collective-sim-cli -- holdout \
  --scenarios-dir scenarios/holdout \
  --profiles-dir scenarios/profiles \
  --extra-seeds 95000..=95004 \
  --jobs 4 \
  --output /path/to/holdout-candidate.json
```

To run the explicit ignored Rust acceptance-gate test over committed Holdout
manifests (never executed by default `cargo test`):

```sh
cargo test --release --locked -p collective-sim-cli --test sim_cli_e2e \
  holdout_acceptance_gate_extra_seeds_over_committed_manifests \
  -- --ignored --nocapture
```
