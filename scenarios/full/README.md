# Full ADR simulation scenarios

This directory holds Stage 2 **Full ADR** simulation scenario manifests
(`suite = "full_adr"`, `n = 20` paired seeds `10000..=10019`,
`seed_set_id = "full-adr-v1"`) executed across the locked calibrated network
profiles [`direct.json`](../profiles/direct.json),
[`tor.json`](../profiles/tor.json), and [`dual.json`](../profiles/dual.json)
unchanged
([ADR 0005](../../docs/adrs/0005-deterministic-simulated-network.md),
[ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md),
[ADR 0014](../../docs/adrs/0014-shards-as-unit-of-replication.md)).

Full ADR scenarios operate over larger 100–200 host communities spanning
`fiber`, `broadband`, `nat_broadband`, and `mobile` cohorts using generic
schema-agnostic **Merkle directed acyclic graphs (DAGs)** (`DagNode`, `0x85`).
They establish the authoritative Stage 2 evaluation suite covering ADR 0008
Dimensions 1–4 (**Opening Speed**, **Durability**, **Hosting Cost**, and
**Edit Cost**) and provide paired unshared many-small-objects and shared-DAG
diamond workloads for downstream ADR 0014 sharding/partitioning and
redundancy/erasure-coding studies.

## Workload-to-scenario mapping

| Scenario manifest | Hosts (cohort mix: `fiber`/`broadband`/`nat_broadband`/`mobile`) | Dataset & encryption | Active dimensions | Workloads & signals covered |
| --- | --- | --- | --- | --- |
| [`full-churn-edits-small-objects.json`](./full-churn-edits-small-objects.json) | 150 (`15`/`60`/`45`/`30`) | Unshared 128-leaf × 4 KiB Merkle DAG (`depth=3`, `fan_out=8`, `public`, `k_target=5`) | D1, D2, D3, D4 | **Many-small-objects (4 KiB leaves)** baseline (paired ADR 0014 input); quiet `in_place` + byte-shifting `prepend_insert` (64 B) edits; `collect_unreferenced` Edition 0 retirement; simultaneous **30% permanent departure** including original publisher (`host 0`). |
| [`full-shared-dag-diamonds.json`](./full-shared-dag-diamonds.json) | 120 (`12`/`48`/`36`/`24`) | Shared 64-leaf 8–24 KiB DAG (`depth=3`, `fan_out=4`, `keyed_envelope`, `k_target=4`, `max_fan_in=6`) | D1, D2, D3, D4 | **Highly shared DAG** with explicit + parameterized **interior subtree diamonds** (`shared_subtrees` + `subtree_share_bps`) and **leaf diamonds** (`shared_leaves` + `leaf_share_bps`) (paired ADR 0014 input); diamond-path cold reads; `in_place` + `prepend_insert` edits on shared paths; `collect_unreferenced` retirement preserving shared children; 25% permanent departure (including publisher) with per-occurrence Merkle-path survival checks. |
| [`full-diurnal-sleep.json`](./full-diurnal-sleep.json) | 200 (`20`/`80`/`60`/`40`) | Unshared 64-leaf 8–16 KiB DAG (`depth=3`, `fan_out=4`, `public`, `k_target=3`) | D1, D3 | **Diurnal sleeping-laptop temporary outages** across 48 virtual hours (`window_days = 2.0`, activating `traffic_gb_per_useful_gb_per_day`): 90 residential/mobile laptops (45%, including 2 initial replicas) sleep 8 h nightly with 4 h seeded stagger while institutional `fiber` anchors stay online; zero permanent departures so aggressive repair storms appear directly in `traffic_gb_per_useful_gb` and `storage_gb_per_useful_gb`. |
| [`full-correlated-failure.json`](./full-correlated-failure.json) | 160 (`16`/`64`/`48`/`32`) | Unshared 64-leaf 8–16 KiB DAG (`depth=3`, `fan_out=4`, `keyed`, `k_target=3`) | D1, D2, D3 | **Multi-wave correlated failure** using explicit documented regional host groups: Phase 1 ordinary 1 h sleep/wake comparison window (strictly in `steady_state_traffic`), Phase 2 Wave 1 removing explicit 32-host Region A (20%, including original publisher `host 0` and replica `host 1`, exercising `time_below_k2_s`), quiet inter-wave gap, and Phase 4 Wave 2 removing explicit 24-host Region C (15%) with separated `repair_window_traffic` vs. `steady_state_traffic` diagnostics. |
| [`full-retire-unpin-only.json`](./full-retire-unpin-only.json) | 100 (`10`/`40`/`30`/`20`) | 32-leaf × 4 KiB DAG (`depth=3`, `fan_out=4`, `keyed`, `k_target=3`, tight `240 KiB` budget) | D1, D3, D4 | **Matched tight-budget retirement (`unpin_only` arm):** subtree `[0]` edit (16 leaves changed, 16 shared), Edition 0 retirement at 80 min with 20 min grace period and `discover_roots_from_peers = true` (local suppression), exposing uncollected orphan bytes (`total_remaining_orphaned_bytes`) and elevated `post_grace_storage_gb_per_useful_gb` while post-retirement reads verify shared and edited leaves survive. |
| [`full-retire-collect-unreferenced.json`](./full-retire-collect-unreferenced.json) | 100 (`10`/`40`/`30`/`20`) | 32-leaf × 4 KiB DAG (`depth=3`, `fan_out=4`, `keyed`, `k_target=3`, tight `240 KiB` budget) | D1, D3, D4 | **Matched tight-budget retirement (`collect_unreferenced` arm):** bit-for-bit identical seeds, hosts, budgets, DAG, edit schedule, grace period, and post-retirement reads to `full-retire-unpin-only`, differing only in `edition_retirements[0].mode = "collect_unreferenced"` so physical reclamation (`total_bytes_reclaimed`, `total_objects_deleted`, `0 B` orphans, lower `post_grace_storage_gb_per_useful_gb`) and shared-child survival are measured directly against `unpin_only` with discovery enabled. |

## Parameter sources

Every manifest embeds an explicit `sources` list anchoring its parameters to
documented real-world and architectural references:

- **Network & cohort calibration:** Consumes
  [`../profiles/direct.json`](../profiles/direct.json),
  [`../profiles/tor.json`](../profiles/tor.json), and
  [`../profiles/dual.json`](../profiles/dual.json) unchanged (FCC Measuring
  Broadband America, Ofcom UK Home Broadband, Internet2 institutional fiber,
  Opensignal/Ookla mobile cellular, RFC 4787/6598 NAT reachability, and Tor
  Project OnionPerf / `rend-spec-v3` 6-hop onion circuits). All six manifests
  use the shared `{fiber, broadband, nat_broadband, mobile}` cohort set (10%
  institutional fiber, 40% public residential broadband, 30% NAT-restricted
  broadband, 20% mobile cellular).
- **Diurnal temporary availability:** Anchored to Stutzbach & Rejaie (IMC 2006)
  and Bhagwan et al. (IPTPS 2003) peer-to-peer availability studies modeling
  8-hour overnight residential/laptop sleep cycles with multi-hour timezone
  stagger alongside always-on institutional library anchors.
- **Correlated failure domains:** Anchored to Ford et al. (OSDI 2010,
  *Availability in Globally Distributed Storage Systems*) modeling simultaneous
  regional/provider group outages via explicit wave host lists alongside
  independent churn.
- **Scorecard & DAG contracts:** Anchored to
  [ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md) (paired
  seeds `10000..=10019`, quiet edit windows, repair horizons, daily rate window
  `>= 0.25 days`, matched retirement grace periods) and
  [ADR 0014](../../docs/adrs/0014-shards-as-unit-of-replication.md) (unshared
  4 KiB many-small-objects vs. interior-and-leaf shared-diamond Merkle DAGs).

## Running the Full ADR suite

Run the full `n = 20` suite (all six scenarios across `direct`, `tor`, and
`dual`, with full per-seed duplicate-seed trace repeatability checks) in
optimized `--release` mode using `--jobs` worker parallelism:

```sh
cargo run --locked --release -p collective-sim-cli -- full \
  --scenarios-dir scenarios/full \
  --profiles-dir scenarios/profiles \
  --jobs 8 \
  --output "$TMPDIR/full-adr-candidate.json"
```

Run a single scenario or seed subset while iterating:

```sh
cargo run --locked --release -p collective-sim-cli -- full \
  --scenario full-retire-unpin-only \
  --scenario full-retire-collect-unreferenced \
  --seeds 10000 \
  --jobs 4
```

### Runtime budget

In `--release` mode, executing all six manifests across `direct`, `tor`, and
`dual` for all `n = 20` paired seeds (`10000..=10019`) including duplicate-seed
trace checks (`720` full 100–200 host simulations total) consumes roughly
`~60` CPU-minutes (~`15 min` wall clock at `--jobs 4`, ~`7.5 min` at
`--jobs 8`, ~`4.2 min` at `--jobs 16`), fitting comfortably inside
[ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md)'s
`10–30 min` Full ADR wall-clock budget.

## Provenance and re-baseline policy

All manifests are committed in canonical sorted-key UTF-8 JSON. Editing any
manifest updates `scenario_manifest_sha256` and must land in a standalone
re-baseline PR (never mixed with protocol or storage changes) per
[ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md).
