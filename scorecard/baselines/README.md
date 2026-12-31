# Scorecard baselines

This directory stores authoritative canonical JSON **baselines** (locked
reference measurements for each scenario tier and link profile) against which
candidate protocol and storage changes are evaluated on paired simulation seeds
([ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md)).

## Baselines

All three active Stage 2 baselines use namespaced draft entities and whole-DAG
replication (`simulator_version = "0.1.0"`). The runner writes canonical
sorted-key UTF-8 JSON with exact integer raw measurements, full per-seed
duplicate-seed trace repeatability checks, and SHA-256 provenance hashes:

| Baseline | Suite & seed set | Profiles | Scenarios | Provenance (`scenario_manifest_sha256` / `link_profile_sha256`) |
| --- | --- | --- | --- | --- |
| [`smoke.json`](./smoke.json) | `pr_smoke` / `pr-smoke-v1` (`1000..=1004`, `n = 5`) | `direct`, `tor` | `stage1-opening-speed`, `stage2-edits-and-departures` | `c5b0d3f6b4ef3b83...` / `9bb44d6c21e35641...` |
| [`full.json`](./full.json) | `full_adr` / `full-adr-v1` (`10000..=10019`, `n = 20`) | `direct`, `tor`, `dual` | All 6 manifests in [`scenarios/full/`](../../scenarios/full/README.md) (shared/tiny DAGs, `in_place` + `prepend_insert` edits, diurnal sleep, multi-wave correlated departures, and matched `unpin_only` vs. `collect_unreferenced` retirements) | `2dd99a192ab0b8a4...` / `48ba37db695dc806...` |
| [`holdout.json`](./holdout.json) | `holdout` / `holdout-v1` (`90000..=90019`, `n = 20`) | `direct`, `tor`, `dual` | All 5 manifests in [`scenarios/holdout/`](../../scenarios/holdout/README.md) (harsh mobile overrides, staggered correlated departures, mixed edit offsets on compressed shared DAGs, and matched tight-budget retirements) | `1d593c351d5e491b...` / `48ba37db695dc806...` |

### Metric units and provenance notes

- **Pre-sharding Edit Cost unit:** `shards_changed_per_edit_p50` and
  `shards_changed_per_edit_p95` record `|Objects(R2) \ Objects(R1)|` with
  `unit: "objects_pre_sharding"`. `collective-sim-cli compare` refuses to
  compare object counts against future `"shards"` counts; adopting sharding
  requires a standalone re-baseline.
- **Durability scope:** Stage 2 baselines evaluate full-copy replication over
  flushed durable `LocalStore` objects with per-occurrence Merkle-path
  verification. Archival erasure coding requires a companion ADR 0008
  amendment and standalone re-baseline.
- **Zero-tolerance invariants:** All three baselines satisfy
  `corrupt_accepted_count == 0`, `storage_budget_violations == 0`,
  `pinned_eviction_count == 0`, and 100% duplicate-seed trace repeatability on
  every seed, scenario, and profile.

### Namespaced fixture re-baseline

[Issue #418](https://github.com/timfpark/collective/issues/418) changes the
fixture bytes, not the protocol. A [namespaced prefix](../../spec/formats/draft-entity-v0.md)
adds 20 bytes to a page or book, 26 to a catalog and 24 to a DAG node
before compression. The logical content is unchanged, but the CIDs,
transfer times and cache hits can change. The manifests, profiles and
seeds have the same hashes or values as before, so every metric carries
`rebaseline_id: "draft-namespaced-v1-0x82"`. The [ledger](../HISTORY.md)
starts new series at milestones 0005–0007 rather than reporting a protocol
gain or loss across the boundary.

For human review, these are the median wire bytes per useful byte,
`0x81` to `0x82`. The ratios include the actual requests, retries and
local reads, not a fixed surcharge per logical page.

| Scenario | Direct | Simulated Tor | Dual |
| --- | ---: | ---: | ---: |
| `stage1-opening-speed` | 1.324 to 1.334 | 1.432 to 1.442 | Not run |
| `stage2-edits-and-departures` | 1.673 to 1.764 | 1.749 to 1.848 | Not run |
| `full-churn-edits-small-objects` | 1.800 to 1.823 | 2.198 to 2.222 | 1.751 to 1.771 |
| `holdout-mobile-harsh-small-objects` | 1.834 to 1.834 | 2.075 to 2.071 | 1.664 to 1.686 |

The paired audit also found higher costs. The following are the median
**per-seed increases** classified as regressions by `compare`, not
differences of the two medians. Traffic and storage are GB per useful GB.

| Scenario | Profile | Increase |
| --- | --- | --- |
| `full-churn-edits-small-objects` | Direct | Traffic 1.5205 (2.5167 per day) |
| `full-churn-edits-small-objects` | Dual | Traffic 0.6118 (1.0127 per day) |
| `holdout-edit-offsets-shared-dag` | Direct | Traffic 0.6827 |
| `holdout-mobile-harsh-small-objects` | Direct | Storage 0.4602 |
| `holdout-mobile-harsh-small-objects` | Dual | Storage 0.3537 and read amplification 0.0515x |
| `holdout-retirement-collect-unreferenced` | Direct | Storage 0.5237 |
| `holdout-retirement-collect-unreferenced` | Dual | Storage 0.3177 |
| `holdout-retirement-unpin-only` | Dual | Traffic 0.4340 |

For each positive time or cost median, [thresholds.json](../thresholds.json)
scales the old floor by `new median / old median`, rounding **down** to
four significant digits. This preserves or tightens the relative margin
for neutral refactors. Zero medians keep their absolute tolerances.
Success and loss rates, worst-seed limits, changed-object counts, targets,
practical effect sizes and safety rules keep their previous limits.

### Historical Stage 1 to Stage 2 Opening Speed continuity

The superseded Stage 1 baseline (`smoke-stage1.json`, preserved in Git history)
covered only `stage1-opening-speed`. The
[original Stage 2 recording](../records/0002-stage2-baseline.json)
produced bit-for-bit identical trace fingerprints and Opening Speed measures on
`stage1-opening-speed` across both `direct` and `tor`, confirming zero
protocol or simulator drift during Stage 2 re-baselining:

| `stage1-opening-speed` metric | Profile | Stage 1 median (worst) | Stage 2 median (worst) | Delta |
| --- | --- | --- | --- | --- |
| `read_success_rate` | `direct` | `97.75%` (`95.51%`) | `97.75%` (`95.51%`) | `0.00 pp` |
| `ttfp_p50_ms` | `direct` | `269.63 ms` (`273.13 ms`) | `269.63 ms` (`273.13 ms`) | `0.00 ms` |
| `ttfp_p95_ms` | `direct` | `766.87 ms` (`813.48 ms`) | `766.87 ms` (`813.48 ms`) | `0.00 ms` |
| `read_bandwidth_amplification` | `direct` | `1.324x` (`1.335x`) | `1.324x` (`1.335x`) | `0.000x` |
| `read_success_rate` | `tor` | `98.88%` (`96.63%`) | `98.88%` (`96.63%`) | `0.00 pp` |
| `ttfp_p50_ms` | `tor` | `9907.54 ms` (`10169.28 ms`) | `9907.54 ms` (`10169.28 ms`) | `0.00 ms` |
| `ttfp_p95_ms` | `tor` | `18667.52 ms` (`19362.66 ms`) | `18667.52 ms` (`19362.66 ms`) | `0.00 ms` |
| `read_bandwidth_amplification` | `tor` | `1.432x` (`1.437x`) | `1.432x` (`1.437x`) | `0.000x` |

Update baselines only in standalone re-baseline PRs or accepted ADRs that
ratchet baselines and floors
([ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md)).
