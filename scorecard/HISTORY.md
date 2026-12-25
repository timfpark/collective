# Scorecard Progression Ledger

> Generated deterministically by `collective-sim-cli history` from `./records`
> and [`thresholds.json`](./thresholds.json). Do not edit manually; regenerate
> with `collective-sim-cli history` and verify with `collective-sim-cli history
> --check` (ADR 0008).

## Milestones

| Milestone | Title | Suite | Stage | Seeds | Safety | References | Record |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `0001-stage1-baseline` | Stage 1 PR smoke baseline | `pr_smoke` | Stage 1 | `pr-smoke-v1` (`n=5`) | `PASS` | ADR 0008, #56 | [`0001-stage1-baseline.json`](./records/0001-stage1-baseline.json) |
| `0002-stage2-baseline` | Stage 2 PR smoke baseline | `pr_smoke` | Stage 2 | `pr-smoke-v1` (`n=5`) | `PASS` | ADR 0008, #121 | [`0002-stage2-baseline.json`](./records/0002-stage2-baseline.json) |
| `0003-stage2-full-baseline` | Stage 2 Full ADR baseline | `full_adr` | Stage 2 | `full-adr-v1` (`n=20`) | `PASS` | ADR 0008, #121 | [`0003-stage2-full-baseline.json`](./records/0003-stage2-full-baseline.json) |
| `0004-stage2-holdout-baseline` | Stage 2 Holdout baseline | `holdout` | Stage 2 | `holdout-v1` (`n=20`) | `PASS` | ADR 0008, #121 | [`0004-stage2-holdout-baseline.json`](./records/0004-stage2-holdout-baseline.json) |

## Inactive Rollout Dimensions (Active Stage: 2)

- `fairness` (Stage 3): `not_yet_active`
- `attack_survival` (Stage 3): `not_yet_active`
- `privacy` (Stage 3): `not_yet_active`
- `ease_of_use` (Stage 4): `not_yet_active`

## Legend

- **Eight separate dimensions:** Dimensions stay separate and are never
  collapsed into a composite score (ADR 0008).
- **Separate link profiles:** `direct`, `tor`, and `dual` are rendered in
  separate tables and never averaged together.
- **`not yet active`:** Metric, dimension, or scenario was not active in that
  milestone (never rendered as an invented `0`).
- **`UNMEASURABLE` / `FAILED`:** Metric was active but failed measurability,
  durability recovery, or edit convergence.
- **Measured zero:** Genuine zero observations render with their explicit unit
  (for example `0.00%`, `0.00 s`, `0 B`).
- **Deltas:** Plain deltas (for example `-50.00 ms`) show the difference of
  medians against the prior milestone in the same series; `paired` deltas (for
  example `paired +1.00 ms`) show the median of per-seed paired differences
  recorded against the prior milestone's raw baseline.
- **Series boundaries (`NEW SERIES` / `SUPERSEDED`):** Any change in unit,
  formula definition, amendment, re-baseline identity, scenario manifest
  SHA-256, link profile SHA-256, simulator version, or seed set starts a new
  series row with no delta and no retrospective Floor/Target comparison across
  the boundary.

## Suite: `pr_smoke`

### Series Transitions (`pr_smoke`)

| Milestone | Scenario | Profile | Dimension & Metric | Transition | Details |
| --- | --- | --- | --- | --- | --- |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `direct` | **Opening:** `read_bandwidth_amplification` | `ACTIVATED` | newly active metric (unit `ratio`, definition `opening_speed.read_bandwidth_amplification.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `direct` | **Opening:** `read_success_rate` | `ACTIVATED` | newly active metric (unit `rate`, definition `opening_speed.read_success_rate.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `direct` | **Opening:** `ttfp_p50_ms` | `ACTIVATED` | newly active metric (unit `ms`, definition `opening_speed.ttfp_p50_ms.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `direct` | **Opening:** `ttfp_p95_ms` | `ACTIVATED` | newly active metric (unit `ms`, definition `opening_speed.ttfp_p95_ms.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `direct` | **Durability:** `data_loss_fraction` | `ACTIVATED` | newly active metric (unit `rate`, definition `durability.data_loss_fraction.full_copy.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `direct` | **Durability:** `recovery_time_s` | `ACTIVATED` | newly active metric (unit `s`, definition `durability.recovery_time_s.full_copy.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `direct` | **Durability:** `time_below_k2_s` | `ACTIVATED` | newly active metric (unit `s`, definition `durability.time_below_k2_s.full_copy.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `direct` | **Hosting:** `storage_gb_per_useful_gb` | `ACTIVATED` | newly active metric (unit `GB/GB`, definition `hosting_cost.storage_gb_per_useful_gb.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `direct` | **Hosting:** `traffic_gb_per_useful_gb` | `ACTIVATED` | newly active metric (unit `GB/GB`, definition `hosting_cost.traffic_gb_per_useful_gb.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `direct` | **Edit:** `bytes_sent_per_edit_p50` | `ACTIVATED` | newly active metric (unit `bytes`, definition `edit_cost.bytes_sent_per_edit_p50.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `direct` | **Edit:** `bytes_sent_per_edit_p95` | `ACTIVATED` | newly active metric (unit `bytes`, definition `edit_cost.bytes_sent_per_edit_p95.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `direct` | **Edit:** `edit_propagation_time_p50_s` | `ACTIVATED` | newly active metric (unit `s`, definition `edit_cost.edit_propagation_time_p50_s.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `direct` | **Edit:** `edit_propagation_time_p95_s` | `ACTIVATED` | newly active metric (unit `s`, definition `edit_cost.edit_propagation_time_p95_s.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `direct` | **Edit:** `shards_changed_per_edit_p50` | `ACTIVATED` | newly active metric (unit `objects_pre_sharding`, definition `edit_cost.shards_changed_per_edit_p50.objects_pre_sharding.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `direct` | **Edit:** `shards_changed_per_edit_p95` | `ACTIVATED` | newly active metric (unit `objects_pre_sharding`, definition `edit_cost.shards_changed_per_edit_p95.objects_pre_sharding.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `tor` | **Opening:** `read_bandwidth_amplification` | `ACTIVATED` | newly active metric (unit `ratio`, definition `opening_speed.read_bandwidth_amplification.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `tor` | **Opening:** `read_success_rate` | `ACTIVATED` | newly active metric (unit `rate`, definition `opening_speed.read_success_rate.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `tor` | **Opening:** `ttfp_p50_ms` | `ACTIVATED` | newly active metric (unit `ms`, definition `opening_speed.ttfp_p50_ms.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `tor` | **Opening:** `ttfp_p95_ms` | `ACTIVATED` | newly active metric (unit `ms`, definition `opening_speed.ttfp_p95_ms.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `tor` | **Durability:** `data_loss_fraction` | `ACTIVATED` | newly active metric (unit `rate`, definition `durability.data_loss_fraction.full_copy.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `tor` | **Durability:** `recovery_time_s` | `ACTIVATED` | newly active metric (unit `s`, definition `durability.recovery_time_s.full_copy.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `tor` | **Durability:** `time_below_k2_s` | `ACTIVATED` | newly active metric (unit `s`, definition `durability.time_below_k2_s.full_copy.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `tor` | **Hosting:** `storage_gb_per_useful_gb` | `ACTIVATED` | newly active metric (unit `GB/GB`, definition `hosting_cost.storage_gb_per_useful_gb.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `tor` | **Hosting:** `traffic_gb_per_useful_gb` | `ACTIVATED` | newly active metric (unit `GB/GB`, definition `hosting_cost.traffic_gb_per_useful_gb.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `tor` | **Edit:** `bytes_sent_per_edit_p50` | `ACTIVATED` | newly active metric (unit `bytes`, definition `edit_cost.bytes_sent_per_edit_p50.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `tor` | **Edit:** `bytes_sent_per_edit_p95` | `ACTIVATED` | newly active metric (unit `bytes`, definition `edit_cost.bytes_sent_per_edit_p95.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `tor` | **Edit:** `edit_propagation_time_p50_s` | `ACTIVATED` | newly active metric (unit `s`, definition `edit_cost.edit_propagation_time_p50_s.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `tor` | **Edit:** `edit_propagation_time_p95_s` | `ACTIVATED` | newly active metric (unit `s`, definition `edit_cost.edit_propagation_time_p95_s.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `tor` | **Edit:** `shards_changed_per_edit_p50` | `ACTIVATED` | newly active metric (unit `objects_pre_sharding`, definition `edit_cost.shards_changed_per_edit_p50.objects_pre_sharding.v1`); no delta from prior `not yet active` state |
| `0002-stage2-baseline` | `stage2-edits-and-departures` | `tor` | **Edit:** `shards_changed_per_edit_p95` | `ACTIVATED` | newly active metric (unit `objects_pre_sharding`, definition `edit_cost.shards_changed_per_edit_p95.objects_pre_sharding.v1`); no delta from prior `not yet active` state |

### Profile: `direct` (`pr_smoke`)

| Scenario | Dimension & Metric | Series (Unit / Definition) | `0001-stage1-baseline` | `0002-stage2-baseline` | Current Floor | Current Target | Latest Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `stage1-opening-speed` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.324x` (worst `1.335x`) | `1.324x` (`+0.000x`, worst `1.335x`) | `<= 1.400x` | `<= 1.200x` | `PASS` |
| `stage1-opening-speed` | **Opening:** `read_success_rate` | `rate` (`v1`) | `97.75%` (worst `95.51%`) | `97.75%` (`+0.00 pp`, worst `95.51%`) | `>= 96.00% (worst >= 94.00%)` | `>= 99.50%` | `PASS` |
| `stage1-opening-speed` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `269.63 ms` (worst `273.13 ms`) | `269.63 ms` (`+0.00 ms`, worst `273.13 ms`) | `<= 285.00 ms` | `<= 100.00 ms` | `PASS` |
| `stage1-opening-speed` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `766.87 ms` (worst `813.48 ms`) | `766.87 ms` (`+0.00 ms`, worst `813.48 ms`) | `<= 820.00 ms` | `<= 300.00 ms` | `PASS` |
| `stage2-edits-and-departures` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `1.673x` (worst `1.681x`) | `<= 1.780x` | `<= 1.200x` | `PASS` |
| `stage2-edits-and-departures` | **Opening:** `read_success_rate` | `rate` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `stage2-edits-and-departures` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `126.66 ms` (worst `153.02 ms`) | `<= 135.00 ms` | `<= 100.00 ms` | `PASS` |
| `stage2-edits-and-departures` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `356.57 ms` (worst `399.91 ms`) | `<= 380.00 ms` | `<= 300.00 ms` | `PASS` |
| `stage2-edits-and-departures` | **Durability:** `data_loss_fraction` | `rate` (`full_copy.v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `0.00%` (worst `0.00%`) | `<= 0.00% (worst <= 0.00%)` | `<= 0.00%` | `TARGET_MET` |
| `stage2-edits-and-departures` | **Durability:** `recovery_time_s` | `s` (`full_copy.v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `8.35 s` (worst `32.00 s`) | `<= 8.90 s` | `<= 5.00 s` | `PASS` |
| `stage2-edits-and-departures` | **Durability:** `time_below_k2_s` | `s` (`full_copy.v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `0.00 s` (worst `4.22 s`) | `<= 5.00 s` | `<= 0.00 s` | `TARGET_MET` |
| `stage2-edits-and-departures` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `7.680 GB/GB` (worst `8.129 GB/GB`) | `<= 8.200 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `stage2-edits-and-departures` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `39.732 GB/GB` (worst `42.936 GB/GB`) | `<= 42.500 GB/GB` | `<= 12.000 GB/GB` | `PASS` |
| `stage2-edits-and-departures` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `18190 B` (worst `19626 B`) | `<= 20000 B` | `<= 7000 B` | `PASS` |
| `stage2-edits-and-departures` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `22153 B` (worst `24768 B`) | `<= 23500 B` | `<= 9000 B` | `PASS` |
| `stage2-edits-and-departures` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `1.12 s` (worst `1.26 s`) | `<= 1.20 s` | `<= 0.50 s` | `PASS` |
| `stage2-edits-and-departures` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `1.28 s` (worst `1.31 s`) | `<= 1.40 s` | `<= 0.50 s` | `PASS` |
| `stage2-edits-and-departures` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |
| `stage2-edits-and-departures` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |

### Profile: `tor` (`pr_smoke`)

| Scenario | Dimension & Metric | Series (Unit / Definition) | `0001-stage1-baseline` | `0002-stage2-baseline` | Current Floor | Current Target | Latest Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `stage1-opening-speed` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.432x` (worst `1.437x`) | `1.432x` (`+0.000x`, worst `1.437x`) | `<= 1.510x` | `<= 1.250x` | `PASS` |
| `stage1-opening-speed` | **Opening:** `read_success_rate` | `rate` (`v1`) | `98.88%` (worst `96.63%`) | `98.88%` (`+0.00 pp`, worst `96.63%`) | `>= 97.00% (worst >= 95.00%)` | `>= 99.50%` | `PASS` |
| `stage1-opening-speed` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `9907.54 ms` (worst `10169.28 ms`) | `9907.54 ms` (`+0.00 ms`, worst `10169.28 ms`) | `<= 10450.00 ms` | `<= 1200.00 ms` | `PASS` |
| `stage1-opening-speed` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `18667.52 ms` (worst `19362.66 ms`) | `18667.52 ms` (`+0.00 ms`, worst `19362.66 ms`) | `<= 19650.00 ms` | `<= 2500.00 ms` | `PASS` |
| `stage2-edits-and-departures` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `1.749x` (worst `1.760x`) | `<= 1.860x` | `<= 1.250x` | `PASS` |
| `stage2-edits-and-departures` | **Opening:** `read_success_rate` | `rate` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `stage2-edits-and-departures` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `3262.51 ms` (worst `3538.88 ms`) | `<= 3500.00 ms` | `<= 1200.00 ms` | `PASS` |
| `stage2-edits-and-departures` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `5748.67 ms` (worst `5993.31 ms`) | `<= 6100.00 ms` | `<= 2500.00 ms` | `PASS` |
| `stage2-edits-and-departures` | **Durability:** `data_loss_fraction` | `rate` (`full_copy.v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `0.00%` (worst `0.00%`) | `<= 0.00% (worst <= 0.00%)` | `<= 0.00%` | `TARGET_MET` |
| `stage2-edits-and-departures` | **Durability:** `recovery_time_s` | `s` (`full_copy.v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `62.23 s` (worst `70.64 s`) | `<= 66.00 s` | `<= 30.00 s` | `PASS` |
| `stage2-edits-and-departures` | **Durability:** `time_below_k2_s` | `s` (`full_copy.v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `0.00 s` (worst `64.70 s`) | `<= 10.00 s` | `<= 0.00 s` | `TARGET_MET` |
| `stage2-edits-and-departures` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `10.962 GB/GB` (worst `11.476 GB/GB`) | `<= 12.000 GB/GB` | `<= 3.500 GB/GB` | `PASS` |
| `stage2-edits-and-departures` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `48.505 GB/GB` (worst `50.741 GB/GB`) | `<= 51.500 GB/GB` | `<= 14.500 GB/GB` | `PASS` |
| `stage2-edits-and-departures` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `39114 B` (worst `40880 B`) | `<= 41500 B` | `<= 16000 B` | `PASS` |
| `stage2-edits-and-departures` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `59422 B` (worst `61639 B`) | `<= 64000 B` | `<= 25000 B` | `PASS` |
| `stage2-edits-and-departures` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `24.58 s` (worst `26.15 s`) | `<= 26.50 s` | `<= 10.00 s` | `PASS` |
| `stage2-edits-and-departures` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `39.11 s` (worst `40.26 s`) | `<= 41.50 s` | `<= 15.00 s` | `PASS` |
| `stage2-edits-and-departures` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |
| `stage2-edits-and-departures` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) [NEW SERIES: ACTIVATED] | `not yet active` | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |

## Suite: `full_adr`

### Series Transitions (`full_adr`)

No cross-milestone series transitions recorded in `full_adr` yet.

### Profile: `direct` (`full_adr`)

| Scenario | Dimension & Metric | Series (Unit / Definition) | `0003-stage2-full-baseline` | Current Floor | Current Target | Latest Status |
| --- | --- | --- | --- | --- | --- | --- |
| `full-churn-edits-small-objects` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.800x` (worst `1.856x`) | `<= 1.910x` | `<= 1.200x` | `PASS` |
| `full-churn-edits-small-objects` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-churn-edits-small-objects` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `1085.78 ms` (worst `1325.68 ms`) | `<= 1160.00 ms` | `<= 100.00 ms` | `PASS` |
| `full-churn-edits-small-objects` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `3036.76 ms` (worst `4803.61 ms`) | `<= 3250.00 ms` | `<= 300.00 ms` | `PASS` |
| `full-churn-edits-small-objects` | **Durability:** `data_loss_fraction` | `rate` (`full_copy.v1`) | `0.00%` (worst `0.00%`) | `<= 0.00% (worst <= 0.00%)` | `<= 0.00%` | `TARGET_MET` |
| `full-churn-edits-small-objects` | **Durability:** `recovery_time_s` | `s` (`full_copy.v1`) | `4338.27 s` (worst `10455.71 s`) | `<= 4600.00 s` | `<= 600.00 s` | `PASS` |
| `full-churn-edits-small-objects` | **Durability:** `time_below_k2_s` | `s` (`full_copy.v1`) | `0.00 s` (worst `0.00 s`) | `<= 10.00 s` | `<= 0.00 s` | `TARGET_MET` |
| `full-churn-edits-small-objects` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `8.095 GB/GB` (worst `10.045 GB/GB`) | `<= 8.600 GB/GB` | `<= 5.500 GB/GB` | `PASS` |
| `full-churn-edits-small-objects` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `29.937 GB/GB` (worst `43.493 GB/GB`) | `<= 32.000 GB/GB` | `<= 9.000 GB/GB` | `PASS` |
| `full-churn-edits-small-objects` | **Hosting:** `traffic_gb_per_useful_gb_per_day` | `GB/GB/day` (`v1`) | `49.551 GB/GB/day` (worst `71.988 GB/GB/day`) | `<= 53.000 GB/GB/day` | `<= 15.000 GB/GB/day` | `PASS` |
| `full-churn-edits-small-objects` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `203954 B` (worst `275389 B`) | `<= 220000 B` | `<= 80000 B` | `PASS` |
| `full-churn-edits-small-objects` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `252034 B` (worst `407813 B`) | `<= 270000 B` | `<= 100000 B` | `PASS` |
| `full-churn-edits-small-objects` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `106.30 s` (worst `184.75 s`) | `<= 115.00 s` | `<= 45.00 s` | `PASS` |
| `full-churn-edits-small-objects` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `174.61 s` (worst `291.81 s`) | `<= 190.00 s` | `<= 60.00 s` | `PASS` |
| `full-churn-edits-small-objects` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |
| `full-churn-edits-small-objects` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |
| `full-correlated-failure` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.223x` (worst `1.279x`) | `<= 1.300x` | `<= 1.200x` | `PASS` |
| `full-correlated-failure` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-correlated-failure` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `600.16 ms` (worst `957.08 ms`) | `<= 640.00 ms` | `<= 100.00 ms` | `PASS` |
| `full-correlated-failure` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `2084.65 ms` (worst `5117.54 ms`) | `<= 2250.00 ms` | `<= 300.00 ms` | `PASS` |
| `full-correlated-failure` | **Durability:** `data_loss_fraction` | `rate` (`full_copy.v1`) | `0.00%` (worst `0.00%`) | `<= 0.00% (worst <= 0.00%)` | `<= 0.00%` | `TARGET_MET` |
| `full-correlated-failure` | **Durability:** `recovery_time_s` | `s` (`full_copy.v1`) | `3739.03 s` (worst `3807.78 s`) | `<= 4000.00 s` | `<= 600.00 s` | `PASS` |
| `full-correlated-failure` | **Durability:** `time_below_k2_s` | `s` (`full_copy.v1`) | `103.29 s` (worst `3793.79 s`) | `<= 110.00 s` | `<= 30.00 s` | `PASS` |
| `full-correlated-failure` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `5.220 GB/GB` (worst `6.452 GB/GB`) | `<= 5.600 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `full-correlated-failure` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `18.209 GB/GB` (worst `25.765 GB/GB`) | `<= 19.500 GB/GB` | `<= 5.500 GB/GB` | `PASS` |
| `full-correlated-failure` | **Hosting:** `traffic_gb_per_useful_gb_per_day` | `GB/GB/day` (`v1`) | `24.279 GB/GB/day` (worst `34.353 GB/GB/day`) | `<= 26.000 GB/GB/day` | `<= 7.500 GB/GB/day` | `PASS` |
| `full-diurnal-sleep` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.204x` (worst `1.254x`) | `<= 1.280x` | `<= 1.200x` | `PASS` |
| `full-diurnal-sleep` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-diurnal-sleep` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `979.35 ms` (worst `1270.88 ms`) | `<= 1040.00 ms` | `<= 100.00 ms` | `PASS` |
| `full-diurnal-sleep` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `3170.44 ms` (worst `4918.24 ms`) | `<= 3400.00 ms` | `<= 300.00 ms` | `PASS` |
| `full-diurnal-sleep` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `7.229 GB/GB` (worst `9.885 GB/GB`) | `<= 7.700 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `full-diurnal-sleep` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `9.281 GB/GB` (worst `20.421 GB/GB`) | `<= 9.900 GB/GB` | `<= 2.800 GB/GB` | `PASS` |
| `full-diurnal-sleep` | **Hosting:** `traffic_gb_per_useful_gb_per_day` | `GB/GB/day` (`v1`) | `4.641 GB/GB/day` (worst `10.210 GB/GB/day`) | `<= 5.000 GB/GB/day` | `<= 1.400 GB/GB/day` | `PASS` |
| `full-retire-collect-unreferenced` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.601x` (worst `1.675x`) | `<= 1.700x` | `<= 1.200x` | `PASS` |
| `full-retire-collect-unreferenced` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-retire-collect-unreferenced` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `554.13 ms` (worst `773.89 ms`) | `<= 590.00 ms` | `<= 100.00 ms` | `PASS` |
| `full-retire-collect-unreferenced` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `1933.59 ms` (worst `3884.27 ms`) | `<= 2050.00 ms` | `<= 300.00 ms` | `PASS` |
| `full-retire-collect-unreferenced` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `7.493 GB/GB` (worst `8.468 GB/GB`) | `<= 8.000 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `full-retire-collect-unreferenced` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `11.545 GB/GB` (worst `16.822 GB/GB`) | `<= 12.500 GB/GB` | `<= 3.500 GB/GB` | `PASS` |
| `full-retire-collect-unreferenced` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `277388 B` (worst `551555 B`) | `<= 295000 B` | `<= 110000 B` | `PASS` |
| `full-retire-collect-unreferenced` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `277388 B` (worst `551555 B`) | `<= 295000 B` | `<= 110000 B` | `PASS` |
| `full-retire-collect-unreferenced` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `28.10 s` (worst `49.67 s`) | `<= 30.00 s` | `<= 10.00 s` | `PASS` |
| `full-retire-collect-unreferenced` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `28.10 s` (worst `49.67 s`) | `<= 30.00 s` | `<= 10.00 s` | `PASS` |
| `full-retire-collect-unreferenced` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `22 obj` (worst `22 obj`) | `<= 22 obj` | `<= 22 obj` | `TARGET_MET` |
| `full-retire-collect-unreferenced` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `22 obj` (worst `22 obj`) | `<= 22 obj` | `<= 22 obj` | `TARGET_MET` |
| `full-retire-unpin-only` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.601x` (worst `1.675x`) | `<= 1.700x` | `<= 1.200x` | `PASS` |
| `full-retire-unpin-only` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-retire-unpin-only` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `552.19 ms` (worst `771.51 ms`) | `<= 590.00 ms` | `<= 100.00 ms` | `PASS` |
| `full-retire-unpin-only` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `1948.76 ms` (worst `3842.51 ms`) | `<= 2070.00 ms` | `<= 300.00 ms` | `PASS` |
| `full-retire-unpin-only` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `9.578 GB/GB` (worst `10.553 GB/GB`) | `<= 10.200 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `full-retire-unpin-only` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `10.909 GB/GB` (worst `15.582 GB/GB`) | `<= 12.000 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `full-retire-unpin-only` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `277388 B` (worst `551555 B`) | `<= 295000 B` | `<= 110000 B` | `PASS` |
| `full-retire-unpin-only` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `277388 B` (worst `551555 B`) | `<= 295000 B` | `<= 110000 B` | `PASS` |
| `full-retire-unpin-only` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `28.10 s` (worst `49.67 s`) | `<= 30.00 s` | `<= 10.00 s` | `PASS` |
| `full-retire-unpin-only` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `28.10 s` (worst `49.67 s`) | `<= 30.00 s` | `<= 10.00 s` | `PASS` |
| `full-retire-unpin-only` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `22 obj` (worst `22 obj`) | `<= 22 obj` | `<= 22 obj` | `TARGET_MET` |
| `full-retire-unpin-only` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `22 obj` (worst `22 obj`) | `<= 22 obj` | `<= 22 obj` | `TARGET_MET` |
| `full-shared-dag-diamonds` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `2.298x` (worst `2.571x`) | `<= 2.440x` | `<= 1.200x` | `PASS` |
| `full-shared-dag-diamonds` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-shared-dag-diamonds` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `1218.43 ms` (worst `1557.93 ms`) | `<= 1300.00 ms` | `<= 100.00 ms` | `PASS` |
| `full-shared-dag-diamonds` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `3195.38 ms` (worst `4744.45 ms`) | `<= 3400.00 ms` | `<= 300.00 ms` | `PASS` |
| `full-shared-dag-diamonds` | **Durability:** `data_loss_fraction` | `rate` (`full_copy.v1`) | `0.00%` (worst `0.00%`) | `<= 0.00% (worst <= 0.00%)` | `<= 0.00%` | `TARGET_MET` |
| `full-shared-dag-diamonds` | **Durability:** `recovery_time_s` | `s` (`full_copy.v1`) | `3101.66 s` (worst `3208.43 s`) | `<= 3300.00 s` | `<= 600.00 s` | `PASS` |
| `full-shared-dag-diamonds` | **Durability:** `time_below_k2_s` | `s` (`full_copy.v1`) | `0.00 s` (worst `3075.81 s`) | `<= 10.00 s` | `<= 0.00 s` | `TARGET_MET` |
| `full-shared-dag-diamonds` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `2.190 GB/GB` (worst `2.407 GB/GB`) | `<= 2.400 GB/GB` | `<= 1.800 GB/GB` | `PASS` |
| `full-shared-dag-diamonds` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `12.738 GB/GB` (worst `16.222 GB/GB`) | `<= 14.000 GB/GB` | `<= 3.800 GB/GB` | `PASS` |
| `full-shared-dag-diamonds` | **Hosting:** `traffic_gb_per_useful_gb_per_day` | `GB/GB/day` (`v1`) | `30.571 GB/GB/day` (worst `38.934 GB/GB/day`) | `<= 32.500 GB/GB/day` | `<= 9.000 GB/GB/day` | `PASS` |
| `full-shared-dag-diamonds` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `202595 B` (worst `242885 B`) | `<= 215000 B` | `<= 80000 B` | `PASS` |
| `full-shared-dag-diamonds` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `233479 B` (worst `314493 B`) | `<= 250000 B` | `<= 95000 B` | `PASS` |
| `full-shared-dag-diamonds` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `61.50 s` (worst `82.89 s`) | `<= 65.50 s` | `<= 25.00 s` | `PASS` |
| `full-shared-dag-diamonds` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `80.20 s` (worst `143.36 s`) | `<= 85.50 s` | `<= 30.00 s` | `PASS` |
| `full-shared-dag-diamonds` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |
| `full-shared-dag-diamonds` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |

### Profile: `tor` (`full_adr`)

| Scenario | Dimension & Metric | Series (Unit / Definition) | `0003-stage2-full-baseline` | Current Floor | Current Target | Latest Status |
| --- | --- | --- | --- | --- | --- | --- |
| `full-churn-edits-small-objects` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `2.198x` (worst `2.333x`) | `<= 2.350x` | `<= 1.250x` | `PASS` |
| `full-churn-edits-small-objects` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-churn-edits-small-objects` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `56730.09 ms` (worst `65160.40 ms`) | `<= 60500.00 ms` | `<= 1200.00 ms` | `PASS` |
| `full-churn-edits-small-objects` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `92371.29 ms` (worst `116599.46 ms`) | `<= 98000.00 ms` | `<= 2500.00 ms` | `PASS` |
| `full-churn-edits-small-objects` | **Durability:** `data_loss_fraction` | `rate` (`full_copy.v1`) | `0.00%` (worst `0.00%`) | `<= 0.00% (worst <= 0.00%)` | `<= 0.00%` | `TARGET_MET` |
| `full-churn-edits-small-objects` | **Durability:** `recovery_time_s` | `s` (`full_copy.v1`) | `22205.65 s` (worst `23343.64 s`) | `<= 23600.00 s` | `<= 1800.00 s` | `PASS` |
| `full-churn-edits-small-objects` | **Durability:** `time_below_k2_s` | `s` (`full_copy.v1`) | `0.00 s` (worst `0.00 s`) | `<= 15.00 s` | `<= 0.00 s` | `TARGET_MET` |
| `full-churn-edits-small-objects` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `6.989 GB/GB` (worst `8.715 GB/GB`) | `<= 7.500 GB/GB` | `<= 5.500 GB/GB` | `PASS` |
| `full-churn-edits-small-objects` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `55.997 GB/GB` (worst `71.101 GB/GB`) | `<= 60.000 GB/GB` | `<= 17.000 GB/GB` | `PASS` |
| `full-churn-edits-small-objects` | **Hosting:** `traffic_gb_per_useful_gb_per_day` | `GB/GB/day` (`v1`) | `92.684 GB/GB/day` (worst `117.684 GB/GB/day`) | `<= 99.000 GB/GB/day` | `<= 28.000 GB/GB/day` | `PASS` |
| `full-churn-edits-small-objects` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `381509 B` (worst `434108 B`) | `<= 405000 B` | `<= 150000 B` | `PASS` |
| `full-churn-edits-small-objects` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `446005 B` (worst `509146 B`) | `<= 475000 B` | `<= 180000 B` | `PASS` |
| `full-churn-edits-small-objects` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `689.00 s` (worst `768.05 s`) | `<= 735.00 s` | `<= 270.00 s` | `PASS` |
| `full-churn-edits-small-objects` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `769.58 s` (worst `866.36 s`) | `<= 820.00 s` | `<= 300.00 s` | `PASS` |
| `full-churn-edits-small-objects` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |
| `full-churn-edits-small-objects` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |
| `full-correlated-failure` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.299x` (worst `1.371x`) | `<= 1.380x` | `<= 1.250x` | `PASS` |
| `full-correlated-failure` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `95.83%`) | `>= 98.00% (worst >= 93.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-correlated-failure` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `18034.27 ms` (worst `27037.14 ms`) | `<= 19250.00 ms` | `<= 1200.00 ms` | `PASS` |
| `full-correlated-failure` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `89230.62 ms` (worst `128901.25 ms`) | `<= 95000.00 ms` | `<= 2500.00 ms` | `PASS` |
| `full-correlated-failure` | **Durability:** `data_loss_fraction` | `rate` (`full_copy.v1`) | `0.00%` (worst `0.00%`) | `<= 0.00% (worst <= 0.00%)` | `<= 0.00%` | `TARGET_MET` |
| `full-correlated-failure` | **Durability:** `recovery_time_s` | `s` (`full_copy.v1`) | `7804.99 s` (worst `7831.65 s`) | `<= 8300.00 s` | `<= 1800.00 s` | `PASS` |
| `full-correlated-failure` | **Durability:** `time_below_k2_s` | `s` (`full_copy.v1`) | `7784.99 s` (worst `7820.79 s`) | `<= 8300.00 s` | `<= 300.00 s` | `PASS` |
| `full-correlated-failure` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `11.448 GB/GB` (worst `11.539 GB/GB`) | `<= 12.500 GB/GB` | `<= 3.500 GB/GB` | `PASS` |
| `full-correlated-failure` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `53.187 GB/GB` (worst `54.432 GB/GB`) | `<= 57.000 GB/GB` | `<= 16.000 GB/GB` | `PASS` |
| `full-correlated-failure` | **Hosting:** `traffic_gb_per_useful_gb_per_day` | `GB/GB/day` (`v1`) | `70.916 GB/GB/day` (worst `72.576 GB/GB/day`) | `<= 76.000 GB/GB/day` | `<= 21.000 GB/GB/day` | `PASS` |
| `full-diurnal-sleep` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.319x` (worst `1.367x`) | `<= 1.400x` | `<= 1.250x` | `PASS` |
| `full-diurnal-sleep` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `97.50%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-diurnal-sleep` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `35925.90 ms` (worst `47612.45 ms`) | `<= 38250.00 ms` | `<= 1200.00 ms` | `PASS` |
| `full-diurnal-sleep` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `118450.40 ms` (worst `169491.44 ms`) | `<= 126000.00 ms` | `<= 2500.00 ms` | `PASS` |
| `full-diurnal-sleep` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `8.952 GB/GB` (worst `10.229 GB/GB`) | `<= 9.500 GB/GB` | `<= 3.500 GB/GB` | `PASS` |
| `full-diurnal-sleep` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `32.250 GB/GB` (worst `38.561 GB/GB`) | `<= 34.500 GB/GB` | `<= 9.500 GB/GB` | `PASS` |
| `full-diurnal-sleep` | **Hosting:** `traffic_gb_per_useful_gb_per_day` | `GB/GB/day` (`v1`) | `16.125 GB/GB/day` (worst `19.281 GB/GB/day`) | `<= 17.500 GB/GB/day` | `<= 4.800 GB/GB/day` | `PASS` |
| `full-retire-collect-unreferenced` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.703x` (worst `1.789x`) | `<= 1.810x` | `<= 1.250x` | `PASS` |
| `full-retire-collect-unreferenced` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-retire-collect-unreferenced` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `21238.79 ms` (worst `30305.15 ms`) | `<= 22750.00 ms` | `<= 1200.00 ms` | `PASS` |
| `full-retire-collect-unreferenced` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `44914.38 ms` (worst `62204.70 ms`) | `<= 47750.00 ms` | `<= 2500.00 ms` | `PASS` |
| `full-retire-collect-unreferenced` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `7.052 GB/GB` (worst `7.084 GB/GB`) | `<= 7.500 GB/GB` | `<= 3.500 GB/GB` | `PASS` |
| `full-retire-collect-unreferenced` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `16.002 GB/GB` (worst `22.867 GB/GB`) | `<= 17.000 GB/GB` | `<= 4.800 GB/GB` | `PASS` |
| `full-retire-collect-unreferenced` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `467509 B` (worst `823251 B`) | `<= 500000 B` | `<= 190000 B` | `PASS` |
| `full-retire-collect-unreferenced` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `467509 B` (worst `823251 B`) | `<= 500000 B` | `<= 190000 B` | `PASS` |
| `full-retire-collect-unreferenced` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `290.86 s` (worst `490.10 s`) | `<= 310.00 s` | `<= 120.00 s` | `PASS` |
| `full-retire-collect-unreferenced` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `290.86 s` (worst `490.10 s`) | `<= 310.00 s` | `<= 120.00 s` | `PASS` |
| `full-retire-collect-unreferenced` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `22 obj` (worst `22 obj`) | `<= 22 obj` | `<= 22 obj` | `TARGET_MET` |
| `full-retire-collect-unreferenced` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `22 obj` (worst `22 obj`) | `<= 22 obj` | `<= 22 obj` | `TARGET_MET` |
| `full-retire-unpin-only` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.703x` (worst `1.803x`) | `<= 1.810x` | `<= 1.250x` | `PASS` |
| `full-retire-unpin-only` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-retire-unpin-only` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `21197.62 ms` (worst `30461.15 ms`) | `<= 22500.00 ms` | `<= 1200.00 ms` | `PASS` |
| `full-retire-unpin-only` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `45083.20 ms` (worst `65118.05 ms`) | `<= 48000.00 ms` | `<= 2500.00 ms` | `PASS` |
| `full-retire-unpin-only` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `9.137 GB/GB` (worst `9.169 GB/GB`) | `<= 9.700 GB/GB` | `<= 3.500 GB/GB` | `PASS` |
| `full-retire-unpin-only` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `13.933 GB/GB` (worst `19.368 GB/GB`) | `<= 15.000 GB/GB` | `<= 4.200 GB/GB` | `PASS` |
| `full-retire-unpin-only` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `467509 B` (worst `823251 B`) | `<= 500000 B` | `<= 190000 B` | `PASS` |
| `full-retire-unpin-only` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `467509 B` (worst `823251 B`) | `<= 500000 B` | `<= 190000 B` | `PASS` |
| `full-retire-unpin-only` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `290.86 s` (worst `490.10 s`) | `<= 310.00 s` | `<= 120.00 s` | `PASS` |
| `full-retire-unpin-only` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `290.86 s` (worst `490.10 s`) | `<= 310.00 s` | `<= 120.00 s` | `PASS` |
| `full-retire-unpin-only` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `22 obj` (worst `22 obj`) | `<= 22 obj` | `<= 22 obj` | `TARGET_MET` |
| `full-retire-unpin-only` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `22 obj` (worst `22 obj`) | `<= 22 obj` | `<= 22 obj` | `TARGET_MET` |
| `full-shared-dag-diamonds` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `2.421x` (worst `2.709x`) | `<= 2.570x` | `<= 1.250x` | `PASS` |
| `full-shared-dag-diamonds` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-shared-dag-diamonds` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `62329.02 ms` (worst `75187.93 ms`) | `<= 66500.00 ms` | `<= 1200.00 ms` | `PASS` |
| `full-shared-dag-diamonds` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `97859.86 ms` (worst `119454.05 ms`) | `<= 104000.00 ms` | `<= 2500.00 ms` | `PASS` |
| `full-shared-dag-diamonds` | **Durability:** `data_loss_fraction` | `rate` (`full_copy.v1`) | `0.00%` (worst `0.00%`) | `<= 0.00% (worst <= 0.00%)` | `<= 0.00%` | `TARGET_MET` |
| `full-shared-dag-diamonds` | **Durability:** `recovery_time_s` | `s` (`full_copy.v1`) | `5243.14 s` (worst `6007.62 s`) | `<= 5600.00 s` | `<= 1560.00 s` | `PASS` |
| `full-shared-dag-diamonds` | **Durability:** `time_below_k2_s` | `s` (`full_copy.v1`) | `0.00 s` (worst `5073.35 s`) | `<= 15.00 s` | `<= 0.00 s` | `TARGET_MET` |
| `full-shared-dag-diamonds` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `3.208 GB/GB` (worst `4.237 GB/GB`) | `<= 3.500 GB/GB` | `<= 2.200 GB/GB` | `PASS` |
| `full-shared-dag-diamonds` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `21.454 GB/GB` (worst `26.995 GB/GB`) | `<= 23.000 GB/GB` | `<= 6.500 GB/GB` | `PASS` |
| `full-shared-dag-diamonds` | **Hosting:** `traffic_gb_per_useful_gb_per_day` | `GB/GB/day` (`v1`) | `51.491 GB/GB/day` (worst `64.788 GB/GB/day`) | `<= 55.000 GB/GB/day` | `<= 15.500 GB/GB/day` | `PASS` |
| `full-shared-dag-diamonds` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `494153 B` (worst `686417 B`) | `<= 525000 B` | `<= 200000 B` | `PASS` |
| `full-shared-dag-diamonds` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `717844 B` (worst `771330 B`) | `<= 780000 B` | `<= 290000 B` | `PASS` |
| `full-shared-dag-diamonds` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `439.01 s` (worst `564.60 s`) | `<= 470.00 s` | `<= 180.00 s` | `PASS` |
| `full-shared-dag-diamonds` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `535.10 s` (worst `586.75 s`) | `<= 570.00 s` | `<= 210.00 s` | `PASS` |
| `full-shared-dag-diamonds` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |
| `full-shared-dag-diamonds` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |

### Profile: `dual` (`full_adr`)

| Scenario | Dimension & Metric | Series (Unit / Definition) | `0003-stage2-full-baseline` | Current Floor | Current Target | Latest Status |
| --- | --- | --- | --- | --- | --- | --- |
| `full-churn-edits-small-objects` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.751x` (worst `1.790x`) | `<= 1.860x` | `<= 1.200x` | `PASS` |
| `full-churn-edits-small-objects` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-churn-edits-small-objects` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `1174.91 ms` (worst `1651.24 ms`) | `<= 1250.00 ms` | `<= 250.00 ms` | `PASS` |
| `full-churn-edits-small-objects` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `17789.46 ms` (worst `29369.21 ms`) | `<= 19000.00 ms` | `<= 1000.00 ms` | `PASS` |
| `full-churn-edits-small-objects` | **Durability:** `data_loss_fraction` | `rate` (`full_copy.v1`) | `0.00%` (worst `0.00%`) | `<= 0.00% (worst <= 0.00%)` | `<= 0.00%` | `TARGET_MET` |
| `full-churn-edits-small-objects` | **Durability:** `recovery_time_s` | `s` (`full_copy.v1`) | `0.00 s` (worst `10526.65 s`) | `<= 10.00 s` | `<= 0.00 s` | `TARGET_MET` |
| `full-churn-edits-small-objects` | **Durability:** `time_below_k2_s` | `s` (`full_copy.v1`) | `0.00 s` (worst `0.00 s`) | `<= 10.00 s` | `<= 0.00 s` | `TARGET_MET` |
| `full-churn-edits-small-objects` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `8.757 GB/GB` (worst `10.650 GB/GB`) | `<= 9.300 GB/GB` | `<= 5.500 GB/GB` | `PASS` |
| `full-churn-edits-small-objects` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `26.111 GB/GB` (worst `34.840 GB/GB`) | `<= 28.000 GB/GB` | `<= 8.000 GB/GB` | `PASS` |
| `full-churn-edits-small-objects` | **Hosting:** `traffic_gb_per_useful_gb_per_day` | `GB/GB/day` (`v1`) | `43.218 GB/GB/day` (worst `57.667 GB/GB/day`) | `<= 46.000 GB/GB/day` | `<= 13.000 GB/GB/day` | `PASS` |
| `full-churn-edits-small-objects` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `205340 B` (worst `334730 B`) | `<= 220000 B` | `<= 80000 B` | `PASS` |
| `full-churn-edits-small-objects` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `277909 B` (worst `452910 B`) | `<= 295000 B` | `<= 110000 B` | `PASS` |
| `full-churn-edits-small-objects` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `161.93 s` (worst `224.58 s`) | `<= 175.00 s` | `<= 60.00 s` | `PASS` |
| `full-churn-edits-small-objects` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `235.34 s` (worst `316.11 s`) | `<= 250.00 s` | `<= 90.00 s` | `PASS` |
| `full-churn-edits-small-objects` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |
| `full-churn-edits-small-objects` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |
| `full-correlated-failure` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.226x` (worst `1.268x`) | `<= 1.300x` | `<= 1.200x` | `PASS` |
| `full-correlated-failure` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-correlated-failure` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `1537.96 ms` (worst `4526.68 ms`) | `<= 1640.00 ms` | `<= 250.00 ms` | `PASS` |
| `full-correlated-failure` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `20879.08 ms` (worst `28116.05 ms`) | `<= 22250.00 ms` | `<= 1000.00 ms` | `PASS` |
| `full-correlated-failure` | **Durability:** `data_loss_fraction` | `rate` (`full_copy.v1`) | `0.00%` (worst `0.00%`) | `<= 0.00% (worst <= 0.00%)` | `<= 0.00%` | `TARGET_MET` |
| `full-correlated-failure` | **Durability:** `recovery_time_s` | `s` (`full_copy.v1`) | `155.08 s` (worst `3828.40 s`) | `<= 165.00 s` | `<= 45.00 s` | `PASS` |
| `full-correlated-failure` | **Durability:** `time_below_k2_s` | `s` (`full_copy.v1`) | `138.48 s` (worst `160.90 s`) | `<= 150.00 s` | `<= 45.00 s` | `PASS` |
| `full-correlated-failure` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `6.430 GB/GB` (worst `7.277 GB/GB`) | `<= 6.900 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `full-correlated-failure` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `21.115 GB/GB` (worst `24.389 GB/GB`) | `<= 22.500 GB/GB` | `<= 6.500 GB/GB` | `PASS` |
| `full-correlated-failure` | **Hosting:** `traffic_gb_per_useful_gb_per_day` | `GB/GB/day` (`v1`) | `28.153 GB/GB/day` (worst `32.519 GB/GB/day`) | `<= 30.000 GB/GB/day` | `<= 8.500 GB/GB/day` | `PASS` |
| `full-diurnal-sleep` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.129x` (worst `1.245x`) | `<= 1.200x` | `<= 1.000x` | `PASS` |
| `full-diurnal-sleep` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-diurnal-sleep` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `1243.97 ms` (worst `1854.26 ms`) | `<= 1320.00 ms` | `<= 250.00 ms` | `PASS` |
| `full-diurnal-sleep` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `22155.29 ms` (worst `28047.50 ms`) | `<= 23500.00 ms` | `<= 1000.00 ms` | `PASS` |
| `full-diurnal-sleep` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `13.520 GB/GB` (worst `16.053 GB/GB`) | `<= 14.500 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `full-diurnal-sleep` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `21.225 GB/GB` (worst `30.522 GB/GB`) | `<= 22.500 GB/GB` | `<= 6.500 GB/GB` | `PASS` |
| `full-diurnal-sleep` | **Hosting:** `traffic_gb_per_useful_gb_per_day` | `GB/GB/day` (`v1`) | `10.613 GB/GB/day` (worst `15.261 GB/GB/day`) | `<= 11.500 GB/GB/day` | `<= 3.200 GB/GB/day` | `PASS` |
| `full-retire-collect-unreferenced` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.609x` (worst `1.698x`) | `<= 1.710x` | `<= 1.200x` | `PASS` |
| `full-retire-collect-unreferenced` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-retire-collect-unreferenced` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `876.60 ms` (worst `1228.42 ms`) | `<= 930.00 ms` | `<= 250.00 ms` | `PASS` |
| `full-retire-collect-unreferenced` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `19122.53 ms` (worst `23726.11 ms`) | `<= 20500.00 ms` | `<= 1000.00 ms` | `PASS` |
| `full-retire-collect-unreferenced` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `7.543 GB/GB` (worst `8.346 GB/GB`) | `<= 8.000 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `full-retire-collect-unreferenced` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `12.969 GB/GB` (worst `15.194 GB/GB`) | `<= 14.000 GB/GB` | `<= 3.900 GB/GB` | `PASS` |
| `full-retire-collect-unreferenced` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `289954 B` (worst `491585 B`) | `<= 310000 B` | `<= 120000 B` | `PASS` |
| `full-retire-collect-unreferenced` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `289954 B` (worst `491585 B`) | `<= 310000 B` | `<= 120000 B` | `PASS` |
| `full-retire-collect-unreferenced` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `37.29 s` (worst `58.48 s`) | `<= 40.00 s` | `<= 15.00 s` | `PASS` |
| `full-retire-collect-unreferenced` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `37.29 s` (worst `58.48 s`) | `<= 40.00 s` | `<= 15.00 s` | `PASS` |
| `full-retire-collect-unreferenced` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `22 obj` (worst `22 obj`) | `<= 22 obj` | `<= 22 obj` | `TARGET_MET` |
| `full-retire-collect-unreferenced` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `22 obj` (worst `22 obj`) | `<= 22 obj` | `<= 22 obj` | `TARGET_MET` |
| `full-retire-unpin-only` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.607x` (worst `1.693x`) | `<= 1.710x` | `<= 1.200x` | `PASS` |
| `full-retire-unpin-only` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-retire-unpin-only` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `887.84 ms` (worst `1222.45 ms`) | `<= 950.00 ms` | `<= 250.00 ms` | `PASS` |
| `full-retire-unpin-only` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `18380.73 ms` (worst `24376.78 ms`) | `<= 19500.00 ms` | `<= 1000.00 ms` | `PASS` |
| `full-retire-unpin-only` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `9.628 GB/GB` (worst `10.431 GB/GB`) | `<= 10.300 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `full-retire-unpin-only` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `12.234 GB/GB` (worst `14.340 GB/GB`) | `<= 13.000 GB/GB` | `<= 3.700 GB/GB` | `PASS` |
| `full-retire-unpin-only` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `289954 B` (worst `491585 B`) | `<= 310000 B` | `<= 120000 B` | `PASS` |
| `full-retire-unpin-only` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `289954 B` (worst `491585 B`) | `<= 310000 B` | `<= 120000 B` | `PASS` |
| `full-retire-unpin-only` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `37.29 s` (worst `58.48 s`) | `<= 40.00 s` | `<= 15.00 s` | `PASS` |
| `full-retire-unpin-only` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `37.29 s` (worst `58.48 s`) | `<= 40.00 s` | `<= 15.00 s` | `PASS` |
| `full-retire-unpin-only` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `22 obj` (worst `22 obj`) | `<= 22 obj` | `<= 22 obj` | `TARGET_MET` |
| `full-retire-unpin-only` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `22 obj` (worst `22 obj`) | `<= 22 obj` | `<= 22 obj` | `TARGET_MET` |
| `full-shared-dag-diamonds` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `2.285x` (worst `2.550x`) | `<= 2.430x` | `<= 1.200x` | `PASS` |
| `full-shared-dag-diamonds` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `full-shared-dag-diamonds` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `1392.48 ms` (worst `1946.80 ms`) | `<= 1480.00 ms` | `<= 250.00 ms` | `PASS` |
| `full-shared-dag-diamonds` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `19348.83 ms` (worst `25477.74 ms`) | `<= 20750.00 ms` | `<= 1000.00 ms` | `PASS` |
| `full-shared-dag-diamonds` | **Durability:** `data_loss_fraction` | `rate` (`full_copy.v1`) | `0.00%` (worst `0.00%`) | `<= 0.00% (worst <= 0.00%)` | `<= 0.00%` | `TARGET_MET` |
| `full-shared-dag-diamonds` | **Durability:** `recovery_time_s` | `s` (`full_copy.v1`) | `0.00 s` (worst `3121.77 s`) | `<= 10.00 s` | `<= 0.00 s` | `TARGET_MET` |
| `full-shared-dag-diamonds` | **Durability:** `time_below_k2_s` | `s` (`full_copy.v1`) | `0.00 s` (worst `0.00 s`) | `<= 10.00 s` | `<= 0.00 s` | `TARGET_MET` |
| `full-shared-dag-diamonds` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `3.514 GB/GB` (worst `3.896 GB/GB`) | `<= 3.800 GB/GB` | `<= 2.200 GB/GB` | `PASS` |
| `full-shared-dag-diamonds` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `10.570 GB/GB` (worst `12.941 GB/GB`) | `<= 11.500 GB/GB` | `<= 3.200 GB/GB` | `PASS` |
| `full-shared-dag-diamonds` | **Hosting:** `traffic_gb_per_useful_gb_per_day` | `GB/GB/day` (`v1`) | `25.367 GB/GB/day` (worst `31.057 GB/GB/day`) | `<= 27.000 GB/GB/day` | `<= 7.500 GB/GB/day` | `PASS` |
| `full-shared-dag-diamonds` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `218606 B` (worst `303621 B`) | `<= 235000 B` | `<= 85000 B` | `PASS` |
| `full-shared-dag-diamonds` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `268472 B` (worst `391157 B`) | `<= 285000 B` | `<= 110000 B` | `PASS` |
| `full-shared-dag-diamonds` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `78.48 s` (worst `126.31 s`) | `<= 83.50 s` | `<= 30.00 s` | `PASS` |
| `full-shared-dag-diamonds` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `116.61 s` (worst `168.63 s`) | `<= 125.00 s` | `<= 45.00 s` | `PASS` |
| `full-shared-dag-diamonds` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |
| `full-shared-dag-diamonds` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |

## Suite: `holdout`

### Series Transitions (`holdout`)

No cross-milestone series transitions recorded in `holdout` yet.

### Profile: `direct` (`holdout`)

| Scenario | Dimension & Metric | Series (Unit / Definition) | `0004-stage2-holdout-baseline` | Current Floor | Current Target | Latest Status |
| --- | --- | --- | --- | --- | --- | --- |
| `holdout-edit-offsets-shared-dag` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `5.364 GB/GB` (worst `7.190 GB/GB`) | `<= 5.700 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `33.131 GB/GB` (worst `38.906 GB/GB`) | `<= 35.500 GB/GB` | `<= 10.000 GB/GB` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `61394 B` (worst `107740 B`) | `<= 66000 B` | `<= 25000 B` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `182806 B` (worst `286555 B`) | `<= 194000 B` | `<= 75000 B` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `5.22 s` (worst `6.88 s`) | `<= 5.60 s` | `<= 2.00 s` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `8.48 s` (worst `10.88 s`) | `<= 9.00 s` | `<= 3.50 s` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `6 obj` (worst `6 obj`) | `<= 6 obj` | `<= 6 obj` | `TARGET_MET` |
| `holdout-mobile-harsh-small-objects` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.834x` (worst `2.216x`) | `<= 1.950x` | `<= 1.200x` | `PASS` |
| `holdout-mobile-harsh-small-objects` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `holdout-mobile-harsh-small-objects` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `51.31 ms` (worst `124.68 ms`) | `<= 55.00 ms` | `<= 35.00 ms` | `PASS` |
| `holdout-mobile-harsh-small-objects` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `368.35 ms` (worst `492.68 ms`) | `<= 395.00 ms` | `<= 300.00 ms` | `PASS` |
| `holdout-mobile-harsh-small-objects` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `17.262 GB/GB` (worst `21.922 GB/GB`) | `<= 18.500 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `holdout-mobile-harsh-small-objects` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `13.421 GB/GB` (worst `17.477 GB/GB`) | `<= 14.500 GB/GB` | `<= 4.000 GB/GB` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `2.132x` (worst `2.495x`) | `<= 2.270x` | `<= 1.200x` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `holdout-retirement-collect-unreferenced` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `126.36 ms` (worst `208.39 ms`) | `<= 135.00 ms` | `<= 100.00 ms` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `471.76 ms` (worst `696.99 ms`) | `<= 505.00 ms` | `<= 300.00 ms` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `7.258 GB/GB` (worst `9.771 GB/GB`) | `<= 7.700 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `36.230 GB/GB` (worst `46.382 GB/GB`) | `<= 38.500 GB/GB` | `<= 11.000 GB/GB` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `64681 B` (worst `78548 B`) | `<= 70000 B` | `<= 25000 B` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `81873 B` (worst `119379 B`) | `<= 88000 B` | `<= 35000 B` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `3.65 s` (worst `4.61 s`) | `<= 3.90 s` | `<= 1.50 s` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `4.84 s` (worst `6.30 s`) | `<= 5.20 s` | `<= 2.00 s` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `7 obj` (worst `7 obj`) | `<= 7 obj` | `<= 7 obj` | `TARGET_MET` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `7 obj` (worst `7 obj`) | `<= 7 obj` | `<= 7 obj` | `TARGET_MET` |
| `holdout-retirement-unpin-only` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.849x` (worst `2.418x`) | `<= 1.960x` | `<= 1.200x` | `PASS` |
| `holdout-retirement-unpin-only` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `holdout-retirement-unpin-only` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `117.20 ms` (worst `175.20 ms`) | `<= 125.00 ms` | `<= 100.00 ms` | `PASS` |
| `holdout-retirement-unpin-only` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `375.21 ms` (worst `547.40 ms`) | `<= 400.00 ms` | `<= 300.00 ms` | `PASS` |
| `holdout-retirement-unpin-only` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `7.693 GB/GB` (worst `11.311 GB/GB`) | `<= 8.200 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `holdout-retirement-unpin-only` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `30.324 GB/GB` (worst `33.012 GB/GB`) | `<= 32.500 GB/GB` | `<= 9.000 GB/GB` | `PASS` |
| `holdout-retirement-unpin-only` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `64681 B` (worst `78548 B`) | `<= 70000 B` | `<= 25000 B` | `PASS` |
| `holdout-retirement-unpin-only` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `81873 B` (worst `119379 B`) | `<= 88000 B` | `<= 35000 B` | `PASS` |
| `holdout-retirement-unpin-only` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `3.65 s` (worst `4.61 s`) | `<= 3.90 s` | `<= 1.50 s` | `PASS` |
| `holdout-retirement-unpin-only` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `4.84 s` (worst `6.30 s`) | `<= 5.20 s` | `<= 2.00 s` | `PASS` |
| `holdout-retirement-unpin-only` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `7 obj` (worst `7 obj`) | `<= 7 obj` | `<= 7 obj` | `TARGET_MET` |
| `holdout-retirement-unpin-only` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `7 obj` (worst `7 obj`) | `<= 7 obj` | `<= 7 obj` | `TARGET_MET` |
| `holdout-staggered-correlated-departures` | **Durability:** `data_loss_fraction` | `rate` (`full_copy.v1`) | `0.00%` (worst `0.00%`) | `<= 0.00% (worst <= 0.00%)` | `<= 0.00%` | `TARGET_MET` |
| `holdout-staggered-correlated-departures` | **Durability:** `recovery_time_s` | `s` (`full_copy.v1`) | `0.00 s` (worst `603.83 s`) | `<= 10.00 s` | `<= 0.00 s` | `TARGET_MET` |
| `holdout-staggered-correlated-departures` | **Durability:** `time_below_k2_s` | `s` (`full_copy.v1`) | `0.00 s` (worst `0.00 s`) | `<= 10.00 s` | `<= 0.00 s` | `TARGET_MET` |
| `holdout-staggered-correlated-departures` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `5.108 GB/GB` (worst `5.831 GB/GB`) | `<= 5.500 GB/GB` | `<= 3.000 GB/GB` | `PASS` |
| `holdout-staggered-correlated-departures` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `10.271 GB/GB` (worst `14.256 GB/GB`) | `<= 11.000 GB/GB` | `<= 3.100 GB/GB` | `PASS` |
| `holdout-staggered-correlated-departures` | **Hosting:** `traffic_gb_per_useful_gb_per_day` | `GB/GB/day` (`v1`) | `30.812 GB/GB/day` (worst `42.768 GB/GB/day`) | `<= 33.000 GB/GB/day` | `<= 9.000 GB/GB/day` | `PASS` |

### Profile: `tor` (`holdout`)

| Scenario | Dimension & Metric | Series (Unit / Definition) | `0004-stage2-holdout-baseline` | Current Floor | Current Target | Latest Status |
| --- | --- | --- | --- | --- | --- | --- |
| `holdout-edit-offsets-shared-dag` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `8.695 GB/GB` (worst `9.717 GB/GB`) | `<= 9.300 GB/GB` | `<= 3.500 GB/GB` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `31.298 GB/GB` (worst `34.128 GB/GB`) | `<= 33.500 GB/GB` | `<= 9.500 GB/GB` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `243373 B` (worst `318376 B`) | `<= 260000 B` | `<= 95000 B` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `1420403 B` (worst `1929355 B`) | `<= 1510000 B` | `<= 570000 B` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `54.85 s` (worst `70.06 s`) | `<= 58.50 s` | `<= 20.00 s` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `81.08 s` (worst `100.34 s`) | `<= 86.00 s` | `<= 30.00 s` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `6 obj` (worst `6 obj`) | `<= 6 obj` | `<= 6 obj` | `TARGET_MET` |
| `holdout-mobile-harsh-small-objects` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `2.075x` (worst `2.274x`) | `<= 2.200x` | `<= 1.250x` | `PASS` |
| `holdout-mobile-harsh-small-objects` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `holdout-mobile-harsh-small-objects` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `4654.17 ms` (worst `5512.58 ms`) | `<= 4950.00 ms` | `<= 1200.00 ms` | `PASS` |
| `holdout-mobile-harsh-small-objects` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `10704.70 ms` (worst `12627.71 ms`) | `<= 11500.00 ms` | `<= 2500.00 ms` | `PASS` |
| `holdout-mobile-harsh-small-objects` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `5.269 GB/GB` (worst `5.654 GB/GB`) | `<= 5.700 GB/GB` | `<= 3.500 GB/GB` | `PASS` |
| `holdout-mobile-harsh-small-objects` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `39.026 GB/GB` (worst `42.834 GB/GB`) | `<= 41.500 GB/GB` | `<= 11.500 GB/GB` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `0.913x` (worst `1.617x`) | `<= 0.970x` | `<= 0.800x` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `holdout-retirement-collect-unreferenced` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `0.00 ms` (worst `534.62 ms`) | `<= 30.00 ms` | `<= 0.00 ms` | `TARGET_MET` |
| `holdout-retirement-collect-unreferenced` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `1606.53 ms` (worst `4216.35 ms`) | `<= 1710.00 ms` | `<= 1100.00 ms` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `12.043 GB/GB` (worst `12.744 GB/GB`) | `<= 13.000 GB/GB` | `<= 3.500 GB/GB` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `34.873 GB/GB` (worst `38.825 GB/GB`) | `<= 37.000 GB/GB` | `<= 10.500 GB/GB` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `230256 B` (worst `283323 B`) | `<= 245000 B` | `<= 90000 B` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `857455 B` (worst `1073368 B`) | `<= 910000 B` | `<= 340000 B` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `45.29 s` (worst `48.12 s`) | `<= 48.50 s` | `<= 20.00 s` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `99.97 s` (worst `120.66 s`) | `<= 106.00 s` | `<= 40.00 s` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `7 obj` (worst `7 obj`) | `<= 7 obj` | `<= 7 obj` | `TARGET_MET` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `7 obj` (worst `7 obj`) | `<= 7 obj` | `<= 7 obj` | `TARGET_MET` |
| `holdout-retirement-unpin-only` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `0.906x` (worst `1.612x`) | `<= 0.970x` | `<= 0.800x` | `PASS` |
| `holdout-retirement-unpin-only` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `holdout-retirement-unpin-only` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `0.00 ms` (worst `517.40 ms`) | `<= 30.00 ms` | `<= 0.00 ms` | `TARGET_MET` |
| `holdout-retirement-unpin-only` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `2146.96 ms` (worst `4887.50 ms`) | `<= 2300.00 ms` | `<= 1500.00 ms` | `PASS` |
| `holdout-retirement-unpin-only` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `12.673 GB/GB` (worst `13.086 GB/GB`) | `<= 13.500 GB/GB` | `<= 3.500 GB/GB` | `PASS` |
| `holdout-retirement-unpin-only` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `31.531 GB/GB` (worst `36.526 GB/GB`) | `<= 33.500 GB/GB` | `<= 9.500 GB/GB` | `PASS` |
| `holdout-retirement-unpin-only` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `230256 B` (worst `283323 B`) | `<= 245000 B` | `<= 90000 B` | `PASS` |
| `holdout-retirement-unpin-only` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `857455 B` (worst `1073368 B`) | `<= 910000 B` | `<= 340000 B` | `PASS` |
| `holdout-retirement-unpin-only` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `45.29 s` (worst `48.12 s`) | `<= 48.50 s` | `<= 20.00 s` | `PASS` |
| `holdout-retirement-unpin-only` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `99.97 s` (worst `120.66 s`) | `<= 106.00 s` | `<= 40.00 s` | `PASS` |
| `holdout-retirement-unpin-only` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `7 obj` (worst `7 obj`) | `<= 7 obj` | `<= 7 obj` | `TARGET_MET` |
| `holdout-retirement-unpin-only` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `7 obj` (worst `7 obj`) | `<= 7 obj` | `<= 7 obj` | `TARGET_MET` |
| `holdout-staggered-correlated-departures` | **Durability:** `data_loss_fraction` | `rate` (`full_copy.v1`) | `0.00%` (worst `0.00%`) | `<= 0.00% (worst <= 0.00%)` | `<= 0.00%` | `TARGET_MET` |
| `holdout-staggered-correlated-departures` | **Durability:** `recovery_time_s` | `s` (`full_copy.v1`) | `1020.74 s` (worst `1522.01 s`) | `<= 1100.00 s` | `<= 300.00 s` | `PASS` |
| `holdout-staggered-correlated-departures` | **Durability:** `time_below_k2_s` | `s` (`full_copy.v1`) | `0.00 s` (worst `0.00 s`) | `<= 15.00 s` | `<= 0.00 s` | `TARGET_MET` |
| `holdout-staggered-correlated-departures` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `3.681 GB/GB` (worst `4.394 GB/GB`) | `<= 4.000 GB/GB` | `<= 3.000 GB/GB` | `PASS` |
| `holdout-staggered-correlated-departures` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `17.779 GB/GB` (worst `29.499 GB/GB`) | `<= 19.000 GB/GB` | `<= 5.500 GB/GB` | `PASS` |
| `holdout-staggered-correlated-departures` | **Hosting:** `traffic_gb_per_useful_gb_per_day` | `GB/GB/day` (`v1`) | `53.338 GB/GB/day` (worst `88.496 GB/GB/day`) | `<= 57.000 GB/GB/day` | `<= 16.000 GB/GB/day` | `PASS` |

### Profile: `dual` (`holdout`)

| Scenario | Dimension & Metric | Series (Unit / Definition) | `0004-stage2-holdout-baseline` | Current Floor | Current Target | Latest Status |
| --- | --- | --- | --- | --- | --- | --- |
| `holdout-edit-offsets-shared-dag` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `6.727 GB/GB` (worst `8.234 GB/GB`) | `<= 7.200 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `25.442 GB/GB` (worst `30.816 GB/GB`) | `<= 27.000 GB/GB` | `<= 7.500 GB/GB` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `55266 B` (worst `117903 B`) | `<= 60000 B` | `<= 20000 B` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `154749 B` (worst `242854 B`) | `<= 166000 B` | `<= 60000 B` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `5.05 s` (worst `7.62 s`) | `<= 5.40 s` | `<= 2.00 s` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `9.69 s` (worst `14.22 s`) | `<= 10.30 s` | `<= 4.00 s` | `PASS` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `4 obj` (worst `4 obj`) | `<= 4 obj` | `<= 4 obj` | `TARGET_MET` |
| `holdout-edit-offsets-shared-dag` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `6 obj` (worst `6 obj`) | `<= 6 obj` | `<= 6 obj` | `TARGET_MET` |
| `holdout-mobile-harsh-small-objects` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.664x` (worst `1.945x`) | `<= 1.770x` | `<= 1.200x` | `PASS` |
| `holdout-mobile-harsh-small-objects` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `98.18%`) | `>= 98.00% (worst >= 96.00%)` | `>= 99.50%` | `TARGET_MET` |
| `holdout-mobile-harsh-small-objects` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `110.88 ms` (worst `806.92 ms`) | `<= 120.00 ms` | `<= 80.00 ms` | `PASS` |
| `holdout-mobile-harsh-small-objects` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `4472.99 ms` (worst `7657.01 ms`) | `<= 4750.00 ms` | `<= 1000.00 ms` | `PASS` |
| `holdout-mobile-harsh-small-objects` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `13.295 GB/GB` (worst `20.276 GB/GB`) | `<= 14.500 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `holdout-mobile-harsh-small-objects` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `27.994 GB/GB` (worst `30.833 GB/GB`) | `<= 30.000 GB/GB` | `<= 8.500 GB/GB` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `2.133x` (worst `2.705x`) | `<= 2.270x` | `<= 1.200x` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `holdout-retirement-collect-unreferenced` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `0.00 ms` (worst `110.27 ms`) | `<= 15.00 ms` | `<= 0.00 ms` | `TARGET_MET` |
| `holdout-retirement-collect-unreferenced` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `209.26 ms` (worst `799.27 ms`) | `<= 225.00 ms` | `<= 150.00 ms` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `9.963 GB/GB` (worst `11.280 GB/GB`) | `<= 10.600 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `22.242 GB/GB` (worst `26.916 GB/GB`) | `<= 24.000 GB/GB` | `<= 6.500 GB/GB` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `69127 B` (worst `98067 B`) | `<= 74000 B` | `<= 30000 B` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `84554 B` (worst `108744 B`) | `<= 90000 B` | `<= 35000 B` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `4.30 s` (worst `7.23 s`) | `<= 4.60 s` | `<= 1.50 s` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `6.61 s` (worst `8.27 s`) | `<= 7.10 s` | `<= 2.50 s` | `PASS` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `7 obj` (worst `7 obj`) | `<= 7 obj` | `<= 7 obj` | `TARGET_MET` |
| `holdout-retirement-collect-unreferenced` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `7 obj` (worst `7 obj`) | `<= 7 obj` | `<= 7 obj` | `TARGET_MET` |
| `holdout-retirement-unpin-only` | **Opening:** `read_bandwidth_amplification` | `ratio` (`v1`) | `1.755x` (worst `2.449x`) | `<= 1.870x` | `<= 1.200x` | `PASS` |
| `holdout-retirement-unpin-only` | **Opening:** `read_success_rate` | `rate` (`v1`) | `100.00%` (worst `100.00%`) | `>= 98.00% (worst >= 95.00%)` | `>= 99.50%` | `TARGET_MET` |
| `holdout-retirement-unpin-only` | **Opening:** `ttfp_p50_ms` | `ms` (`v1`) | `0.00 ms` (worst `82.30 ms`) | `<= 15.00 ms` | `<= 0.00 ms` | `TARGET_MET` |
| `holdout-retirement-unpin-only` | **Opening:** `ttfp_p95_ms` | `ms` (`v1`) | `191.00 ms` (worst `1062.90 ms`) | `<= 205.00 ms` | `<= 150.00 ms` | `PASS` |
| `holdout-retirement-unpin-only` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `11.117 GB/GB` (worst `13.264 GB/GB`) | `<= 12.000 GB/GB` | `<= 3.300 GB/GB` | `PASS` |
| `holdout-retirement-unpin-only` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `19.107 GB/GB` (worst `21.731 GB/GB`) | `<= 20.500 GB/GB` | `<= 5.500 GB/GB` | `PASS` |
| `holdout-retirement-unpin-only` | **Edit:** `bytes_sent_per_edit_p50` | `bytes` (`v1`) | `69127 B` (worst `98067 B`) | `<= 74000 B` | `<= 30000 B` | `PASS` |
| `holdout-retirement-unpin-only` | **Edit:** `bytes_sent_per_edit_p95` | `bytes` (`v1`) | `84554 B` (worst `108744 B`) | `<= 90000 B` | `<= 35000 B` | `PASS` |
| `holdout-retirement-unpin-only` | **Edit:** `edit_propagation_time_p50_s` | `s` (`v1`) | `4.30 s` (worst `7.23 s`) | `<= 4.60 s` | `<= 1.50 s` | `PASS` |
| `holdout-retirement-unpin-only` | **Edit:** `edit_propagation_time_p95_s` | `s` (`v1`) | `6.61 s` (worst `8.27 s`) | `<= 7.10 s` | `<= 2.50 s` | `PASS` |
| `holdout-retirement-unpin-only` | **Edit:** `shards_changed_per_edit_p50` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `7 obj` (worst `7 obj`) | `<= 7 obj` | `<= 7 obj` | `TARGET_MET` |
| `holdout-retirement-unpin-only` | **Edit:** `shards_changed_per_edit_p95` | `objects_pre_sharding` (`objects_pre_sharding.v1`) | `7 obj` (worst `7 obj`) | `<= 7 obj` | `<= 7 obj` | `TARGET_MET` |
| `holdout-staggered-correlated-departures` | **Durability:** `data_loss_fraction` | `rate` (`full_copy.v1`) | `0.00%` (worst `0.00%`) | `<= 0.00% (worst <= 0.00%)` | `<= 0.00%` | `TARGET_MET` |
| `holdout-staggered-correlated-departures` | **Durability:** `recovery_time_s` | `s` (`full_copy.v1`) | `0.00 s` (worst `0.00 s`) | `<= 10.00 s` | `<= 0.00 s` | `TARGET_MET` |
| `holdout-staggered-correlated-departures` | **Durability:** `time_below_k2_s` | `s` (`full_copy.v1`) | `0.00 s` (worst `0.00 s`) | `<= 10.00 s` | `<= 0.00 s` | `TARGET_MET` |
| `holdout-staggered-correlated-departures` | **Hosting:** `storage_gb_per_useful_gb` | `GB/GB` (`v1`) | `5.895 GB/GB` (worst `6.615 GB/GB`) | `<= 6.300 GB/GB` | `<= 3.000 GB/GB` | `PASS` |
| `holdout-staggered-correlated-departures` | **Hosting:** `traffic_gb_per_useful_gb` | `GB/GB` (`v1`) | `9.351 GB/GB` (worst `16.678 GB/GB`) | `<= 10.000 GB/GB` | `<= 2.800 GB/GB` | `PASS` |
| `holdout-staggered-correlated-departures` | **Hosting:** `traffic_gb_per_useful_gb_per_day` | `GB/GB/day` (`v1`) | `28.052 GB/GB/day` (worst `50.034 GB/GB/day`) | `<= 30.000 GB/GB/day` | `<= 8.500 GB/GB/day` | `PASS` |
