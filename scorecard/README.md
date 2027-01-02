# Scorecard thresholds, baselines, and records

This directory holds versioned evaluation artifacts for Collective's
eight-dimension user-visible scorecard, which tracks opening speed, durability,
hosting cost, edit cost, fairness, attack survival, privacy, and ease of use
separately rather than collapsing them into one composite score
([ADR 0007](../docs/adrs/0007-workspace-layout-and-dependency-rules.md),
[ADR 0008](../docs/adrs/0008-scorecard-for-evaluating-changes.md)).

## Layout

- [`thresholds.json`](./thresholds.json) — active rollout stage (`active_stage
  = 2`), zero-tolerance safety invariant rules, top-level `"suites"`
  partitioning (`pr_smoke`, `full_adr`, `holdout`), and per-`(scenario,
  profile, dimension, metric)` targets, floors, and worst-seed bounds.
- [`baselines/`](./baselines/README.md) — authoritative canonical sorted-key
  JSON baselines for each scenario tier (`smoke.json`, `full.json`, and
  `holdout.json`).
- [`records/`](./records/README.md) — permanent canonical JSON milestone
  snapshots for stage promotions and accepted ADRs, plus separate comparisons
  and non-simulated companion reports.
  [Find experiment results by question](./records/README.md#experiment-results-by-question).
- [`HISTORY.md`](./HISTORY.md) — deterministic progression ledger generated
  from [`records/`](./records/README.md) and [`thresholds.json`](./thresholds.json)
  with separate `direct`, `tor`, and `dual` tables and marked series boundaries
  (verified in [`./tools/check`](../tools/check) via `collective-sim-cli
  history --check`).

## Status

Stage 2 ("Edits & departures") is active (`active_stage = 2`):

- **Active dimensions (1–4):** `opening_speed`, `durability`, `hosting_cost`,
  and `edit_cost` across separate `direct` and `tor` link profiles on PR Smoke
  plus additional separate `dual` coverage on Full ADR and Holdout.
- **Inactive dimensions (5–8):** `fairness`, `attack_survival`, `privacy`, and
  `ease_of_use` stay explicitly marked `status: "not_yet_active"` in v1 until
  their separate qualification decisions.
  [ADR 0034](../docs/adrs/0034-qualifying-scorecard-dimensions.md) requires
  separate review before enforcing any new measure. The
  [first visit](../scenarios/walkthrough/README.md#run-the-installed-preview)
  and [two-collection navigation](../scenarios/walkthrough/README.md#compare-two-collections)
  produce separate advisory series. The offline counter checks synthetic
  actions only. None is a human trial or input to Stage 2 `compare`.
  The [human trial validator](../scenarios/walkthrough/trials.md) reports
  unassisted completion and censored first-page time separately.
- **Pre-sharding Edit Cost unit:** `shards_changed_per_edit_p50` and
  `shards_changed_per_edit_p95` use `unit: "objects_pre_sharding"` in both
  baselines and `thresholds.json`. Switching to shard IDs requires a
  standalone re-baseline; archival erasure coding requires its own ADR 0008
  durability amendment and re-baseline.
- **Automated PR check:** [`./tools/check`](../tools/check) runs the full PR
  smoke suite (`stage1-opening-speed` and `stage2-edits-and-departures`) and
  compares Dimensions 1–4 against
  [`baselines/smoke.json`](./baselines/smoke.json) and
  [`thresholds.json`](./thresholds.json). The comparison, simulations and
  [PR safeguards](#pr-safeguards) share one 120-second budget.

Try the [opt-in product evidence example](../crates/collective-sim-cli/docs/external/reports.md#opt-in-product-evidence)
to see uncertainty and series changes without a performance floor.
The [retained access companion](../crates/collective-sim-cli/docs/external/reports.md#retained-access-and-revocation)
checks draft grants and forward revocation on generated editions. Neither
report is a baseline, milestone or Stage 2 input.
The [fairness experiment](../crates/collective-sim-cli/docs/external/fairness-experiment.md)
measures capacity and sender load per simulated host. The separate
[`fairness-v1` report](../crates/collective-sim-cli/docs/external/fairness-experiment.md#score-fairness-by-cohort)
scores proportional service and peak upload use by cohort on generated
workloads. It does not activate Dimension 5 or set a floor.
The advisory [`personal-web-v1` report](../crates/collective-sim-cli/docs/external/personal-web-experiment.md#verify-file-access-across-two-homes)
checks verified file access and capacity-adjusted load on the same
simulated disks through sleep, offline edits, device loss and home loss.
The advisory [`resilience-v1` report](../crates/collective-sim-cli/docs/external/resilience-experiment.md#score-the-pairs)
pairs each interruption with clean service. Check verified reads and
isolation by cohort alongside the change in cost. This public simulation
does not qualify Dimension 6 or establish real-world resilience.
The [bounded privacy fixture](../crates/collective-sim-cli/docs/external/reconnect-experiment.md#bounded-privacy-fixture)
enforces scoped-session safety in tests. The separate
[reader estimate](../crates/collective-sim-cli/docs/external/reports.md#simulated-reader-linkability)
measures which requests sampled peers can link to earlier simulated
visitors. The [holder and publisher reports](../crates/collective-sim-cli/docs/external/reports.md#simulated-holders-and-publishers)
measure cross-collection links between serving identities and attribution
of logical publications separately. None establishes anonymity or
activates Dimension 7.

## PR safeguards

Run [`./tools/check`](../tools/check) from the repository root. It runs
the workspace tests once. The [budget timer](../tools/run-within-budget)
then covers checking their evidence, the small simulations below and the
ordinary Smoke replay and comparison. Both Smoke scenarios still use
seeds `1000..=1004` on `direct` and simulated `tor` separately.
[`history --check`](./records/README.md) verifies the ledger separately.

| Required check | What it covers |
| --- | --- |
| [Scoped sessions](../crates/collective-sim-cli/docs/external/reconnect-experiment.md#bounded-privacy-fixture) | Reuse the seed `1000` reconnect test. Check every scoped emission, including the mixed `dual` shared roles, dropped request and retry. Reject private disclosures, key or pin leaks, forbidden dials and connection or identity reuse across scopes. |
| [Installed public preview](../scenarios/walkthrough/README.md#run-the-installed-preview) | Recheck six visits from the Linux or macOS tests, not another install. Require the exact page and verification receipt, expected peer requests, reader-only behavior, consent, withdrawal and recovery. A cached read is not an offline pin. |
| [Retained access](../crates/collective-sim-cli/docs/external/reports.md#retained-access-and-revocation) | Replay the three-to-two recipient edit on both profiles and five seeds. Require entitled reads, expected denials and zero peer requests for retained reads. Reject disclosed keys, accepted corrupt bytes and confidentiality downgrades. |
| [Fairness](../crates/collective-sim-cli/docs/external/fairness-experiment.md#score-fairness-by-cohort) | Replay the ten-host, 16-read case on both profiles and five seeds. Reconcile sender charges, live and durable storage limits and pins. |

Missing required evidence, failed tasks, replay drift and safety violations
block the check. The [product summary](../crates/collective-sim-cli/docs/external/reports.md#pr-product-evidence)
counts rows, not passes. Performance is **advisory**: a change without an
approved floor neither vetoes a PR nor establishes a gain. Read
[check, Smoke and walkthrough times](../docs/check-timing.md#read-the-phases)
separately. None is a human completion time.

The gate does not run the larger nightly cases, paired resilience or
observer studies, Full ADR or protected Holdout. It does not establish
privacy outside the audited sessions, anonymity, production private access,
durable offline CLI reads or clean-machine usability. No live Tor, external
peers, hardware trials or human trials are scheduled.

## Running suites and comparisons locally

Run the fast PR smoke suite (`n = 5`, seeds `1000..=1004`, `direct` + `tor`)
and compare against the locked Stage 2 smoke baseline:

```sh
cargo run --locked -p collective-sim-cli -- smoke \
  --output "$TMPDIR/smoke-candidate.json"
cargo run --locked -p collective-sim-cli -- compare \
  --baseline scorecard/baselines/smoke.json \
  --candidate "$TMPDIR/smoke-candidate.json" \
  --thresholds scorecard/thresholds.json
```

Run the Full ADR suite (`n = 20`, seeds `10000..=10019`, `direct` + `tor` +
`dual`) in `--release` mode with worker parallelism before accepting a
protocol or storage ADR:

```sh
cargo run --locked --release -p collective-sim-cli -- full \
  --jobs 8 \
  --output "$TMPDIR/full-candidate.json"
cargo run --locked --release -p collective-sim-cli -- compare \
  --baseline scorecard/baselines/full.json \
  --candidate "$TMPDIR/full-candidate.json" \
  --thresholds scorecard/thresholds.json
```

Run the protected Holdout suite (`n = 20`, disjoint seeds `90000..=90019`,
`direct` + `tor` + `dual`) **only** at dedicated ADR acceptance or milestone
gates (never during everyday protocol tuning — see
[`scenarios/holdout/README.md`](../scenarios/holdout/README.md)):

```sh
cargo run --locked --release -p collective-sim-cli -- holdout \
  --jobs 8 \
  --output "$TMPDIR/holdout-candidate.json"
cargo run --locked --release -p collective-sim-cli -- compare \
  --baseline scorecard/baselines/holdout.json \
  --candidate "$TMPDIR/holdout-candidate.json" \
  --thresholds scorecard/thresholds.json
```
