# Scorecard comparison records

This directory stores permanent canonical sorted-key JSON milestone snapshots
for rollout-stage promotions and accepted ADRs alongside non-simulated
companion reports such as real-machine benchmarks, live network calibration
runs, and security reviews
([ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md)).

Per ADR 0008, everyday PRs must **never** commit scorecard records here. Add a
new milestone record **only** when a rollout stage promotes, a standalone
re-baseline lands, or an accepted ADR ratchets baselines and floors.

## Committed milestones

All committed milestone records are rendered chronologically into
[`scorecard/HISTORY.md`](../HISTORY.md) by `collective-sim-cli history` and
verified in [`./tools/check`](../../tools/check):

| Record | Suite | Stage | Description |
| --- | --- | --- | --- |
| [`0001-stage1-baseline.json`](./0001-stage1-baseline.json) | `pr_smoke` | Stage 1 | Initial untouched Stage 1 PR smoke baseline (`direct`, `tor`; Dimension 1 Opening Speed). |
| [`0002-stage2-baseline.json`](./0002-stage2-baseline.json) | `pr_smoke` | Stage 2 | Untouched Stage 2 pre-sharding PR smoke baseline (`direct`, `tor`; Dimensions 1–4, preserving Stage 1 Opening Speed continuity and `objects_pre_sharding` on `shards_changed_per_edit_*`). |
| [`0003-stage2-full-baseline.json`](./0003-stage2-full-baseline.json) | `full_adr` | Stage 2 | Untouched Stage 2 pre-sharding Full ADR baseline (`n = 20`, `direct`, `tor`, `dual`). |
| [`0004-stage2-holdout-baseline.json`](./0004-stage2-holdout-baseline.json) | `holdout` | Stage 2 | Untouched Stage 2 pre-sharding Holdout baseline (`n = 20`, disjoint seeds `90000..=90019`, `direct`, `tor`, `dual`). |

## Milestone-recording workflow (Stage 3 & Step 2 ADRs)

1. **Choose the next ordered milestone ID:** Prefix every simulated milestone
   file with the next four-digit sequence number (`NNNN-<slug>.json`, for
   example `0005-adr-0015-sharding-full.json`). Keep `--id` equal to the
   filename stem so chronological order stays unambiguous.
2. **Record the canonical JSON snapshot:** Run `collective-sim-cli record`
   against the updated authoritative baseline and
   [`scorecard/thresholds.json`](../thresholds.json), passing `--previous` to
   link the immediately preceding milestone in the same suite (or the prior
   raw baseline JSON to include paired 95% bootstrap CIs):

   ```sh
   cargo run --locked -p collective-sim-cli -- record \
     --id 0005-adr-0015-sharding-full \
     --title "ADR 0015 shard partitioning (Full ADR)" \
     --suite full \
     --baseline scorecard/baselines/full.json \
     --previous scorecard/records/0003-stage2-full-baseline.json \
     --thresholds scorecard/thresholds.json \
     --adr "ADR 0015" \
     --pr "#123" \
     --out scorecard/records/0005-adr-0015-sharding-full.json
   ```

3. **Mark unit, formula, or re-baseline boundaries explicitly:**
   - **Shared threshold identity metadata:** `compare`, `record`, and
     `history` share one validated `scorecard/thresholds.json` schema that
     accepts optional per-metric `definition_id`, `amendment`, and
     `rebaseline_id` fields. Declaring them on amended metrics in
     `scorecard/thresholds.json` lets `record` persist those identities
     automatically while keeping `compare` and `history` in sync on the exact
     same thresholds file. CLI `--definition-override`, `--amendment`, and
     `--rebaseline-id` flags remain available to override threshold defaults
     (with unscoped `--amendment <ref>` acting as a milestone-wide fallback
     after narrower `dimension.metric` and `dimension` overrides).
   - **Unit switches (for example `objects_pre_sharding` -> `shards`):**
     `record` persists each metric's explicit `unit` and unit-scoped
     `definition_id`; set `"amendment": "ADR 0014"` on the metric in
     `thresholds.json` (or pass `--amendment "edit_cost=ADR 0014"`) so
     `HISTORY.md` marks a `UNIT_CHANGED` boundary with no cross-unit delta or
     retrospective Floor/Target comparison.
   - **Same-unit formula amendments (for example `#78` archival erasure-coding
     durability):** Set `"definition_id"` and `"amendment"` on the amended
     metric in `thresholds.json` (or pass `--definition-override` and
     `--amendment`, such as
     `--definition-override durability.data_loss_fraction=durability.data_loss_fraction.erasure_coded.v2`
     and `--amendment "durability=ADR 0008#78"`) so `HISTORY.md` marks a
     `FORMULA_AMENDED` boundary even when the unit and numeric value stay
     identical.
   - **Standalone re-baselines or newly active metrics (for example Stage 3
     dimensions or `head_discovery_time_s`):** Provenance SHA-256 or seed
     changes automatically start a new series (`PROVENANCE_CHANGED`); set
     `"rebaseline_id"` in `thresholds.json` or pass `--rebaseline-id <tag>`
     when an explicit re-baseline occurs without a manifest hash change. Newly
     active metrics automatically start a new series (`ACTIVATED`) with prior
     milestones shown as `not yet active` rather than invented zeros.
4. **Regenerate and verify `scorecard/HISTORY.md`:**

   ```sh
   cargo run --locked -p collective-sim-cli -- history \
     --records-dir scorecard/records \
     --thresholds scorecard/thresholds.json \
     --out scorecard/HISTORY.md
   cargo run --locked -p collective-sim-cli -- history \
     --records-dir scorecard/records \
     --thresholds scorecard/thresholds.json \
     --out scorecard/HISTORY.md \
     --check
   ```

5. **Validate locally:** Run [`./tools/check`](../../tools/check) to confirm
   `markdownlint-cli2` cleanliness, Markdown links, tests, PR smoke parity,
   and `scorecard/HISTORY.md` sync.

## Companion reports and ADR comparison snapshots

Canonical before/after ADR comparison reports emitted by
`collective-sim-cli compare --json-out` (`adr-NNNN-*.json`) and non-simulated
JSON companion reports (real-machine CPU/disk benchmarks, live Tor calibration
runs, human usability trial summaries, or security review records declaring
`"record_kind": "non_simulated_report"`) may live alongside milestone records
in this directory; `collective-sim-cli history` recognizes and skips both
cleanly while rejecting malformed milestone records.

### ADR 0015: shard experiments

The [Full ADR](./adr-0015/full.json) and [Holdout](./adr-0015/holdout.json)
snapshots support [ADR 0015](../../docs/adrs/0015-shard-partitioning-and-edition-indexes.md).
They live in a separate directory because `shard-experiment` compares two
experimental arms, **not** a candidate and an official baseline. Neither is
a `history` milestone or a `compare` input. The
[local layout measurements](./adr-0015-layout.json) used no network.

Each scenario has profile-independent `cuts` and separate `direct` and `tor`
results. Read a factor over its `control`: a missing field means all 20
values matched, not that the measure was zero. `analysis` names the columns
for distributions, paired differences and event totals. `experiment` pins
the inputs and SHA-256 of each temporary pair report. `default_scorecard`
records the independent ordinary-suite check without changing its edit unit.

### ADR 0017: shard redundancy and recovery

The [Full ADR](./adr-0017/full.json) and [Holdout](./adr-0017/holdout.json)
snapshots support [ADR 0017](../../docs/adrs/0017-shard-redundancy-placement-and-repair.md).
Like the partition trials, they are not `compare` inputs or `history`
milestones. The [local repair companion](./adr-0017-repair.json) records
capacity, fault attribution and last-reference checks without a network.

For each `experiment.source_sha256` key, use the corresponding
`experiment.arms` settings with
[`recovery-experiment`](../../crates/collective-sim-cli/docs/external/recovery-experiments.md)
and hash the exact temporary JSON file. Each candidate names its full-copy
control. `boundary_effect` instead compares coding the supplemental cuts
to keeping them whole, with identical coding on the data. `boundary_probe`
is a separate cold-reader test, not part of the locked traffic.

Read `analysis` for column order. Within a scenario and profile, a missing
candidate metric matches its control on every seed. A null time is not a
zero. `events`, `final` and each wave's snapshots sum observations across
seeds. In particular, the same lost object can count in several waves.
Each decoded shard appears in exactly one margin bucket, including zero
when it has no spare disk. Insufficient inputs earn no entry. Use
`repair_window` for union totals, never the sum of overlapping waves.
`default_scorecard` covers only the ordinary whole-graph runs.
