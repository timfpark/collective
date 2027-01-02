# Scorecard comparison records

This directory stores permanent canonical sorted-key JSON milestone snapshots
for rollout-stage promotions and accepted ADRs alongside non-simulated
companion reports such as real-machine benchmarks, live network calibration
runs, and security reviews
([ADR 0008](../../docs/adrs/0008-scorecard-for-evaluating-changes.md)).

Per ADR 0008, everyday PRs must **never** commit scorecard records here. Add a
new milestone record **only** when a rollout stage promotes, a standalone
re-baseline lands, or an accepted ADR ratchets baselines and floors.

## Experiment results by question

[Generated history](../HISTORY.md) tracks [milestones](#committed-milestones),
not every experiment. Follow the reports for measurements and the
architecture decision records (ADRs) for the choices they informed.

| Question | Evidence and limits | Decision or next step |
| --- | --- | --- |
| Which file layouts make reads or edits cheaper? | [FSX-13](./fsx-13/README.md) found that smaller chunks and more inline data sped up specific reads. Splitting by content with Gear cut traffic for a repeated insertion. | The trial rejected the [combined layout](./fsx-13/README.md#integration-not-another-factor) for exceeding both serial metadata request limits. |
| Can large archives keep small reads cheap? | In [FSX-18](./fsx-18/README.md) only adaptive directories with adaptive file manifests met capacity and both serial metadata limits. Whole-file throughput still fell. | [ADR 0046](../../docs/adrs/0046-adaptive-public-filesystem.md) selects that pair after [FSX-19 on Mac and Pi](https://github.com/timfpark/collective/issues/218#issuecomment-8289377247). Specification and independent verification remain separate. |
| Can a reader keep 10,000 snapshots joined? | [SCM-6](./scm-6/README.md) verified that many roots in simulation. Real owners reached 1,000 in rehearsal, with a shutdown warning and no live heap measurement. | [Proposed ADR 0048](../../docs/adrs/0048-snapshot-membership-verdict.md) keeps eight joins pending reference-machine evidence and human approval. |
| Does compression help a private folder? | In [DPC-5](../../crates/collective-sim-cli/docs/external/dpc-experiment.md#full-and-build-host-evidence-for-dpc-6) compression reduced storage and cold-read traffic for small groups. The shared process exceeded its memory limit. Isolated reruns passed locally. | [ADR 0040](../../docs/adrs/0040-provisional-algorithm-selection.md) sets testing priorities only. [Starting qualification (#639)](https://github.com/timfpark/collective/issues/639) requires a separate human decision. |
| Which local store should keep saved editions? | The [macOS/APFS trial](#adr-0030-provisional-macosapfs-storage-trial) compared synthetic crash recovery and warm performance. [ADR 0030](../../docs/adrs/0030-provisional-macos-storage-trial-and-no-winner-stop.md) recorded no winner. | [ADR 0031](../../docs/adrs/0031-select-sqlite-wal-for-local-storage.md) chose SQLite WAL for fast saves, space reclamation and simple recovery, accepting more writes for large objects. |
| Can readers open a page after the publisher leaves? | [Bounded peer exchange](#adr-0020-first-verified-page-after-publisher-loss) helped more readers verify a page through an existing contact. It did not improve first contact or establish a speedup. | Simulation only. [ADR 0020](../../docs/adrs/0020-joining-bootstrap-and-network-membership.md#rollout-and-reasons-to-reconsider) requires real network tests and independent review. |
| Which hosting costs warrant an experiment? | [HE-06](./he-06/README.md#ranked-opportunities) attributed 18.73% of disk byte-time to extra copies after a return in the direct and simulated Tor sleep cases. The corresponding median redundant transfer share was zero. | Investigate post-return storage, not delaying a needed repair. Coordination and inventory remain inconclusive. [See the demand limits](./he-06/README.md#what-if-all-avoidable-work-were-free). |
| Does hosting cost grow with bytes alone? | [HE-09](../../crates/collective-sim-cli/docs/external/hosting-experiment.md#measured-costs) found that more objects raised placement costs more on larger networks. Two unseen 3 MiB trees matched the estimates on direct and simulated Tor. | Keep the [calibration set and limits](../../crates/collective-sim-cli/docs/external/hosting-experiment.md#calibration-set-for-he-10) separate from larger workloads. |
| Can those estimates predict waiting time? | [HE-10](../../crates/collective-sim-cli/docs/external/scale-experiment.md#where-the-model-fails) missed uplink queue limits on both networks despite matching byte counts. | Do not project whole-graph costs. Use the [separate sparse reads](../../crates/collective-sim-cli/docs/external/scale-experiment.md#what-actually-ran-at-scale) only for the work they exercised. |
| Can two homes keep Sam's personal web? | [HE-11](../../crates/collective-sim-cli/docs/external/personal-web-experiment.md#what-fits) fit two and three copies initially. After server loss neither surviving Sam disk could hold the video collection. | Separate payload placement from [verified reads and small recovery](../../crates/collective-sim-cli/docs/external/personal-web-experiment.md#what-ran). Monthly whole-graph costs remain unsupported. |
| Should volunteers coordinate a repair? | [HE-18](../../crates/collective-sim-cli/docs/external/coordination-experiment.md#five-seed-result) reduced excess storage in a two-volunteer race but spent more traffic and left copies missing longer. | Keep independent repairs. The synthetic cases do not estimate how often volunteers compete. |
| Should hosts check many roots in one request? | [HE-19](../../crates/collective-sim-cli/docs/external/inventory-experiment.md#development-result) found repeated identifiers on stable catalogs, but exact batches cut total control bytes by only 13-14% and delayed some repairs. | Keep individual probes. No profile met the 30% requirement. |
| How should hosts split data into shards? | [Partition trials](#adr-0015-shard-experiments) compared cuts and indexes. Edits and repairs missed deadlines. | [ADR 0015](../../docs/adrs/0015-shard-partitioning-and-edition-indexes.md#holdout-verdict-and-rollout) keeps subtree cuts and a flat index for experiments only. |
| Can coded fragments replace full copies? | [Recovery trials](#adr-0017-shard-redundancy-and-recovery) sometimes saved space but missed copy targets after hosts left. | [ADR 0017](../../docs/adrs/0017-shard-redundancy-placement-and-repair.md#holdout-verdict) keeps full copies and leaves shard replication off by default. |

### Add a result

Add or update a question above. Link directly to the finding, even when
it lives in the experiment instructions. Say what was measured, what it
shows and where it falls short. Link the decision or outstanding gate.
Keep measurements in the report.

For related results, link both ways: **Follow-up:** in the earlier report
and **Earlier result:** in the later one. Say which finding the follow-up
**extends**, **confirms** or **replaces**, and why. A later date alone
does not invalidate a result.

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
| [`0005-stage2-namespaced-smoke.json`](./0005-stage2-namespaced-smoke.json) | `pr_smoke` | Stage 2 | Namespaced library and DAG fixtures (`0x82`), following 0002. |
| [`0006-stage2-namespaced-full.json`](./0006-stage2-namespaced-full.json) | `full_adr` | Stage 2 | Namespaced DAG fixtures on all three profiles, following 0003. |
| [`0007-stage2-namespaced-holdout.json`](./0007-stage2-namespaced-holdout.json) | `holdout` | Stage 2 | Same fixture change on the protected seeds, following 0004. |

See the [namespaced fixture re-baseline](../baselines/README.md#namespaced-fixture-re-baseline)
for the measured costs and how the neutral-refactor floors were recalibrated.

## Milestone-recording workflow (Stage 3 & Step 2 ADRs)

1. **Choose the next ordered milestone ID:** Prefix every simulated milestone
   file with the next four-digit sequence number (`NNNN-<slug>.json`, for
   example `0006-stage2-namespaced-full.json`). Keep `--id` equal to the
   filename stem so chronological order stays unambiguous.
2. **Record the canonical JSON snapshot:** Run `collective-sim-cli record`
   against the updated authoritative baseline and
   [`scorecard/thresholds.json`](../thresholds.json), passing `--previous` to
   link the immediately preceding milestone in the same suite (or the prior
   raw baseline JSON to include paired 95% bootstrap CIs when both series
   use provenance-derived IDs). Use the milestone for an explicit
   `rebaseline_id`: raw baselines do not carry that identity.

   ```sh
   cargo run --locked -p collective-sim-cli -- record \
     --id 0006-stage2-namespaced-full \
     --title "Stage 2 namespaced Full ADR baseline" \
     --suite full \
     --baseline scorecard/baselines/full.json \
     --previous scorecard/records/0003-stage2-full-baseline.json \
     --thresholds scorecard/thresholds.json \
     --rebaseline-id draft-namespaced-v1-0x82 \
     --adr "ADR 0008" \
     --notes "Issue #418: namespaced (0x82) DAG fixtures. Same manifests, \
   profiles, seeds and pre-sharding units; no protocol change." \
     --out scorecard/records/0006-stage2-namespaced-full.json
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

**Follow-up:** The [recovery trials](#adr-0017-shard-redundancy-and-recovery)
extend this work by varying how hosts protect the same reference shards.

### ADR 0017: shard redundancy and recovery

**Earlier result:** This comparison extends the [partition trials](#adr-0015-shard-experiments).
It holds their reference cuts and flat index fixed to compare full copies
with coded fragments.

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

### ADR 0020: first verified page after publisher loss

**Verdict: accept bounded exchange for the B2 simulation only.** It
helped when a surviving anchor had no copy but could introduce a holder.
It did not get more readers to a first peer, rescue a reader with no
reachable contact or establish a speedup. Keep the existing defaults
and loopback-only preview. [ADR 0020](../../docs/adrs/0020-joining-bootstrap-and-network-membership.md#rollout-and-reasons-to-reconsider)
still requires independent review and real network evidence.

The [frozen Full run](./adr-0020/full.json) and the
[protected gate](./adr-0020/holdout.json) each tested 20 paired seeds.
The gate also tested 20 fresh local draws separately, without retuning.
The counts below held in **each** batch, not summed across batches.
Read each pair as **hints alone / bounded exchange**.

| Profile | Cold attempts per arm | Reached peer | Verified root | Verified page | Failed | Median page gain [95% interval], percentage points |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Direct | 220 | 160 / 160 | 60 / 80 | 0 / 20 | 220 / 200 | +9.09 [+9.09, +9.09] |
| Simulated Tor | 220 | 160 / 160 | 60 / 80 | 0 / 20 | 220 / 200 | +9.09 [+9.09, +9.09] |
| Mixed `dual` | 240 | 160 / 160 | 60 / 80 | 0 / 20 | 240 / 220 | +8.33 [+8.33, +8.33] |

Every gain cleared the predeclared five-point minimum (two-sided
Wilcoxon `p = 0.00000190735`). The intervals collapse to points because
every seed gained **one** page in the same case. Seeds varied timing
and search order, not how often readers face these conditions. The
result does not estimate success on a live network.

Control latency was unmeasurable. Both percentiles for exchange were
**censored**: fewer than half the readers finished. Times below are
virtual milliseconds among completions only.

| Profile | Full p50 / p95 | Locked Holdout p50 / p95 | Fresh draws p50 / p95 |
| --- | ---: | ---: | ---: |
| Direct | 219.650 / 224.216 | 219.900 / 222.623 | 219.756 / 223.242 |
| Simulated Tor | 3504.507 / 3530.665 | 3494.301 / 3527.901 | 3496.204 / 3541.034 |
| Mixed `dual` | 3504.507 / 3530.665 | 3494.301 / 3527.901 | 3496.204 / 3541.034 |

For those 20 extra pages, each profile spent 100 more dials and
15,860 more peer bytes, including 620 additional control messages
(6,200 bytes). All accepted cold contacts traced to one source, even
after exchange. More destinations did not mean more independent sources.

All replay and safety checks passed. `default_scorecard` checks only
ordinary workloads: 38 Smoke, 219 Full and 132 Holdout rows passed.
The Holdout comparison hash matches [ADR 0017](./adr-0017/holdout.json),
including its within-floor retirement storage increases on direct and
`dual`. Those are not effects of bootstrap.

To reproduce at an acceptance gate, follow the
[experiment commands](../../crates/collective-sim-cli/docs/external/bootstrap-experiment.md#freeze-and-check-the-candidate)
at `git_commit`, supplying `holdout_unseen.seeds` in recorded order for
this replay. `frozen_full_sha256` covers the entire Full file. Each
`source_sha256` covers the temporary `bootstrap-<seed_set_id>.json`.
Neither snapshot is a baseline or a `history` milestone.

### FSX-13: public filesystem layouts

The [filesystem evaluation](./fsx-13/README.md) compares five individual
choices and checks one composition separately. The
[paired results](./fsx-13/comparison.json) and [build-host measurements](./fsx-13/host.json)
are experimental evidence for topics 026 and 023. They do not change the
ledger, select a durable layout or authorize shard replication. The
ordinary scorecard checks only the existing whole-DAG workloads.

### FSX-18: adaptive public filesystem

The [protected evaluation](./fsx-18/README.md) found that switching both
directories and file manifests at the flat limits met the capacity and
serial request gates. Parallel reads shortened a large listing; batching
cut calls, not dependent rounds. Whole-file reads still traded throughput
for smaller edits. This is experimental evidence, not a milestone, a
durable format decision or permission to enable sharding.

### ADR 0030: provisional macOS/APFS storage trial

The [macOS/APFS companion report](./adr-0030-storage-trial-macos.json)
(`record_kind: non_simulated_report`) supports
[ADR 0030](../../docs/adrs/0030-provisional-macos-storage-trial-and-no-winner-stop.md)
(amending [ADR 0025](../../docs/adrs/0025-local-storage-and-crash-consistency.md)).
It records the complete synthetic safety suite (zero failures across
SQLite WAL, redb and split files), 30 matched warm seeds across all
three workloads and four phases (360 blocks, 2,160 runs, zero failures)
with per-process APFS `proc_pid_rusage` disk I/O bytes, exact paired
warm primary and guarded-regression comparisons, and ordinary ADR 0008
Smoke, Full, Holdout and unseen-Holdout checks. It records an explicit
`no_winner` stop (`missing_evidence` officially without elevated
`/usr/sbin/purge` cold-cache runs, and `inconclusive_gain` plus 20–31
guarded `>10%` regressions per candidate on the warm data alone) and
makes no backend, threshold or baseline changes.
[ADR 0031](../../docs/adrs/0031-select-sqlite-wal-for-local-storage.md)
subsequently used these measurements to select SQLite WAL for v1 by
explicit trade-off weighting.
