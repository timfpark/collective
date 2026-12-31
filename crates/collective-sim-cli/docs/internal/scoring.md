# From seed results to comparisons

[`scorecard`](../../src/scorecard/mod.rs) aggregates honest-host results by
scenario and profile. Follow the dimension's Rust docs for the raw JSON
fields. [`summaries`](../../src/scorecard/summaries.rs) ranks integer samples
and ratios before converting to display units.

| Dimension | Activation and measurement |
| --- | --- |
| [Opening speed](../../src/scorecard/opening_speed.rs) | Reader workload: eligible attempts, verified reads, latency, and wire cost. |
| [Durability](../../src/scorecard/durability.rs) | Departures: lost logical bytes and recovery of the surviving objects. |
| [Hosting cost](../../src/scorecard/hosting_cost.rs) | Stage 2: integrate durable and useful bytes over virtual time. |
| [Edit cost](../../src/scorecard/edit_cost.rs) | Edits: changed objects, transmitted bytes, and time to verified durable copies. |

The [storage diagnostic](./stage2.md#observe-the-whole-dag-control)
checks the exact durable and useful byte-nanoseconds separately, not
just their ratio. Keep its per-host rows out of the ordinary scorecard.

## Compare paired seeds

- [`compare`](../../src/compare/mod.rs) shares
  [threshold definitions](../../src/compare/thresholds.rs) with milestone
  recording. The [report parser](../../src/compare/report_parser.rs)
  recomputes summaries from raw arrays and checks
  [dimension consistency](../../src/compare/report_validators.rs).
- The [engine](../../src/compare/engine.rs) checks provenance, coverage,
  safety, and per-profile floors. Pair measurements by seed before taking
  the median of [exact deltas](../../src/compare/exact.rs).
- [`stats`](../../src/compare/stats.rs) bootstraps a deterministic 95%
  confidence interval. An improvement or regression requires at least 20
  pairs, an interval excluding zero, a Wilcoxon signed-rank result in the
  same direction (`p < 0.05`), and a change meeting the practical-effect
  threshold. The sign test is diagnostic only.

The [bootstrap comparison](../../src/bootstrap/scoring.rs) uses the same
`paired_raw_statistics` on exact completed/attempted counts, without
inventing scorecard thresholds for B2. The [gate](../../src/bootstrap/gate.rs)
replays the frozen Full observations before any protected run. Never
pool profiles, add retries to the denominator or treat a censored
latency as evidence of improvement. Check the
[predeclared effect](../external/bootstrap-experiment.md#freeze-and-check-the-candidate)
separately from `compare_scorecards` on the ordinary suites.

The [publication comparison](../../src/filesystem/corpus/publication/report.rs)
checks every pair against [ADR 0033](../../../../docs/adrs/0033-public-releases-and-local-history.md#test-the-boundary-before-building-on-it)
before applying the 5% test. Keep each edit, retention and network case
separate. The deliberately disclosing commit tests the auditor only.
Do not score it or count the second run of a seed.

The [catch-up comparison](../../src/filesystem/corpus/publication/catch_up/report.rs)
counts one pair only after both private histories produce identical
reader observations and each run replays exactly. Never credit fallback
as a current page or drop failed seeds. Only the [90-day, 90-release
case](../external/catch-up-experiment.md#paired-results) decides the
advisory verdict. A single safety violation stops the experiment.

The [filesystem summaries](../../src/filesystem/corpus/gate/observations.rs)
use `paired_raw_statistics` on integer nanoseconds without setting a
practical threshold or declaring a winner. Compare per-seed median file
reads against the same cutter at 1 MiB or the flat file index, individual
256-name probes against flat directories, and median edit propagation
against each shard factor's control. Keep the [combined trial](../external/filesystem-experiment.md#combined-public-tree)
separate: pair only common prefixes and random ranges with the flat
4 KiB / 1 MiB control. Never drop a failed seed to form
a comparison. Keep the single stress run out of inference.

The [FSX-13 evaluation](../../../../scorecard/records/fsx-13/README.md#what-counted)
uses the same paired test on different endpoints from the temporary
reports: cold p95 and the second insertion's transmitted bytes. Pair
prefix directly with ordered for first-window latency. Check maximum
extra round trips against flat by matched target, not by comparing
averages or tree heights. Keep repair deadline misses separate from
successful reads after late work.

The [FSX-18 renderer](../../src/filesystem/corpus/gate/adaptive/verdict.rs)
reads sealed [observations](../../src/filesystem/corpus/gate/adaptive/observe.rs)
without starting a simulator. Recompute sizing p95 from cold completions,
take cutter TX from edit three and use the fault case's full 257-name
listing for retrieval. Keep integer pairs in seed order. The shared
classifier applies the 10% relative threshold on Full. Require negative
paired medians on both held batches. First apply capacity and per-depth
serial request limits to each combined layout. Never credit a parallel
wave as a single serial call or a capacity gain as a speedup.

## Follow a metric across milestones

[`milestone`](../../src/milestone/mod.rs) defines series identity.
[`record`](../../src/milestone/record.rs) captures the active thresholds
and compatible deltas. [`history`](../../src/milestone/history.rs) starts a
new series when units, formulas, amendments, re-baseline IDs, or provenance
change. See the [ledger tests](../../tests/milestone_history_e2e.rs).
