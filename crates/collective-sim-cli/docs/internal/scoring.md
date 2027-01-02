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
- [`compare_scorecards`](../../src/compare/engine.rs) checks provenance,
  coverage, safety and per-profile floors. The candidate must match
  [its own replay](../../src/compare/tests/stage1_invariants.rs), not the
  baseline's trace. Pair measurements by seed before taking the median
  of [exact deltas](../../src/compare/exact.rs).
- [`stats`](../../src/compare/stats.rs) bootstraps a deterministic 95%
  confidence interval. An improvement or regression requires at least 20
  pairs, an interval excluding zero, a Wilcoxon signed-rank result in the
  same direction (`p < 0.05`), and a change meeting the practical-effect
  threshold. The sign test is diagnostic only.

## Experimental comparisons

Apply each trial's decision rules separately from the ordinary suite checks.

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

### Adaptive filesystem verdict

The [FSX-18 renderer](../../src/filesystem/corpus/gate/adaptive/verdict.rs)
reads sealed [observations](../../src/filesystem/corpus/gate/adaptive/observe.rs)
without starting a simulator. First check `serial` for each combined
layout's capacity and per-depth request limits. `Primary::score` then
compares paired measurements. Faster retrieval cannot rescue a rejected
serial layout.

Recompute sizing p95 from cold completions. Use bytes sent on edit three
for the chunker and the fault case's full 257-name listing for retrieval.
Keep integer pairs in seed order. The shared classifier applies the 10%
relative threshold on Full. Require negative paired medians on both held
batches. Never credit a parallel wave as a single serial call or a capacity
gain as a speedup. The [opt-in Smoke test](./README.md#freeze-the-filesystem-trials)
checks the evidence path, not whether a gain qualifies.

## Register product evidence

Use the [companion commands](../external/reports.md#opt-in-product-evidence),
not a new Stage 2 metric. Only `collect` and the fixed `check-pr` invoke producers.
`validate` and `compare` never run producer code. Do not accept shell
commands, executable paths, arbitrary arguments or policy from a report.

The [PR check](../../src/compare/product/mod.rs) feeds the installed
tests' captures through the same [reducer and validator](../../src/compare/product/report.rs)
as on-demand visits. It collects the two small simulated cases with replay
and checks every report, not just the [summary](../../src/compare/product/analysis.rs).
The [scoped audit test](../../tests/sim_cli_e2e/reconnect.rs) creates
`scoped_sessions.checked` only after reconciling the shared roles and
the move. [`tools/check`](../../../../tools/check) requires that receipt
in the same fresh directory, even when timing collection is off.

The [public preview registration](../../src/compare/product/preview.rs)
names fixed offline Cargo test invocations, not a second CLI driver.
The [installed-binary recorder](../../../collective-cli/tests/walkthrough/evidence.rs)
captures one visit per physical row. Recheck the exact ordered arguments,
roles, peer checkpoints and verified pages on read. Recompute the sample
from `walkthrough` before comparing the saved row. A scheduled visit with
no capture is missing. A failed visit counts as an attempt with no value.

The [navigation schedule](../../src/compare/product/preview/navigation.rs)
reuses that collector, not the membership benchmark. Match each actor,
argument, receipt and route to one of four fixed sequences, then check
the action breakdown against the captured commands. The
[two-collection task](../../../../scenarios/walkthrough/two-collections.json)
binds the facilitator step IDs and target bytes. Keep scripted refusals
separate from observed human wrong turns. Run `cargo test --locked
-p collective-sim-cli --bin collective-sim-cli two_collections`.

The offline [human trial reducer](../../src/compare/product/trials.rs)
shares the preview's task, manifest and guide but never dispatches a
producer or changes its unscheduled human rows. Recount the closed
step tags. Rank unassisted finishes with the **full** start count and
never echo input keys, participant rows or parser text. Run the
[synthetic cases](../../src/compare/product/tests.rs) and
[CLI check](../../tests/sim_cli_e2e/smoke_and_compare.rs) together:

```sh
cargo test --locked -p collective-sim-cli \
  --bin collective-sim-cli --test sim_cli_e2e human_trials
```

The [retained access registration](../../src/compare/product/access/mod.rs)
fixes the expected paths by role and phase independently of the
[draft writer and readers](../../src/compare/product/access/fixture.rs).
The [simulated copies](../../src/compare/product/access/network.rs) follow
bare links only. Match the request hook to transport totals and the
verified object sizes. Never pass the role matrix or key markers to a
handler. Recount the sanitized observations on read and bind them to
the replay digest. Lost positive access keeps its denominator but has
no score. Run the [small controls](../../src/compare/product/tests.rs)
with `cargo test --locked -p collective-sim-cli --bin collective-sim-cli retained_access`.
Keep the [1,000-member run](../external/reports.md#retained-access-and-revocation)
opt-in.

The [reader registration](../../src/compare/product/reader.rs) checks
calibration before evaluation on each profile. The [driver](../../src/reconnect/passive/mod.rs)
compares exact sampled arrivals, predictions and trace fingerprints on
fresh runs. Join predictions to hidden answers by local delivery order
only afterward. Store the sanitized counts once on the primary row.
Reconstruct every companion, interval and offline null from that row
on read. See the [report guide](../external/reports.md#simulated-reader-linkability)
and run `cargo test --locked -p collective-sim-cli --bin collective-sim-cli reader_privacy`.

The [two role registrations](../../src/compare/product/roles.rs) use the
same primary-row projection with independent calibration by study and
profile. Recheck the full schedule, sample coverage, deadlines and
negative controls before accepting a rate. The direct-only holder rows
are unsupported by design. Never supply a guess from the machine roster
or infer a publication from the number of objects. See the
[report guide](../external/reports.md#simulated-holders-and-publishers)
and run `cargo test --locked -p collective-sim-cli --bin collective-sim-cli role_privacy`.

The [membership registration](../../src/compare/product/membership.rs)
checks the cold first two reads, 14 local repeats, wire charges and idle
windows against the fixed [switch schedule](../../src/filesystem/corpus/membership/operations.rs).
Recompute p95 from all 16 times. Keep [within-build pairing](../external/membership-experiment.md#read-the-report)
separate from product comparison across revisions.

The [fairness registration](../../src/compare/product/fairness/mod.rs)
puts the sender bill first for each profile. Collect and replay that
observation once per seed. On collection **and** validation, the
[audit](../../src/compare/product/fairness/audit.rs) reconstructs every
host's capacity, intervals, charges and pin expectations. Derive all
[cohort ranks](../../src/compare/product/fairness/score.rs) from this one
checked population. Don't resimulate per metric, pool the profiles or
divide a cohort's bytes by its own total. See the
[rolling-minute and allocation tests](../../src/compare/product/fairness/tests.rs).

The [personal web registration](../../src/compare/product/personal_web/mod.rs)
uses one primary row per loss case, profile and seed. The [audit](../../src/compare/product/personal_web/audit.rs)
matches each receipt to the [fixed path and placement](../../src/filesystem/corpus/homes/mod.rs)
and each sender to the same operation's upload spans. Rebuild the D5
denominators before ranking by home. Keep local timings null, failed
opens in coverage and late repairs out of the deadline numerator.
See [how to read the evidence](../external/personal-web-experiment.md#verify-file-access-across-two-homes).

The [resilience registration](../../src/compare/product/resilience/mod.rs)
projects every arm from one [paired draw](./stage2.md#pair-clean-and-degraded-service)
on the clean read row. The [audit](../../src/compare/product/resilience/audit.rs)
matches the schedule, recounts receipts and rejoins online intervals,
outbound permits and sender bills by honest slot. Recompute fairness on
that roster, not on the separate D5 workload. The [scorer](../../src/compare/product/resilience/score.rs)
keeps both fractions for signed shifts and ranks them exactly before
displaying percentage points. Never pool original-unit differences with
multipliers. See the [hand-counted cases](../../src/compare/product/resilience/tests.rs)
and [report examples](../external/resilience-experiment.md#score-the-pairs).

1. Add a versioned `Case` in the [registry](../../src/compare/product/plan.rs)
   and a fixed Rust adapter like the [synthetic fixture](../../src/compare/product/synthetic.rs).
   For each allowed suite declare the owner, task, input hashes, ordered
   IDs, expected rows and audit coverage before collecting anything. Pin
   fixture bytes, schedules, instructions and link settings, not just names.
   Keep both profiles for PR and add `dual` for nightly. Mark unsupported
   and not-due work explicitly. Never schedule protected or human trials here.
2. Register each metric's definition, unit, direction, population, window,
   exclusions, cohort and arm. Declare a useful effect before observing
   a candidate. Leave references and limits absent until separately reviewed.
   Keep the old registration for reading old evidence. Updating the same ID
   is not a way to accept incompatible inputs.
3. Return one [sanitized observation](../../src/compare/product/report.rs)
   per scheduled seed or trial, including failures. Count all eligible
   attempts. Reconcile every audit against independent counts; include
   both live and durable budget violations and any supported safety rules.
   Never emit a key, address, personal detail or raw observer log.
4. Exercise [validation and rollback](../../src/compare/product/tests.rs)
   and the [CLI controls](../../tests/sim_cli_e2e/smoke_and_compare.rs).
   PR and nightly callers must name the reviewed case and suite,
   preserve the separate Stage 2 result and check every due command's exit
   code. Demonstrate headroom in the same 120-second PR budget before
   adding a PR invocation. Do not register a new workflow here.

The [comparison](../../src/compare/product/analysis.rs) checks series
identity before applying `paired_raw_statistics`. Use 10,000 deterministic
resamples. A claim requires at least 20 seed pairs, a useful effect, an
interval excluding zero and matching two-sided Wilcoxon `p < 0.05`.
Trial IDs and replays never increase the seed count.

## Follow a metric across milestones

[`milestone`](../../src/milestone/mod.rs) defines series identity.
[`record`](../../src/milestone/record.rs) captures the active thresholds
and compatible deltas. [`history`](../../src/milestone/history.rs) starts a
new series when units, formulas, amendments, re-baseline IDs, or provenance
change. See the [ledger tests](../../tests/milestone_history_e2e.rs).
