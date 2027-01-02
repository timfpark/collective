# Reading and comparing scorecards

From the repository root, run the PR suite and compare it with the locked
[smoke baseline](../../../../scorecard/baselines/README.md):

```sh
cargo run --locked -p collective-sim-cli -- smoke \
  --output "$TMPDIR/candidate.json"
cargo run --locked -p collective-sim-cli -- compare \
  --baseline scorecard/baselines/smoke.json \
  --candidate "$TMPDIR/candidate.json" \
  --thresholds scorecard/thresholds.json \
  --json-out "$TMPDIR/comparison.json"
```

Both files are canonical sorted-key UTF-8 JSON (`schema_version: 1`).
Keep PR outputs temporary. The [scorecard guide](../../../../scorecard/README.md)
lists the matching baselines and thresholds for each suite.

## Scorecard (`--output`)

- `provenance` identifies the simulator version, suite, SHA-256 input hashes,
  seed set, and ordered `seeds`. Match raw per-seed arrays to this order,
  not to the sorted keys of `trace_fingerprints`.
- Each [`scenarios` entry](../../src/scorecard/mod.rs) groups results by
  profile. Read `dimensions`, `safety_invariants`, and `trace_fingerprints`
  separately. [Suite reports](../../src/scorecard/suite_report.rs) include
  `safety_invariants.duplicate_seed_trace_check`.
- Active metrics pair raw integers with `median`, `p25`, `p75`, and `worst`.
  Preserve integer precision, including `u128` byte-nanosecond pairs.
  A `null` measurement is not zero or a `not_yet_active` dimension.

## Comparison (`--json-out`)

`compare` requires `--baseline`, `--candidate`, and `--thresholds`. It prints
Markdown to stdout. `--markdown-out` saves that text; `--json-out` saves the
[comparison JSON](../../src/compare/render.rs). Inspect `passed` for the
overall result and `invariant_checks` and `metric_rows` for each profile.

Any accepted corrupt object, live or durable budget violation, evicted pin,
failed replay, or metric floor breach fails the comparison. Statistical
classifications alone do not.

Use the same scenarios, profiles, and ordered seeds as the baseline.
`--allow-rebaseline-audit` permits provenance drift only for explicit audits;
it does not waive [coverage or floor checks](../../src/compare/engine.rs).

## PR product evidence

Use [`./tools/check`](../../../../tools/check) for the
[complete PR gate](../../../../scorecard/README.md#pr-safeguards).
Its `product-evidence check-pr --walkthrough-dir <dir>` step reads the
current tests' `public-preview-v1` visits and collects `access-revocation-v1`
and `fairness-v1` with the fixed `pr_smoke` plans. It validates the
canonical reports in memory. It accepts no suite, case or seed override.
The scoped-session audit runs in the tests, not in this command.

Read row counts per case and environment. `n` counts seeds, not replays.
`unmeasurable` means no denominator, `unsupported` means no producer and
`not_scheduled` includes human trials. None is a measured zero. Missing or
failed visits and invalid or unsafe evidence exit nonzero even on advisory
rows. This summary makes no performance comparison or Stage 2 verdict.

## Opt-in product evidence

`product-evidence` uses the separate [ADR 0034](../../../../docs/adrs/0034-qualifying-scorecard-dimensions.md)
format. [Run the installed preview](../../../../scenarios/walkthrough/README.md#run-the-installed-preview)
for real loopback checks on Linux or macOS. To recheck its output on
the same platform without running the visits again:

```sh
cargo run --offline --locked -q -p collective-sim-cli -- \
  product-evidence validate --suite pr_smoke --case public-preview-v1 \
  --candidate "$dir/visit.json"
```

`public-preview-v1` runs one trial per task for either suite label.
Each `walkthrough` observation records isolated accounts, the executable
and task hashes, observed actions, verification and peer counts. Compare
only like environments. Changes are descriptive, not paired seed results.
There is no `--control`, human trial or clean-machine qualification.

For [two collections](../../../../scenarios/walkthrough/README.md#compare-two-collections)
use `--case two-collections-v1` for both collection and validation.
This is a **new series**, not a change to the Day 1 control. Compare
`navigation_steps` and `navigation_recovery_steps` only within the same
owner mode and platform. `walkthrough.commands` holds the observed
actions, per-source requests, checked roots, output lengths and hashes,
refusals and visible sharing state. `walkthrough.navigation` groups
actions and identifies wrong-root attempts, failures and recovery.
Human comprehension is `null`; scripted completion is not a trial.

`product-evidence trials --template <task>` prints a blank facilitator
form. `trials --input <json>` checks one form offline and prints a
sorted-key `human_trial_summary`, **not** a scheduled `product_evidence`
report. See the [rubric and synthetic example](../../../../scenarios/walkthrough/trials.md).
For Day 1 and [navigation](../../../../scenarios/walkthrough/trials.md#two-collections),
match `protocol.task`, `walkthrough_manifest_sha256` and
`guide_sha256` to the preview's `provenance.context.task` and
`input_sha256` entries `walkthrough_manifest` and `instructions`.
Match the platform and tested executable to `walkthrough`, not the
collector's build hash. Never substitute `ci_scripted_duration_ms`.

The **synthetic example** below is not a measurement of Collective.
Run it from the repository root with unused output paths:

```sh
dir=$(mktemp -d "$TMPDIR/product-evidence.XXXXXX")
cargo run --locked -q -p collective-sim-cli -- product-evidence collect \
  --suite nightly --case synthetic-v1 --control --output "$dir/before.json"
cargo run --locked -q -p collective-sim-cli -- product-evidence collect \
  --suite nightly --case synthetic-v1 --output "$dir/after.json"
cargo run --locked -q -p collective-sim-cli -- product-evidence validate \
  --suite nightly --case synthetic-v1 --candidate "$dir/after.json"
cargo run --locked -q -p collective-sim-cli -- product-evidence compare \
  --suite nightly --case synthetic-v1 --baseline "$dir/before.json" \
  --candidate "$dir/after.json" --json-out "$dir/diff.json"
```

`collect` replays each simulated seed and writes sorted-key JSON
(`report_kind: "product_evidence"`, `schema_version: 1`). `validate` and
`compare` only read reports. Both check the complete registered plan
and recompute totals and summaries. The build and replay hashes check
consistency, not authorship. Keep these files temporary and **outside**
the ordinary `compare`, `record` and `history` inputs.

- `nightly` uses 20 public tuning seeds. Completion improves on `direct`,
  regresses on simulated `tor` and stays unchanged on `dual`. Bytes have
  no declared useful effect, hence no gain claim. `pr_smoke` uses five
  pairs on `direct` and `tor` and never declares a gain. Neither option
  schedules a workflow, runs Holdout or authorizes a human or machine test.
- Read the median, middle half and worst observation together. The
  difference of medians can differ from the median of paired changes.
  Only the latter has a paired 95% confidence interval. Rate changes
  use percentage points (`pp`).
- To see a workload change, collect a new candidate with `--case synthetic-v2`
  (40 items instead of 20). Compare with `--case synthetic-v2` and
  `--baseline-case synthetic-v1`. Expect `NEW SERIES`, not a delta.
  Editing a report to claim another workload fails validation.
- A measured zero has a value. An empty denominator, censored percentile,
  unsupported task or unscheduled trial has a reason instead. No comparison
  uses just the surviving pairs. Missing or failed runs, invalid evidence,
  safety failures and replay mismatches exit nonzero. An advisory regression
  does not. Always check the ordinary Stage 2 exit code separately.

See [registration and pairing](../internal/scoring.md#register-product-evidence)
before adding a producer.

For `fairness-v1`, [compare the upload burden](./fairness-experiment.md#score-fairness-by-cohort)
on different connections. Each seed has one sender bill per profile.
Utilization rates divide used by available capacity, not completed by
eligible hosts. A host that served nothing can still be eligible.

For `personal-web-v1`, [join file opens to the two-home replica timeline](./personal-web-experiment.md#verify-file-access-across-two-homes).
Compare verified answers, attempted requests and contributor load on the
same disks. A late repair never changes the deadline result.

For `resilience-v1`, [compare the same readers with and without interruptions](./resilience-experiment.md#score-the-pairs).
Each build supplies its own clean run. `product-evidence compare` pairs
the changes from clean across builds, not one build's clean reads with
another's interrupted reads.

For `membership-v1`, [compare a switch between two snapshots](./membership-experiment.md#compare-revisions)
at fixed population and arm. The separate SCM report compares arms on
the same build and includes fault costs, contention and stress stops.

## Simulated reader linkability

Can two simulated peers link a page request to an earlier visitor?
Collect and check the advisory Dimension 7 report from the repository root:

```sh
dir=$(mktemp -d "$TMPDIR/reader-privacy.XXXXXX")
cargo run --locked -q -p collective-sim-cli -- product-evidence collect \
  --case reader-privacy-v1 --suite pr_smoke --output "$dir/read.json"
cargo run --locked -q -p collective-sim-cli -- product-evidence validate \
  --case reader-privacy-v1 --suite pr_smoke --candidate "$dir/read.json"
```

`pr_smoke` pairs five seeds (`1000..=1004`) on direct and simulated Tor
broadband. Use `--suite nightly` in both commands for the 20 public Full
seeds (`10000..=10019`) and a separate `dual` result. On that profile
dual-capable fiber hosts contact ten destinations directly and ten over
simulated Tor. Neither command schedules a workflow or runs Holdout.

The [reference observer](../../../../docs/adrs/0012-threat-model-and-privacy-goals.md#2b-sampled-passive-observer-attribution-estimators)
samples one peer in each group of ten. Each listener first sees four
different visitors request one of two public pages. These reference
visits are outside the scored window. Try to match each later arrival
to one of those four visitors at the same listener, **not** to a person.
A matching direct address label or temporary Tor handle identifies a
visitor. Otherwise predict only a unique reference request for that page
within the last ten seconds of the listener's virtual clock.
A tie leaves all matching visitors possible. No match leaves all four.

Read `observations[].reader.evaluation` on each profile's main
`remote_read_traceability_rate` row. All rows use that same population:

- `offline_only`: 80 verified reads from retained data, zero requests.
  The separate offline row has `null` remote traceability, not 0%.
- `remote_requests`: 280 attempts, including 20 unavailable pages and
  20 deadlines before delivery. The observers see 26 requests. Count
  correct links against all 280 for remote traceability and all 360
  attempts for all-read traceability. Unseen reads and abstentions never
  earn credit. `sample.completed` on a rate counts correct links, not
  successful page deliveries.
- `session_separation`: compare handle reuse within a window, after a
  reset and after a collection switch. Only Tor rotates the visible
  handle here. After reset the reader repeats its page with probability
  31/32. The other collection has a different shared page.
- `observer_precision` divides correct links by predictions. The median
  anonymity set ranks candidate counts for **observed** requests,
  including abstentions. `anonymity_set_counts` lists sizes one to four.

Check `result.calibration` separately. The rule must make predictions and
get at most 5% wrong on five or 20 disjoint public seeds starting at 10100.
`reader.calibration` holds those counts, not more evaluation samples.
`summary.median_ci95` resamples whole evaluation seeds 10,000 times.
Even a narrow interval describes only this workload. Equal traffic,
stable direct labels, simulated circuits and page repetition are model
choices. There is no live traffic, address sharing, packet analysis or
cross-destination inference. This is **not an anonymity claim**. Keep
the [exhaustive safety checks](./reconnect-experiment.md#bounded-privacy-fixture)
and independent human review separate. Live calibration would require
separate authorization.

## Simulated holders and publishers

Can two sampled peers link services in unrelated collections to one
simulated machine? Can they match a new publication to its author's
serving identity? Run the two [ADR 0012 estimates](../../../../docs/adrs/0012-threat-model-and-privacy-goals.md#2b-sampled-passive-observer-attribution-estimators)
separately from reader privacy and the [exhaustive audits](./reconnect-experiment.md#bounded-privacy-fixture):

```sh
dir=$(mktemp -d "$TMPDIR/role-privacy.XXXXXX") && (
  set -e
  for study in holder-privacy-v1 publisher-privacy-v1; do
    cargo run --locked -q -p collective-sim-cli -- product-evidence collect \
      --case "$study" --suite pr_smoke --output "$dir/$study.json"
    cargo run --locked -q -p collective-sim-cli -- product-evidence validate \
      --case "$study" --suite pr_smoke --candidate "$dir/$study.json"
  done
)
```

`pr_smoke` uses five ordered seeds on `direct` and simulated `tor`.
Use `--suite nightly` in both commands for the 20 public Full seeds and
separate `dual` results. Each seed samples one peer in each group of ten.
Only those peers' own verified replies and incoming announcements inform
the estimates. No real people, traffic, live Tor, stem relay or Holdout.

**Holders.** On `tor`, compare a Tor-only public service with an admitted
private service. On `dual`, compare direct and Tor-only public services.
`direct` alone has one scope: **unsupported**, not a pass. Fourteen
machines serve both collections. Four others serve just one each. Of the
14 eligible unordered pairs, the sample sees both names of four. The
model links only unique matches across five response times, classified
as fast, medium or slow. A constant pattern is not enough.
A false link between different machines lowers `holder_link_precision`
but earns no credit in `cross_collection_holder_link_rate` (correct / 14).

**Publishers.** Each seed announces 40 new editions and 40 separate
membership changes. A page, root, commit and co-published access envelope
count **once**. A later envelope for the same commit is a new event.
Keep 20 declined announcements and 20 deadlines before delivery in the
80 events. A retry after a late acknowledgement adds traffic, not a vote.
Use the first arrival only. Match a direct address label to a verified
service, or on simulated Tor require one service that replied to that
listener in the preceding 1.5 seconds. On `dual` ten listeners use each
route. Divide correct guesses by all 80 for `publisher_origin_traceability_rate`,
by predictions for `publisher_attribution_precision` and by the six
observed events for `observed_pub_attribution_rate`.

On the main rate row, `result.population` totals evaluation counts only.
`coverage` is observed / eligible. `abstentions` includes unseen cases.
For holders, count eligible pairs not linked. `candidate_abstentions`
counts unlinked combinations of **observed** names, including those on
different machines. Inspect `observations[].holder`
or `observations[].publisher` for each seed's `activity`, `requests` and
population under `evaluation` and `calibration`.

Each profile must make predictions and get at most 5% wrong on disjoint
calibration seeds starting at 10200. `result.calibration.controls` shows
what happens with unrelated owners or withheld evidence. No eligible
pairs means a null rate. No guesses means null precision. Neither the
controls nor exact replays add samples. These advisory reports cannot
establish anonymity or replace independent human review.

## Retained access and revocation

Can a former reader see a correction? Can a helper read the files just by
keeping them? From the repository root, collect a temporary D6 report:

```sh
dir=$(mktemp -d "$TMPDIR/retained-access.XXXXXX")
cargo run --locked -q -p collective-sim-cli -- product-evidence collect \
  --case access-revocation-v1 --suite pr_smoke --output "$dir/access.json"
cargo run --locked -q -p collective-sim-cli -- product-evidence validate \
  --case access-revocation-v1 --suite pr_smoke --candidate "$dir/access.json"
```

The writer changes one of two pages and leaves one reader out of the
new access envelope (the grants for the encrypted commit). A blind helper
copies each edition and supplies a second copy to the reader. With all
the bytes retained, each role tries the first edition before the edit,
then both editions afterward. These checks must send **zero requests**.

| Role | First edition, including after the edit | Second edition |
| --- | --- | --- |
| Authorized and retained readers, separate grants | Both pages | Both pages |
| Revoked reader | Both pages | Unchanged page with the old grant only. No new grant, commit, root, changed branch or corrected page. |
| Subtree guest | Shared page only | Same shared page only |
| Blind helper | No encrypted content | No encrypted content |

This is [forward revocation](../../../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md),
not erasure. Inspect each observation's `access.probes` and
`access.attempts_by_role`. The rate counts **20 entitled attempts** per
seed, including failures. The 35 required denials do not raise it. A
missing or wrong result, lost access, key disclosure, accepted corrupt
object or accepted keyed reference to plaintext fails the command.

`access.costs.initial` and `update` separate the envelope, commit and
data bytes written. Bytes sent count raw replies across both copies.
`edit_bytes_*` includes the changed page, branch, root and new commit,
not the envelope. `peer_requests`, `request_bytes` and `response_bytes`
also include two uncached opens: four serial requests starting with the
commit capability, five starting with its envelope. Their difference is
`incremental_round_trips`, not elapsed time or a Stage 2 edit-cost unit.

`pr_smoke` uses three recipients and five seeds on direct and simulated
Tor links. For the [ADR 0008](../../../../docs/adrs/0008-scorecard-for-evaluating-changes.md#4-edit-cost)
example use `--suite nightly` in both commands and add `--release` after
`cargo run`. It writes 1,000 then 999 recipient slots, not 1,000 hosts.
The same representative roles run on 20 public seeds per profile,
including `dual`. Each replay uses four in-process hosts with 1 MiB of
storage each, at most seven objects per traversal and 100,000 simulator
steps. Neither label schedules a workflow or runs Holdout.

All inputs are generated. The audit checks literal key bytes, not
recipient anonymity. This tests existing draft operations, not production
cryptography or a private CLI. The latter stays `unsupported`. This is
not independent assurance or a substitute for Stage 2.
