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

For `membership-v1`, [compare a switch between two snapshots](./membership-experiment.md#compare-revisions)
at fixed population and arm. The separate SCM report compares arms on
the same build and includes fault costs, contention and stress stops.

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
