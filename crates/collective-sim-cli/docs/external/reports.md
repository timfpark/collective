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
