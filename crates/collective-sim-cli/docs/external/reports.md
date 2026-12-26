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
