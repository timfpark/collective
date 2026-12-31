# Recording scorecard milestones

Use the [milestone workflow](../../../../scorecard/records/README.md) for a
stage promotion, accepted ADR, or standalone re-baseline, not routine PRs.

## `record`

Supply `--id`, `--title`, `--suite` (`smoke`, `full`, or `holdout`),
`--baseline`, `--thresholds`, and `--out`. Match the suite to the baseline
and the ordered ID to the output filename stem. The
[canonical JSON snapshot](../../src/milestone/schema.rs) records safety and
metric outcomes, including failures. Use `compare` for the CI pass/fail gate.

- `--previous` accepts a prior milestone (difference of medians) or raw
  baseline (paired deltas with confidence intervals). Incompatible series
  report `not_comparable`.
- `--adr`, `--pr`, and `--notes` add context. See
  [`record_milestone`](../../src/milestone/record.rs) for formula and series
  overrides via `--definition-override`, `--amendment`, and `--rebaseline-id`.

## `history`

`cargo run --locked -p collective-sim-cli -- history` regenerates
[`scorecard/HISTORY.md`](../../../../scorecard/HISTORY.md) from
`scorecard/records` and `scorecard/thresholds.json`. Override paths with
`--out`, `--records-dir`, and `--thresholds`. Add `--check` to
[verify byte-for-byte agreement](../../src/milestone/history.rs) without writing.
