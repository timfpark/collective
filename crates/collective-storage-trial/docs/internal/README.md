# Trial implementation

- [Schedule](../../src/schedule.rs) fixes the matched blocks. The
  [workload](../../src/workload.rs) owns the expected graph and answers,
  independent of the [engine](../../src/engine.rs).
- [Runner](../../src/runner.rs) separates starting-state replay and warm
  priming from measurement. Reopening a store is not cold-cache evidence.
  [Telemetry](../../src/telemetry.rs) defines resource charges and limits.
- [Analysis](../../src/analysis.rs) checks eligibility before comparing
  protected runs. Keep [paired statistics](../../src/stats.rs) in seed
  order and [report inputs](../../src/report.rs) free of paths and secrets.
  Extend the public command allowlist alongside future trial commands;
  do not capture arbitrary process arguments.

Keep the memory double out of the candidate list. The harness tests
logical barriers, not physical persistence or
[account protection](../../../../docs/adrs/0026-local-store-protection.md).
