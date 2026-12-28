# Trial implementation

- [Schedule](../../src/schedule.rs) fixes the matched blocks. The
  [workload](../../src/workload.rs) owns the expected graph and answers,
  independent of the [engine](../../src/engine.rs).
- [Runner](../../src/runner.rs) separates starting-state replay and warm
  priming from measurement. Reopening a store is not cold-cache evidence.
  [Telemetry](../../src/telemetry.rs) defines resource charges and limits.
- [Supervisor](../../src/trial/mod.rs) owns disposable directories and
  signal cleanup. Only the measurement worker reads the temporary item
  from an anonymous pipe. [Cold probes](../../src/trial/cache.rs) use a
  sibling directory, not the measured objects. Never bypass mount checks.
- [Disk engines](../../src/engine/disk/mod.rs) share staging and accounting.
  [Database barriers](../../src/engine/disk/database.rs) check SQLite
  pragmas or observe both immediate redb syncs. In the split layout,
  [files and directory](../../src/engine/disk/directory.rs) sync before
  publication. Unlink only after committing the deletion.
- [Protection](../../src/engine/disk/protection.rs) uses a checkpoint per
  buffer and a sealed index of page proofs authenticated with the catalog.
  A synthetic digest is not a draft CID. Recheck the exact row on access.
- [Disk counters](../../src/telemetry/disk.rs) sample allocated blocks
  around publication, checkpoint, compaction and close. Use `rustix` for
  filesystem calls and the existing safe `nix` binding for `getrusage`,
  not exposed by `rustix` 1.1. [Build and host](../../src/trial/environment.rs)
  metadata exclude hostnames, paths and unrestricted command text.
- [Analysis](../../src/analysis.rs) checks eligibility before comparing
  protected runs. Keep [paired statistics](../../src/stats.rs) in seed
  order and [report inputs](../../src/report.rs) free of paths and secrets.
  Extend the public command allowlist alongside future trial commands;
  do not capture arbitrary process arguments.

Keep the memory double and controls out of the candidate list. The
[bounded cycles](../../src/engine/disk/tests.rs) and
[process checks](../../tests/disk.rs) do not replace the separate
[release evidence](../../../../docs/adrs/0026-local-store-protection.md#evidence-required-before-release).
