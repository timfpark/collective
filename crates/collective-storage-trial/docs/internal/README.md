# Trial implementation

- [Schedule](../../src/schedule.rs) fixes the matched blocks. The
  [workload](../../src/workload.rs) owns the expected graph and answers,
  independent of the [engine](../../src/engine.rs).
- [Runner](../../src/runner.rs) separates starting-state replay and warm
  priming from measurement. Reopening a store is not cold-cache evidence.
  [Telemetry](../../src/telemetry.rs) defines resource charges and limits.
- [Supervisor](../../src/trial/mod.rs) owns disposable directories and
  signal cleanup. Only the measurement worker reads the temporary item
  from an anonymous pipe. On macOS, release all root handles across
  eviction. Match the reopened root to the trusted device and inode and
  re-anchor it before probing. Never bypass mount checks or remove a
  replacement directory.
- [Cold probes](../../src/trial/cache.rs) use one entry in a sibling
  directory, never the measured tree. Bracket only `symlink_metadata`
  and `read_exact`, separately. Keep re-anchoring, opening and logging
  outside both intervals. Use native read bytes on macOS and `ru_inblock`
  on Linux. See the [hardware checks](../external/README.md#repeat-the-six-macosapfs-checks-for-442).
- [Disk engines](../../src/engine/disk/mod.rs) share staging and accounting.
  [Database barriers](../../src/engine/disk/database.rs) check SQLite
  pragmas or open redb in its v3 format and observe both immediate syncs.
  In the split layout,
  [files and directory](../../src/engine/disk/directory.rs) sync before
  publication. Unlink only after committing the deletion.
- [Safety runner](../../src/engine/disk/safety/mod.rs) replays the
  [memory trace](../../src/engine/disk/safety/trace.rs) on isolated
  [images](../../src/engine/disk/image.rs). Authenticate only the last
  acknowledged revision or its single uncertain successor. Recheck all
  bytes before reclaiming known staging files. Repeat recovery.
- [I/O probes](../../src/engine/disk/probe.rs) bracket file operations and
  redb backend calls. The [SQLite proxy](../../src/engine/disk/safety/sqlite.rs)
  varies one fresh WAL before sync, then keeps it intact while varying
  checkpoint pages. No probes or forced spills during timing.
- [Owner workers](../../src/engine/disk/safety/process.rs) use private
  pipes for lock contention, file size limits and supervisor kills.
  [Space checks](../../src/engine/disk/safety/budget.rs) reserve measured
  growth and a recovery copy before staging. [Record mutations](../../src/engine/disk/safety/damage.rs)
  must fail without updating proofs. The [scanner](../../src/engine/disk/safety/scan.rs)
  gets fingerprints, not a key or a database connection.
- [Protection](../../src/engine/disk/protection.rs) uses a checkpoint per
  buffer and a sealed index of page proofs authenticated with the catalog.
  A synthetic digest is not a draft CID. Recheck the exact row on access.
- [Disk counters](../../src/telemetry/disk.rs) sample allocated blocks
  around publication, checkpoint, compaction and close. Use `rustix` for
  filesystem calls, the existing safe `nix` binding for `getrusage`, not
  exposed by `rustix` 1.1, and the [macOS I/O bridge](../../src/telemetry/macos_io.rs)
  (`proc_pid_rusage` via `swift-bridge`) for per-process APFS read/write bytes.
  [Build and host](../../src/trial/environment.rs)
  metadata exclude hostnames, paths and unrestricted command text.
- [Analysis](../../src/analysis.rs) checks eligibility before comparing
  protected runs. [Safety screening](../../src/report/safety.rs) checks
  publication order and preserves individual failures on import.
  Keep [paired statistics](../../src/stats.rs) in seed
  order and [report inputs](../../src/report.rs) free of paths and secrets.
  Extend the public command allowlist alongside future trial commands;
  do not capture arbitrary process arguments.

Keep the memory double and controls out of the candidate list. The
[bounded cycles](../../src/engine/disk/tests.rs) and
[process checks](../../tests/disk.rs) do not replace the separate
[release evidence](../../../../docs/adrs/0026-local-store-protection.md#evidence-required-before-release).
