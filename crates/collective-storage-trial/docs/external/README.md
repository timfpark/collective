# Running the storage trial harness

From the workspace root:

```sh
cargo run --locked -p collective-storage-trial -- schedule
cargo run --locked -p collective-storage-trial -- self-test blog 1
cargo run --locked -p collective-storage-trial -- analyze < measurements.json
```

- `schedule` lists the 30 seed and engine orders to use for each dataset
  and cache state. Pair each protected run with a disposable diagnostic
  control. Never use account files or draft objects.
- `self-test <blog|small|media> <1..30>` checks the four phases against
  memory. It does not measure cold caches, disk safety or protection.
- `analyze` reads a version 1 [evidence document](../../src/report.rs)
  on stdin. It writes one sorted-key `non_simulated_report` on stdout,
  not a simulated scorecard or a release decision. Only supply the
  declared public metadata, synthetic input hashes and failure codes.
  Invalid input is an error. A valid comparison can find **no winner**.

## Measure one scheduled block

```sh
cargo build --release --locked -p collective-storage-trial
target/release/collective-storage-trial run 1 blog 1 import warm
```

`run <machine> <case> <seed> <phase> <cache>` measures all three candidates
in the seed's scheduled order. Use a positive public machine number, case
`blog`, `small` or `media`, seed 1 through 30 and phase `import`, `read`,
`edit` or `release_gc`. Each candidate gets two fresh private directories
under the system temporary directory, one per arm. Use a local ext4
volume on Linux or APFS on macOS. Neither a store path nor a key is an
input. The supervisor removes both arms on exit, error or handled signal.
Forced termination or power loss can prevent cleanup.

- `warm` replays the starting state, then reads it once outside the timer
  in the measurement process. An empty import has nothing to prime.
- `cold --cold-cache-cmd linux-drop-caches` or
  `cold --cold-cache-cmd macos-purge` requests **system-wide** eviction.
  Use only on a dedicated test machine with the necessary permissions.
  The harness does not elevate privileges. A custom hook can replace the
  preset: use a public executable name on `PATH`, not a path, shell
  expression, argument list or secret. Its name goes in the report.
- Cold runs close the prepared store, sync, evict, then require separate
  block reads for a hot directory lookup and file on the same volume,
  followed by a cached repeat. Only then can a fresh worker measure.
  A successful helper alone is insufficient. Missing permissions, a
  failed command or inconclusive counters fail the run.

The command emits a companion report and exits nonzero on a failed arm.
Keep failures. One block cannot select a winner. Use the `evidence`
field to assemble the matched series for `analyze`. Supply the separate
safety assessments only when available. The exact public arguments follow
the executable name, without a local build path. OS versions are kernel
releases; `ssd_bytes` is the test volume's capacity, not a determination
of drive type. Confirm the reference hardware independently.

## Measurements and verdicts

The document has `schema_version: 1`, a `build` and `machines`. Give each
machine a distinct number, its `host` details, the separate `safety`
assessments and a `series` for each scheduled condition and candidate.
Each series contains 30 `pairs`. Each pair identifies a seed and synthetic
input hash and supplies both `protected` and `diagnostic_control`
[observations](../../src/telemetry.rs). Record failures even when no
measurement finished. Use nanoseconds for times, 512-byte blocks for
disk allocation and `null` for unavailable device counters.

`peak_disk_blocks` splits the peak total by use. The independent maxima
in `peak_auxiliary_bytes` need not coincide. Cache usage charges the full
configured 32 MiB. Linux reports process storage bytes; macOS reports
`null`. Sync totals time explicit file and directory calls and redb
barriers. SQLite commit, checkpoint and vacuum calls are **proxies**, not
counts of internal `fsync` calls. Actual device barriers require a separate
OS trace for [#340](https://github.com/timfpark/collective/issues/340).

`analysis.summaries` reports the middle half, median, p95 and worst seed
for complete series only. Overhead is protected minus control. Within
each machine, `decisions` compares protected runs pairwise. Positive
primary reductions mean faster saves; positive cost changes mean more
expense. A missing device-write counter prevents a speed verdict, not a
feasibility finding for the sole safe candidate.

See [the trial rules](../../../../docs/adrs/0025-local-storage-and-crash-consistency.md#matched-disk-trials)
for verification and human review requirements. Fault injection,
power-loss tests and cold-image scanning are separate work.
