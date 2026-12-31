# Running the storage trial harness

From the workspace root:

```sh
cargo run --locked -p collective-storage-trial -- schedule
cargo run --locked -p collective-storage-trial -- self-test blog 1
cargo run --locked -p collective-storage-trial -- safety 1 --self-test
cargo run --locked -p collective-storage-trial -- analyze < measurements.json
cargo run --locked -p collective-storage-trial -- analyze \
  --provisional-macos < measurements.json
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
  Pass `--provisional-macos` for an explicit single-platform macOS/APFS
  provisional analysis (`scope: "provisional_macos_apfs"`,
  [ADR 0030](../../../../docs/adrs/0030-provisional-macos-storage-trial-and-no-winner-stop.md)),
  which still requires complete safety trials, all 30 matched seeds
  across warm and cold states and `device_write_bytes`, while deferring
  Linux/ext4 and physical power-loss hardware checks to pre-release
  validation.

## Check safety before comparing speeds

```sh
cargo run --release --locked -p collective-storage-trial -- safety 1
```

`safety <machine>` runs all three protected layouts in fresh private
temporary directories on Linux/ext4 or macOS/APFS. Use the same positive
machine number and build as for timing. The shorter `--self-test` runs
the whole three-save history but samples cuts on the third save and
fewer process deaths. It always reports `complete: false`.

- Compare each restart with the memory trace, including the shared photo
  after releasing edition 1. Test damage, unavailable keys, exact space
  limits and two standalone processes trying to save from the same base.
- Inspect filenames and complete file contents without unlocking them.
  Capture the write-ahead log (WAL), free pages and transient files before
  cleanup. Check known matches in memory before each scan.
- Read `evidence.machines[].safety[].trials` for the injection boundary,
  ordered flush events, case counts and failure codes. Copy the `safety`
  array and corresponding public command into the matched machine's
  evidence for `analyze`. Keep failed reports. A failed check exits
  nonzero and disqualifies that candidate across machines.

SQLite uses a **virtual file system (VFS) proxy**: replay WAL frames and
checkpoint page images, limit file writes in a child and kill workers at
known boundaries. This does not intercept SQLite's internal sync calls.
Killing a process tests restart and lock release, not power loss.
`complete` covers the synthetic suite only. With
`hardware_power_loss_tested: false`, a passing trial cannot qualify a
winner without [separate evidence](../../../../docs/adrs/0025-local-storage-and-crash-consistency.md#vetoes-before-speed).
Host command forwarding and a real volume audit are not tested here.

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
It refuses to remove a replacement directory. Forced termination or power
loss can prevent cleanup.

- `warm` replays the starting state, then reads it once outside the timer
  in the measurement process. An empty import has nothing to prime.
- `cold --cold-cache-cmd linux-drop-caches` or
  `cold --cold-cache-cmd macos-purge` requests **system-wide** eviction.
  Use only on a dedicated test machine with the necessary permissions.
  The harness does not elevate privileges. A custom hook can replace the
  preset: use a public executable name on `PATH`, not a path, shell
  expression, argument list or secret. Its name goes in the report.
- Cold runs close the prepared store and check a separate directory on
  the same volume. A cached lookup and read must both require physical
  reads after eviction, then both be cached again. Only then can a fresh
  worker measure. Linux uses `ru_inblock` (input blocks) for this check.
  A successful helper alone is insufficient.

The command emits a companion report and exits nonzero on a failed arm.
Keep failures. One block cannot select a winner. Use the `evidence`
field to assemble the matched series for `analyze`. Supply the separate
safety assessments only when available. The exact public arguments follow
the executable name, without a local build path. OS versions are kernel
releases; `ssd_bytes` is the test volume's capacity, not a determination
of drive type. Confirm the reference hardware independently.

### Repeat the six macOS/APFS checks for #442

**Human run only, never in CI.** Use a dedicated macOS machine with a
local APFS temporary volume. Review the release build before running it
as administrator: `/usr/sbin/purge` affects the whole machine. From the
workspace root, run each seed-1 block once, retaining failures:

```sh
cargo build --release --locked -p collective-storage-trial &&
out=$(mktemp -d "$TMPDIR/collective-442.XXXXXX") &&
for dataset in blog small media; do
  for phase in read edit; do
    base="$out/$dataset-$phase"
    rc=0
    sudo target/release/collective-storage-trial run 1 "$dataset" 1 "$phase" \
      cold --cold-cache-cmd macos-purge >"$base.json" 2>"$base.trace" || rc=$?
    printf '%s %s: exit %d\n' "$dataset" "$phase" "$rc"
  done
done
```

For each candidate and arm (`protected=true` or `false`), read the
`cold-cache` lines in the stderr trace. Compare the **changes** in
`ri_diskio_bytesread` (process disk bytes read) for `directory` (one name
lookup) and `data` (a separate byte-checked 128 KiB read). `ru_inblock`
is for comparison only on macOS.

| Step | Required evidence |
| --- | --- |
| `hot_precheck` | `Count(0)` for both |
| Sync and eviction | `sync=returned eviction=Ok(true)` |
| `post_eviction` | A positive `Count` for each, independently |
| `hot_repeat` | `Count(0)` for both |

`Unavailable`, `Decreased` or `NotAttempted` cannot establish a hit or
miss. A failed step stops that arm. Report the build, OS, case, phase,
exit status, candidate, arm and failing step with the sanitized trace
and stdout report in [#442](https://github.com/timfpark/collective/issues/442).
If either miss is absent, **keep the result unverified**. Do not retry
until it passes or count file reads as directory evidence. If the lookup
stays cached, use the trace to evaluate a bounded multi-entry probe as
separate work. These hardware checks remain mandatory; synthetic tests
do not establish a cold cache.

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
configured 32 MiB. Linux reports process storage bytes from `/proc/self/io`;
macOS reports them from `proc_pid_rusage` (`RUSAGE_INFO_V2`). Sync totals time
explicit file and directory calls and redb barriers. SQLite commit, checkpoint
and vacuum calls are **proxies**, not counts of internal `fsync` calls. Actual
device barriers require a separate OS trace for
[#340](https://github.com/timfpark/collective/issues/340).

`analysis.summaries` reports the middle half, median, p95 and worst seed
for complete series only. Overhead is protected minus control. Within
each machine, `decisions` compares protected runs pairwise. Positive
primary reductions mean faster saves; positive cost changes mean more
expense. A missing device-write counter prevents a speed verdict, not a
feasibility finding for the sole safe candidate.

See [the trial rules](../../../../docs/adrs/0025-local-storage-and-crash-consistency.md#matched-disk-trials)
for verification and human review requirements.
