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

## Measurements and verdicts

The document has `schema_version: 1`, a `build` and `machines`. Give each
machine a distinct number, its `host` details, the separate `safety`
assessments and a `series` for each scheduled condition and candidate.
Each series contains 30 `pairs`. Each pair identifies a seed and synthetic
input hash and supplies both `protected` and `diagnostic_control`
[observations](../../src/telemetry.rs). Record failures even when no
measurement finished. Use nanoseconds for times, 512-byte blocks for
disk allocation and `null` for unavailable device counters.

`analysis.summaries` reports the middle half, median, p95 and worst seed
for complete series only. Overhead is protected minus control. Within
each machine, `decisions` compares protected runs pairwise. Positive
primary reductions mean faster saves; positive cost changes mean more
expense. A missing device-write counter prevents a speed verdict, not a
feasibility finding for the sole safe candidate.

See [the trial rules](../../../../docs/adrs/0025-local-storage-and-crash-consistency.md#matched-disk-trials)
for the cache reset, verification and human review requirements. The disk
engines and safety experiments are separate work.
