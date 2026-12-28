# Where did check time go?

Run [`./tools/check`](../tools/check) as usual. It prints a short summary
on standard error and the name of a local `target/dx/<run>.json` file.
Inspect all local runs offline, or replace the wildcard with just the
file name printed by the check:

```sh
node tools/dx target/dx/*.json
```

Timing is advisory. An unavailable measurement or report never replaces
the check's exit status. `COLLECTIVE_DX=0 ./tools/check` disables collection
and the summary, **not** any checks or the smoke budget. Keep the files on
your machine. Git ignores `target/`; delete old reports when no longer
needed. No service or Fabrica installation is involved.

## Read the phases

Times are elapsed milliseconds, not CPU time. **Do not add them up.**
`check.total` includes the other phases. The observer uses a monotonic
clock and forwards command output while the original shell script runs.

- Lint and support steps include the tool checks, Markdown, links, Node
  and spec tests, workspace policy, formatting and `no_std` compilation.
  The summary ranks the slowest Clippy passes. The file has every pass,
  with its strict or edge configuration, package and feature selection.
- `test.total` is one `cargo test --locked`, after Clippy. `test.build`
  comes from Cargo's outer test-profile `Finished` line. This is not a
  clean build. `test.execution` starts at the first test binary and ends
  at the first `Doc-tests` marker or at exit if there are no doctests.
  `test.doctests` covers that marker to exit. `test.first_to_exit` spans
  both intervals.
- `test.suite` ranks package and target by the test harness's own time.
  For example, `collective-sim-cli:sim_cli_e2e` is **inside** execution.
  `test.nested` is the visible dev-profile time for the parity filesystem
  test's `cargo build --locked -p collective-cli --bin collective`, not
  part of the outer test build.
- `smoke.compare` uses the [existing 120-second timer](../tools/run-within-budget)
  around smoke and comparison together. `history.check` is separate.

Only `ok` observations on successful checks are candidates for comparison.
Failed runs keep their elapsed time **for diagnosis only**. Look at
`outcome` for the exit code or signal, failure class and failed suites and
tests. A missing or ambiguous marker is a gap, not a zero-duration step.

## Reuse a record

The [reader](../tools/dx/index.js) accepts `collective.dx` version 1.
Pass several files to `node tools/dx` for one summary per invocation.
Identical observations count once. Conflicting values for the same
repository, source, run, job, attempt, invocation, metric and scope are
errors. The module exports `read`, `validate`, `deduplicate` and `render`.
Pass expected provenance, such as `{ revision, job }`, as the second
argument to `read` or `validate` when importing a known job.

Each file is at most 256 KiB with at most 512 observations. See the
[field definitions](../tools/dx/index.js) for the closed sets of fields.
Values use `ms`, `bytes` or `count`; a ratio adds `total`. Unavailable
observations carry a status and reason instead. Context includes the
revision at launch, tool versions, lockfile digest and observed cache
state. Unknown or absent context is not evidence of a clean build.
Records omit logs, credentials and machine paths. Test titles that
cannot be stored as bounded identifiers get stable digests instead.

## Verify collection cost outside review

From the repository root:

```sh
node tools/dx/overhead.js replay
```

This runs one full check, capturing both output streams and phase markers
in memory only. It replays that stream at the original wall-clock offsets
in 20 pairs, alternating which arm goes first. Independent pairs start
one second apart. Each timed arm starts one observer and includes pipe
forwarding, parsing, validation, writing and rendering. The other writes
directly to the same output sinks. The tool verifies the replayed records
and removes them. It fails if the nearest-rank 95th percentile of added
time exceeds **either 1% or 2 seconds**.

Before rollout, confirm on a quiet, dedicated runner at a fixed revision
with warm caches. `node tools/dx/overhead.js live` runs 20 sequential
pairs of `COLLECTIVE_DX=0 ./tools/check` and default `./tools/check`,
alternating order. This runs the real checks **40 times**. Shared-host
load can hide the cost of observation. Neither experiment runs as part
of the ordinary check. See [ADR 0024](./adrs/0024-engineering-health.md).
