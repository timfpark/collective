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
  clean build. Tests inherit the [dev profile](../Cargo.toml), which
  optimizes `sha2` 0.10 for object IDs and simulation traces while keeping
  workspace code unoptimized. `test.execution` starts at the first test
  binary and ends at the first `Doc-tests` marker or at exit if there
  are no doctests.
  `test.doctests` covers that marker to exit. `test.first_to_exit` spans
  both intervals.
- `test.suite` ranks package and target by the test harness's own time.
  For example, `collective-sim-cli:sim_cli_e2e` is **inside** execution.
  `collective-cli:walkthrough` includes the six installed visits and
  their capture, not just the first page. It is not a second test pass.
  `test.nested` is the visible dev-profile time for the parity filesystem
  test's `cargo build --locked -p collective-cli --bin collective`, not
  part of the outer test build.
- `smoke.compare` uses the [existing 120-second timer](../tools/run-within-budget)
  around the [PR safeguards](../scorecard/README.md#pr-safeguards), Smoke
  and comparison together. Recipe 3 adds the safeguards, so comparisons
  start a new window. Like recipe 2, Smoke uses up to eight available CPUs
  for independent single-threaded simulations. `history.check` is separate.

To see the walkthrough even when it is not among the slowest suites,
substitute the file printed by `./tools/check` for `target/dx/RUN.json`:

```sh
node -e 'const { samples } = require("./tools/dx").read(process.argv[1]);
const phases = ["check.total", "smoke.compare", "test.total", "test.node",
  "history.check"];
const suites = ["collective-cli:walkthrough", "collective-sim-cli:main",
  "collective-sim-cli:sim_cli_e2e"];
console.table(samples.filter(s => phases.includes(s.metric) ||
  (s.metric === "test.suite" && suites.includes(s.scope))))' target/dx/RUN.json
```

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

## Read a CI check

The [Linux job](../.github/workflows/ci.yml) runs the same check once.
Only successful pushes to `main` populate the compiled dependency cache.
The key covers the runner OS and architecture, Rust toolchain, dev
container, registry configuration, manifests and lockfile. Each container
starts with a fresh Cargo home at the same path and uses the
[Microsoft crates.io proxy](../.github/cargo-proxy.toml).

The cache excludes `collective-*` workspace builds, incremental state and
timing records. A miss runs the full check from scratch. On a hit,
`details.txt` includes the key and `environment.target_origin` is `restored`
when the check sees the build directory. Restored and cold runs have
separate timing windows. Cache transfer time belongs to the job, not the
check or container setup. The Actions summary separates these elapsed times:

- `ci.queue` is job creation to runner start, not the time waiting for
  review. Missing Actions metadata leaves a gap.
- `ci.setup` is the start of the dev-container step to entry into the
  check. The runner and container must share a monotonic clock. Otherwise
  use `ci.devcontainer`, the combined step including setup and check.
  Neither includes checkout or job teardown.
- `check.total` and its phases come from the check itself. `ci.job`
  includes checkout and teardown, so it is pending during the job.

Download `dx-check-<run>-<attempt>` (90 days) and run
`node tools/dx check.json` to reproduce the summary offline. The
`dx-details-<run>-<attempt>` artifact (14 days) lists every observation,
not just the slowest suites. Treat downloaded files as data, never code.
The job saves both files before publishing the first summary. A summary,
history or upload failure produces a warning, not a second check or a
replacement for the original result.

After completion, use the numeric job ID in the summary to retrieve
Actions' final timestamps. From a trusted checkout with the downloaded
file, run the following, substituting the job ID:

```sh
gh api repos/timfpark/collective/actions/jobs/JOB_ID > job.json
node tools/dx/ci.js finish check.json job.json > completed.json
node tools/dx completed.json
```

Use the completed record **instead of** the live one. The
[reader](../tools/dx/ci.js) checks the repository, run, job, attempt and
revision. For pull requests, Actions reports the head commit; the
record also identifies the tested merge and base. Keep run data out of Git.

For CI, `environment.image` fingerprints the [Dockerfile](../.devcontainer/Dockerfile)
including its pinned base digest and the [container configuration](../.devcontainer/devcontainer.json).
It does not use the runner's locally built image ID. Update the tag and
digest together when refreshing the base. A missing or unpinned recipe
leaves a `ci.image` gap instead of a comparable measurement.

An existing rerun can link to the preceding attempt of the same check.
The recipe, starting environment, inputs and tested revision must match.
`fetch` and `warmed_by` describe how far each attempt got, so a retry
can link even if only the second attempt reached Cargo or Clippy. No
automatic retry is added. `ci.first_failures` counts assertion failures by
test (by suite if no test is known). `ci.retry_pass` shows confirmed
passes over confirmed retries. `ci.not_retried` counts failures without
a confirmed retry as of that attempt. A setup failure is not a failed
assertion; a passing retry does not erase the first failure. Do not mix
retries, failed checks, missing conditions or gaps into the baseline of
20 comparable first runs on distinct `main` revisions.

## Import measurements by UTC date

To recover one day of checks, builds and coverage, or backfill a range
for just one source, run the [importer](../tools/dx/import.js) from a
trusted checkout. Use Node.js, `unzip` and a `GH_TOKEN` with read access
to Actions in `timfpark/collective`. No check or benchmark runs.

```sh
node tools/dx/import.js --start 2026-12-29 --end 2026-12-30 \
  --source all --out target/dx-day
node tools/dx/import.js --start 2026-12-01 --end 2027-01-01 \
  --source build --out target/dx-builds
```

`--start` is inclusive and `--end` is exclusive. Request 1 to 90 days
at a time. Choose `check`, `build`, `coverage` or `all`. The importer
pages through `main` runs, including jobs queued the day before the
range. Checks must be pushes. Scheduled builds and coverage trials can
skip an unchanged revision. A manual run qualifies only when it measured
the workflow's `main` commit. Neither diagnostics nor the rolling
`comparison.dx` window supplies extra observations.

Choose a **new** output directory. It contains two UTF-8 JSON Lines files:

- `records.jsonl` has one complete, validated `collective.dx` v1 document
  per line, ordered by measurement `time`. Use only `ok` samples. Optional
  gaps such as a pending `ci.job` stay in the original record.
- `gaps.jsonl` has only `day`, `source`, `status` and `run`. The status is
  `failed`, `partial`, `missing`, `skipped` (including retries) or `expired`.
  Use the measurement day when available, otherwise the run's creation
  day. A day without a run for that source has `missing` and `run: null`;
  otherwise `run` is the decimal Actions ID as a string. Never count a
  gap as zero.

A failed request, short page or invalid artifact stops the import with
a nonzero exit and publishes neither file. Keep the previous directory
until the new one is ready. Keep run data out of Git. To replay the
[mock Actions responses](../tools/tests/import.test.js) offline, run
`node --test tools/tests/import.test.js` without credentials.

## Compare UTC days offline

Run the [daily summarizer](../tools/dx/daily.js) on the two files from
the [importer](#import-measurements-by-utc-date). It needs only Node.js.
The importer verifies `main` membership; a v1 document alone cannot prove
which branch ran. To replay the synthetic example and compare every byte:

```sh
node tools/dx/daily.js --start 2026-12-29 --end 2026-12-31 \
  --records tools/tests/fixtures/daily/records.jsonl \
  --gaps tools/tests/fixtures/daily/gaps.jsonl |
  cmp - tools/tests/fixtures/daily/history.json
```

Omit the pipe and `cmp` to see the [history](../tools/tests/fixtures/daily/history.json).
Test execution took a median **7,250.5 ms** on December 29 and **7,900 ms**
on December 30. The runner and cache changed, so don't infer a slowdown.
December 30 has **no coverage measurement**, not 0% coverage. Daily
history neither combines phases nor replaces the
[20-run advisory comparison](#investigate-a-change).

Both inputs are UTF-8 JSON Lines, up to 256 KiB per line. An empty file
is valid; a blank line isn't. Order doesn't matter. The reader validates
both files, including lines outside the range, before emitting results.
It counts identical replays once and rejects conflicting v1 observations,
run provenance or gap reports. An Actions run ID is a positive decimal
string of up to 20 digits without leading zeros. A gap identifies a run
or, for `run: null`, a day and source. Don't supply the same run ID in
both files.

Choose UTC dates (`YYYY-MM-DD`) from `start` inclusive to `end` exclusive.
Use the measurement's `time`, not the commit or import time, and the
supplied `day` for a gap. Only successful first attempts from this
repository's Actions workflows qualify. Exclude PRs, retries, diagnostic
data, incomplete observations and unknown measurement conditions under
the [same rules as advisory comparisons](../tools/dx/trends.js).

### Daily history v1

Standard output is one compact UTF-8 JSON object followed by a newline.
Its fields are `schema` (`collective.dx.daily`), `version` (`1`), `start`,
`end`, `segments`, `revisions` and `gaps`. Publish only this projection,
not the input records, runner names, test titles or diagnostics.

- `segments` is an array ordered by `metric`, `scope`, then measurement
  time. Each entry has `source` (`check`, `build` or `coverage`), `metric`,
  `scope`, `unit`, `series`, `breaks` and chronological `points`.
  Start a new segment whenever conditions change, even within one day
  or on a return to earlier conditions. `breaks` lists the changed field
  names in sorted order, or `[]` for the first segment of that measure
  and scope. Don't join points across breaks or fill in missing days.
- `series` identifies comparable measurements across exports. It is the
  lowercase hexadecimal SHA-256 of the compact UTF-8 JSON array
  `[repo, "actions", invocation, metric, scope, unit, conditions]`.
  `conditions` is an object of the v1 `environment.field` and
  `recipe.field` values, keyed by those dotted names in ASCII order,
  excluding `environment.lockfile`. Neither revision nor date affects it.
- `revisions` maps each contributing run ID to its full commit hash.
  `gaps` uses the importer's four fields, sorted by day, source and
  numeric run ID (null first). Failed, partial, skipped or expired runs
  can coexist with valid points. A source with neither a point nor a
  gap that day gets `missing` with `run: null`.

**Durations** use `ms` and points `{day, count, median, runs}`. Within
each day and series take the earliest eligible observation per revision.
Order `runs` by time, breaking ties by increasing numeric run ID. `count`
is the number of revisions. The median is the middle elapsed time or
the mean of the two middle times, retaining half milliseconds. Keep
`check.total`, `test.total`, `test.build` and `test.execution` separate
at workspace scope. For [builds](#benchmark-a-revision), keep clean
`build.release` for `collective-cli` and `workspace` separate from each
primed `build.edit` (`collective-cli`, `collective-fs`, `collective-object`).

**Coverage** uses `count` and points `{day, run, hits, total, percent}`.
Take one [complete trial](../tools/dx/coverage/report.js) per day: the
latest measurement, then the largest numeric run ID on ties. Keep
`coverage.lines` and `coverage.regions` for the workspace and each
allowlisted production crate from that same trial. Use reported counts,
including the workspace counts, not sums across revisions or averages
of percentages. Round `100 * hits / total` to the nearest hundredth,
ties up. Never supply a missing denominator, infer child hits or trend
`coverage.changed_lines` across different diffs.

## Explore the daily dashboard

The [dashboard](../tools/dx/dashboard/index.js) turns one
[daily history](#daily-history-v1) into a single offline HTML file.
To try it without an Actions account or any downloads, run the
[synthetic preview](../tools/tests/dashboard/preview.js) from the root:

```sh
node tools/tests/dashboard/preview.js
```

Open <http://127.0.0.1:8080/collective/>. The preview serves only
examples on this computer. The run and revision links are illustrative.
Append `single/` for one day or `empty/` for a week without measurements.
Stop the preview with Ctrl-C.

- Choose **7 days**, **30 days**, **90 days** or **All history**. The
  preview ends on December 31, 2026, inclusive. The four views start on
  December 25, December 2, October 3 and September 23 respectively.
  Each window ends on the history's last UTC day, even if no one ran a
  check then. Short histories stop at their first day.
- Pick **Inspect day** or click a plot. **Compare with** subtracts the
  reference day from that day. By default each chart looks back to its
  previous comparable measurement in view. A hollow dot starts a new
  set of conditions. Try comparing December 31 with December 27: the
  check recipe and runner changed on December 28. Even returning to old
  conditions starts a new comparison window.
- Choose a crate under **Coverage scope** to see it beside the workspace.
  December 29 has no coverage. From December 30 to 31 workspace lines
  rose from 1,696/2,000 to 1,698/2,000, or **+0.10 percentage points**.
  These daily differences are not [regression decisions](#investigate-a-change)
  or the [product scorecard](../scorecard/README.md).
- Use Tab and Enter to open **Daily table** on Test execution. On
  December 31 expect **7.6505 s** from two revisions. Follow a run for
  diagnostics or its adjacent hash for the measured revision. Tab into
  the table and use the arrow keys to scroll, including on narrow screens.

**Last updated** is when the page was generated. **Last measured** is
the latest day with a qualifying point. A source is **stale** if it
trails the end of the history or the last complete UTC day when you
open the page. A skipped night can explain this. Gap counts include
unsuccessful runs on days with other valid measurements.

To generate a page yourself, substitute your own history for this
two-day fixture and open `target/dx-dashboard/index.html` in a browser:

```sh
mkdir -p target/dx-dashboard
node tools/dx/dashboard tools/tests/fixtures/daily/history.json \
  > target/dx-dashboard/index.html
```

Use a trusted checkout. The generator checks the v1 fields, counts,
run IDs and commit hashes before emitting HTML. It accepts up to 32 MiB
and 36,600 calendar days. The page needs JavaScript but no external
assets or credentials. Only following a source link contacts GitHub.
Keep generated reports out of Git. Nothing here collects or publishes data.

Run `node --test tools/tests/dashboard/dashboard.test.js` for the offline
tests. With the preview running, open
<http://127.0.0.1:8080/collective/checks.html> for the 320-pixel browser
checks. Both are optional and outside PR checks.

## Investigate a change

The Linux check and build benchmark append an advisory table to the
Actions summary. Follow **Investigate** to the run's diagnostics and open
the named file. Check the suite rankings for a slow test or the Cargo
timings for a slow build. Neither a warning nor missing history changes
the check result. No extra build, test, retry or PR job runs.

To reproduce the table exactly, unpack **one** `dx-check-<run>-<attempt>`,
`dx-build-<run>-<attempt>` or `dx-coverage-<run>-<attempt>` artifact into
an empty directory. Keep `comparison.dx` next to the JSON records:

```sh
node tools/dx --replay downloaded/
```

The [Actions reader](../tools/dx/history.js) uses read-only access to
find 20 successful first measurements among up to 100 `main` runs.
Quiet nights, missing artifacts and unknown conditions do not take
slots in the window. The reader verifies the workflow, branch, tested
revision, job and artifact. The compact
`comparison.dx` file holds the **inputs** to this run's comparison:
the prior windows, initial medians, drift intervals and diagnostic
artifact ID. A later run can reuse that window and fetch just the newer
records. A failed fetch leaves the current observations visible without
a comparison. No network or credentials are needed for replay.

For a new comparison, supply a candidate and records you have verified
are from `main`. The version 1 records alone do not identify a push
branch. Add `--main` only if the candidate is also a new `main` revision:

```sh
node tools/dx --compare candidate.json main/*/check.json
node tools/dx --compare coverage.json main/*/coverage.json
```

The [reader](../tools/dx/trends.js) takes the previous 20 distinct,
successful first measurements of each metric and scope. It separates
sources and workloads. A change in recipe, toolchain, runner, image,
cache policy or parallelism starts a new window. The revision and
lockfile may change. Default job and test thread settings match only
the same defaults and CPU count. A newly populated registry cache in
CI's empty Cargo home is evidence of downloads even when Cargo hides
its messages. Unknown inputs and incomplete runs do not count.

- A slowdown needs **both** 15% and 5 seconds over the median (0.5
  seconds for warm edits). One observation is **unconfirmed**. Binary
  size and dependency changes are costs, not speed verdicts.
- On `main`, compare consecutive, non-overlapping groups of five against
  the **initial** 20-run median. Two slow groups flag sustained drift.
  Look at the first affected revisions and the most expensive phases.
- For coverage, compare percentage points and denominators separately.
  Inspect exclusions, child profiles and the annotated changed-line
  misses. Different diffs do not form a changed-line baseline.

To investigate a spike **outside review**, collect two independent
repeats of the tested revision, each alongside a fresh measurement of
the base under the same conditions. Supply them in pairs:

```sh
node tools/dx --compare candidate.json main/*/check.json \
  --pair repeat1.json base1.json --pair repeat2.json base2.json
```

If the candidate doesn't record a base, add `--base` with its full
commit SHA. Two slow observations out of three confirm a slowdown.
If the paired base slows too, investigate the runner first. An Actions
retry is not an independent observation.

## Measure coverage separately

Use a clean checkout in a disposable Linux or macOS environment. The
[coverage trial](../.github/workflows/coverage.yml) uses stable Rust
1.100.0, its matching `llvm-tools-preview`, `cargo-llvm-cov` 0.9.4,
Node.js 24 and `markdownlint-cli2` 0.24.2. The simulator's tests need
the Markdown linter. Install the extra tools **only in that environment**,
not in the everyday development container. From the repository root:

```sh
rustup component add --toolchain 1.100.0 llvm-tools-preview
cargo install --locked cargo-llvm-cov --version 0.9.4
node tools/dx/coverage --base origin/main
```

The [runner](../tools/dx/coverage/index.js) tests `HEAD`. The optional
`--base` names the branch or commit to compare against (default
`origin/main`). It uses the common ancestor, never a substitute revision.
It runs `cargo fetch --locked`, then `cargo llvm-cov --locked --offline
--workspace --json` with default features, excluding isolated packages.
It removes the private build, raw profiles and export on exit. Only
`coverage.cost` measures the wait, including preparation. Don't compare
it with ordinary build or test times. On Linux, `--max-seconds 60`
exercises the short-budget path with GNU `timeout`.

Open `target/dx/<run>.json` with `node tools/dx`. The adjacent `<run>.txt`
also lists inactive platforms and features, missing maps and missed
changed lines by repository path and line number. Keep both local.

- `coverage.lines` and `coverage.regions` count distinct executable lines
  and source spans separately. A positive count in **any** binary is a
  hit. Workspace percentages use summed hits and totals, not an average
  of crate percentages.
- `coverage.changed_lines` counts only added or replaced production lines
  on the new side of the diff. No eligible lines means **not applicable**.
  A missing merge base or incomplete map means **unavailable**.
- [Scope](../tools/dx/coverage/scope.js) starts at each library or tool's
  `src/` entrypoint and follows active Rust modules, not the parity
  harness, tests, test fixtures, examples, benchmarks, generated
  sources, build scripts or dependencies. It skips inline test items too.
  Review this filter when introducing new ways to declare modules.
- The runner points `COLLECTIVE_BIN` at this build's debug CLI. It checks
  for a separate profile from each isolated CLI process and a hit in
  each command-line entrypoint (CLI and simulator). A missing required
  profile or hit, unexpected kill (including cleanup), nested CLI build
  or missing expected map makes affected totals **partial** and affected
  changed lines **unavailable**. Observed counts for incomplete runs are
  diagnostic only, not comparison samples.

**[Crash recovery](./adrs/0029-crash-recovery-coverage.md) is the sole
exception.** A test must explicitly kill a live child, wait for it and
verify `SIGKILL`. Only `<run>.txt` reports how many processes died this
way and notes the omitted counters. One test can kill several processes.
None can supply a required profile or entrypoint hit. All executable
lines and regions still count, so code reached only by those children
can appear uncovered even in an `ok` sample.

### Run the coverage trial in Actions

The trial runs separately from PR checks and uninstrumented benchmarks.
At 05:17 UTC it checks the last complete measurement of `main` from
this workflow. It skips an exact revision match. Otherwise that measured
revision supplies the diff base. A skipped job, partial result, failure,
timeout or run targeting another commit cannot advance the marker.
With no usable history it still measures production coverage and reports
changed lines as unavailable, not as a comparison against itself.

To force a measurement, dispatch **Coverage trial** on `main` with a
full commit SHA reachable from the repository. The optional `base` is
also a full commit SHA. For example, this base precedes a change to the
[CLI link parser](../crates/collective-cli/src/link.rs):

```sh
git fetch origin main
gh workflow run coverage.yml --ref main \
  -f revision="$(git rev-parse origin/main)" \
  -f base=919543c84d8ba2f557fdf29f48faf9b1a3f0568a
```

Dispatch always measures the requested checkout, even if already measured.
Omit `base` to report changed lines as unavailable. The job records the
tested revision and actual merge base separately from the workflow SHA.
It stops Cargo and its children at 17 minutes **from the job start**,
including setup, to leave time for incomplete results and uploads within
the 20-minute ceiling. The summary also reports elapsed runner time through
the uploads. A timeout is a failed, diagnostic-only run.

Download `dx-coverage-<run>-<attempt>` (90 days) for `coverage.json`
and [advisory replay](#investigate-a-change). Download
`dx-coverage-details-<run>-<attempt>` (14 days) for `<run>.txt`.
Before treating a trial as complete, verify numeric line and region hits
and totals for every production crate and the workspace, and check
`coverage.changed_lines` for the CLI edits. The text evidence identifies
excluded packages, mapped inline test lines omitted from the counts,
child-only entrypoint hits, confirmed crash deaths and missed locations.
Link the run, revisions, artifacts, counts and cost when reporting a trial.

## Benchmark a revision

To measure compilation without changing a working folder or warming its
build cache, run the [build benchmark](../tools/dx/benchmark/index.js)
from the repository root. It uses Git, Node.js and the pinned Rust
toolchain. The first fetch needs registry access unless already cached.

```sh
node tools/dx/benchmark
node tools/dx/benchmark --revision "$(git rev-parse HEAD~1)"
```

The default is the committed `HEAD`, not uncommitted edits. The runner
unpacks that commit into temporary storage. If `rustc` or Cargo doesn't
match the pinned version, the runner stops before fetching and reports
`wrong-toolchain` in `build.batch`. The record uses `null` for prerelease
or unrecognized versions and invalid host identifiers.

The runner times `cargo fetch --locked` separately and reports observed
downloads and registry packages already cached. All builds then run
offline with four jobs, compiler wrappers disabled and Cargo timing
reports enabled.

- Clean releases use separate empty output and intermediate directories
  for the shipping CLI and the default workspace. The CLI measurement
  also reports unpackaged bytes and distinct direct and transitive
  dependencies, excluding the CLI itself and development edges. Additional
  CLI features, if present, get separate shipping builds.
- Each warm edit starts with an independent incremental development build
  and a no-change rebuild. The second must be fresh. The runner appends a
  period to one compiled string in the CLI, filesystem or object library
  and times only the next build. A stale edit or failure to recompile the
  intended target invalidates the sample.

The command prints a `target/dx/build-<run>` directory. From the repository
root, substitute the run ID in `node tools/dx target/dx/build-<run>/records/*.json`
to replay the summary.
The `timings/` directory includes Cargo HTML reports for the primes and
freshness checks as well as the measured builds. Treat these files as
local diagnostics. The temporary sources and binaries are discarded.

The [scheduled workflow](../.github/workflows/build-benchmark.yml) uses
Ubuntu 24.04, a pinned Linux x86-64 Rust image and an empty Cargo home
configured for the [Microsoft crates.io proxy](../.github/cargo-proxy.toml).
Local results describe the local machine, not that reference environment.
The workflow skips
unchanged `main` after a successful measurement. To request a fresh run
even at the same revision, select **Build benchmark** in Actions and
enter a full commit SHA, or run:

```sh
gh workflow run build-benchmark.yml --ref main -f revision="$(git rev-parse HEAD)"
```

Choose a commit already on GitHub. The job has a 20-minute ceiling,
including setup and reporting. It stops builds at 17 minutes 30 seconds
from job start, leaving time to publish results. `build.cost` includes
setup, primes and collection; the Actions summary also reports elapsed
time through uploads. A timeout records incomplete and skipped work,
not faster builds. Locally, `--max-seconds 60` exercises a shorter budget.
Actions retains compact records for 90 days and timing reports for 14.
Neither this workflow nor coverage runs as part of pull request checks.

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
