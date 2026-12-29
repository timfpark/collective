---
title: "Engineering health: developer feedback and test effectiveness"
description: How to tell what made a check slower and which changed behavior still needs a test.
author: Collective contributors
ms.date: 2026-12-28
ms.topic: reference
keywords:
  - adr
  - developer experience
  - build time
  - test coverage
estimated_reading_time: 14
subsystems:
  - Tooling
  - CI
  - Docs
---

## Decision summary

**Time the checks contributors already run. Keep extra builds and coverage
off the path to review.** Show where the time went and which behavior a
change leaves untested. Collect a baseline before warning about slowdowns.
Confirm them on comparable runs. A coverage percentage is a reason to
look at a test, not evidence that it checks the right thing.

**Keep crash-recovery tests in coverage.** Allow missing counters only
when the test confirms its deliberate `SIGKILL` of a live child. Count
all executable locations and credit only observed hits.

**Collective owns the measurements and the decisions.** A contributor
and continuous integration (CI) must be able to produce and interpret
the same report without Fabrica, the issue automation runner. Reuse its
timings where available. Make shared history optional.

**Scope.** [#310](https://github.com/timfpark/collective/issues/310)
sets advisory developer experience policy, not a ninth dimension of
[ADR 0008](./0008-scorecard-for-evaluating-changes.md). It changes no
existing check, timeout, workflow, tool installation, merge rule, product
baseline, threshold or scenario.

Status: Accepted; amended 2026-12-28 by
[ADR 0029](./0029-crash-recovery-coverage.md)

## Which wait got longer?

[ADR 0004](./0004-implementation-language-and-stored-formats.md) accepts
slower compilation in exchange for Rust's checks.
[ADR 0007](./0007-workspace-layout-and-dependency-rules.md) keeps heavy
integrations out of everyday builds. To tell whether that works, compare
building the `collective` command-line interface (CLI) with building the
default workspace. A slow new tool need not slow installation. An edit
in a shared library can slow both.

In [one successful run](https://github.com/timfpark/collective/actions/runs/52153104248)
the issue reports about 70 seconds to build tests and 142 seconds from
the first test binary through the last documentation test. The simulator
end-to-end suite took 93 seconds **inside** that window. Another suite
can [build the CLI during a test](../../crates/collective-parity/tests/filesystem/standalone.rs).
These are observations, not budgets. Faster compilation would address
only part of the wait.

Today [CI](../../.github/workflows/ci.yml) runs
[`./tools/check`](../../tools/check) in a development container on pushes
and pull requests (PRs). Its one 15-minute job includes container setup.
[Fabrica](../../.fabrica/config.yml) allows 300 seconds for its local check
and waits for CI before review. Even a separate, advisory PR job can
delay review. The **120-second** limit covers smoke **and** comparison
together, not the whole check. None of these limits is spare time for
measurement.

## Where the work belongs

Use repository commands, GitHub Actions summaries and downloadable run
files (artifacts) first. They work for manual PRs, expose the evidence
next to a failure and need no reporting service. The cost is short history
and maintaining a small reader here.

Fabrica already [times the local check](https://github.com/timfpark/fabrica/blob/1daed95df8db45c53b3ac3467d1992fdc2860ea7/crates/fabrica-agent/src/local_check.rs)
and tracks PR heads and retries. Its optional telemetry service offers
[command and CI baselines](https://github.com/timfpark/fabrica/blob/1daed95df8db45c53b3ac3467d1992fdc2860ea7/crates/fabrica-telemetry/src/baselines.rs).
It distinguishes check duration (`ci_check`) from time waiting for CI
(`ci_run`). A command name, machine description and cache label cannot
recover phases inside a shell script or tell whether a child process
contributed coverage. Collective configures no metrics sink.

A shared importer, comparisons by measurement conditions, dashboard and
alerts for the results below would require new work. Defer that coupling
until multiple repositories need it or artifact history proves inadequate.
Never teach Fabrica to parse Cargo output, Rust source or coverage maps.

### Responsibilities

Collective maintainers set policy; contributors and repository tools
apply it. The reporting described below is proposed, not installed.

| Task | Check phases, CI and retries | Builds, edits, size and dependencies | Coverage and changed lines | Fabrica, if used |
| --- | --- | --- | --- | --- |
| Define | Maintainers choose boundaries, cost and warning rules | Maintainers choose workloads and reference machine | Maintainers and crate owners agree on scope, risk and exclusions | Owns runner event semantics, not Collective targets |
| Schedule | Contributor locally; Actions on push and PR | Actions nightly or contributor on request | Same, independently of builds | Runs its normal gate; no extra probes |
| Collect | Collective reads command markers and Actions timestamps | Collective runs controlled Cargo commands | Collective merges profiles and maps the diff | Supplies existing command, wait, check and attempt evidence |
| Validate | Collective checks order, exits and retry identity | Collective checks inputs, cache and rebuilt units | Collective checks source scope, children and counts | Checks format and identity on import only |
| Retain | Actions keeps results and attempt links | Actions keeps results and timing reports | Actions keeps counts and annotated misses | Optional indexed copy with expiry |
| Compare | Collective reader matches phases and attempts | Same reader, per workload | Same reader, per scope and crate | May apply the same published rules to matching records |
| Present | Contributor's terminal and CI PR summary | CI benchmark summary linked by revision | CI coverage summary linked by revision | Optional trends and notifications linking back |
| Act | Author investigates tests; CI owner investigates queue and setup | Author and dependency owners explain or reduce cost | Author adds evidence; reviewer judges behavior | Operator repairs reporting, never waives checks |

## One ordinary check

Use elapsed milliseconds, not CPU time. Time commands from launch to exit
with a monotonic clock. Keep the normal order, default members, features,
parallelism and caches. Record the starting state and what earlier steps
warmed. A test build after Clippy is not a clean build. Leave downloads
in the observed wait and identify them when visible.

| Measure | Boundary and source on each invocation |
| --- | --- |
| CI queue, job and setup | Use Actions job creation to start, start to completion, and start of the dev-container step to entry into `tools/check`, respectively. Keep checkout and teardown separate. Without a same-clock entry marker, mark setup unknown and report the combined step. |
| Whole check | Launch to exit of `./tools/check` including tests, smoke and history. Use `time ./tools/check` locally or reuse the runner's duration for a managed invocation. Show runner CI wait separately, never as queue time. |
| Lint and support | Time `markdownlint-cli2`, `./tools/check-markdown-links`, Node tests, `./tools/check-workspace-deps`, `cargo fmt --all -- --check`, `cargo check --locked --no-default-features` and each `cargo clippy --locked --all-targets` pass with the script's actual packages, features and lint configuration. |
| Test build and total | Run `cargo test --locked` **once**. Record Cargo's outer `Finished` test-profile duration (preparation, compilation and linking) and the entire command wall time. Do not prewarm it with `--no-run`. |
| Execution and doctests | Measure first `Running` test binary to first `Doc-tests` marker, then that marker to exit, including compilation of documentation examples. Also show first binary to exit. With no documentation targets, execution ends at exit. |
| Slow suites and nested builds | Rank binaries by package and target using their test harness `finished in` times. Within `collective-parity`'s filesystem suite, label the child `cargo build --locked -p collective-cli --bin collective` by its own dev-profile time when visible. Keep it inside execution, not in the outer build. |
| Smoke and comparison | Expose the existing [budget timer](../../tools/run-within-budget) around both `cargo run --locked -q -p collective-sim-cli` invocations (`smoke`, then `compare`). Preserve its exit and budget. Time `history --check` separately. |

Do not add overlapping parent and child durations. Missing, ambiguous or
out-of-order markers mean an unavailable breakdown, not zero time. For
local diagnosis, `cargo test --locked --no-run --timings` isolates a
test build; `cargo test --locked -p collective-sim-cli --test sim_cli_e2e`
isolates the [slow binary](../../crates/collective-sim-cli/tests/sim_cli_e2e/main.rs).
Neither is a sample of the normal run.

**Reliability.** Count first failures by test and suite. Report passes
on the next unchanged retry divided by failures actually retried. Show
the number not retried. Require the same tested revision, test, inputs,
command and environment. Keep both attempts and the time spent.
A pass after a fix is not a flaky test. Separate compile, lint, setup or
infrastructure failures, timeouts, cancellations and unknown causes from
assertion failures. Use existing retries only. A recovered failure is a
lead for reproduction, not permission to ignore the first result.

**Cost limit.** No extra build, test pass, service call or job on the PR
path. Measure overhead before rollout on paired checks with and without
collection. At the 95th percentile allow at most 1% and at most 2 seconds
added wall time for collection, validation and summary together. If too
expensive, move detail out of the check, never shorten the tests.

## Measurements outside review

Once per night on changed `main`, or on request for a specific revision
(for example a dependency or high-risk parser change), run the following
in isolation. Use a separate schedule or local command, not another check
that review waits for. Start with one build batch and one coverage run,
at most 20 runner-minutes each per night including preparation and
reporting. Record actual cost. Stop or defer optional work at the cap;
report incomplete samples. This trades immediate attribution on every
PR for **zero extra required PR time**. Review runner-minutes against
confirmed findings and time saved. Move low-value runs to on-demand only.

### Which edits force a rebuild?

Use a disposable checkout, pinned [toolchain](../../rust-toolchain.toml),
fixed Linux x86-64 runner class and container image, native
`x86_64-unknown-linux-gnu` target and four build jobs. Time
`cargo fetch --locked` separately, recording registry cache hits or
downloads. Then build offline without a compiler cache. Append
`--offline -j 4 --timings` to each build below. Time launch through link
and exit in milliseconds. Keep each [Cargo timings](https://doc.rust-lang.org/cargo/reference/timings.html)
HTML report for slow dependencies, build scripts and units holding up
others. Parallel compiler times do not sum to wall time.

| Measure | Command and starting state |
| --- | --- |
| Clean shipping binary | `cargo build --locked --release -p collective-cli --bin collective` with empty target and intermediate directories, release incremental compilation off. |
| Clean default workspace | `cargo build --locked --release` from the root with **different empty directories**. This selects [default members](../../Cargo.toml), not every possible feature. |
| Isolated integrations | No such [CLI feature](../../crates/collective-cli/Cargo.toml) today. When present, repeat the shipping build with `--features <name>` in another empty directory per supported selection. Never mix these with defaults. |
| Warm edit, one sample per edit | Prime `cargo build --locked` in the incremental development profile. Verify a no-change rebuild is fresh. Apply one edit, then time the same command with those artifacts. Start each case from its own unedited prime. |
| Cheap diagnostics | After the shipping build, `wc -c` on the resulting `release/collective` gives bytes before packaging. From `cargo tree --locked --offline -p collective-cli -e normal,build` count distinct reachable package IDs, direct and transitive, excluding the root and development dependencies. No rebuild. |

For edit recipe 1, append a period to just one compiled string: the
[CLI](../../crates/collective-cli/src/main.rs) `Show this help` entry,
the [filesystem](../../crates/collective-fs/src/draft.rs) path byte-limit
error or the [object library](../../crates/collective-object/src/cid.rs)
lowercase hexadecimal error. Compare which dependents rebuild. Exclude
patching and priming from edit time. Discard the checkout. A stale patch
or no recompilation is an invalid sample, not an instant rebuild.

### What did the tests exercise?

Use [cargo-llvm-cov](https://github.com/taiki-e/cargo-llvm-cov) for the
first trial. Rust 1.100.0 supports [source instrumentation](https://doc.rust-lang.org/rustc/instrument-coverage.html)
on stable. The tool can run Cargo tests and export line and region maps
locally. Pin a compatible tool release and matching `llvm-tools-preview`
in the trial image, not the everyday toolchain. This assessment is based
on documented support, not a measured Collective result. Do not require
nightly Rust for branch or documentation-test coverage. Keep running
documentation tests in the ordinary check.

After fetching, run `cargo llvm-cov --locked --offline --workspace --json`
with fresh build and profile directories and default features. Today all
members are defaults; exclude future isolated packages from this run.
Keep instrumented durations in the cost report only. Extra counters and
recompilation change both the binary and its execution.

1. **Account for children.** Run the instrumented CLI and simulator.
   Use the [parity harness override](../../crates/collective-parity/docs/external/README.md#verified-filesystem-reads)
   to select the instrumented debug CLI from this build. The
   [CLI tests](../../crates/collective-cli/tests/cli.rs) and parity harness
   clear their environments. Pass only the necessary profiling destination
   through that isolation, using a private absolute path unique per run,
   binary and process (`%m-%p.profraw`). Wait for exits, merge profiles
   with the matching binaries and verify a line reached only in a child.
   Missing counters, unexpected kills (including cleanup) or an unverified
   nested build make the affected result partial. Under
   [ADR 0029](./0029-crash-recovery-coverage.md), a recovery test must
   explicitly kill a live child, wait for it and verify that `SIGKILL`
   caused its death. Exempt only that child's unflushed counters. It
   cannot satisfy a required harness or child-only hit. Report the number
   of such deaths and the omission only in `<run>.txt`, not in the
   version 1 JSON record.
2. **Count production code.** For each crate count executable lines and,
   separately, regions (source spans with their own counters). A hit
   means a positive merged count. Count each source location once even
   across binaries. Include first-party library and tool `src/` code.
   Keep the non-shipping parity harness outside the production total.
   Exclude test-only files, test fixtures and inline `#[cfg(test)]` code,
   benchmarks, examples, generated code, build scripts and dependencies.
   Review exclusions: filename filters alone cannot remove inline tests.
   List inactive platforms and features. Missing expected maps mean
   incomplete scope.
3. **Report hits and totals**, plus `100 * hits / total` for each measure
   by crate and for the workspace. Sum counts before division. Intersect
   new-side added or replaced lines from `git diff --find-renames -U0`
   between the PR merge base and tested revision with executable production
   lines. Show hits and missed locations. Exclude deletions and pure
   renames. No eligible lines means not applicable; a missing base or
   map means unavailable. Never substitute coverage of another revision.

## One result, multiple readers

Use a small language-neutral JSON document per invocation. This proposed
`collective.dx` version `1` is independent of Fabrica's event schema.

| Fields | Meaning |
| --- | --- |
| `schema`, `version`, `repo`, `revision`, `pr`, `head`, `base` | Tested commit, PR number, head and diff base where applicable. Distinguish a tested merge from its head. Use null for absent context. |
| `source`, `run`, `job`, `attempt`, `invocation`, `retry_of`, `time`, `evidence` | Origin, run and job IDs or local run ID, attempt and command identity, prior attempt if any, UTC timestamp and run-relative evidence reference. |
| `recipe`, `environment` | Versioned command or edit, collector version, Rust and Cargo versions, target, OS, runner class and CPU count, image digest, profile, members, features, build jobs, test threads, instrumentation and tool versions. Record lockfile digest, fetch state, target origin (empty, restored with cache key, or primed by which step) and incremental mode. |
| `outcome`, `samples` | Command result including exit or termination. Each sample has `metric`, `scope`, `status` and either `reason` or a nonnegative `value` and `unit` (`ms`, `bytes` or `count`). For ratios give the numerator as `value` and the denominator as `total`. |

Validate version, units, nonnegative ranges, hits no greater than totals
and provenance against the job. Treat PR artifacts as data, never code.
Allow only bounded fields, no raw logs, machine paths or secrets. Only
`ok` samples from successful runs enter comparisons. Show `failed`,
`partial`, `missing` and `skipped` with reasons, never as improvements.
Keep failure elapsed time for diagnosis only.

Key each observation by repository, source run, job, attempt, invocation,
metric and scope. Preserve that key on export. Ignore identical replays;
flag conflicting ones. Actions owns its job duration. Attach Fabrica's
observation of that job by ID, not as a second sample. Local and CI runs
at the same commit are distinct. Never match by commit alone.

Print a short report locally or in the existing CI log. Keep workstation
files local. After CI finishes, a separate reader can take bounded records
from the run log, add job timestamps, compare prior artifacts and link
the summary to the PR without registering another check on its head.
Keep compact results as Actions artifacts for 90 days and detailed
diagnostics for 14 days. The same reader can compare downloaded files
offline. Commit no run data. No external coverage service is needed.

Without history show the observation and sample count only. If collection,
upload or telemetry fails, show the gap, keep available evidence and
return the original check's exit status. Never wait for reporting or
give it a merge vote.

## From a change to a decision

Use the rolling median of the previous **20 successful, comparable first
runs** on distinct `main` revisions. This resists isolated stalls while
following recent changes. Match metric, scope, recipe and measurement
conditions, not the revision or lockfile being evaluated. Separate
local, CI, benchmark and instrumented runs. Keep queue and wait statistics
by workflow and trigger. Unknown conditions, retries and incomplete runs
do not qualify. Show the count while gathering data. On a toolchain,
image, hardware, cache policy or recipe change, label the break and build
a new baseline; do not reset it to hide a slowdown.

### Example PR summary

Illustrative numbers, not targets. A contributor runs `./tools/check`
and sees a long test build. CI observes `test.build` at `78000 ms` on
the tested revision. The repository reader validates that record and
compares it with matching Actions artifacts. Separately, a contributor
can run the coverage recipe locally to inspect misses. An on-request run
on that same revision supplies `coverage.lines` for `collective-cli`,
900 hits in 1,000 lines. Link the later report to the PR; until then
show coverage as skipped. Never pass off workstation data as CI data.

| Measure | Prior median (20) | Candidate | Change | Investigate |
| --- | ---: | ---: | ---: | --- |
| Test build | 60 s | 78 s | +18 s (+30%) | Check Cargo timings for newly rebuilt dependencies; unconfirmed |
| `sim_cli_e2e` | 90 s | 91 s | +1 s (+1.1%) | Not the source of the build delay |
| CLI lines | 92% | 900/1,000 (90%) | -2 percentage points | Inspect changed-line misses in [link parsing](../../crates/collective-cli/src/link.rs) |
| Changed CLI lines | Not comparable | 8/10 | Two missed | Exercise rejection before dialing |
| Clean release | 80 s | Skipped: nightly only | No comparison | See next scheduled build |

An optional Fabrica importer could index those same two records by run
and PR, join runner wait and retry evidence, and plot matching build
times and coverage counts separately. It must reach the same conclusion
as the artifact reader, not compare against all commands named `test`.

### When to act

- **Slowdown.** After 20 samples, try flagging increases of at least
  **15% and 5 seconds** (0.5 seconds for warm edits). This avoids large
  percentages on tiny steps and small fluctuations on long ones. Confirm
  on two of three observations of the same revision, pairing repeats
  with the base outside review. Against 60 seconds, a series of 78, 61,
  60 suggests noise; 78, 77, 79 with the base near 60 merits a warning.
  If both slow down, investigate the runner first. Show cost diagnostics,
  not speed verdicts, for size and dependency counts.
- **Drift.** Carry the initial 20-run median forward in the report.
  Flag two consecutive, non-overlapping five-run medians above both
  margins on `main`. A rolling median alone can absorb gradual losses.
  Show the first affected interval and likely expensive phases.
- **Coverage.** Show percentage-point drops and changed denominators.
  Check exclusions and child profiles, then inspect missed behavior.
  Review critical changes even before a baseline exists: for instance,
  assert malformed links cause **no dial**, not just an error. Request
  a focused failure-path or invariant test for an uncovered critical
  change. For a low-risk gap, explain the trade-off and name an owner
  for review. Do not buy 100% with trivial assertions.
- **Suite cost.** Keep a valuable slow end-to-end check. Profile its
  setup and remove duplicate work without dropping scenarios or weakening
  assertions. For a suspected flake, retain the failing input, seed and
  attempt links, reproduce in isolation and fix the cause. Do not turn
  retries into a passing policy.

Any future blocking rule needs separate human review of observed noise,
false alarms, confirmed regressions caught, time saved versus added wait,
and a tested recovery and exception procedure. Existing correctness and
smoke failures remain failures regardless of these signals.

## Implementation follow-up

After merge, ask Fabrica Stage 7 to check open work and propose only
distinct outstanding stories as `needs-triage` for human review, not
queue them. **C** belongs to `timfpark/collective`. **F** is a proposal
for separate review in `timfpark/fabrica`, not authorization to change it.
No Collective measurement depends on F.

| Story | Requires | Demonstrate |
| --- | --- | --- |
| C1. Local timing and version 1 reader | None | Replay success, nested build, failure and missing markers; identical exit behavior, one test invocation and paired overhead within both limits. |
| C2. CI summaries and baseline collection | C1 | Distinguish queue, setup and check; save 20 comparable results, retry links and explicit gaps. Reproduce a summary offline. |
| C3. Controlled build batch | C1 | Separate two clean releases, three verified warm edits and fetch time; retain timings, bytes, dependency count and cost within the cap. |
| C4. Stable coverage trial | C1 | Check known line and region counts, inline exclusions, a child-only hit, missing profiles and a changed-line diff within the cap. |
| C5. Advisory trends | C2; C3 or C4 for those series | Replay noise, a confirmed slowdown, slow drift, an image change and a coverage drop. Link warnings to evidence without changing any check result. |
| F1. Optional generic import and history | C1 contract, C5 examples and independent Fabrica approval | Deduplicate replay, join retries, match offline comparisons and demonstrate that service loss adds no wait or status change. |
