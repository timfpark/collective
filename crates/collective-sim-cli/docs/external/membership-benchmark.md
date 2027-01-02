# Measure two active readers among thousands of snapshots

How much memory does a name cost when nobody is reading? Can `status`
still answer while a peer holds a page? This is the **SCM-4 machine
companion**, not the [SCM-5 simulation](./membership-experiment.md).
It compares the real [eight slots](../../../collective-cli/src/session/readers.rs)
with the [temporary catalog](../../../collective-fs/docs/external/README.md#temporary-snapshot-membership).
It cannot qualify a change. Keep eight until the separate
[human review](https://github.com/timfpark/collective/issues/504).

## Build and rehearse

Use Linux or macOS, the pinned Rust toolchain and a short, private local
temporary path. From the repository root, replace `hardware` with a public
description of the machine. Don't use a host name, personal files or a
running installation. **Do not install the trial build.** The command
opens loopback sockets and confirms only the synthetic `notices` share.
Anyone on this machine can read that offer during the run.

```sh
set -eu
umask 077
dir=$(mktemp -d "$TMPDIR/scm4.XXXXXX")
hardware='CPU and core count, RAM, OS and version'
compiler=$(rustc --version)
git --no-pager rev-parse HEAD
cargo build --locked --release --target-dir "$dir/build" \
  -p collective-cli -p collective-sim-cli --bins \
  --features collective-cli/membership-trial
owner="$dir/build/release/collective"
sim="$dir/build/release/collective-sim-cli"
"$sim" membership-benchmark smoke --owner "$owner" \
  --hardware "$hardware" --rustc "$compiler" \
  --output "$dir/small.json" > "$dir/small.md"
```

`smoke` is a **non-qualifying example**: two fresh trials (1000, 1001)
at 0, 1, 2, 8, 9 and 1,000, with a 10 ms idle interval. Check `small.md`
and the exit status. The control must refuse the ninth without dialing;
the catalog must commit it. Above eight the control is `unsupported`,
not a zero. The optional correctness test below runs a single 10,000-join
host case without a timing assertion. Neither run is a CI performance gate.

```sh
SCM_TRIAL_OWNER="$owner" cargo test --locked --release \
  --target-dir "$dir/build" -p collective-sim-cli --bin collective-sim-cli \
  ten_thousand_real_joins_and_drains -- --ignored
```

### One rehearsal, not qualification

At `18f7d8aa3544`, the `smoke` command above used `target/release`,
Rust 1.100.0 (`0ef1bc386`), Apple M5 Max (18 cores), 128 GiB and macOS
**26.7.5**, not the reference OS. Data seed 205, request seed 285,
trial IDs 1000 and 1001. SHA-256 prefixes: driver `70950d1b81eb`,
owner `009e4493135d`, plan `01f2feb67302`. For 1,000 roots: fixture
`49809e88ce6e`, inputs `cc0a7c7030ad`, operations `3a9433648bbb`.

All 40 primary trials completed. None of the 16 matched pairs added
read requests or bytes. This extract shows **p50/p95 microseconds**
(with two trials, just the minimum and maximum), worst idle and peak
RSS in bytes and median owner CPU microseconds through drain.

| Owner | Joins | Arm | Cold page | Warm page | Idle / peak RSS | CPU |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| Host | 8 | Control | 1552.7/2164.5 | 119.7/125.7 | 9748480/10321920 | 13711 |
| Host | 8 | Catalog | 1498.4/1569.7 | 100.7/104.7 | 9273344/9928704 | 13458 |
| Host | 1,000 | Catalog | 1409.0/1713.8 | 115.8/116.7 | 10321920/10960896 | 148840 |
| Standalone | 1,000 | Catalog | 1382.0/2340.8 | 108.8/421.5 | 9781248/10338304 | 152027 |

At 1,000 the host used at most 11 comparisons per point lookup.
While a read stalled, status took 81.7/107.7 microseconds and the first
128 names took 106.1/134.3. Both idle samples showed two tasks,
13 descriptors, the one confirmed listener and no TCP connections.
No live-heap profiler was supplied. The short idle window, missing
allocation data and two repetitions support **no winner or gain claim**.

**Follow-up:** [SCM-6](../../../../scorecard/records/scm-6/README.md#machine-rehearsal)
extends this rehearsal with a new build and separate simulation results.
It found a standalone shutdown warning. Do not pool the two rehearsals
or count either as a reference run.

## Operator run for SCM-6

Use one clean revision on the [reference machine](../../../../docs/adrs/0045-joined-snapshot-membership.md#matched-runs):
Apple M5 Max, 18 cores, 128 GiB, macOS 26.7.4, on power and otherwise
idle. Other machines are separate observations. Allow at least eight
hours for idle time alone. Run serially, without competing builds.
Keep the commands, hardware declaration, build and profiler identities.
Use new paths. Never pool partial or differently instrumented runs.

```sh
test -z "$(git --no-pager status --porcelain)"
probe='absolute path to reviewed live-heap profiler adapter'
test -x "$probe"
for mode in full stress; do
  "$sim" membership-benchmark "$mode" --owner "$owner" \
    --hardware "$hardware" --rustc "$compiler" --heap-probe "$probe" \
    --output "$dir/$mode.json" > "$dir/$mode.md"
done
```

- `full`: 0, 1, 2, 8, 9, 100, 1,000 and 10,000 distinct roots. Run
  20 fresh trials per owner mode (IDs 10000 through 10019), alternating
  control first and catalog first. Hold demand and answers fixed. After
  root-only admissions disconnect clients and wait 60 seconds. Represent
  the scheduled logical day between read waves by a one-second pause
  (10 ms in `smoke`), not by simulated elapsed time.
- `stress`: attempt 100,000 and 1,000,000 separately with the normal
  16 MiB catalog. Only a local budget refusal earns a fresh attempt
  with 1 GiB of metadata. Keep all other limits. Before each admission
  check 30 minutes and 4 GiB, summing the driver and owners' peak resident
  set sizes (RSS) conservatively. Keep the requested count, verified
  prefix and stop reason for **both** attempts. No latency score or new
  supported size, even if the probe reaches its request.

### Live heap is a separate measurement

Supply a trusted read-only executable that samples the specified process.
It receives one decimal PID, has ten seconds and must exit successfully
with just `SCM1 <pid> <live_requested_bytes> <allocator_overhead_bytes>`
on stdout (at most 128 bytes). Both byte counts must be positive,
disjoint, exact and from the same sample. Include unused allocation
capacity, rounding and allocator metadata, not free space or historical
allocations. Review and record the profiler's attribution method.

There is no bundled heap profiler. Omit `--heap-probe` to collect the
other counters. Missing, rejected or incomplete measurements are `null`
with a reason. **Neither RSS nor a catalog charge can pass a missing
live-allocation check.** Don't fudge overhead, use an elevated command
or publish heap contents.

## Read the evidence

`membership_benchmark` v1 is [advisory](../../../../docs/adrs/0034-qualifying-scorecard-dimensions.md#the-evidence-contract).
Keep JSON temporary. Publish only a checked, compact Markdown summary
with commands, revision, machine, limits, hashes, coverage, spread,
failures and missing counters. Don't feed it to `compare`, `record` or
`product-evidence`. Don't compare wall time to virtual time.

1. Match `plan`, binary and [fixture and operation hashes](./filesystem-corpus.md#replaying-public-membership-v1).
   `fixture_setup` measures generation in the driver; `synthetic_metadata`
   proves no joins. `trials[].verified_joins` counts only checked commit
   receipts in the primary owner. Startup, fault cases and populated
   shutdown probes use fresh processes. Nothing survives owner exit.
2. Compare `host` and `standalone` separately. Both use private trial
   control, not shell startup time. A host stages each join for client
   confirmation. Standalone joins use a prompt request without that
   extra round trip; another process owns the share. Both arms have
   one verifier, two reads and a 16 MiB cache, separate from the
   16 MiB serving store. Only the matched pin-pressure case shrinks
   the cache to one root.
3. Inspect `resources`: `bare` precedes catalog allocation; `empty`
   precedes joining. Compare `idle`, `after_churn` and `after_leave`
   (paused before exit). Read current RSS, cumulative user plus system
   CPU, process peak RSS, live Tokio tasks, descriptors and TCP counts.
   The owner reports catalog, cache indexes, raw cache, reserved work,
   largest delivery buffer and share charges separately. The standalone
   offer is outside the reader process. Check `fault_owner_counters` too.
4. At 10,000, **every trial** must stay within 2,048 incremental live
   bytes per binding and 4,096 additional resident bytes per binding.
   `growth` adds the larger of measured startup growth and reserved
   startup capacity to the live increase over `empty`, subtracting only
   distinct raw bytes. RSS includes raw bytes and uses the lower of the
   two startup readings. Inspect absolute counters before interpreting
   small deltas or missing values.
5. `summary_ns` gives nearest-rank p50 and p95, quartiles, extremes and
   paired differences per checkpoint. Point lookup times exclude IPC;
   check `index_comparisons`. The control lacks independent root lookup,
   comparison counters, detail and paged listing. Other clocks include
   local control through checked delivery. `open_cold` must fetch the
   root and file; the immediate `open_warm` must fetch neither. Check
   `reader_progress`, stalled controls, full enumeration and both stops.
   Count one observation per trial, never requests as repetitions.

Verify the [matched tolerances and safety rules](../../../../docs/adrs/0045-joined-snapshot-membership.md#qualification-or-no-winner).
Check expected failures separately, including corrupt replies, source
loss, excess work, alias reuse and interrupted listings. `traffic`
includes failed HTTP attempts and separates late replies and the offer.
An oracle failure fails the command even if it wrote a report. Censor
p95 below 95% completion; don't drop a failed pair to claim a gain.
Missing required evidence is inconclusive. A safety failure rejects
the candidate. Neither result permits rollout.
