# Why can slower links cost disk space?

A sleeping laptop still has its copy. If two volunteers see too few
replies, both may fetch a replacement before either finishes writing.
The stored objects have the same lengths. It is **how many copies stay
on disk, for how long**, and the local records that can change.

## Reproduce the five-seed study

From the repository root:

```sh
dir=$(mktemp -d "$TMPDIR/sensitivity.XXXXXX")
cargo run --locked -q -p collective-sim-cli -- sensitivity-experiment \
  --run-dir "$dir/cases" --output "$dir/study.json"
```

Omit both paths for a terminal summary. Each case uses the same
[smoke](../../../../scenarios/smoke/stage2-edits-and-departures.json)
data, 20 disk budgets and 35 cold reads per seed, without edits.
Start with three pinned copies on disks 0, 1 and 2. They and disks
3 and 10 run ordinary reconciliation (periodically checking for missing
copies). Use discovery without an initial announcement. Measure from
100 to 540 seconds. This is a small synthetic simulation, not the
48-hour laptop scenario, a live network, a score or a proposed policy.

| `--case` | What happens |
| --- | --- |
| `no-churn` | All disks stay online. A failed probe can still hide a copy. |
| `sleep` | Disk 2 sleeps from 120 to 300 seconds and keeps its data. |
| `permanent-loss` | Disk 2 disappears at 120 seconds. Repair is due at 285 seconds. |
| `simultaneous-repair` | Same loss. Disks 3 and 10 sleep from 60 to 195 seconds and wake together with checks overdue. |

Each entry below is the **median of five paired differences** in
durable byte-hours, trial minus direct (`1000..=1004`). Each row
changes only the named setting on direct links. These are examples,
not thresholds. Do not add the effects or infer a winner.

| `--vary` | Trial value | No churn | Sleep | Loss of disk | Joint wake |
| --- | --- | ---: | ---: | ---: | ---: |
| `latency` | 250 ms base round trip | 0 | +170.491 | +170.491 | -167.528 |
| `bandwidth` | 256,000 bit/s upload | 0 | -1.343 | -1.343 | -2.204 |
| `loss` | 5% drop probability per leg | +669.446 | +503.430 | +517.414 | -72.195 |
| `nat` | Allow direct calls to outbound-only hosts | 0 | +65.697 | +65.697 | +172.493 |
| `request-timeout` | 15 ms instead of 5 s | 0 | -965.060 | -965.060 | -1,658.430 |
| `reconcile-interval` | 30 s instead of 90 s | 0 | +161.111 | +161.111 | -0.011 |

Less storage can mean **failed work**. At seed 1000 after permanent
loss, the short timeout left all 15 objects below target at the
deadline and none of the 35 reads succeeded.

**Follow-up:** [HE-06](../../../../scorecard/records/he-06/README.md#what-counts)
extends the storage question to longer windows. It counts the cost after
a return separately from the transfer that restored access during sleep.

## Follow one bill

In `runs[].result`, `controls.direct` and `controls.tor` use the two
[calibrated profiles](../../../../scenarios/profiles/README.md).
They differ in several ways. `multi_factor_tor_minus_direct` describes
that contrast, **not** a seventh factor. Without churn both charged
the same 29,469 bytes for 440 seconds on every seed.

For `sleep` at seed 1000 the two controls recorded 1,150.661 and
1,776.305 excess byte-hours respectively. Look in `first_charges`:

- Direct flushed a fourth copy of object 0 about 13 seconds earlier.
  Once both had four, that timing difference stopped costing storage.
- On simulated Tor, disk 10 saw two copies of object 1 at 198.838 s.
  Three were durable, including the sleeper. By its flush at 214.197 s
  this 1,059-byte copy was the fifth. The extra slot stayed occupied
  past the wake through cutoff. No change in the 9,788 distinct object
  bytes was necessary.

Read `pairs.<factor>.candidate` beside `controls.direct`. Their
`delta` separates matched timing, other temporary gaps, surplus or
shortfall still present at cutoff, metadata and unknown bytes. The sign
always describes storage, so a negative shortfall term can mean a
missing copy. Divide `*_byte_ns` by 3,600,000,000,000 for byte-hours.
`first_charges` shows the first interval of each kind in time order.
The first different observation or decision need not explain that bill.

See [storage](./storage-experiment.md), [replicas](./replica-experiment.md)
and [traffic](./traffic-experiment.md) for the counters. Maintenance
includes control calls. Duplicate and failed interface bytes overlap;
do not add them. Attempt and [repair](./repair-experiment.md) counts
include warmup. Latencies cover verified reads only. Keep censored
percentiles, failures and missing recovery times visible.

## Restart a case

Select a single case, factor or seed independently. For example:

```sh
cargo run --locked -q -p collective-sim-cli -- sensitivity-experiment \
  --case sleep --vary latency --seeds 10000 --run-dir "$dir/latency"
```

An extended run accepts subsets of `10000..=10019` with `--run-dir`.
Never mix seed sets or use Holdout. Repeat with the same executable
and factor selection to reuse complete `<case>-<seed>.json` files.
Use a new `--output` name for a combined report. Each checkpoint
contains the actual settings, input and build hashes, and one result
per pair after replay. Stale or damaged files fail the run. Hashes
check consistency, not authorship. Keep outputs outside the repository.
