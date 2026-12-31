# Can larger archives keep small reads cheap?

FSX-18 compares five public layouts, then changes only the way the reader
fetches pages. The [FSX-18 verdict](../../../../scorecard/records/fsx-18/README.md)
explains which layout met the capacity and serial metadata limits.
It does not select a durable format or change the preview.
The [FSX-13 record](../../../../scorecard/records/fsx-13/README.md)
explains why testing the parts separately wasn't enough.

## Collect and inspect Smoke

From the repository root, use one executable and a dedicated temporary
directory. Allow space for raw JSON. No draft objects go to disk.

```sh
cargo build --locked --release -p collective-sim-cli
sim=target/release/collective-sim-cli
d=$(mktemp -d "$TMPDIR/fsx18.XXXXXX")
"$sim" filesystem-experiment adaptive smoke --run-dir "$d/run"
"$sim" filesystem-experiment adaptive verdict \
  --run-dir "$d/run" --output "$d/verdict.json"
```

Smoke uses `1000..=1004` on direct and simulated Tor broadband links.
It can expose a failure, never qualify a gain. `verdict` needs a new
output path. It reads completed evidence only. A successful exit means
the report is valid, **not** that the layouts passed.

Run the same collection command again after interruption. Each file
under `smoke/` commits one whole case, network and seed after replay.
For example, `combined-direct-1000.json` contains `payload.report`
with the logical workload, history comparisons, costs and traces.
`plan.json` pins the code revision, executable, inputs and versioned
policies. `manifest.json` seals the complete ordered seed set and slot
hashes. A stale or damaged slot, changed build or incomplete sealed run
is an error. Keep the run temporary; never edit it to resume.

## What is paired

Every arm gets the same paths, bytes, edits, request order, cache phases,
budgets, publisher and fault schedule. A clean import and each equivalent
edit under **one** policy must have identical filesystem roots and the
exact same reachable bytes at every content identifier, including interior
nodes. Never compare identities across policies, commits, encrypted
objects or external shard coverings.

The [combined history](./filesystem-experiment.md#combined-public-tree)
keeps the flat 4 KiB inline / fixed 1 MiB v1 control. The other four
arms all use 16 KiB inline v3 and Gear 256 KiB (64 KiB to 1 MiB).

| Serial arm | Directory | Non-inline file |
| --- | --- | --- |
| `ordered-indexed` | Ordered 32/8 | Anchored 8-16 (rejected reference) |
| `adaptive-indexed` | Flat through 256 names, ordered above | Anchored 8-16 |
| `ordered-adaptive` | Ordered 32/8 | Flat through 256 parts and 256 MiB, anchored above |
| `adaptive-adaptive` | Adaptive | Adaptive |

Check 257 names and 257 parts in a file larger than 256 MiB. Match
each supported cold request to flat by target. Allow one extra serial
call **per directory** and two extra file metadata calls. Include
gap proofs, whole listings, random ranges and complete files. Unsupported
inputs have no timing, not a zero cost. `integration` judges the actual
both-adaptive serial arm on capacity and these limits, not a tally of
individual wins. Missing primary evidence leaves integration inconclusive.
Capacity is not a speed claim.

`layouts[].profiles` is serial. On both `combined` and the `batch`
fault case, `parallel` and `batch` reuse the same both-adaptive graph.
The [fault workload](./filesystem-parallel.md) now appends a 64-byte
tail after 256 occurrences of one 64 KiB part. The crossing seek needs
real index siblings. Withhold or corrupt the last intersecting page;
also test unavailable and corrupt proofs, interruption, a dropped left
neighbor and corrupt data. Only the drop gets a retry. The independent
browsing and retained sessions must succeed; retained reads send nothing.

## Reading the verdict

`primaries` uses one integer pair per seed, never a replay, path or
successful subset. Times below are cold virtual nanoseconds.

| Case | Control to candidate | Primary |
| --- | --- | --- |
| [Sizes](./filesystem-sizes.md) | Fixed 1 MiB to fixed 256 KiB | p95 to first verified 64 KiB across five editions |
| Sizes | 4 to 16 KiB inline at fixed 1 MiB | `page_4097` latency |
| [Shards](./filesystem-shards.md) | Fixed to Gear at 256 KiB | Sender bytes on `repeat`, the second insertion including the dropped call |
| Fault case | Serial to [parallel](./filesystem-parallel.md) | Full 257-name listing `latency_ns` |
| Fault case | Parallel to [batch](./filesystem-batch.md) | Same listing `network_calls` |

On each network require a Full median paired reduction of at least
10% of the control median, an improving 95% paired bootstrap interval
excluding zero and improving signed ranks with two-sided `p < 0.05`.
Both protected medians must retain the direction on each network.
Missing or underpowered evidence is inconclusive. A reversal rejects.
Retrieval cannot rescue a rejected serial graph.

Read `batches` separately. `cold_costs` shows latency percentiles, totals
and peaks for selected probes. Distinguish physical calls, attempted
objects, dependent waves and bytes sent. See raw operations for the warm
read, every failure and the per-target charges. The five shard factors
report misses at 165 seconds separately from later traffic and reads.
Late success is not on-time repair.

The [nested catalogs](./filesystem-catalogs.md), [repeated parts](./filesystem-manifests.md)
including a return from above 256 MiB, original trees and directories are
boundary diagnostics. [Personal web](./filesystem-experiment.md#personal-web)
pairs flat with both adaptive changes on every batch. Neither it nor
the separate [local benchmark](./filesystem-benchmark.md) replaces a primary.
Use [FSX-19](./filesystem-hardware.md) to measure the original serial
lookup sequences on local storage without rerunning protected trials.

## Dedicated acceptance gate only

Use a **new** directory, a clean committed revision and fresh unseen
seeds supplied by the maintainer or CI. Do not use this gate for tuning.

```sh
"$sim" filesystem-experiment adaptive full --run-dir "$d/frozen"
"$sim" filesystem-experiment adaptive holdout \
  --run-dir "$d/frozen" --extra-seeds "$unseen" --jobs 4
"$sim" filesystem-experiment adaptive verdict \
  --run-dir "$d/frozen" --output "$d/decision.json"
```

Full freezes `10000..=10019` with data and request seeds 205 and 285.
Holdout reproduces every Full slot byte for byte before the ordinary
Smoke, Full and Holdout safety and floor checks (including `dual` where
defined). `--jobs` applies only to those ordinary suites. Keep the
separate replay receipts and `protected.json` with the run.

Locked `90000..=90019` and 20 distinct, disjoint `--extra-seeds` run
separately. Reject tuning ranges, previously published unseen draws,
repeated or overflowing corpus draws and changes to the protected list.
The supplier must ensure freshness outside recorded runs. Each protected
file trial uses data `2*s`, requests `2*s+1`. Directory and shard
controls stay fixed. Only the lowest seed of each non-Smoke batch runs
the million-name diagnostic. It contributes no inferential pairs.
