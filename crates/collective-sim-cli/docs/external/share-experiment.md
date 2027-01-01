# Does a second share need a second host?

Measure [independent snapshot offers](../../../../docs/adrs/0039-independent-snapshot-shares.md#scalability-experiment)
without increasing the number of joined readers. The **model** runs
only on virtual links. **Loopback** runs the actual preview on Linux
or macOS, on this computer only. Neither changes the four-share limit,
the [membership control](./membership-experiment.md) or the scorecard.

## Reproduce a run

From the repository root, use a clean checkout, the pinned toolchain
and fresh temporary files. For a model-only run:

```sh
dir=$(mktemp -d "$TMPDIR/shares.XXXXXX")
cargo run --locked --release -q -p collective-sim-cli -- \
  share-experiment smoke --output "$dir/model.json"
```

For real measurements, use an otherwise idle test machine on power.
**Anyone here can copy the generated public files.** No source paths,
external addresses, key services or account data are inputs. The driver
starts fresh foreground hosts in private temporary directories, checks
the review before approving each tree and stops its own processes.
Do not install the trial binary. Replace the example hardware description
with the actual CPU, cores, RAM, OS and volume. Omit personal details.

```sh
cargo build --locked --release -p collective-cli -p collective-sim-cli \
  --features collective-cli/share-trial
target/release/collective-sim-cli share-experiment smoke \
  --loopback target/release/collective \
  --hardware 'Apple M5 Max, 18 cores, 128 GiB, macOS 26.7.4, local APFS' \
  --rustc "$(rustc --version)" --output "$dir/loopback.json"
```

Replace `smoke` with `full` and use a new output path for scale.
Smoke uses seed 1000 and **100 ms** idle on loopback. Full uses 20
fresh pairs (10000 through 10019), alternating order, and **60 seconds**
idle after clients disconnect. Allow at least 7 hours 20 minutes for
440 separate idle windows. The model always waits 60 virtual seconds.
No Holdout or custom seeds. Keep raw reports temporary.

## Compare like with like

`share_experiment` v1 records the build, plan, policy, profiles, seed
order, per-run inputs and operation hashes. In each `cases[].runs[]`
the two arms use the same 1 MiB trees, requests, cache checkpoints,
faults and aggregate limits. The [archive inputs](./filesystem-corpus.md#many-snapshots-few-active-reads)
give distinct pages with shared notes, identical trees or disjoint trees.

| Offers | Control | One owner |
| --- | --- | --- |
| 0, 1 | One host using `serve` and bare `unserve` | Named controls. Check for regression only. |
| 2, 3, 4 | One single-offer host per tree, including fixed process costs | One host, separate approvals and listeners. The one-share control alone is unsupported. |
| Fifth request | Unsupported | Must refuse before review. Not a successful size. |

Read `arms.*.model` by **direct**, **tor** (simulated) and **dual**
(mixed visitors) separately. Each arm must replay exactly; count it
once. See [traffic accounting](./traffic-experiment.md#two-ways-to-count)
for sender and interface costs, including failed requests. The independent
reader's traffic is a subset. `model_analysis` compares transfer time
and sender bytes. Never compare virtual times with `loopback` clocks.

In `loopback.checkpoints`, compare the empty owner, each attachment,
idle, stalled, withdrawn, reused and drained states. `authorized_set_bytes`
adds each offer's objects; `unique_object_bytes` counts shared bytes once.
The store and the reader cache are separate. Catalog charges are **not**
heap or resident memory. Mac owners report live malloc sizes including
rounding, and resident set size (RSS). Linux reports RSS from `/proc`
but not live allocation sizes. Missing counters are null with reasons,
never zero or a budget pass. CPU time includes the status sampling cost.
Peak RSS is a process high-water mark, not a sum of live objects.

## Read the outcome

Require one listener per grant, one shared accept task, no idle peer
traffic or server polls, and at most 64 KiB plus 256 B per authorized
content identifier per offer beyond distinct stored bytes. Check
per-offer verified rates and Jain's fairness index (1 means equal rates).
Require progress during a stall and after withdrawal. Two blocked writes
must hold both permits; an extra read must fail. Already queued prefixes
may arrive, not a completed revoked reply. Different pressure request
counts prevent pairing.

`loopback_analysis` reports nearest-rank p50 and p95. The p95 limits
are 500 ms from reservation to link, 100 ms for a full refusal and
250 ms from withdrawal request to drained acknowledgement, including
the stalled case separately. `cancellation` also records observed closure.
Raw signed differences are candidate minus control, in seed order.

**Only total idle RSS at four overlapping offers can show a gain.**
Compare one host with the sum of four, without subtracting empty costs.
Require at least 20 pairs, a median paired reduction of at least 10%
of the control median, a paired 95% bootstrap interval below zero and
two-sided Wilcoxon `p < 0.05`. Apply the same test for regressions at
zero and one. Missed bounds or regressions are negative. Missing required
evidence or insufficient signal is inconclusive. Wrong bytes, corruption
accepted, stale access, lost roles or pins, budget violations, surviving
work and replay or model disagreement veto the run (exit 1).
Even a gain is advisory, not approval to change a default.
