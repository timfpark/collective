# Does a sleeping laptop need a replacement?

`absence-experiment` compares today's whole-graph replication loop (A)
with the same loop given one extra fact: why a peer is absent **now**.
This diagnostic is neither an achievable bound nor a policy to adopt.
It uses synthetic data and simulated links only. Do not pass its JSON to
the scorecard comparison.

## Decision rule for later timing trials

Before running, set the primary question for B through E: can they cut
**background maintenance traffic by at least 30% on ordinary sleep
without losing protection**? Sum the five paired seeds within each
profile. Count sent plus received bytes, including discovery, probes,
failed work and retries, not reader traffic. Never pool profiles.

Proceed to test timing alone only if each profile reaches that reduction
and **no pair in any case** worsens verified read failures, time below
two independent durable or accessible copies, union loss or unavailability,
missing copy byte-time, missed deadlines, unfinished repairs or restoration
time after a loss. Otherwise report `no-go`. A seed subset or a zero
denominator gives `inconclusive`. Keep total cost and the busiest homes
visible even if the primary measure improves.

## Reproduce or resume

From the repository root:

```sh
git rev-parse HEAD
dir=$(mktemp -d "$TMPDIR/absence.XXXXXX")
cargo run --locked -q -p collective-sim-cli -- absence-experiment \
  --seeds 1000 --run-dir "$dir/pairs"
cargo run --locked -q -p collective-sim-cli -- absence-experiment \
  --run-dir "$dir/pairs" --output "$dir/study.json"
cargo run --locked -q -p collective-sim-cli -- absence-experiment \
  --seeds 1000..=1004 --output "$dir/replay.json"
cmp "$dir/study.json" "$dir/replay.json"
```

The second run completes `1000..=1004`. Resume it after interruption with
the same executable and a new output name. A checkpoint covers one case,
profile and seed after both arms agree with fresh unmetered replays.
Damaged, stale or mixed-build checkpoints fail. Use a new directory for
a new build. The last run uses no checkpoints. Require byte-identical
reports and `observation_parity: true`. No Holdout seeds.

## What changes?

Use one retained edition of the [smoke graph](../../../../scenarios/smoke/stage2-edits-and-departures.json).
Keep the 20 budgets, discovery, 90-second interval and real probes, pulls,
verification and flushes. Pin disks 0, 2 and 4. They and spares 3 and 10
reconcile. Skip edits and initial announcements. Spread the same 35 cold
reads eight times farther apart from the 100-second warmup boundary.
Stop at 540 seconds. Run direct, simulated Tor and mixed (`dual`) links
separately.

| Case | What happens, in seconds |
| --- | --- |
| `always-on` | No outage. |
| `ordinary-sleep` | Disk 2 sleeps from 120 to 270 and 330 to 480. |
| `irregular` | Disk 2 sleeps once. Draw start from 120-160 and return from 385-455 independently of demand. |
| `permanent-loss` | Lose disk 2 at 120. A must see the same probes and pulls as ordinary sleep until 270. |
| `partition` | Disk 2 stays awake but loses all links from 120 to 270. |
| `second-loss` | Lose disk 4 at 220 during the first sleep. |
| `interrupted` | Lose disk 2 at 120 and spare 3 at 190, even if it is mid-repair. |
| `no-source` | Lose all three original disks at 120. |

Only the diagnostic may defer one automatic pull on an empty disk until
the next ordinary pass. It needs two live complete replies and enough
earlier complete replies from currently sleeping or partitioned peers to
cover the target of three. These local claims expire 180 seconds after
receipt. A negative reply cancels a claim. A known loss bypasses waiting.
Expiry is checked at the next probe, not by a new timer. No invented
replies, sources, storage or return times.

## Read a pair

Compare `runs[].result.a` and `diagnostic_only`. `root_claims` records
replies, not possessions. In `protection.complete_copies`, durable means
every required object is verified and flushed on one surviving disk.
Accessible also requires a route from disk 1. An independent recovery
path counts once per home (adjacent pairs of disks), even if both disks
can reply. Only the scorer knows that grouping. A union of partial
copies may still allow a read. See [replica accounting](./replica-experiment.md).

`temporary` measures from sleep or disconnection to three accessible
copies. `losses` starts at disk loss, not the first new decision.
Allow 165 seconds inclusive to restore each affected object to three
durable disks. `late` and `open_at_cutoff` together count missed object
deadlines. `no_source` is a subset of open. No new deficit means no new
clock. A missing time is `null`, never instant success. `observed_slack_ns`
is leftover time at the observed pace, not a promise about future links.

`avoidable_replacement_bytes` counts the net reduction in automatic
object bytes flushed above target, or `null` on a protection regression.
Check `more_excess_bytes` for increases. This is not permission to delete.
`excess_byte_hours` charges each extra copy only while above target.
Interrupted pulls include their probes and retries in the
[repair bill](./repair-experiment.md), not a second charge.

## Five-seed development result

**No-go for timing alone.** In ordinary sleep, waiting cut excess storage
time but saved zero replacement bytes on every pair. At least one claim
expired before a probe in every run. Maintenance rose by 9,500 B on direct
links and 9,500 B on mixed links. On simulated Tor the published
**108,947 B increase covers control traffic only**. Sum
`control_bytes` and `payload_bytes` in `measurements.traffic.maintenance`:
another 6,570 B of payload brings the increase to **115,517 B**.

Each cell shows A / diagnostic over the five seeds, from 100 to 540
seconds. Sum the bytes, byte-hours and failures. For the household tail,
take the largest per-seed 95th percentile (the busiest of ten homes).

| Profile | Maintenance B | All interface B | Household tail B | Excess byte-hours | Failed reads of 175 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Direct | 232,900 / 242,400 | 933,397 / 967,542 | 42,690 / 49,798 | 5,783.8 / 1,263.2 | 0 / 0 |
| Simulated Tor | 453,829 / 569,346 | 1,231,646 / 1,408,770 | 41,845 / 54,809 | 8,640.8 / 2,649.9 | 0 / 0 |
| Mixed | 233,375 / 242,875 | 905,463 / 929,147 | 50,520 / 53,792 | 5,783.7 / 1,263.3 | 11 / 11 |

The 150-second partition avoided 60,044 replacement bytes on direct, 82,552
on simulated Tor and 60,044 on mixed links. But losing disk 4 during
sleep left the diagnostic below two **accessible** independent copies for
50 seconds per seed on every profile, versus zero for A. Two direct
reads also failed instead of succeeding (seeds 1001 and 1004). Both
arms kept two durable paths.

After permanent loss, another 90 seconds of waiting would exceed the
observed slack in two of five direct runs, all five Tor runs and two
mixed runs. Interrupting the spare cost both arms 26,978, 144,209 and
26,978 interface bytes respectively. No repair finished late. Only
`no-source` missed deadlines: 75 object deadlines per arm per profile,
420 seconds without a source per run and 163, 170 and 165 failed reads
respectively. Less traffic there is not an improvement.

Compare `profiles.<name>.evidence_sha256` across builds. It hashes the
ordered pairs of input and result hashes, covering all eight cases,
including schedules, requests, objects and traces. The executable hash
is separate in each checkpoint. The hashes check consistency, not authorship.

| Profile | SHA-256 |
| --- | --- |
| `direct` | `5da9d1de6d458c6eed240d1707b86ea194f5f4840c8c0d2ca2164c2716ab5fd1` |
| `tor` | `af25c1ece653719151736a670707d5c6b45d2f6603c3c24b7ca9852f6a133a9a` |
| `dual` | `c645671d5fcfde2b33b5ed19430baa0660107fa741e81482f8ebe2a4d4cdedf7` |

## HE-13: keep A as the reference

**No-go for fixed-grace trials on this workload.** [HE-13](https://github.com/timfpark/collective/issues/461)
freezes unchanged whole-graph replication (A) for [#462](https://github.com/timfpark/collective/issues/462).
No profile cut ordinary-sleep maintenance by 30%. Fewer excess byte-hours
and savings during a partition cannot offset the 50 seconds below two
accessible independent copies in `second-loss`.

At `424aa1da3d2aae9f73f1f28cd6bc95df991fb6f5`, the [replay](#reproduce-or-resume)
matched byte for byte and all three hashes above matched HE-12 (`bde67a23`).
All 120 pairs (eight cases, five development seeds, three profiles) passed
unmetered replay. Each profile had five pairs with worse protection, all
in `second-loss`. Each verdict and `timing_opportunity` was `no-go`.

Unlike the two 150-second sleeps, `irregular` has one sleep per seed.
Subtract `at_ns` from `wake_ns` in `key.fixed.fixture.schedule`. Cells show
**avoidable replacement B / change in maintenance B** (diagnostic minus A
for maintenance).

| Sleep | Seed | Direct | Simulated Tor | Mixed |
| --- | ---: | ---: | ---: | ---: |
| 232 s | 1002 | 0 / +608 | 8,472 / -14,326 | 0 / +608 |
| 253 s | 1004 | 0 / +608 | 3,177 / -3,644 | 0 / +608 |
| 262 s | 1000 | 0 / +2,798 | 0 / +2,727 | 0 / +2,798 |
| 265 s | 1003 | 0 / +608 | 6,354 / -7,250 | 0 / +608 |
| 290 s | 1001 | 0 / +608 | 0 / +1,450 | 0 / +608 |

Only simulated Tor saved replacement bytes in any of these sleeps.
With one seed per duration we cannot separate duration from demand.
A saw the same probes and pulls before 270 seconds for ordinary sleep
and permanent loss. A failed probe does not prove loss. This evidence
does not justify a predictor.

**Candidate-only checks: not applicable, not passed.** The 540-second
fixture has no edits. We ran no zero-grace check and neither tested nor
ruled out waits of 1 h, 8 h, 24 h or 72 h. First freeze a separate matched
multi-day workload with nightly and Friday-to-Monday returns, edits and
failures. Rerun the diagnostic to establish avoidable replacements and
safe time to wait before testing delays.

## HE-14: no-go for predicting return times

**C not run.** This workload does not justify a duration model. For
[#464](https://github.com/timfpark/collective/issues/464), retain
[HE-13's reference](#he-13-keep-a-as-the-reference): unchanged whole-graph
replication (A). This is not a new policy result or permission to proceed.
Fixed grace (B) was never built. The HE-12 diagnostic knows why a peer
is absent. Its 180-second claim lifetime is not a policy limit.

At `db29379d482077aa3a9e9f11f0d87319c3474dae`, the [replay commands](#reproduce-or-resume)
for development seeds `1000..=1004` produced byte-identical resumed and
fresh reports (`observation_parity: true`). Each profile's 40 pairs
matched the [evidence hash](#five-seed-development-result) checked by
HE-13. All three verdicts and `timing_opportunity` were `no-go`.

The 540-second fixture has no edits. Both gaps in `ordinary-sleep` last
150 seconds. The diagnostic cut excess byte-hours but avoided **zero
replacement bytes in every pair**. Instead of the required 30% cut,
maintenance rose **4.08% on direct, 25.45% on simulated Tor and 4.07% on
mixed links**. This counts sent and received payload and control bytes,
including probes and retries.

In `second-loss`, A had already made a replacement when disk 4 failed
at 220 seconds. Deferral left only one independent copy accessible until
disk 2 woke at 270 seconds. That's 50 seconds below two on every seed
and profile versus zero for A, despite two durable copies. Repairs took
longer and two more direct reads failed (seeds 1001 and 1004).

In the [irregular runs](#he-13-keep-a-as-the-reference), only simulated
Tor saved replacement bytes: at 232, 253 and 265 seconds, not 262 or 290.
Each seed has just one irregular sleep and a different read schedule.
We cannot separate duration from demand, fit a return curve or draw
conclusions about multi-day waits.

**Candidate checks: not run, not passed.** These include learning,
calibration, state costs, gaps still open at cutoff (censored), changes
in routine or peer identity and returns without data. Neither a prediction
nor a stale claim proves possession or [permits deletion](../../../../docs/adrs/0017-shard-redundancy-placement-and-repair.md).

Revisit duration only if the diagnostic on matched, repeated outages
with edits and failures shows both avoidable work and time to wait safely.
[#743](https://github.com/timfpark/collective/issues/743) is a separate,
unqueued follow-up, not a prerequisite. Before building any candidate,
define the control, local observation rules, repair limits and probe budget.
