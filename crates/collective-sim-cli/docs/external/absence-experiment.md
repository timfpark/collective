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
dir=$(mktemp -d "$TMPDIR/absence.XXXXXX")
cargo run --locked -q -p collective-sim-cli -- absence-experiment \
  --seeds 1000 --run-dir "$dir/pairs"
cargo run --locked -q -p collective-sim-cli -- absence-experiment \
  --run-dir "$dir/pairs" --output "$dir/study.json"
```

The second command completes `1000..=1004`. Repeat it after interruption
with the same executable and a new output name. A checkpoint covers one
case, profile and seed after both arms agree with fresh unmetered replays.
Damaged, stale or mixed-build checkpoints fail. Use a new directory for a
new build. The hashes check consistency, not authorship. No Holdout seeds.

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

Only the reference may defer one automatic pull on an empty disk until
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
expired before a probe in every run. Repeated control calls cost another
9,500 bytes on direct and mixed links and 108,947 on simulated Tor.

Each cell shows A / diagnostic over the five seeds, from 100 to 540
seconds. Sum the bytes, byte-hours and failures. For the household tail,
take the largest per-seed 95th percentile (the busiest of ten homes).

| Profile | Maintenance B | All interface B | Household tail B | Excess byte-hours | Failed reads of 175 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Direct | 232,900 / 242,400 | 933,397 / 967,542 | 42,690 / 49,798 | 5,783.8 / 1,263.2 | 0 / 0 |
| Simulated Tor | 453,829 / 569,346 | 1,231,646 / 1,408,770 | 41,845 / 54,809 | 8,640.8 / 2,649.9 | 0 / 0 |
| Mixed | 233,375 / 242,875 | 905,463 / 929,147 | 50,520 / 53,792 | 5,783.7 / 1,263.3 | 11 / 11 |

The single partition avoided 60,044 replacement bytes on direct, 82,552
on simulated Tor and 60,044 on mixed links. But losing disk 4 during
sleep left the reference below two **accessible** independent copies for
50 seconds per seed on every profile, versus zero for A. Two direct
reads also failed instead of succeeding. Both kept two durable paths.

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
is separate in each checkpoint.

| Profile | SHA-256 |
| --- | --- |
| `direct` | `5da9d1de6d458c6eed240d1707b86ea194f5f4840c8c0d2ca2164c2716ab5fd1` |
| `tor` | `af25c1ece653719151736a670707d5c6b45d2f6603c3c24b7ca9852f6a133a9a` |
| `dual` | `c645671d5fcfde2b33b5ed19430baa0660107fa741e81482f8ebe2a4d4cdedf7` |
