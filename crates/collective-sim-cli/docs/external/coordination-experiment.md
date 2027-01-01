# Should two volunteers repair the same missing copy?

**Keep independent repairs (A).** Waiting often avoided a fourth copy.
But checking the other computers cost more traffic, and the collection
spent longer short of three copies. None of the three alternatives
qualifies for integration. This is a development experiment with
synthetic data in memory, not a network protocol or a scorecard change.

## Why test this race?

**Earlier result:** [HE-04](./repair-experiment.md#read-the-bill)
distinguishes a second pull for one empty slot from two necessary pulls.
Across the five smoke seeds, `overlapping_tags.extra_launch.pulls` summed
to 446 on direct links and 815 on simulated Tor. Only **zero and one**
respectively involved a departure. Most were initial placement or edits.
This trial extends the [one-slot example](../../src/traffic/repair/tests.rs),
not an assumption that ordinary losses often cause races.

**Earlier result:** [HE-08](./population-experiment.md#synthetic-population-v1)
measured 24,300 scoring minutes with both desktops awake versus zero
after a shift change. Extend those calendars with the same campus loss.
Before adding coordination, the [control check](../../src/traffic/repair/coordination/tests.rs)
at seed 1000 found three redundant pulls for 2,306 bytes on each profile
with both desktops awake. With the shift change it found none.

## Reproduce

From the repository root:

```sh
dir=$(mktemp -d "$TMPDIR/coordination.XXXXXX")
cargo run --locked -q -p collective-sim-cli -- repair-experiment \
  --output "$dir/repairs.json"
cargo run --locked -q -p collective-sim-cli -- population-experiment \
  --seeds 1000 --output "$dir/population.json"
for pass in first replay; do
  cargo run --locked -q -p collective-sim-cli -- coordination-experiment \
    --output "$dir/$pass.json"
done
cmp "$dir/first.json" "$dir/replay.json"
```

Use `--seeds 1000` for a quick look. Only the full development set
`1000..=1004` can qualify an option. No Holdout. Omit `--output` for
the summary. The command checks every arm against a fresh unmetered
replay. A different trace, decision log or score, unaccounted traffic,
out-of-pool hint, lower target, budget violation, pin eviction or corrupt
acceptance fails the run.

## What changes?

Take nine minutes around day 50 at noon. Pin a two-leaf tree on the
publisher (0), campus (4) and home (6). Desktops 2 and 3 share an office
and start their 90-second timers together. Readers 1 and 5 make the same
35 cold reads. Use the [smoke](../../../../scenarios/smoke/stage2-edits-and-departures.json)
discovery, point requests, retries and verification. No initial announcement,
extra grace, eviction or prediction. Measure seconds 100-540. Lose disk 4
at 120 unless noted. Each loss has its own inclusive 165-second deadline.
The [fixture](../../src/traffic/repair/coordination/fixture.rs) fixes data,
demand, participants, budgets and faults once per comparison.

| Case | Difference from `simultaneous` |
| --- | --- |
| `shifted` | Desktop 3 is off shift throughout. |
| `asymmetric` | Calls from 2 to 3 fail from 120 to 240 seconds, not the reverse. |
| `delayed` | An intent reply arrives 1.5 seconds later, without renewing it. |
| `interrupted`, `abandoned` | Drop leaf requests from 2 or 3 respectively. Lose that disk at 202 or 186 seconds, regardless of progress. |
| `no-room` | Give 3 only 128 bytes, too little for the root. |
| `misleading` | Overload 3's downloads. It claims work and, from 182 to 195 seconds, claims a complete root but returns wrong bytes to 2. |
| `return` | Disk 4 sleeps instead until 183. Delay desktop downloads started at the server between 180 and 183 by three seconds. |
| `partition` | Isolate 4 instead, then reconnect it at 205. |
| `second-loss` | Also lose 6 at 184. |
| `last-source` | Lose 4 and 6 together. Both desktops must pull. |
| `edit` | Change one leaf at 390 and allow 80 seconds for propagation. |

A runs the ordinary whole-graph loop. Only an empty desktop seeing two
complete replies and exactly one missing copy tries suppression:

- `jitter` waits a seeded random duration up to 12 seconds.
- `rendezvous` ranks the two introduced volunteers by a hash of the
  root and each pool-local peer name. Only the lower rank waits 12 seconds.
- `intent` makes one local offer for this root and asks the other desktop
  about its offer over the simulated link. If both are active, the lower
  rank withdraws and waits at most the remaining lifetime, counted from
  request start. No renewal. A missing reply grants no preference.

All three recheck before dispatch and on receipt of the verified root,
before staging. To skip work they need fresh complete replies and a
verified read of the three objects from each of three peers. Charge
those reads too. Each check gets five seconds. If evidence fails, proceed
with the ordinary pull. The first fallback can take at most 17 seconds
after the initial probes. Reconcile the local offer against the actual
pass result after flush. Never delete a copy. Only the scorer can see
disk contents, shared sites and future events.

## Five-seed result

Require at least **30% fewer excess replica byte-hours** on each profile.
Select pairs only where A launched surplus work for a real loss. Include
zero-surplus outcomes. Charge every verified extra object above three
until the next inventory change, stopping before any edit. Sum exact
byte-nanoseconds before converting. Test the alternatives in the order
above. Reject any regression across **all** 65 pairs per profile, even
outside that overlap set.

| Profile | Overlap pairs | A byte-hours | Jitter | Rendezvous | Intent |
| --- | ---: | ---: | ---: | ---: | ---: |
| Direct | 45 | 3,814.80 | 675.01 (-82.3%) | 1,112.90 (-70.8%) | 411.48 (-89.2%) |
| Simulated Tor | 34 | 3,478.47 | 726.49 (-79.1%) | 1,052.78 (-69.7%) | 487.10 (-86.0%) |
| Mixed (`dual`) | 45 | 3,814.84 | 675.02 (-82.3%) | 1,112.91 (-70.8%) | 517.12 (-86.4%) |

For those same pairs, count extra launches and redundant payload as in
HE-04. Challenges are additional successful payload bytes, not new
replicas. Control deltas and the busiest single host's bill count sent
plus received bytes over the full measurement window, including edits.

| Profile | Arm | Extra launches | Redundant B | Challenge B | Control vs A, B | Busiest host B |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Direct | A | 105 | 57,155 | 0 | 0 | 30,302 |
| Direct | Jitter | 8 | 7,670 | 178,690 | +37,012 | 36,122 |
| Direct | Rendezvous | 3 | 13,717 | 142,546 | +40,356 | 35,712 |
| Direct | Intent | 8 | 6,304 | 142,546 | +52,170 | 35,712 |
| Simulated Tor | A | 78 | 39,766 | 0 | 0 | 33,161 |
| Simulated Tor | Jitter | 17 | 8,046 | 89,934 | +31,359 | 34,520 |
| Simulated Tor | Rendezvous | 0 | 11,530 | 117,606 | +22,133 | 40,107 |
| Simulated Tor | Intent | 5 | 5,176 | 117,606 | +33,451 | 40,107 |
| Mixed | A | 103 | 54,849 | 0 | 0 | 41,392 |
| Mixed | Jitter | 7 | 7,482 | 171,772 | +35,030 | 45,504 |
| Mixed | Rendezvous | 4 | 13,905 | 135,628 | +41,870 | 44,523 |
| Mixed | Intent | 8 | 6,304 | 135,628 | +52,772 | 44,523 |

Every option increased missing-copy byte-time in 50 direct, 45 Tor
and 50 mixed pairs. All arms met all 70 repair deadlines and five edit
deadlines per profile with no data loss. Of 2,275 reads per arm, one
failed on direct, two on Tor and 50 on mixed links. Mixed results
include 13 runs per arm with too few successes for a reliable 95th
percentile. Also reject longer read tails, more time below two copies
(including reachable and independent copies), loss, unavailability,
missed deadlines or slower edits.

**When A wins:** With staggered shifts on direct links there was no
extra storage to save. Median repair took 60.61 seconds with A versus
69.37, 72.69 and 60.69 respectively. Each alternative spent 1,520 more
control bytes across the five seeds.

**Follow one abandoned offer:** In `runs[]` for `abandoned`, direct,
seed 1000, inspect `result.pairs.intent.candidate`. Disk 3 staged the
root but left at 186 seconds without flushing. Disk 2 dispatched at
192.584 and its verified flush at 192.809 closed all three gaps, not
the earlier reservation. Join `repairs.gaps[].restored_by.pull` to
`repairs.pulls`; `null` means still open. Read `decisions.events` using
`settings.event_columns`. `costs.all_calls` partitions all requests,
including warmup. Failure, retry and coordination bills overlap those
totals. Compare `profiles.<name>.evidence_sha256` across replays.
