# Should hosts check many roots at once?

**Keep the individual probes (A).** Checking up to 16 roots together
reduced the number of round trips substantially on stable catalogs.
But listing the roots still cost more than checking them. No profile
met the 30% control-byte requirement, and some repairs took longer.
Do not advance this factor to [the combined trials](https://github.com/timfpark/collective/issues/468).
This is development evidence only, not a protocol or scorecard change.

## Reproduce

Run at the repository root on synthetic data in memory. No live peers,
user files, Holdout seeds or suite changes. Use new output paths.

```sh
cargo test --locked --release -p collective-sim-cli --bin collective-sim-cli \
  traffic::repair::inventory
cargo build --locked --release -p collective-sim-cli
d=$(mktemp -d "$TMPDIR/he19.XXXXXX")
for pass in first replay; do
  target/release/collective-sim-cli inventory-experiment \
    --output "$d/$pass.json" > "$d/$pass.log"
done
cmp "$d/first.json" "$d/replay.json"
```

The command fixes seeds `10000..=10019`. It replays every run without
the traffic, storage and replica observers. Trace, service, safety and
Stage 2 telemetry must match. A replay is not a sample. Keep the JSON
temporary. Compare `plan_sha256` and `results_sha256` across builds.
Omit `--output` for just the terminal report, including CPU measurements.

## Workloads

**Earlier result:** [HE-06](../../../../scorecard/records/he-06/README.md#screen-for-investigation-not-adoption)
found that even with 1 KiB leaves, repeated content identifiers (CIDs)
accounted for only 3.95% of measured interface traffic on direct links
and 6.82% on simulated Tor. Extend that case by adding 15 cold trees,
not by reducing the read demand or counting discovery as probes.

**Earlier result:** [HE-03](./replica-experiment.md#reading-a-run)
counts actual verified, flushed copies separately from reachable ones.
Extend that distinction to every root and descendant. A claim, even a
fresh one, never earns a copy or authorizes deletion.

Each of five hosts has 10 MiB and runs ordinary whole-graph replication
with a target of three. Start with either one or 16 disjoint public
trees of 15 objects each. Hosts 0, 2 and 4 pin all the trees. Hosts 1
and 3 have only the root objects. They offer the same 35 seeded reads
of the active tree with no read caching, before any edit. On mixed
links (`dual`), the three fiber hosts serve both routes, 1 uses direct
broadband and 3 uses Tor broadband. No route joins 1 directly to 3.

Initial sync is the first 30 minutes: discover by polling, with up to
15 minutes of initial jitter. No initial announcement or charge for
preinstalled bytes. Steady sync is the next 18 hours, including repairs
and edits. Wait three hours between ordinary passes. Times below start
after initial sync.

| Regime | Change from identical |
| --- | --- |
| Identical | Same tracked catalogs on all five; three complete copies and two matching partial inventories. |
| Sparse delta | Edit leaf 2 at hour 8. Announce the new root, retain the old one and allow four hours for propagation. |
| High churn | Lose disk 4 at hour 1 with seven hours to repair. Disk 2 sleeps during hours 2-4 and 8-10. |
| Changed epoch | At hour 4, host 4 forgets its tracking generations but keeps its pins and bytes. Relearn the roots by polling. |
| Disconnected and rejoining | Isolate 4 in both directions from hour 7 to 11, across the same edit as sparse delta. |

## Screen the control first

Run all 600 A cases first. On each seed divide repeated CID bytes by
**all steady interface bytes**, including reads. Count both ends of the
request field only on acknowledged maintenance probes after the first
such mention by that caller to that peer. The ceiling includes all
probes and announcements, not `ListRoots`. Use HE-06's nearest-rank
median and 95% interval against zero (10,000 paired resamples, seed
20261223). Require at least one complete non-tiny cell with median
at least 10% and lower bound above zero. Without one, retain A. Only
complete evidence with every maximum ceiling below 5% warrants a no-go.

Eight cells qualified: identical and changed epoch on all profiles,
plus direct and mixed sparse delta. Unresolved pulls disqualified
simulated Tor sparse delta and direct and Tor rejoining, even with
successful reads. These are gaps in attribution, not missing charges.

| Method | Decision from A |
| --- | --- |
| Exact batches | Test repeated **root** checks. In identical/direct, all 896,000 repeated CID bytes were roots. Keep discovery and individual descendant probes. |
| Compact summaries | Defer. A already skipped descendants on three complete answers. A membership hit cannot distinguish a cached root from a complete tree. |
| Incremental announcements | Defer. All 160 announcement attempts together cost 10,640 bytes per profile across non-tiny cases. Changing discovery is outside this screen. |
| Merkle sets | Defer. No repeated descendant fields in high churn. Comparing trees would add hashes and exchanges to recover fresh answers for only 16 starting roots. |
| Range reconciliation | Defer. The sparse edit adds one root but changes four objects. There is no demonstrated repeated range scan to replace. |

## What changed in the exact arm?

The [adapter](../../src/traffic/repair/inventory/batch.rs) keeps one
page per introduced peer in one simulated public pool. Use the first
16 positions of the ordinary sorted listing. If those names still match,
select only positions with acknowledged probes in the preceding pass.
For two or more, send a 19-byte request: version, selection bits and a
fresh challenge. The responder checks each selected CID with the real
host handler. It returns two bytes per answer plus a 32-byte digest
binding the request, ordered names and replies. This detects a changed
page, not a dishonest host. No permanent inventory identifier or push feed.

Preserve absent, partial and complete. Consume each answer once within
five seconds of dispatch. Never reuse answers on the next listing.
Reserve half the ordinary timeout for fallback. A missing, truncated,
invalid or expired page falls back to individual probes on demand.
Unlisted names, singletons and overflow always use individual probes.
Only the host decides whether to fetch. It still verifies every object.
The enrollment check uses simulation channels, not real authentication.

## Development result

For each profile calculate `1 - sum(exact control) / sum(A control)`
over all 100 non-tiny pairs. Count every transmission and arrival,
including initial sync, listings, probes, announcements, batch calls,
retries, fallback and fanout. Never add overlapping tags again.
Report the observed difference even for inconclusive pairs. Missing
evidence, a zero denominator or a single service, protection, traffic
or safety regression blocks adoption.

| Profile | A control B | Exact control B | Reduction | All interface B, A / exact | Payload B, A / exact | Inconclusive / regressed pairs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Direct | 22,514,898 | 19,317,650 | 14.20% | 57,880,614 / 54,641,756 | 35,365,716 / 35,324,106 | 19 / 63 |
| Simulated Tor | 22,438,890 | 19,336,678 | 13.83% | 58,143,692 / 55,048,050 | 35,704,802 / 35,711,372 | 20 / 81 |
| Mixed | 18,335,616 | 15,953,444 | 12.99% | 54,063,426 / 51,681,254 | 35,727,810 / 35,727,810 | 3 / 67 |

`ListRoots` alone cost A 13,699,810 B direct, 13,714,090 B on Tor and
12,218,680 B mixed. Even removing all A's root probes for free would
save less than 24% of control traffic on each profile. In the exact arm,
individual probes after batch expiry cost 43,016 B, 87,780 B and
54,948 B respectively. These amounts already appear in the totals.

**Initial sync** was identical between arms in every regime. Per regime
over 20 seeds: 488,160 B and 2,960 control round trips direct, 489,280 B
and 2,960 on Tor, 416,880 B and 2,280 mixed. **Steady sync** follows.
Valid counts A seeds eligible for investigation. Shares are percentages
of interface traffic; the ceiling is the largest seed. Trips count
successful exchanges, including negative answers, not failed attempts.

| Regime | Link | Valid | A median [95%] | Max ceiling | A control B | Exact control B | A trips | Exact trips |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Identical | Direct | 20 | 14.76 [14.76, 14.77] | 19.29 | 3,869,760 | 2,882,760 | 17,760 | 3,660 |
| Identical | Tor | 20 | 14.76 [14.76, 14.77] | 19.29 | 3,869,760 | 2,881,710 | 17,760 | 3,645 |
| Identical | Mixed | 20 | 12.29 [12.29, 12.29] | 16.01 | 3,307,680 | 2,551,680 | 13,680 | 2,880 |
| Sparse delta | Direct | 20 | 14.47 [14.46, 14.47] | 19.82 | 4,085,050 | 3,266,050 | 19,120 | 7,420 |
| Sparse delta | Tor | 18 | 14.47 [14.47, 14.48] | 19.83 | 4,081,270 | 3,274,806 | 19,120 | 7,581 |
| Sparse delta | Mixed | 20 | 13.23 [11.75, 13.28] | 18.97 | 3,620,946 | 3,014,816 | 16,506 | 7,821 |
| High churn | Direct | 20 | 0 [0, 0] | 8.91 | 2,877,960 | 2,857,976 | 20,460 | 20,126 |
| High churn | Tor | 20 | 0 [0, 0] | 8.91 | 2,877,960 | 2,883,450 | 20,460 | 20,460 |
| High churn | Mixed | 20 | 0 [0, 0] | 4.75 | 1,878,120 | 1,866,520 | 10,620 | 10,420 |
| Changed epoch | Direct | 20 | 14.82 [14.78, 14.87] | 19.40 | 3,846,240 | 2,859,240 | 17,760 | 3,660 |
| Changed epoch | Tor | 20 | 14.77 [14.76, 14.81] | 19.38 | 3,860,800 | 2,872,750 | 17,760 | 3,645 |
| Changed epoch | Mixed | 20 | 12.29 [12.29, 12.34] | 16.14 | 3,294,240 | 2,538,240 | 13,680 | 2,880 |
| Rejoin | Direct | 2 | 2.00 [1.83, 2.36] | 14.98 | 5,395,088 | 5,010,824 | 38,788 | 33,215 |
| Rejoin | Tor | 7 | 1.66 [1.58, 1.74] | 13.41 | 5,302,700 | 4,977,562 | 37,600 | 32,873 |
| Rejoin | Mixed | 20 | 1.21 [1.21, 1.21] | 9.34 | 4,150,230 | 3,897,788 | 25,900 | 22,293 |

**Service:** Both arms verified all 3,500 non-tiny reads per profile,
met all 20 loss and 40 edit deadlines and lost no data. No corrupt
acceptance, pin eviction or budget violation. But read p95 increased in
42 direct, 31 Tor and 32 mixed pairs. Time below two copies increased
in 20, 18 and 25 respectively. In high churn each departure left 224
objects short. Time from departure to the first repair decision for
any of them had the same median in both arms: 5,760.703 seconds direct,
5,781.546 Tor and 5,770.531 mixed. At least one individual object was
detected later in 20 Tor and six mixed pairs.

| Profile | Median read p95 ms, A / exact | Median time below two copies in edit cases, ms | Slower loss repairs / slower edits |
| --- | ---: | ---: | ---: |
| Direct | 93.877 / 94.038 | 524.83 / 526.75 | 0 / 13 |
| Simulated Tor | 2,826.895 / 2,820.115 | 8,608.45 / 8,640.62 | 19 / 23 |
| Mixed | 2,071.233 / 2,073.070 | 2,048.21 / 2,049.63 | 5 / 24 |

**Tiny catalog:** A tied while only one root was tracked. Including the
second root after edits, A used fewer control bytes in one direct, five
Tor and zero mixed pairs. It tied in 63, 67 and 80. The exact arm used
1.41%, 1.19% and 0.92% fewer bytes in aggregate respectively, not
enough to justify the extra state. No tiny bytes enter the main result.

## Read the evidence

In `inventory_experiment` schema 1, follow `results.cells` by root count,
regime and profile. `screen.shares.subset` is median, low, high.
`a` and `exact` give `initial` and `steady` totals, then `runs` in seed
order. `operations` partitions costs. `overlapping` does not. Each batch
is charged once no matter how many answers were used. Compare `pairs`
and `results.profiles` for individual regressions and the two bill sums.
`detection_ns` follows lost objects in canonical CID order. Null is not
zero. Capture errors name the affected case in `results.errors` and fail
the command, including overflow of the [replica](./replica-experiment.md#joining-the-synthetic-diagnostics)
or [traffic](./traffic-experiment.md#joining-attempts-to-charges) limits.

`hosts` separates ordinary state (736 B per host after initial sync on
16 roots) from the extra history (up to 2,516 B for four peers). These
are canonical names, masks, times and reserved answers, not allocator
sizes. The terminal log separately reports the challenge generator
size and process user plus system microseconds in background task and
responder polls by host slot, summed over each cell. These local samples
include polling overhead, not waits, reader tasks or a prediction of
hardware performance. Unsupported counters are null. Never compare them
as virtual time or include them in replay hashes.

For example, here are the CPU samples in microseconds for identical
catalogs on direct links, 16 roots, 20 seeds. Each host needed 736 B
of ordinary state. The exact arm added 2,516 B of history per host and
one 152 B generator on this build (Rust 1.100.0, `aarch64-apple-darwin`).

| Host | Background, A / exact | Responder, A / exact |
| --- | ---: | ---: |
| 0 | 132,856 / 134,504 | 264,541 / 264,164 |
| 1 | 500,903 / 437,498 | 9,205 / 8,855 |
| 2 | 132,612 / 135,427 | 263,390 / 263,465 |
| 3 | 503,325 / 436,202 | 9,281 / 8,896 |
| 4 | 132,790 / 134,570 | 263,836 / 263,633 |

The two JSON reports matched byte for byte. The ordered plan and results
use compact, sorted-key JSON with exact integers and no trailing newline.

| Field | SHA-256 |
| --- | --- |
| `plan_sha256` | `59473cd7c056c8a6e8a9ef54e048ddef93f1471c8e5b89f3da86fe2f17921330` |
| `results_sha256` | `0feae99b06cf11e66ec449afcce51340a22a029a21795a661547e78f043fea55` |
