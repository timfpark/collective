# HE-06: Which hosting costs warrant an experiment?

**Investigate how long an extra copy stays after a laptop returns.**
In the sleep workload, keeping those copies after the return accounted
for a median 18.73% of the whole 18-hour storage bill on both direct and
simulated Tor links. The corresponding median share of interface bytes
attributable to redundant downloads was **zero**. Restoring access now
and keeping an extra copy later are different decisions.

**Readers drove the traffic bill.** With no event, they accounted for
97.25% of measured interface bytes on direct links, 95.87% on simulated
Tor and 97.09% on mixed links. Even free maintenance would not meet the
direct or mixed traffic targets with this much cold reading.

This [development screen](https://github.com/timfpark/collective/issues/454)
measures the existing whole-graph hosts in memory. It is not a scorecard
milestone, a Full run, a protocol change or evidence of savings.

## Ranked opportunities

Read each row against its own bill. The IDs point to `results.cells`
in the [evidence index](./comparison.json). Entries are **median gross
ceiling / median supported share [paired 95% interval]**, in percent.
Rank by the largest measured subset, not a sum of disk and bandwidth.

| Rank and recommendation | Evidence ID | Disk | Interface traffic |
| --- | --- | ---: | ---: |
| 1. Timing: **proceed** after return | `sleep/direct` | 22.15 / 18.73 [18.72, 18.74] | 18.07 / 0 [0, 0] |
| | `sleep/tor` | 22.04 / 18.73 [13.64, 18.76] | 18.35 / 0 [0, 0] |
| | `sleep/dual` | 22.15 / 18.73 [18.72, 18.74] | 18.50 / 0 [0, 0] |
| 2. Coordination: **inconclusive** | `churn/direct` | 19.41 / 16.63 [16.63, 18.46] | 28.42 / 13.26 [12.89, 14.46] |
| | `churn/tor` | 18.88 / 16.18 [1.60, 16.18] | 27.82 / 11.98 [0, 12.06] |
| | `churn/dual` | 19.41 / 16.63 [16.63, 18.46] | 29.21 / 13.63 [13.15, 14.72] |
| 3. Inventory: **inconclusive** | `small-objects/direct` | Not attributed | 5.15 / 3.95 [3.91, 3.97] |
| | `small-objects/tor` | Not attributed | 8.97 / 6.82 [6.76, 6.93] |
| | `small-objects/dual` | Not attributed | 5.30 / 4.07 [3.97, 4.09] |

Only `sleep/direct` and `sleep/tor` qualify, for disk alone. Mixed
reads failed even without outages. No return meant zero timing credit
in `departure`. Do not overturn [HE-12's no-go on waiting alone](../../../crates/collective-sim-cli/docs/external/absence-experiment.md#five-seed-development-result)
or retire a copy on remote claims ([ADR 0017](../../../docs/adrs/0017-shard-redundancy-placement-and-repair.md)).

All three churn cells had failed reads. In contrast, a departure without
the shared outages had **zero median** competing-transfer share on every
profile. Across 20 seeds, direct had 276 extra launches in churn and none
in departure; simulated Tor had 193 and 35; mixed had 276 and none.
This forced race does not estimate its frequency in the field. Keep
[HE-18's independent repairs](../../../crates/collective-sim-cli/docs/external/coordination-experiment.md#five-seed-result).

Even on small objects, repeated identifiers fell short of 10%. With
8 KiB leaves and no events the subset was just 0.95% direct and 1.90%
on simulated Tor. Some ceilings exceeded 5%, so neither inconclusive
family qualifies for no-go. **Net savings are unknown** for all three.

**Follow-up:** [HE-19](../../../crates/collective-sim-cli/docs/external/inventory-experiment.md#development-result)
extends the small-object screen to 16 roots. Repeated root identifiers
qualified for an experiment, but exact batches missed the total traffic
requirement for control operations on all three profiles.

## Matched costs

Each row has 20 seeds and 700 offered reads. Disk is the community's
time-weighted occupancy. Wire counts both interfaces. The first six
numbers are means per seed. S and W are storage and traffic in GB per
useful GB; W/day is the **same** 18-hour observation divided by 0.75,
not another sample. The last two columns give median paired changes
from the [specified control](#matched-design), with 95% intervals.
Failures and unresolved pulls are counts, not percentages.

| Cell | Disk B | Disk B-hours | Wire B | S | W | W/day | Failed reads / unresolved pulls | Change S | Change W |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `no-event/direct` | 202,766 | 3,649,785 | 662,811 | 3.09 | 10.11 | 13.48 | 0 / 0 | Control | Control |
| `no-event/tor` | 212,192 | 3,819,448 | 693,448 | 3.24 | 10.58 | 14.11 | 0 / 0 | Control | Control |
| `no-event/dual` | 202,766 | 3,649,785 | 630,897 | 3.09 | 9.63 | 12.84 | 37 / 0 | Control | Control |
| `sleep/direct` | 258,994 | 4,661,898 | 796,977 | 3.95 | 12.16 | 16.21 | 0 / 0 | 0.87 [0.87, 0.88] | 2.10 [2.06, 2.11] |
| `sleep/tor` | 264,965 | 4,769,373 | 829,186 | 4.04 | 12.65 | 16.87 | 0 / 0 | 0.87 [0.65, 0.88] | 2.19 [1.69, 2.30] |
| `sleep/dual` | 258,994 | 4,661,898 | 766,669 | 3.95 | 11.70 | 15.60 | 37 / 0 | 0.87 [0.87, 0.88] | 2.11 [2.11, 2.12] |
| `departure/direct` | 195,559 | 3,520,059 | 793,962 | 2.98 | 12.11 | 16.15 | 0 / 0 | -0.09 [-0.10, -0.09] | 2.06 [2.01, 2.06] |
| `departure/tor` | 201,530 | 3,627,534 | 828,179 | 3.08 | 12.64 | 16.85 | 0 / 0 | -0.10 [-0.32, -0.09] | 2.17 [1.66, 2.23] |
| `departure/dual` | 195,559 | 3,520,059 | 763,643 | 2.98 | 11.65 | 15.54 | 37 / 0 | -0.09 [-0.10, -0.09] | 2.07 [2.06, 2.08] |
| `churn/direct` | 238,211 | 4,287,796 | 918,473 | 3.63 | 14.01 | 18.69 | 6 / 1 | 0.72 [0.62, 0.72] | 1.93 [1.90, 2.13] |
| `churn/tor` | 228,064 | 4,105,147 | 916,545 | 3.48 | 13.99 | 18.65 | 6 / 0 | 0.70 [-0.02, 0.71] | 1.84 [0.28, 2.22] |
| `churn/dual` | 238,211 | 4,287,795 | 892,418 | 3.63 | 13.62 | 18.16 | 37 / 0 | 0.72 [0.62, 0.72] | 2.12 [1.92, 2.13] |
| `small-objects/direct` | 29,659 | 533,856 | 159,636 | 3.62 | 19.49 | 25.98 | 0 / 0 | 0.52 [0.52, 0.52] | 9.35 [9.26, 9.53] |
| `small-objects/tor` | 31,200 | 561,592 | 190,881 | 3.81 | 23.30 | 31.07 | 0 / 0 | 0.52 [0.52, 0.60] | 12.86 [12.37, 13.17] |
| `small-objects/dual` | 29,659 | 533,856 | 154,957 | 3.62 | 18.92 | 25.22 | 37 / 0 | 0.52 [0.52, 0.52] | 9.31 [9.22, 9.45] |
| `retention-keep/direct` | 219,538 | 3,951,676 | 729,195 | 3.13 | 10.40 | 13.87 | 0 / 1 | 0.02 [0.02, 0.02] | 0.20 [0.19, 0.24] |
| `retention-keep/tor` | 228,956 | 4,121,206 | 778,761 | 3.27 | 11.11 | 14.82 | 0 / 1 | 0.02 [0.02, 0.02] | 0.46 [0.41, 0.50] |
| `retention-keep/dual` | 220,081 | 3,961,452 | 707,385 | 3.14 | 10.09 | 13.46 | 37 / 4 | 0.02 [0.02, 0.08] | 0.49 [0.21, 0.57] |
| `retention-unpin/direct` | 219,518 | 3,951,326 | 723,659 | 3.22 | 10.60 | 14.13 | 0 / 1 | 0.08 [0.08, 0.08] | 0.19 [0.19, 0.20] |
| `retention-unpin/tor` | 228,936 | 4,120,856 | 770,345 | 3.35 | 11.28 | 15.05 | 0 / 1 | 0.08 [0.08, 0.08] | 0.17 [0.17, 0.17] |
| `retention-unpin/dual` | 220,061 | 3,961,102 | 701,849 | 3.22 | 10.28 | 13.71 | 37 / 4 | 0.08 [0.08, 0.08] | 0.19 [0.18, 0.19] |

All 420 observations passed safety and replay. No permanent object loss,
late repair wave, missed edit deadline or skipped retirement. Failed
reads occurred on 17 seeds per mixed cell, five direct churn seeds and
six simulated Tor churn seeds. Do not interpret their lower traffic as
successful service. The unresolved counts are HE-04 classifications,
not missing charges.

### Follow the bill

These are per-seed means. On `no-event/direct`, 644,583 B of reads plus
18,228 B of maintenance (10,020 B listing roots and 8,208 B probing)
explain the measured traffic. Another 151,127 B went over the interfaces
in warmup, including 147,755 B of initial synchronization. Initial work
in the measured window was zero across the matrix.

Of 584,818 B in repeat fetch attempts on `no-event/direct`, **all**
were reads (567,913 B successful). HE-01 marks a later fetch by the same
caller for the same CID, even on a different read. None of the primary
cells charged a same-peer GET retry. The operation totals still include
every attempt. A failed call can cost bytes even when a read succeeds.

On `departure/direct` 141,524 B went to actual loss-related pulls,
including 132,708 B of successful downloads that filled missing slots.
On `sleep/direct` the same 141,524 B went to apparent shortages, with
**no disk loss**. Of that, 8,816 B were also inventory. On `churn/direct`
competing pulls overlapped inventory by 16,781 B. The two pull classes
are disjoint; their supported downloads do not include probes. Count
unseen holders separately: across the sleep decisions, 291 observations
direct, 273 simulated Tor, 291 mixed. These are not distinct disks.

On `no-event/direct` the 3,649,785 B-hours comprise 3,561,062 of current
content, 87,463 of framing and links and 1,260 of local records. Equally:
3,625,128 required + 23,397 extra + 1,260 local. Of 2,416,752 pinned
B-hours, 1,208,376 were also volunteered. None of those were extra.
After departure the direct bill fell **below** the three-copy requirement
because it included 107,034 missing B-hours, not because storage improved.

On `retention-unpin/direct` reads, edits and maintenance cost 644,583,
50,437 and 28,639 B. Of 59,016 surplus B-hours, 33,869 were intentional
volunteer copies. The old content spent 124,928 B-hours as history.
After retirement 26,813 B remained for five hours (134,063 B-hours).
Removing useful bytes after grace raised both ratios despite slightly
lower absolute bills. A local orphan need not be retired everywhere:
`retention-unpin/dual` had 26,813 B retired-only, 26,326 B confirmed
orphaned locally and 25,494 B in both sets. Match by disk and CID.

## What if all avoidable work were free?

**Structural cost.** Each initial 15-object tree had 280 B of leaf
framing, 490 B of visible links and 826 B of other branch bytes, no
shard index. That's 1,596 B on 65,536 useful B or on only 8,192 B.
Both direct controls also kept 70 B of durable local records and ended
with 385 protocol index entries and 3,260 B of protocol state. The last
two are diagnostics, not additional durable bytes.

**Required work.** For disk, price continuous target coverage of the
distinct active objects plus only pins above target (none here). Ignore
all local overhead, other surplus and unreclaimed bytes. For traffic,
charge the two ends of every raw cold path, no search, request framing,
failure, retry or repair. Require full service even where reads failed.
Initial sync costs at least two times one copy, 134,264 B (19,576 B
small), **outside** measurement. Each edit needs two remote copies of
8,791 new B, another 35,164 interface B. No charge for unchanged objects.

| Workload | Minimum read + edit B | S at target | Minimum W | Same W/day |
| --- | ---: | ---: | ---: | ---: |
| No event, sleep, departure, churn | 615,370 | 3.073 | 9.390 | 12.520 |
| Small objects | 113,610 | 3.584 | 13.868 | 18.491 |
| Keep | 650,534 | 3.083 | 9.282 | 12.376 |
| Unpin | 650,534 | 3.057 | 9.529 | 12.706 |

Compare like units and windows only. The [provisional targets](../../thresholds.json)
for `full-correlated-failure` (three copies, 18 hours) are S / W / W/day:
direct **3.3 / 5.5 / 7.5**, simulated Tor **3.5 / 16 / 21**, mixed
**3.3 / 6.5 / 8.5**. With these paths and demand, small objects exceed
every storage target at continuous coverage. Every direct and mixed
traffic bound exceeds its target. The Tor bounds do **not** establish
infeasibility, even though measured small-object traffic missed both
targets. These are counterfactual limits for this layout and cache
policy, not scores for the much larger reference workload.

### Separate HE-05 Smoke controls

Five paired seeds `1000..=1004`, 440 seconds per case. Direct and Tor
are median durable B-hours. The last two columns are median **paired
changes** from direct, varying one setting on direct only. Tor changes
several settings together. These controls do not enter the screen.

| HE-05 case | Direct | Simulated Tor | Timeout 5 s to 15 ms | Check interval 90 s to 30 s |
| --- | ---: | ---: | ---: | ---: |
| `no-churn` | 3,601.767 | 3,601.767 | 0 | 0 |
| `sleep` | 4,566.826 | 5,350.728 | -965.060 | +161.111 |
| `permanent-loss` | 3,420.810 | 4,204.711 | -965.060 | +161.111 |
| `simultaneous-repair` | 4,114.180 | 3,850.179 | -1,658.430 | -0.011 |

The short timeout failed **175/175 reads per case** and missed all five
repair deadlines in each loss case, leaving 75 object shortfalls each.
In table order, direct failed 0, 1, 1 and 1 reads; Tor failed none;
the shorter interval failed 0, 2, 2 and 1. No other displayed arm
missed a repair deadline. There is no mixed HE-05 result.

## What counts

**Earlier result:** [HE-04](../../../crates/collective-sim-cli/docs/external/repair-experiment.md#read-the-bill)
separates local decisions from actual copies. Extend that join through
retirement. A failed probe does **not** establish permanent loss. Only
the scorer sees disk contents, shared sites and future returns.

**Earlier result:** [HE-05](../../../crates/collective-sim-cli/docs/external/sensitivity-experiment.md)
found that changing a timer could leave less on disk by failing work.
Extend the accounting to post-return storage. Keep its 440-second timer
controls separate, with no daily rates or mixed-network estimate.

| Source | Charge in this report |
| --- | --- |
| [HE-01 traffic](../../../crates/collective-sim-cli/docs/external/traffic-experiment.md) | Honest bytes sent **plus** received. Join both ends by attempt ID. Cut increments at warmup. Read, initial placement, edit and maintenance partition the bill. Operations partition it again. |
| [HE-02 storage](../../../crates/collective-sim-cli/docs/external/storage-experiment.md) | Integrate current content, older active content, framing and links, local records and unreclaimed retired objects. Pins and volunteer commitments overlap. Reject unknown charges. |
| [HE-03 replicas](../../../crates/collective-sim-cli/docs/external/replica-experiment.md) | Count each distinct required object once at its encoded length. Active object time equals three copies minus deficits plus surplus. Allocate slots to pins first, ordinary copies next and unpinned volunteers last. A sleeping copy counts. |
| HE-04 repairs | Count a residence from verified flush, not receipt. Reassign extra slots when holdings change. Only a real departure gap gets loss-recovery credit, not a whole repair window. End the requirement at retirement, not the end of logical grace. |

### Matched design

The [fixture](../../../crates/collective-sim-cli/src/traffic/repair/breakdown/fixture.rs)
uses the [Smoke](../../../scenarios/smoke/stage2-edits-and-departures.json)
20 hosts, 10 MiB budgets, disabled caches and eight-leaf public tree.
Use the 30-minute warmup, 18-hour window and three-hour check interval
of [the three-copy reference](../../../scenarios/full/full-correlated-failure.json),
not its hosts or demand. Pin disks 0 and 2. They and 4, 6 and 7 reconcile;
2 also volunteers for tracked roots. Discover by polling, with initial
jitter up to 15 minutes, not by announcing the initial root. This leaves
one copy to synchronize. Spread the same 35 cold reads per seed by
multiplying offsets from warmup by 600. All precede the edit.

| Workload | Change from paired control, hours since warmup |
| --- | --- |
| `no-event` | 8 KiB leaves. No change after initial placement. |
| `sleep` | From `no-event`, disk 2 sleeps from hour 1 to 5. |
| `departure` | Instead of sleeping, 2 leaves permanently at hour 1. Allow seven hours for repair. Compare with `no-event`. |
| `churn` | Add two shared outages of 4, 6 and 7 to `departure`, hours 2-4 and 8-10. |
| `small-objects` | From `no-event`, reduce each leaf to 1 KiB. Same paths and read count, not the same useful bytes. |
| `retention-keep` | From `no-event`, edit leaf 2 in place at hour 8. Allow four hours to propagate. Keep both editions. |
| `retention-unpin` | From `retention-keep`, unpin the first edition at hour 13 without collection. Remove its unique logical bytes at hour 14. |

### Screen for investigation, not adoption

Before replay, fix all cells and [these mappings](../../../crates/collective-sim-cli/src/traffic/repair/breakdown/report.rs).
For each seed, divide by **all** measured interface bytes or **all**
durable byte-time in that cell. Each charge appears at most once per
family. Never sum the ceilings. No alternative has run in this matrix.

| Family | Gross diagnostic ceiling | Supported subset to investigate |
| --- | --- | --- |
| Timing | Automatic pulls when three durable copies already existed and a sleeping holder later returned with the same bytes. Count probes, transfers and resulting surplus. | Only redundant successful transfers. Separately, excess storage after the returns, even if the download filled an accessible slot at the time. |
| Coordination | All contenders when pending repairs already covered the actual deficit, including the extra launch. Count their calls and resulting surplus. | Only successful redundant downloads in those races and their excess storage. Do not assume the last starter lost the race. |
| Inventory | All encoded `HasObject` probes and root announcements, including retries and replies. Root listings are discovery. | Repeated identifier fields on both interfaces of acknowledged maintenance probes to the same peer by the same caller in this window. Leave the first mention, version and every fresh reply. Unseen holders are not bytes saved. |

Apply HE-04's redundancy exclusions: no pins, volunteers, unresolved
outcomes, last independent paths or transfers filling accessible slots.
For storage require the first three copies still accessible from the
observer on at least two sites (adjacent slots share one). Count no
required residence. This is a subset of **observed charges**, not a claim
that a safe policy can remove them. In particular, repeating a content
identifier (CID) does not prove an old answer is still valid.

Use 20 paired development seeds `10000..=10019` on each profile. Use
[paired statistics](../../../crates/collective-sim-cli/src/compare/stats.rs)
on exact ratios: nearest-rank median and percentile 95% interval from
10,000 paired resamples, seed 20261223. Compare cost ratios with their
control **within seed**; compare each subset share with zero. A replay
adds no sample. Intervals are per cell, not simultaneous guarantees.

Proceed to investigate if a subset median reaches 10% with lower bound
strictly above zero on a complete cell. Exclude cells with failed reads,
missed repairs or edits, lost objects, incomplete retirements or unresolved
pulls from qualification, not from reporting. No-go requires every
relevant ceiling below 5% even at its largest seed, with complete evidence.
Otherwise report inconclusive, including undefined shares. Stricter
downstream safety and evidence gates still apply.

## Run the comparison

Run at the repository root on clean measurement revision
`283cb4c83ad3b7d3c93ee99ccb90ce4ab98e72a7`, Rust 1.100.0
(`0ef1bc386`), `aarch64-apple-darwin`. Use one executable and fresh
paths. Keep raw observations temporary. No Holdout runs.

```sh
cargo build --locked --release -p collective-sim-cli
d=$(mktemp -d "$TMPDIR/he06.XXXXXX")
sim=target/release/collective-sim-cli
for pass in first replay; do
  "$sim" hosting-breakdown --output "$d/$pass.json"
  "$sim" sensitivity-experiment --seeds 1000..=1004 \
    --output "$d/timers-$pass.json"
done
cmp "$d/first.json" "$d/replay.json"
cmp "$d/timers-first.json" "$d/timers-replay.json"
shasum -a 256 "$sim" "$d/first.json" "$d/timers-first.json"
```

The [driver](../../../crates/collective-sim-cli/src/traffic/repair/breakdown/mod.rs)
freezes the schedules, ordered demand, budgets, profiles, rules and
targets before the first simulation. It checks the source file hashes
against locked provenance, never using baseline measurements. Each
observation must match a fresh unmetered run including trace, telemetry,
scores and safety. Keep the limits of 32 hosts, 512 boundaries, 4,096
sparse diagnostics and 65,536 attempts or repair events per run. Fail
on overflow, mismatched inputs, missing cells or unreconciled totals.
Publish only a complete index of at most 128 KiB to a new path.

### Evidence index

Both independent regenerations matched byte for byte. The file hashes
include the executable identity; a different build need not match them.

| Artifact | Bytes | SHA-256 |
| --- | ---: | --- |
| Release executable | 21,626,448 | `89409a95a286776bc6dfe9ac0fc5bb59225e6b41fa2c6b35a2edd4075c31bc84` |
| [HE-06 comparison](./comparison.json) | 114,542 | `b4059027c934c60563119d58f1515c8d0ed3e2cde242395b3d88350e4231d3f0` |
| HE-05 Smoke, temporary | 689,353 | `c5989b890765052d2cb4b55519b091e764981b78dcdbf4ec4d3cd91a656d5b12` |

For HE-06 across builds, compare `plan_sha256` and `results_sha256`.
Use compact sorted-key UTF-8 JSON without a newline, preserving integers.
`plan.inputs` pins both source files, all profiles, the ordered workload
array and, per case, the ordered array of derived manifest hashes.
`plan.targets` pins the threshold file. `observations_sha256` hashes
the ordered array of hashes of `[seed, trace_fingerprint, trace_events,
totals]` for that cell.

Read `series` against `results.columns` in `plan.inputs.seed_ids` order.
`totals` sums all 20 observations. Divide byte-nanoseconds by
3,600,000,000,000 for byte-hours and by 20 for per-seed means. Useful
byte-time is constant across seeds within each cell. Count calls and
unseen or unresolved observations over the whole run, extra launches
at measured decision time and bytes in the indicated window. For the
bootstrap use the workload and profile from the cell ID, dimension
`he-06` and the exact metric key in `shares` or `paired_change`.
Check the published reductions without simulating:
`node --test tools/tests/hosting-breakdown.test.js`.

For HE-05 group `runs` by `key.fixed.case`, order by `key.fixed.seed`
and read `result.controls` and `result.pairs.<factor>.delta.durable_byte_ns`.
The SHA-256 of the ordered array of `[key.input_sha256, result]` in
file order, excluding build identity, is
`0b61437cb729f40a5bfead064f5e82f97a83c9a34f9f7bcd58b877e0a431bc1b`.
