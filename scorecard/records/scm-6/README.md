# SCM-6: can a reader keep 10,000 snapshots joined?

**Inconclusive. Keep eight joins and block [#505](https://github.com/timfpark/collective/issues/505).**
The catalog verified 10,000 distinct roots in simulation without adding
traffic to a two-archive read. Real owners were rehearsed only through
1,000. One shutdown missed the relative allowance. Neither idle memory
test at 10,000 has a result. [Proposed ADR 0048](../../../docs/adrs/0048-snapshot-membership-verdict.md)
requires human review. This is advisory evidence, not a Stage 2 input.

**Earlier result:** This extends the [SCM-4 rehearsal](../../../crates/collective-sim-cli/docs/external/membership-benchmark.md#one-rehearsal-not-qualification)
with a fresh run on the same revision as SCM-5. Do not pool builds.
See [#504's partial evidence scope](https://github.com/timfpark/collective/issues/504#issuecomment-8293036857).

## What counted

Apply [ADR 0045](../../../docs/adrs/0045-joined-snapshot-membership.md#how-to-decide)
to [SCM-5 simulation](../../../crates/collective-sim-cli/docs/external/membership-experiment.md)
and [SCM-4 machine observations](../../../crates/collective-sim-cli/docs/external/membership-benchmark.md)
separately. Both use the actual in-memory catalog. Count verified
directory receipts, not generated metadata, subsequent rejoins or
simultaneous readers. Initial setup fetched one root per join, no children.

| Run | Requested roots | Ordered observations per case | Control |
| --- | --- | --- | --- |
| SCM-5 Full | 0, 1, 2, 8, 9, 100, 1,000, 10,000 | 10000 through 10019 on each of `direct` and simulated `tor` | Modeled eight slots through 8 |
| SCM-5 stress | 100,000 and 1,000,000 | 1000 on each profile, prefixes only | Unsupported |
| SCM-4 Smoke | 0, 1, 2, 8, 9, 1,000 | 1000 then 1001 for each owner mode: foreground host and standalone | Real slots through 8, control first then catalog first |

At eight, both drivers checked a ninth: the slots refused locally and
the catalog verified one more root. Above eight there is **no control
cost or comparative gain**. Zero roots tests the empty owner, not a
zero-time page. Never count requests, auxiliary owners, retries or
replays as more seeds. No mixed network, Holdout or human trials.

## Simulated reads

Each broadband profile completed 160 catalog runs and 80 controls.
Each variant replayed its own trace and observations internally. Full
and stress also reproduced byte for byte in fresh processes. Pair by
population, phase, cache state and seed within a profile. All 380
common phase pairs per profile matched on outcomes, read requests and
wire bytes, including failures. The ninth-admission probes are separate.
The 380 pairs reuse the same 20 seeds.

All 66 comparable measures per profile (36 latency, 30 traffic) had
20 zero differences each, catalog minus control. First-page p95 stayed
within +10%, including zero staying zero. Median change and 95%
bootstrap interval were 0 [0, 0], two-sided Wilcoxon `p = 1`. No
[gain](../../../crates/collective-sim-cli/docs/internal/scoring.md#compare-paired-seeds):
that needs 10% median improvement, a 95% interval excluding zero
(10,000 resamples, seed 20261223) and `p < 0.05`.

After root-only admission and 60 idle seconds, clear the cache before
each pattern. Run 16 reads with a virtual day after eight, outside the
latency. All 16 verified in every case. Cold lacks both root and file;
warm has both. With two or more names, `switch` opened `town` and
`music` eight times each: two cold opens, then 14 local repeats at
**zero virtual time**, not zero CPU cost. At 10,000 the 16 uniform
reads were all cold: warm p95 is missing, not zero.

Each row shows per-seed read requests / wire bytes and object hits /
refetches, identical on both networks. Use nearest-rank p95 to verified
delivery per seed, then the median / p95 / worst of 20 such values in
**virtual milliseconds**. Identical rows share a line, not a sample.

| Pattern | Roots | Calls / B | Hits / refetches | Direct | Simulated Tor |
| --- | ---: | ---: | ---: | ---: | ---: |
| All three | 1 | 2 / 383 | 30 / 1 | 44.219 / 46.625 / 46.952 | 956.443 / 982.013 / 988.749 |
| Switch | 2 through 10,000 | 4 / 609 | 28 / 2 | 44.863 / 46.625 / 46.952 | 964.053 / 982.013 / 988.749 |
| Uniform and skewed | 2 | 4 / 609 | 28 / 2 | 44.780 / 46.542 / 46.869 | 964.136 / 981.930 / 988.666 |
| Uniform | 8 | 14 / 2,288 | 18 / 7 | 45.933 / 46.631 / 47.253 | 977.605 / 988.666 / 995.517 |
| Uniform | 9 | 14 / 2,288 | 18 / 7 | 45.907 / 46.594 / 47.201 | 972.367 / 988.718 / 998.622 |
| Uniform | 100 | 26 / 4,212 | 6 / 13 | 45.959 / 46.631 / 47.253 | 962.578 / 987.342 / 988.718 |
| Uniform | 1,000 | 30 / 4,860 | 2 / 15 | 46.015 / 46.631 / 47.253 | 970.942 / 985.818 / 988.718 |
| Uniform | 10,000 | 32 / 5,184 | 0 / 16 | 46.017 / 46.631 / 47.253 | 970.942 / 985.818 / 988.718 |
| Skewed | 8 | 10 / 1,640 | 22 / 5 | 45.403 / 46.542 / 46.869 | 969.434 / 988.666 / 991.613 |
| Skewed | 9 | 10 / 1,581 | 22 / 5 | 45.393 / 46.542 / 46.869 | 972.957 / 991.582 / 991.807 |
| Skewed | 100 through 10,000 | 12 / 1,905 | 20 / 6 | 45.880 / 46.631 / 47.253 | 972.957 / 991.582 / 991.807 |

For the two-archive switch, the middle half was 43.903 to 45.775 ms
direct (worst seed 10010) and 954.378 to 974.027 ms on Tor (10001).
At 10,000, setup alone used 10,000 calls and 2,340,076 B. Median
setup wait was 221.232 s direct and 2,653.986 s on Tor. Median switch
wait was 88.297 and 1,908.281 ms respectively. More distinct pages,
not idle names, drove the extra uniform misses. No in-wave evictions
in these patterns. The 10,000 evictions before `switch` were deliberate.

### Contention and failures

Count all attempts. Censor p95 below 95% completion. Of 75 possible
paired measures per profile, nine had no latency comparison: four
censored overall p95s below and five empty cold or warm subsets.
Never score a refusal, delay or cancellation as a fast verified read.

- At two and eight (and catalog-only above eight), two reads waited
  concurrently. A third returned busy without dialing. `music` finished
  before the delayed `town`, then `town` reopened locally (3/4 verified).
  At 10,000 their cold medians were 44.778 and 144.778 ms direct,
  965.516 and 1,065.516 ms on Tor. Waits overlap.
- At two, the walkthrough verified 6/11 including a directory. It
  rejected corruption, distinguished two unavailable reads from proven
  absence and refused the departed name. Churn verified 7/10: one
  busy, one leave with cancellation and one interrupt. Drain took zero
  virtual time after the wait. Reusing `town` discarded the old reply;
  `music` still finished. Walkthrough and churn respectively charged
  10 calls / 1,049,444 B and 8 / 652 B for reads, plus 2 / 223 B
  **each** for the independent share.
- With only 276 B of cache, a pinned root blocked admission. After
  release, 3/3 reads verified with three evictions and two cache
  bypasses. Evicting one shared object removed both claims without
  losing either version (4/4 reads, one refetch). No in-use eviction.

### Stress stops

Both requested sizes generated all metadata. Each profile got these
same results for **each** request, not four independent seeds. Only
root admission, idle and status ran. Neither prefix earns a score.

| Catalog budget | Verified | Stop | Peak catalog / bookkeeping / raw B | Evictions |
| --- | ---: | --- | ---: | ---: |
| 16 MiB | 65,536 | `catalog_budget`, next reservation refused before dialing | 16,093,619 / 14,325,049 / 12,976,204 | 0 |
| 1 GiB retry | 70,000 | `verified_prefix_cap`, no more roots offered | 32,182,707 / 14,325,049 / 12,976,206 | 4,464 |

The [indexes](../../../crates/collective-fs/src/draft/membership/index.rs)
charge replacement capacity while old buffers can still be live.
Refusal left the owner unchanged. The retry raised only the metadata
budget. Cache eviction lost no names. Neither stop is a membership limit.

## Machine rehearsal

Apple M5 Max, 18 cores, 128 GiB, **macOS 26.7.5**, not the 26.7.4
reference. All 40 fresh primary trials completed. Smoke waits 10 ms
idle and substitutes 10 ms for the day. Both arms use private trial
control over real processes, not shell startup. A host confirms the
staged join with the client. Standalone joins at the prompt and has a
separate share owner.

Cold fetched the root and page. The immediate warm repeat made no
request. Times through checked delivery are **microseconds**, control
to catalog, p50/p95 (just min/max for two trials). The last column is
the largest p95 rise among bounded common checkpoints, not a paired
median. Dashes indicate no reads or unsupported comparisons.

| Owner | Roots | Cold | Warm | Largest rise (us) |
| --- | ---: | ---: | ---: | --- |
| Host | 0 | - | - | Idle stop +1,144.9 |
| Host | 1 | 1097.9/1172.2 to 1004.5/1105.4 | 100.0/100.2 to 91.9/93.5 | Status +1,680.0 |
| Host | 2 | 1636.4/1647.2 to 1078.5/1649.4 | 110.6/116.2 to 78.8/3621.0 | Warm +3,504.8 |
| Host | 8 | 1590.1/2108.8 to 1159.0/1675.0 | 117.0/157.2 to 76.0/94.9 | Active stop +1,695.7 |
| Host | 9 | - to 1325.1/1675.9 | - to 74.5/96.5 | - |
| Host | 1,000 | - to 1375.5/1695.5 | - to 80.7/97.8 | - |
| Standalone | 0 | - | - | Idle stop +1,373.2 |
| Standalone | 1 | 1416.1/1563.0 to 1323.4/1725.0 | 112.5/122.9 to 86.6/94.9 | **Active stop +5,600.1** |
| Standalone | 2 | 1668.3/1693.4 to 1672.5/1742.9 | 118.6/125.6 to 131.9/135.6 | Idle stop +1,286.5 |
| Standalone | 8 | 1157.6/1562.5 to 1603.4/1650.8 | 96.8/104.1 to 90.6/104.2 | Drained stop +2,532.8 |
| Standalone | 9 | - to 1534.4/1584.5 | - to 81.7/88.8 | - |
| Standalone | 1,000 | - to 1614.9/1643.0 | - to 87.3/99.6 | - |

All 238 bounded catalog p95s fit the absolute limits. **93/94** matched
p95s fit control plus the greater of 10% or 5 ms (0.1 ms for lookup).
Standalone `shutdown_active` at one rose from 5,378,583 to 10,978,667 ns
against 10,378,583 ns allowed. Paired changes in ID order: +5,600,084
and +2,733,917 ns. This would reject on the required Full comparison.
It is a non-reference warning, not a safety failure or a qualifying test.

All 16 traffic pairs matched including late bytes. For example, at
eight each trial charged 38 read requests, 14,812 B plus 133 B late,
and separately 3 requests / 962 B for `notices`. At 1,000 the catalog
charged 56 reads / 21,924 B plus 133 B late and the same share cost.

### Lookup and memory

For 0, 1, 2, 8, 9 and 1,000 names, maximum comparisons per point
lookup were 0, 1, 2, 4, 5 and 11 in both modes. At 1,000 the slowest
alias / root lookups took 750 / 1,334 ns host and 709 / 1,958 ns
standalone, including hits and misses before I/O. The control lacks
comparison counts, isolated root lookup, detail, prefix and paged listing.
The separate [in-memory test](../../../crates/collective-fs/tests/membership.rs#L607)
bounds a hit plus a miss at 10,000 by 30 comparisons per index. That
is neither a timed owner observation nor a bound on insertion or listing.

At 1,000, p50/p95 in microseconds. Full enumeration has no latency floor.

| Catalog checkpoint | Host | Standalone |
| --- | ---: | ---: |
| Status during stall | 58.8/62.3 | 125.7/130.8 |
| Reader detail during stall | 63.7/67.8 | 61.1/66.3 |
| First 128 during stall | 73.1/79.3 | 70.0/74.9 |
| All aliases | 301.0/303.6 | 297.4/331.7 |
| Join | 282.2/346.3 | 255.5/260.7 |
| Leave during stall | 111.0/118.2 | 111.1/116.4 |

Worst resident set size (RSS) in bytes per checkpoint, not differences
of maxima. Owner CPU is cumulative through drain, p50/p95 microseconds.
At these sizes, post-churn, post-leave and peak RSS maxima coincided.

| Owner | Roots, arm | Empty | Idle | After leave / peak | CPU |
| --- | --- | ---: | ---: | ---: | ---: |
| Host | 8 slots | 8,814,592 | 9,682,944 | 10,256,384 | 14,567/16,104 |
| Host | 8 catalog | 8,814,592 | 9,273,344 | 9,912,320 | 14,181/14,463 |
| Host | 1,000 catalog | 8,814,592 | 10,420,224 | 10,960,896 | 144,184/151,576 |
| Standalone | 8 slots | 7,766,016 | 9,256,960 | 9,715,712 | 12,898/12,966 |
| Standalone | 8 catalog | 7,880,704 | 8,683,520 | 9,175,040 | 12,933/13,176 |
| Standalone | 1,000 catalog | 7,880,704 | 9,748,480 | 10,158,080 | 135,623/137,108 |

At 1,000, worst incremental RSS per join above the lower of bare and
empty RSS was 1,737 B host and 2,147 B standalone, including raw bytes.
The idle catalog charged 195,144 B, cache indexes 189,452 B
and raw roots 198,076 B. After leave the first two still held capacity
(160,144 and 136,448 B), but no names, objects, claims or work remained.
The separate offer charged 151 B plus 4,304 B metadata. The largest
delivery buffer reported across Smoke including fault owners was 2 MiB.

**The shared 16 MiB raw cache is not a process limit.** The trial
separately allowed 16 MiB each for catalog, bookkeeping and serving.
At 10,000, simulated high-water charges for catalog, bookkeeping and
raw bytes were 4,026,803, 3,585,337 and 1,980,076 B. One verifier
reserves 32 MiB and two reads up to 576 MiB each. Peak reserved work
was 1,152 MiB, not allocated RSS. Local control allows 16 exchanges
at 256 KiB each, with 16 KiB bodies and at most 128 names per page.
These are experimental budgets only.

**Missing:** no dedicated reference run or reviewed `--heap-probe`.
Live heap and its increment excluding raw bytes are `null`
(`no_live_heap_profiler`). Neither RSS nor catalog charges substitute.
Neither the 480 Full trials (20 per supported case, 60 seconds idle)
nor machine stress (30 minutes or 4 GiB aggregate peak per probe) ran.
No wall measurements at 100 or 10,000, no machine stress prefixes and
no verdict on either [per-binding limit](../../../docs/adrs/0045-joined-snapshot-membership.md#reference-machine-limits).

## Safety and the two-collection task

No observed safety veto, including stress. Idle and local controls
made zero peer calls and sent zero bytes. Catalog tasks / descriptors /
listeners stayed at 2 / 12 / 1 for the host with the offer and
0 / 11 / 0 for the standalone reader, with no idle TCP connections.
The drivers checked drain, budgets, exact paths and replies. Slow,
disconnected and revision-changed listings stopped incomplete after
128 names at 1,000 in both drivers and 10,000 in simulation.
Reject any idle reader resource or traffic, wrong or stale read, lost
name, location or pin, accepted corruption, false absence, incomplete
success, unauthorized service, budget overrun, leak or replay drift.
The trial control interface does not test the whole interactive prompt.

The [shared task](../../../docs/adrs/0028-browsing-joined-collections.md#how-to-check-the-decision)
checks `town/page-07.txt` (`1890\n`) and `town/music/page-07.txt`
(`Band\n`) at the town root, not `music/page-07.txt` (`Waltz\n`) at
the music root. Status and alias listings stay local. After `leave town`,
`music` still opens locally and an independent visitor still gets
`9-12\n` from `notices/hours.txt`, never reader-only data.

This overlap does not change [#488](https://github.com/timfpark/collective/issues/488)'s
two-collection `ease_of_use` rubric or the single-collection
[`public-preview-v1` control](../../../scenarios/walkthrough/README.md#run-the-installed-preview).
[`membership-v1`](../../../crates/collective-sim-cli/docs/external/membership-experiment.md#compare-revisions)
is `opening_speed`: `switch_p95_ms` over 16 reads for the same arm
across revisions, not this within-build comparison. No human time,
actions or comprehension inferred. No schema or threshold change.

## Reproduce the comparison

Use clean `bad276b17da31cafb17fdc26861719d3ab0d709c`, runner and
simulator 0.1.0, `rustc 1.100.0 (0ef1bc386 2026-11-09)` on
`aarch64-apple-darwin`. Run from the repository root. Substitute actual
hardware. Smoke briefly offers synthetic public files to this machine
over loopback. Do not install the binaries or publish raw reports.

```sh
set -eu
umask 077
test -z "$(git --no-pager status --porcelain)"
d=$(mktemp -d "$TMPDIR/scm6.XXXXXX")
cargo build --locked --release --target-dir "$d/build" \
  -p collective-cli -p collective-sim-cli --bins \
  --features collective-cli/membership-trial
sim="$d/build/release/collective-sim-cli"
owner="$d/build/release/collective"
"$sim" membership-benchmark smoke --owner "$owner" \
  --hardware 'Apple M5 Max, 18 cores, 128 GiB, macOS 26.7.5' \
  --rustc "$(rustc --version)" --output "$d/smoke.json" > "$d/smoke.md"
for mode in full stress; do
  "$sim" membership-experiment "$mode" --output "$d/$mode.json"
  "$sim" membership-experiment "$mode" --output "$d/$mode-replay.json"
  cmp "$d/$mode.json" "$d/$mode-replay.json"
done
shasum -a 256 "$sim" "$owner" "$d"/*.json
```

Both v1 reports matched on revision, release driver, lock and toolchain.
SHA-256 prefixes: `Cargo.lock` `526d1878187a`, toolchain `2005a6440b4c`,
direct `f2574ac3d27e`, Tor `b8a3115014ba`. Each plan hashes the ordered
array of `populations[].workload` as `workload_sha256`. Recompute that
and `plan_sha256` over compact sorted-key JSON without a newline.
Rebuilds can change executable and report hashes. Only compare exact
replays of simulation with the same executable, not machine timings.

| Artifact | SHA-256 |
| --- | --- |
| `collective-sim-cli` executable | `c38f5f0a14e5ac9aa6e482cda3d9554650bcbaec733f9a54234ccc8f7285fb5b` |
| Trial owner | `060481ae493267f9b6548e67dfc9e902b06af20aadc84b7d0c82efe04797dee7` |
| Full plan | `1bc8d12fbe58058344b714d7671d1773f3359b4b805956e42de3db3f58fb1e3d` |
| Full workload | `85bf87c8dedf3619be277b73a1bff09bf13bc08406583522d78c40fb2e18dfbf` |
| Full JSON, both runs | `a86031621106100e294849fd0ae90c08322f68051e708762a6fada4643acd642` |
| Stress plan | `1f55024d8ecc9782184f549e02aa98f5174d730566d48fb251689670fab31a47` |
| Stress workload | `08b61013786e19cc62741afe75206a070df9d85b078df425b66b469adef02ad9` |
| Stress JSON, both runs | `3684eaa9f0d995528ada785ce7c7dbeabec924b7bdb351aa3ae416a543b9b435` |
| Smoke plan | `6b8985fd105f77df790a9e35911e18458c6742de7922640156e8399a6f802fc6` |
| Smoke workload | `5397ba9654d37c61816b5cb7dd79a88aad541f82900873f1fbba48a507dcb6ac` |
| Smoke JSON | `4b91b267920c38f69fa225ffea88b7e120adf4962f5f633fb0431a6c1901dadf` |

For [public-membership-v1](../../../crates/collective-sim-cli/docs/external/filesystem-corpus.md#replaying-public-membership-v1)
(data seed 205, request seed 285), all six overlapping sizes matched
on input, operation and selected schedule hashes. Fixture hashes
include the **different ordered seeds**, so they differ. At 1,000:
`cc0a7c7030ad` / `3a9433648bbb` / `288d9f835c60` respectively;
fixtures `9c5a0ab3fe86` Full and `49809e88ce6e` Smoke. At 10,000:
`81c8619453c4` / `af70ec48f7a8` / `460b7e65a711`, fixture
`53c56f97f78e` Full only. Shared inputs do not make clocks comparable.
