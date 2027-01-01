# FSX-18: can larger archives keep small reads cheap?

**Yes, for the serial metadata limits.** Only adaptive directories with
adaptive file manifests qualified. They handled 257 names and 257 parts
above 256 MiB without adding a metadata request on any matched small
read. The new layout is **not generally faster**: reading the original
file in full took 33 cold calls instead of 12.

**Earlier result:** This comparison extends [FSX-13](../fsx-13/README.md#integration-not-another-factor)
and confirms that its ordered directories with indexed files still fail
both serial limits. The qualifying layout keeps each directory and file
manifest flat until it outgrows that format.

This [protected experiment](https://github.com/timfpark/collective/issues/589)
and the separate [FSX-19 hardware measurements](https://github.com/timfpark/collective/issues/218#issuecomment-8289377247)
informed [ADR 0046](../../../docs/adrs/0046-adaptive-public-filesystem.md).
[ADR 0044](../../../docs/adrs/0044-defer-newcomer-trial-from-filesystem-gate.md)
deferred [the user trial](https://github.com/timfpark/collective/issues/209).
[Specification](https://github.com/timfpark/collective/issues/350)
is separate. Keep the preview, whole-DAG replication and scorecard unchanged.

## Serial layouts first

The [five arms](../../../crates/collective-sim-cli/docs/external/filesystem-adaptive.md)
shared paths, bytes, edits, requests, faults and budgets. Flat used 4 KiB
inline and fixed 1 MiB parts. The other arms used 16 KiB inline and Gear
256 KiB (64 KiB to 1 MiB). Ordered directories used 32-entry leaves and
fanout eight; indexed files used anchored groups of 8 to 16. Adaptive
kept a directory flat through 256 names and a file flat through **both**
256 part occurrences and 256 MiB, switching back on shrink.

Every supported clean import and equivalent edit history agreed on the
root CID **and every reachable CID and byte**, including interior nodes:
25 comparisons for flat and 27 for each other combined arm. One difference
would reject the policy. This checks the actual maps, not just digests;
never compare across policies, commits, private ciphertext or shard covers.

Each network in each batch had 20 seeds, 1,720 matched cold targets per
arm and 2,900 directory visits. Allow at most **+1** serial request at
each directory depth and **+2** file metadata requests per target versus
flat. Count calls, not waves. Triples are Full / locked / unseen. Results
held separately on direct and simulated Tor.

| Directory, file | Capacity seeds per batch | Max extra directory / violations | Max extra file / violations | Verdict |
| --- | ---: | ---: | ---: | --- |
| Flat control | 0/20 | 0 / 0 | 0 / 0 | Rejected: capacity |
| Ordered, indexed | 20/20 | 8 / 420 | 3, 4, 4 / 20, 20, 18 | Rejected: both limits |
| Adaptive, indexed | 20/20 | 0 / 0 | 3, 4, 4 / 20, 20, 18 | Rejected: file |
| Ordered, adaptive | 20/20 | 8 / 420 | 0 / 0 | Rejected: directory |
| Adaptive, adaptive | 20/20 | 0 / 0 | 0 / 0 | **Eligible: integration** |

At 256 names, ordered needed three calls to prove `item-000031a`
absent and nine to list all, versus one each with adaptive or flat.
The one-call gap proof cost 21,570 bytes versus 6,359 ordered. On Full,
the complete scan took four file metadata calls indexed versus one flat
or adaptive. The capacity probes verified all 257 names and the tail of
the 268,435,473-byte, 257-part file. Flat's 13 unsupported requests per
seed had no timing, not a zero cost. Neither concurrent reads nor wins on
individual factors counted toward this integration verdict.

### Standalone boundaries

- [Directories](../../../crates/collective-sim-cli/docs/external/filesystem-catalogs.md):
  no extra calls in 486 directory visits across 128 matched cold reads
  per seed and network; always ordered exceeded the limit 12 times.
  Growing the nested album from 256 to 257 names wrote 14 pages
  (81,274 B), shrinking wrote three (75,350 B). Both reused three pages
  and included two changed ancestors. Undo and regrowth restored identity.
- [Manifests](../../../crates/collective-sim-cli/docs/external/filesystem-manifests.md):
  no extra metadata calls in 74 matched file reads per seed and network.
  Appending one byte to 256 occurrences of one 64 KiB part added eight
  objects (2,173 B) and kept all 16 MiB. Truncation restored the flat
  citation. Adding 17 bytes at 256 MiB also switched to an index;
  removing them restored the exact flat graph without encoding a data part.

## Which gains qualified?

**All five declared primaries were eligible.** Each cell uses 20 integer
pairs in seed order, one per seed, not per request or replay. Take the
nearest-rank median of candidate minus control. Full required a reduction
of at least 10% of the control median, a negative 95% paired bootstrap
interval (10,000 resamples, seed 20261223) and improving two-sided
Wilcoxon signed ranks with `p < 0.05` on **each** network. Both protected
medians had to stay negative on each network. All 30 cells had 20 negative
changes, `W+ = 0`, `W- = 210`, `p = 0.0000019073486328125`. No missing or
censored primary; other speed claims are inconclusive.

Full shows median change [95% interval]; a single number is a point
interval. Paired columns are direct / simulated Tor. Times are virtual ms.

| Control to candidate, endpoint | Full direct | Full Tor | Full reduction | Locked change | Unseen change |
| --- | ---: | ---: | ---: | ---: | ---: |
| Fixed 1 MiB to 256 KiB, first 64 KiB (ms) | -418.483 [-418.690, -418.288] | -418.483 [-422.268, -415.807] | 66.72% / 23.24% | -418.483 / -418.483 | -418.483 / -418.483 |
| Inline 4 to 16 KiB, `page_4097` (ms) | -21.747 [-21.953, -21.402] | -263.575 [-265.880, -259.862] | 31.94% / 21.70% | -22.013 / -261.928 | -22.357 / -264.227 |
| Fixed to Gear 256 KiB, second insertion TX (B) | -16,637,336 | -16,637,336 | 98.95% / 98.95% | -16,637,336 / -16,637,336 | -16,637,336 / -16,637,336 |
| Serial to parallel, listing (ms) | -154.407 [-156.361, -153.695] | -1,850.851 [-1,855.358, -1,844.585] | 55.86% / 51.00% | -156.134 / -1,848.721 | -155.144 / -1,846.961 |
| Parallel to batch, listing (calls) | -7 | -7 | 58.33% / 58.33% | -7 / -7 | -7 / -7 |

The [renderer](../../../crates/collective-sim-cli/src/filesystem/corpus/gate/adaptive/verdict.rs)
uses `sizes` cold p95 to the first verified 64 KiB across five editions
and the single cold 4,097-byte page at fixed 1 MiB cuts. Gear uses
`shards-chunker` edit **three** (`repeat`), not the first insertion or
a rewrite estimate. File contents for that transfer are fixed across
batches: 20 timing seeds do not mean 20 independent files.

### Fewer rounds versus fewer calls

The retrieval primaries use the `batch` fault case, not `combined`.
Only scheduling changed on the same both-adaptive graph. For its cold
complete 257-name listing, measure `latency_ns` for width four versus
serial, then `costs.network_calls` for batching versus width four.
Counts and bytes per read held on both networks and all batches.
Waves are critical-path rounds; peaks are maxima, not sums.

| Schedule | Calls | Objects attempted | Waves | Sent B | Peak calls / objects / B in flight | Full direct p50/p95 ms | Full Tor p50/p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Serial | 12 | 12 | 12 | 23,527 | 1 / 1 / 2,761 | 276.425 / 280.113 | 3,628.847 / 3,650.976 |
| Parallel | 12 | 12 | 5 | 23,527 | 4 / 4 / 11,044 | 121.632 / 124.072 | 1,777.628 / 1,806.644 |
| Batch | 5 | 12 | 5 | 23,929 | 1 / 4 / 11,204 | 123.237 / 125.348 | 1,775.940 / 1,797.146 |

All made 12 logical lookups and peaked at 23,095 cached bytes. Working
space including reservations rose from 4,194,304 to 16,777,351 B under
the 20 MiB limit. Batching added 402 sender bytes and saved **no** further
rounds. The sibling seek took 8 / 8 / 7 calls in 8 / 7 / 7 waves. On
`combined` the 257-name listing also took 12 / 12 / 5 calls, but sent
23,479 / 23,479 / 23,881 B.

## Costs and safety

On Full, inserting 64 bytes in the combined scan wrote 105,682 new bytes
in four objects with both adaptive policies, retaining 8,307,104 bytes
by occurrence. Flat wrote 8,411,476 in 12 and retained 16,383. The
original random 64 KiB range cost 305,517 versus 1,071,261 wire bytes,
but five calls versus four. Reading the whole original took two directory
and one file metadata request either way, **30 versus nine** data calls.

Median useful MiB/s for that serial read, flat / both adaptive. Warm
means after listing, excluding the listing itself. Retained repeats
have no virtual throughput estimate.

| Network | Full cold | Full warm | Locked cold | Unseen cold |
| --- | ---: | ---: | ---: | ---: |
| Direct | 1.684 / 1.534 | 1.704 / 1.551 | 1.684 / 1.559 | 1.684 / 1.550 |
| Simulated Tor | 0.988 / 0.586 | 1.122 / 0.630 | 0.988 / 0.632 | 0.990 / 0.610 |

The [personal web](../../../crates/collective-sim-cli/docs/external/filesystem-experiment.md#personal-web)
diagnostic did not vote. On each network, Full blog posts took 800 / 640
calls across 160 cold reads. The shared album listings took 180 / 180;
only adaptive listed photo 257. Across 320 scattered video seeks, flat
sent 336,088,320 B per batch versus 140,800,780 / 148,968,205 / 149,234,738
adaptive (Full / locked / unseen). But median Tor music playback rose
from 8.07 to 13.12 s on Full, 8.09 to 12.61 locked and 8.08 to 12.60 unseen.

Per seed and profile, 96/99 combined cold requests verified (flat:
83/86 supported). Two unavailable replies and one rejected corruption
were scheduled. In the fault case each schedule verified 14/20, with
two unavailable, three corrupt rejections and one cancellation. These
failures earned no latency or useful bytes. Dropping a batched proof
required two single retries, not one. Supported browsing, warm reads
and historical paths verified; fully retained repeats made **zero**
requests and sent no bytes. No false misses, unexpected incomplete
answers, corruption acceptance, loss, replay drift, pin or budget
violations. The separate million-name listings overflowed the 64 MiB
cache: their warm traffic was not a retained repeat.

### Propagation and repair

All edits converged to three verified, flushed holders per shard and
index. [Single-factor trials](../../../crates/collective-sim-cli/docs/external/filesystem-shards.md)
below show control / candidate on the third edit (`repeat`, or `delete`
for directories). TX counts each sender once, including the dropped
request and retries. Times are Full median seconds. Gear reused 29 shards
and added two; fixed 256 KiB reused none and added 33.

| Factor | TX bytes | Direct s | Simulated Tor s |
| --- | ---: | ---: | ---: |
| Fixed 1 MiB / 256 KiB | 16,788,262 / 16,813,706 | 9.692 / 10.556 | 14.459 / 23.660 |
| Fixed / Gear | 16,813,706 / 176,370 | 10.556 / 5.406 | 23.660 / 7.781 |
| Inline 4 / 16 KiB | 10,514 / 10,310 | 5.315 / 5.303 | 7.202 / 7.375 |
| Fixed / anchored groups | 100,738 / 62,630 | 5.752 / 5.372 | 12.291 / 7.982 |
| Ordered / prefix directories | 55,072 / 84,026 | 5.384 / 5.397 | 8.265 / 7.750 |

After publisher and disk loss all file arms and direct directory arms
met the **165 s** repair deadline. On simulated Tor, ordered and prefix
directories each missed **20/20 in every batch**. One ordered shard
and 58 prefix shards were short. Ordered also lacked an index copy on
the seeds below. TX totals are ordered / prefix, in separate windows.

| Batch | Ordered index short | TX by deadline (B) | Additional late TX (B) |
| --- | --- | ---: | ---: |
| Full | 10000, 10003 | 25,314,706 / 23,941,150 | 63,534 / 3,625,130 |
| Locked | 90001, 90011, 90015 | 25,317,475 / 23,936,893 | 60,765 / 3,629,387 |
| Unseen | None | 25,323,344 / 23,943,142 | 54,896 / 3,623,138 |

All 120 directory reads per arm and batch verified **after** late work,
then offline. That does not restore on-time repair or authorize sharding.
Ordinary Stage 2 Smoke / Full / Holdout outputs matched their baselines:
38 / 219 / 132 active rows passed, 9 / 127 / 87 warning rows, no
significant changes or floor failures. Only ordinary Full and Holdout
included `dual`. Those checks cover existing defaults, not these layouts.

## Local caveat, not a gate

One release process per [benchmark](../../../crates/collective-sim-cli/docs/external/filesystem-benchmark.md)
layout, one verified warmup and five repetitions. Combined controls matched
Smoke and Full; Smoke supplied the local fixture's paired-seed labels.
Median process CPU in microseconds; peak RSS in decimal MB includes setup
and prior work. Proxy times are median wall ms for the new objects at
`insert`. Range is target 18.

| Combined layout | Insert CPU | Range CPU | Peak MB | Proxy B | Write / sync / read ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Flat | 57,630 | 2,368 | 674.6 | 8,411,476 | 0.569 / 4.086 / 0.404 |
| Ordered, indexed | 15,030 | 635 | 170.9 | 86,615 | 0.048 / 3.550 / 0.015 |
| Adaptive, adaptive | 15,150 | 726 | 171.6 | 105,682 | 0.036 / 3.371 / 0.008 |

In `quick` the adaptive 256-name hit cost 97 us versus 18 ordered;
listing all cost 107 versus 138 us. At 257 both listings cost 143 us.
Different supported inputs affect process peaks. Reads used resident
objects. Proxies used synthetic bytes at actual lengths, contiguous
buffered writes, `sync_all` and readback. No cold cache, disk durability,
live Tor or small-machine claim.

## Reproduce at a dedicated acceptance gate

Use clean `main` revision `8b987f1078dbc0fec207ebd4a80316156e9c78e6`
after [FSX-18a](https://github.com/timfpark/collective/pull/593),
`rustc 1.100.0 (0ef1bc386 2026-11-09)`, `aarch64-apple-darwin`.
The [maintainer supplied these 20 fresh seeds](https://github.com/timfpark/collective/issues/589#issuecomment-8233112052),
not CI. They were distinct and disjoint from Full `10000..=10019`,
locked `90000..=90019`, tuning ranges and prior draws including FSX-13.
Keep this order for replay only. They are no longer fresh.

```sh
set -e
cargo build --locked --release -p collective-sim-cli
sim=target/release/collective-sim-cli
d=$(mktemp -d "$TMPDIR/fsx18.XXXXXX")
unseen=576139671,76626371,397076963,889091600,928687765,607015371,728414828,5892189,937745365,369070699,14995432,254103480,939511103,71986835,436569250,246054552,205667000,724445676,334787165,136864344
"$sim" filesystem-experiment adaptive full --run-dir "$d/frozen"
"$sim" filesystem-experiment adaptive holdout --run-dir "$d/frozen" \
  --extra-seeds "$unseen" --jobs 4
"$sim" filesystem-experiment adaptive verdict --run-dir "$d/frozen" \
  --output "$d/decision.json"
"$sim" filesystem-experiment adaptive verdict --run-dir "$d/frozen" \
  --output "$d/rerender.json"
cmp "$d/decision.json" "$d/rerender.json"
"$sim" filesystem-experiment adaptive smoke --run-dir "$d/controls"
hardware='Apple M5 Max 18 cores, 128 GiB, macOS 26.7.4, internal APFS SSD'
for c in combined quick; do
  for l in flat ordered adaptive; do
    "$sim" filesystem-benchmark --case "$c" --layout "$l" --repeats 5 \
      --hardware "$hardware" --rustc "$(rustc --version)" \
      --output "$d/host-$c-$l.json"
  done
done
```

Use one executable and fresh temporary paths. Declare actual hardware
when repeating locally. The [gate](../../../crates/collective-sim-cli/src/filesystem/corpus/gate/adaptive/archive.rs)
reproduced **522/522 Full slots byte for byte** before ordinary checks
(`--jobs` only there), then sealed locked and unseen separately without
tuning. Full used data 205 and requests 285. Protected file draws used
`2*s` and `2*s+1`; directory and shard controls stayed fixed. The
million-name diagnostic ran only on 10000, 90000 and 5892189, never as
inferential pairs. Both verdict renders matched. Keep raw reports temporary.

### SHA-256 fingerprints

File hashes include exact bytes. The policy uses compact sorted-key JSON
without a newline. The plan binds the build and inputs; manifests bind
every slot. The protected seal also binds Full, ordinary checks and seed
order. Rebuilding may change the executable and downstream seals.

| Input or result | SHA-256 |
| --- | --- |
| Release executable | `4b580505cd93095f70b54276f49ce06bd8ccb5a5cd6f4c3bbcda8907194c2762` |
| Direct | `f2574ac3d27e3ba23e05257770993d44f41cd4f70b9cec1fb7cc8cfa66a16c46` |
| Simulated Tor | `b8a3115014ba11d38ec817964fbb34531ec72bb222aaa9b026783ff2c831b63b` |
| Policy `fsx-18-v1` | `12151c1e1d4650956fffc0c697ff3602d275d3c5e37230751d485fc76b908bd1` |
| `plan.json` | `04626d116d0c59cf7c41856dc701c1da4c35663aeac722453f1eeaa4589a4b26` |
| `full/manifest.json` | `230dfb26e081d6f885d3d53df2af42b5aaa6f251ae566972473006c6199861ad` |
| `protected.json` | `d185197e86692f4898d7a35369e43eb7fc170f223100517f201143551a70b555` |
| `locked/manifest.json` | `24562615d82ef24bd18b177d6dd44b955774fdd0a820be8d9688ef0aa5f8308d` |
| `unseen/manifest.json` | `fcd5c3446b9be24f316f310e4007bfdc00eb391811b57ff5d18c77bb9c87e66a` |
| `decision.json` | `8089c859409803d90f372a51cac47ee879c414b948c6fd1884bbaf3e710879c5` |
| Six host reports concatenated in loop order (this run only) | `f8abdd682099cc2c7dea0e23140e82576bf52726b7b794b71ccc9121433851c2` |

To compare independently of the build key, hash 522 UTF-8 lines per
column in ascending slot filename order: `filename<TAB>digest<LF>`.
Use the lowercase `payload.report.fixture_sha256` for inputs and SHA-256
of the exact compact `payload.report` JSON for results, excluding the
outer key and checksum.

| Batch | Fixtures | Reports |
| --- | --- | --- |
| Full | `16b10a88b2da8c90351755a5a5ecf9e897a7420d05e58b7208b0d7531c63dfff` | `1cf0e59f1c9e216d8ad396f0b11c850f2266a2cd5a9020891846f50e398ee1c7` |
| Locked | `7a6920c840dec347b42d6abdfdc6f10c138298a8a7342dc862b45e2459d70b41` | `476437afb536cf5a6c8604de9b53dfb3d10f366eee839263f7aeeffc395f3680` |
| Unseen | `4d0dbf8cbf80f54585145de71dfe3f9a0fe8869e265b5399c9a0bbc65e8b5a8e` | `68e181bcf255019b07b7441db997b727d8797cdc7e2e5b22f46cfb71483156ef` |
