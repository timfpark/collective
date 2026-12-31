# FSX-13: which public filesystem layouts qualify?

This is the [issue 217](https://github.com/timfpark/collective/issues/217)
experiment for files (026) and directories (023), not a scorecard milestone,
a durable format decision or a change to the preview.

**Three individual file choices qualify for further experiments. The
combined tree does not.** Keep the flat control and whole-DAG replication.
No new directory or file index met the small-input limits in this trial.

**Follow-up:** [FSX-18](../fsx-18/README.md) confirms that the original
ordered directories with indexed files still exceed both serial metadata
request limits. It extends the comparison to a different layout: only
adaptive directories with adaptive file manifests met both limits and
the capacity requirement.

[Adoption (#218)](https://github.com/timfpark/collective/issues/218)
remains a separate human decision. It still needs [the user trial](https://github.com/timfpark/collective/issues/209)
and representative small-machine and cold-storage measurements.

## Verdicts

Each network cell gives the Full median paired change and 95% interval.
Negative is better. A single number means the interval collapsed to that
value. Locked and unseen columns show their own median changes, direct /
simulated Tor. Every cell had 20 pairs, all with the same sign within
that cell, two-sided Wilcoxon `p = 0.0000019073486328125`. No primary
reversed on either protected batch.

| Factor | Full direct | Full simulated Tor | Locked | Unseen | Experimental verdict |
| --- | ---: | ---: | ---: | ---: | --- |
| Fixed 256 KiB (ms) | -418.483 [-418.690, -418.288] | -418.483 [-422.268, -415.807] | -418.483 / -418.483 | -418.483 / -418.483 | **Eligible**, 66.72% / 23.24% reduction |
| Gear 256 KiB (B) | -16,637,336 | -16,637,336 | -16,637,336 / -16,637,336 | -16,637,336 / -16,637,336 | **Eligible**, 98.95% / 98.95% reduction |
| Inline 16 KiB (ms) | -21.747 [-21.953, -21.402] | -263.575 [-265.880, -259.862] | -22.013 / -261.928 | -22.034 / -264.608 | **Eligible**, 31.94% / 21.70% reduction |
| Anchored groups (B) | -38,108 | -38,108 | -38,108 / -38,108 | -38,108 / -38,108 | **Rejected** despite 37.83% lower TX: too many serial fetches |
| Prefix (ms) | +693.838 [690.362, 695.043] | +8,227.844 [8,221.675, 8,241.042] | +694.635 / +8,223.645 | +693.708 / +8,227.605 | **Rejected**: slower first window and over budget |

**Capacity only:** reject fixed groups and ordered directories as well.
Their complete reads exceed the bounds even though the first window fits.
The history-dependent controls are **rejected**. Other sweeps are
**inconclusive** for selection: no other primary was declared.

### Integration, not another factor

**Rejected.** The [one composition](../../../crates/collective-sim-cli/docs/external/filesystem-experiment.md#combined-public-tree)
used ordered 32/8 directories, `file` v3 through 16,384 bytes inclusive,
then Gear 256 KiB (64 KiB to 1 MiB) and anchored 8-16 at every index
level. It verified 257 names and 257 parts (256 MiB plus 17 bytes). On
the matched 256-name catalog, proving `item-000031a` absent needed both
neighboring leaves: three requests vs one flat. Listing all needed nine
vs one. Reading the original took four file metadata requests vs one
flat, plus 30 data requests vs nine. Both caps failed independently.

This composition wrote 86,615 vs 8,411,476 new bytes on insertion. Cold
prefix p95 fell from 661 to 181 ms direct but rose from 2,084 to 2,091 ms
on Tor. On locked / unseen Tor it rose from 2,082 / 2,082 to 2,187 /
2,194 ms. A fast direct prefix did not predict the whole read: Full cold
sequential throughput fell on both networks.

Per seed and network, **96/99** combined and **83/86** supported flat
cold requests succeeded. The only failures were the scheduled missing
proof, missing file and corrupt data: two `unavailable`, one
`corrupt_rejected`, never absence or partial success. Their cold p50
and p95 were censored and null. All requests succeeded after browsing
and again with no retained-read traffic. The other 13 flat requests
were unsupported. Both policies passed the exact history gate.

## What counted

Use [the predeclared rule](https://github.com/timfpark/collective/issues/217#issuecomment-8137404953),
not the best-looking member of a sweep. The two arms share logical paths,
bytes, operations, budgets, faults, seed and broadband profile. A replay
checks the trace and results; it does not add a sample.

| Factor | Control -> candidate | One primary observation per seed |
| --- | --- | --- |
| Target | Fixed 1 MiB -> fixed 256 KiB | Cold p95 to the first verified 64 KiB across five matched editions |
| Cutter | Fixed -> Gear, both 256 KiB | Honest transmitted bytes for the second near-start insertion |
| Inline | 4 -> 16 KiB, fixed 1 MiB parts | Cold p95 for `page_4097` |
| File grouping | Fixed 16 -> anchored 8-16, same 64 KiB leaves | Honest transmitted bytes for the second insertion |
| Directory | Ordered 32/8 -> hash prefix | Cold p95 for the first 32 names of `names-256` |

Use the per-seed `one_shot` **p95**, not the gate's p50 diagnostic. A
single page or listing probe has the same p50 and p95 within a seed.
The [edit schedule](../../../crates/collective-sim-cli/docs/external/filesystem-shards.md)
is `overwrite`, `early-insert`, `repeat`: the **second insertion** is
`repeat`, including the dropped request. Do not substitute the first
insertion, a median across edits or a local rewrite estimate.

For each batch and network, use the
[paired statistics](../../../crates/collective-sim-cli/src/compare/stats.rs)
on 20 ordered pairs of integers. Take the nearest-rank median of
**candidate minus control**, not the difference of medians. A Full gain
requires a reduction of at least 10% of the control median, a strictly
negative 95% interval and two-sided signed-rank `p < 0.05` with improving
ranks on **both** networks. Both protected medians must keep the direction
on each network. A confirmed reversal rejects. Missing, censored or
underpowered evidence cannot qualify.

Capacity is a separate route, not a speed claim: verify 257 names, or
both 257 parts and a file larger than 256 MiB. For either route compare
each matched, supported cold read up to 256 names or parts with flat.
Allow at most one extra serial object round trip per directory and two
per indexed file. Include complete listings and sequential reads; show
point and range costs separately. Count actual requests, not tree height.
Separate directory, index and payload requests in the composition. Never
charge an unsupported flat input zero time.

Within one versioned policy, the [history gate](../../../crates/collective-sim-cli/src/filesystem/corpus/identity.rs)
compares the filesystem root CID **and the complete reachable CID-to-byte
map**, including interior nodes, from clean imports and equivalent edits.
One difference rejects even if all reads succeed. Digests document inputs,
not proof of equality. Commit IDs, private ciphertext, other policies and
external shard coverings are outside that comparison.

## What the gains cost

These examples are Full medians. Warm files exclude the preceding listing.
A retained repeat is a different measurement: no network, no virtual
elapsed time and **no throughput estimate**.

- **Target.** Smaller fixed parts cut cold random wire amplification
  from 19.22x to 6.44x. But the original sequential read took 34 requests
  instead of 10 and 2,679 metadata bytes instead of 903. Cold throughput
  fell from 1.704 to 1.531 MiB/s direct, 1.058 to 0.575 on simulated Tor.
  The 256-part flat ceiling now holds only 64 MiB instead of 256 MiB.
- **Cutter.** On the local 64-byte insertion into the 8 MiB scan, Gear
  reused 8,307,087 bytes and wrote three objects instead of 35. Fixed
  256 KiB retained no parts. Gear's random wire ratio rose to 7.13x.
  On locked / unseen inputs it cost 7.48x / 7.03x vs fixed's 4.84x /
  4.84x. Its cold prefix p95 also trailed fixed 256 KiB on both protected
  batches and both networks. Do not claim a read speedup for Gear.
  The network edit fixture is fixed across batches: many timing seeds,
  **not** independent file contents for this transfer claim.
- **Inline.** Reading 4,097 bytes took two cold requests instead of three,
  one warm instead of two. But asking only for length cost 4,477 instead
  of 454 wire bytes. Simulated Tor repair took 4.73 instead of 3.66 s.
- **Grouping.** Inserting leaf 256 reused 25 anchored nodes and wrote
  1,917 metadata bytes instead of 21,052 fixed. It scanned 283 references
  instead of 272. Both trees verified 257 parts and 257 MiB (4,112 leaf
  occurrences). Flat had no timing for either. The cold prefix added
  one request fixed, two anchored. But the 256-part `collapse` random
  range `[1722888, 1788424)` took eight instead of five requests anchored.
  Across the six matched ranges per seed, 20/120, 17/120 and 17/120
  exceeded the cap on Full, locked and unseen respectively, per network.
  Reading the 255-part original took 258 flat, 274 fixed, 285 anchored.
- **Directories.** Both indexes verified 257 names. With 256, a hit
  cost 21,576 / 3,604 / 3,071 wire bytes (flat / ordered / prefix).
  Both indexes added one request for hits and proven misses. First 32
  took 1 / 2 / 33 requests; listing all took 1 / 9 / 33. A rename rewrote
  1 / 9 / 3 objects. Prefix kept 4,739,948 vs 4,120,841 flushed bytes
  after the last shard edit. At a million names, prefix saved two requests on
  a hit but fetched 33,825 pages for the first window versus six ordered.
  Neither full listing fit the 64 MiB cache; warm traffic there is **not**
  a fully retained read.

The other cut targets, Rabin, 1 KiB inline and intermediate writers are
diagnostics, not substitute winners. For example, fixed 64 KiB and every
Rabin target needed 257 parts for 16 MiB plus one zero byte. At the four
fill levels, editing locally then recutting restored identity but added
a full publication scan. Publishing those drafts directly failed 9, 7,
7 and 7 of 19 comparisons. The grow-part and split-page negative controls
failed 2 and 5 of 24 despite correct reads. All three incremental cutters
passed 151 comparisons each; neither uncanonicalized draft variant did.

### Three flushed copies and publisher loss

The [shard trials](../../../crates/collective-sim-cli/docs/external/filesystem-shards.md#reading-a-pair)
require three distinct verified, flushed holders of each shard **and**
index, not three copies of a whole archive. Each cell is control /
candidate on `repeat` (rename for directories). TX counts all senders
once, including control traffic, retries and failures. Times are virtual
seconds to target, not a disk durability measurement.

| Factor | TX bytes | Direct s | Simulated Tor s |
| --- | ---: | ---: | ---: |
| Target | 16,788,262 / 16,813,706 | 9.69 / 10.56 | 14.46 / 23.66 |
| Cutter | 16,813,706 / 176,370 | 10.56 / 5.41 | 23.66 / 7.78 |
| Inline | 10,514 / 10,310 | 5.31 / 5.30 | 7.20 / 7.38 |
| Grouping | 100,738 / 62,630 | 5.75 / 5.37 | 12.29 / 7.98 |
| Directory | 27,640 / 178,866 | 0.60 / 1.55 | 3.21 / 14.37 |

For the **first** insertion Gear sent 180,752 bytes. Anchoring sent
82,336 versus 99,496 but took longer (1.03 vs 0.90 s direct, 9.44 vs
6.66 s on Tor). Prefix wrote fewer directory bytes on rename but sent
86,060 external index bytes versus 19,600 ordered. None of these shard
counts replaces the ordinary `objects_pre_sharding` unit.

### The 165-second deadline

Every edit converged. After removing the publisher and its disk, all
file trials and both direct directory arms met the repair deadline.
**Both simulated Tor directory arms missed it on every seed.** At the
deadline one ordered shard and 58 prefix shards still had only two
copies each. Some ordered runs also lacked one index copy.

| Batch | On time, ordered / prefix | Ordered seeds short an index | TX by deadline (B), ordered / prefix | Additional late TX (B), ordered / prefix |
| --- | --- | --- | ---: | ---: |
| Earlier Smoke, repeated | 0/5 / 0/5 | None | 6,328,279 / 5,980,912 | 16,281 / 910,658 |
| Full | 0/20 / 0/20 | 10000, 10003 | 25,314,706 / 23,941,150 | 63,534 / 3,625,130 |
| Locked | 0/20 / 0/20 | 90001, 90011, 90015 | 25,317,475 / 23,936,893 | 60,765 / 3,629,387 |
| Unseen | 0/20 / 0/20 | 91059, 95498, 95993 | 25,316,874 / 23,935,264 | 61,366 / 3,631,016 |

TX columns sum the named window only. `repair.misses` lists every seed,
its shortfall and late work. Time to target stays null. Six out of six
directory reads per seed succeeded **after** draining late traffic.
Those reads do not restore an on-time copy. This is a failed
[ADR 0015](../../../docs/adrs/0015-shard-partitioning-and-edition-indexes.md)
repair result, not evidence of lost data or a veto by itself on an
unsharded directory. The directory verdicts above rest on cold reads.

### Safety and ordinary checks

All supported non-fault reads verified, including historical citations.
No false misses, lost names, corrupt acceptance, retained-read traffic,
replay drift, loss, pin or budget failures were observed. The ordinary
Smoke, Full and Holdout reports matched their baseline hashes exactly:
38, 219 and 132 active rows passed respectively, with 9, 127 and 87
seed-warning rows, no significant changes and no floor relaxation.
Only ordinary Full and Holdout included `dual`. These are checks on
unchanged defaults, **not** measurements of the candidates.

## Build-host companion

[Local measurements](./host.json) are separate from virtual time. Apple
M5 Max, 18 cores, 128 GiB RAM, macOS 26.7.4, internal APFS SSD. One
release process per layout, one verified warmup then three verified
repetitions. The [benchmark](../../../crates/collective-sim-cli/docs/external/filesystem-benchmark.md)
has no composition arm. Match Full's data and requests with just the
`paired_seeds` label list restored to `1000..=1004` for the fixture hash.
Match the **unmodified** control or catalog history, policy, simulator
and both profile hashes separately.

On insertion, median process CPU fell from 58,579 to 14,863 us for Gear
versus fixed 256 KiB. Random-read CPU rose from 1,162 to 1,291 us.
Process peaks were 477 and 263 MB respectively (decimal, including setup
and earlier operations). Insertion proxy sizes fell from 8,392,444 to
84,147 bytes. Median write / sync / readback elapsed ms: 0.787 / 3.450 /
0.553 fixed, 0.036 / 3.643 / 0.024 Gear. A million names needed 1,859 MB
ordered and 2,037 MB prefix. First-window CPU was 38 vs 1,732,796 us.

The input stream is packed generated content. Proxies use unrelated
synthetic bytes at observed lengths, one temporary file at a time.
Buffered readback after writing and `sync_all` proves neither cold disk
performance nor power-loss safety. There was no cache eviction or live
Tor. No draft object was persisted.

## Reproducing the measurements

Use a clean checkout of `421b1e4f15e5e2fec8ee12bb83b62086b6601b4f`,
Rust 1.100.0 (`0ef1bc386`), `aarch64-apple-darwin`. Run at the repository
root. Keep the same executable and unused output paths throughout. No
protected inputs are needed to reproduce the local controls.

```sh
cargo build --locked --release -p collective-sim-cli
d=$(mktemp -d)
sim=target/release/collective-sim-cli
"$sim" filesystem-experiment full --output "$d/fs-full.json" --raw-dir "$d"
for c in history quick edits parts fill chunks hybrid; do
  "$sim" filesystem-corpus --case "$c" --output "$d/$c.json"
done
for c in quick edits parts; do
  "$sim" filesystem-experiment --case "$c" --seeds 1000..=1004 \
    --output "$d/reads-$c.json"
done
"$sim" filesystem-shard-experiment --vary directory --seeds 1000..=1004 \
  --output "$d/directory-repair.json"
```

Run the host measurements serially, without competing runs. Use the
actual hardware description when repeating on another host.

```sh
hardware='Apple M5 Max 18 cores, 128 GiB, macOS 26.7.4, internal APFS SSD'
measure() {
  c="$1"; shift
  for l do
    "$sim" filesystem-benchmark --case "$c" --layout "$l" --repeats 3 \
      --hardware "$hardware" --rustc "$(rustc --version)" \
      --output "$d/host-$c-$l.json"
  done
}
measure sizes fixed-64 fixed-256 fixed-512 fixed-1024 inline-1 inline-16 \
  fastcdc-gear-64 fastcdc-gear-256 fastcdc-gear-512 fastcdc-gear-1024 \
  rabin64-64 rabin64-256 rabin64-512 rabin64-1024
measure trees flat fixed anchored
measure quick flat ordered prefix
measure million ordered prefix
```

Full used `10000..=10019`, data 205 and requests 285. The
[tier driver](../../../crates/collective-sim-cli/docs/external/filesystem-experiment.md#full-and-protected-runs)
freezes the inputs, policies, build and observation hashes. At a dedicated
acceptance gate only, it reproduces Full byte for byte, checks the ordinary
suites, then runs `90000..=90019` and a separate unseen batch. These
[20 unseen seeds came from the maintainer](https://github.com/timfpark/collective/issues/217#issuecomment-8155732839),
**not CI**, as a one-time exception. They are now replay inputs, not fresh
draws for another evaluation.

```sh
extra=91059,94688,93947,95498,92665,95905,94926,95676,97767,93854,95993,99218,95070,91084,98687,92441,93162,90479,90353,95953
"$sim" filesystem-experiment holdout --frozen-full "$d/fs-full.json" \
  --extra-seeds "$extra" --output "$d/fs-held.json" --raw-dir "$d" --jobs 8
```

For each protected network seed `s`, `sizes`, `trees` and `combined`
share data `2*s` and requests `2*s+1` between arms. Catalogs and shard
scripts stay fixed. `--jobs` applies only to ordinary suites. The
supplemental trials run serially, direct and simulated Tor only. The
million-name stress cases use just 10000, 90000 and 90353 respectively.
They contribute **no** inferential pairs. Keep raw reports temporary.

### Reading and checking the archive

The [comparison](./comparison.json) retains the reduced primary integers
in recorded seed order, not traces or per-request reports. For each
`primaries` cell, use `paired_raw_statistics` with `U64` inputs, the
recorded `trial` as scenario, network as profile, `filesystem` as
dimension and `probe` as metric. Use `DurationNsMs` / milliseconds or
`ScalarBytes` / bytes, lower is better, no absolute minimum, relative
minimum 0.1. Bootstrap 10,000 times with seed 20261223. Convert displayed
milliseconds back to ns for the archive. `class` describes the primary,
not eligibility. `verdicts` also applies the hard gates.

- `provenance` pins both evidence files. Per trial, `raw_sha256` hashes
  the ordered array of `output_sha256` strings. `inputs_sha256` hashes
  the ordered array of `[seed, fixture_sha256, data_seed, request_seed,
  checkpoints_sha256, requests_sha256, catalogs_sha256]`, absent fields
  null. Use compact UTF-8 JSON without a newline. A varying fixture has
  no single digest. The Full file hash includes the build; reproduce it
  with the same executable, not an arbitrary rebuild.
- Read table rows against `columns`. File times are medians of within-seed
  percentiles; costs are medians of per-seed totals for the named requests.
  Rates are useful bytes per virtual second; ratios are wire / useful.
  Directory time pairs are p50/p95 over seeds; stress times are single
  observations. Identical request counts and path bounds are shown once
  **per network**, not added. Unsupported flat operations are absent from
  timings. `verification.files` is per seed; directory counts are per batch.
  Capacity counts cover 257 names for directories, 257 parts and 257 MiB
  for trees, and 257 names and the large tail for integration.
- `edits.changes` counts distinct new objects and shard reuse. Transmitted
  costs use per-seed p50 unless marked p95; failed requests are totals.
  Repair times are p50/p95, shortfalls a count or min/max, traffic and
  reads totals, storage the median. Check the published reductions without
  running Holdout: `node --test tools/tests/filesystem-verdict.test.js`.
