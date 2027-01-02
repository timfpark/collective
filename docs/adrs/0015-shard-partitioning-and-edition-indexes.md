---
title: Shard partitioning, locality, and edition indexes
description: Selects a reproducible subtree cut and external handoff directory for shard studies and rejects default activation on Full and Holdout evidence.
author: Collective contributors
ms.date: 2026-12-25
ms.topic: reference
keywords:
  - adr
  - sharding
  - merkle-dag
  - locality
  - edition-index
  - simulation
estimated_reading_time: 18
subsystems:
  - Storage
  - Versioning
  - Networking
  - Simulation
---

## Decision summary

**Keep one reproducible shard policy for Stage 2 experiments. Do not turn
on shard replication by default.** A shard is a group of objects a host
can verify and keep independently. For an immutable edition represented by
a Merkle directed acyclic graph (DAG), use these rules:

1. Cut by **distinct raw subtree bytes**, bottom up, with **one entry root**
   per shard. Use a 1 KiB voluntary minimum, 32 KiB target and 4 MiB hard
   maximum. Give every child with multiple direct parents its own handoff
   (zero overlap allowance). Use [ADR 0014](./0014-shards-as-unit-of-replication.md)'s
   explicit inventory with the draft's 32-entry leaves and fanout of eight.
2. Preserve verified cuts across edits. Publish a **separate, flat
   directory** mapping each entry content identifier (CID) to its shard
   ID(s) for that edition. Follow exact handoffs, without membership hints.
   Readers fetch and verify individual objects, not entire shards.
3. Accept other valid coverings, including multiple roots and overlaps,
   **only after checking closure, reachability and acyclicity**. Partition
   policy is not a new descriptor validity rule.

**Scope.** This selects the reference for comparing blind, full-copy
experiments, not a durable encoding or a placement, redundancy, discovery
or repair protocol. The [evaluation](#evaluation) found missed edit and
repair deadlines. Keep the ordinary whole-DAG path and its scorecard units.
No combination of experimental settings is approved for deployment.

Status: Accepted

## Why cut by subtree?

A library with space for one branch of a collection should not have to
store every ancestor to the collection root. A reader opening one page
should not need to find a different provider for every small object. But
putting a whole branch in one transfer can make a correction expensive
and concentrate losses when a provider leaves. A directory that saves
bytes by fetching several small blocks can also cost seconds on Tor.

Separate **what to group**, **what was committed**, and **where to look**.
Only bare CIDs, verified raw lengths and visible links enter the
[partitioner](../../crates/collective-storage/src/partition/mod.rs).
Never pass file names, entity types, `ObjectRef` capabilities or `ObjectKey`
values to partitioning or routing
([ADR 0003](./0003-storage-objects-and-application-entities.md),
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
An edition root can itself be an entry, but **no `edition_root_cid` field**,
index, hint, host, replica count or coding parameter belongs in a
`ShardDescriptor` or manifest page. Edition objects contain no shard
metadata. `ShardId` still hashes exactly the canonical descriptor bytes.

## Constructing a covering

### Deterministic cuts

1. From the supplied root, verify each raw object against its bare CID
   **before** parsing `ObjectEnvelope::links`. Visit children in unsigned
   canonical CID byte order, once per distinct CID, recording all direct
   parents. Reject cycles. Missing, corrupt, malformed or unknown links
   cannot produce a verified cut; never treat them as an empty list.
2. Fix the edition root and each child with multiple parents as entries.
   Two paths meeting at a shared node form a **diamond**. Even a tiny
   shared leaf starts a dedicated cut in this policy. All its parents stop
   there; its descendants may themselves need cuts. Count a CID once
   within a cut, never by path multiplicity.
3. In child-before-parent order, start each fragment with the node itself.
   For a parent `P`, consider open child fragments `B` in link order. A sealed
   child stays outside. For a legal merge let `w` be the byte weight of
   the union, `b` the larger fragment weight and `T = 32768`. Prefer a
   cut when `w > T` and `w - T >= max(T - b, 0)`: overshooting is no
   closer to the target than leaving the larger piece alone. Cut on ties.
   When the parent was at least as large as the declined child, stop
   voluntarily filling it; otherwise continue with the next child.
4. Do not voluntarily strand a child below 1,024 B, or a fixed parent
   below that weight. Merge such pieces if legal, even past the target.
   Reduce an over-wide frontier before making voluntary cuts. Seal
   declined branches and fixed roots; only an exclusive child may stay
   open to its parent. Root remainders, fixed handoffs, indivisible
   objects and hard limits can yield smaller cuts.
5. Never emit more than 4,194,304 owned raw bytes per cut. Check union
   weights without overflow, account for the exact outgoing frontier and
   enforce the format limits below. If no legal result exists, fail the
   partition, not the edition. Do not split an immutable object, drop
   links or silently relax a limit. The byte target excludes metadata;
   admission still charges all incremental storage including metadata.

The [cut planner](../../crates/collective-storage/src/partition/plan.rs)
implements this fold. The alternative content-defined rule uses a
deterministic anchor in the child CID rather than a file offset: interpret
the last eight digest bytes as a little-endian rank and prefer a cut when
`rank * (T - min) < (w - b) * 2^64`. The sibling-packing alternative combines
declined, exclusive children of one parent, in order, within the same
weight and format checks. Neither alternative determines membership at read
time. The manifest does.

### Validate the handoffs, not just the inventory

For each verified inventory `M`, derive `entry_roots` as members with no
incoming edge from `M`, and `stop_boundaries` as the union of visible
child CIDs minus `M`. A handoff is a stop in one cut that is an entry in
another. Require exact equality with both header lists. Walking from entries
without crossing stops must be acyclic and reach exactly `M`. An unfamiliar
envelope yields `UnknownChildren`; inventory alone is insufficient.

Given **such validated cuts**, check the finite set of distinct headers
for advertised root `R` without rereading the inventories:

1. Let `E` be the union of entries and `B` the union of stops. Require
   `R` in `E` and `E == {R} union B`. Check both directions.
2. Draw an edge to **every** shard whose entries intersect a shard's stops.
   Search from all headers containing `R` as an entry. Reject any
   unreachable shard, even a detached group closing its own stops.
3. Remove zero-incoming-edge shards in turn. Reject if this topological
   sort does not consume the whole graph. Reject a bad **combination**,
   not its individually valid constituents.

For example, a cut owning `R` can stop at `A,B` and hand both off to one
pack with entries `A,B`. Removing `B` from the pack's entries leaves a
gap; adding an unrelated entry fails even though the pack is reachable.
Conversely, a detached pair of headers handing `X` to `Y` and `Y` to `X`
can pass set equality but not reachability.

Even valid cuts can form a cycle. On the two paths `R -> A -> C -> E`
and `R -> B -> D -> F`, take these cuts:

| Members | Entries | Stops |
| --- | --- | --- |
| `R,A,D,F` | `R,D` | `B,C` |
| `B,C,E` | `B,C` | `D` |

Both pass structural verification, equality and reachability. The second
hands `D` **back** to the first. Split the first into `{R,A}` and `{D,F}`
and the second is reusable between them. The
[coverage tests](../../crates/collective-storage/tests/shard_contracts.rs)
exercise all three checks. Along any path from `R`, each edge now either
stays inside a verified cut or has a checked next entry. This proves
coverage, not local possession: only structural verification and durable
retention across `LocalStore::flush()` permit a complete replica claim.

## Manifest layout and admission limits

Keep the [draft byte specification](../../spec/formats/draft-shard-v0.md)
unchanged. Descriptor version `0x81` fixes **all** layout choices; peers
cannot choose page sizes or fill rules. Sort unique `(CID, raw length)`
entries by canonical CID bytes; reject conflicting lengths. For `N` objects:

- Set `P[0] = ceil(N / 32)` and `P[h+1] = ceil(P[h] / 8)` until the first
  `P[d] = 1`. Require depth `d` and exactly `sum(P)` pages. At `1..=32`
  entries `manifest_root` names the leaf directly, never a wrapper.
- Split `n` consecutive items into `g` pages at offsets
  `i * floor(n/g) + min(i, n mod g)` for `i = 0..g` inclusive. Apply this
  to entries and again to each level of child pages. The first pages get
  the remainder, every leaf is at depth `d`, and internal nodes have 2–8
  children. Thus 33 entries split `17+16`; 257 require nine leaves,
  two parents with `5+4` children and a root.

| Check | Limit |
| --- | --- |
| Descriptor and each manifest page, separately | 65,536 B each |
| `entry_roots` / `stop_boundaries` | 1–256 / 0–1,024, sorted, distinct and disjoint |
| Inventory length per object | 1–4,194,304 B; checked counts and byte subtotals |
| Depth and object count | `d <= 4`, hence `N <= 32 * 8^4 = 131072` |
| Pages | `4096 + 512 + 64 + 8 + 1 = 4681` maximum |
| All manifest pages, excluding descriptor | 8,388,608 B maximum |

Cap intake before hashing; verify each CID over exact bytes before parsing.
At descriptor admission require `N = total_objects >= len(entry_roots)`
and `N <= total_bytes <= N * 4194304`. The reference cut cap is a writer
policy, not a new bound on other publishers' descriptors. Check depth,
pages and the following minimum **before fetching the root page**.
Page count fields here fit one byte; the minimum framed CID takes four.
A leaf needs `12 + 5 * entries` bytes and an internal page
`13 + 14 * children`. Thus the initial minimum is:

```text
12 * P[0] + 5 * N + sum(h = 1..d, 13 * P[h] + 14 * P[h-1])
```

At each verified page replace its minimum by its actual length. Before
any further child or sibling request, require `actual + remaining_min`
within the byte cap, counting missing pages at their minima. Check the
page budget, version, expected kind, level, fill, exact child counts,
ordered non-overlapping CID ranges and subtotals before descending; match
each child to its commitment. Use wide checked arithmetic. A hash mismatch
implicates the serving peer; a CID-valid false commitment implicates the
publisher. An unsupported format is neither fault.

The [local encoding study](../../scorecard/records/adr-0015-layout.json)
used actual verified 128 B chain nodes, **not** alternative wire formats.
Lowering the direct threshold to 16 turned a 32-entry leaf (1,196 B)
into three pages (1,437 B). At 33, greedy and balanced splits both cost
1,474 B, but the largest page was 1,196 versus 641 B. At 1,025, fanouts
4/8/16 took 46/39/37 pages and 43,356/42,513/42,267 B. Doubling leaf
capacity alone cut this to 21 pages but raised peak page size from 1,196
to 2,269 B. These are trade-offs, not evidence to change a version.
The maximum plan needs at least 777,637 B; 131,073 entries already require
depth 5 and 4,687 pages. The [format vectors](../../spec/vectors/draft-shard-v0/README.md)
also exercise rejection before descent.

## Edits, indexes and wrapper changes

**Repartition against a specified prior snapshot.** Cache verified lengths
and links by CID, not a claim of continued possession. Load only new CIDs
for `R2`, recompute reachable parent sets, and keep a prior cut if all its
entries survive, packed entries remain exclusive siblings and no newly
dedicated diamond lies inside it. Jump from a reused entry to its old
stops, fix those handoffs in the plan, and refold the remaining fragments.
Revalidate the resulting covering. The same graph, policy and prior cuts
give the same result; a fresh partition need not rediscover historical
boundaries.

Keep byte-identical descriptors and manifest pages by CID. A changed
inventory can shift sorted page ranges; reuse only actually identical
pages, not pages at the same offset. Report new shard IDs as
`|IDs(R2) minus IDs(R1)|`, independently of new data objects. Do not
duplicate paths back to `R` or delete shared blocks while another retained
edition, cut or pin needs them.

**Index entries, not every object.** Associate the advertised root with a
separate content-addressed [directory](../../crates/collective-storage/src/shard_index/mod.rs).
Its flat block binds that root to sorted entry CIDs, each with a sorted
distinct set of bare `ShardId`s. The union is the covering set. Apply removed
and added IDs to their entry rows; drop empty rows. Write a new flat block
and preserve old snapshots for old citations. This rewrites the whole small
directory, not every shard. The edition does not authenticate the reverse
mapping: verify index blocks against their expected CIDs and check the
covering independently.

Try local storage first. For a remote path use the entry row at the root
and each stop, reusing the directory during the read. Inside a cut try
the last provider. A missing row, unavailable index or failed hint is
**not evidence of absence**. Keep other peers eligible. Verify every
object against the citation or its verified parent's link
([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)), not against
a routing suggestion. No directory is required to read local content.
Use the flat form only where it fits one bounded control reply; otherwise
fall back to object lookup. This study does not establish that a linear
directory fits a 50 TB archive.

**Advance from the data outwards**, one bare root at a time. In the
[ADR 0013](./0013-commit-history-edition-chaining-and-mutable-heads.md)
single-target examples below, `D` denotes the data directory's rows and
`S_X` a separate wrapper cut starting at `X`:

| Advertised root | External directory | Required handoffs above the data |
| --- | --- | --- |
| Data `R1` | `D`, including `R1 -> S_R1` | None |
| Public commit `C1` | `D` plus `C1 -> S_C1` | `C1 -> R1` |
| Private envelope `E1` | `D` plus rows for the encrypted `C1` and `E1` | `E1 -> C1 -> R1` |

The [wrapper fixtures](../../crates/collective-storage/tests/partition.rs)
use real encoded wrappers, not head exchange. Rewrapping `E1 -> E1'`
removes one ID and adds one. Advancing from that snapshot to a new
bare-parent `C2` over `R1` removes the old envelope and commit cuts and
adds just `S_C2`; a new outer envelope is another independent step.
Both changes replace **zero data IDs or data manifest pages**. Historical
parents are payload mentions, not links. A separately indexed optional
`HistoryIndex` can retain `C1` even as an interior member without an entry
row. It cannot make the current edition incomplete.

## Evaluation

### What was paired

The [Full snapshot](../../scorecard/records/adr-0015/full.json) and
[Holdout snapshot](../../scorecard/records/adr-0015/holdout.json) record
the [paired trials](../../crates/collective-sim-cli/docs/external/shard-experiments.md)
at `9529897`. Each of 11 alternatives changed **one** control field.
We ran [six Full scenarios](../../scenarios/full/README.md), `10000..=10019`,
then [five protected scenarios](../../scenarios/holdout/README.md),
`90000..=90019`, with separate `direct` and `tor` results: 2,640 and
2,200 pairs respectively. Each pair ran both arms twice. Input hashes,
ordered seeds, control observations and edition roots matched. No replay,
corrupt-acceptance, storage-budget or pin-eviction check failed.

Both arms used the same full-copy target (`k_target`), placement rule,
ideal directory of flushed providers, event schedule and `GetObject`
fetches. Which hosts actually get a cut can still change with its entry.
Neither arm gets free remote index bytes. The implicit arm crawls verified links
between the same two boundary lists; it uses matched shard IDs only as
join labels and has no inventory or advance reservation by object length.

Read each table as nearest-rank medians across 20 seeds, taking percentiles
within each seed first. **Paired differences** subtract control from
candidate on each seed before taking the median. The snapshots include
quartiles, worst seed, deterministic 95% bootstrap intervals (10,000
resamples) and two-sided Wilcoxon signed-rank tests. Treat small or
inconclusive movements as descriptive, not wins. A missed edit or repair
deadline makes that seed's completion measure null, never zero. Keep
those seeds in the denominators.

### Inventory cost versus implicit cuts

The 4 KiB workload has 128 leaves and targets five copies; the diamond
workload targets four, with 64 logical leaves of 8–24 KiB and both leaf
and interior sharing. Metadata is final
durable namespaced storage / total metadata wire bytes. Control share uses
the post-warmup window. Used space is final durable bytes divided by
surviving budgets **after local deduplication**. Opening is time to first
verified page (TTFP). Edit cost is p95 transmitted bytes / seconds until
durable copies, including required index and retention records. Repair
counts both directions over the union of departure windows, not just
retransmitted payloads.

| DAG | Link | Inventory | Metadata B, stored / wire | Control | Used | TTFP p50 / p95 ms | Edit p95: TX B / delay s | Repair B |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 4 KiB | direct | Implicit | 34,490 / 128,652 | 5.14% | 0.2497% | 97 / 250 | 30,856 / 431.78 | 2,230,784 |
| 4 KiB | direct | Manifest | 80,140 / 169,956 | 6.57% | 0.2539% | 97 / 250 | 33,420 / 431.81 | 2,261,991 |
| 4 KiB | tor | Implicit | 34,490 / 128,652 | 5.14% | 0.2497% | 2,169 / 2,215 | 30,856 / 433.96 | 2,230,784 |
| 4 KiB | tor | Manifest | 80,140 / 169,956 | 6.58% | 0.2539% | 2,169 / 2,215 | 33,420 / 434.52 | 2,261,991 |
| Diamonds | direct | Implicit | 52,128 / 188,136 | 4.39% | 0.2535% | 129 / 311 | 131,367 / 244.01 | 2,290,052 |
| Diamonds | direct | Manifest | 81,376 / 219,002 | 4.95% | 0.2567% | 129 / 311 | 134,112 / 244.08 | 2,311,126 |
| Diamonds | tor | Implicit | 52,128 / 188,136 | 4.38% | 0.2535% | 2,861 / 3,305 | 131,367 / 246.93 | 2,290,052 |
| Diamonds | tor | Manifest | 81,376 / 219,002 | 4.95% | 0.2567% | 2,861 / 3,305 | 134,112 / 248.00 | 2,311,126 |

Both representations verified 480/480 reads per row. Reader wire cost
was 166,704 B (1.696 times useful bytes) on small objects and 932,763 B
(2.292 times) on diamonds. On small objects the manifest cost an additional
45,650 B of stored metadata and 2,564 B per p95 edit on every pair.
Keep that cost for independently verifiable missing sets and exact
incremental admission, **not** for a read speedup. It is not always cheap:
on each tight-budget retirement workload the implicit arm converged on
20/20 edits per profile, the manifest on only 13 direct and 16 Tor.

### Locality, target size and sharing

Full 4 KiB results below use the same 1 KiB minimum and 4 MiB maximum.
Byte columns are separate medians that coincided on both profiles.

| Change from control | Initial shards | New shards p95 | TTFP p95 ms direct / tor | Metadata stored B | Edit p95 B | Repair B |
| --- | --- | --- | --- | --- | --- | --- |
| Weight, 32 KiB | 17 | 2 | 250 / 2,215 | 80,140 | 33,420 | 2,261,991 |
| Content-defined | 52 | 3 | 251 / 2,643 | 174,485 | 47,700 | 2,639,702 |
| Pack siblings | 17 | 2 | 250 / 2,215 | 80,140 | 33,420 | 2,261,991 |
| Target 16 KiB | 81 | 2 | 251 / 2,628 | 245,924 | 51,564 | 2,409,339 |
| Target 64 KiB | 14 | 3 | 250 / 2,620 | 76,832 | 37,908 | 2,661,595 |
| Target 256 KiB | 2 | 2 | 250 / 2,209 | 69,895 | 47,076 | 3,873,714 |

At 32 KiB the in-place correction and 64 B prepend each wrote four new
data objects and two new shards, reusing 15 IDs and 15 pages. They sent
33,164 and 33,420 B respectively. At 256 KiB neither ID survived either
edit, though one of eight pages did. The larger cuts reduced read
amplification to 1.436, but added 13,656 B per p95 edit. On the sleeping
laptop workload they also reduced direct control share from 17.08% to
2.59%. We accept more directory traffic there to limit churn and repair
cost on the editable workload.

The Full reference cuts never exceeded 12 objects, 43,329 raw bytes or
456 B per page. The 256 KiB trial reached 74 objects per cut; the Holdout
control reached 53. These observations support keeping the direct leaf
path, not inferring a new safety ceiling from typical traffic.

Two supplemental Full probes reshaped the same 128 leaves in memory.
At depth eight the weight rule made 17 shards, CID anchors 34 (Tor p95
3,554 versus 4,381 ms). On a single 128-child parent, packing reduced
123 shards to 17 but left the 8,770 B directory and 5.579 read amplification
unchanged: each entry still needs a row. On the correlated-failure graph
packing cut 37 shards to 32, but restored only 36/40 direct waves versus
39/40. Do not pay the extra grouping and invalidation complexity by
default.

The local 1,025-node chain produced four weight cuts versus seven anchored
cuts. On a parent with 128 B, 512 B and 4 KiB children, packing made six
cuts instead of 28 but raised descriptor plus manifest bytes from 8,945
to 13,375. Separately, lowering the minimum to 1 B made 111 cuts; raising
it to 8 KiB coalesced all 160 KiB. Making the target a hard limit made
110 cuts. Keep the voluntary minimum and allow a single maximum-size
object: 4 MiB worked, one more byte failed the object bound.

For diamonds we also allowed overlap when **all distinct reachable bytes**
fit a threshold and every participating parent could absorb the fragment.
The median initial graph had 47 distinct objects. The following values
count extra owned occurrences, not extra copies on a common disk.

| Overlap limit | Shards / extra occurrences | Time-weighted GB per useful GB direct / tor | New shards p50 / p95 | Repair B direct / tor |
| --- | --- | --- | --- | --- |
| 0 | 26 / 0 | 2.177 / 2.177 | 3 / 4 | 2,311,126 / 2,311,126 |
| 16 KiB | 25 / 8 | 2.263 / 2.263 | 3 / 4 | 2,595,178 / 2,595,178 |
| 64 KiB | 26 / 25 | 2.492 / 2.492 | 4 / 4 | 3,228,778 / 3,228,778 |

Saving one cut did not warrant extra cross-host storage. At 64 KiB the
direct paired storage increase was 0.241 [0.221, 0.307] GB/useful GB and
the median exceeded the 2.4 ceiling. Dedicated cuts cost more handoffs
for tiny shared leaves but bound duplication without guessing fan-in.

### Directory and hint alternatives

On Full small objects, count new encoded index **plus** hint bytes relative
to the previous edition (p50 per edit). Round trips are successful remote
metadata block fetches by readers over a run, not object fetches, local
hits or failed attempts. Both profiles had 96 verified remote object
fetches with the flat control.

| Directory / hint | Initial B | New B | Round trips direct / tor | Paired p95 TTFP change direct ms [95% interval] | Paired change tor ms [95% interval] |
| --- | --- | --- | --- | --- | --- |
| Flat, no hint | 1,244 | 1,244 | 24 / 24 | Reference | Reference |
| Paged entries | 1,595 | 654 | 82 / 82 | +126 [110, 141] | +1,203 [1,186, 1,213] |
| Flat + Bloom | 2,420 | 2,420 | 48 / 48 | +45 [39, 53] | +1,085 [1,077, 1,098] |
| Flat + Merkle prefix | 12,342 | 8,490 | 96 / 96 | +134 [128, 143] | +1,624 [1,603, 1,631] |

All six latency differences had `p < 0.001` and exceeded both 5 ms and
2%. Paging by the high four digest bits reused untouched buckets, saving
804 B per p95 edit, but fetching the root and relevant pages serialized
more requests. A Bloom filter (256 bits per shard, three positions, false
positives possible) or a Merkle prefix tree indexing **every** owned CID
added lookups inside cuts. On diamonds the same alternatives required
126, 41 and 62 Tor metadata round trips respectively versus 24 flat.
Keep exact handoffs; none of these hints can prove membership.

### Holdout verdict and rollout

**Reject default activation.** Even on Full, control p50 direct edit
propagation was 431.81 s on small objects and 244.05 s on diamonds,
against [ceilings](../../scorecard/thresholds.json) of 115 and 65.5 s.
Correlated failures left four objects below target in one direct wave.
No manifest variant converged on every Full retirement edit.

We fixed the reference and alternatives on Full, then ran the matrix
once on Holdout without retuning:

- **Durability:** Every arm missed **all 60 direct** staggered repair
  deadlines. The control lost no objects, but summed 1,012 below-target
  object observations across those waves. Tor restored 60/60, with
  median worst-wave recovery 32.56 s. Repair windows cost 605,592 B direct
  and 998,790 B Tor; less traffic did not mean successful repair. Some
  alternatives also lost objects. Summed over direct waves, lost-object
  counts were 12 and 86 for 16 and 64 KiB overlap, 72 for paging and
  eight for Bloom. These are not distinct CIDs across waves.
- **Edit cost:** Shared-offset edits converged 83/100 direct and 97/100
  Tor. Each retirement mode converged 37/40 direct and 40/40 Tor.
  Worst-seed direct retirement reads were 14/16, below 95%; seven seeds
  per mode had censored p95 latency.
- **Opening and hosting:** The mobile control verified 1,100/1,100 reads
  per profile but amplification was 2.608 direct and 2.745 Tor versus
  ceilings of 1.95 and 2.20. Bloom reversed the Full latency direction
  here (Tor p95 10,474 to 3,986 ms), while raising Tor amplification to
  2.858. This is not a general win.

**Separate official gate.** The ordinary [Stage 2 comparisons](../../scorecard/README.md)
passed on `direct`, `tor` and `dual` (219 Full and 132 Holdout rows).
An additional 20 disjoint local Holdout draws passed replay and safety
on that path only. Relative to the locked baseline, ordinary Holdout
`collect_unreferenced` used 7.533 versus 7.258 GB/useful GB direct
and 10.213 versus 9.963 dual, within 7.7 and 10.6. These shifts are not
shard effects. Neither the official pass nor replay safety overrides the
experiment's failures. Never compare `objects_pre_sharding` to shard
counts or use the experiment as `compare` input.

### Reproduction and compatibility

Build with `cargo build --locked --release -p collective-sim-cli`. From
the repository root repeat the following for each key in the snapshot's
`experiment.source_sha256` (use `holdout` instead of `full` only at an
acceptance gate):

```sh
target/release/collective-sim-cli shard-experiment full \
  --jobs 8 --vary implicit --output "$TMPDIR/full-implicit.json"
```

For supplemental probes add `--scenario full-churn-edits-small-objects`
and `--shape deep` or `--shape wide` with `--vary multi-root` or
`--vary content-defined`. Neither changes a locked input. See the
[snapshot conventions](../../scorecard/records/README.md) for pairing.

Revisit deployment only after reliable propagation and repair, bounded
large-directory tests and a new paired gate. Switching the official unit
requires an isolated [ADR 0008](./0008-scorecard-for-evaluating-changes.md)
re-baseline. Placement, erasure coding and provider discovery remain
separate decisions. This is not live Tor or disk calibration.

Changing cut policy can change the covering and external index, not the
edition. A different page layout needs a **new descriptor version**, new
verification rules, rebuilt manifests, IDs and indexes; never reinterpret
old bytes. Keep alternate layouts local. Durable readers reject draft
IDs; durable formats require new IDs, specifications, vectors and an
independent implementation per
[ADR 0004](./0004-implementation-language-and-stored-formats.md) and
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md).
