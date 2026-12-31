---
title: Shard redundancy, placement, repair, and Reed-Solomon coding
description: Keeps full copies as the preservation unit after paired recovery trials, and defines independent placement, possession checks and outage-aware repair.
author: Collective contributors
ms.date: 2026-12-26
ms.topic: reference
keywords:
  - adr
  - sharding
  - replication
  - erasure-coding
  - repair
  - simulation
estimated_reading_time: 16
subsystems:
  - Storage
  - Versioning
  - Networking
  - Simulation
---

## Decision summary

**Keep full copies. Do not adopt hybrid Reed-Solomon coding or enable
shard replication by default.** A shard is a set of objects a host can
verify and retain independently. In the [protected trials](#holdout-verdict),
coding sometimes saved space but left fewer readable copies. After
staggered departures the candidate targeting one complete copy plus
coded fragments missed every repair deadline on both networks.

1. Keep pins readable locally. Protect the paths into a collection, its
   indexes, policy chain, envelopes and commits with whole copies. Use
   full copies for cold data too. Only a structurally verified, flushed
   shard counts as a complete shard replica.
2. Place copies across independent failure domains. Challenge for actual
   bytes, not just a manifest entry. Passing a challenge proves recent
   access, not that two volunteers have two disks. Never retire a local
   copy on that evidence alone.
3. Keep sleeping disks assigned. Prioritize confirmed losses and the last
   good copy. Bound repair traffic separately from storage growth.
4. Keep coding experiments outside the edition. Changing protection never
   changes the shard identifier (`ShardId`), the edition index or a citation.

**Scope.** These are preservation rules and a reference for experiments,
not a deployment of placement, discovery or storage proofs. Retain
[ADR 0015](./0015-shard-partitioning-and-edition-indexes.md)'s ordinary
whole-graph default and [ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s
copy-based durability measures. The [draft recovery format](../../spec/formats/draft-recovery-v0.md)
remains simulation-only.

Status: Accepted

## Why full copies remain the reference

A branch with 500 GB free can hold only 1% of the
[example 50 TB library](./0001-decentralized-local-first-storage.md#when-a-branch-goes-offline).
Three or five copies need 150 or 250 TB before overhead. A **systematic
erasure code** keeps
`k` original pieces (source symbols) and adds `m` computed pieces (parity).
Any `k` distinct intact positions in a correct Reed-Solomon codeword
recover the input. With `10+6`, raw space would be 80 TB, or 130 TB with
one extra complete **hot copy** for immediate reads.

Those figures assume every position can be placed and existing copies
can go away. They ignore pins, framing, metadata, transfers and the time
until another branch can open a page. A small shard can cost more to
protect than to copy. Worse, storing less can mean protection **failed**.

Each object has a content identifier (CID) that commits to its exact
bytes. A **cut** groups objects in the edition's Merkle directed acyclic
graph (DAG) into a shard, with links to other cuts called handoffs.
Choose protection only after cutting. The data and cuts stay fixed.

### What to keep

Set `k_target` by community policy and feasible honest capacity. It is a
target for complete copies, **not** the source count `k`. Do not silently
lower a target to the number of successful placements.

| Role | Preservation rule |
| --- | --- |
| User pin | Keep all required verified objects on that device, independent of outside redundancy. No eviction to make room for a repair. |
| Root and spine (cuts handing off to other cuts) | Keep whole replicas. A missing ancestor can invalidate many otherwise intact pages. |
| Directory, descriptors, manifest pages and any recovery records | Replicate intact. Recovery must not depend on decoding the very data its instructions describe. |
| Living collection | Keep whole policy-chain and envelope-to-commit cuts. A new reader needs both before reaching the data. See the [boundary comparison](#living-collection-bootstrap). |
| Other cuts | Target full copies. Additional hot copies can serve demand. Only experiments may substitute a separately configured hot minimum plus coded positions on cold cuts. |

Choose roles from verified links and explicit local policy, not by asking
blind hosts to interpret application data. A pin protects its reachable
objects even if the archival hot minimum is zero. Try local bytes first,
then a full provider for an individual object, not a whole shard. Keep
an offline read independent of directories, proofs and peers
([ADR 0001](./0001-decentralized-local-first-storage.md)).

## Placement and evidence of storage

### Count independent losses, not names

A **Sybil** operator can run many apparently mature identities from one
disk. A **failure domain** is a group likely to disappear together, such
as one operator, storage backend or site. Use the following local rules
for placement and handoff, including on Tor without client IP addresses:

1. Restrict discovery, transfers, proofs and repair to the correct pool.
   Public Commons membership grants no access to a Private Community.
   Require its collection-scoped admission credential even for a blind
   helper. Admission grants no read keys. Keep identities and circuits separate
   across private collections and Tor-only versus direct serving. Never
   fall back to direct transport for a Tor-only holding.
2. Sample offers through multiple independent introductions and local
   contacts. Cap the influence of one introducer. Prefer sustained verified
   service, diverse uptime histories and recent successful challenges,
   with randomized tie-breaking. Give newcomers bounded trial placements
   and protect capacity for anonymous reads. No global reputation or bans.
3. Start with verified holdings. Group known common operators, shared
   backends and strongly correlated outages conservatively; use local
   administrative knowledge or independently corroborated stewardship,
   not self-declared labels. Correlation is a reason to diversify, not
   proof of wrongdoing. Fill distinct groups first. Count at most one
   slot per group for a shard, including across hot and fragment slots.
   Never put two positions on one disk and call them independent.
4. Treat uncorroborated claims as provisional, even after repeated passes.
   Seek surplus placements in the open pool. Before a voluntary handoff,
   flush the replacement, renew evidence, exclude the departing copy and
   test that the target still holds after removing any one suspected
   common-fate group. If independence or capacity is insufficient, keep
   the copy and report a deficit. Never override a pin or force a volunteer
   to exceed a limit. A user choosing to leave is not a safe handoff.

Remote flush acknowledgements and sampling are evidence, **not** the
simulator's knowledge of distinct honest stores. Proxying challenges to
a shared disk can still work. Neither different onion names nor fast
replies prove independent placement.

### Randomized proof-of-storage challenges

Use a bounded, authenticated exchange within that pool. Bind each request
and response to the scoped claimant and session, a fresh unpredictable
single-use value (nonce), expiry, claim kind, bare `ShardId` and random
selector. Challenge at admission and at intervals before renewal.
Pin expected commitments before asking; never accept a root chosen by the
responder. Randomize times and sample peers concurrently to limit reuse
of one backend. Reject replay, substitution and unsolicited data.

| Claim | Verifier chooses | Responder must return in the bound response |
| --- | --- | --- |
| Full shard | Uniform random owned byte offset in the authenticated inventory | Path of committed pages from `manifest_root` to the containing entry, plus the **whole** selected raw object |
| Fragment | Expected recovery-record CID and a random position among those claimed | Position and **whole** committed symbol, including padding |

For the first, verify page CIDs, shape, ranges and subtree byte totals
against the already validated manifest, resolve the offset independently,
then check the original object CID and length. For the second, verify
the record binding, indexed fragment CID, width and source padding.
The current commitments do not authenticate arbitrary short slices.
A Merkle inclusion proof (the path authenticating an inventory entry),
an echoed nonce, or a digest of public identifiers alone is insufficient.
A pass renews only a time-limited observation for that claim, not a full
audit, proof of flush or permission to delete.

Bound challenge frequency, concurrent work, total bytes and lifetime
per peer and globally before hashing. Apply local penalties to provably
false responses, not high latency, overload, disconnection or timeout.
Let unanswered evidence expire and retry with bounded, decaying backoff.
These constraints follow [ADR 0012](./0012-threat-model-and-privacy-goals.md);
the tests below do not certify resistance to collusion.

## Recovery contract for experiments

Use [ADR 0014](./0014-shards-as-unit-of-replication.md)'s canonical
descriptor and paged inventory unchanged. Obtain the expected recovery
record CID from a separate, pool-scoped association.
The immutable record commits, in order, to the following:

```text
record version, coding scheme, framing version, bare ShardId,
k, m, unpadded frame length, ordered fragment CIDs[0..k+m)
```

Hash the exact canonical record bytes for its own CID. Each fragment CID
hashes one complete symbol. Equal CIDs may occupy different positions;
do not sort or deduplicate the vector. Keep peer locations and replica
targets outside both records. Multiple codings can coexist for one shard;
never mix their positions. Neither the edition nor its directory,
descriptor or manifest points back to a coding.

Follow the [byte specification](../../spec/formats/draft-recovery-v0.md)
and [vectors](../../spec/vectors/draft-recovery-v0/README.md):

1. Bound intake, then check each CID over exact bytes **before parsing**.
   Verify the record against its expected CID and shard, and independently
   verify the descriptor and entire canonical manifest. The draft bounds
   the record to 16 KiB, frame to 8 MiB and coded bytes to 32 MiB.
   Require positive `k,m` and `k + m <= 255`. Use checked arithmetic.
2. In canonical manifest order concatenate each minimal unsigned length
   prefix and the original opaque object bytes. Verify every original
   CID and `raw_byte_length`. Right-pad with zeros to `k` equal symbols
   of width `ceil(frame_len / k)`. Use the draft's RFC 5510 systematic
   Reed-Solomon construction over the 256-element field. Descriptors,
   pages and external children are not in the frame.
3. Verify **every** supplied fragment against its indexed commitment,
   including surplus inputs. Require exact widths and zero source padding.
   Prefer intact local symbols. Use `k` distinct verified positions,
   copying present sources without interpolation and checking regenerated
   sources against their commitments. A direct source read is not yet an
   object. Re-encoding a replacement must reproduce the committed codeword.
4. Discard only prescribed padding. Decode one bounded length per entry,
   hash those raw bytes against the **original bare CID**, independently
   compare to the manifest `raw_byte_length` and consume the frame exactly.
   Release or store **nothing reconstructed** until all objects pass,
   even with all systematic sources present.
5. Only [ordinary admission](../../crates/collective-host/docs/external/shard.md)
   creates a full replica: verify visible links, exact entry roots and
   external stops, acyclic reachability of the entire inventory and no
   unknown children. Flush objects, inventory and retention metadata with
   `LocalStore::flush()` before advertising. A fragment, a successful
   decode or even a complete volatile inventory is not a flushed replica.

**Coding is not encryption, confidentiality or authentication.** Source
symbols can contain plaintext and parity can disclose information. Apply
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)
before framing. Hosts operate on bare CIDs and opaque bytes, never
`ObjectRef` capabilities, `ObjectKey` values or a wire flag revealing pins.
Keep at-rest blinding and transport isolation independent of coding.

## Repair, corruption and retirement

**Do not treat a failed dial as a departure.** Keep the assignment during
ordinary sleep. For a suspected loss, reprobe on a jittered schedule.
Reassess at the expected wake time or claim expiry, whichever comes
first. If the deficit persists, start a replacement. Bound grace by the
latest safe start: the repair deadline less the estimated time to transfer,
verify and flush on that link profile. Recheck the deficit before copying.
Cancel duplicate work if the host returns with intact bytes.

Bypass grace for confirmed departures, verified corruption or imminent
loss of the last recovery path. First protect essential metadata and
single surviving copies, then restore wider deficits. In coding trials
prioritize a last quorum with no hot copy. Coalesce work per shard and
position, bound concurrency and retries and report when no verified source
remains. Replenish on another independent disk, not beside a survivor.
The [placement fixture](../../crates/collective-sim-cli/src/experiment/placement.rs)
knows sleep and departure events; it tests the distinction, **not** a
production failure detector or a particular grace duration.

Prefer a full provider for repair. A full holder with the record can
generate one symbol. Classic repair of a lost position from fragments
instead reads `k` survivors to write one symbol: `k * width` input for
`width` restored before metadata, retries or local reuse. Rebuild only
the missing position unless a full copy is needed. Locally repairable
codes add parity groups to reduce that fan-in. Do not add another code
or a fixed repair timer before placement and deadline failures are solved.

Reserve only missing bytes, positive replacement growth and unheld
metadata after local verification and deduplication. Charge rejected
responses and retries to a separate finite intake budget shared by the
[recovery session](../../crates/collective-host/src/recovery/fetch.rs).
The [experimental defaults](../../crates/collective-host/src/shard/config.rs)
limit intake to 128 MiB, retries to three per item and 16 overall.
Apply timeouts and progress limits too. A full disk may allow a same-size
repair; it does not buy unlimited wire traffic.

| Evidence | Action |
| --- | --- |
| Corrupt local bytes | Stop crediting the copy, repair in place and flush. No peer or publisher penalty. |
| Raw reply fails its expected CID | Discard, charge intake and penalize the serving peer locally. Try another source within budget. |
| Verified fragments contradict framing, padding, width or reconstruction | Reject the publisher's recovery record, not honest servers or an otherwise valid shard. |
| Original CID verifies but the manifest length is false, or verified links disprove the inventory | Quarantine the offending `ShardId` under ADR 0014. |
| Unknown format, insufficient survivors, exhausted local cap | Report unsupported, unavailable or resource-limited respectively. Neither a successful read nor proof of malice. |

On retirement or eager revocation, remove retired edition references
after the local grace period. Mark remaining editions, directories,
retained shards, pins, shared children and in-progress admissions. Retain
their inventories, records and all referenced source **and** parity CIDs.
Abort collection on incomplete local reachability. Sweep only unreferenced
objects, records, fragments and pages, deduplicating across codings; flush
the changes. Repeat after the final pin is released. This is
[local reclamation](../../crates/collective-host/src/recovery/release.rs),
not global deletion or retroactive revocation.

## Evaluation

### Paired design

The [Full snapshot](../../scorecard/records/adr-0017/full.json) and
[Holdout snapshot](../../scorecard/records/adr-0017/holdout.json) record
the [recovery experiments](../../crates/collective-sim-cli/docs/external/recovery-experiments.md)
at `983e5f4`. Each configuration ran all [six Full scenarios](../../scenarios/full/README.md)
on seeds `10000..=10019`, then once on the [five protected scenarios](../../scenarios/holdout/README.md)
on `90000..=90019` without retuning: 1,200 and 1,000 pairs respectively.
Each arm ran twice. Ordered seeds, input hashes, budgets, workloads,
edition histories, shard sets, manifests and flat directories matched
within pairs. Safety and replay checks passed, including zero corrupt
acceptances, budget violations and pin evictions.

Both arms used ADR 0015's 32 KiB single-root subtree cuts, separate shared
branches, explicit manifests and no routing hints. Both kept initial
holdings, used the same volunteer-first placement order and ideal directory
of flushed providers, and paid for fetched bytes. Actual placements can
differ. The scheduler uses separate participating disks for symbols,
outside the hot set; unfilled positions stay visible. This is **not**
the independence or challenge protocol proposed above.

| Candidate vs all-full control | Sources + parity | Minimum hot copies | Additional workload in both arms |
| --- | --- | --- | --- |
| `hybrid` (main comparison) | 3+2 | 1 | None |
| `cold` | 3+2 | 0 | None |
| `wide` | 10+6 | 1 | None |
| `whole_boundaries` | 3+2 | 1 | Policy and envelope/commit cuts kept whole |
| `coded_boundaries` | 3+2 | 1 | Same cuts; candidate also codes them |

The small code tests a five-disk archive; the wide code tests the
illustrative storage ratio against finite participant pools. Neither
is a recommended parameter. Below, **F / H** means full control / main
hybrid. Values are nearest-rank medians across 20 seeds after computing
within-seed percentiles. Paired shifts subtract F from H **before**
taking the median. Snapshots include quartiles, worst seeds, deterministic
95% bootstrap intervals (10,000 draws) and two-sided Wilcoxon signed-rank
tests. No paired claim for censored latencies or incomplete times.

### Opening and hosting

Time to first verified page (TTFP) includes path and index fetches.
All rows verified 480/480 reads in each arm. Read amplification divides
reader wire bytes by verified useful bytes. Storage is the ratio of
durable to useful byte-time after warmup, including metadata and pins;
final bytes are a separate, deduplicated snapshot of surviving disks.

| Full workload | Link | TTFP p50 ms F / H | TTFP p95 ms F / H | Paired p95 change ms [95% interval] | Read amplification F / H | Storage GB/GB F / H | Final durable B F / H |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 4 KiB leaves | direct | 97 / 98 | 250 / 253 | -1 [-11, 5] | 1.696 / 1.670 | 5.279 / 5.315 | 2,794,967 / 2,596,921 |
| 4 KiB leaves | tor | 2,169 / 2,562 | 2,215 / 2,647 | +426 [416, 439] | 1.696 / 1.671 | 5.278 / 5.452 | 2,794,967 / 2,686,385 |
| Shared branches | direct | 129 / 127 | 311 / 309 | -2 [-9, 9] | 2.292 / 2.277 | 2.177 / 2.317 | 2,422,589 / 2,334,642 |
| Shared branches | tor | 2,861 / 2,933 | 3,305 / 3,741 | +429 [406, 450] | 2.292 / 2.277 | 2.177 / 2.411 | 2,422,589 / 2,473,777 |

Both Tor latency increases exceed 5 ms and 2% (`p < 0.001`); neither
direct interval excludes zero. The apparent final space saving on small
objects was not a lower storage bill over time. Direct metadata alone
rose from 80,140 to 879,214 B, including fragment storage; control
traffic rose from 6.57% to 9.16%. The initial five holders were not
evicted when coding started. Lower final usage also includes missing
placements.

### Departures and repair traffic

The small-object run lost 45 of 150 hosts simultaneously, including the
publisher; shared branches lost 30 of 120 including the publisher. The
regional run lost 32 of 160 (including the publisher and a replica),
then 24 more. Targets were five, four and three copies respectively.
Count deadlines met on surviving objects; check loss independently.

| Full workload | Link | Restored waves F / H | Worst logical loss F / H | F recovery / below two, s | H waves never back to two |
| --- | --- | --- | --- | --- | --- |
| 4 KiB | direct | 20 / 0 of 20 | 0 / 9.38% | 424.76 / 0 | 17/20 |
| 4 KiB | tor | 20 / 0 of 20 | 0 / 9.38% | 429.79 / 0 | 19/20 |
| Shared | direct | 20 / 0 of 20 | 0 / 2.34% | 278.94 / 0 | 4/20 |
| Shared | tor | 20 / 0 of 20 | 0 / 1.76% | 288.26 / 0 | 9/20 |
| Regional | direct | 39 / 0 of 40 | 0 / 0 | 10,889.67 / 96.10 | 40/40 |
| Regional | tor | 40 / 0 of 40 | 0 / 0 | 10,809.64 / 101.44 | 40/40 |

H recovery time was null throughout. This is partly by design: targeting
one hot copy does not restore three to five full copies. Even F exceeded
the regional [recovery ceilings](../../scorecard/thresholds.json) of 4,000
and 8,300 seconds and missed one direct deadline. Do not deploy either
shard scheduler.

Measure the **union** of repair windows once. All wire includes reads,
transmit and receive at honest endpoints. Background transmission (TX)
excludes readers but includes metadata, retries and failed work. Fragment
TX is a subset. Amplification divides background TX by successfully
restored object plus fragment bytes after deduplication, not by all bytes
requested. Zero restored bytes means null. Columns are separate medians;
do not divide the displayed medians to reproduce a ratio.

| Full workload | Link | All wire B F / H | Background TX B F / H | H fragment TX B | H restored object / fragment B | Amplification F / H |
| --- | --- | --- | --- | --- | --- | --- |
| 4 KiB | direct | 2,261,991 / 2,032,238 | 1,131,039 / 1,016,464 | 952,403 | 69,860 / 55,856 | 1.05 / 7.34 |
| 4 KiB | tor | 2,261,991 / 1,848,888 | 1,131,039 / 924,444 | 885,242 | 69,860 / 301,509 | 1.05 / 2.57 |
| Shared | direct | 2,311,126 / 1,610,065 | 1,155,846 / 812,563 | 257,662 | 534,392 / 31,978 | 1.04 / 1.63 |
| Shared | tor | 2,311,126 / 1,628,280 | 1,155,846 / 825,010 | 308,085 | 534,392 / 95,005 | 1.04 / 1.41 |
| Regional | direct | 5,332,452 / 5,195,890 | 2,353,481 / 2,263,469 | 650,013 | 1,472,085 / 66,293 | 1.05 / 1.50 |
| Regional | tor | 5,320,336 / 5,367,183 | 2,354,055 / 2,378,057 | 807,730 | 1,472,085 / 263,097 | 1.04 / 1.36 |

Less TX on a failed repair is not an efficiency gain. On small objects
the paired amplification increase was 6.30 [4.46, 8.28] direct and
1.52 [1.32, 1.60] Tor. Widening to `10+6` took regional background TX to
4,021,146 B direct and 2,746,749 B Tor, without restoring the copy target.

### What could still be reconstructed?

Audit each cut separately. Let `h` count available verified full copies,
`s` verified positions on distinct online disks and `b` online disks with
the verified record and complete inventory. Sleepers remain durable but
unavailable. For an honestly encoded archive, require `b >= 1`, `s >= k`
**and an actual verified decode**. Its additional disk-loss margin is
`min(s - k, b - 1)`. Zero means the next loss could break recovery;
insufficient inputs have **no** margin. The full-copy path independently
tolerates `h - 1` losses when `h > 0`. Never add these numbers or infer
a margin from fleet-wide totals. This measures material on disk, not
network reachability, live independence or end-to-end edition survival.

Across the 20 regional runs there were 747 distinct-within-run cuts,
428 coded in H. Just after wave two, only 280/428 direct and 408/428 Tor
could decode. At its deadline:

| Link | F cuts with just one available copy | H cuts with just one available copy | H coded cuts at margin 0 / 1 / 2 |
| --- | --- | --- | --- |
| direct | 0 | 428 | 363 / 0 / 65 |
| tor | 0 | 428 | 0 / 0 / 428 |

All 428 archives decoded, but 726 direct positions remained unplaced.
Even `10+6` ended with 404 of 428 direct archives at margin zero and
24 at one; all 428 Tor archives had only one spare disk. A nominal six
parity positions is not six independent survivors.

Conversely, at the small-object deadline H lacked an available full
copy on six cuts direct and four Tor. Only one and zero respectively
could decode without one. With **zero scheduled hot copies**, 35/40
direct and 36/40 Tor cuts lacking hot copies could decode, yet both
profiles recorded 220 lost-object observations. Recovery material can
exist when the required full objects do not.

### Temporary outages, edits and retirement

The 48-hour diurnal run put 90 of 200 hosts to sleep for eight hours
twice, including two initial holders. The median peak was 62 sleeping H
positions. Both arms completed **zero** fragment rebuilds and zero full
recoveries from fragments across each profile, measured over the entire
run, not inferred from the absence of departure windows.

| Link | Steady wire B F / H | Traffic GB/GB/day F / H | Storage GB/GB F / H | Verified reads F / H out of 800 |
| --- | --- | --- | --- | --- |
| direct | 1,284,521 / 1,242,846 | 0.818 / 0.788 | 3.092 / 3.849 | 792 / 793 |
| tor | 1,288,254 / 1,241,278 | 0.818 / 0.801 | 3.092 / 3.850 | 793 / 788 |

This avoided a reconstruction storm, not all costs. H added 0.757
[0.748, 0.763] GB/GB direct and 0.758 [0.748, 0.763] Tor. Its worst
Tor seed verified only 92.5% of reads, censoring that seed's p95.

For the in-place correction and prepend, count actual TX up to convergence
or timeout. Failed windows are not successful edit costs. An edit needs
the new objects, retention markers and directory blocks durably replicated;
one missed edit invalidates that seed's propagation time.

| Workload | Link | New objects / shards p95, both arms | Observed TX p95 B F / H | Edits converged F / H | Propagation p95 s F / H |
| --- | --- | --- | --- | --- | --- |
| 4 KiB | direct | 4 / 2 | 33,420 / 73,167 | 40 / 0 of 40 | 431.81 / null |
| 4 KiB | tor | 4 / 2 | 33,420 / 73,167 | 40 / 0 of 40 | 434.52 / null |
| Shared | direct | 4 / 4 | 134,112 / 134,817 | 40 / 25 of 40 | 244.08 / null |
| Shared | tor | 4 / 4 | 134,112 / 134,817 | 40 / 25 of 40 | 248.00 / null |

The paired median 4 KiB p95 TX increase was 39,747 B on each profile.
Even F's direct p50 propagation took 431.81 and 244.05 s against 115 and
65.5 s ceilings.

On each tight-budget retirement workload F converged on 13/20 edits
direct and 16/20 Tor; H on none. Unpinning alone versus collecting after
grace left 936,813 versus 503,219 durable B in F and 1,076,491 versus
566,607 B in H on each profile. H record charges fell from 14,456 to
8,896 B, source bytes from 103,734 to 69,156 and parity bytes from
69,156 to 46,104. Shared holdings survived; collection did **not** make
all reads succeed (H verified 237/240 direct, 240/240 Tor).

The [local repair companion](../../scorecard/records/adr-0017-repair.json)
isolates causes a traffic total cannot. At capacity, repairing a corrupt
3,000 B object or 2,203 B symbol reserved zero additional bytes. Replacing
a one-byte remnant reserved 2,202 B. One rejected three-byte reply plus
two good symbols cost 4,409 B of fragment intake, excluding metadata.
Another edition, then a retained shard, then a pin each prevented premature
collection. After the last release, one record and two symbols (source
and parity) stayed absent across a simulated crash.

### Living collection bootstrap

Both supplemental arms added the same two-policy chain and an access
envelope linking an encrypted commit (`E_i -> C_i -> R_i`) per data root,
outside the locked data directory. Compare the two **hybrids** to isolate
that decision. No [ADR 0013](./0013-commit-history-edition-chaining-and-mutable-heads.md)
live head service, signature lookup or history download was assumed.

After the small-object publisher loss, whole protection left hot copies
of all 60 boundary cuts per profile. Coding left 40 without a hot copy;
37 could decode, leaving two of 20 seeds without a path to every boundary.
Coding **added** a paired 6,842 [5,547, 7,622] durable B direct and
7,710 [6,591, 8,826] B Tor at the end. Total wire including warmup rose
by a paired 25,390 and 21,123 B. The data-page latency intervals included
zero; those reads do not exercise bootstrap.

The separate [cold-reader probe](../../crates/collective-sim-cli/src/recovery/measure/tests.rs)
retrieved and compared the same four raw objects on each Full seed using
broadband links and known CIDs. Compare one whole provider with losing
that provider and two systematic positions, leaving exactly three disks:

| Link | Whole ms | Archive ms | Paired increase ms [95% interval] | Reader wire B whole / archive |
| --- | --- | --- | --- | --- |
| direct | 87.93 | 264.16 | 175.46 [173.38, 178.10] | 1,055 / 2,190 |
| tor | 1,489.66 | 4,467.00 | 2,980.45 [2,959.81, 2,997.56] | 1,055 / 2,190 |

All reads verified. Another unavailable position left no quorum. Keep
these small records whole: more immediate paths, no reconstruction delay
and lower measured overhead. This is not a measurement of head freshness.

### Holdout verdict

**Reject hybrid adoption. Keep full-copy shards experimental too.** The
24-host Holdout removed a four-host group including the publisher, then
two further groups during recurring laptop outages. Count the overlapping
repair horizons only once for bandwidth.

| Link | Restored F / H of 60 | Worst-wave logical loss, median F / H | Storage GB/GB F / H | Background TX B F / H | H fragment TX B | Amplification F / H |
| --- | --- | --- | --- | --- | --- | --- |
| direct | 0 / 0 | 0 / 27.86% | 2.240 / 1.936 | 302,796 / 347,222 | 150,145 | 1.05 / 1.63 |
| tor | 60 / 0 | 0 / 0 | 2.731 / 2.388 | 502,530 / 526,735 | 184,163 | 1.06 / 1.28 |

The lower storage figures did not buy equivalent protection. Direct H
lost at least one flushed path on every seed (worst 100%, against a
zero-loss floor). At the third deadline only 51 of 83 cuts without hot
copies could decode. Tor H ended with all 146 coded cuts at margin two,
but 146 cuts still had just one available full copy. Both H profiles missed
the two-copy deadline 60/60 times. Tor F's median worst-wave recovery
was 32.56 s. The zero-hot Tor alternative restored its **surviving subset**
60/60 times while recording 510 lost-object observations across waves.
Recovery time alone would reward that failure.

The rest of Holdout also rules out activation:

- On the harsh mobile workload, F / H read amplification was 2.608 / 2.500
  direct and 2.745 / 2.615 Tor, above ceilings of 1.95 and 2.20.
  H verified 1,099/1,100 direct and 1,100/1,100 Tor reads. Tor p95 went
  from 10,474 to 11,701 ms; the paired interval included zero.
- Shared-offset edits converged 83 / 64 of 100 direct and 97 / 73 Tor.
  After collecting retired editions, both arms had a worst direct seed
  at 87.5% read success, below 95%.
- At the first staggered deadline whole boundary protection had no
  missing hot cut. Coded boundaries had neither path on seven direct
  seeds and one Tor seed. Whole protection was not infallible: at the
  next deadline four direct seeds lacked an online boundary copy.

### Scorecard compatibility

**No ADR 0008 amendment or re-baseline.** `data_loss_fraction` still
checks complete paths in the union of flushed objects, not eventual
decodability. `recovery_time_s` and `time_below_k2_s` still require
`k_target` and two flushed copies respectively on distinct honest hosts,
sustained through the horizon on the surviving subset. Null fails the
corresponding floor. Shard availability and archive margin are separate
diagnostics. Any future adoption needs a linked durability amendment and
a standalone re-baseline before using new metrics. Never compare shard
counts to `objects_pre_sharding`.

The independent [ordinary Stage 2 comparisons](../../scorecard/README.md)
passed on direct, Tor and mixed `dual` (219 Full and 132 Holdout rows).
Ordinary Holdout retirement with collection increased storage from 7.258
to 7.533 GB/GB direct and 9.963 to 10.213 dual, within 7.7 and 10.6.
These are not shard effects. Twenty additional disjoint local draws
passed ordinary Holdout replay and safety only. Neither that pass nor
the absence of corrupt acceptances waives a missed experimental deadline.

### Reproduction

Build with `cargo build --locked --release -p collective-sim-cli`. From
the repository root run the following for each row of the paired design,
substituting the listed `k`, `m`, hot minimum and boundary tier. Use a
different temporary output per run; use `holdout` instead of `full` only
at the protected gate. The [record guide](../../scorecard/records/README.md)
explains the raw report hashes and paired columns.

```sh
target/release/collective-sim-cli recovery-experiment full \
  --k 3 --m 2 --hot-replicas 1 --boundary-tier off \
  --jobs 8 --output "$TMPDIR/full-hybrid.json"
cargo test --locked --release -p collective-sim-cli \
  --bin collective-sim-cli boundary_bootstrap -- --nocapture
```

## Alternatives and accepted costs

Full copies use more volunteer space than a fully placed code on a large
cold corpus. We accept that cost for single-provider reads, simpler repair
and a durability claim that can be checked without a second recovery
system. This may limit how much new material a community can promise to
preserve. Report insufficient capacity rather than promising a copy on
the strength of a fragment. Coding everything, including bootstrap
metadata, would make even the instructions for recovery harder to get.
Neither removing the hot target nor widening the code resolved the
measured losses.

Revisit coding after reliable placement and edit propagation, paired
tests of loss detection and repair, and evidence against shared-storage
Sybils. Fairness, attack survival, privacy and ease of use are not active
in Stage 2. Require ADR 0012's 20% active attackers and 10% passive
observers, independent security review and real CPU, disk and Tor
measurements before making deployment claims. No durable format or
migration follows from this decision: never promote draft IDs in place
([ADR 0004](./0004-implementation-language-and-stored-formats.md),
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)).
