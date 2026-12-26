---
title: Shards as the unit of replication over generic Merkle DAGs
description: Defines Merkle-manifest-backed shards with link-verified graph boundaries, four-claim verification, incremental deduplicating admission, cross-edition reuse, and redundancy independence.
author: Collective contributors
ms.date: 2026-12-24
ms.topic: reference
keywords:
  - adr
  - storage
  - sharding
  - replication
  - merkle-dag
  - merkle-manifest
  - completeness
  - erasure-coding
estimated_reading_time: 22
subsystems:
  - Storage
  - Versioning
  - Networking
  - Simulation
---

## Decision summary

Use **shards** — immutable, bounded, independently verifiable collections of
content-addressed objects over a generic **Merkle directed acyclic graph
(DAG)** — as Collective's unit of network placement, replication, and repair,
while keeping individual objects as the unit of reader fetches and integrity
verification
([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md),
[ADR 0003](./0003-storage-objects-and-application-entities.md)). Separate three
distinct architectural concerns — **what belongs together** (the content graph
and partitioning), **what exact bytes a host agrees to store** (an explicit
Merkle manifest), and **how the community protects against losing those bytes**
(replication or archival erasure coding) — through six normative rules:

1. **Define every shard by a compact, bare-CID `ShardDescriptor` backed by a
   canonical paged Merkle manifest kept strictly outside edition objects.**
   - A **`ShardDescriptor`** is an immutable, host-readable, canonically
     encoded host-layer record containing six fields: `descriptor_version`,
     `manifest_root`, `entry_roots`, `stop_boundaries`, `total_objects` (`u64`),
     and `total_bytes` (`u64`). Its **`ShardId` (Shard CID)** is a standard
     self-describing **content identifier (CID)**
     ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md))
     computed over the descriptor's exact canonical raw bytes.
   - `manifest_root` is the bare `Cid` of a deterministic, canonically sorted,
     duplicate-free **paged Merkle manifest** whose leaves are
     `ManifestEntry { object_cid, raw_byte_length }` records. Small shards fit
     in a single manifest leaf page; larger shards split deterministically
     across bounded leaf and internal pages committing subtree object and byte
     totals so hosts can verify membership, compute missing sets, resume
     transfers, and anchor storage proofs without first crawling the whole
     shard.
   - **Strict exclusions:** `ShardDescriptor` and manifest pages must **never**
     contain an `edition_root_cid` (or collection/edition version), host
     locations, replication factors (`k_target`), erasure-coding parameters,
     probabilistic membership filters (such as a **Bloom filter**, a compact
     bit array with a non-zero false-positive rate), decryption keys or
     `ObjectRef::Keyed` capabilities
     ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
     or application entity schemas (files, directories, or books). Edition
     content objects (`R1`, `B1`, etc.) never embed shard metadata
     ([ADR 0003](./0003-storage-objects-and-application-entities.md)).
2. **Treat graph boundaries (`entry_roots`, `stop_boundaries`) as derived,
   link-verified metadata rather than a competing definition of membership.**
   - A manifest commits an inventory claim, **not** that the claim included
     every object required by the edition
     ([ADR 0003](./0003-storage-objects-and-application-entities.md)). Given
     the manifest's owned object set `M(S)` and each owned object's verified,
     host-visible `ObjectEnvelope::links`, valid boundaries are uniquely
     derived and verified against the graph:
     - `entry_roots` must equal the exact non-empty set of members of `M(S)`
       with zero incoming links from other members of `M(S)` (an **antichain**
       with no omitted entry roots);
     - `stop_boundaries` must equal the exact set of external CIDs linked by
       members of `M(S)` that are absent from `M(S)` (no dead boundaries and
       no silently omitted non-boundary children); and
     - traversing `ObjectEnvelope::links` from `entry_roots` while stopping at
       `stop_boundaries` must be acyclic and reach every member of `M(S)`
       exactly (`Owned(S) == M(S)`).
   - Keeping verified `entry_roots` and `stop_boundaries` in `ShardDescriptor`
     preserves header-only **edition coverage** checks: a finite set of valid
     shards `C = {S_1, ..., S_m}` covers edition root `R` when `R` is in
     `union(entry_roots)`, `union(entry_roots) == {R} union
     union(stop_boundaries)`, every shard is reachable from `R` in the directed
     shard-handoff graph, and that handoff graph is explicitly verified acyclic.
3. **Separate four verification claims and enforce clear fault attribution.**
   - Hosts distinguish **inventory complete** (every manifest page passes CID
     verification, bounded canonical tree-layout checks, and subtotal
     summation, and every manifest entry's CID hash and `raw_byte_length` are
     verified locally), **structurally complete** (inventory-complete *and*
     verified `ObjectEnvelope::links` agree with `entry_roots` and
     `stop_boundaries` with zero `UnknownChildren` and zero omitted children),
     **edition covered** (boundary-handoff closure across valid shard headers),
     and **durably retained** (verified manifest, owned objects, and retention
     metadata persisted across `LocalStore::flush()`).
   - Only **structurally complete** and **durably retained** shards may be
     advertised as complete shard replicas. A missing `stop_boundary` object is
     expected; a missing or locally corrupted (`CorruptLocalData`) owned object
     or unverifiable non-entry owned CID yields `Incomplete` (with local
     corruption queued for in-place repair and never blamed on the publisher);
     an unverifiable entry root causes immediate rejection; an intact owned
     object with an unfamiliar `envelope_version` may be inventory-complete yet
     yields structural status `UnknownChildren` (never assumed empty and never
     quarantined).
   - Raw-byte CID hash failures blame the **serving peer**. Once `ShardId`,
     manifest page CIDs, and object CIDs verify, any mismatch in
     `raw_byte_length`, totals, manifest ordering, canonical manifest tree
     layout or traversal bounds, omitted children, dead boundaries, redundant
     `entry_roots`, or malformed `ObjectEnvelope` blames the **publisher** and
     permanently quarantines `ShardId` without penalizing honest serving peers
     ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md),
     [ADR 0012](./0012-threat-model-and-privacy-goals.md)).
4. **Admit shards using deduplication-aware incremental storage reservation.**
   - After verifying the descriptor and canonical manifest, a host CID-verifies
     already-retained local objects in `LocalStore` (shared **DAG diamonds** —
     objects reachable along two or more paths — or unchanged objects from
     prior editions), excludes only intact verified objects from fetching,
     queues locally corrupted objects for in-place repair at their net
     additional byte cost, and reserves only the exact incremental storage
     delta (`delta_bytes` for missing objects, net repair growth, and unheld
     manifest/metadata bytes) rather than requiring free budget equal to full
     `total_bytes`. Hosts separate bounded wire-intake and retry caps from
     incremental storage accounting — discarding CID-valid length mismatches
     before storage without penalizing serving peers — so
     `busiest_storage_utilization <= 100%` and `pinned_eviction_count == 0`
     always hold ([ADR 0008](./0008-scorecard-for-evaluating-changes.md)).
5. **Preserve cross-edition reuse, controlled DAG-diamond overlap, and
   zero ancestor duplication.**
   - Deterministic manifest construction over bare-CID entries ensures that
     independent publishers cutting the same object set `M` under the same
     `descriptor_version`, CID version, and hash algorithm produce
     bit-for-bit identical manifest pages, `ShardDescriptor` bytes, and
     `ShardId` — keeping untouched shards identical across routine edits
     (`R1 -> R2`), private membership updates (`E1 -> E1'`), and commit updates
     (`C1 -> C2` over an unchanged `R1` per
     [ADR 0013](./0013-commit-history-edition-chaining-and-mutable-heads.md)).
   - Multiple shards may overlap on unsplit DAG diamonds (stored once in
     `LocalStore` on any host holding both shards, or split into a dedicated
     shard by a partitioner). Shards never duplicate ancestor paths back to `R`;
     readers verify cited leaves across shard boundaries along root-to-leaf CID
     paths ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)).
6. **Keep physical redundancy strictly independent of `ShardId` and require
   paired simulation before locking downstream parameters.**
   - Replication factor, placement, and optional archival **systematic
     Reed-Solomon erasure coding** (splitting data into original source symbols
     plus parity repair symbols so data survives multi-host losses with far
     less storage than full copies) are external policies referencing bare
     `ShardId`s via separate recovery records — never embedded in
     `ShardDescriptor`.
   - Retain multi-root support (`1 <= len(entry_roots) <= max_entry_roots`)
     while treating **single-root shards** as the simplest initial baseline
     candidate for partitioning. Keep implicit graph-cut descriptors as the
     simulator comparison baseline, and evaluate manifest representation and
     partitioning (follow-up ADR `#79`) **independently** from full-copy
     versus hybrid Reed-Solomon redundancy (follow-up ADR `#78`) on paired
     `direct` and `tor` runs under
     [ADR 0008](./0008-scorecard-for-evaluating-changes.md).

**Scope and exceptions.** This record governs the structural identity, paged
Merkle manifest contract, derived graph-boundary verification, four-claim
completeness model, deduplication-aware admission, cross-edition reuse, fault
attribution, and redundancy-independence boundary of shards over generic Merkle
DAGs across Collective's storage, versioning, networking, and simulation
subsystems. Working drafts and mutable host-local tables outside shard records
are excluded. Concrete byte-level wire encodings and normative bounds for
`ShardDescriptor` and manifest pages under `spec/formats/`
([ADR 0004](./0004-implementation-language-and-stored-formats.md)), partitioning
algorithms, shard and manifest-page sizes, single-root vs. multi-root policy,
edition shard indexes and optional routing hints (`#79`), physical redundancy
tiers including hybrid Reed-Solomon erasure coding, placement, proof-of-storage
constructions, repair, and any companion ADR 0008 durability-metric amendment
(`#78`), provider discovery, and chunked shard transfer framing are separate
Step 2 decisions evaluated empirically in the simulator. No runtime
implementation is added by this record.

Status: Accepted

## Problem and constraints

In Collective's [library collection](../../README.md#vision), communities
preserve 50 TB archives across branch libraries that may each contribute only
500 GB of storage ([ADR 0001](./0001-decentralized-local-first-storage.md)).
Every edition is an immutable Merkle DAG rooted at a citation CID `R1`
([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)), where each
object pairs host-visible bare-`Cid` `links` with an opaque payload section so
volunteer hosts can preserve and repair encrypted data without decryption keys
or application schemas
([ADR 0003](./0003-storage-objects-and-application-entities.md),
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).

Replicating at either extreme fails at community scale:

- **Whole editions exclude small participants.** Treating the entire 50 TB
  edition `R1` as one replication unit locks out every 500 GB branch and makes
  repair impossible without hosts holding 50 TB free.
- **Individual objects explode coordination overhead.** A 50 TB archive split
  into bounded objects contains tens to hundreds of millions of objects.
  Advertising, discovering, placing, auditing, and repairing every object
  individually multiplies routing, discovery, and storage-challenge overhead
  across orders of magnitude and scatters neighboring DAG nodes across
  unrelated peers, adding round trips to every read (amplified on high-latency
  Tor circuits per
  [ADR 0012](./0012-threat-model-and-privacy-goals.md)).

Collective therefore needs an intermediate replication unit — a **shard** —
that preserves DAG locality while cleanly separating three architectural
problems that earlier decentralized designs conflated:

1. **Graph locality and edition structure (what belongs together):** Determined
   by the edition's content graph and visible `ObjectEnvelope::links`, plus
   partitioning heuristics (`#79`).
2. **Shard identity and membership commitment (what exact bytes a host agrees
   to store and prove):** Determined by a compact, content-addressed descriptor
   and explicit **Merkle manifest** (this record).
3. **Physical redundancy and durability (how those bytes survive host
   departures):** Determined by external replication or hybrid erasure-coding
   policies (`#78`), completely independent of `ShardId`.

Separating these concerns avoids four recurring structural traps:

- **Edition-root coupling destroys reuse.** Recording an edition root CID
  (`R1`) inside every shard descriptor causes a one-byte edit (`R1 -> R2`) to
  change the bytes and CID of every untouched shard in the archive, forcing
  needless re-indexing and placement churn.
- **Probabilistic boundary rules cause boundary bleed.** Defining shard
  traversal boundaries with a Bloom filter lets even a small false-positive
  rate pull a replicating host across its intended boundary into unrelated
  subtrees, defeating exact completeness and deterministic capacity accounting.
- **Key-bearing shard metadata breaks host blindness.** Carrying key-paired
  references inside shard descriptors, manifests, placements, or recovery
  records leaks decryption capabilities into host state, violating
  [ADR 0003](./0003-storage-objects-and-application-entities.md),
  [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md),
  and [ADR 0012](./0012-threat-model-and-privacy-goals.md)'s zero-tolerance
  `wire_key_or_pin_leak_count == 0` invariant.
- **Implicit-only graph cuts and redundancy coupling create avoidable friction.**
  Defining shards solely by implicit link crawling prevents a host from knowing
  which objects it already holds locally before reserving space, forces
  multi-stage guesswork against dishonest size claims, and leaves resumable
  streaming, proof-of-storage challenges, and archival erasure coding without
  a canonical object/byte commitment. Meanwhile, hard-wiring full-copy
  replication into shard identity prevents communities from later adopting
  storage-efficient archival erasure coding without changing shard IDs or
  republishing archives.

## Exact shard model and invariants

### `ShardDescriptor` and canonical paged Merkle manifest

A **shard** is an immutable, bounded, independently verifiable collection of
content-addressed objects identified by a bare `ShardId` (`Cid` of the exact
canonical raw bytes of its **`ShardDescriptor`**):

| Field | Type | Normative invariants |
| --- | --- | --- |
| `descriptor_version` | Version identifier | Recognized and allowed under active `FormatPolicy` (draft namespace `0x80..=0xFE` rejected by durable hosts per [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)). |
| `manifest_root` | `Cid` | Bare `Cid` of the root page of the shard's canonical paged **Merkle manifest** (domain-separated host-layer format; must use a verifiable CID version and hash algorithm under active `FormatPolicy`). |
| `entry_roots` | `Vec<Cid>` | Bare `Cid`s only; non-empty (`1 <= len <= max_entry_roots`); strictly ascending in unsigned-byte lexicographic order of canonical binary CID encoding; duplicate-free; every entry must appear in the manifest `M(S)`; must equal the exact set of members of `M(S)` with zero incoming links from other members of `M(S)`. |
| `stop_boundaries` | `Vec<Cid>` | Bare `Cid`s only; `0 <= len <= max_stop_boundaries`; strictly ascending in canonical binary CID order; duplicate-free; disjoint from `M(S)` (and thus from `entry_roots`); must equal the exact set of external bare CIDs referenced in `ObjectEnvelope::links` of members of `M(S)` that are absent from `M(S)`. |
| `total_objects` | `u64` | Exact count of distinct `ManifestEntry` leaves committed by `manifest_root` (`== count(M(S)) >= entry_roots.len()`). Excludes `stop_boundaries`, the descriptor itself, and manifest pages. |
| `total_bytes` | `u64` | Exact sum of `raw_byte_length` across all distinct entries in `M(S)` (`> 0`). Each distinct `object_cid` appears once in the manifest and contributes its raw stored byte length once even when reached along multiple DAG paths. |

The **paged Merkle manifest** rooted at `manifest_root` commits the shard's
exact object inventory:

- **Leaf entry (`ManifestEntry`):** `{ object_cid: Cid, raw_byte_length: u64 }`,
  where `object_cid` is a bare `Cid` and `0 < raw_byte_length <=
  max_raw_object_bytes`.
- **Canonical ordering and uniqueness:** Across the entire manifest tree, leaf
  entries are strictly ascending in unsigned-byte lexicographic order of
  `object_cid`'s canonical binary encoding, with zero duplicates.
- **Bounded pages and single-page fast path:** Every manifest page is a
  bounded, immutable, content-addressed host-layer record whose `Cid` hashes
  its exact canonical raw bytes. Small shards fit in a **single leaf page**
  (`manifest_root` names that leaf page directly). Larger shards form a
  bounded-arity canonical Merkle tree whose internal page entries each commit
  `(child_page_cid, subtree_object_count, subtree_total_bytes)` together with
  strictly ascending, non-overlapping key ranges across sibling pages so
  subtotals roll up identically to `ShardDescriptor.(total_objects,
  total_bytes)`.
- **Deterministic construction invariant:** For a fixed `descriptor_version`
  (fixing canonical page fanout and split rule under `spec/formats/`), CID
  version, and hash algorithm, the exact page layout is a pure deterministic
  function of the sorted `ManifestEntry` sequence. Two independent publishers
  committing the same object set `M` under the same format policy therefore
  produce bit-for-bit identical manifest pages, `manifest_root`,
  `ShardDescriptor`, and `ShardId`.
- **Compact advertisement:** Provider announcements, placement tables, and
  edition shard indexes carry only the compact bare `ShardId` (35 bytes for
  `draft-sha256` per `spec/formats/draft-object-v0.md`), never the full
  manifest.
- **Illustrative manifest entry size:** Using `draft-object-v0`'s 35-byte
  SHA-256 `Cid` encoding plus canonical `uvarint` byte lengths (2–3 bytes), a
  hypothetical 64 MiB shard's raw `ManifestEntry` leaves occupy:

| Average object size | Entries per 64 MiB shard | Raw entry storage | Entry overhead |
| --- | --- | --- | --- |
| `4 KiB` | `16,384` | `592 KiB` | `0.90%` |
| `64 KiB` | `1,024` | `38 KiB` | `0.058%` |
| `256 KiB` | `256` | `9.5 KiB` | `0.015%` |

*(Illustrative leaf-entry totals before page framing and internal tree nodes;
normative page-size bounds and empirical overhead across tiny-object workloads
are measured in `#79`.)*

**Domain separation and relationship to [ADR 0003](./0003-storage-objects-and-application-entities.md)
edition objects:** `ShardDescriptor` and manifest pages are **host-layer
replication records**, never edition content objects. Their byte-level wire
specifications under `spec/formats/`
([ADR 0004](./0004-implementation-language-and-stored-formats.md)) use distinct
host-layer framing domain-separated from edition `ObjectEnvelope` bytes so a
descriptor or manifest page can never be confused with an edition content
object even under the same hash algorithm. Both are excluded from
`total_objects` and `total_bytes`, kept strictly outside edition `links`, and
charged to local metadata storage budgets via `LocalStore::storage_usage`.
This preserves three guarantees simultaneously:

- Different communities or future partitioners can re-shard the exact same
  immutable edition `R1` without altering `R1` or any citation.
- Hosts still never parse the opaque payload section of any edition object.
- Holding a `ShardDescriptor` (for example, inside an edition index or
  placement table) never requires holding the shard's manifest pages or content
  objects.

**Explicitly forbidden in `ShardDescriptor` and manifest pages:**

- No `edition_root_cid`, collection identifier, timestamp, or revision counter.
- No host addresses, `PeerId`s, replication factor `k_target`, or
  erasure-coding parameters `(k, m)`.
- No Bloom filter or other probabilistic membership hint.
- No `ObjectKey`, `ObjectRef::Keyed`, recipient slots, or reader identities.
- No file paths, directory entries, book titles, MIME types, or application
  entity schema identifiers.

### Derived, link-verified graph boundaries

[ADR 0003](./0003-storage-objects-and-application-entities.md) identified a
fundamental weakness of standalone manifests: a manifest can silently omit an
object that the edition's content graph requires. Collective resolves this by
treating `entry_roots` and `stop_boundaries` as **derived, link-verifiable
properties** of the manifest's object set `M(S)`, never as a competing
definition of membership:

For any non-empty finite acyclic set of edition objects `M` whose visible
`ObjectEnvelope::links` are fixed by their CIDs:

- `derived_entry_roots(M) = { c in M | no x in M has c in links(x) }` (all
  members with in-degree `0` inside `M`).
- `derived_stop_boundaries(M) = (union_{x in M} links(x)) \ M` (all children
  referenced from inside `M` that lie outside `M`).

Because `M` is finite and acyclic, every member of `M` is reachable from at
least one root in `derived_entry_roots(M)` along visible links staying entirely
within `M`. Verifying a shard structurally therefore checks **exact equivalence
between the manifest and the graph cut**:

1. Every `r` in `S.entry_roots` belongs to `M(S)` and has zero incoming links
   from any object in `M(S)` (antichain rule; catches redundant entry roots and
   back-edges into `entry_roots`).
2. Iterative breadth-first traversal starting from `S.entry_roots` along each
   owned object's verified `ObjectEnvelope::links` — stopping immediately upon
   encountering any CID in `S.stop_boundaries` (never checking local presence
   or descending past a stop boundary) — visits **every** CID in `M(S)` and
   **only** CIDs in `M(S)` (catching both omitted non-boundary children and
   unreachable junk or detached cycles in the manifest).
3. The set of actually encountered boundary CIDs equals `S.stop_boundaries`
   exactly (catching dead or unreached stop boundaries), and the induced link
   subgraph on `M(S)` is acyclic.

Under these rules, `Owned(S) == M(S)` holds identically, and single-root
traversal (`collective-storage`'s Stage 1 `inspect_link_graph_with_policy`)
remains the exact degenerate case with one entry root and no external manifest.

### Edition coverage, DAG-diamond overlap, and citation verification

Let `Reach(R)` be the set of all edition objects reachable from root `R` via
visible `ObjectEnvelope::links`.

**Complete edition coverage (header-only check):** Because every valid shard
has verified `entry_roots` and `stop_boundaries` in its compact
`ShardDescriptor`, any blind host or index verifier can verify that a finite
set of valid shards `C = {S_1, ..., S_m}` completely covers `R` from
**descriptor headers alone** (without downloading manifests or data objects) via
canonical boundary-to-entry handoff:

1. **Root entry:** `R` appears in `S_root.entry_roots` for some `S_root` in
   `C`.
2. **Boundary handoff closure:** Every stop boundary `b` in every
   `S_i.stop_boundaries` appears in `S_j.entry_roots` for some `S_j` in `C`
   (`S_j != S_i`, since `entry_roots` and `stop_boundaries` are disjoint).
3. **Reachability, cleanliness, and acyclicity:** Define the directed
   **shard-handoff graph** on `C` with an edge `S_i -> S_j` whenever
   `S_i.stop_boundaries` intersects `S_j.entry_roots`. Every shard in `C` must
   be reachable from the shard(s) containing `R`, the handoff graph must be
   explicitly verified acyclic (multi-root shards can induce handoff cycles
   even over an acyclic object DAG), and every entry root in `C` must belong to
   `{R}` or some shard's `stop_boundaries`:

```text
union_{S in C} S.entry_roots == { R } union (union_{S in C} S.stop_boundaries)
```

By induction along any directed link path `R = v_0 -> v_1 -> ... -> v_k` in
the acyclic Merkle DAG, every step either stays inside the current shard's
verified `M(S_i)` or crosses into `S_i.stop_boundaries` and immediately enters
`M(S_j)` at `S_j.entry_roots`. Thus `Reach(R)` is contained in the union of
`M(S_i)`.

**Single-root vs. multi-root shards:** `ShardDescriptor` supports
`1 <= len(entry_roots) <= max_entry_roots` so partitioners can pack small
sibling subtrees into one bounded shard without mutating the edition DAG.
However, **single-root shards (`entry_roots.len() == 1`)** are the recommended
simplest baseline candidate for `#79`: they preserve natural subtree locality,
cannot induce shard-handoff cycles over an acyclic DAG, and make cross-boundary
routing direct (`stop_boundary CID == next shard's unique entry_root`). Whether
multi-root packing earns its extra routing and indexing complexity is left to
paired simulation in `#79`.

**Shared objects (DAG diamonds) and overlap:**

- Two shards `S_i` and `S_j` in one covering **may overlap** on shared interior
  or leaf objects (`M(S_i) intersect M(S_j) != empty`) whenever both reach a
  deduplicated DAG diamond without stopping at it.
- Each shard independently lists, verifies, and counts the shared object in its
  own manifest, `total_objects`, and `total_bytes`, keeping any host holding
  only `S_j` completely self-sufficient for verification and repair.
- On a single host retaining both `S_i` and `S_j`, `LocalStore` stores objects
  keyed solely by bare `Cid`
  ([ADR 0006](./0006-transport-independent-service-interfaces.md)), keeping the
  shared object **once** on disk, charging only the incremental byte delta
  during admission, and reclaiming the object during blind garbage collection
  only when no retained shard or local pin still references it.
- If a shared diamond is large enough that cross-host duplication inflates
  Hosting Cost, a partitioner (`#79`) may place its root CID in
  `stop_boundaries` of both shards and emit a dedicated shard with
  `entry_roots = [D]` with zero change to this contract.

**No ancestor duplication for citation verification:** A shard owns only `M(S)`
and never duplicates ancestor nodes back to `R`. Readers verify any cited leaf
from `R` across shard boundaries by fetching only the objects along the
root-to-leaf CID path, verifying `R`'s raw bytes against the trusted citation
and each child's raw bytes against the child CID recorded in its verified
parent's links
([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)).

### Cross-edition reuse and redundancy independence

Because `ShardDescriptor` and its canonical paged Merkle manifest depend solely
on `descriptor_version` (fixing canonical encoding and manifest layout), CID
version, hash algorithm, and the immutable object set `M(S)`:

- **Cross-edition reuse:** Any untouched cut across ordinary edition edits
  (`R1 -> R2`) produces bit-for-bit identical manifest pages, `manifest_root`,
  `ShardDescriptor` bytes, and **`ShardId`**. During routine edits, writers
  **must reuse** existing `ShardDescriptor`s and `ShardId`s for unchanged cuts
  whenever their `descriptor_version`, CID version, and hash algorithm remain
  supported under active policy, keeping deliberate format or hash migrations
  separate from routine edits
  ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)).
- **Composition with access envelopes and commits ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md), [ADR 0013](./0013-commit-history-edition-chaining-and-mutable-heads.md)):**
  Wrapping private `AccessEnvelope` / `Commit` layers (`E_i -> C_i -> R_i`) in
  a small boundary shard (`entry_roots = [E_i], stop_boundaries = [R_i]`, or
  `stop_boundaries = [C_i]` for membership-only rewrapping) lets communities
  rotate membership (`E_i -> E_i'`) or issue a fresh history-withholding commit
  (`C_{k+1} -> R_k`) without changing `ShardId` for a single content shard
  under `R_i`.
- **Physical redundancy independence:** `ShardId` never depends on host
  locations, replication factor `k_target`, or erasure-coding parameters
  `(k, m)`. Communities can move a shard from 3 full copies to a hot copy plus
  cold archival parity fragments (or back) without changing `ShardId`, edition
  indexes, or citations.

### Four verification claims, deduplication-aware admission, and fault attribution

Hosts distinguish **four separate claims** and never conflate them:

1. **Inventory complete:** `ShardId` verifies over `ShardDescriptor` bytes;
   every manifest page from `manifest_root` passes CID verification, bounded
   traversal limits, `descriptor_version`-specific canonical tree-layout rules
   (canonical fanout, split rules, uniform tree shape, and the single-leaf fast
   path), canonical sorting/uniqueness, and subtotal summation matching
   `(total_objects, total_bytes)`; and every `ManifestEntry`
   `(object_cid, raw_byte_length)` exists locally with raw bytes passing both
   its `object_cid` hash check and exact `raw_byte_length`. *(Authenticates the
   publisher's listed inventory; does not prove no required graph child was
   omitted, and an inclusion proof alone does not prove to a remote challenger
   that a host still possesses live bytes without a storage challenge.)*
2. **Structurally complete:** The shard is inventory-complete **and** parsing
   every owned object's `ObjectEnvelope::links` under active `FormatPolicy`
   (with zero `UnknownChildren` and zero unverifiable non-boundary CIDs) proves
   that the induced subgraph is acyclic, `entry_roots` has zero internal
   incoming links, traversal from `entry_roots` stopping at `stop_boundaries`
   reaches `M(S)` exactly, and the outgoing links leaving `M(S)` equal
   `stop_boundaries` exactly.
3. **Edition covered:** A covering set `C` of valid shards satisfies the
   header-only boundary-handoff closure and acyclicity rules for edition root
   `R`.
4. **Durably retained:** All verified manifest pages, owned objects, and local
   shard-retention metadata have been persisted across `LocalStore::flush()`
   ([ADR 0003](./0003-storage-objects-and-application-entities.md),
   [ADR 0005](./0005-deterministic-simulated-network.md),
   [ADR 0008](./0008-scorecard-for-evaluating-changes.md)). Only **structurally
   complete** and **durably retained** shards may be advertised as complete
   shard replicas.

To protect local storage budgets (`busiest_storage_utilization <= 100%` and
`pinned_eviction_count == 0` per
[ADR 0008](./0008-scorecard-for-evaluating-changes.md)) and prevent dishonest
publishers from framing honest peers
([ADR 0012](./0012-threat-model-and-privacy-goals.md)), hosts execute a
five-stage admission and verification protocol:

1. **Descriptor admission:** Verify `ShardId` over exact raw descriptor bytes
   before parsing. Validate `descriptor_version`, descriptor byte caps,
   canonical ordering/uniqueness/disjointness of `entry_roots` and
   `stop_boundaries`, `total_objects >= entry_roots.len()`, `total_bytes > 0`,
   and host per-shard acceptance caps.
2. **Canonical manifest verification and CID-verified incremental budget
   reservation:** Fetch and verify manifest pages from `manifest_root` under
   explicit `descriptor_version` **bounded manifest traversal** — checking
   normative caps on tree depth, total manifest page count, and total manifest
   metadata bytes (derived from `total_objects` and active `spec/formats/`
   ceilings; concrete numerical limits remain deferred to `spec/formats/` and
   `#79`) *before* following additional child page references so a noncanonical
   internal-page chain cannot cause unbounded pre-admission traversal. Verify
   each page's raw-byte CID hash (failure -> serving **peer** fault), per-page
   byte size, and the `descriptor_version`-specific **canonical tree layout**:
   canonical page fanout, deterministic split/fill rules, uniform tree shape,
   and the **single-leaf fast path** (when `total_objects` fits in one leaf
   page, `manifest_root` must be a leaf page directly rather than wrapped in an
   internal node). Verify canonical ordering, non-overlapping sibling ranges,
   `0 < raw_byte_length <= max_raw_object_bytes`, every `entry_root` present in
   `M(S)`, no `stop_boundary` present in `M(S)`, and exact subtotal summation
   to `total_objects` and `total_bytes`. Classify any CID-valid manifest page
   or tree violating canonical tree layout, traversal bounds, ordering,
   membership, or totals as a **publisher** fault and permanently quarantine
   `ShardId` without penalizing honest serving peers.

   Next, inspect `LocalStore` across `M(S)` by **CID-verifying locally cached
   bytes** (for example via `LocalStore::get_object`, which verifies raw bytes
   against `object_cid` and surfaces `LocalStoreError::CorruptLocalData`)
   rather than trusting unverified presence or cached length
   (`LocalStore::contains_object` and `LocalStore::object_size` report presence
   and length even for corrupted local bytes):
   - **Verified intact locally:** If `len(raw_bytes) == entry.raw_byte_length`,
     exclude `entry.object_cid` from the fetch set (`0` incremental object
     bytes). If `len(raw_bytes) != entry.raw_byte_length`, the CID-verified
     local bytes prove a **publisher** length contradiction -> abort admission
     and permanently quarantine `ShardId`.
   - **Absent locally (`UnavailableLocally`):** Add `entry.object_cid` to the
     fetch set with incremental cost `entry.raw_byte_length`.
   - **Locally corrupted (`CorruptLocalData`):** Classify strictly as **local
     storage corruption** (never a publisher fault and never a reason to
     quarantine `ShardId`), include `entry.object_cid` in the **repair fetch
     set**, and reserve only its **net additional storage cost**
     `entry.raw_byte_length.saturating_sub(corrupt_local_bytes)` (where
     `corrupt_local_bytes` is the corrupted entry's current stored size from
     `LocalStore::object_size`, or `0` conservatively if unavailable) so
     same-length (or oversized) corrupted local copies remain eligible for
     zero-growth in-place repair via `LocalStore::put_object`.

   Compute the exact incremental storage reservation:

   ```text
   delta_bytes = sum(entry.raw_byte_length for entry in M(S) absent locally)
               + sum(entry.raw_byte_length.saturating_sub(corrupt_local_bytes(entry.object_cid))
                     for entry in M(S) with CorruptLocalData)
               + net_descriptor_manifest_and_retention_metadata_bytes
   ```

   Here `net_descriptor_manifest_and_retention_metadata_bytes` sums the exact
   net metadata-entry growth (`namespace + key + value` bytes via
   `LocalStore::put_metadata`) for unheld or updated descriptor, manifest, and
   shard-retention metadata entries. Decline immediately if `delta_bytes`
   exceeds remaining `LocalStore` budget; otherwise reserve `delta_bytes`
   against concurrent shard admissions.
3. **Targeted fetch separating bounded wire intake from incremental storage
   accounting:** Fetch only the missing and locally corrupted `object_cid`s
   (via single lookups or resumable manifest-indexed chunked streams), keeping
   **wire intake and retry accounting** strictly separate from **incremental
   storage accounting**:
   - **Bounded wire intake and retries:** Cap each per-object wire response at
     the format's normative `max_raw_object_bytes` (never below it to the
     manifest's untrusted `raw_byte_length` or remaining `delta_bytes`),
     buffering the response in bounded intake memory so an honest serving
     peer's complete valid bytes finish CID verification *before* the manifest
     `raw_byte_length` check runs. Bound cumulative wire bytes and retry
     attempts across failed transfers and rejected corrupt peer responses using
     dedicated per-admission wire/retry ceilings separate from `delta_bytes`,
     so a failed transfer followed by an honest retry does not exhaust the
     storage reservation. Reject any streamed object whose CID is absent from
     `M(S)` (or is an unsolicited duplicate of an already-accepted object) as a
     **serving peer** fault (`MalformedResponse`).
   - **CID verification and fault attribution before storage:**
     - If raw bytes fail CID hash verification -> **serving peer** fault
       (`IntegrityMismatch`); discard the buffered bytes without writing to
       `LocalStore` or charging `delta_bytes`, and retry another peer within
       wire/retry bounds.
     - If raw bytes **pass** CID hash verification yet
       `len(raw_bytes) != entry.raw_byte_length` -> **publisher** fault!
       Explicitly discard the buffered bytes **without storing them in
       `LocalStore` or penalizing the honest serving peer**, abort admission
       immediately, clean up unreferenced uncommitted writes, and permanently
       quarantine `ShardId`.
   - **Incremental storage accounting:** Pass only distinct, CID-verified,
     length-matching owned objects to `LocalStore::put_object`. Charge their
     net accepted object-storage growth (`entry.raw_byte_length` for absent
     objects, `entry.raw_byte_length.saturating_sub(corrupt_local_bytes)` for
     in-place repairs) plus the net metadata-storage growth of verified
     descriptor and manifest metadata against the reservation. Use
     `LocalStore::put_metadata` for all namespaced shard metadata (descriptor,
     manifest pages, and retention records), accounting for namespace, key, and
     value bytes, and defer the retention-record write until the structural
     audit in step 4 succeeds. Enforce
     `accepted_storage_delta_bytes <= delta_bytes`,
     `verified_shard_objects <= total_objects`, `verified_shard_bytes <=
     total_bytes`, and `LocalStore` capacity checks on every object and
     metadata write.
4. **Structural link audit before `flush`:** Once inventory-complete, parse and
   verify every owned object's `ObjectEnvelope` under active `FormatPolicy`,
   verifying acyclicity, antichain `entry_roots`, exact reachability of `M(S)`,
   and exact equality between external outgoing links and `stop_boundaries`.
   Persist the local shard-retention record via `LocalStore::put_metadata`
   (charging its net metadata growth against `delta_bytes`), call
   `LocalStore::flush()`, and advertise durable retention of `ShardId` **only**
   after both inventory and structural checks pass.
5. **Status classification and fault attribution:**

| Condition encountered for shard `S` | Inventory status | Structural status | Durable complete replica claimed? | Fault attribution |
| --- | --- | --- | --- | --- |
| `ShardId`, manifest page, or fetched object fails raw-byte CID hash check | Rejected before parsing (`IntegrityMismatch`) | Rejected | No | Serving **peer** (discard bytes; retry another peer) |
| Streamed object CID is absent from `M(S)` | Rejected on stream | Rejected | No | Serving **peer** (`MalformedResponse`) |
| Object in `S.stop_boundaries` absent locally | Complete (boundaries excluded from `M(S)`) | Complete (`WholeShard { boundaries }`) | Yes (after all `M(S)` pass and flush) | None — boundary objects belong to other shards |
| Any object in `M(S)` absent locally | `Incomplete { missing }` | `Incomplete { missing }` | No | Local availability gap (eligible for targeted repair fetch) |
| Any object in `M(S)` locally corrupted (`LocalStoreError::CorruptLocalData`) | `Incomplete { missing_or_corrupt }` | `Incomplete { missing_or_corrupt }` | No (do not quarantine `ShardId`) | Local storage corruption (include in repair fetch set for in-place repair at net storage delta; never blame publisher) |
| Entry root CID (or `manifest_root`) has unsupported CID version or hash algorithm under active `FormatPolicy` | Rejected immediately (unverifiable) | Rejected immediately | No (do not quarantine `ShardId`) | Host software/policy gap |
| Non-entry owned CID or non-boundary child CID has unsupported CID version or hash algorithm under active `FormatPolicy` | `Incomplete` (unverifiable) | `Incomplete` (unverifiable) | No | Host software/policy gap |
| Intact owned object passes CID and `raw_byte_length`, but has unfamiliar `envelope_version` | Inventory-complete (bytes match manifest) | `UnknownChildren { at }` | No (never assume empty links; do not quarantine) | Host software upgrade required |
| Intact owned object has unfamiliar `payload_codec` or entity schema | Complete | Complete (hosts ignore `payload_section`) | Yes (after flush) | None — reader-only concern ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)) |
| Post-CID mismatch in `raw_byte_length`, manifest totals/order, noncanonical manifest tree layout / single-leaf violation / excessive manifest depth, omitted non-boundary child, unreachable manifest member, dead `stop_boundaries`, redundant `entry_roots`, internal cycle, or malformed `ObjectEnvelope` | Invalid (if manifest/length fault) or Inventory-complete (if structural-only fault) | Hard rejection (descriptor/manifest invalid) | No; quarantine `ShardId` permanently | **Publisher / shard writer** (never penalize honest serving peers) |

## Concrete walkthrough: two shards, a DAG diamond, and edit `R1 -> R2`

Consider a schema-agnostic 7-object Merkle DAG for edition `R1` (zero file,
directory, or book assumptions; payloads may be encrypted under random
per-object `ObjectKey`s per
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md),
while only bare CIDs appear in visible `ObjectEnvelope::links`). Object `D` is
a shared DAG-diamond leaf reachable from both `N1` and `N2`:

```text
Edition R1 (7 distinct objects; 9,300 unique raw bytes):

            R1 (500 B)
           /          \
      N1 (400 B)      N2 (400 B)
     /    |    \       /     \
  L1     L2     \     /      L3
(2000 B)(2000 B) \   /     (3000 B)
                  \ /
               D (1000 B)   <-- shared DAG-diamond leaf
```

| Object CID | Visible `ObjectEnvelope::links` (canonical order) | Raw stored bytes |
| --- | --- | --- |
| `R1` | `[N1, N2]` | `500` |
| `N1` | `[D, L1, L2]` | `400` |
| `N2` | `[D, L3]` | `400` |
| `L1` | `[]` | `2000` |
| `L2` | `[]` | `2000` |
| `D` | `[]` | `1000` |
| `L3` | `[]` | `3000` |

A partitioner covers `R1` with two single-root shards — `S1` (replicated by
**Host Oak**) and `S2` (replicated by **Host Cedar**):

- **Shard `S1`:**
  - `manifest_root = M1` (single leaf page: `[(D, 1000), (L1, 2000),
    (L2, 2000), (N1, 400), (R1, 500)]` in canonical binary CID order)
  - `entry_roots = [R1]`, `stop_boundaries = [N2]`, `total_objects = 5`,
    `total_bytes = 5900` -> hashes to `ShardId(S1)`.
- **Shard `S2`:**
  - `manifest_root = M2` (single leaf page: `[(D, 1000), (L3, 3000),
    (N2, 400)]`)
  - `entry_roots = [N2]`, `stop_boundaries = []`, `total_objects = 3`,
    `total_bytes = 4400` -> hashes to `ShardId(S2)`. Notice `R1` never appears
    in `S2` or `M2`.

**Header-only edition coverage:** `union(entry_roots) = {R1, N2}`, which equals
`{R1} union union(stop_boundaries)` (`{R1} union {N2}`), and the shard-handoff
graph (`S1 -> S2` via `N2`) is acyclic with every shard reachable from `S1`.

### 1. Blind verification, incremental admission, and omitted-child detection

**Host Oak acquiring `S1` from empty storage:**

1. **Admit descriptor and manifest:** Oak verifies `ShardId(S1)` over `S1`'s
   raw bytes, fetches single-page manifest `M1`, verifies `Cid(M1)`, checks
   strict sorting, `R1 in M1`, `N2 not in M1`, `5` entries, and sum `5900`.
   None of the five objects is local yet, so Oak reserves `delta_bytes = 5900`
   plus manifest/metadata bytes.
2. **Fetch and verify inventory:** Oak fetches `D`, `L1`, `L2`, `N1`, `R1`
   (either individually or over a manifest-indexed stream), checking each
   object's raw-byte CID hash and exact `raw_byte_length` against `M1`. All
   five pass -> **inventory-complete**.
3. **Verify structural boundaries and flush:** Oak parses each object's visible
   `ObjectEnvelope::links` (leaving encrypted payloads untouched):
   - Internal incoming links cover `{N1, D, L1, L2}`, leaving `derived_entry_roots
     = {R1} == S1.entry_roots`.
   - BFS from `[R1]` stopping at `[N2]` visits `{R1, N1, D, L1, L2} == M1`
     with no cycle and encounters `{N2} == S1.stop_boundaries` (`N2` absent
     locally is expected).
   - Oak certifies **structural completeness**, writes its retention record,
     calls `LocalStore::flush()`, and advertises durable retention of
     `ShardId(S1)`.

**Deduplication-aware incremental admission (Oak also acquiring `S2`):**
If Host Oak later agrees to retain `S2`, Oak verifies `M2` (`[(D, 1000),
(L3, 3000), (N2, 400)]`), CID-verifies locally present entries via
`LocalStore::get_object`, confirms `D` (`1000` B) is intact locally from `S1`
and matches `M2`'s `raw_byte_length`, and reserves only **`3,400` additional
object bytes** (`N2` + `L3`, plus `S2`'s descriptor/manifest metadata) rather
than `4,400` — fetching only `N2` and `L3` while storing `D` once (`9,300`
total object bytes on disk). Had `D` suffered local bit-rot
(`CorruptLocalData`), Oak would classify it as local corruption (never blaming
the publisher), include `D` in the repair fetch set, and reserve `0` net
additional bytes for its in-place replacement.

**Catching a dishonest manifest that silently omits `L3` (`S2_bad`):**
Suppose a faulty or malicious publisher crafts `S2_bad` with manifest
`M2_bad = [(D, 1000), (N2, 400)]`, `entry_roots = [N2]`,
`stop_boundaries = []`, `total_objects = 2`, `total_bytes = 1400`.

- `S2_bad` passes descriptor admission, manifest summation, and **inventory
  completeness** (both `N2` and `D` match their CIDs and byte lengths!).
- During **structural completeness**, the host parses `N2`'s verified
  `ObjectEnvelope::links = [D, L3]`, discovers external child `L3` is neither
  in `M2_bad` nor in `stop_boundaries` (`derived_stop_boundaries = {L3} != []`),
  rejects `S2_bad` as structurally invalid, and permanently quarantines
  `ShardId(S2_bad)` as a **publisher fault** without blaming the honest peer
  that served `N2` and `D`.
- *(Had the publisher instead declared `stop_boundaries = [L3]`, `S2_bad` would
  be a valid smaller shard, and header-only edition coverage over `{S1, S2_bad}`
  would immediately reject the covering because `L3` has no receiving shard
  entry root.)*

### 2. Edit `R1 -> R2` touching one shard — untouched `S2` keeps its Shard CID

An authorized editor replaces leaf `L1` with `L1'` (`2100` B), writing only the
changed path up to new root `R2`: `L1'` (`2100` B, `links = []`), `N1'`
(`400` B, `links = [D, L1', L2]`), and `R2` (`500` B, `links = [N1', N2]`).

```text
Edition R2 (only S1 changes to S1'; S2 and M2 are byte-for-byte identical):

   [Shard S1': new ShardId]          [Shard S2: IDENTICAL ShardId!]
            R2 (500 B)
           /          \
     N1' (400 B)       +--- stop --->  N2 (400 B)
    /    |    \                       /     \
  L1'   L2     \                     /      L3
(2100B)(2000B)  +----> D (1000 B) <-+     (3000 B)
```

- **Shard `S1'`:** `manifest_root = M1'` (`[(D, 1000), (L1', 2100), (L2, 2000),
  (N1', 400), (R2, 500)]`), `entry_roots = [R2]`, `stop_boundaries = [N2]`,
  `total_objects = 5`, `total_bytes = 6000` -> new `ShardId(S1')`. Host Oak
  verifies `M1'`, confirms `D` and `L2` are intact locally via CID-verified
  `LocalStore::get_object`, reserves only **`3,000` incremental object bytes**
  (`R2`, `N1'`, `L1'`) plus metadata, and fetches only those three objects. If
  Oak later retires `S1`, blind garbage collection deletes `R1`, `N1`, `L1`,
  and `M1` while preserving `L2` and `D`.
- **Shard `S2`:** Exact same sorted entries `[(D, 1000), (L3, 3000),
  (N2, 400)]` -> identical `M2`, identical `ShardDescriptor` bytes, and
  **identical `ShardId(S2)`**. Host Cedar performs zero re-sharding, zero
  re-transfer, and zero placement churn (`shards_changed_per_edit = 1`).

### 3. Verifying leaf `L3` from citation `R1` across shard boundaries

A reader holding trusted citation `R1` (plus `K_R1` unlocked offline from `E1`
if encrypted) reads and verifies `L3` without downloading the whole DAG and
without trusting any host:

1. **Fetch and verify `R1` from Host Oak (`S1`):** Verify `hash(raw_bytes(R1))
   == R1`, validate `ObjectEnvelope` (`links = [N1, N2]`), decode `R1` via
   [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)'s six-step
   pipeline, extract `ObjectRef(N2)`, and confirm `N2` is in `links(R1)`.
2. **Cross boundary `S1 -> S2` at `N2`:** Using the edition's shard index and
   provider discovery (`#79` and downstream discovery ADR), the reader locates
   Host Cedar holding `ShardId(S2)` (whose unique entry root is `N2`). `S2`
   never duplicated `R1`.
3. **Fetch and verify `N2` and `L3` from Host Cedar (`S2`):** Verify `N2`'s raw
   CID hash, `links = [D, L3]`, decode `N2`, confirm `L3` in `links(N2)`, then
   fetch and verify `L3`.

The reader fetches only three objects (`R1`, `N2`, `L3`) across two blind hosts
with an unbroken cryptographic proof from `R1` to `L3`. Even if a future
community policy archives cold shard `S2` with erasure-coded parity fragments
(`#78`) instead of keeping extra full copies, `ShardId(S2)` and `R1`'s edition
index remain untouched, and any reconstructed `N2` or `L3` still passes its
exact original bare-`Cid` hash check.

## Redundancy independence and doorway for hybrid Reed-Solomon durability

Decoupling `ShardId` from physical preservation allows a future Redundancy and
Recovery ADR (`#78`) to evaluate a **tiered hybrid architecture** alongside
conventional full-copy replication without altering shard formats or citations:

- **User-pinned local data ([ADR 0001](./0001-decentralized-local-first-storage.md)):**
  Complete local objects for offline reading and staging edits.
- **Root/spine shards, edition shard indexes, and recovery metadata:**
  Conventional full-copy replication so opening paths stay fast over Tor and
  recovery metadata remains self-bootstrapping.
- **Frequently accessed ("hot") shards:** Complete shard replicas optimized for
  single-peer reads.
- **Cold archival shards (candidate for `#78`):** Optional **systematic
  Reed-Solomon erasure coding** (per
  [IETF RFC 5510](https://www.rfc-editor.org/rfc/rfc5510.html#section-8), where
  the first `k` encoding symbols are the unmodified `k` source symbols and the
  remaining `m` symbols are parity repair symbols, enabling reconstruction from
  any `k` intact symbols while allowing ordinary reads without reconstruction
  whenever source data is available).

For illustration, theoretical raw storage required to protect a 50 TB corpus
(strictly before object framing, manifest metadata, indexes, and padding):

| Protection strategy | Illustrative raw storage for 50 TB |
| --- | --- |
| Three complete replicas (`3x`) | `150 TB` |
| Five complete replicas (`5x`) | `250 TB` |
| Systematic Reed-Solomon `10+6` (`1.6x`) | `80 TB` |
| One complete hot replica plus `10+6` (`2.6x`) | `130 TB` |

Any future erasure-coding design in `#78` must honor five architectural rules
established here:

1. **External recovery record:** Coding scheme, deterministic canonical shard
   byte-framing version (defined over the canonical manifest order), `(k, m)`
   parameters, and fragment CIDs must live in a separate, independently
   content-addressed recovery record referencing bare `ShardId` — never inside
   `ShardDescriptor`.
2. **Redundancy is not encryption:** Erasure coding provides durability against
   host loss, **not** confidentiality or integrity. Confidentiality remains
   strictly governed by
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)
   and [ADR 0012](./0012-threat-model-and-privacy-goals.md).
3. **Mandatory CID verification on reconstruction:** Every object reconstructed
   from erasure-coded symbols must pass its original bare-`Cid` hash check and
   manifest `raw_byte_length` check before acceptance or storage.
4. **Honest accounting for repair amplification and outages:** Classic
   Reed-Solomon repair reads `k` surviving fragments to rebuild one lost
   fragment, which can amplify repair traffic on asymmetric home uplinks and
   Tor circuits under correlated host departures or diurnal sleeping-laptop
   outages. `#78` must measure these costs explicitly.
5. **Companion scorecard amendment:**
   [ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s current Stage 2
   Durability metrics (`recovery_time_s`, `time_below_k2_s`) assume complete
   flushed copies on distinct honest hosts. Adopting hybrid erasure coding in
   `#78` requires an explicit, separately baselined amendment to ADR 0008's
   durability definitions.

## Three-ADR split and clean boundary with downstream decisions

This architectural area splits cleanly into **three independent decisions**
plus downstream transport/discovery protocols:

| Decision | Scope owned | Interface fixed by this ADR |
| --- | --- | --- |
| **ADR 0014 (this record, `#67`) — Shard identity and completeness** | `ShardDescriptor`, canonical paged Merkle manifests, derived/link-verified graph boundaries, four-claim verification, incremental deduplicating admission, fault attribution, cross-edition reuse, and redundancy independence. | Compact bare `ShardId`, canonical `ManifestEntry` tree, derived `(entry_roots, stop_boundaries)`, and strict exclusion of edition roots, keys, and redundancy parameters. |
| **Follow-up ADR (`#79`) — Shard partitioning and edition indexes** | Partitioning algorithms (tree-size vs. content-defined cuts), single-root (simplest baseline) vs. multi-root packing, normative shard and manifest-page byte bounds, DAG-diamond overlap vs. splitting thresholds, incremental re-sharding across `R1 -> R2`, edition-to-shard indexes, and empirical re-evaluation of whether optional Bloom-filter routing hints or shard prefix trees remain warranted alongside Merkle manifests. | Any partitioner emits a valid covering set of `ShardDescriptor`s satisfying header-only boundary-handoff closure and deterministic manifest construction without `edition_root_cid`. |
| **Follow-up ADR (`#78`) — Redundancy, placement, and recovery** | Full-copy replication (`k_target`) vs. tiered hybrid systematic Reed-Solomon archival coding, external recovery records, Sybil-resistant placement and replica independence ([ADR 0012](./0012-threat-model-and-privacy-goals.md)), randomized proof-of-storage challenges over `manifest_root` and fragments, churn/sleeping-laptop repair policies, and any companion ADR 0008 durability-metric amendment. | Operates strictly over bare `ShardId`s (never mutating `ShardId`), respects incremental admission budgets, and counts complete replicas durable only after structural completeness and `LocalStore::flush()`. |
| **Downstream discovery & transfer ADRs** | Provider discovery under Public Commons vs. Private Community pool isolation ([ADR 0012](./0012-threat-model-and-privacy-goals.md)), and chunked shard transfer framing over `PeerTransport::open_stream` ([ADR 0006](./0006-transport-independent-service-interfaces.md)) using manifest-indexed resume cursors and missing-object filters. | Announcements carry bare `ShardId`s only; stream receivers verify raw CIDs and `raw_byte_length` against `M(S)`, enforce separate bounded wire-intake/retry and incremental-storage ceilings, and audit structural links before flushing. |

**Required paired simulator measurements before locking downstream designs:**
No downstream parameter or mechanism in `#79` or `#78` may be locked in without
paired `direct` and `tor` simulator evaluations under
[ADR 0008](./0008-scorecard-for-evaluating-changes.md). Retain the **implicit
graph-cut descriptor** `(entry_roots, stop_boundaries)` without a manifest as
an explicit comparison baseline in `#79`, and evaluate **manifest
representation** (`#79`) **independently** from **physical redundancy /
erasure coding** (`#78`) so each dimension shift is cleanly attributed across:

- Manifest and index metadata storage (`storage_gb_per_useful_gb`) and
  control-plane wire overhead (`control_traffic_fraction`),
- Time to open a page (`ttfp_p50_ms`, `ttfp_p95_ms`,
  `read_bandwidth_amplification`) over both `direct` and `tor`,
- Post-deduplication storage utilization across overlapping shards and edits,
- Shards, objects, and bytes transferred per edit (`shards_changed_per_edit`,
  `bytes_sent_per_edit`, `edit_propagation_time_s`),
- Recovery time and repair bandwidth after permanent departures (including
  loss of the original publisher and correlated failures),
- Highly shared DAG-diamond graphs and workloads with many small (`4 KiB`)
  objects, and
- Diurnal sleeping-laptop temporary outages versus permanent departures.

**Workspace placement guidance ([ADR 0007](./0007-workspace-layout-and-dependency-rules.md)):**
When Step 2 implementation begins, publish canonical byte-level specifications
for `ShardDescriptor` and manifest pages, normative bounds, draft version IDs
(`0x80..=0xFE`), and valid/malformed test vectors under `spec/formats/`
([ADR 0004](./0004-implementation-language-and-stored-formats.md)). Keep pure
bare-`Cid` `ShardDescriptor` / manifest page types and canonical wire codecs in
`collective-object` (`#![no_std]`), manifest verification and multi-root
structural link-graph completeness in `collective-storage`, and incremental
admission, fetch ceilings, `ShardId` quarantine, and shard-aware garbage
collection in `collective-host`.

## Alternatives considered

Membership representation, partitioning strategy, and physical redundancy are
independent axes rather than mutually exclusive architectures:

| Axis & alternative | Why it looked appealing | Why it was rejected or deferred |
| --- | --- | --- |
| **Granularity: Whole-edition replication** | Zero sharding complexity, no shard indexes, single-peer reads. | Excludes every host smaller than the dataset ([ADR 0001](./0001-decentralized-local-first-storage.md)), preventing 500 GB branches from preserving 50 TB archives. |
| **Granularity: Individual-object replication** | Finest possible deduplication and zero boundary definitions. | Multiplies discovery, placement, and proof-of-storage records across tens to hundreds of millions of objects and scatters DAG paths across peers, adding network hops to every read. |
| **Membership: Implicit graph-cut descriptors only (`entry_roots`, `stop_boundaries`, no manifest)** | Smallest per-shard metadata; zero manifest pages to fetch or store. | Prevents deduplication-aware incremental budget reservation before fetching, forces hosts to rely solely on traversal-time ceilings against dishonest size claims (allowing deep-chain DoS up to `total_bytes`), and provides no canonical object/byte commitment for resumable streaming, proof-of-storage, or archival erasure coding. **Retained as the simulator comparison baseline in `#79`.** |
| **Membership: Explicit flat CID list inside `ShardDescriptor`** | Single-object fetch gives full inventory with no manifest tree traversal. | Descriptor size grows linearly with object count, violating compact bounded descriptor caps on large or tiny-object shards and inflating header-only edition coverage checks. |
| **Membership: Paged Merkle manifest without link-verified graph boundaries** | Compact descriptor, exact inventory commitment, no boundary fields. | A manifest alone can silently omit required edition children ([ADR 0003](./0003-storage-objects-and-application-entities.md)) and loses header-only edition coverage verification. Combining Merkle manifests with derived, link-verified `(entry_roots, stop_boundaries)` captures both strengths. |
| **Membership: Bloom-filter-defined traversal boundaries** | Constant tiny byte footprint regardless of cut shape. | False positives cause nondeterministic boundary bleed into neighboring subtrees, breaking exact completeness and deterministic capacity accounting. Optional query hints stay strictly outside shard definitions and are re-evaluated in `#79`. |
| **Partitioning: CID-prefix / hash-space partitioning (DHT / consistent hashing)** | Deterministic O(1) routing from any CID, no partitioner or edition index, no DAG-diamond overlap. | Scatters parent-to-child Merkle paths across random peers (hurting high-latency Tor reads), splits offline semantic pinning from donated hosting, and still requires per-bucket manifests or full-archive crawling for blind completeness. |
| **Coupling: Embedding `edition_root_cid`, ancestor paths, or boundaries inside edition objects** | Lets one shard self-identify its edition or avoids external records. | Breaks cross-edition `ShardId` reuse on every edit `R1 -> R2` or alters immutable edition citations ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md), [ADR 0003](./0003-storage-objects-and-application-entities.md)). |
| **Overlap: Strict disjoint partitioning (forbidding DAG-diamond overlap)** | Eliminates cross-host duplication on shared objects. | Forces a host holding `S2` to depend on whoever holds `S1` (breaking standalone completeness/repair) or fragments every tiny shared leaf into its own micro-shard. Controlled overlap with optional partitioner splitting (`#79`) is strictly more flexible. |
| **Redundancy: Hard-wiring replication or Reed-Solomon parameters into `ShardDescriptor`** | One self-contained record describes both shard contents and durability policy. | Forces `ShardId`, edition indexes, and placements to churn whenever a community adjusts `k_target` or transitions a cold shard to archival erasure coding. Keeping physical redundancy in external recovery records (`#78`) preserves permanent shard identity. |

## Costs, limitations, and compatibility consequences

- **Manifest storage and fetch overhead:** Storing and fetching paged Merkle
  manifests adds bounded metadata bytes and at least one manifest fetch per new
  shard (a single page for small shards; modest ~0.015%–0.90% raw entry
  overhead across 256 KiB to 4 KiB average objects before page framing). Exact
  metadata overhead on tiny-object and large-shard workloads must be verified
  against the implicit graph-cut baseline in `#79`.
- **Two-part verification cost and bounded worst-case publisher DoS:** Hosts
  verify both canonical manifest inventory and visible `ObjectEnvelope::links`
  before claiming structural completeness. Bounded manifest verification
  rejects noncanonical tree layouts, excessive traversal depth or page counts,
  malformed totals, and oversized `raw_byte_length` claims before fetching data
  objects. Detecting a subtly dishonest `raw_byte_length` or an omitted
  non-boundary child can still incur bounded wire intake — up to the missing or
  repaired objects in the incremental fetch set plus up to one bounded
  `max_raw_object_bytes` wire response for an under-reported object (and
  bounded peer retries on transient or peer-integrity errors) — while never
  breaching the pre-reserved `LocalStore` capacity delta because CID-valid
  length mismatches are discarded before storage, before aborting and
  permanently quarantining `ShardId`.
- **Bounded boundary lists constrain cut shapes:** Normative caps on
  `entry_roots` and `stop_boundaries` keep `ShardDescriptor` compact for
  header-only coverage checks, requiring partitioners (`#79`) to select
  contiguous subgraph cuts rather than arbitrary scattered object sets.
- **Controlled cross-host duplication on unsplit DAG diamonds:** Shared objects
  owned by two shards held on *different* hosts are stored by both hosts (while
  deduplicated automatically on disk and during admission on any single host
  retaining both shards). Partitioners (`#79`) balance this overhead against
  shard count.
- **External indexes and cross-shard hops:** Keeping `edition_root_cid` and
  ancestor paths out of `ShardDescriptor` requires an edition shard index
  (`#79`) and provider discovery to cross shard boundaries during verification.
- **Host-visible shard metadata:** Consistent with
  [ADR 0003](./0003-storage-objects-and-application-entities.md) and
  [ADR 0012](./0012-threat-model-and-privacy-goals.md), hosts participating in
  a collection see bare CIDs and raw byte lengths in `ShardDescriptor` and
  manifest pages. Private Community shard records stay confined to the invited
  peer pool, and disk-scanner threats are mitigated by per-host `LocalStore`
  at-rest blinding and optional writer-side padding.
- **Envelope-version upgrade boundary:** Consistent with
  [ADR 0003](./0003-storage-objects-and-application-entities.md) and
  [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md), new payload
  codecs and entity schemas require zero host upgrades. An intact owned object
  carrying an unfamiliar `envelope_version` can still pass **inventory**
  verification against the manifest, but yields structural status
  `UnknownChildren` so older hosts withhold complete-shard durability claims
  until upgraded.
- **Compatibility and migration:** Existing Stage 1–2 single-root completeness
  (`collective-storage`) and whole-DAG host operations (`collective-host`)
  remain valid as the degenerate single-shard case (`entry_roots = [R]`,
  `stop_boundaries = []`). Switching `shards_changed_per_edit` from
  `objects_pre_sharding` to `ShardId`s triggers the planned mandatory scorecard
  re-baseline defined in
  [ADR 0008](./0008-scorecard-for-evaluating-changes.md), and any future
  adoption of hybrid erasure coding in `#78` triggers its own separate ADR 0008
  durability-metric amendment and re-baseline.
