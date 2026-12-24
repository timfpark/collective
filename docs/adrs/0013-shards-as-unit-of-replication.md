---
title: Shards as the unit of replication over generic Merkle DAGs
description: Defines exact, bare-CID shard descriptors, completeness verification, cross-edition reuse, and DAG-diamond semantics for replicating datasets larger than any single host.
author: Collective contributors
ms.date: 2026-12-24
ms.topic: reference
keywords:
  - adr
  - storage
  - sharding
  - replication
  - merkle-dag
  - completeness
estimated_reading_time: 16
subsystems:
  - Storage
  - Versioning
  - Networking
  - Simulation
---

## Decision summary

Use **shards** — exact, bounded, content-addressed subgraphs of a generic
**Merkle directed acyclic graph (DAG)** — as Collective's unit of network
replication, placement, and repair, while keeping individual objects as the
unit of integrity verification and reader fetches
([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md),
[ADR 0003](./0003-storage-objects-and-application-entities.md)):

1. **Define every shard by an exact, canonical, bare-CID `ShardDescriptor`
   kept strictly outside edition content objects.**
   - A **`ShardDescriptor`** is an immutable, host-readable, canonically
     encoded replication record containing five fields: `descriptor_version`,
     `entry_roots` (non-empty, strictly sorted, duplicate-free bare
     **content identifiers (CIDs)**), `stop_boundaries` (possibly empty,
     strictly sorted, duplicate-free bare CIDs disjoint from `entry_roots`),
     `total_objects` (`u64`), and `total_bytes` (`u64`).
   - Its **`ShardId` (Shard CID)** is a standard self-describing `Cid`
     ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md))
     computed over the descriptor's exact canonical raw bytes.
   - **Owned set semantics (`Owned(S)`):** Starting from `entry_roots`, a blind
     host traverses each object's host-visible `ObjectEnvelope::links`
     ([ADR 0003](./0003-storage-objects-and-application-entities.md)) and stops
     whenever it encounters a CID in `stop_boundaries`, excluding the boundary
     itself and never following its outgoing links. A descendant still belongs
     to `Owned(S)` if reachable along a path that crosses no boundary. Every
     distinct CID in `Owned(S)` is counted once in `total_objects` and
     contributes its exact verified raw stored byte length once to
     `total_bytes`.
   - **Canonical minimality:** In every valid descriptor, `entry_roots` is an
     **antichain** (no entry root is reachable from another owned object inside
     the shard), and every CID in `stop_boundaries` is actually reached by at
     least one link from `Owned(S)` (no dead or unreached stop boundaries).
   - **Strict exclusions:** `ShardDescriptor` must **never** include an
     `edition_root_cid` (or collection/edition version), any probabilistic
     membership filter (such as a **Bloom filter**, a compact bit array with a
     non-zero false-positive rate), any decryption key or `ObjectRef`
     capability
     ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
     or any application entity schema (files, directories, or books). Edition
     content objects (`R1`, `B1`, etc.) never embed shard boundaries
     ([ADR 0003](./0003-storage-objects-and-application-entities.md)).
2. **Preserve cross-edition shard reuse by decoupling shards from edition
   roots.**
   - Because `ShardDescriptor` depends solely on `descriptor_version` and its
     own subgraph (`entry_roots`, `stop_boundaries`, and the deterministic
     totals of `Owned(S)`), any untouched cut retains bit-for-bit identical
     descriptor bytes and the **exact same `ShardId`** across edits
     (`R1 -> R2`) and access-envelope updates (`E1 -> E1'`) when encoded with
     the same `descriptor_version`, CID version, and hash algorithm
     ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)).
   - During ordinary edition edits and access-envelope updates, writers must
     reuse existing `ShardDescriptor`s and `ShardId`s for unchanged cuts
     whenever their `descriptor_version`, CID version, and hash algorithm
     remain supported under active policy, keeping deliberate format or
     hash-algorithm migrations separate from routine edits.
   - Edition-to-shard mappings live strictly outside `ShardDescriptor` in an
     external shard index (deferred to Step 2).
3. **Allow controlled DAG-diamond overlap, verify edition coverage by boundary
   handoff, and keep leaf shards free of ancestor paths.**
   - A finite set of valid shards `C = {S_1, ..., S_m}` **completely covers**
     an edition root `R` when `R` is an entry root in `C`, every stop boundary
     of every shard in `C` appears as an entry root of another shard in `C`,
     every entry root belongs to `{R}` or a stop boundary
     (`union(entry_roots) == {R} union union(stop_boundaries)`), and the
     directed shard-handoff graph is explicitly verified to be acyclic with
     every shard reachable from `R` — all checkable from descriptor headers
     alone.
   - When multiple shards reach a shared **DAG diamond** (an object reachable
     along two or more paths) without stopping at it, each shard independently
     owns and counts that object for standalone completeness and repair; a
     single host retaining both shards still stores the shared object once in
     `LocalStore` (keyed by bare `Cid`). Large shared subtrees may be split
     into their own shard via `stop_boundaries`.
   - Shards own only `Owned(S)` and never duplicate ancestor paths back to `R`.
     Readers verify any cited leaf from `R` across shard boundaries by fetching
     only the objects along the root-to-leaf CID path, verifying the root's raw
     bytes against the trusted citation and each child's raw bytes against the
     child CID recorded in its verified parent's links
     ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)).
4. **Defend blind hosts against dishonest size claims and unfamiliar envelopes
   with clear fault attribution.**
   - Hosts verify `ShardId` over raw descriptor bytes before parsing, admit
     shards only if `total_bytes` (plus metadata) fits within their remaining
     storage budget, enforce progressive in-flight ceilings during fetch
     (aborting immediately if `seen_objects + pending_owned > total_objects` or
     `seen_bytes > total_bytes`), and require exact post-traversal equality on
     `total_objects`, `total_bytes`, `encountered_boundaries ==
     stop_boundaries`, and antichain `entry_roots` before calling
     `LocalStore::flush()` and reporting durable retention
     ([ADR 0005](./0005-deterministic-simulated-network.md),
     [ADR 0008](./0008-scorecard-for-evaluating-changes.md)).
   - A missing `stop_boundary` object is expected and leaves the shard
     complete; a missing owned object or an unverifiable non-entry owned CID
     yields `Incomplete`; an unverifiable entry root causes immediate
     rejection; an intact owned object with an unfamiliar `envelope_version`
     yields `UnknownChildren` (never assumed empty).
   - Once `ShardId` and object CIDs verify, any count, byte-size, boundary, or
     envelope-canonicality failure implicates the shard's **publisher** and
     quarantines `ShardId` permanently without penalizing honest serving peers
     ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md),
     [ADR 0012](./0012-threat-model-and-privacy-goals.md)).

**Scope and exceptions.** This record governs the structural definition,
boundary semantics, completeness verification, cross-edition reuse invariant,
and fault attribution of shards over generic Merkle DAGs across Collective's
storage, versioning, networking, and simulation subsystems. Working drafts and
mutable host-local tables outside shard descriptors are excluded. Concrete
byte-level wire encodings and normative bounds for `ShardDescriptor`
([ADR 0004](./0004-implementation-language-and-stored-formats.md)), specific
partitioning algorithms and target shard sizes, probabilistic query hints,
edition shard indexes, provider discovery, placement and proof-of-storage
commitments, and chunked shard transfer framing are separate Step 2 decisions
evaluated in the simulator under
[ADR 0008](./0008-scorecard-for-evaluating-changes.md). No runtime
implementation is added by this record.

Status: Accepted

## Problem and constraints

In Collective's [library collection](../../README.md#vision), communities
preserve 50 TB archives across branch libraries that may each contribute only
500 GB of storage ([ADR 0001](./0001-decentralized-local-first-storage.md)).
Every edition is an immutable Merkle DAG rooted at a citation CID `R1`
([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)), where each
object pairs host-visible bare-`Cid` `links` with an opaque payload section so
volunteer hosts can store and repair encrypted data without decryption keys or
application schemas
([ADR 0003](./0003-storage-objects-and-application-entities.md),
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).

Replicating at either extreme fails at community scale:

- **Whole editions exclude small participants.** If the replication unit is the
  entire 50 TB edition `R1`, a 500 GB branch cannot contribute storage at all,
  and repairing after one branch leaves requires finding hosts with 50 TB free.
- **Individual objects explode coordination metadata.** A 50 TB archive split
  into bounded objects contains tens to hundreds of millions of objects.
  Advertising, discovering, placing, auditing, and repairing every object
  individually multiplies routing tables, gossip bandwidth, and
  proof-of-storage overhead by three to five orders of magnitude, violating
  [ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s Hosting Cost and
  Fairness floors and overwhelming high-latency Tor circuits
  ([ADR 0012](./0012-threat-model-and-privacy-goals.md)). It also scatters
  neighboring DAG nodes across unrelated peers, adding network hops to every
  read.

Collective therefore needs an intermediate replication unit — a **shard** —
that lets a 500 GB host preserve slices of a 50 TB archive cleanly while
avoiding three structural traps exposed by earlier decentralized storage
designs:

1. **Edition-root coupling destroys reuse.** Recording an edition root CID
   (`R1`) inside every shard descriptor causes a one-byte edit (`R1 -> R2`) to
   change the serialized bytes and CID of *every* shard in the archive — even
   thousands of completely untouched subtrees — forcing full re-indexing,
   re-announcement, and placement churn on every edit.
2. **Probabilistic boundary rules cause boundary bleed.** Using a Bloom filter
   to decide whether traversal should descend into a child CID means even a 1%
   false-positive rate causes a replicating host to accidentally cross its
   intended stop boundary into an unrelated multi-gigabyte subtree. Exact
   completeness checks, deterministic capacity budgeting, and adversarial size
   enforcement become impossible.
3. **Key-bearing shard references break host blindness.** Carrying encrypted
   key-paired references inside shard descriptors, placements, or commitments
   leaks decryption capabilities into host-layer state, violating
   [ADR 0003](./0003-storage-objects-and-application-entities.md),
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md),
   and [ADR 0012](./0012-threat-model-and-privacy-goals.md)'s zero-tolerance
   `wire_key_or_pin_leak_count == 0` invariant.

## Exact shard model and invariants

### What a `ShardDescriptor` contains (and forbids)

A **shard** is a finite, self-describing subgraph of a generic Merkle DAG
defined solely by an immutable, host-readable **`ShardDescriptor`**:

| Field | Type | Normative invariants |
| --- | --- | --- |
| `descriptor_version` | Version identifier | Recognized and allowed under active `FormatPolicy` (draft namespace `0x80..=0xFE` rejected by durable hosts per [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)). |
| `entry_roots` | `Vec<Cid>` | Bare `Cid`s only; non-empty (`1 <= len <= max_entry_roots`); strictly ascending in unsigned-byte lexicographic order of each CID's canonical binary encoding; duplicate-free; forms an antichain within `Owned(S)`. |
| `stop_boundaries` | `Vec<Cid>` | Bare `Cid`s only; `0 <= len <= max_stop_boundaries`; strictly ascending in canonical binary CID order; duplicate-free; disjoint from `entry_roots`; every entry is reached by at least one link from `Owned(S)`. |
| `total_objects` | `u64` | Exact count of distinct owned objects in `Owned(S)` (`>= entry_roots.len()`). Excludes `stop_boundaries` objects and excludes the descriptor itself. |
| `total_bytes` | `u64` | Exact sum of verified raw stored object byte lengths across all distinct objects in `Owned(S)` (`> 0`). Each distinct CID is counted once even if reached along multiple DAG paths. |

The shard's identifier — its **`ShardId` (Shard CID)** — is a self-describing
`Cid` ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md))
computed over the exact canonical raw bytes of `ShardDescriptor`. Its byte-level
specification under `spec/formats/`
([ADR 0004](./0004-implementation-language-and-stored-formats.md)) uses a
distinct host-layer format framing (domain-separated from edition
`ObjectEnvelope` bytes) so a raw `ShardDescriptor` can never be confused with
an edition content object even under the same CID hash algorithm.

Allowing multiple `entry_roots` lets a partitioner pack many small sibling
subtrees (for example, dozens of tiny 4 KB leaves under a wide branch) into one
bounded shard without mutating the edition DAG or inserting synthetic wrapper
objects. A single-root shard (such as a root/spine shard or one large subtree)
is simply the 1-element case `entry_roots = [C]`. A small edition that fits in
one shard is simply `entry_roots = [R1], stop_boundaries = []`.

**Relationship to [ADR 0003](./0003-storage-objects-and-application-entities.md)
edition objects:** Under ADR 0003, an *edition object* (`R1`, `B1`, `P1`, `Q`,
`A`, or an access envelope `E1`) consists of a visible `ObjectEnvelope` and an
opaque payload section that hosts never parse, and edition objects never carry
shard boundaries. A `ShardDescriptor` is **not** an edition content object — it
is an immutable, content-addressed **host-layer replication record** kept
strictly outside the edition DAG (never embedded in `R1` or its descendants,
and never mixed into edition `ObjectEnvelope::links` where naive traversal
would cross `stop_boundaries`). This preserves three guarantees at once:

- Different communities, hosts, or future partitioners can re-shard the exact
  same immutable edition `R1` without altering `R1` or any citation.
- Hosts still never inspect the opaque payload section of any edition object.
- Holding a `ShardDescriptor` (for example, inside an edition shard index or a
  placement table) never requires holding the content objects of that shard.

**Explicitly forbidden in `ShardDescriptor`:**

- No `edition_root_cid`, collection identifier, timestamp, or revision counter.
- No Bloom filter or other probabilistic membership hint.
- No `ObjectKey`, `ObjectRef::Keyed`, recipient slots, or reader identities.
- No file paths, directory entries, book titles, MIME types, or application
  entity schema identifiers.

### Exact traversal semantics (`Owned(S)`)

Given a `ShardDescriptor` `S` and a host-visible envelope view (supplying
CID-verified `ObjectEnvelope`s without keys, matching `collective-storage`'s
existing `EnvelopeLookup` contract), `Owned(S)` is defined deterministically by
iterative graph traversal:

1. Initialize a deterministic breadth-first queue and `visited` set with
   `S.entry_roots` in canonical order, plus empty sets `owned`,
   `encountered_boundaries`, `missing`, `unverifiable`, and `unknown_children`.
2. While the queue is non-empty, pop `cid`:
   - If `cid` is in `S.stop_boundaries`: insert `cid` into
     `encountered_boundaries` and **stop** (do not check local presence, do not
     verify `cid`'s bytes, and do not descend into its children).
   - Otherwise, `cid` is an **owned** object of `S`:
     - Verify `cid`'s version and hash algorithm are supported under the active
       `FormatPolicy` ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)).
       If an entry root itself is unverifiable, reject immediately; if a
       non-boundary child CID is unverifiable, record `cid` in `unverifiable`
       and continue traversing siblings.
     - Look up and validate `cid`'s raw bytes (hash match before parsing) and
       `ObjectEnvelope` (supported version, bounds, strictly sorted unique
       links).
     - If absent locally: record `cid` in `missing`.
     - If intact with an unfamiliar `envelope_version`: record `cid` in
       `unknown_children` and do **not** assume empty links.
     - If corrupt, oversized, or non-canonical: abort with a hard integrity or
       malformed-envelope error.
     - Otherwise, record `cid` in `owned` (counting `cid` and its raw stored
       byte length once). For every `child` in `envelope.links()`:
       - **Antichain rule:** Before deduplicating against `visited`, if `child`
         is in `S.entry_roots`, reject `S` as non-canonical (redundant entry
         root or synthetic cycle).
       - If `visited.insert(child)` succeeds, push `child` onto the queue.

This directly generalizes `collective-storage`'s existing Stage 1 single-root
`inspect_link_graph_with_policy` contract from one starting `Cid` to a
non-empty canonical `entry_roots` slice plus exact descriptor-claim validation.

### Cross-edition reuse invariant

Because `ShardDescriptor` omits `edition_root_cid` and because `total_objects`
and `total_bytes` are deterministic functions of the immutable subgraph
`Owned(S)`, any two editions `R1` and `R2` (or even two separate collections)
that partition an identical untouched subgraph using the same `(entry_roots,
stop_boundaries)` under the same `descriptor_version` (canonical encoding),
CID version, and hash algorithm produce **byte-identical `ShardDescriptor`s
and the exact same `ShardId`**
([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)).

Because changing `descriptor_version`, CID version, or hash algorithm yields
new descriptor bytes or a distinct `ShardId` even for an unchanged cut,
ordinary edition edits (`R1 -> R2`) and access-envelope updates (`E1 -> E1'`)
**must reuse** the existing `ShardDescriptor` and `ShardId` for untouched cuts
whenever those formats remain supported under active policy. Deliberate
descriptor-version or hash-algorithm migrations remain explicit, separate
operations rather than incidental side effects of routine edits.

The same decoupling protects private-edition membership updates
([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)):
wrapping an edition root `R1` in an access envelope `E1` via a boundary shard
`{ entry_roots: [E1], stop_boundaries: [R1] }` (or replicating `E1` alongside
`R1`'s covering) lets a publisher rotate membership (`E1 -> E1'`) without
changing `ShardId` for a single content shard under `R1`.

### Edition coverage, DAG-diamond overlap, and citation verification

Let `Reach(R)` be the set of all edition objects reachable from root `R` via
visible `ObjectEnvelope::links`.

**Complete edition coverage invariant:** Mathematically, a finite set of valid
shards `C = {S_1, ..., S_m}` covers `R` whenever `R` belongs to some `Owned(S)`
and every stop boundary belongs to `Owned(S_j)` of some other shard in `C`. To
make coverage verifiable from **descriptor headers alone** without downloading
data objects, Collective requires **canonical boundary-to-entry handoff**:

1. **Root entry:** `R` appears in `S_root.entry_roots` for some `S_root` in
   `C`.
2. **Boundary handoff closure:** Every stop boundary `b` in every
   `S_i.stop_boundaries` appears in `S_j.entry_roots` for some `S_j` in `C`
   (`S_j != S_i`, since each shard's entry roots and stop boundaries are
   disjoint).
3. **Reachability and cleanliness (no disconnected or extraneous shards):**
   Define the directed **shard-handoff graph** on `C` with an edge `S_i -> S_j`
   whenever `S_i.stop_boundaries` intersects `S_j.entry_roots`. Every shard in
   `C` must be reachable from the shard(s) containing `R`, the handoff graph
   must be checked independently for acyclicity (multi-root shards can create
   handoff cycles even over an acyclic object DAG), and every entry root in `C`
   must belong to `{R}` or some shard's `stop_boundaries`:

```text
union_{S in C} S.entry_roots == { R } union (union_{S in C} S.stop_boundaries)
```

By induction along any directed link path `R = v_0 -> v_1 -> ... -> v_k` in
the acyclic Merkle DAG, every edge either stays inside the current shard's
`Owned(S_i)` or crosses into `S_i.stop_boundaries` and immediately enters
`Owned(S_j)` at `S_j.entry_roots`. Therefore `Reach(R)` is a subset of the
union of `Owned(S_i)`. Any blind host or index verifier can check conditions
(1)–(3) purely from the `ShardDescriptor` headers in `C`, while individual
hosts verify each shard's own internal completeness.

**Shared objects (DAG diamonds) and overlap:**

- Two shards `S_i` and `S_j` in one covering **may overlap** on shared interior
  or leaf objects (`Owned(S_i) intersect Owned(S_j) != empty`) whenever both
  shards reach a deduplicated DAG diamond without stopping at it.
- Each shard independently owns, fetches, verifies, and counts the shared
  object in its own `total_objects` and `total_bytes`, so a host holding only
  `S_j` remains self-sufficient for completeness and repair without relying on
  whoever holds `S_i`.
- Because `sum(S.total_bytes) >= unique_bytes(R)` when overlap occurs, each
  shard's `total_bytes` is an exact standalone budget upper bound for a host
  that holds none of the objects yet. On any single host that retains both
  `S_i` and `S_j`, `LocalStore` keys objects solely by bare `Cid`
  ([ADR 0006](./0006-transport-independent-service-interfaces.md)), storing the
  shared object **once** on disk and reclaiming it during blind garbage
  collection only when no surviving retained shard or local pin still reaches
  it.
- If a shared diamond is large enough that replicating it inside two shards on
  different hosts would inflate Hosting Cost
  ([ADR 0008](./0008-scorecard-for-evaluating-changes.md)), a partitioner can
  place the diamond's root CID in `stop_boundaries` of both shards and emit a
  dedicated third shard with `entry_roots = [D]` — requiring zero change to
  this contract.

**No ancestor duplication for citation verification:** A shard stores only
`Owned(S)` and never duplicates ancestor nodes back to `R`. Including `R` in
every leaf shard would re-introduce edition-root coupling and break
cross-edition reuse. Instead, readers verify a cited leaf from `R` by walking
verified parent-to-child CID edges across whichever peers hold the spine shard
and target leaf shard, downloading only the objects along the citation path
([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)).

### Host-side verification, malicious size-claim defense, and fault attribution

Because `ShardDescriptor`s come from untrusted publishers or peers, hosts
enforce a four-stage verification protocol that protects local storage budgets
(`pinned_eviction_count == 0` and zero budget overruns per
[ADR 0008](./0008-scorecard-for-evaluating-changes.md)) and prevents honest
relay peers from being blamed for malicious descriptors
([ADR 0012](./0012-threat-model-and-privacy-goals.md)):

1. **Pre-fetch descriptor admission:** Verify `ShardId` over the exact raw
   descriptor bytes before parsing (Step 1 hash check). Validate descriptor
   byte bounds, version support, canonical ordering/uniqueness,
   `entry_roots intersect stop_boundaries == empty`, `total_objects >=
   entry_roots.len()`, and `total_bytes > 0`. Check `LocalStore::storage_usage`
   and decline the shard immediately if `total_bytes` (plus descriptor and
   retention metadata bytes) exceeds remaining capacity budget or the host's
   local per-shard acceptance ceiling.
2. **Progressive in-flight ceilings during fetch:** While traversing and
   fetching objects from `entry_roots` (stopping at `stop_boundaries`), track
   exact distinct verified owned counts (`seen_objects`, `seen_bytes`) and the
   count of distinct queued **non-boundary** owned CIDs not yet fetched
   (`pending_owned`). Abort immediately without storing the violating object or
   issuing further fetches if:
   - `seen_objects + pending_owned > S.total_objects` (catches wide fan-out
     "shard bombs" on the very first object whose links exceed the claimed
     count, without fetching the surplus children);
   - `seen_bytes + len(raw_bytes) > S.total_bytes` (or `LocalStore::put_object`
     returns `CapacityExceeded`);
   - any owned object violates `ObjectBounds`, has a non-canonical envelope, or
     links back to a CID in `S.entry_roots` (antichain violation).

   Because un-flushed shard writes remain uncommitted (or are cleaned up if not
   referenced by another retained shard or pin), an aborted shard never leaves
   orphan bytes or bogus retention claims in durable storage. When objects
   arrive over a chunked shard stream (Step 2 topic `036`), the receiver
   likewise enforces `seen_objects <= S.total_objects` and `seen_bytes <=
   S.total_bytes` on every verified object as it arrives and rejects any
   streamed object not reachable in `Owned(S)` (a **peer** fault, not a
   descriptor fault).
3. **Exact post-traversal audit before `flush`:** Once the queue drains with
   zero missing, zero unverifiable, and zero `UnknownChildren` objects, verify:
   - `seen_objects == S.total_objects` (catches both under- and
     over-reporting);
   - `seen_bytes == S.total_bytes`;
   - `encountered_boundaries == S.stop_boundaries` (rejects dead or unreached
     boundaries).

   Only after all checks pass does the host persist its local shard-retention
   record, call `LocalStore::flush()`, and advertise durable retention of
   `ShardId` ([ADR 0003](./0003-storage-objects-and-application-entities.md),
   [ADR 0005](./0005-deterministic-simulated-network.md)).
4. **Status classification and fault attribution:**

| Condition encountered for shard `S` | Host status | Durable retention claimed? | Fault attribution |
| --- | --- | --- | --- |
| `ShardId` or fetched object fails raw-byte CID hash check | Rejected before parsing (`IntegrityMismatch`) | No | Serving **peer** (discard bytes; retry another peer) |
| Object in `S.stop_boundaries` absent locally | Complete (`WholeShard { boundaries }`) | Yes (once all `Owned(S)` pass and flush) | None — boundary objects belong to other shards |
| Any object in `Owned(S)` absent locally | `Incomplete { missing }` | No | Local availability gap (eligible for repair fetch) |
| Entry root CID has unsupported CID version or hash algorithm under active `FormatPolicy` | Rejected immediately (unverifiable entry root) | No (do not quarantine `ShardId` as malicious) | Host software/policy gap (cannot verify entry root) |
| Non-boundary child CID has unsupported CID version or hash algorithm under active `FormatPolicy` | `Incomplete` (unverifiable) | No | Host software/policy gap (cannot certify completeness) |
| Intact owned object has unfamiliar `envelope_version` | `UnknownChildren { at }` | No (never assume empty links) | Host software upgrade required |
| Owned object has unfamiliar `payload_codec` or entity schema | Complete (hosts ignore `payload_section`) | Yes | None — reader-only concern ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)) |
| Post-CID mismatch in `total_objects`, `total_bytes`, dead `stop_boundaries`, redundant `entry_roots`, or malformed object envelope | Hard rejection (descriptor invalid) | No; quarantine `ShardId` permanently | **Publisher / descriptor writer** (never blame honest serving peers) |

Separating peer-level byte corruption from post-CID descriptor faults ensures a
malicious publisher cannot craft a lying `ShardDescriptor` to trick honest
hosts into banning honest peers that faithfully relayed verified bytes
([ADR 0012](./0012-threat-model-and-privacy-goals.md)).

## Concrete walkthrough: two shards, a DAG diamond, and edit `R1 -> R2`

Consider a schema-agnostic 7-object Merkle DAG for edition `R1` (with zero
file, directory, or book assumptions; every payload may be encrypted under a
random per-object `ObjectKey` per
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md), while
only bare CIDs appear in visible `ObjectEnvelope::links`). Object `D` is a
shared DAG-diamond leaf reachable from both interior nodes `N1` and `N2`:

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

A partitioner covers `R1` with two shards — `S1` (replicated by **Host Oak**)
and `S2` (replicated by **Host Cedar**):

- **Shard `S1`:** `entry_roots = [R1]`, `stop_boundaries = [N2]`,
  `total_objects = 5`, `total_bytes = 5900` (`Owned(S1) = {R1, N1, L1, L2, D}`).
  Canonical bytes hash to `ShardId(S1)`.
- **Shard `S2`:** `entry_roots = [N2]`, `stop_boundaries = []`,
  `total_objects = 3`, `total_bytes = 4400` (`Owned(S2) = {N2, D, L3}`).
  Canonical bytes hash to `ShardId(S2)`. Notice `R1` does **not** appear
  anywhere in `S2`.

**Coverage closure (header-only):** `entry_roots` union is `{R1, N2}`, which
equals `{R1} union stop_boundaries` (`{R1} union {N2}`), and the shard-handoff
graph (`S1 -> S2` via `N2`) is acyclic with every shard reachable from `S1`.
Both shards own `D` independently (`5900 + 4400 = 10300 >= 9300` unique bytes);
a host holding only `S1` or only `S2` is completely self-sufficient, while a
host holding both stores `D` once (`9300` object bytes in `LocalStore`).

### 1. Blind host completeness verification without keys (Host Oak on `S1`)

1. **Admit descriptor:** Host Oak verifies `ShardId(S1)` over `S1`'s raw bytes,
   checks canonical ordering and disjointness (`{R1} intersect {N2} == empty`),
   and confirms its local budget has room for `5900` bytes plus metadata.
2. **Traverse visible links with progressive ceilings:**
   - Pop `R1` (not in `stop_boundaries`): fetch `500` B, verify raw CID hash,
     parse `ObjectEnvelope` (`links = [N1, N2]`), leave payload untouched.
     `seen_objects = 1`, `seen_bytes = 500`. Enqueue `N1` and `N2`. Only `N1`
     is non-boundary (`pending_owned = 1`); `1 + 1 = 2 <= 5`.
   - Pop `N1`: fetch `400` B, verify CID and envelope (`links = [D, L1, L2]`).
     `seen_objects = 2`, `seen_bytes = 900`. Antichain holds (`D, L1, L2` not
     in `{R1}`). Enqueue `D, L1, L2` (`pending_owned = 3`); `2 + 3 = 5 <= 5`.
     *(If a malicious descriptor had claimed `total_objects = 3`, Host Oak
     would abort right here — before fetching `D`, `L1`, or `L2` — and
     quarantine the bad `ShardId` without blaming the peer that served `R1` and
     `N1`.)*
   - Pop `N2`: **`N2` is in `stop_boundaries`.** Record `N2` in
     `encountered_boundaries` and stop without fetching `N2`. `N2` being absent
     from Host Oak's `LocalStore` is expected and valid.
   - Pop `D` (`1000` B), `L1` (`2000` B), and `L2` (`2000` B): verify each raw
     CID and empty link list. `seen_objects = 5`, `seen_bytes = 5900`.
3. **Audit and flush:** Queue is empty with zero missing, unverifiable, or
   unknown-envelope objects; `encountered_boundaries ({N2}) == stop_boundaries
   ({N2})`; `seen_objects == 5`; `seen_bytes == 5900`. Host Oak records
   `WholeShard { boundaries: [N2] }`, calls `LocalStore::flush()`, and reports
   durable retention of `ShardId(S1)` — without ever holding a decryption key.
   *(Had `L2` been unavailable, Oak would report `Incomplete { missing: [L2] }`;
   had `N1` carried an unfamiliar `envelope_version`, Oak would report
   `UnknownChildren { at: N1 }` and refuse to claim completeness.)*

### 2. Edit `R1 -> R2` touching one shard — untouched `S2` keeps its Shard CID

An authorized editor replaces leaf `L1` with `L1'` (`2100` B), writing only the
changed path up to new root `R2`:

- `L1'` (`2100` B, `links = []`)
- `N1'` (`400` B, `links = [D, L1', L2]` — reusing `D` and `L2`)
- `R2` (`500` B, `links = [N1', N2]` — reusing the entire `N2` subtree)

```text
Edition R2 (only S1 changes to S1'; S2 is byte-for-byte identical):

   [Shard S1': new ShardId]          [Shard S2: IDENTICAL ShardId!]
            R2 (500 B)
           /          \
     N1' (400 B)       +--- stop --->  N2 (400 B)
    /    |    \                       /     \
  L1'   L2     \                     /      L3
(2100B)(2000B)  +----> D (1000 B) <-+     (3000 B)
```

- **Shard `S1'`:** `entry_roots = [R2]`, `stop_boundaries = [N2]`,
  `total_objects = 5`, `total_bytes = 6000` -> new `ShardId(S1')`. Host Oak
  fetches only three new objects (`R2`, `N1'`, `L1'`), reusing `L2` and `D`
  already in its `LocalStore`. If Oak later retires `S1`, blind garbage
  collection deletes `R1`, `N1`, and `L1` while preserving `L2` and `D`.
- **Shard `S2`:** `entry_roots = [N2]`, `stop_boundaries = []`,
  `total_objects = 3`, `total_bytes = 4400` -> **identical canonical bytes and
  identical `ShardId(S2)`!** Host Cedar performs zero re-sharding, zero
  re-transfer, and zero placement churn. Under
  [ADR 0008](./0008-scorecard-for-evaluating-changes.md),
  `shards_changed_per_edit = |{S1', S2} \ {S1, S2}| = 1`.

### 3. Verifying leaf `L3` from citation `R1` across shard boundaries

A reader holding trusted citation `R1` (plus `K_R1` unlocked offline from `E1`
if the edition is encrypted) wants to read and verify leaf `L3` without
downloading the whole DAG and without trusting either host:

1. **Fetch and verify `R1` from Host Oak (`S1`):** Recompute `R1`'s CID over
   the exact raw bytes received, check `ObjectEnvelope` (`links = [N1, N2]`),
   decode `R1` through
   [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)'s six-step
   pipeline (decrypting with `K_R1` if private), extract the `ObjectRef` for
   `N2` (including `K_N2` if encrypted), and verify `N2` is in `links(R1)`.
2. **Cross the boundary `S1 -> S2` at `N2`:** Host Oak does not hold `N2` (it
   stopped at `N2`). Using the edition's shard index and provider discovery
   (Step 2), the reader locates Host Cedar as a holder of `ShardId(S2)` (whose
   `entry_roots` contains `N2`). `S2` never duplicated `R1`.
3. **Fetch and verify `N2` and `L3` from Host Cedar (`S2`):** Fetch `N2`, check
   `hash(raw_bytes(N2)) == N2`, validate `links = [D, L3]`, decode `N2` (with
   `K_N2`), extract the `ObjectRef` for `L3` (with `K_L3`), and confirm `L3` is
   in `links(N2)`. Then fetch `L3`, check `hash(raw_bytes(L3)) == L3`, validate
   `links = []`, and decode `L3` (with `K_L3`).

The reader downloads only three objects (`R1`, `N2`, `L3`) across two blind
hosts and holds an unbroken cryptographic proof from citation `R1` to `L3`
(and can likewise verify shared leaf `D` via either `R1 -> N1 -> D` from Oak
alone or `R1 -> N2 -> D` across Oak and Cedar).

## Clean boundary with downstream Step 2 decisions

This record settles only the **structural shard contract and invariants**. All
algorithms, target sizes, query hints, indexes, discovery/placement policies,
and wire transfer protocols remain separate Step 2 ADRs — evaluated with paired
seeds across direct and Tor profiles under
[ADR 0008](./0008-scorecard-for-evaluating-changes.md) rather than locked in
here without measurements (note that backlog topic numbers below are
independent of future ADR numbers):

| Step 2 topic | Separate decision owns | Interface fixed by this ADR |
| --- | --- | --- |
| **Partitioning algorithms and shard sizes** (topic `012`) | Tree-size vs. content-defined cut heuristics, target/min/max shard byte sizes, and thresholds for splitting large DAG diamonds into dedicated shards. | Any partitioner outputs a valid covering set of `ShardDescriptor`s satisfying boundary-handoff closure and omitting `edition_root_cid`. |
| **Probabilistic membership query hints** (topic `013`) | Optional Bloom filters or compact routing filters helping readers locate which shard likely holds a target `Cid`, plus false-positive sizing and refresh rules. | Query hints live strictly outside `ShardDescriptor`'s boundary definition and never alter `Owned(S)` or host completeness. |
| **Edition shard indexes and shard prefix trees** (topic `014`) | How an edition root `R1` maps to its covering set of `ShardId`s (for example, Merkle shard prefix trees), incremental index updates across `R1 -> R2`, and index wire formats. | Index leaves reference bare `ShardId`s (`Cid`s of immutable `ShardDescriptor`s) with zero decryption keys. |
| **Placement, commitments, and repair** (topics `015`, `016`) | Target replication factors (`k_target`), replica-independence and Sybil resistance, root/spine shard replication priority, proof-of-storage challenges, and churn-triggered repair loops. | Placement and repair operate over bare `ShardId`s, respect pre-fetch `total_bytes` admission, and count a copy durable only after verified completeness and `LocalStore::flush()`. |
| **Provider discovery** (topic `020`) | How hosts announce held `ShardId`s and how readers find holders under Public Commons vs. Private Community pool isolation ([ADR 0012](./0012-threat-model-and-privacy-goals.md)). | Announcements carry bare `ShardId`s (never `ObjectKey`s or pin-vs.-donated flags). |
| **Chunked shard transfer** (topic `036`) | Streaming wire framing over `PeerTransport::open_stream` ([ADR 0006](./0006-transport-independent-service-interfaces.md)), object order, resume cursors, already-held deduplication, and per-peer stream caps. | Receivers verify every object's raw CID before storing, apply progressive `(total_objects, total_bytes)` ceilings during streaming, and audit exact completeness before flushing. |

**Workspace placement guidance ([ADR 0007](./0007-workspace-layout-and-dependency-rules.md)):**
When Step 2 implementation begins, publish the canonical byte-level
`ShardDescriptor` specification, normative descriptor bounds, draft version IDs
(`0x80..=0xFE`), and valid/malformed test vectors under `spec/formats/`
([ADR 0004](./0004-implementation-language-and-stored-formats.md)). Keep pure
bare-`Cid` `ShardDescriptor` types and canonical wire parsing in the `#![no_std]`
format contract (`collective-object`), multi-root blind link-graph completeness
and exact descriptor-claim verification in `collective-storage`, and in-flight
fetch enforcement, `ShardId` quarantine, and shard-aware garbage collection in
`collective-host`.

## Alternatives considered

| Alternative | Why it looked appealing | Why it was rejected |
| --- | --- | --- |
| **Whole-edition replication** | Zero sharding complexity, no shard indexes, single-peer reads. | Excludes every host smaller than the dataset (violating [ADR 0001](./0001-decentralized-local-first-storage.md)) and makes 50 TB archives impossible on 500 GB branches. |
| **Individual-object replication** | Finest possible deduplication; zero boundary definitions. | Explodes discovery, announcement, placement, and proof-of-storage metadata across hundreds of millions of objects and scatters DAG paths across peers, hurting Hosting Cost, Opening Speed, and Tor fairness. |
| **Explicit exhaustive CID list per shard** (`objects: Vec<Cid>`) | Trivial membership check without link traversal. | Bloat scales linearly with object count (hundreds of KB to MB per descriptor for large shards), exceeding bounded descriptor caps, inflating shard indexes and gossip, and duplicating links already stored in `ObjectEnvelope` ([ADR 0003](./0003-storage-objects-and-application-entities.md)). |
| **Bloom-filter-defined traversal boundaries** | Fixed small byte footprint regardless of shard boundary shape. | False positives cause nondeterministic boundary bleed into adjacent multi-gigabyte subtrees, breaking exact completeness, capacity budgeting, and adversarial size verification. Belongs strictly in a separate query-hint layer (topic `013`). |
| **Embedding `edition_root_cid` or ancestor paths in `ShardDescriptor`** | Lets one shard self-identify its edition or prove its path from `R1`. | Forces every shard CID in the archive to change on every edit `R1 -> R2`, destroying cross-edition reuse and spiking `shards_changed_per_edit` ([ADR 0008](./0008-scorecard-for-evaluating-changes.md)). |
| **Embedding shard boundaries inside edition objects (`R1`, `B1`)** | No external descriptor record needed. | Violates [ADR 0002](./0002-immutable-content-addressed-merkle-dags.md) and [ADR 0003](./0003-storage-objects-and-application-entities.md): re-sharding alters edition citations and prevents different hosts or communities from sharding the same edition differently. |
| **Strict disjoint partitioning (forbidding DAG-diamond overlap)** | Eliminates cross-shard object duplication across hosts. | Either forces a host holding `S2` to depend on another host holding `S1` (breaking standalone shard completeness and repair) or fragments every tiny shared leaf into its own micro-shard. Controlled overlap with optional partitioner splitting gets the best of both worlds. |

## Costs, limitations, and compatibility consequences

- **Bounded descriptor size constrains cut shapes.** Because `entry_roots` and
  `stop_boundaries` enforce normative count caps, partitioners (topic `012`)
  must choose contiguous subgraph cuts over balanced Merkle DAGs
  ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)) rather than
  cherry-picking thousands of scattered leaves into one shard.
- **Controlled network-wide duplication on unsplit DAG diamonds.** Shared
  objects reachable from two shards held on *different* hosts are stored by
  both hosts (while deduplicated automatically in `LocalStore` on any single
  host retaining both shards). Partitioners balance this modest overhead
  against descriptor count by cutting large shared subtrees into dedicated
  shards.
- **External index and cross-shard hops.** Keeping `edition_root_cid` and
  ancestor paths out of `ShardDescriptor` means readers need an edition shard
  index (topic `014`) and provider discovery (topic `020`) to cross shard
  boundaries during verification, and root/spine shards carry heavier read
  traffic (mitigated by placement policy in topics `015`/`016` and
  opportunistic local caching).
- **Host-visible shard metadata.** Consistent with
  [ADR 0003](./0003-storage-objects-and-application-entities.md) and
  [ADR 0012](./0012-threat-model-and-privacy-goals.md), hosts participating in
  a collection see bare `entry_roots`, `stop_boundaries`, `total_objects`, and
  `total_bytes`. Private Community shard IDs and descriptors remain strictly
  confined to the collection's invited pool, and disk-scanner threats are
  mitigated by per-host `LocalStore` at-rest blinding and optional writer-side
  padding.
- **Envelope-version upgrade boundary.** Just as in
  [ADR 0003](./0003-storage-objects-and-application-entities.md) and
  [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md), new payload
  codecs and application schemas require zero host upgrades, whereas an
  unfamiliar `envelope_version` inside `Owned(S)` causes an older host to
  report `UnknownChildren` and withhold shard completeness until upgraded.
- **Bounded worst-case work on dishonest descriptors.** Rejecting a subtly
  lying `ShardDescriptor` (such as a deep linear chain whose final object
  exceeds `total_bytes`) can require fetching up to the pre-approved
  `total_bytes` / `total_objects` budget before aborting and permanently
  quarantining `ShardId`. Hosts bound this cost strictly via local per-shard
  caps and progressive ceilings.
- **Compatibility and migration.** Existing Stage 1 single-root completeness
  (`collective-storage`) and whole-DAG host operations remain valid as the
  degenerate single-shard case (`entry_roots = [R]`, `stop_boundaries = []`).
  When Stage 2 sharding activates in the simulator, switching
  `shards_changed_per_edit` from `objects_pre_sharding` to `ShardId`s triggers
  the planned mandatory scorecard re-baseline defined in
  [ADR 0008](./0008-scorecard-for-evaluating-changes.md).
