---
title: Commit history, edition chaining, and mutable collection heads
description: How Collective chains immutable schema-agnostic editions into commit history and advances living collection heads without a central server or unbounded history retention.
author: Collective contributors
ms.date: 2026-12-29
ms.topic: reference
keywords:
  - adr
  - versioning
  - commits
  - history
  - mutable-heads
  - anti-rollback
  - equivocation
  - garbage-collection
estimated_reading_time: 24
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - Networking
---

## Decision summary

Status: Accepted; amends
[ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md);
amended 2026-12-26 by [ADR 0016](./0016-application-entity-schemas.md);
amended 2026-12-29 by [ADR 0033](./0033-public-releases-and-local-history.md)

Record immutable edition lineage in a **separate, schema-agnostic `Commit`
Merkle directed acyclic graph (DAG)** whose visible links cover only the data
edition root — never historical parents — and advance living collections using
**self-certifying, two-tier signed mutable head records** with local
anti-rollback, soft freshness warnings, and cryptographic equivocation defense:

1. **Separate parallel `Commit` Merkle DAG over arbitrary data DAGs.** Each
   committed edition is an ordinary immutable stored object (`Commit`,
   [ADR 0002](./0002-immutable-content-addressed-merkle-dags.md),
   [ADR 0003](./0003-storage-objects-and-application-entities.md)) carrying a
   tagged `data_root: ObjectRef` pointing to the data DAG root (`R1`, `R2`),
   `parents: Vec<CommitParentRef>` (`0..=max_commit_parents` distinct parent
   commit references supporting genesis, linear chains, and future multi-parent
   merges without breaking format changes), an optional advisory `committed_at`
   timestamp, a bounded UTF-8 `message`, and optional `author` attribution.
   Keeping `Commit` outside the data DAG keeps data root **content identifiers
   (CIDs)** independent of commit metadata and 100% agnostic to application
   schemas (books, filesystems, tables, or opaque blobs).
2. **Keep `parents` strictly out of host-visible `links`, with an optional
   separate `HistoryIndex` for blind archival hosts.**
   - Every `Commit` object's host-visible `ObjectEnvelope.links`
     ([ADR 0003](./0003-storage-objects-and-application-entities.md)) contains
     **strictly `[data_root.cid()]`** — never parent commits. Pinning the
     latest edition (`C2` or `E2 -> C2`) therefore requires retaining only
     `C2 -> R2`; space-constrained hosts and eager-revocation publishers can
     unpin and garbage-collect retired `C1`/`R1` objects without making `C2`
     incomplete or breaking shared children (`L_q`, `N_a`).
   - Inside the opaque `Commit` payload, each parent reference is tagged as
     either `CommitParentRef::Bare { cid }` (cryptographic ancestry only, zero
     key bytes — mandatory on unencrypted commits and on eager revocation) or,
     strictly inside *encrypted* commits, optional
     `CommitParentRef::Keyed { cid, key }` when a private community wants newly
     enrolled readers to inspect retained prior history without re-issuing old
     envelopes ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
   - Communities that want **blind archival hosts** (holding zero decryption
     keys) to bootstrap and replicate full history or a bounded rolling window
     of `N` editions may publish a separate, opt-in, unencrypted
     **`HistoryIndex`** object (`H_k`) referenced only via an optional field on
     `SignedHead`. Space-constrained hosts ignore `history_index` completely,
     and high-sensitivity or eager-revocation collections set
     `history_index = None`.
3. **Wrap private commits inside `AccessEnvelope` (`E_i -> C_i -> R_i`) and
   strictly separate four cryptographic key roles.**
   - Public plaintext living collections set `SignedHead.target_cid = Cid(C_i)`
     with `encryption = none` and `ObjectRef::Public`.
   - Private collections encrypt `C_i` under a fresh random per-commit
     `ObjectKey` (`K_Ci`, defaulting to `compression = none` per
     [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md))
     and wrap `(C_i, K_Ci)` in a recipient-anonymous `AccessEnvelope` (`E_i`,
     visible `links = [C_i, subgroups...]`), setting
     `SignedHead.target_cid = Cid(E_i)`. Untrusted hosts blindly replicate
     `E_i -> C_i -> R_i` while seeing **zero** commit messages, authors,
     timestamps, parent CIDs, keys, or reader identities. Membership-only
     rewrapping (`E_k -> E_k'`) advances `SignedHead.seq` without altering
     `C_k` or `R_k` **only when** every historical capability reachable from
     `C_k` (any `CommitParentRef::Keyed` ancestry) is authorized for the newly
     added reader(s); when withholding pre-join history and `C_k` carries a
     `Keyed` parent, the editor must either write a fresh encrypted commit
     `C_{k+1}` over the unchanged data root `R_k` with
     `parents = [CommitParentRef::Bare { cid: C_k }]` and a fresh `K_{C_{k+1}}`
     or reject enrollment until the access policy is reconciled.
   - Capability-encrypted public living collections
     ([ADR 0012](./0012-threat-model-and-privacy-goals.md)) use the exact same
     `E_i -> C_i -> R_i` chain, wrapping `(C_i, K_Ci)` to an open reader public
     key distributed inside the collection's `*.collective-bundle` so
     `SignedHead` never carries raw `ObjectKey` bytes on the wire.
   - Collective never reuses keys across four distinct roles: (a) network
     transport identities (`PeerId`, `CollectionPeerId`, `.onion`), (b) read
     decryption/wrapping keys (`ObjectKey`, reader keys), (c) collection
     governance and day-to-day head-publishing keys, and (d) optional
     in-payload commit author signing keys.
4. **Identify living collections by self-certifying `CollectionId` with
   two-tier governance (`PolicyRecord` + `PolicyEndorsement` -> `SignedHead`)
   and local petnames.**
   - A living collection's permanent identifier **`CollectionId`** is the
     self-describing cryptographic hash of its immutable `GenesisPolicy`
     (`policy_seq = 0`), mapped locally to human-friendly petnames
     (`county-archive`) in `LocalStore` metadata without DNS or central
     registries.
   - **Tier 1 (immutable `PolicyRecord` + detached `PolicyEndorsement`,
     strictly `+1` monotonic `policy_seq`):** `PolicyRecord` is a small,
     canonical, **signature-free** immutable object (`encryption = none`,
     `compression = none`, sorted distinct key lists) declaring a `t`-of-`n`
     **governance quorum** (`governance_keys`) authorized to rotate
     compromised keys and prevent single-key loss from stranding an archive,
     delegated day-to-day **publisher keys** (`publisher_threshold`,
     `publisher_keys`), and an **epoch-local** `min_head_seq` floor (`>= 1`,
     default `1`). Each `PolicyRecord(k)` authenticates the format of
     `PolicyRecord(k + 1)` in `next_policy_format`. This **`PolicyFormatSpec`**
     encodes five one-byte identifiers `(cid_version, hash_algorithm,
     envelope_version, payload_codec_version, serialization_codec)` followed
     by the full schema prefix `(namespace_uuid, entity_type, policy_version)`,
     even for a future codec. `policy_version` is a positive variable-length
     unsigned integer (`uvarint`). At genesis, `genesis_cid_format` pins
     only `(cid_version, hash_algorithm)` for the first policy's CID. Its
     hash algorithm must match `CollectionId.hash_algorithm`. With the format
     fixed and signatures detached, the governance decision uniquely determines
     **`policy_cid = Cid(PolicyRecord)`** regardless of the signature
     subset (`A+B` vs. `A+C`) or host-local
     [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)
     writer defaults. Hash or format changes take two authenticated
     governance epochs: one to schedule the change and the next to use it. For
     `policy_seq > 0`, governance signatures travel in a detached
     **`PolicyEndorsement`** certificate in `collection.policies` metadata and
     peer wire messages signing `(collection_id, policy_seq, policy_cid)`.
     Enforcing `new.policy_seq == prev.policy_seq + 1` along `prev_policy_cid`
     prevents any key from jumping `policy_seq` to `u64::MAX`.
   - **Tier 2 (`SignedHead`, epoch-local `seq >= policy.min_head_seq >= 1`):**
     A small, bounded, self-verifying mutable record outside the immutable DAG
     binding `(collection_id, policy_seq, policy_cid, seq, target_cid,
     prev_head_hash, history_index, issued_at, valid_until)` under authorized
     publisher signatures. Heads are ordered lexicographically by
     **`(policy_seq, seq)`**, and `SignedHead` carries strictly bare `Cid`s —
     never `ObjectKey` bytes.
   - Add a keyless **living collection link**
     (`collective://collection/<CollectionId>?...`) and optional living
     `CollectionId` + open-reader key fields in `*.collective-bundle`,
     amending [ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md)
     so users distinguish frozen historical citations (`C1`/`R1`) from living
     collections (`C1 -> C2`).
5. **Defend against rollback, freeze, governance forks, equivocation, and
   sequence-exhaustion DoS without breaking offline archival survivability.**
   - **Policy-chain continuity and governance-fork defense:** Hosts durably
     persist `(accepted_policy_seq, accepted_policy_cid)` alongside the
     verified immutable `PolicyRecord` chain and accumulated
     `PolicyEndorsement`s back to `GenesisPolicy` (never only a numeric
     `policy_seq` floor). A well-formed but unfamiliar schedule does not
     invalidate the current epoch. Check support for the entire pin before
     inspecting a successor or its certificate. An unsupported identifier
     (`UnsupportedFormat`) or unknown scheduled or genesis schema
     (`UnsupportedSchema`) is a `PolicyGap`. Reject violations of a supported
     format or schema pin as `Protocol` errors before comparing branches
     for a fork. Every incoming policy chain must pass through the canonical
     `accepted_policy_cid` at `accepted_policy_seq`. Equivalent
     `PolicyEndorsement`s for the same `policy_cid` never freeze the
     collection; instead, hosts **retain (union) newly verified governance
     signatures** onto that `policy_cid` and check them against any competing
     candidate at the same `policy_seq`. Two genuinely distinct canonical
     authorized `PolicyRecord` bodies (`policy_cid_a != policy_cid_b`) at the
     same `policy_seq = d` from shared parent `P_{d-1}` immediately
     **hard-freeze all automatic policy and head advancement**, persisting
     either a `PolicyEquivocationProof` (overlapping accumulated governance
     signers, guaranteed when `2 * governance_threshold >
     governance_keys.len()`) or a `GovernanceForkConflict` (pairwise-disjoint
     authorized governance quorums, including default `1-of-2`), keeping
     `active_readable_head` readable until an operator performs trusted
     out-of-band recovery (explicit branch pinning or migration to a new
     `CollectionId`).
   - **Anti-rollback, exact validation order, and sequence-exhaustion
     recovery:** Hosts durably persist the highest verified head position
     `local_head_pos = (head_policy_seq, head_seq)` alongside
     `(accepted_policy_seq, accepted_policy_cid)`. After verifying the
     `PolicyRecord` and `PolicyEndorsement` chain (confirming
     `head.policy_seq >= local.accepted_policy_seq`, matching canonical
     `accepted_policy_cid`, and `head.seq >= policy.min_head_seq >= 1`) and
     publisher signatures, hosts evaluate `(head.policy_seq, head.seq)` in
     strict order:
     1. **Strictly lower** than `local_head_pos`: hard-reject as
        `HeadRejection::Rollback`.
     2. **Equal** to `local_head_pos`: for a matching canonical head body,
        keep head advancement **idempotent** while **retaining any newly
        verified publisher signatures** and comparing them against every other
        stored candidate body at `local_head_pos` (escalating immediately to
        `EquivocationProof` on any overlap, independent of delivery order);
        route any **distinct** valid canonical body to conflict classification
        against the accumulated verified signer sets of all stored candidates.
     3. **Strictly higher** than `local_head_pos`: advance
        `latest_verified_head` unless frozen by an unresolved governance
        conflict or same-epoch publisher equivocation.
     Because `SignedHead.seq` is epoch-local under `(policy_seq, seq)`, even a
     compromised publisher signing at `(k, u64::MAX)` can never strand
     recovery: stewards endorse `PolicyRecord(k + 1, min_head_seq = 1)`
     revoking the compromised key and a replacement publisher signs
     `SignedHead(k + 1, 1)`, strictly superseding `(k, u64::MAX)` while
     rejecting every head from `policy_seq <= k`.
   - **Soft freshness windows (freeze detection without bricking archives):**
     Optional `valid_until` timestamps surface an unmistakable `STALE HEAD
     WARNING` once past due (detecting freeze attacks on active collections,
     refreshed via tiny heartbeat heads), while **never** invalidating
     cryptographic verification or locking readers out if a publisher vanishes.
     Core cryptographic verification stays pure and clock-free; freshness
     checks accept an explicit injected timestamp
     ([ADR 0004](./0004-implementation-language-and-stored-formats.md),
     [ADR 0005](./0005-deterministic-simulated-network.md)).
   - **Same-key equivocation vs. disjoint-quorum concurrent conflicts:** When
     validly signed heads at the same `(policy_seq, seq)` carry distinct
     canonical bodies, hosts compare their accumulated verified publisher
     signer sets:
     - If any pair overlaps (`S_a ∩ S_b != ∅`, always true when
       `2 * publisher_threshold > publisher_keys.len()`, e.g., `1-of-1` or
       `2-of-3`, or discovered when a duplicate body delivers a new verified
       signature), they form a self-proving `EquivocationProof` that freezes
       automatic advancement in that policy epoch, quarantines overlapping
       publisher key(s), alerts the user, and gossips within the collection's
       privacy scope until stewards endorse `PolicyRecord(policy_seq + 1)`.
     - If all stored candidates remain pairwise disjoint (`S_a ∩ S_b == ∅`,
       possible under any policy with `2 * publisher_threshold <=
       publisher_keys.len()`, including `1-of-N` and `2-of-4`), hosts record a
       `ConcurrentHeadConflict` preserving the complete verified candidate set
       `H = {h_1, ..., h_k}` (escalating immediately to `EquivocationProof` if
       any later head — distinct or duplicate body — introduces an overlapping
       signer), and on supersession retain every candidate's **complete
       verified canonical head body** (covering `target_cid`,
       `prev_head_hash`, `history_index`, `issued_at`, and `valid_until`)
       until auditing completes. Resolution operates over the **complete
       retained candidate set `H`**: reconciling head metadata alone when all
       candidates share one `target_cid`; reconciling **every** envelope
       roster and metadata variant when all candidates wrap one commit `C_1`
       (without duplicate parents or silent membership overwrites); and
       accounting for **every** distinct commit tip `C ∈ U` in ancestry (using
       bounded staged merges offline when distinct maximal tips exceed
       `max_commit_parents`) alongside reconciling **every** applicable roster
       and metadata variant, with authorized readers emitting a non-silent
       `CONFLICT RESOLUTION WARNING` whenever any candidate tip, envelope
       roster, or head metadata reconciliation is omitted or cannot be
       verified (including metadata-only and mixed envelope-and-metadata
       conflicts).
   - **Two-stage head state:** Hosts separate `latest_verified_head` (immediate
     rollback floor) from `active_readable_head` (advanced only after
     `target_cid` is fetched, CID-verified, and validated) so an unavailable or
     malformed advertised head never disrupts offline access to the prior
     edition.
6. **Preserve the offline-to-online lifecycle and ADR 0007 crate boundaries.**
   Local staged drafts, locally committed immutable editions (`C2`, saved
   offline without touching `SignedHead`), and online published living heads
   stay distinct ([ADR 0001](./0001-decentralized-local-first-storage.md),
   [ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md)). Pure
   commit, history-index, policy, head, and equivocation types live in
   `collective-object` (`#![no_std]` + `alloc`); mutable head/draft/pin
   namespaces and mark-and-sweep GC live in `collective-storage`; orchestration
   and peer head wire operations live in `collective-host`
   ([ADR 0007](./0007-workspace-layout-and-dependency-rules.md)). Stage 2
   simulation uses the isolated unstable draft identifier namespace
   (`0x80..=0xFE`,
   [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)) until
   frozen durable specs and cross-language test vectors land.

**Entity identity (amended by [ADR 0016](./0016-application-entity-schemas.md)).**
`Commit`, `HistoryIndex` and `PolicyRecord` each carry a namespace UUID,
a local type name and a schema version like any other stored entity. The
simulation draft uses [namespaced serialization `0x82`](../../spec/formats/draft-entity-v0.md).
Serialization `0x81`, its one-byte type and version tags and the six-byte
policy pin are retired. Detached endorsements and heads are not stored
entities. This record assigns no durable identifiers.

**Scope and exceptions.** This record governs immutable commit objects,
edition chaining, visible-link vs. parent-mention garbage-collection rules,
optional blind history indexes, `AccessEnvelope` composition, self-certifying
mutable collection heads, governance key rotation, and anti-rollback /
equivocation semantics across Collective's storage, filesystem, versioning, and
networking subsystems. Working-tree draft storage formats inside local CLI or
mount overlays remain implementation details outside immutable editions.
Concrete multi-writer branch/merge and conflict-resolution algorithms
("Branches, merges, and concurrent updates"), concrete production cryptographic
signature and threshold-signature schemes (Step 3), concrete peer discovery and
DHT/gossip head-distribution transport protocols (Step 2), and frozen durable
byte-level wire encodings and cross-language test vectors under `spec/formats/`
([ADR 0004](./0004-implementation-language-and-stored-formats.md)) are separate
decisions that must satisfy the invariants set here. No runtime implementation
changes are added by this record.

*For selected public releases from a working folder, ADR 0033 applies
the pending-tip and ancestry checks to a separate public commit chain.
The future signed head binds the publication number separately from its
sequence. Do not publish the folder's local commit directly.*

*(Amendment note:
[ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md) — as amended
by [ADR 0012](./0012-threat-model-and-privacy-goals.md) — defined four
shareable artifacts targeting frozen object CIDs (`collective://public/<CID>`,
`collective://envelope/<CID>`, passphrase-protected `*.collective-grant` files,
and `*.collective-bundle` files). To let newcomers join a **living collection**
that follows signed mutable heads (`C1 -> C2`) via a single zero-secret
artifact without breaking frozen historical citations, this record amends
ADR 0011 additively to define a keyless **living collection link**
(`collective://collection/<CollectionId>?name=...&peer=...[&net=tor][&min_head=<policy_seq>:<seq>]`)
and to allow `*.collective-bundle` files for capability-encrypted public living
collections to carry `(CollectionId, open_reader_keypair, initial_head_hint,
net=tor, peer/bridge hints)` while preserving zero `ObjectKey` bytes in CLI
`argv` and structural `net=tor` enforcement. All existing frozen citation
artifacts and Stage 4 secret-hygiene rules remain unchanged, and
`collective verify` now explicitly distinguishes frozen citations from fresh,
stale, conflicted, or equivocated living heads.)*

## Problem and constraints

Collective's core platform stores immutable, content-addressed **Merkle
directed acyclic graphs (DAGs)** where every stored object is named by the
cryptographic hash — its **content identifier (CID)** — of its exact raw bytes
([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)). That gives
researchers verifiable historical citations (`R1`), because anyone holding the
bytes along a path from `R1` can prove offline that not a single bit changed.

Immutable snapshots alone, however, do not tell a community **how editions
relate over time** or **how a living collection moves forward** from `R1` to
`R2` to `R3` without a central server. Prior decentralized storage prototypes
frequently sketch a parallel commit tree (each commit holding a root pointer,
parent list, timestamp, author, and message) paired with a local mutable
pointer, only to run into four severe flaws once real constraints apply:

1. **Unbounded history retention and broken revocation from visible parent
   links.** Under
   [ADR 0003](./0003-storage-objects-and-application-entities.md), a host
   treats every entry in an object's visible `links` as a **required child**
   without which the object is incomplete. Putting parent commit CIDs in
   visible `links` forces every volunteer branch pinning `C2` to retain `C1`,
   `R1`, and every historical edition back to genesis forever — blowing past
   bounded storage budgets (`500 GB` branches in a `50 TB` archive,
   [ADR 0001](./0001-decentralized-local-first-storage.md)), breaking Stage 2
   edition-retirement garbage collection
   ([ADR 0008](./0008-scorecard-for-evaluating-changes.md)), and making eager
   revocation ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md))
   impossible because deleting `R1` renders `C2` incomplete.
2. **Metadata and key leakage in private commits.** Leaving commit messages,
   author identities, timestamps, or parent graphs unencrypted exposes private
   editorial activity to untrusted storage hosts and passive observers
   ([ADR 0012](./0012-threat-model-and-privacy-goals.md)). Conversely, stuffing
   encrypted keys into bare host-facing commit references violates
   [ADR 0003](./0003-storage-objects-and-application-entities.md) and
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
   strict bare-`Cid` host boundary.
3. **Hostile-peer rollback, freeze, and equivocation attacks on mutable
   names.** Without a central coordinator, a hostile peer can try a
   **rollback attack** (serving an older legitimately signed head `seq = 1` to
   hide a correction or revocation in `seq = 2`), a **freeze attack**
   (withholding all updates past `seq = 2`), or — if a publisher key is
   compromised — an **equivocation (split-view) attack** (signing two
   conflicting heads `C2a` and `C2b` at `seq = 2` so two branches silently see
   different realities). Yet naively adding hard short-lived expiry dates would
   brick an archive the moment its founding publisher goes offline.
4. **Lock-in to single writers, single keys, or one data schema.** Hardcoding
   a single parent pointer blocks future concurrent branches and merges;
   binding a collection permanently to one online private key strands a
   community archive if that device fails; and embedding commit metadata inside
   a directory or book root couples versioning to application schemas.

Collective must solve all four constraints simultaneously while staying 100%
schema-agnostic, local-first, offline-capable, and deterministic inside the
single-threaded simulator
([ADR 0004](./0004-implementation-language-and-stored-formats.md),
[ADR 0005](./0005-deterministic-simulated-network.md)).

## Immutable Commit Merkle DAG and schema-agnostic design

### Separate parallel Commit DAG versus data-DAG embedding

We evaluated keeping immutable `Commit` objects in a separate parallel Merkle
DAG pointing to `data_root` (like Git's commit-to-tree split) versus embedding
commit headers directly inside the data DAG's root object (`R1`):

| Criterion | Separate parallel `Commit` DAG (chosen) | Embed commit fields inside data root `R1` |
| --- | --- | --- |
| **Schema-agnosticism** ([ADR 0003](./0003-storage-objects-and-application-entities.md)) | **100% independent:** works identically over books, filesystems, tables, tile pyramids, or raw blobs | Every data-root schema must repeat commit headers, parent lists, and author signatures |
| **Content-only data CID stability** | Same data DAG always yields the same `R1` CID regardless of commit message, timestamp, or lineage | Editing a commit message or re-committing the same data rewrites `R1` |
| **Subtree delegation & content reuse** | Delegating `B1` or citing `R1` never drags commit history, authors, or parent references along | Data root carries commit metadata wherever `R1` is reused or delegated |
| **Encryption & metadata privacy** | Private `Commit` encrypts metadata under `K_Ci` even if referencing a public `ObjectRef::Public` data DAG | Forces encrypting the entire data root just to hide commit metadata |
| **Extra object per edition** | Adds **1 small object** (`C_i`, typically a few hundred bytes) per commit | Zero extra root object |

Paying one tiny `Commit` object per edition (negligible beside multi-megabyte
or multi-terabyte data DAGs) completely decouples versioning from application
data schemas and keeps pure content citations (`R1`) and committed-edition
citations (`C1`) cleanly distinct.

### Logical `Commit` object structure

A `Commit` is an ordinary content-addressed stored object conforming to
[ADR 0003](./0003-storage-objects-and-application-entities.md) and
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md):

```text
Stored Commit object C_i (CID = H(raw_object_bytes))
├── ObjectEnvelope (host-visible, unencrypted)
│   ├── envelope_version
│   └── links: [data_root.cid()]          // STRICTLY 1 link; NEVER parents!
└── Opaque payload section (host-ignored; AEAD-encrypted when private)
    ├── payload_codec: (serialization, compression, encryption)
    │     // Encrypted commits default to compression = none (ADR 0010)
    └── Commit entity payload (AEAD-bound to envelope + links + codec)
        ├── namespace_uuid
        ├── entity_type: commit
        ├── schema_version: 1
        ├── data_root: ObjectRef          // Public { cid } | Keyed { cid, key }
        ├── parents: Vec<CommitParentRef> // 0..=max_commit_parents, distinct
        │     // CommitParentRef::Bare  { cid }
        │     // CommitParentRef::Keyed { cid, key }  (encrypted commits ONLY)
        ├── committed_at: Option<u64>     // Advisory UTC time; no host clock
        ├── message: String               // Bounded UTF-8 summary (may be "")
        └── author: Option<CommitAuthor>  // None | AdvisoryLabel(String)
                                          //   | Signed { public_key, sig }
```

### Normative `Commit` invariants and validation rules

1. **Exact visible-link invariant (`links == [data_root.cid()]`):** A valid
   `Commit` has **exactly one** host-visible link, equal to
   `commit.data_root.cid()`. Parent commits **never** appear in `links`. During
   Step 6 of [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)'s
   decoding pipeline, readers report any missing or extra link as a writer
   link mismatch ([ADR 0003](./0003-storage-objects-and-application-entities.md)).
2. **Multi-parent readiness (`0..=max_commit_parents`, with
   `max_commit_parents >= 2`):** `parents` is a bounded list of distinct
   parent commit CIDs preserving writer order (so future multi-writer merges
   and bounded staged conflict merges can adopt first-parent mainline
   semantics without changing the commit format). Duplicate parent CIDs in one
   commit are rejected as malformed. Readers walking history track visited
   CIDs in a `BTreeSet<Cid>` so synthetic or malformed graphs terminate
   cleanly.
3. **Hard key-in-plaintext rejection:** If `Commit`'s `payload_codec` declares
   `encryption = none`, **neither** `data_root` nor any `parents` entry may be
   `Keyed` — readers and writers hard-reject any unencrypted commit carrying
   `ObjectKey` bytes, upholding
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)
   and [ADR 0012](./0012-threat-model-and-privacy-goals.md)'s zero-key-leak
   invariant (`wire_key_or_pin_leak_count == 0`).
4. **Hard confidentiality-downgrade rejection:** Following a `Keyed` `data_root`
   or `CommitParentRef::Keyed` to a target object whose `payload_codec`
   declares `encryption = none` is hard-rejected
   ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md),
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
5. **Alignment of `CommitParentRef::Keyed` with ADR 0003 and ADR 0010:**
   [ADR 0003](./0003-storage-objects-and-application-entities.md) forbids
   keyed capabilities on *cross-subtree content mentions* (such as book `B1`
   mentioning restricted atlas `A`, where delegating `B1` must never leak `A`)
   while separately requiring optional historical references to stay outside
   visible `links`. Matching
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
   design for encrypted history entities, an *encrypted* `Commit` (`C2`) may
   record a parent as:
   - `CommitParentRef::Bare { cid: C1 }` (default for public commits, mandatory
     when withholding pre-join history from newly added readers, and mandatory
     under eager revocation so `C2` carries zero retired keys), or
   - `CommitParentRef::Keyed { cid: C1, key: K_C1 }` (explicit opt-in inside
     encrypted `C2` only, letting newly enrolled authorized readers at `E2`
     inspect retained prior history `C1` without re-wrapping `E1` into `E1'`).
   Because subtree delegation (`E_B1` -> `B1`) targets the data DAG and never
   wraps `C2`, optional `CommitParentRef::Keyed` never leaks sibling subtrees,
   and because `C1` stays strictly out of `C2`'s visible `links`, hosts remain
   completely free to retire `C1` and `R1`. Note, however, that once an
   immutable commit `C_k` carries a `CommitParentRef::Keyed` parent, merely
   rewrapping `C_k` in a new `AccessEnvelope` grants any newly added reader
   every transitively reachable keyed ancestor; withholding pre-join history
   from a later enrollee therefore requires writing a fresh commit over the
   unchanged data root with `Bare` parents (see
   [Membership updates and forward revocation across commits](#membership-updates-and-forward-revocation-across-commits)).
6. **Optional, strictly advisory `committed_at`:** `committed_at` is an
   optional UTC timestamp used solely for human display. Core host logic,
   anti-rollback checks, and deterministic simulation
   ([ADR 0004](./0004-implementation-language-and-stored-formats.md),
   [ADR 0005](./0005-deterministic-simulated-network.md)) never read wall-clock
   time and never rely on `committed_at` for ordering or security. Privacy-
   sensitive authors may omit (`None`) or coarsen `committed_at` to avoid
   timezone or activity-schedule fingerprinting
   ([ADR 0012](./0012-threat-model-and-privacy-goals.md)).
7. **Self-contained optional author signature:** When `author` is `Signed`,
   `signature` signs a canonical domain-separated transcript covering
   `(namespace_uuid, entity_type, schema_version, data_root, parents,
   committed_at, message, author.public_key)` — binding every field of the
   commit payload so an authenticated author assertion remains verifiable
   offline even if the commit is cited outside any living collection head.

## Parent pointers, visible links, garbage collection, and history retention

Keeping `parents` out of `Commit`'s visible `links` solves bounded storage and
eager revocation immediately, but raises a genuine operational question: **how
does a blind archival host (holding zero decryption keys) replicate commit
history or a shallow rolling window of `N` editions if `parents` live inside
encrypted `Commit` payloads?**

We compared three approaches:

| Criterion | Put `parents` in `Commit.links` | Payload-only `parents` alone | Payload-only `parents` + optional separate `HistoryIndex` (chosen) |
| --- | --- | --- | --- |
| **Bounded storage & clean retirement of `C1`/`R1`** | **Fails:** pinning `C2` forces retaining all history forever | **Passes:** `C2.links == [R2]` | **Passes:** normal hosts pin only `C2`/`E2` and ignore `HistoryIndex` |
| **Eager revocation (`R1`, `A` deleted)** | **Fails:** deleting `R1` breaks `evaluate_completeness(C2)` | **Passes:** `C2` stays `CompleteCopy` | **Passes:** omit `history_index` or emit updated `H_2` dropping `E1` |
| **Authorized reader walking `C2 -> C1` offline** | Works | Works (via `C2.parents` if `C1` retained locally) | Works (via `C2.parents`) |
| **New blind archival host bootstrapping last `N` or full history without read keys** | Works (at unbounded cost to all hosts) | **Fails for private collections:** blind host cannot read encrypted `C2.parents` | **Works opt-in:** archival host pins `SignedHead.history_index` (`H_k`) blindly |
| **History-topology privacy on private collections** | Leaks full commit DAG to every host | **Zero host leakage** | **Zero host leakage by default** (`history_index = None`); opt-in trade-off only when archival mirroring is enabled |

### How garbage collection works without special-casing commits

Because `C2`'s visible `links` are strictly `[R2]` (and `E2`'s visible `links`
are `[C2]` plus any optional subgroup envelopes):

1. A host retains editions by maintaining a set of **pinned root CIDs** in
   `LocalStore` (for example, pinning `C2` or `E2` alongside the active
   `policy_cid` of each subscribed living collection, plus any user-pinned
   historical citations or subtree pins).
2. To reclaim retired editions (`C1`/`R1`), the host unpins the superseded root
   (`LocalStore::unpin_object(C1)` / `unpin_object(E1)`), never deleting while
   pinned (`pinned_eviction_count == 0`,
   [ADR 0008](./0008-scorecard-for-evaluating-changes.md)).
3. The host runs deterministic **mark-and-sweep garbage collection** over
   host-visible `ObjectEnvelope.links` starting from every remaining pinned
   root (using `collective-storage`'s `inspect_link_graph` /
   `evaluate_completeness`):
   - **Mark phase:** Traverse visible `links` from all pinned roots (respecting
     any local shard stop-sets). Every object reachable from `C2 -> R2`
     (including shared unchanged objects `L_q` and `N_a`) is marked live.
   - **Safety guard for unfamiliar envelopes:** If any pinned root reaches an
     object with an unfamiliar `envelope_version`
     (`CompletenessStatus::UnknownChildren`,
     [ADR 0003](./0003-storage-objects-and-application-entities.md),
     [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)), the host
     **aborts sweeping unpinned objects** rather than risking deleting children
     whose links it could not parse.
   - **Sweep phase:** Delete stored objects that are neither pinned nor marked
     live (and not held in an active non-evicted read cache reservation), then
     call `LocalStore::flush()`.
4. After flushing, `storage_gb_per_useful_gb` reflects only live retained
   editions, directly satisfying
   [ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s Stage 2 edition
   retirement and garbage-collection lag evaluation.

### Optional `HistoryIndex` for opt-in blind archival hosts

When a community wants blind preservation mirrors (such as a university archive
with no decryption keys) to catch up on past editions automatically, the
publisher may optionally write a separate immutable **`HistoryIndex`** object
(`H_k`) outside `C_k` and `E_k`, referenced solely by the optional
`SignedHead.history_index: Option<Cid>` field:

```text
Optional HistoryIndex object H_k (encryption = none; ordinary collective-object)
├── ObjectEnvelope (host-visible)
│   └── links: canonical_sort(entries ∪ prev_index)
└── Payload (encryption = none, bounded)
    ├── namespace_uuid
    ├── entity_type: history-index
    ├── schema_version: 1
    ├── entries: Vec<Cid>          // 1..=max_history_index_entries distinct
    │                              //   bare CIDs (C_i public; E_i private)
    └── prev_index: Option<Cid>    // None for rolling N-edition window;
                                   //   Some(H_prev) (not in entries) for chain
```

- **Zero coupling to snapshots or space-constrained hosts:** Neither `R_k`,
  `C_k`, nor `E_k` links to `H_k`. Normal hosts ignore `SignedHead.history_index`
  and never download or pin `H_k`.
- **Two archival retention policies with one tiny type:**
  - *Rolling window (`N` editions):* Publisher emits a flat `H_k` listing the
    most recent `N` edition targets (`[E_k, ..., E_{k-N+1}]`) with
    `prev_index = None`. Blind archival hosts pinning `H_k` automatically
    replicate the last `N` editions and garbage-collect edition `k - N`!
  - *Full archival log:* Publisher splits history into bounded pages
    ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)) where each
    page holds up to `M` edition targets and sets `prev_index = Some(H_prev)`,
    letting a newly joined blind archival host replicate the entire edition
    archive with zero keys.
- **Explicit privacy trade-off:** Publishing `H_k` exposes to blind hosts the
  set of archived `C_i`/`E_i` CIDs (still zero commit messages, authors,
  timestamps, plaintext, or keys). High-sensitivity private collections and
  collections practicing eager revocation therefore default to
  `history_index = None` (or emit a fresh `H_k` omitting retired `E1` so even
  blind archival hosts reclaim `E1`/`R1`/`A`). Even when `history_index = None`,
  an already-online blind host can optionally retain the last `N` verified
  `SignedHead.target_cid` values in its own local mutable retention ring buffer.

## Composition with AccessEnvelope, privacy, and authorship

### Composing `SignedHead`, `AccessEnvelope`, `Commit`, and data DAGs

Across all four collection postures from
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md),
[ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md), and
[ADR 0012](./0012-threat-model-and-privacy-goals.md), `AccessEnvelope`
requires **zero schema changes**: its `target_cid` simply points to `Cid(C_i)`
for committed encrypted editions, while remaining free to wrap a bare subtree
`B1` for scoped delegations or a bare data root `R1` for commitless DAGs.

| Collection posture | `SignedHead.target_cid` | `AccessEnvelope` (`E_i`) | `Commit` (`C_i`) | Data root (`R_i`) | Visible to untrusted hosts |
| --- | --- | --- | --- | --- | --- |
| **1. Public plaintext living collection** | Bare `Cid(C_i)` | None | `encryption = none`, `links = [R_i]`, `data_root = Public(R_i)`, `parents = [Bare(...)]` | `encryption = none`, `ObjectRef::Public` | Public head, commit metadata, and data DAG |
| **2. Private Community living collection** | Bare `Cid(E_i)` *(inside private pool only)* | `encryption = none`, `links = [C_i, subgroups...]`, anonymous slots wrapping `(C_i, K_Ci)` + encrypted roster | `encryption != none` (fresh `K_Ci`, default `compression = none`), `links = [R_i]`, `data_root = Keyed(R_i, K_Ri)` | `encryption != none`, `ObjectRef::Keyed` | Inside private pool: `SignedHead` -> `E_i` -> `C_i` -> `R_i` ciphertexts & links only. **Zero** commit messages, authors, timestamps, parent CIDs, keys, or reader IDs. Outsiders see **nothing** (`outsider_private_leak_count == 0`). |
| **3. Capability-encrypted public living collection** ([ADR 0012](./0012-threat-model-and-privacy-goals.md)) | Bare `Cid(E_i)` *(Public Commons, Tor-only)* | `encryption = none`, `links = [C_i]`, slot wrapping `(C_i, K_Ci)` to the `*.collective-bundle` open reader public key | `encryption != none` (fresh `K_Ci`, default `compression = none`), `links = [R_i]`, `data_root = Keyed(R_i, K_Ri)` | `encryption != none`, `ObjectRef::Keyed` | Blind ciphertext DAG `E_i -> C_i -> R_i`; **zero** plaintext, commit metadata, or raw `ObjectKey` bytes on wire or disk. Every bundle holder auto-unwraps `E_i -> C_i -> R_i` as heads advance. |
| **4. Frozen citation or subtree delegation** | None (no mutable head) | None (`R1`/`C1`) or scoped `E_B1` -> `[B1]` | Optional (`C1` cited directly, or bypassed for `R1`/`B1`) | Public or encrypted | Unchanged from [ADRs 0002](./0002-immutable-content-addressed-merkle-dags.md), [0010](./0010-read-access-control-key-distribution-and-revocation.md), [0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md) |

### Membership updates and forward revocation across commits

- **Membership-only updates (`E_k -> E_k'`) and history-withholding guard:**
  - *When rewrapping `E_k -> E_k'` is permitted:* Adding a new branch without
    editing content may write `E_k'` wrapping the existing `(C_k, K_{C_k})`
    and publish `SignedHead(policy_seq, seq + 1, target_cid = E_k')` **only
    when every historical capability reachable from `C_k` (i.e., `C_k.parents`
    and any transitively reachable `CommitParentRef::Keyed` ancestors) is
    authorized for the newly added reader(s)** — which holds trivially when
    `C_k.parents` is empty or strictly `CommitParentRef::Bare`, or when the
    collection's access policy intentionally grants new readers access to
    retained keyed history. Neither `C_k` nor `R_k` changes CID; existing
    branches unwrap `C_k`, see it is already held locally, and fetch zero data
    objects.
  - *When pre-join history must be withheld and `C_k` carries any
    `CommitParentRef::Keyed` parent:* Rewrapping `(C_k, K_{C_k})` alone **must
    not** be used, because changing `E_k` cannot remove keys embedded inside
    immutable `C_k`. Instead, the editor must either:
    1. Write a fresh encrypted `Commit` `C_{k+1}` under a new random
       `K_{C_{k+1}}` pointing to the **unchanged** data root
       `data_root = Keyed(R_k, K_{R_k})` with
       `parents = [CommitParentRef::Bare { cid: C_k }]` (withholding `K_{C_k}`
       and its keyed ancestry), wrap `(C_{k+1}, K_{C_{k+1}})` in `E_{k+1}`,
       and advance `SignedHead` — `R_k`'s CID stays unchanged so existing
       branches fetch only the tiny `E_{k+1}` and `C_{k+1}` and zero data
       objects; **or**
    2. Reject the enrollment request until the community's access policy is
       explicitly reconciled.
- **Lazy forward revocation with edit (`E1 -> E2`, `C1 -> C2`, `R1 -> R2`):**
  The publisher omits revoked volunteer `V` from `E2`, encrypts `P2`/`B2`/`R2`
  and `C2` under fresh random keys (`K_P2`, `K_B2`, `K_R2`, `K_C2`), reuses
  unchanged `ObjectRef::Keyed` entries (`Q`, `A`) in `B2`/`R2`, and advances
  `SignedHead` to `target_cid = E2`. `V` cannot decrypt `C2` (learning zero
  commit messages, authors, timestamps, or parent pointers) or any newly
  written data object.
- **Eager re-encryption and retirement:** To also cut `V` off from an unchanged
  sensitive subtree `N_a`, the publisher re-encrypts `N_a -> N_a'` under a
  fresh key in `R2`, records `C2.parents = [Bare(C1)]` (strictly zero `K_C1`
  carried into `C2`), sets `history_index = None` (or emits a rebuilt
  `HistoryIndex` omitting `E1`), and cooperating hosts unpin and sweep
  `E1`/`C1`/`R1`/`N_a`.

### Key-role separation and authorship privacy under ADR 0012

Collective enforces strict cryptographic separation across **four key roles**
— never reusing key material across roles:

| Key role | Purpose | Visible to hosts / observers? | Scope & privacy rule |
| --- | --- | --- | --- |
| **1. Network transport identity** (`PeerId`, `CollectionPeerId`, `.onion`) | Authenticate network host endpoints ([ADR 0006](./0006-transport-independent-service-interfaces.md), [ADR 0012](./0012-threat-model-and-privacy-goals.md)) | Yes (within transport / pool) | **Never** signs `PolicyEndorsement`, `SignedHead`, or `Commit`. |
| **2. Read access & object encryption** (`ObjectKey`, reader wrap keys) | Decrypt objects & unwrap `AccessEnvelope` slots ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)) | **Never** (slots are recipient-anonymous) | Never grants permission to publish a `SignedHead` (read-only members cannot hijack a living head). |
| **3. Collection governance & head publishing** (`governance_keys`, `publisher_keys`) | Authorize `PolicyRecord` rotations (`PolicyEndorsement`) and `SignedHead` advancement | Public keys visible to head verifiers (confined to private pool for Private Communities) | Strictly decoupled from `PeerId`/`.onion` keys ([ADR 0012](./0012-threat-model-and-privacy-goals.md)). |
| **4. Optional commit author key** (`Commit.author`) | Authenticate *which editor* authored a specific `Commit` | **Encrypted** inside `C_i` on private collections (visible on plaintext public collections) | Optional (`None` or pseudonymous when anonymity is desired); hidden from blind hosts on private collections. |

**Authorship anonymity trade-offs:** Because peers verifying a `SignedHead`
must check its publisher signature, a `k`-of-`n` multisig or distinct
per-editor `PublisherKey` reveals *which publisher key* signed `seq = 2` to
peers inside the collection's scope (never to outsiders in a Private Community,
and never linked to a `.onion` or IP under Tor stem/relay handoff). Communities
requiring **publisher-identity anonymity even among collection hosts** can:

1. Use a **role-scoped or threshold-aggregated publisher key** (Step 3 crypto
   ADR — where an aggregated threshold signature produces one public key and
   one signature indistinguishable from a single signer, revealing no signer
   subset);
2. Omit `Commit.author` (or use a role pseudonym) and omit/coarsen
   `Commit.committed_at` inside the encrypted `Commit` payload; and
3. Publish `(new objects, C2, E2, SignedHead)` together as **one folded
   publication event** (`E_pub_events` in
   [ADR 0012](./0012-threat-model-and-privacy-goals.md)) over a fresh isolated
   outbound Tor circuit via a random **stem/relay peer** with jitter.

## Mutable collection heads, governance, and anti-rollback defense

### Self-certifying `CollectionId` and local petnames

Decentralized naming faces **Zooko's triangle** (the trade-off between names
that are simultaneously human-meaningful, decentralized, and secure).
Collective avoids central registries and global name auctions by combining
**cryptographic self-certifying identifiers** with **local human petnames**
([ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md)):

- **`CollectionId` (distinct type from `Cid`):** Every living collection starts
  with an immutable, canonically encoded `GenesisPolicy` (`policy_seq = 0`,
  `encryption = none`, `links = []`, carrying a unique random `genesis_salt` so
  one steward group can create multiple independent collections). Its
  `CollectionId` is a domain-separated, self-describing hash over the exact raw
  bytes of `GenesisPolicy` (`version || hash_algorithm || digest_len ||
  digest`, rendered with its own text prefix so a `CollectionId` can never be
  confused with an immutable `Cid`).
- **Local petnames:** Each device maps local friendly labels (`county-archive`,
  `restricted-archive`) to either a `CollectionId` (living collection) or a
  pinned `Cid` (frozen citation) inside mutable `LocalStore` metadata. Link
  `?name=` hints remain strictly untrusted display suggestions.
- **Shareable living-collection artifacts (amending ADR 0011):**
  - *Public or Private Community living collection link:*
    `collective://collection/<CollectionId>?name=...&peer=...[&net=tor][&min_head=<policy_seq>:<seq>]`
    — carries **zero decryption secrets** (for Private Communities, read access
    still comes strictly from the member's device private key unwrapping
    recipient-anonymous slots in `E_i`, and `net=tor` locks transport before
    any network dial).
  - *Capability-encrypted public living bundle (`*.collective-bundle`):*
    Carries `CollectionId`, the bundle's open-reader keypair (used to unwrap
    `E_i`), optional initial `min_head` (`<policy_seq>:<seq>`) / head hint,
    mandatory `net=tor`, `.onion` peer hints, and optional Tor bridge hints —
    still imported strictly from a file or stdin/FD (never raw key material in
    CLI `argv`).

### Two-tier key hierarchy: `PolicyRecord`, `PolicyEndorsement`, and `SignedHead`

Requiring cold multi-steward keys for every typo fix cripples usability, while
binding an archive to one online laptop key guarantees catastrophic loss or
hijacking when that laptop dies or is stolen. Collective splits authority into
a canonical immutable policy body, its detached governance endorsement, and a
day-to-day signed head:

```text
Tier 1a: PolicyRecord (immutable, signature-free object;
         encryption = none, compression = none; canonical identity = Cid)
├── ObjectEnvelope.links: [] at seq 0; [prev_policy_cid] for seq > 0
├── namespace_uuid
├── entity_type: policy-record
├── policy_version: uvarint           // Positive schema version
├── collection_id: CollectionId       // Implicit H_col(GenesisPolicy) at 0
├── policy_seq: u64                   // 0 (GenesisPolicy), then prev + 1
├── genesis_salt: [u8; 32]            // Present at policy_seq == 0 only
├── genesis_cid_format: (cid_version, hash_algorithm) // Only at seq == 0
│                                     // Pins Cid(P_0) using CollectionId's hash
├── prev_policy_cid: Option<Cid>      // None at 0; canonical Cid(P_{k-1}) > 0
├── next_policy_format: PolicyFormatSpec  // Authenticated format for P_{k+1}
│   ├── (cid_version, hash_algorithm, envelope_version,
│   │    payload_codec_version, serialization_codec)  // One byte each
│   └── (namespace_uuid, entity_type, policy_version) // Full schema prefix
├── governance_threshold: u16         // 1 <= t <= governance_keys.len()
├── governance_keys: Vec<PublicKey>   // Canonically sorted distinct stewards
├── publisher_threshold: u16          // 1 <= p_t <= publisher_keys.len()
├── publisher_keys: Vec<PublicKey>    // Canonically sorted distinct publishers
└── min_head_seq: u64                 // Epoch-local floor (>= 1, default 1)

Tier 1b: PolicyEndorsement (detached governance certificate in LocalStore
         `collection.policies` metadata & peer wire; required for seq > 0)
├── endorsement_version (draft 0x80..=0xFE Stage 2; durable 0x01..=0x7F)
├── collection_id: CollectionId       // Domain-binds certificate to collection
├── policy_seq: u64                   // Matches PolicyRecord.policy_seq (>= 1)
├── policy_cid: Cid                   // Canonical Cid(PolicyRecord(policy_seq))
│                                     //   under P_{k-1}.next_policy_format
└── governance_signatures: Vec<Sig>   // >= prev.t distinct valid sigs from
                                      //   PolicyRecord(k-1).governance_keys
                                      //   signing ("collective.policy.v1",
                                      //   collection_id, policy_seq, policy_cid)

Tier 2: SignedHead (mutable protocol record in LocalStore metadata)
├── head_version (draft 0x80..=0xFE Stage 2; durable 0x01..=0x7F frozen)
├── collection_id: CollectionId       // Domain-binds head to one collection
├── policy_seq: u64                   // Active PolicyRecord epoch
├── policy_cid: Cid                   // Canonical Cid(PolicyRecord(policy_seq))
├── seq: u64                          // Epoch-local seq (>= min_head_seq >= 1)
│                                     //   ordered lexicographically by
│                                     //   (policy_seq, seq)
├── target_cid: Cid                   // Bare Cid(C_i) or Cid(E_i); NO keys!
├── prev_head_hash: Option<Digest>    // Optional audit hash of prior clean head
│                                     //   (using active epoch hash_algorithm)
├── history_index: Option<Cid>        // Optional bare Cid(H_k) for archives
├── issued_at: Option<u64>            // Advisory UTC time (req. if bounded)
├── valid_until: Option<u64>          // Optional soft freshness (>= issued)
└── publisher_signatures: Vec<Sig>    // >= policy.publisher_threshold valid
                                      //   distinct sigs from PolicyRecord
```

- **Canonical signature- and migration-independent policy identity
  (`policy_cid` + `PolicyFormatSpec`):** Removing signatures from
  `PolicyRecord` (`encryption = none`, `compression = none`, sorted distinct
  keys) eliminates quorum-subset variability, but under
  [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md) identical
  stored bytes can still carry different CIDs under `H1` and `H2` (or
  different writer format defaults) during a migration. Collective closes
  that gap with an explicit, authenticated format-selection rule per policy
  position. Each [draft policy](../../spec/formats/draft-namespaced-policy-record-v0.md#stored-bytes)
  carries two schema prefixes. The first selects the current decoder.
  The second, in `next_policy_format`, pins the successor's schema and
  can differ from the first. Both encode the 16-byte namespace UUID, the
  length-prefixed type name and the full positive `policy_version`. Compare
  this last field as a minimal unsigned LEB128 integer (`uvarint`), not a
  one-byte format identifier.
  - *Genesis (`policy_seq = 0`):* `CollectionId = H_col(raw_bytes(P_0))`
    uniquely commits to `GenesisPolicy`'s exact raw bytes (fixing its own
    envelope, payload codec and complete schema), and
    `P_0.genesis_cid_format` (requiring `hash_algorithm ==
    CollectionId.hash_algorithm`) pins the unique canonical `(cid_version,
    hash_algorithm)` for `Cid(P_0)`. `GenesisPolicy` requires no
    `PolicyEndorsement` because `CollectionId` self-certifies it.
  - *Successors (`policy_seq = k >= 1`):* `P_{k-1}.next_policy_format`
    encodes `(cid_version, hash_algorithm, envelope_version,
    payload_codec_version, serialization_codec)` followed by the complete
    `(namespace_uuid, entity_type, policy_version)` prefix, even when the
    scheduled codec is unknown. Compression and encryption are always
    `none`, not fields in the pin. This fixes how to encode `P_k` and
    compute `policy_cid = Cid(P_k)` regardless of local writer defaults.
    Two steward groups endorsing the same decision at `policy_seq = k`
    — whether via different quorum subsets (`A+B` vs. `A+C`) or on hosts with
    different default writer hashes (`H1` vs. `H2`) — produce byte-for-byte
    identical raw objects and the **exact same `policy_cid`**, keeping
    `PolicyRecord(k + 1).prev_policy_cid` and `SignedHead.policy_cid`
    identical across all hosts and never triggering spurious freezes.
  - *Hash and format migration (`H1 -> H2` or codec/version upgrade):*
    Proactive migration executes cleanly in two explicit, authenticated
    governance epochs with zero identity ambiguity: first, stewards endorse
    `P_k` under `P_{k-1}.next_policy_format` (`H1`) setting
    `P_k.next_policy_format` to the new format (`H2` and/or upgraded
    envelope/codec/schema versions); once `P_k` is active, stewards endorse
    `P_{k+1}` encoded and hashed strictly under `P_k.next_policy_format`
    (`H2`), linking `prev_policy_cid = Cid(P_k)` (still `H1`, supported
    directly by
    [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)'s
    mixed-hash child linking). *(If `H1` itself is cryptographically broken
    rather than proactively retired, moving off `GenesisPolicy`'s broken
    hash requires migrating to a fresh `GenesisPolicy` / new `CollectionId`
    under `H2`, matching ADR 0009's broken-hash rule.)*
  - *Canonical policy identity and epoch-pinned `head_hash`:* Compare only
    fully verified policies for a fork. Each `PolicyEndorsement` and
    `SignedHead` must name the canonical `policy_cid` for its epoch. A
    host can still verify heads for `P_k` even if it cannot decode the
    format scheduled for `P_{k+1}`. `SignedHead`'s canonical body hash
    (`head_hash` and `prev_head_hash`) likewise uses the active epoch's
    canonical `hash_algorithm` (`P_0.genesis_cid_format.hash_algorithm` at
    `policy_seq = 0`; `P_{k-1}.next_policy_format.hash_algorithm` at
    `policy_seq = k >= 1`).
- **Simple default for solo or small collections:** A single-branch collection
  uses `GenesisPolicy` (`policy_seq = 0`) with `1-of-2` governance (active
  steward key + offline paper/hardware break-glass recovery key, matching
  [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
  key-loss guardrail) and `1-of-1` day-to-day publisher key. Routine reads
  verify `SignedHead` in one hop against `GenesisPolicy`. Using `1-of-2`
  governance carries an explicit security trade-off: it prevents single-key
  loss from stranding the collection, while a stolen backup key can endorse a
  competing `PolicyRecord(1)` without overlapping the active steward's key —
  which Collective detects as a `GovernanceForkConflict` and freezes until
  explicit out-of-band confirmation rather than allowing silent takeover.
  Communities wanting guaranteed cryptographic double-sign attribution on any
  governance conflict choose `2 * governance_threshold > governance_keys.len()`
  (for example, `2-of-3`).
- **Resilient multi-steward governance:** A three-branch library consortium
  sets `governance_threshold = 2` across `3` branch steward keys and
  `publisher_threshold = 1` (or `2`) across branch publisher keys. Losing or
  compromising one branch's publisher laptop never strands the archive: two
  stewards author `PolicyRecord(policy_seq + 1)` with epoch-local
  `min_head_seq = 1` and issue its `PolicyEndorsement`, revoking the
  compromised publisher key and installing its replacement while keeping the
  exact same `CollectionId`. The replacement publisher then signs
  `SignedHead(policy_seq + 1, seq = 1)` (linking `prev_head_hash` to the last
  clean head, or `None` if bootstrapping fresh), which strictly supersedes
  every head from `policy_seq` — even if the compromised publisher exhausted
  `seq = u64::MAX` in the revoked epoch.
- **Offline policy-chain continuity and sequence-exhaustion immunity:** Because
  every `PolicyRecord` is a tiny unencrypted immutable object whose visible
  `links` chain straight back to `GenesisPolicy` (`links = [prev_policy_cid]`
  for `policy_seq > 0`), hosts pinning `accepted_policy_cid` automatically
  replicate and retain the full immutable `PolicyRecord` chain
  `[Cid(P_0), ..., Cid(P_k)]` back to `H_col(P_0) == CollectionId`, paired
  with the accumulated `PolicyEndorsement` certificates in `LocalStore`
  `collection.policies` metadata. A host durably persists
  **`(accepted_policy_seq, accepted_policy_cid)`** — never just a numeric
  `policy_seq` floor — and requires every incoming policy chain to pass
  through the canonical `accepted_policy_cid` at `accepted_policy_seq`.
  Verifying a valid continuous successor `PolicyRecord(k + 1)` +
  `PolicyEndorsement` immediately advances `(accepted_policy_seq,
  accepted_policy_cid)`, instantly rejecting any subsequent head from
  `policy_seq <= k` regardless of its `seq`. Because
  `PolicyRecord.policy_seq` must increment strictly by `+1` (`prev.policy_seq +
  1`) and `SignedHead`s are ordered lexicographically by `(policy_seq, seq)`
  with epoch-local `seq >= policy.min_head_seq >= 1`, no publisher can ever
  exhaust recovery by jumping to `u64::MAX`.

### Normative policy and head validation order

Implementations must apply the following pure, deterministic validation order
(clock-free, using only `LocalStore` state and verified object bytes):

1. **`PolicyRecord` + `PolicyEndorsement` chain validation (always runs before
   head evaluation):**
   - Follow the [draft policy verification order](../../spec/formats/draft-namespaced-policy-record-v0.md#verification-order)
     for `P'_0` through `P'_m`, including across pages. Stop on any failure
     **before fork classification**. The following rules apply at every step:
     - Raw size or digest failures are `Peer` faults.
     - Only serialization `0x82` is supported for draft policies. At the
       codec check, an unsupported serialization is `UnsupportedFormat`
       (`PolicyGap`), even under a supported pin. For retired `0x81` the
       field is `SerializationCodec` and the reason is `Unknown`. Never
       guess the layout or fall back to another decoder.
     - In either schema prefix, truncation, an invalid name or length, a
       zero version, a non-minimal integer or overflow is `MalformedEncoding`
       (`Protocol`). Report the full triple for `UnsupportedSchema`.
     - When decoding the fields, enforce bounds, canonical uncompressed
       and unencrypted encoding, sorted distinct `governance_keys` and
       `publisher_keys`, valid thresholds and `min_head_seq >= 1`. Check
       `next_policy_format` syntax and draft restrictions, rejecting `0x00`
       and `0xFF` in the five identifiers. A well-formed unknown schedule
       does not prevent acceptance of the current policy.
   - *Genesis (`i == 0`):* Verify `H_col(raw_bytes(P'_0)) == collection_id`
     **before parsing**. Check the envelope and codec, then the schema.
     The draft supports `policy-record` v1 in the core draft namespace.
     For an unknown well-formed triple, return `UnsupportedSchema`
     (`PolicyGap`) without reading the fields. Require `policy_seq == 0`,
     `links == []`, `prev_policy_cid == None`, a supported CID version and
     `P'_0.genesis_cid_format.hash_algorithm == collection_id.hash_algorithm`.
     Compute `Cid(P'_0)` over the original bytes using `genesis_cid_format`.
   - *Each successor (`i >= 1`):*
     - **Before inspecting the successor, its certificate or any competing
       candidate**, check support for all five identifiers and the full
       schema in `P'_{i-1}.next_policy_format`. An unsupported identifier
       gives `UnsupportedFormat`; an unknown scheduled triple gives
       `UnsupportedSchema`. Both are `PolicyGap`, never a peer penalty or
       a fork.
     - Check the `PolicyEndorsement` version, `collection_id`, `policy_seq`
       (exactly the previous sequence plus one) and `policy_cid`'s pinned
       `(cid_version, hash_algorithm)` (`NonCanonicalFormat` on mismatch).
       Verify the exact raw bytes of `P'_i` against that CID **before parsing**.
     - Require the pinned `envelope_version`, `payload_codec_version` and
       `serialization_codec`, with no compression or encryption. A violation
       of the supported outer pin is `NonCanonicalFormat`. Compare the full
       `(namespace_uuid, entity_type, policy_version)` **before reading the
       fields**. A well-formed mismatch is `NonCanonicalSchema` with both
       triples, even if the actual version is unknown. Both violations are
       `Protocol` errors.
     - Verify `policy_seq == i`, `collection_id`, `P'_i.prev_policy_cid ==
       Some(Cid(P'_{i-1}))` and `links == [Cid(P'_{i-1})]`. Require
       `>= P'_{i-1}.governance_threshold` distinct valid signatures from
       `P'_{i-1}.governance_keys` over `("collective.policy.v1",
       collection_id, i, Cid(P'_i))`.
   - Scan `i = 1..=min(m, local.accepted_policy_seq)` comparing canonical
     signature- and migration-independent identities **`Cid(P'_i)`** against
     the locally retained accepted chain `[Cid(P_0), ..., Cid(P_k)]`:
     - At every matching index `i` where `Cid(P'_i) == Cid(P_i)` (including
       equivalent endorsements such as `A+B` and `A+C` on the same
       `PolicyRecord`): **retain (union) newly verified governance signatures**
       into the locally stored `PolicyEndorsement` for `Cid(P_i)` (bounded to
       at most one valid signature per distinct key in
       `P_{i-1}.governance_keys`) and immediately compare any newly added
       signer against every stored rival candidate at `policy_seq = i`
       (escalating a stored `GovernanceForkConflict` to
       `PolicyEquivocationProof` immediately if an overlap is found).
     - *No divergence found across `0..=min(m, local.accepted_policy_seq)`:*
       - If `m < local.accepted_policy_seq`: after retaining any newly
         verified governance signatures on matching ancestors `1..=m`, reject
         chain advancement as `PolicyRejection::Rollback`.
       - If `m == local.accepted_policy_seq` (`Cid(P'_m) ==
         local.accepted_policy_cid`): policy advancement is an **idempotent
         no-op** (with newly verified governance signatures retained and
         overlap-checked above — never triggering a freeze or false
         quarantine).
       - If `m > local.accepted_policy_seq`: if the collection is frozen by an
         unresolved governance conflict, reject automatic advancement;
         otherwise accept `P'_{k+1}..=P'_m` and their `PolicyEndorsement`s,
         pin `Cid(P'_m)`, and durably advance `(accepted_policy_seq,
         accepted_policy_cid) = (m, Cid(P'_m))`.
     - *First divergence found at `d >= 1` (`Cid(P'_d) != Cid(P_d)` with
       shared parent `Cid(P_{d-1})`, proving two genuinely distinct canonical
       `PolicyRecord` bodies exist at `policy_seq = d`, even if
       `m > local.accepted_policy_seq` on the rival branch):*
       - **Hard-freeze all automatic policy and head advancement** immediately;
         never allow the competing branch to advance `accepted_policy_seq`.
       - Record/merge `(Cid(P'_d), verified_signers)` in the bounded candidate
         map at `policy_seq = d` (capped at
         `floor(P_{d-1}.governance_keys.len() /
         P_{d-1}.governance_threshold)` pairwise-disjoint candidates) and
         compare its accumulated verified governance signer set against every
         other stored distinct candidate at `policy_seq = d` (including
         `Cid(P_d)`):
         - If any pair overlaps (`G_a ∩ G_b != ∅`): persist/escalate to
           `PolicyEquivocationProof(prev_policy_cid, endorsement_a,
           endorsement_b)` — selecting a valid
           `>= P_{d-1}.governance_threshold` subset of each candidate's
           retained verified signatures that includes an overlapping key so the
           proof is always self-proving — and quarantine overlapping governance
           key(s).
         - If all stored distinct candidates remain pairwise disjoint
           (`G_a ∩ G_b == ∅`, such as default `1-of-2` or `2-of-4` governance):
           persist/update `GovernanceForkConflict(prev_policy_cid,
           endorsements)` retaining all verified competing candidates.
       - Keep `active_readable_head` readable, raise a critical security alert,
         and gossip the conflict record strictly within the collection's
         privacy scope.
       - **Trusted out-of-band recovery:** Because remote readers cannot break
         symmetry between two genuinely distinct authorized governance branches
         without a human trust decision, recovery requires either (a) an
         explicit local operator override (`collective collection trust-policy
         <CollectionId> --policy-cid <Cid>`) after out-of-band steward
         verification, pinning the genuine `PolicyRecord` branch and
         permanently rejecting rival branches, or (b) migrating to a fresh
         `GenesisPolicy` (new `CollectionId`) over the last verified immutable
         edition (`C_i`/`R_i`).
2. **`SignedHead` validation (after validating the referenced `PolicyRecord` +
   `PolicyEndorsement` chain):**
   - Reject automatic processing if the collection is frozen by an unresolved
     `PolicyEquivocationProof` or `GovernanceForkConflict`.
   - Verify syntactic/size bounds, `head.collection_id`, `head.policy_seq >=
     local.accepted_policy_seq`, `head.policy_cid ==
     local.accepted_policy_cid` (the canonical `Cid(PolicyRecord)` verified
     above; reject non-canonical policy CIDs as `MalformedResponse`),
     `head.seq >= policy.min_head_seq`
     (with `min_head_seq >= 1`), and `>= policy.publisher_threshold` distinct
     valid publisher signatures from `policy.publisher_keys` over the
     canonical head body.
   - Let `incoming_pos = (head.policy_seq, head.seq)` and
     `local_pos = (local.head_policy_seq, local.head_seq)` (when a verified
     head already exists; if none exists, check any initial `&min_head` floor
     and advance):
     - **`incoming_pos < local_pos`:** Hard-reject as
       `HeadRejection::Rollback`.
     - **`incoming_pos == local_pos`:** Compute the canonical head body hash
       `head_hash` (covering all head fields except `publisher_signatures`,
       using the active epoch's canonical `hash_algorithm`), and consult the
       bounded stored candidate map at `local_pos` (mapping each verified
       `head_hash` to its canonical body plus its accumulated distinct
       verified `(publisher_key, signature)` evidence, capped at
       `policy.publisher_keys.len()` signatures per body):
       - *Matching body (`head_hash` already stored at `local_pos`):* Keep head
         advancement **idempotent** (never triggering a spurious rollback or
         target change), **but retain (union) every newly verified
         `(publisher_key, signature)` entry** from `head.publisher_signatures`
         into that stored candidate's verified signer set `S_this`. Immediately
         compare any newly added signer against the accumulated verified signer
         set `S_other` of **every other stored candidate body**
         (`other_hash != head_hash`) at `local_pos`:
         - If any overlap is discovered (`S_this ∩ S_other != ∅`):
           **immediately escalate** (including from an existing
           `ConcurrentHeadConflict`) to a self-proving
           `EquivocationProof(head_a, head_b)` (constructing each side from a
           valid `>= policy.publisher_threshold` subset of its retained
           verified signatures containing an overlapping key), quarantine
           overlapping publisher key(s), **freeze automatic head advancement
           within `head.policy_seq`**, alert the user, and gossip within
           collection scope.
         - Otherwise, durably persist the merged signer evidence and treat
           advancement as an idempotent no-op.
       - *Distinct body (`head_hash` differs from every stored candidate at
         `local_pos`):* Compare `head`'s verified publisher signer set `S_in`
         against the **full accumulated verified signer set** `S_stored` of
         **every** stored candidate body at `local_pos`:
         - If `S_in ∩ S_stored != ∅` for any stored candidate: persist a
           self-proving `EquivocationProof(stored_with_overlap, head)` (with a
           valid `>= policy.publisher_threshold` signature subset from
           `stored`'s retained signatures containing the overlapping key),
           quarantine overlapping publisher key(s), **freeze automatic head
           advancement within `head.policy_seq`**, alert the user, and gossip
           within collection scope.
         - If `S_in ∩ S_stored == ∅` for all stored candidates (possible for
           any policy with `2 * publisher_threshold <= publisher_keys.len()`,
           including `1-of-N` and `2-of-4`): record/append `(head_hash, body,
           S_in)` to `ConcurrentHeadConflict` (bounded by at most
           `floor(publisher_keys.len() / publisher_threshold)` pairwise-
           disjoint candidates), retain all verified candidate bodies and their
           accumulated signatures, keep `active_readable_head` readable, and
           surface the conflict.
     - **`incoming_pos > local_pos`:**
       - If `head.policy_seq == local.accepted_policy_seq` and the current
         epoch is frozen by an unresolved `EquivocationProof`, reject
         advancement (`HeadRejection::EpochFrozen`) until stewards endorse a
         higher `policy_seq`.
       - Otherwise, accept and durably persist `latest_verified_head = head`
         and `local_pos = incoming_pos` (initializing the new `local_pos`
         candidate map with `(head_hash, body, S_in)`). If advancing past a
         `ConcurrentHeadConflict`, mark it `Superseded` at the host layer while
         retaining each candidate's **complete verified canonical head body**
         (preserving `head_hash`, `target_cid`, `prev_head_hash`,
         `history_index`, `issued_at`, and `valid_until`, alongside its
         accumulated verified signer set `S_j` — i.e., the full bounded
         candidate audit record) in `LocalStore` metadata until an authorized
         reader or steward completes and acknowledges auditing.
3. **Direct verification of gossiped conflict proofs:** Incoming
   `EquivocationProof`, `PolicyEquivocationProof`, and `GovernanceForkConflict`
   messages are verified directly against their referenced `PolicyRecord`(s)
   and `PolicyEndorsement`(s) even if the host already observed a higher `seq`
   within the same `policy_seq` (or a higher `policy_seq` on one branch),
   ensuring late-arriving proof still quarantines offending keys and freezes
   compromised epochs or forked governance chains. For
   `PolicyEquivocationProof` and `GovernanceForkConflict`, direct verification
   must check support for `P_{d-1}.next_policy_format` before inspecting
   either candidate or certificate. Verify both competing `PolicyRecord`
   objects and their endorsed `policy_cid` values against that entire pin,
   including the schema, before accepting any governance conflict proof.
4. **Safe resolution of `ConcurrentHeadConflict` over the complete retained
   candidate set `H = {h_1, ..., h_k}` (`k >= 2`, never duplicate parents,
   never silent tip, membership, or metadata loss):**
   Decompose the complete retained candidate set `H = {h_1, ..., h_k}` into its
   set of distinct target CIDs `T = { h_j.target_cid | h_j ∈ H }`, its
   complete set of distinct unwrapped commit tips `U = { C_j | h_j ∈ H }`
   (and minimal maximal-tip subset `M ⊆ U` of strictly distinct CIDs such that
   every `C ∈ U` is either in `M` or an ancestor of a tip in `M`), its
   complete set of distinct `AccessEnvelope`s / membership rosters
   `E_set = { E_j | h_j ∈ H }` (for private collections), and all head
   metadata variants (`valid_until`, `issued_at`, `history_index`) across `H`:
   - *Case A — Single identical `target_cid` (`|T| == 1`, head-metadata-only
     conflict such as concurrent heartbeats across `k` candidates):* An
     authorized publisher quorum reconciles head metadata (`valid_until`,
     `issued_at`, `history_index`) across every `h_j ∈ H` (for example,
     avoiding silent regression behind a retained candidate's freshness
     deadline and accounting for every candidate's `history_index` entries) and
     publishes a fresh `SignedHead(policy_seq, seq + 1)` targeting that
     unchanged `target_cid` — writing **zero** new commits and never creating
     invalid duplicate parents `[C_1, C_1]`.
   - *Case B — Single distinct commit tip (`|U| == 1`, `U = {C_1}`), multiple
     distinct `AccessEnvelope`s (`|T| >= 2`, e.g., two, three, or more
     concurrent membership-only updates, optionally paired with divergent head
     metadata):* Blind hosts retain all `k` verified candidate bodies in `H`
     until `(policy_seq, seq + 1)`. An authorized editor/publisher quorum
     explicitly inspects and reconciles **every** encrypted roster across all
     `E_j ∈ E_set` **and** all head metadata variants (`valid_until`,
     `issued_at`, `history_index`) across all `h_j ∈ H` (never silently
     dropping a revocation, enrollment, or metadata update from any
     candidate): if the reconciled roster requires no revocation of any reader
     who held access under any `E_j ∈ E_set` and satisfies the
     history-withholding guard for `C_1`, emit reconciled `E_merged` wrapping
     `(C_1, K_{C_1})` and publish `SignedHead(policy_seq, seq + 1, target_cid
     = E_merged)` with reconciled metadata; if reconciling all `E_j ∈ E_set`
     requires revoking any reader present in any `E_j` or withholding pre-join
     keyed history from a new reader, write a fresh single-parent encrypted
     commit `C_new` (`parents = [CommitParentRef::Bare { cid: C_1 }]`, fresh
     `K_{C_new}`, re-encrypting `R_1` only if eager revocation is required) and
     publish `SignedHead(policy_seq, seq + 1, target_cid = E_merged)` with
     reconciled metadata.
   - *Case C — Multiple distinct commit tips (`|U| >= 2`, e.g., 2, 3, or more
     divergent commits, optionally paired with divergent envelopes and head
     metadata):* An authorized publisher quorum reconciles **every** tip in
     `U`, **every** distinct envelope roster in `E_set` (preserving every
     revocation and honoring the history-withholding guard), and head metadata
     (`valid_until`, `issued_at`, `history_index`) across all `h_j ∈ H`:
     - *Direct merge (`|M| <= max_commit_parents`):* Author one merge commit
       `C_merge` whose `parents` list contains every tip in `M` (strictly
       distinct CIDs, zero duplicate parents), wrap in reconciled `E_merge` if
       private, and publish `SignedHead(policy_seq, seq + 1, target_cid =
       C_merge or E_merge)`.
     - *Bounded staged merge (`|M| > max_commit_parents`, with
       `max_commit_parents >= 2`):* Fold `M` offline into a bounded tree of
       intermediate merge commits — partitioning `M` into groups of at most
       `max_commit_parents` strictly distinct parent CIDs (`C_stage_1`,
       `C_stage_2`, ..., each obeying `Commit.links == [data_root.cid()]` and
       strictly distinct parents) until a final `C_merge` has
       `<= max_commit_parents` distinct parents whose transitive ancestry
       includes **every** `C ∈ U`, then push the intermediate commits alongside
       `C_merge` and publish a single `SignedHead(policy_seq, seq + 1)`. On
       private collections, `C_merge` may link newly authored intermediate
       merge commits `C_stage_i` with `CommitParentRef::Keyed` (so authorized
       readers of `E_merge` can traverse `C_merge -> C_stage_i` to audit
       ancestry) while each `C_stage_i` links pre-existing conflict tips
       `C_j ∈ M` with `CommitParentRef::Bare` whenever withholding pre-join
       history or revoking.
   - *Authorized reader and steward audit on supersession:* When an authorized
     reader or steward advances past a recorded `ConcurrentHeadConflict` `H`,
     it audits the resolving head against the **complete retained verified
     canonical head bodies** in `H` (kept in `LocalStore` metadata until the
     audit completes) across all three dimensions: (1) every distinct commit
     tip `C ∈ U` appears in the resolving commit's ancestry (walking bounded
     staged intermediate merges within `ceil(log_{max_commit_parents}(|M|))`
     hops when present), (2) for readers with encrypted roster visibility,
     membership changes across **every** `E_j ∈ E_set` (including revocations
     and enrollments) were reconciled rather than silently dropped, and (3)
     head metadata across **every** retained canonical head body `h_j ∈ H`
     (`valid_until`, `issued_at`, and `history_index`) was reconciled —
     checking that `valid_until` did not silently regress behind a retained
     candidate's freshness deadline and that archived editions referenced by
     any candidate's `history_index` were subsumed or explicitly accounted for
     in the resolving head. The reader **must** surface an explicit,
     non-silent **`CONFLICT RESOLUTION WARNING`** whenever **any** of the
     following occurs:
     - any retained candidate commit tip is omitted from ancestry,
     - an intermediate staged commit, candidate `AccessEnvelope`, or candidate
       `HistoryIndex` object is unavailable locally to prove ancestry
       inclusion, roster reconciliation, or metadata subsumption,
     - any candidate envelope/roster change was silently dropped or cannot be
       verified, or
     - any candidate's head metadata reconciliation (`valid_until`,
       `issued_at`, `history_index`) was omitted, silently regressed/dropped,
       or cannot be verified — including metadata-only conflicts (`Case A`)
       and mixed envelope-and-metadata (`Case B`) or commit-and-metadata
       (`Case C`) conflicts.
     The warning names every omitted or unverified candidate (`head_hash`,
     `target_cid`, `commit_cid`, and the specific omitted or unverified
     roster/metadata fields) so stewards can publish a follow-up
     reconciliation head at `(policy_seq, seq + 2)`; the host retains the full
     `Superseded` candidate bodies until an authorized reader or steward
     explicitly acknowledges the audit.

### Complete defense matrix: rollback, freeze, equivocation, forks, and DoS

| Threat or fault condition | Detection rule (pure, deterministic) | Host & reader behavior | Recovery path |
| --- | --- | --- | --- |
| **Rollback attack** (hostile peer serves older valid `SignedHead` or `PolicyRecord`) | Incoming verified policy is a strict ancestor (`m < local.accepted_policy_seq`) along the accepted canonical `policy_cid` chain; OR incoming verified head has `head.policy_seq < local.accepted_policy_seq`, OR `head.seq < policy.min_head_seq`, OR `(head.policy_seq, head.seq) < local_head_pos` | **Hard-reject (`PolicyRejection::Rollback` / `HeadRejection::Rollback`)** after merging any newly verified governance signatures on matching ancestors. Durable `LocalStore` state `(accepted_policy_seq, accepted_policy_cid)` and `local_head_pos` is never lowered. First-join links may supply `&min_head=<policy_seq>:<seq>` as an initial floor; online readers query multiple diverse peers ([ADR 0012](./0012-threat-model-and-privacy-goals.md)). | Automatic: any single honest reachable peer with higher `(policy_seq, seq)` overrides stale peers. |
| **Freeze attack** (hostile peers suppress newer heads and re-serve old valid `(policy_seq, seq)`) | Multi-path peer queries return no higher `(policy_seq, seq)`, AND `now > head.valid_until` (evaluated via injected clock/timestamp) | Keep `target_cid` **cryptographically valid and readable** (never bricking surviving archives when a publisher dies), and display unmistakable **`STALE HEAD WARNING`** (naming `policy_seq`, `seq`, `valid_until`, and freeze-vs-inactivity ambiguity). | Active publishers emit tiny **heartbeat heads** (`(policy_seq, seq + 1)`, same `target_cid`, renewed `valid_until`) before expiry; readers retry over diverse peers/bridges. |
| **Publisher same-key equivocation** (compromised/buggy publisher signs two distinct `SignedHead` bodies at the same `(policy_seq, seq)`) | Two validly signed `SignedHead`s for `(collection_id, policy_seq, seq)` with `head_hash_a != head_hash_b` and overlapping accumulated publisher signer sets (`S_a ∩ S_b != ∅`, including overlap discovered when a duplicate body carries a new verified signature; guaranteed whenever `2 * publisher_threshold > publisher_keys.len()`, e.g., `1-of-1` or `2-of-3`) | **Hard security alert (`EquivocationDetected`).** Persist self-proving bounded `EquivocationProof(head_a, head_b)` in `LocalStore`; **freeze automatic head advancement in `policy_seq`**; quarantine offending publisher key(s); keep `active_readable_head` readable; gossip proof strictly inside the collection's privacy scope. | Stewards meeting `governance_threshold` endorse `PolicyRecord(policy_seq + 1, min_head_seq = 1)` revoking offending publisher key(s), then publish clean `SignedHead(policy_seq + 1, seq = 1)` — succeeding even if the equivocation happened at `seq = u64::MAX`. |
| **Publisher disjoint-quorum concurrent conflict** (disjoint authorized publisher quorums sign different heads at the same `(policy_seq, seq)` while partitioned) | Two or more validly signed `SignedHead`s for `(collection_id, policy_seq, seq)` with distinct `head_hash`es and **pairwise-disjoint** accumulated authorized publisher signer sets (`S_a ∩ S_b == ∅`; possible for any `2 * publisher_threshold <= publisher_keys.len()`, including `1-of-N` and `2-of-4`) | **Fork alert (`ConcurrentHeadConflict`), never silent overwrite.** Retain the complete verified candidate set `H = {h_1, ..., h_k}` (full canonical head bodies plus accumulated signatures) in `LocalStore` metadata — preserving every candidate's full verified canonical body (`target_cid`, `prev_head_hash`, `history_index`, `issued_at`, `valid_until`) across `Superseded` until auditing completes (escalating immediately to `EquivocationProof` if any later distinct or duplicate body introduces an overlapping signer), keep `active_readable_head` readable, and surface all candidates. | Authorized publisher quorum resolves the **complete retained set `H`** at `(policy_seq, seq + 1)`: (a) reconcile head metadata (`valid_until`, `issued_at`, `history_index`) over unchanged `target_cid` when `\|T\| == 1`; (b) reconcile **every** envelope roster in `E_set` and all metadata variants (writing a fresh single-parent `Bare(C_1)` commit if revoking or withholding history) when `\|U\| == 1, \|T\| >= 2`; or (c) cover **every** distinct commit tip `C ∈ U` (direct distinct-parent merge or bounded offline staged merges when `\|M\| > max_commit_parents`) + reconcile **every** roster and metadata variant when `\|U\| >= 2`. Readers raise `CONFLICT RESOLUTION WARNING` whenever any tip, roster, or metadata reconciliation is omitted or cannot be verified (including metadata-only and mixed envelope-and-metadata conflicts). |
| **Governance equivocation or fork** (stewards endorse two genuinely distinct canonical `PolicyRecord` bodies at the same `policy_seq = d` from shared parent `P_{d-1}`) | Two validly endorsed `PolicyRecord` chains rooted at `collection_id` — both strictly satisfying `P_{d-1}.next_policy_format` (non-canonical hash/codec variants are rejected before fork classification) — diverge at first index `d >= 1` (`Cid(P'_d) != Cid(P_d)` with shared `P_{d-1}`; equivalent `PolicyEndorsement`s for the same `policy_cid` merge signatures and never diverge): overlapping accumulated governance signers (`G_a ∩ G_b != ∅`) -> `PolicyEquivocationProof` (guaranteed for `2 * governance_threshold > governance_keys.len()`); pairwise-disjoint (`G_a ∩ G_b == ∅`) -> `GovernanceForkConflict` (covering default `1-of-2` and `2-of-4`) | **Critical security alert (`GovernanceEquivocationDetected` / `GovernanceForkDetected`).** Persist bounded conflict record in `LocalStore`; **hard-freeze all automatic policy AND head advancement** (competing policy branches can never silently take over even at higher `policy_seq`); quarantine overlapping governance keys if any; keep `active_readable_head` readable; gossip strictly inside collection scope. | Strictly **trusted out-of-band recovery**: operator either explicitly pins the steward-confirmed genuine `PolicyRecord` branch (`collective collection trust-policy <CollectionId> --policy-cid <Cid>`) to unfreeze along that chain and permanently reject rival branches, or migrates to a fresh `GenesisPolicy` (new `CollectionId`) starting from the last verified immutable edition (`C_i`/`R_i`). |
| **Unavailable, malformed, or sequence-exhausting `target_cid` DoS** (validly signed head points to missing/faulty object, or compromised publisher jumps to `seq = u64::MAX`) | `SignedHead` signature passes, but fetching/verifying `target_cid` fails (`UnavailableFromPeers`, `InvalidEnvelope`, `DowngradeBlocked`, etc.), or `seq == u64::MAX` blocks further advancement in `policy_seq` | **Two-stage head separation:** update `latest_verified_head` (keeping rollback protection intact) while holding `active_readable_head` at the last verified readable edition so offline reads never break. Post-CID writer faults never penalize honest serving peers ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)). | Wait for objects to propagate, publisher emits corrected `SignedHead(policy_seq, seq + 1)`, or — if a compromised publisher jumped to `seq = u64::MAX` — stewards endorse `PolicyRecord(policy_seq + 1, min_head_seq = 1)` and publish `SignedHead(policy_seq + 1, seq = 1)`. |
| **Forged or malformed `SignedHead` / `PolicyRecord` / `PolicyEndorsement` frame** | Invalid signature, unauthorized key, non-canonical encoding, violation of a supported format or schema pin, skipped `policy_seq`, or oversized frame | **Hard-reject immediately** as `MalformedResponse` (provable peer violation incurring local penalty per [ADR 0012](./0012-threat-model-and-privacy-goals.md)). `UnsupportedFormat` and `UnsupportedSchema` instead indicate a `PolicyGap`, never a malformed response, peer penalty or fork. | Try next diverse peer. |

### Offline lifecycle: staged drafts, local commits, and published heads

To honor [ADR 0001](./0001-decentralized-local-first-storage.md) and
[ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md) without
blurring local saves and shared revisions, Collective separates three stages:

1. **Local staged draft (mutable, offline):** File edits inside a `--writable`
   mount overlay or subtree `checkout` directory, plus staged access changes
   (`collective access revoke`), live outside the immutable DAG in local
   working storage (`0` peer traffic).
2. **Locally committed edition (`collective commit`, immutable, offline):**
   Writes the modified data DAG objects (`L_2`, `N_b2`, `R2`), immutable
   `Commit` `C2` (`links = [R2]`, `parents = [C1]`), and — for private
   collections — new `AccessEnvelope` `E2` (`links = [C2]`) into `LocalStore`,
   pins the local commit root, records the pending local tip in mutable
   `LocalStore` metadata (`collection.local_commits`), and calls
   `LocalStore::flush()`. It does **not** advance `SignedHead.seq` yet and
   reports `SAVED LOCALLY ONLY — 0 other branches confirmed`. An offline branch
   may stack multiple local commits (`C1 -> C2a -> C2b`) — and a volunteer
   without a `PublisherKey` can author signed `Commit` objects offline and
   hand `C2`'s CID to a steward for review.
3. **Published living head (`collective publish`, online):** When an authorized
   publisher reconnects, it first queries peers for the latest `PolicyRecord`,
   `PolicyEndorsement`, and `SignedHead` (preventing accidental `(policy_seq,
   seq)` collisions if another publisher or steward advanced the collection
   while offline), verifies its pending commit descends from the current head,
   signs `SignedHead(policy_seq = active_policy_seq, seq = next_epoch_seq,
   target_cid = C2 or E2, prev_head_hash = H(prev_head))`, persists and
   flushes the head locally, and pushes the new objects plus `SignedHead` to
   peers (over a fresh isolated Tor circuit via stem/relay handoff in Tor-only
   mode per [ADR 0012](./0012-threat-model-and-privacy-goals.md)). External
   durability is reported only after peers confirm durable object flushes
   ([ADR 0003](./0003-storage-objects-and-application-entities.md),
   [ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md)).

## Concrete generic-DAG walkthrough scenarios

All three scenarios operate over a **generic, schema-agnostic Merkle DAG** —
root node `R1` linking to two child subtrees `[N_a, N_b1]`, where `N_b1` links
to leaf objects `[L_1, L_q]` — demonstrating that commits, garbage collection,
envelopes, and mutable heads have zero dependency on books, pages, files, or
directories.

### Scenario 1: Offline `C1 -> C2` commit, online publish, and citation `C1`/`R1`

**Initial state:** A public plaintext living collection (`CollectionId =
col_pub`, `GenesisPolicy` at `policy_seq = 0` with `1-of-2` governance
`[PK_gov1, PK_gov_backup]` and `1-of-1` publisher `PK_pub1`) is at
`SignedHead(seq = 1, policy_seq = 0, target_cid = C1, valid_until = Some(T1))`.

| Object | Host-visible `links` | `payload_codec` | Logical entity payload |
| --- | --- | --- | --- |
| `L_1`, `L_q`, `N_a` | `[]` (or subtree children) | `(ser-1, comp-1, none)` | Opaque leaf / subtree payloads |
| `N_b1` | `[L_1, L_q]` | `(ser-1, none, none)` | References `Public(L_1)`, `Public(L_q)` |
| `R1` | `[N_a, N_b1]` | `(ser-1, none, none)` | References `Public(N_a)`, `Public(N_b1)` |
| `C1` | `[R1]` | `(ser-1, none, none)` | `data_root: Public(R1)`, `parents: []`, `message: "Initial edition"` |

Branch 1 holds `{C1, R1, N_b1, L_1, L_q}` locally while leaving large subtree
`N_a` on other branches (partial shard retention,
[ADR 0003](./0003-storage-objects-and-application-entities.md)).

1. **Offline commit (`peer_requests_total == 0`):** Branch 1 edits `L_1 -> L_2`
   and writes four immutable objects into `LocalStore`:
   - `L_2` (`links = []`),
   - `N_b2` (`links = [L_2, L_q]`, reusing `L_q` locally),
   - `R2` (`links = [N_a, N_b2]`, reusing `Public(N_a)` without fetching `N_a`),
   - `C2` (`links = [R2]` — **not** `[C1, R2]` — payload `data_root =
     Public(R2)`, `parents = [Bare(C1)]`, `message = "Correct leaf L_1"`).
   Branch 1 pins `C2`, writes `C2` to `collection.local_commits`, and calls
   `LocalStore::flush()`. Output states `SAVED LOCALLY ONLY — 0 other branches
   confirmed`. Peers still observe `SignedHead(seq = 1)`.
2. **Online publication:** Branch 1 reconnects, queries peers to confirm the
   current head is still `seq = 1`, signs
   `SignedHead(seq = 2, policy_seq = 0, target_cid = C2, prev_head_hash =
   H(Head_1), history_index = None, valid_until = Some(T2))`, flushes it to
   `collection.heads`, and pushes `(L_2, N_b2, R2, C2, Head_2)`. Once two peers
   return durable flush confirmations, Branch 1 reports confirmation scoped to
   the 4 newly written objects (not whole-edition completeness for unretained
   `N_a`).
3. **Follower sync (Branch 2):** Branch 2 receives `Head_2`, verifies its
   signature against `GenesisPolicy`, confirms `(policy_seq, seq) = (0, 2) >
   (0, 1)` against `accepted_policy_cid`, records `latest_verified_head =
   Head_2`, fetches only `{C2, R2, N_b2, L_2}` (reusing its local `L_q` and
   `N_a`), verifies `C2.links == [R2]` and `R2 -> N_b2 -> L_2`, and promotes
   `active_readable_head = Head_2` (`FRESH LIVING HEAD`).
4. **Frozen historical citation verification (`C1` and `R1`):** Years later, an
   offline researcher citing either `C1` (edition + commit metadata) or `R1`
   (pure content snapshot) verifies `C1 -> R1 -> N_b1 -> L_1` with `0` peer
   requests. `verify` reports `VERIFIED — Immutable historical citation (proves
   exact bytes of C1/R1, not whether a newer edition exists)`, unaffected by
   `Head_2` or any future head advancement.

### Scenario 2: Retiring `C1`/`R1` on a space-constrained host safely

**Initial state:** A space-constrained **blind volunteer host** (holding zero
keys, storage budget nearly full) previously pinned `GenesisPolicy` and `C1`
(`{GenesisPolicy, C1, R1, N_a, N_b1, L_1, L_q}`), receives verified `Head_2`
(`target_cid = C2`), fetches and verifies `{C2, R2, N_b2, L_2}`, pins `C2`,
confirms `evaluate_completeness(C2) == CompleteCopy`, and calls
`LocalStore::flush()`.

1. **Unpin retired root:** The host calls `LocalStore::unpin_object(C1)` (never
   deleting pinned objects, keeping `pinned_eviction_count == 0`).
2. **Deterministic mark phase (host-visible `links` only):** Starting from the
   remaining pinned set `{GenesisPolicy, C2}`, `inspect_link_graph` traverses:
   - `GenesisPolicy` -> `links = []` *(keeps the governance chain pinned)*,
   - `C2` -> `links = [R2]` *(does **not** follow `C1` because `parents` is
     opaque payload data, not a visible link)*,
   - `R2` -> `links = [N_a, N_b2]`,
   - `N_b2` -> `links = [L_2, L_q]`.
   - **Live set:** `{GenesisPolicy, C2, R2, N_a, N_b2, L_2, L_q}` (shared
     objects `N_a` and `L_q` remain protected automatically).
3. **Sweep and flush:** The host computes unreachable unpinned objects =
   `{C1, R1, N_b1, L_1}`, deletes all four via `LocalStore::delete_object`, and
   calls `LocalStore::flush()`.
4. **Verified post-retirement state:**
   - `evaluate_completeness(C2)` returns **`CompleteCopy`** with zero missing
     children, and `storage_gb_per_useful_gb` immediately drops to `C2`/`R2`'s
     footprint.
   - If a reader opens `C2` on this host offline and asks for commit history
     (`C2.parents = [Bare(C1)]`), the reader verifies `C2` and `R2` completely
     cleanly and reports `Parent C1: UnavailableLocally (historical edition not
     retained on this host)` — never corrupt and never marking `C2` incomplete.
   - Separately, if the community opted into blind archival mirroring by
     setting `Head_2.history_index = Some(H_2)` (`H_2.links = [C1, C2]`), a
     dedicated archival host pins `H_2`, retains both `C1 -> R1` and `C2 -> R2`
     with zero keys, and continues serving historical citation `C1` without
     burdening space-constrained hosts.

### Scenario 3: Private revocation (`E1 -> E2`) without commit metadata leaks

**Initial state:** A **Private Community** (`CollectionId = col_priv`,
invitation-only peer pool over Tor-only mode per
[ADR 0012](./0012-threat-model-and-privacy-goals.md)) uses `GenesisPolicy`
(`policy_seq = 0`, `2-of-3` steward governance `[PK_gov_oak, PK_gov_pine,
PK_gov_cedar]`, `1-of-2` day-to-day publishers `[PK_pub_oak, PK_pub_pine]`, all
strictly distinct from `CollectionPeerId`/`.onion` keys). Current head inside
the private pool is `SignedHead(seq = 1, policy_seq = 0, target_cid = E1,
history_index = None)`:

- `E1` (`encryption = none`, `links = [C1]`): recipient-anonymous slots
  wrapping `(C1, K_C1)` for `[Oak, Pine, Volunteer V]` + encrypted roster.
- `C1` (`encryption = enc-1`, `compression = none`, `links = [R1]`): encrypted
  payload `{ data_root: Keyed(R1, K_R1), parents: [], message: "Initial" }`.
- `R1` (`encryption = enc-1`, `links = [N_a, N_b1]`), `N_b1` (`links = [L_1,
  L_q]`).

**Offline revocation and edit on Oak (`peer_requests_total == 0`):**

1. Oak decrypts `E1`'s encrypted roster locally and removes `PK_V`. *(If `V`
   had also held a `PublisherKey`, Oak and Pine author `PolicyRecord(
   policy_seq = 1, min_head_seq = 1)` removing `V`'s publisher key and co-sign
   its `PolicyEndorsement`, so the next head publishes at `(policy_seq = 1,
   seq = 1)` — strictly superseding every epoch-0 head even if `V` had tried
   to exhaust `seq = u64::MAX`.)*
2. Oak writes edited leaf `L_2` (fresh random `K_L2`), new subtree `N_m` (fresh
   `K_Nm`), `N_b2` (fresh `K_Nb2`, reusing `Keyed(L_q, K_Lq)`), and `R2` (fresh
   `K_R2`, reusing `Keyed(N_a, K_Na)`).
3. Oak writes `C2` encrypted under fresh random `K_C2` (`compression = none`,
   visible `links = [R2]`):
   - Encrypted payload: `{ data_root: Keyed(R2, K_R2), parents: [Bare(C1)],
     committed_at: None, message: "Correct leaf L_1; revoke volunteer V",
     author: Signed(PK_author_oak, sig) }`.
4. Oak writes `E2` (`encryption = none`, visible `links = [C2]`): anonymous
   wrapped slots of `(C2, K_C2)` for `[Oak, Pine]` only (omitting `PK_V`,
   optionally padded with indistinguishable decoy slots per
   [ADR 0012](./0012-threat-model-and-privacy-goals.md)) + updated encrypted
   roster, then flushes locally (`SAVED LOCALLY ONLY`).

**Online Tor-only publish inside the Private Community pool:**

Oak signs `SignedHead(policy_seq = 0, seq = 2, target_cid = E2, prev_head_hash
= H(Head_1), history_index = None, valid_until = Some(T2))` (or `(policy_seq =
1, seq = 1)` if `PolicyRecord(1)` rotated out `V`'s publisher key) and pushes
`(L_2, N_m, N_b2, R2, C2, E2, Head_2)` as one folded publication event over a
**fresh isolated outbound Tor circuit** through a random private-pool
**stem/relay peer** with timing jitter (`direct_tcp_dials == 0`,
`outsider_private_leak_count == 0`).

**Exact outcomes by actor:**

| Actor | What they observe | What is cryptographically guaranteed |
| --- | --- | --- |
| **Untrusted blind helper (inside private pool)** | `Head_2 ((0, 2) or (1, 1), target=E2)` -> `E2 (links=[C2])` -> `C2 (links=[R2])` -> `R2 (links=[N_a, N_b2, N_m])` | Verifies signatures & CIDs and replicates the full `E2 -> C2 -> R2` edition with zero keys; learns **zero** commit message, author, author signature, timestamp, parent `C1`, reader IDs, or decryption keys. |
| **Public Commons / outsider** | Nothing | `outsider_private_leak_count == 0` (head, envelopes, and CIDs never leave the private pool). |
| **Revoked volunteer `V`** | Even if `V` obtains `Head_2` and raw bytes of `E2, C2, R2, N_b2, L_2, N_m` | Cannot unwrap any slot in `E2`; learns **zero** bytes of `C2`'s message, author, parents, or `R2`/`L_2`/`N_m`. Replaying `Head_1` (`(0, 1)`) to Pine fails with `HeadRejection::Rollback` (`(0, 1) < (0, 2)` or `< (1, 1)`). |
| **Authorized branch Pine** | Fetches `Head_2` + `{E2, C2, R2, N_b2, L_2, N_m}` (reusing local `L_q, N_a`) | Verifies `Head_2`, unwraps `(C2, K_C2)` automatically with `SK_Pine`, decrypts `C2`, verifies `C2.links == [R2]` and Oak's encrypted `author` signature, blocks any confidentiality downgrade, and reads `R2` offline thereafter. |

*(Eager revocation variant: If Oak also re-encrypts `N_a -> N_a'` under fresh
`K_Na'` in `R2`, keeps `C2.parents = [Bare(C1)]` and `history_index = None`,
and cooperating private-pool hosts unpin `E1`, Scenario 2's mark-and-sweep GC
cleanly deletes `E1`, `C1`, `R1`, `N_b1`, `L_1`, and `N_a` while
`evaluate_completeness(E2)` remains `CompleteCopy`.)*

## Workspace placement, implementation audit, and rollout

### Crate responsibilities under ADR 0007

| Crate | `kind` / `runtime` | Responsibilities under this ADR |
| --- | --- | --- |
| **`collective-object`** | `contract` / `no_std` | Pure types, canonical wire codecs (draft `0x80..=0xFE` first; durable `0x01..=0x7F` once frozen), and clock-free validation for `CollectionId`, `Commit`, `CommitParentRef`, `CommitAuthor`, `HistoryIndex`, `PolicyFormatSpec`, `PolicyRecord`, `PolicyEndorsement`, `SignedHead`, `EquivocationProof`, `ConcurrentHeadConflict`, `PolicyEquivocationProof`, `GovernanceForkConflict`, `verify_commit_links`, `verify_policy_chain`, `verify_signed_head`, `classify_head_conflict`, `classify_policy_conflict`, and `evaluate_head_freshness(head, now_unix_secs)`. |
| **`collective-storage`** | `contract` / `deterministic` | Standardized `MetadataNamespace` constants (`collection.policies`, `collection.heads`, `collection.equivocations`, `collection.local_commits`, `collection.petnames`, `collection.history_pins`), deterministic object-CID enumeration on `LocalStore` for GC sweeping, and deterministic mark-and-sweep unreachable-CID computation over pinned roots (aborting sweep on `UnknownChildren`, preserving `pinned_eviction_count == 0`). |
| **`collective-host`** | `implementation` / `deterministic` | Schema-agnostic commit writer/reader/history walker (`write_commit`, `read_commit`, `walk_commit_history`), history-withholding enrollment guard, edition-retirement GC orchestration, mutable head/policy state machine (`(accepted_policy_seq, accepted_policy_cid)` continuity enforcing per-epoch `PolicyFormatSpec` before fork classification with `PolicyEndorsement` signer merging, lexicographic `(policy_seq, seq)` validation with duplicate-body signer retention, `latest_verified_head` vs `active_readable_head`, equivocation quarantine, complete-candidate-set disjoint-quorum head & governance fork tracking with bounded staged merges, full verified canonical head body retention across `Superseded`, and reader commit/roster/metadata resolution audit), and canonical peer wire operations exchanging `SignedHead`, `PolicyRecord`, `PolicyEndorsement`, `EquivocationProof`, `PolicyEquivocationProof`, and `GovernanceForkConflict` strictly within each collection's privacy scope. |
| **`spec/formats/` & `spec/vectors/`** | Language-neutral assets | Byte-level specifications and valid/boundary/malformed binary test vectors (draft for Stage 2 simulation; frozen durable specs verified by an independent second-language implementation per [ADR 0004](./0004-implementation-language-and-stored-formats.md)). |

### Audit of current codebase behavior

Distinguishing decided architecture from implemented behavior
([docs/AGENTS.md](../AGENTS.md)): as audited against `main` (`c3f836f`,
immediately after `#65` generalized `collective-host` to pure Merkle DAG
operations, with `#58`'s temporary draft commit not yet merged on `main`):

- **Already aligned:** `collective-object` implements `#![no_std]` `Cid`,
  `ObjectEnvelope`, `PayloadCodecHeader`, `ObjectKey`, `ObjectRef`,
  schema-agnostic `AccessEnvelope` (which wraps `C_i` with zero struct
  changes), `FormatPolicy`, and six-step decoding with downgrade rejection.
  `collective-storage` implements bare-`Cid` `LocalStore`, `MetadataNamespace`,
  pin protection, and `inspect_link_graph` / `evaluate_completeness` (which
  already handles `UnknownChildren` and ignores opaque payloads).
  `collective-host` exposes schema-agnostic DAG read/write/publish/traversal
  APIs and read-only `HostPeerHandler` dispatch.
- **Concrete gaps requiring follow-up implementation / true-up:**
  1. `collective-object` does not yet define `Commit`, `CommitParentRef`,
     `CommitAuthor`, `HistoryIndex`, `CollectionId`, `PolicyFormatSpec`,
     `PolicyRecord`, `PolicyEndorsement`, `SignedHead`, `EquivocationProof`,
     `ConcurrentHeadConflict`, `PolicyEquivocationProof`,
     `GovernanceForkConflict`, or their canonical wire codecs and pure
     verification helpers (nor their draft spec/vectors under `spec/`).
  2. `collective-storage`'s `LocalStore` trait does not yet expose
     deterministic stored-object CID enumeration (`list_object_cids`) or a
     mark-and-sweep GC helper and standardized collection metadata namespaces
     needed to retire `C1`/`R1` cleanly.
  3. `collective-host` does not yet implement commit write/read/history-walk
     orchestration, the history-withholding enrollment guard, edition-
     retirement GC, the mutable-head / policy-continuity / conflict state
     machine (including pre-classification `PolicyFormatSpec` enforcement,
     duplicate-body signer retention, complete-candidate-set resolution with
     bounded staged merges, full canonical head body retention on
     supersession, and reader commit/roster/metadata reconciliation auditing),
     or peer wire operations for exchanging `SignedHead`, `PolicyRecord`,
     `PolicyEndorsement`, and conflict-proof records.
  4. Any Stage 2 draft commit introduced ahead of full Step 3 cryptography
     (such as `#58`) must conform to this record's core invariants:
     `Commit.links == [data_root.cid()]`, `parents: Vec<CommitParentRef>`
     (`0..=N`, outside `links`), optional advisory `committed_at` with zero
     wall-clock reads, `E_i -> C_i -> R_i` wrapping for private editions, and
     identifiers isolated strictly in the `0x80..=0xFE` draft namespace.

### Scorecard alignment (ADR 0008 and ADR 0012)

- **Stage 2 (`storage_gb_per_useful_gb`, `edit_propagation_time_s`, and
  `head_discovery_time_s`):** Payload-only `parents` lets Stage 2 retirement
  scenarios reclaim `C1`/`R1` immediately, keeping GC lag visible in
  `storage_gb_per_useful_gb`. Once Step 2 discovery/gossip lands,
  `head_discovery_time_s` measures elapsed virtual seconds from `t_edit` until
  online subscribed branches verify `SignedHead(seq + 1)` and resolve `C2`/`E2`.
- **Stage 3 (`outsider_private_leak_count == 0`, `wire_key_or_pin_leak_count ==
  0`, `publisher_origin_traceability_rate`):** Private `SignedHead`,
  `PolicyRecord`, `PolicyEndorsement`, and conflict-proof (`EquivocationProof`,
  `PolicyEquivocationProof`, `GovernanceForkConflict`) exchanges stay strictly
  inside the collection's invitation-only pool, never carry `ObjectKey` bytes,
  and fold `(new objects, C2, E2, SignedHead)` into one Tor stem-relayed
  publication event.

## Alternatives considered

| Decision area | Chosen approach | Main alternative(s) | Why the chosen approach won |
| --- | --- | --- | --- |
| **Commit placement** | Separate parallel `Commit` Merkle DAG pointing to `data_root` | Embed commit header inside data root `R_i` | Keeps `Commit` 100% schema-agnostic, preserves content-only `R1` CIDs across metadata changes, cleanly separates subtree delegation (`B1`) from history, and allows encrypting commit metadata independently |
| **Parent retention & GC** | `Commit.links == [data_root.cid()]`; `parents` strictly in payload + optional separate `HistoryIndex` | Put `parents` in `Commit.links`; or payload-only `parents` with zero blind archival option | Putting `parents` in `links` forces infinite history retention and breaks eager revocation; payload-only alone leaves blind archival hosts unable to bootstrap private history without read keys |
| **Private envelope composition** | `E_i` wraps `(C_i, K_Ci)` and `C_i` wraps `Keyed(R_i, K_Ri)` (`E_i -> C_i -> R_i`) | `E_i` wraps `R_i` while leaving `C_i` unencrypted; or two separate envelopes for `C_i` and `R_i` | Unencrypted `C_i` leaks commit messages, authors, timestamps, and parent pointers to untrusted hosts; two envelopes double slot overhead and risk desynchronization; `E_i -> C_i -> R_i` adds zero `AccessEnvelope` changes and replicates atomically |
| **Mutable head authority** | Self-certifying `CollectionId = H(GenesisPolicy)` + canonical signature-free `PolicyRecord` with authenticated `PolicyFormatSpec` and detached `PolicyEndorsement` (governance) / `SignedHead` (publishers) + local petnames | Single raw public key as collection ID; embedding governance signatures inside immutable `PolicyRecord` CIDs; letting local writer hash defaults determine `policy_cid`; DNS/central naming server; or global blockchain/BFT consensus | Single raw key prevents multi-steward recovery; embedding signatures or relying on host-local ADR 0009 hash defaults causes equivalent quorum subsets (`A+B` vs `A+C`) or mixed `H1`/`H2` steward hosts to produce divergent policy CIDs and false freezes; DNS/central servers violate [ADR 0001](./0001-decentralized-local-first-storage.md); global consensus breaks offline local-first work |
| **Head freshness & freeze defense** | Soft optional `valid_until` deadline surfacing `STALE HEAD WARNING` without invalidating signatures | Hard read lockout on expiry; or no freshness window at all | Hard expiry bricks surviving community archives if the founding publisher vanishes; zero freshness window leaves active readers blind to prolonged freeze attacks |
| **Conflicting heads & policies** | Order heads by `(policy_seq, seq)`; enforce `PolicyFormatSpec` before checking policy continuity against canonical `accepted_policy_cid` (freezing `PolicyEquivocationProof` / `GovernanceForkConflict` until out-of-band recovery); retain newly verified signer evidence on duplicate head and policy bodies; resolve `ConcurrentHeadConflict` over the complete retained candidate set (retaining full verified canonical head bodies across supersession until commit/roster/metadata audit completes, with bounded staged merges when tips exceed `max_commit_parents`) | Globally monotonic `u64` head `seq` only; discarding duplicate-body signatures as no-ops; retaining only `(head_hash, target_cid)` across supersession; two-candidate-only resolution; or silently tie-breaking conflicts by lowest/highest CID hash | Global `u64` lets a compromised publisher exhaust recovery at `u64::MAX`; discarding duplicate-body signatures makes equivocation detection order-dependent; retaining only `(head_hash, target_cid)` discards `valid_until`/`history_index` needed to audit metadata reconciliation; two-candidate-only resolution can silently drop a third tip or revocation under `1-of-3`+ policies; silent tie-breaking enables undetected split-view attacks |

## Costs, limitations, compatibility, and when to revisit

**Costs and limitations accepted:**

- **One additional object per committed edition:** Every edition writes one
  small `Commit` object (`C_i`) above `R_i`, adding one extra object lookup on
  cold open (`E_i -> C_i -> R_i`) — minimal latency and byte overhead in
  exchange for schema-agnosticism, encrypted commit metadata, and stable `R_i`
  citations.
- **No global linearizability without consensus:** Without a central sequencer
  or global blockchain, two partitioned branches can observe different heads
  until reconnected, and a reader isolated behind a total network eclipse
  cannot prove that no newer head exists elsewhere (bounded by multi-path peer
  diversity and soft `valid_until` staleness warnings).
- **Opt-in archival metadata visibility:** Collections enabling `HistoryIndex`
  expose the list of archived `C_i`/`E_i` CIDs to blind hosts (still zero
  plaintext, commit messages, authors, or keys); high-sensitivity collections
  leave `history_index = None`.
- **Heartbeat overhead for quiet active collections:** Living collections that
  declare tight `valid_until` freshness windows must periodically sign a small
  heartbeat `SignedHead` even during quiet periods, or readers will see an
  honest `STALE HEAD WARNING`.
- **Governance quorum loss strands the mutable head:** If a community loses
  more than `n - t` governance keys (and its offline break-glass recovery
  shares), it can no longer rotate `PolicyRecord` under the original
  `CollectionId` — though every verified immutable edition (`C_i`, `R_i`)
  remains readable and verifiable forever, and stewards can fork the last
  edition under a new `CollectionId`.
- **Compromised publisher or `1-of-2` governance backup key:** A stolen
  publisher key can stall automatic head advancement via equivocation or
  `seq = u64::MAX` exhaustion until stewards rotate `PolicyRecord(policy_seq +
  1)` (detected and surfaced, never silently split-viewed and always
  recoverable). Under the default `1-of-2` governance policy, a stolen
  offline backup key can also trigger a `GovernanceForkConflict` that freezes
  automatic advancement until operators confirm the genuine branch out of band
  (communities wanting guaranteed overlapping-signer attribution choose
  `t > n / 2` governance such as `2-of-3`).
- **History-withholding enrollment on keyed ancestry:** Enrolling a reader who
  must not see pre-join history into a collection whose current commit carries
  `CommitParentRef::Keyed` requires writing one new `Commit` object over the
  unchanged data root `R_k` (replacing `Keyed` with `Bare` parents) rather than
  rewrapping `E_k` alone — adding one small commit object while still reusing
  `R_k` with zero data-object rewrites.

**Compatibility impact.** Nothing in this record modifies existing `Cid`,
`ObjectEnvelope`, `PayloadCodecHeader`, `ObjectRef`, or `AccessEnvelope` wire
formats ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md),
[ADR 0003](./0003-storage-objects-and-application-entities.md),
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md),
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
`Commit`, `HistoryIndex`, and `PolicyRecord` are ordinary stored objects.
[ADR 0016](./0016-application-entity-schemas.md) replaces the planned
registered one-byte entity types with namespace-qualified names. Rebuild
draft data written with retired serialization `0x81` from the original
inputs. Never convert it on read.
Changing the stored bytes changes their CIDs and, for genesis, the
`CollectionId`. Sign the new identifiers rather than reusing signatures.
Other identifier registries and detached record formats are unchanged.
`PolicyEndorsement` and `SignedHead` are bounded protocol records stored in
`LocalStore` metadata (`collection.policies` and `collection.heads`). The
amendment to [ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md)
is strictly additive, keeping frozen citation links, envelope links, bearer
grant files, and public capability bundles fully compatible.

**Revisit this decision if:**

- Stage 2/3 multi-writer branch and merge workflows show that collections
  frequently need named concurrent branches (such as `main` and `draft-*`
  sub-heads under one `CollectionId`) rather than single-head plus
  multi-parent merges, warranting a branch-scoped extension to `SignedHead`;
- Long-lived archives undergo hundreds of `PolicyRecord` rotations, making
  linear `GenesisPolicy -> PolicyRecord(k)` verification costly for newcomers
  and warranting periodic signed policy-chain checkpoints;
- Human usability trials under Stage 4 show that `STALE HEAD WARNING` creates
  alert fatigue on slowly changing library archives, warranting refined default
  `valid_until` policies or distinct "active" vs. "archival" freshness profiles;
  or
- High-sensitivity communities need stronger external anti-equivocation
  guarantees against targeted eclipse attacks, warranting opt-in community
  witness co-signing (`witness_signatures` on `SignedHead`) as an additive
  schema version (`head_version` v2) without centralizing Collective.
