---
title: Read access control, key distribution, and revocation
description: How Collective grants, delegates, and revokes read access to encrypted editions and subtrees offline without host keys or a central gatekeeper.
author: Collective contributors
ms.date: 2026-12-30
ms.topic: reference
keywords:
  - adr
  - access-control
  - encryption
  - keys
  - revocation
  - capabilities
estimated_reading_time: 15
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - Networking
---

## Decision summary

Use a **two-tier read access architecture** that combines **capability-linked
object graphs** (where each encrypted parent embeds the decryption key for each
encrypted child it links to) inside opaque entity payloads with
**content-addressed access envelopes (lockboxes)** at collection and delegation
roots, preserving
[ADR 0003](./0003-storage-objects-and-application-entities.md)'s host-versus-
reader boundary and
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)'s composable
codec pipeline:

1. **Keep bare `Cid` for hosts and visible links; put `ObjectRef` inside
   application entity payloads only.**
   - A bare content identifier (`Cid`,
     [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)) is the
     *only* reference type permitted in visible object `links`
     ([ADR 0003](./0003-storage-objects-and-application-entities.md)), local
     storage (`LocalStore`), peer transport (`PeerTransport`), sharding, prefix
     trees, discovery announcements, placements, commitments, and garbage
     collection. Hosts never receive, parse, or retain decryption keys.
   - Inside entity payloads, every navigable child reference uses a tagged
     **`ObjectRef`**:
     - `ObjectRef::Public { cid }`: carries zero key bytes and references an
       unencrypted object (`encryption = none`).
     - `ObjectRef::Keyed { cid, key }`: a **read capability** (a `Cid` paired
       with that object's symmetric decryption key, wrapped in an opaque,
       redacted `ObjectKey` type) referencing an encrypted object
       (`encryption != none`).
   - Non-required entity mentions that must not grant read permission (such as
     a book mentioning a separate restricted atlas) store a bare `Cid`, never
     `ObjectRef::Keyed`.
2. **Wrap private edition and delegation roots in immutable,
   recipient-anonymous access envelopes.**
   - Public-domain collections use `encryption = none` and `ObjectRef::Public`
     with no access envelope and zero key overhead.
   - Private collections publish an **access envelope** (`E1`, `E2`, ...) — an
     ordinary stored object whose outer `payload_codec` uses
     `encryption = none` and whose visible `links` include the target edition
     root (`[R1]`, plus any optional subgroup envelopes). Because `E1` is an
     ordinary object linking to `R1`, hosts verify, replicate, shard, and
     retain `E1` alongside `R1` without keys, and authorized readers open `R1`
     completely offline. Citations continue to name `R1`
     ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)), so
     changing who may read an edition (`E1` -> `E1'`) never alters `R1`'s CID.
   - Each recipient slot inside an access envelope wraps `(target_cid,
     target_key, optional_epoch_parameters)` to one authorized reader's public
     key (or a subgroup/role public key) using **key-private
     (recipient-anonymous)** public-key wrapping (revealing no recipient
     identity or static public key), sorted canonically by opaque slot bytes
     and binding `target_cid` as **associated data** (unencrypted context
     authenticated by the encryption tag). Hosts and outsiders never see
     cleartext user names or static recipient public keys, and cannot
     transplant a slot to another object.
   - An optional encrypted **reader roster** inside the access layer (whose
     decryption key is wrapped only for authorized editors, or for all members
     in equal-peer collections — never readable by hosts or read-only guests)
     lets any authorized editor add or remove readers and author `E2` offline
     without contacting a central server.
   - Large reader sets scale through optional **subgroup/role envelopes**
     (capped at two levels of nesting: edition envelope -> subgroup envelope ->
     reader key) and sharded slot lists
     ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)), avoiding
     interactive group key agreement.
   - One-off subtree delegation works either by publishing a scoped access
     envelope (`E_B1` linking `[B1]`) or by sharing the subtree's
     `ObjectRef::Keyed` capability directly out of band (over a separate
     private channel).
3. **Provide lazy forward revocation by default, with optional eager
   re-encryption.**
   - On immutable storage, revocation means **forward revocation**: omitting a
     revoked reader from `E2` and encrypting every newly created or modified
     object (`P2`, `B2`, `R2`) under fresh keys cuts the revoked reader off
     from all future editions, edits, and newly added subtrees.
   - **Lazy revocation (default):** Unchanged objects (`Q`, `A`) are reused as
     is by copying their existing `ObjectRef::Keyed` into `B2` and `R2`,
     preserving cross-edition structural sharing and historical citations.
   - **Eager re-encryption (optional):** When a community must also cut off a
     revoked reader from an unchanged sensitive subtree (`A`) they may not yet
     have downloaded — and is willing to retire older editions — the publisher
     re-encrypts `A` into `A'` under fresh keys in `R2` and participating
     hosts drop `R1` and `A`, requiring zero format changes.
4. **Default private writes to fresh random per-object keys; scope any opt-in
   convergent encryption to a revocable epoch secret.**
   - Key generation remains strictly write-side
     ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)). Fresh
     random per-object keys (sourced from injected randomness per
     [ADR 0004](./0004-implementation-language-and-stored-formats.md) and
     [ADR 0005](./0005-deterministic-simulated-network.md)) preserve full
     cross-edition reuse (`Q`, `A`) while preventing revoked former members —
     or curious authorized readers — from confirming or brute-forcing
     low-entropy edits (`"1890"` -> `"1891"`).
   - If a later decision adds opt-in **convergent encryption** (deriving keys
     deterministically from content to deduplicate independent writes), its
     convergence secret must be scoped to a revocable **epoch** wrapped inside
     the access envelope and rotated on every revocation — never a static
     deployment-wide secret retained by revoked writers.
5. **Enforce reference/codec agreement, safe writer defaults, and the Stage 1
   crate contract early.**
   - Readers enforce
     [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)'s
     six-step decoding pipeline and reject any `ObjectRef::Keyed` pointing to
     an object whose `payload_codec` declares `encryption = none`, preventing
     silent confidentiality downgrades. Relying on
     [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)'s
     **key-committing authenticated encryption with associated data (AEAD)**
     requirement also prevents a malicious publisher from placing two different
     keys for the same `target_cid` into different slots of `E1` so two readers
     verify one citation yet decrypt different plaintexts.
   - Writers should default to `compression = none` on encrypted metadata
     objects that carry `ObjectRef::Keyed` capabilities (such as collection
     roots, books, and directory nodes), while continuing to compress leaf
     content chunks normally. This remains a writer default rather than a
     codec-layer restriction.
   - Place `ObjectRef`, `ObjectKey`, and `AccessEnvelope` data types in
     `collective-object` (`contract`, `#![no_std]` with `alloc` per
     [ADR 0007](./0007-workspace-layout-and-dependency-rules.md)) before Stage
     1 entities spread across crates, so real key-committing AEAD and
     public-key wrapping land in Step 3 without rewriting entity graphs or host
     crates.

**Scope and exceptions.** This record governs read access control, payload
reference shapes, subtree delegation, and revocation for immutable editions
across Collective's storage, filesystem, versioning, and networking subsystems.
Working drafts and local host databases outside immutable editions are
excluded. Concrete key-committing AEAD and public-key wrapping
(key-encapsulation) algorithms, optional convergent key derivation algorithms,
canonical byte-level wire encodings and test vectors
([ADR 0004](./0004-implementation-language-and-stored-formats.md)), mutable
collection naming and signed edition heads, write/membership-change
authorization and concurrent membership merges, and peer transport
authentication are separate decisions (Step 3 and later). No runtime
implementation is added by this record.

Status: Accepted; amended 2026-12-30 by
[ADR 0035](./0035-private-saves-and-adaptive-compression.md)

*ADR 0035 requires reviewed post-quantum-capable recipient key
distribution for the first general-purpose release. Writers compress
eligible content before encryption, skip dense inputs and keep
`compression = none` on key-bearing metadata. Algorithm selection
remains separate.*

## Problem and constraints

In the
[library example](./0001-decentralized-local-first-storage.md#when-a-branch-goes-offline),
a community library maintains both **public-domain collections** (readable
by anyone without keys)
and **private collections** (such as restricted local manuscripts or patron
drafts) replicated across volunteer branches that must not be able to read
them.

Now suppose a volunteer `V` has read access to private edition `R1` (holding
town history `B1` with pages `P1` and `Q`, plus atlas `A`). Later, `V` leaves
the project. Before edition `R2` is published with a corrected page 7 (`P2`,
`B2`, `R2`) and new restricted manuscripts, the library needs four things at
once:

1. **Zero host keys:** Volunteer hosts continue verifying, sharding, serving,
   and garbage-collecting `R1` and `R2` using only visible child CIDs
   ([ADR 0003](./0003-storage-objects-and-application-entities.md)).
2. **Offline continuity:** Remaining authorized branches keep reading and
   verifying retained editions — and staging edits or revocations — offline,
   without contacting a central gatekeeper or key server
   ([ADR 0001](./0001-decentralized-local-first-storage.md)).
3. **Scoped delegation:** The library can lend read access to one private book
   (`B1`) to a visiting researcher without exposing the restricted atlas (`A`)
   or the rest of `R1`.
4. **Practical revocation without disproportionate complexity:** Departed
   volunteer `V` is cut off from `R2` and all future editions without forcing
   manual out-of-band key sharing to every remaining branch, rewriting 10 GB of
   unchanged data, or embedding a heavy online consensus protocol.

### What revocation can and cannot mean on immutable storage

Because stored objects are immutable and content-addressed
([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)) and copies live
on autonomous machines
([ADR 0001](./0001-decentralized-local-first-storage.md)), Collective must be
honest about the boundary between physical impossibility and achievable
security:

- **Physically impossible (retroactive erasure):** No cryptographic design can
  erase plaintext or decryption keys that `V` already downloaded and saved
  while authorized for `R1`, nor force an uncooperative host to delete raw
  ciphertext bytes it already holds.
- **Achievable — forward revocation:** Cutting `V` off from every future
  edition (`R2` onward), every modified path (`P2`, `B2`, `R2`), and every
  newly added subtree or manuscript. Even if `V` operates a volunteer storage
  host and receives the raw bytes of `R2`, `B2`, and `P2`, `V` cannot decrypt
  them.
- **Achievable — lazy versus eager handling of unchanged objects:**
  - Under **lazy revocation** (re-key on write), unchanged objects (`Q`, `A`)
    remain encrypted under their `R1` keys and are reused directly in `R2`. If
    `V` kept the keys from `R1`, `V` retains access to `Q` and `A` — the exact
    same unchanged objects `V` was already authorized to read in `R1` — while
    remaining branches avoid re-encrypting and re-downloading gigabytes of
    unchanged content and preserve `R1` citations.
  - Under **eager re-encryption**, an owner explicitly writes fresh encrypted
    copies of unchanged sensitive objects (`A` -> `A'`) under new keys for
    `R2`. Eager re-encryption prevents `V` from reading `A'` *if* `V` never
    fetched `A` before revocation **and** the old ciphertext `A` is deleted
    from reachable hosts (which sacrifices historical citation `R1` and only
    applies to hosts willing to drop `R1`).

An access-control architecture should make lazy forward revocation automatic
and cheap, while letting owners perform eager re-encryption on sensitive
subtrees whenever that trade-off is justified — without changing stored object
formats.

## Comparing access-control architectures

We evaluated four architectural families against Collective's local-first,
offline, immutable-DAG constraints and `#![no_std]` cross-language specification
budget ([ADR 0004](./0004-implementation-language-and-stored-formats.md),
[ADR 0007](./0007-workspace-layout-and-dependency-rules.md)):

| Criterion | Pure capability links (`(Cid, Key)` only) | Two-tier: capability DAG + access envelopes (chosen) | Hierarchical / ratcheted subtree keys or epoch keyrings | MLS / TreeKEM, proxy re-encryption, or online key server |
| --- | --- | --- | --- | --- |
| Offline reads & offline edits | Full | Full (envelopes replicate with editions; encrypted roster enables offline revocation) | Partial (reverse ratchets break on concurrent offline forks) | Poor (online delivery service, proxy quorum, or key server required) |
| Subtree delegation (`B1` without `A`) | Trivial: share `(B1, K_B1)` | Trivial: scoped envelope `E_B1` or direct `(B1, K_B1)` | Hard for epoch keyrings (`B1` and `A` share epoch key); fragile for path-derived keys | Complex (requires per-subtree group or proxy policy) |
| Forward revocation (`R1` -> `R2`) | Manual out-of-band redistribution of `(R2, K_R2)` to every remaining reader | Built-in: omit `V` from `E2`; remaining branches unwrap `K_R2` automatically | Complex (keyring grows with epochs, or re-keying `B2` breaks reuse of `Q`) | Strong (MLS adds post-compromise security), but conflicts with archival reads |
| Cross-edition reuse (`Q`, `A`) | Full (copy `(Cid, Key)`) | Full (copy `ObjectRef::Keyed`; optional eager re-encryption supported) | Broken by top-down KDFs when parent rotates keys; requires fallback key lists | Depends on underlying object keying |
| Public collections (`encryption = none`) | Needs tagged ref to avoid empty-key ambiguity | Zero key overhead (`ObjectRef::Public`, no envelope) | Extra epoch/derivation framing unless tagged | Unnecessary protocol machinery |
| Metadata privacy | No recipient list stored | Recipient-anonymous slots (only upper-bound slot count visible; optionally padded) | Epoch IDs leak object age and revocation count on every object | Delivery/key server or group state sees membership unless heavily masked |
| Specification & `#![no_std]` complexity | Very low | Low (standard AEAD + public-key wrapping; pure `#![no_std]` data model) | Medium (parent-key threading, keyring accumulation, nonce rules) | Very high (stateful ratchet trees, threshold quorums, or central server ops) |

### 1. Pure capability links (`(Cid, Key)` alone)

Embedding `(Cid, Key)` pairs in parent payloads is remarkably clean inside an
immutable DAG: traversal needs zero group state, sharing `(B1, K_B1)` unlocks
exactly `B1`'s subtree and nothing beside or above it, and `B2` reuses `Q`
simply by copying `(Q, K_Q)`.

Used **alone**, however, pure capabilities leave a painful operational gap:
there is no in-band mechanism for recipient management or forward revocation.
When volunteer `V` leaves and Branch 1 publishes `R2`, Branch 1 cannot publish
`(R2, K_R2)` on a shared collection feed without handing `K_R2` to `V` too —
meaning someone must distribute `(R2, K_R2)` manually out of band to every
remaining branch after every revocation. Worse, systems that use one bare
`(Cid, Key)` struct everywhere easily leak decryption keys into host-side
records (such as shard indexes, placements, commitments, and peer
announcements), directly violating
[ADR 0003](./0003-storage-objects-and-application-entities.md).

Collective keeps the strength of capability references inside encrypted entity
payloads (`ObjectRef::Keyed`), forbids them from every host-facing interface,
and closes the revocation gap with access envelopes at collection roots.

### 2. Two-tier indirection: capability DAG plus access envelopes (chosen)

Splitting access control into two small, composable layers solves both root
distribution/revocation and interior subtree traversal cleanly:

- **Tier 1 — Access envelopes (at collection and delegation roots):** An
  **access envelope** (`E1`) is an ordinary immutable stored object
  (`encryption = none` on the outer object, visible `links = [R1]`) holding
  **recipient-anonymous wrapped slots**. Each slot encrypts `(R1, K_R1)` (plus
  any optional epoch parameters) to one authorized reader's public key, binding
  `R1` as associated data so a slot cannot be transplanted to another root.
  - Because `E1` is content-addressed and links to `R1`, hosts replicate and
    garbage-collect `E1` and `R1` together with zero special-casing and zero
    keys.
  - Because `R1` is independent of `E1`, researchers still cite `R1`
    ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)). Adding a
    new branch to an existing edition writes `E1'` linking to the exact same
    `R1` without changing `R1`'s CID or touching a single book object.
  - To avoid leaking membership to storage hosts while still letting authorized
    editors revoke members **offline**, an access envelope may carry an
    optional **encrypted reader roster** (listing authorized reader public keys
    and roles, encrypted under a roster key wrapped for authorized editors or
    members). Hosts see only opaque, canonically sorted slots — never names or
    static public keys — while any offline editor can decrypt the roster,
    remove `V`, and emit `E2`.
  - When a private collection grows from tens of readers to thousands (for
    example, patrons across ten library branches), the *same* access envelope
    format supports one optional level of **subgroup/role envelopes** (such as
    one envelope per branch role key). `E2` then wraps `K_R2` once per branch
    role (~10 slots) and links `[G_east_2, G_west_1, ..., R2]`. Revoking one
    patron in East Branch rotates only East Branch's role key (`G_east_2`) and
    leaves the other nine branches' envelopes untouched. Envelopes with many
    slots split their slot lists across linked child objects
    ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)), and
    nesting depth is capped at two (edition envelope -> optional subgroup
    envelope -> reader key) so traversal remains strictly bounded.
- **Tier 2 — Capability-linked entity payloads (inside the DAG):** Once a
  reader unwraps `(R1, K_R1)` from `E1`, it decrypts `R1` and follows tagged
  `ObjectRef` entries inside each encrypted entity (`ObjectRef::Keyed` for
  private children, `ObjectRef::Public` for public children). Every encrypted
  object is unlocked independently by its own `ObjectKey`: no ancestor keyring,
  no stateful path derivation, trivial single-book delegation, and 100%
  structural reuse of `Q` and `A` across revocations.

### 3. Why we rejected hierarchical/ratcheted subtree keys and epoch keyrings

We evaluated three alternatives that try to avoid storing a key beside each
child CID inside encrypted payloads:

- **Top-down key derivation (`K_child = KDF(K_parent, name_or_salt)` using a
  key derivation function (KDF)):**
  Eliminates child keys inside parent payloads, but **breaks cross-edition
  structural sharing on revocation**. When `V` is revoked and `B2` receives a
  fresh key `K_B2`, deriving page 8's key from `K_B2` produces a different key
  than `K_Q` (which was derived from `K_B1`). `B2` then cannot reuse `Q`
  without either re-encrypting `Q` (and the 10 GB atlas `A`!) or falling back
  to storing `K_Q` explicitly — which collapses back into `ObjectRef::Keyed`.
- **Reverse-temporal ratchets (deriving historical edition keys from newer
  edition keys):** Precomputing a reverse hash chain lets newer readers derive
  older keys while preventing revoked readers from stepping forward. However,
  a reverse chain requires a single linear writer holding the precomputed chain
  seed and fails immediately when two offline branches stage concurrent edits
  (`R1 -> R2a` and `R1 -> R2b` under
  [ADR 0001](./0001-decentralized-local-first-storage.md)). In contrast,
  placing an optional `ObjectRef::Keyed(R1, K_R1)` inside `R2`'s encrypted
  history entity (Step 3) gives backward history access when desired, allows
  omitting `K_R1` when new readers should not read older editions, and works
  across arbitrary concurrent offline branches and merges.
- **Shared epoch/subtree keys with an epoch keyring:** Encrypting all objects
  written in epoch 1 under `K_epoch_1` and carrying `[epoch_1: K_epoch_1,
  epoch_2: K_epoch_2, ...]` in `E2` saves ~32 bytes per child reference, but
  **breaks scoped delegation** (`B1` and `A` were both written in epoch 1, so
  handing out `K_epoch_1` to share `B1` exposes `A` unless `B1` is re-encrypted
  under a new CID), grows the keyring monotonically across revocations, leaks
  an `epoch_id` tag on every stored object, and complicates AEAD nonce safety
  across concurrent offline writers sharing an epoch key. By comparison,
  storing a 32-byte `ObjectKey` inside `ObjectRef::Keyed` costs only ~0.003% on
  1 MiB file chunks (and stays modest on directory tree nodes) while keeping
  every object self-contained and independently delegable.

### 4. Why we rejected MLS/TreeKEM, proxy re-encryption, and online key servers

- **Group key agreement (MLS / RFC 9420 / TreeKEM):** MLS provides logarithmic
  update cost (`O(log N)`) and strong **post-compromise security** (recovering
  confidentiality automatically after a member's key is compromised) for
  dynamic messaging groups, but relies on a **totally ordered commit stream**
  (a Delivery Service) to keep every member's ratchet tree synchronized and
  deliberately **deletes past epoch keys** for **forward secrecy** (ensuring
  future key theft cannot expose past messages). Collective is neither
  centralized nor ephemeral: disconnected branches stage concurrent offline
  edits without consensus
  ([ADR 0001](./0001-decentralized-local-first-storage.md)), and researchers
  must verify and read archived edition `R1` offline years later
  ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)). Implementing
  stateful ratchet trees across independent cross-language verifiers
  ([ADR 0004](./0004-implementation-language-and-stored-formats.md)) in a
  `#![no_std]` format layer would add massive complexity for benefits that
  archival storage cannot safely use. (If a specialized real-time application
  built atop Collective ever negotiates a subgroup key via MLS off-band, that
  subgroup key plugs cleanly into Collective's access envelope without changing
  stored objects.)
- **Proxy re-encryption (PRE) and threshold re-encryption:** Re-encryption
  delegates access checks to online proxies that transform keys from owner to
  reader. This breaks offline reads
  ([ADR 0001](./0001-decentralized-local-first-storage.md)) whenever proxies
  are unreachable, fails under single-proxy collusion with `V`, and under
  threshold PRE (`t`-of-`n` proxies) introduces an online committee and key
  resharing protocol — all just to guard small root keys that simple public-key
  wrapping already protects offline.
- **Online key servers / DRM gatekeepers:** Centralizing key release makes the
  key server a single point of failure and a trusted custodian. If the original
  library host disappears, every surviving copy across volunteer branches
  becomes permanently unreadable, directly violating Collective's
  [project goals](../../README.md#our-goals) and
  [ADR 0001](./0001-decentralized-local-first-storage.md).

## Walkthrough: public, delegated, and revoked library editions

All three cases below use the same
[town history](./0002-immutable-content-addressed-merkle-dags.md#one-correction-two-editions)
objects (`P1`: `"1890"`, `P2`: `"1891"`, `Q`: page 8, `B1`/`B2`: town history,
`A`: atlas, `R1`/`R2`: collection roots) and follow
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)'s
`payload_codec = (serialization, compression, encryption)` layout.

### Case 1: Public-domain collection read without keys

For a public-domain library collection, every object uses `encryption = none`
and every child reference inside entity payloads uses `ObjectRef::Public`:

| Object | Visible `links` (CIDs only) | `payload_codec` | Payload references | Access envelope needed? |
| --- | --- | --- | --- | --- |
| `P1`, `Q`, `A` | `[]` (or atlas children) | `(ser-1, comp-1, none)` | None (or `Public(...)`) | No |
| `B1` | `[P1, Q]` | `(ser-1, comp-1, none)` | p.7=`Public(P1)`, p.8=`Public(Q)`, related=`Cid(A)` | No |
| `R1` | `[A, B1]` | `(ser-1, comp-1, none)` | town history=`Public(B1)`, atlas=`Public(A)` | No |

- **Reading offline:** Any patron with `R1` and retained objects verifies each
  CID hash, sees `encryption = none`, skips Step 4 of
  [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)'s pipeline,
  and reads the collection with **zero key storage, zero wrapping, and zero
  access envelopes**.
- **Mixed public and private collections:** Because `ObjectRef` is tagged per
  reference, a private collection can safely reference a public-domain atlas
  via `ObjectRef::Public(A)` alongside private books via
  `ObjectRef::Keyed(B1, K_B1)`, deduplicating the public atlas across public
  and private collections with zero re-encryption.

### Case 2: Delegating one private book (`B1`) without exposing the atlas (`A`)

Now suppose `R1` is a **private collection** encrypted with fresh random
per-object keys (`K_R1`, `K_B1`, `K_P1`, `K_Q`, `K_A`). An access envelope `E1`
grants Branch 1, Branch 2, and volunteer `V` access to `R1`:

| Object | Visible `links` (CIDs only) | `payload_codec` | Logical payload (encrypted except `E1`) |
| --- | --- | --- | --- |
| `E1` | `[R1]` | `(ser-1, none, none)` | `target = Cid(R1)`; anonymous wrapped slots of `(R1, K_R1)` for `[PK_B1, PK_B2, PK_V]`; encrypted roster |
| `R1` | `[A, B1]` | `(ser-1, none, enc-1)` | town history=`Keyed(B1, K_B1)`, atlas=`Keyed(A, K_A)` |
| `B1` | `[P1, Q]` | `(ser-1, none, enc-1)` | p.7=`Keyed(P1, K_P1)`, p.8=`Keyed(Q, K_Q)`, related mention=`Cid(A)` *(no `K_A`)* |
| `P1`, `Q`, `A` | `[]` (or atlas children) | `(ser-1, comp-1, enc-1)` | Encrypted page / atlas content |

Notice two details: `B1` records its non-required mention of related atlas `A`
as a bare `Cid(A)` (per
[ADR 0003](./0003-storage-objects-and-application-entities.md), mentions stay
out of `links` too) rather than `ObjectRef::Keyed(A, K_A)`, and key-bearing
interior nodes (`R1`, `B1`) default to `compression = none` because they carry
mostly incompressible `(Cid, ObjectKey)` pairs while leaf content (`P1`, `Q`,
`A`) compresses normally.

Now Branch 1 wants to let a visiting researcher `U` read **only town history
`B1`** — without exposing atlas `A` or the rest of `R1`:

1. **Scoped envelope (preferred for peer distribution):** Branch 1 writes a new
   access envelope `E_B1` with visible `links = [B1]`, `target = Cid(B1)`, and
   one anonymous slot wrapping `(B1, K_B1)` to `PK_U`. Volunteer hosts can
   safely replicate `E_B1 -> B1 -> P1, Q` without any keys.
2. **Direct capability (convenient for one-off private transfer):** Branch 1
   alternatively sends `ObjectRef::Keyed(B1, K_B1)` to `U` over an already
   encrypted channel, with zero new objects written.

**What `U` can and cannot do:**

- **Can do offline:** Unwrap `(B1, K_B1)` from `E_B1` using `SK_U`, verify and
  decrypt `B1`, follow `Keyed(P1, K_P1)` and `Keyed(Q, K_Q)`, verify `B1`'s
  visible links `[P1, Q]`, and read pages 7 and 8 completely offline.
- **Cannot do:** Decrypt `A` or `R1`. Even though `B1` mentions `Cid(A)` — and
  even if `U` fetches `A`'s raw ciphertext from a volunteer host — `B1` carries
  no `K_A`, and `U` has no slot in `E1`. `U`'s reader verifies `A`'s CID hash
  and reports **missing permission**
  ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)).

### Case 3: Revoking volunteer `V` before publishing corrected edition `R2`

Volunteer `V` (who previously unwrapped `(R1, K_R1)` from `E1`) leaves the
project. Branch 1 needs to revoke `V`, correct page 7 (`"1890"` -> `"1891"`),
and add a new restricted manuscript `M` to produce `R2`.

#### Authoring `R2` and `E2` (works completely offline on Branch 1)

1. **Update membership offline:** Branch 1 decrypts `E1`'s encrypted editor
   roster locally and removes `PK_V`, leaving `[PK_Branch1, PK_Branch2]`.
2. **Encrypt new and changed objects with fresh random keys:**
   - Write `P2` (`"1891"`) encrypted under fresh random `K_P2`, and write new
     manuscript `M` encrypted under fresh random `K_M`.
   - Write `B2` encrypted under fresh random `K_B2`, with visible
     `links = [P2, Q]` and payload `p.7 = Keyed(P2, K_P2)`,
     `p.8 = Keyed(Q, K_Q)` (copying `(Q, K_Q)` verbatim without fetching or
     re-encrypting `Q`).
   - Write `R2` encrypted under fresh random `K_R2`, with visible
     `links = [A, B2, M]` and payload `town history = Keyed(B2, K_B2)`,
     `atlas = Keyed(A, K_A)`, `manuscript = Keyed(M, K_M)` (copying `(A, K_A)`
     verbatim without fetching or re-encrypting the 10 GB atlas).
3. **Publish new access envelope `E2`:** Write `E2` with visible
   `links = [R2]`, `target = Cid(R2)`, anonymous wrapped slots of `(R2, K_R2)`
   for `[PK_Branch1, PK_Branch2]` only (omitting `PK_V`), and the updated
   encrypted roster.

#### Exact outcomes for volunteer `V`, remaining branches, and volunteer hosts

| Object | Volunteer `V` (revoked) | Remaining authorized branch (`Branch 2`) | Storage-only volunteer host (no keys) |
| --- | --- | --- | --- |
| `E2` | Can hash-verify `E2` and see link `[R2]`, but **cannot unwrap** any slot (`PK_V` omitted) | Fetches `E2` online; unwraps `(R2, K_R2)` locally with `SK_Branch2` | Verifies `E2`, follows link `[R2]`, replicates intact bytes |
| `R2`, `B2`, `P2`, `M` | **Cannot decrypt** — fresh random keys `K_R2`, `K_B2`, `K_P2`, `K_M` are never exposed to `V`, even if `V` hosts the raw bytes | Fetches only `R2`, `B2`, `P2`, `M` online (skipping local `Q` and `A`); reads and verifies `R2` offline thereafter | Verifies hashes and visible links; reports a complete copy without keys |
| `R1`, `B1`, `P1` | **Still readable** *if* `V` retained `(R1, K_R1)` and holds or can fetch `R1`/`B1`/`P1` (historically authorized) | Still readable offline from retained objects; original citation `R1` intact | Serves `R1` while pinned; reclaims `R1`/`B1`/`P1` once no longer kept |
| `Q`, `A` (unchanged, lazy revocation) | **Still readable** *if* `V` retained `K_Q`/`K_A` (or `(R1, K_R1)`) and fetches `Q`/`A` | Reused locally with **zero re-download and zero re-encryption**; readable offline via both `R1` and `R2` | Stores one shared copy of `Q` and `A` across both editions |

- **Online vs. offline for remaining branches:** While offline, `Branch 2`
  continues reading `R1` (and can stage local edits against `R1`). Once online,
  `Branch 2` pulls `E2` plus only the changed objects (`R2`, `B2`, `P2`, `M`),
  automatically unwraps `(R2, K_R2)` with its existing reader private key
  `SK_Branch2` (no out-of-band key exchange required), and reads both `R1` and
  `R2` offline from that point forward. If `Branch 2` keeps only a shard
  ([ADR 0003](./0003-storage-objects-and-application-entities.md)) covering the
  town history while leaving `A` and `M` to other branches, it fetches only
  `E2`, `R2`, `B2`, and `P2` and still verifies and reads `B2` offline.
- **If the library requires eager re-encryption of `A`:** Suppose `V` never
  downloaded the 10 GB atlas `A` before leaving, and the library wants to deny
  `V` future access to `A` even if `V` saved `K_A`. Branch 1 re-encrypts `A`
  into `A'` under fresh random key `K_A'`, puts `Keyed(A', K_A')` in `R2`, and
  cooperating hosts unpin and garbage-collect `R1` and `A`. No object format,
  host protocol, or reader code changes — only the publisher chooses to rewrite
  `A` and trade away `R1` citation retention on cooperating hosts.

## Payload reference contract for Stage 1 and coordination with ADR 0009

To prevent encryption keys from spreading into host crates — and to prevent
Stage 1 entity schemas from needing an invasive rewrite when real cryptography
lands in Step 3 — Collective fixes the conceptual type boundary now inside
`collective-object` (`kind = "contract"`, `runtime = "no_std"` per
[ADR 0007](./0007-workspace-layout-and-dependency-rules.md)):

```text
Host & network crates (collective-storage, collective-transport, collective-host)
  └── Accepts ONLY bare Cid:
        visible links, object store keys, shard boundaries, prefix trees,
        discovery announcements, placements, commitments, garbage collection

Object & application layer (collective-object + entity crates)
  ├── Cid (ADR 0009: cid_version + hash_algorithm + digest)
  ├── ObjectKey (opaque key material; redacted Debug/Display; zeroized on drop)
  ├── ObjectRef (tagged reference inside entity payloads ONLY)
  │     ├── Public { cid: Cid }                 // 0 key bytes on wire
  │     └── Keyed  { cid: Cid, key: ObjectKey } // encrypted child capability
  └── AccessEnvelope (ordinary object; encryption = none; links include target)
        ├── target_cid: Cid
        ├── slots: canonically sorted anonymous wrapped grants
        ├── subgroup_links: optional child group envelope CIDs (depth <= 2)
        └── roster: optional encrypted editor/reader roster
```

### Type invariants and crate boundaries

1. **No implicit conversion smuggling keys:** `ObjectRef` exposes an explicit
   `.cid() -> &Cid` method used when an entity constructs its ADR 0003 visible
   `links` list and when readers fetch raw object bytes from `LocalStore` or
   `PeerTransport`. Neither `ObjectRef` nor `ObjectKey` appears in any
   host-facing trait or wire message for storage, sharding, discovery,
   commitments, or placements.
2. **Redacted key material:** `ObjectKey` redacts its bytes in `Debug` and
   `Display` formatting so keys never leak into structured logs, crash dumps,
   or simulation traces, and implements memory zeroization on drop (overwriting
   key bytes in memory when freed) when Step 3 adds real cryptography.
3. **Tagged canonical encoding for `ObjectRef`:** In canonical entity
   serialization ([ADR 0004](./0004-implementation-language-and-stored-formats.md)),
   `ObjectRef::Public` serializes with a compact tag and zero key bytes, while
   `ObjectRef::Keyed` serializes with its tag, `Cid`, and `ObjectKey` bytes.
   Using an explicit tag avoids the ambiguity of treating an empty key vector as
   unencrypted and keeps future reference extensions possible if ever needed.
4. **Deterministic `#![no_std]` format layer:** Parsing and validating
   `ObjectRef`, `AccessEnvelope`, and link cross-checks use zero ambient OS
   randomness, wall-clock time, or I/O. Every write-side random input (fresh
   `ObjectKey` values, AEAD nonces, ephemeral wrapping keys, and optional decoy
   slots) enters through injected randomness
   ([ADR 0005](./0005-deterministic-simulated-network.md)).

### Cross-checking `ObjectRef` against ADR 0009's `payload_codec`

During Step 4 (permission and decryption) of
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md#4-distinguishing-unsupported-codecs-corruption-and-missing-permission),
every reader validates that the reference it followed agrees with the target
object's `payload_codec.encryption` slot:

| Reference followed | Target `payload_codec.encryption` | Reader behavior |
| --- | --- | --- |
| `ObjectRef::Public { cid }` | `none` | **Valid:** bypass decryption with zero key overhead and proceed to Step 5. |
| `ObjectRef::Keyed { cid, key }` | Registered key-committing AEAD (`enc-*`) | **Valid:** AEAD-decrypt using `key`, binding `envelope_version \|\| links \|\| payload_codec` as associated data. |
| `ObjectRef::Public { cid }` (or bare `Cid`) | Registered key-committing AEAD (`enc-*`) | **Missing permission:** report decryption key required (unless the caller separately holds a grant for `cid`, such as from an access envelope). |
| `ObjectRef::Keyed { cid, key }` | `none` | **Reference/codec mismatch:** reject the object; never silently treat unencrypted plaintext as confidential when the parent reference expected encryption. |

Two additional coordination rules apply between this record and
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md):

- **Key commitment protects multi-recipient envelopes:** Because `E1` wraps
  `K_R1` independently per recipient, requiring key-committing AEAD in
  [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md) ensures a
  malicious publisher cannot hand Alice `K_1` and Bob `K_2` for the same cited
  root `R1` and have both decrypt valid but different editions.
- **Skip compression by default on key-bearing metadata nodes:** Encrypted
  interior objects (`R1`, `B1`, directories) hold mostly incompressible
  `(Cid, ObjectKey)` pairs and make up a tiny fraction of total archive bytes.
  Defaulting writers to `compression = none` on encrypted objects carrying
  `ObjectRef::Keyed` eliminates compression-length side channels
  ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)) at
  negligible space cost while keeping compression enabled on leaf content
  chunks and keeping the codec layer itself schema-agnostic.

### How Stage 1 builds without premature Step 3 cryptography

- **Stage 1–2 (in-memory simulation):** All application entities (`Collection`,
  `Book`, `Directory`, `File`, etc.) store `ObjectRef` from day one and build
  visible `links` via `.cid()`. Public collections use `ObjectRef::Public`.
  Private-access simulation scenarios use `ObjectRef::Keyed` with deterministic
  stand-in keys, a non-durable draft placeholder encryption stage
  ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)) that still
  checks a deterministic authentication tag over the key and associated data
  (so wrong-key failures behave identically in tests), and in-memory
  `AccessEnvelope` wrapping through a narrow, runtime-neutral `AccessResolver`
  / `KeySupply` seam.
- **Step 3 (real disks, encryption, and Tor):** Replacing the stand-in seam
  with audited key-committing AEAD ciphers, real key-private public-key
  wrapping, and OS/hardware-backed reader key storage requires **zero changes**
  to entity graphs, DAG traversal logic, visible object envelopes, sharding,
  placements, commitments, or peer transport interfaces.

## Interactions with deduplication, key loss, and recovery

### Revocation versus convergent encryption and deduplication

Deterministic **convergent encryption** — deriving an object's key from
`HMAC(convergence_secret, plaintext)` so independent writers produce identical
ciphertexts and CIDs — directly collides with revocation if the convergence
secret is shared across revocations:

- Suppose volunteer `V` previously held a collection-wide or deployment-wide
  `convergence_secret` because `V` used to stage corrections.
- After `V` is revoked, Branch 1 corrects page 7 from `"1890"` to `"1891"`. If
  Branch 1 derives `K_P2` using the **same** `convergence_secret`, `V` can
  guess plausible years (`"1891"`, `"1892"`, ...), recompute the candidate key
  and CID for each guess, and **recover `K_P2` and decrypt `P2`** (and
  potentially brute-force `B2` and `R2` too), completely defeating revocation
  on low-entropy or predictable edits.

Collective resolves this tension by separating two forms of reuse
([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md#canonical-versus-writer-chosen-bytes)):

1. **Cross-edition structural sharing (`R1` -> `R2` reusing `Q` and `A`):**
   Requires **zero** convergent encryption. Fresh random per-object keys
   preserve 100% of cross-edition reuse because `B2` and `R2` copy existing
   `ObjectRef::Keyed` references for `Q` and `A`. This is the **safe default**
   for all private collections.
2. **Independent-writer deduplication (two writers independently encoding the
   same new file):** Guaranteed for uncompressed public objects (`encryption =
   none`). For private collections that explicitly opt into convergent
   encryption in Step 3, the convergence secret must be **epoch-scoped** —
   generated freshly per epoch, wrapped inside the access envelope alongside
   `(R2, K_R2)` (only for authorized writers/members of that epoch), and
   **rotated on every revocation**. Revoked `V` never receives epoch 2's
   convergence secret and therefore cannot test guesses against `P2`.
   Independent writes still deduplicate *within* epoch 2, while accepting that
   independent duplicate writes across different epochs produce distinct CIDs.

### Failure modes: key loss, device compromise, and custodian-free recovery

Because hosts never hold keys and Collective has no central key escrow, key
management carries clear failure modes and decentralized mitigations:

| Failure mode | Immediate consequence | Recovery or mitigation without a central custodian |
| --- | --- | --- |
| **One branch loses its reader device private key (`SK_Branch2`)** | That device cannot unwrap `E1`/`E2`; all other authorized branches keep reading uninterrupted | Generate a fresh device keypair on `Branch 2`; any surviving authorized editor wraps a new envelope `E2'` adding the new public key (zero data re-encryption). Readers may also retain personal offline seed backups or enroll multiple independent device keys. |
| **Sole owner or last authorized reader loses all private keys** | **Permanent, unrecoverable data loss** for that private edition — even if complete verified ciphertext copies exist across many hosts | Wrap every durable private collection for **multiple stewards** (at least 2–3 independent branch stewards), plus an optional **offline break-glass recovery slot** whose private key is stored on paper/steel in a physical safe or split via **`k`-of-`n` Shamir's Secret Sharing** (splitting a secret into `n` shares so any `k` reconstruct it while fewer than `k` reveal nothing) across community stewards. Secret sharing touches only the offline recovery key, adding zero runtime complexity or online quorum to normal reading or writing. |
| **A reader device key (`SK_V`) is stolen or compromised** | Thief can decrypt historical editions where `PK_V` had a slot and unchanged objects reused from them | Revoke `PK_V` immediately by omitting it from `E2`, rotating forward on new/edited paths, and optionally running eager re-encryption on sensitive unchanged subtrees. Enrolling separate keys per device lets a branch revoke one stolen laptop without disturbing its branch server. |
| **Ad-hoc direct capability `(B1, K_B1)` is lost** | Recipient can no longer open `B1` directly | Re-issue from the sender or parent edition `R1`; permanent loss only if no parent edition or envelope retained `K_B1`. |
| **Public-domain collection (`encryption = none`)** | Not applicable | Zero keys exist to lose. |

## Costs, limitations, and deferred decisions

**Costs and limitations accepted:**

- **No retroactive revocation:** On immutable decentralized storage, revocation
  protects future editions and new writes (`R2`, `B2`, `P2`, `M`), not data `V`
  could already read in `R1`. Cutting off unchanged objects (`A`) requires
  explicit eager re-encryption plus unpinning `R1` on cooperating hosts.
- **Per-edge key overhead inside encrypted entities:** Each encrypted
  `ObjectRef::Keyed` adds one `ObjectKey` (for example, 32 random,
  incompressible bytes) inside parent entity payloads. This is negligible for
  large file chunks (~0.003% at 1 MiB) and modest for metadata-heavy directory
  trees, in exchange for stateless object unlocking, exact subtree delegation,
  and unbroken structural sharing across revocations.
- **Envelope size and recipient-count visibility:** An access envelope grows
  linearly with its direct slots (`O(direct slots)`) and reveals an upper bound
  on the direct slot count to anyone holding the raw envelope bytes (though
  never recipient identities). Large collections bound envelope size with
  optional subgroup envelopes (depth <= 2) and sharded slot lists; writers who
  wish to obscure exact member counts may pad envelopes with indistinguishable
  decoy slots.
- **Eventually consistent revocation across offline writers:** If Branch 2 is
  offline and has not yet learned that `V` left, a concurrent edit staged by
  Branch 2 may still include `PK_V` in its local envelope until branches
  reconnect and reconcile membership.
- **Permanent data loss on total key loss:** Without a central custodian,
  losing every authorized key and recovery share makes private editions
  permanently unreadable.
- **DAG structure remains visible:** Object counts, sizes, parent-child links,
  and the link from an access envelope `E1` to its edition root `R1` remain
  visible to hosts as accepted in
  [ADR 0003](./0003-storage-objects-and-application-entities.md) and
  [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md).

**Deferred to separate decisions (Step 3 and beyond):**

- Concrete key-committing AEAD cipher and key-encapsulation / public-key
  wrapping schemes (including post-quantum hybrid readiness), plus canonical
  byte-level wire specifications and cross-language test vectors for
  `ObjectRef` and `AccessEnvelope`
  ([ADR 0004](./0004-implementation-language-and-stored-formats.md)).
- Optional epoch-scoped convergent key derivation algorithm and opt-in policy.
- Mutable collection naming, signed edition heads (authenticating who published
  `E2` and which envelope is current), write/membership-change authorization,
  and concurrent membership-list merge rules.
- Reader identity lifecycle, multi-device enrollment UX, and peer transport
  authentication.
