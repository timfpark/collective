---
title: Storage objects and application entities
description: What a host must see to preserve a book it cannot read.
author: Collective contributors
ms.date: 2026-12-23
ms.topic: reference
keywords:
  - adr
  - storage
  - objects
  - entities
estimated_reading_time: 8
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - Networking
---

## Decision summary

Every **object** (a stored unit of an immutable edition) has two parts,
and its **content identifier (CID)** covers both:

- The **visible envelope** holds an **envelope version** and **links**,
  listing the bare CIDs of the children the object needs and nothing
  else: no names, types, codec metadata, or keys. Anyone with the object
  can read them.
- The **opaque payload section** starts with an unencrypted **payload
  codec descriptor** ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md))
  followed by the encoded **payload** bytes holding an **entity** (the
  application's own data, along with its type and schema version). Only
  the encoded payload bytes after the codec descriptor may be encrypted,
  using **authenticated encryption with associated data (AEAD)** that
  binds the unencrypted envelope and codec header as associated data.
  Hosts never interpret the opaque payload section.

A link means the object is incomplete without that child. List each
required child once, sorted in unsigned-byte lexicographic order of each
CID's canonical binary encoding so the order reveals nothing and stays
identical across independent implementations and mixed hash algorithms
([ADR 0004](./0004-implementation-language-and-stored-formats.md),
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)), or
declare that there are none. Inside the payload, required child
references use tagged **`ObjectRef`** values (`Public` with a bare CID,
or `Keyed` pairing the CID with that child's decryption key per
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
so readers can check the link list and unlock private children without
exposing keys in visible links. Leave non-required mentions out of
`links` and store them as bare CIDs (never keyed capabilities). Optional
or historical references that hosts must be free to retire independently
(such as a pointer to a replaced edition) likewise stay out of required
`links`.

**Hosts** verify the CID hash over the exact raw bytes received *before*
parsing, enforce explicit size and link-count bounds against untrusted
input ([ADR 0004](./0004-implementation-language-and-stored-formats.md),
[ADR 0006](./0006-transport-independent-service-interfaces.md)), reject
malformed or non-canonical envelopes (such as unsorted or duplicate
links) rather than repairing them, keep and serve exact bytes, and
follow links to find the rest. Visible links let a host keep just part
of an edition, a **shard**, without being able to read it, recording
where it stopped in host-local records or protocol reports (never inside
immutable objects). A copy is complete only if it has every verified
object reachable from its starting point, and is reported as durably
held only after flushing to local storage
([ADR 0005](./0005-deterministic-simulated-network.md),
[ADR 0006](./0006-transport-independent-service-interfaces.md)). A host
that does not recognize a CID's hash algorithm must treat the object as
unverifiable; a host that verifies the bytes but cannot read an
unfamiliar or malformed envelope must say so, never assume there are no
links.

**Applications** decide which references an entity needs, build sorted
bare `links` from them when writing, reject confidentiality downgrades
(a `Keyed` reference pointing to an unencrypted object, per
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
and report any link mismatch when reading. Hosts cannot detect payload
mismatches; Collective's workspace enforces this separation mechanically
by keeping `collective-object` (`#![no_std]`) and host crates accepting
only bare `Cid` isolated from application entity schemas
([ADR 0007](./0007-workspace-layout-and-dependency-rules.md)).

This covers all data and metadata in an immutable edition — including
content entities and unencrypted **access envelopes**
([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md))
— but not working drafts or a host's local records.

Status: Accepted

## Keeping a book without the key

[ADR 0001](./0001-decentralized-local-first-storage.md) lets a branch
host a book it has no permission to read. Suppose it agrees to keep the
[town history](./0002-immutable-content-addressed-merkle-dags.md),
knowing only the book's CID, `B1`. It has neither the key nor software
for the format. The object contains:

| Part of `B1` | Contents | Who can read it |
| --- | --- | --- |
| Visible envelope | Envelope version (`envelope-v1`); sorted links `P1` and `Q` | Anyone with the object |
| Opaque payload section | Unencrypted `payload_codec`; encrypted Book v1 payload: page 7 is `Keyed(P1, K_P1)`, page 8 is `Keyed(Q, K_Q)`, related title is bare `Cid(A)` | Hosts ignore it; anyone can inspect `payload_codec`; readers with `K_B1` and the right software decode the book |

1. **Check the raw bytes first.** Recompute the CID's declared hash over
   the exact bytes received and compare it with `B1` *before* parsing
   (discarding on a hash mismatch, `IntegrityMismatch`, per
   [ADR 0006](./0006-transport-independent-service-interfaces.md)). The
   envelope, links, and codec header are all among those hashed bytes,
   so nobody can alter them without changing the CID. Keep the bytes as
   received: rebuilding an object from the parts the branch understands
   could change its CID.
2. **Validate and find the pages.** Check the envelope version, enforce
   maximum size and link-count caps, verify that links are canonically
   sorted and duplicate-free, fetch `P1` and `Q` from any peer, and
   check each the same way. Neither declares any children, so nothing is
   left to find.
3. **Flush, report, and serve.** Flush the verified objects to local
   storage, report a complete copy, and supply exact bytes on request.
   If the publisher disappears, another branch can repeat these steps
   with just `B1` and a peer that has the objects.

The branch uses only the CID, the raw bytes, and the visible envelope.
It never sees the title, the text, the keys, or the page order, yet it
can tell what is safe to delete. If it later keeps only the corrected
book `B2`, which links to `P2` and `Q`, it can delete `B1` and `P1` but
not `Q`.

## Splitting a collection too large for one branch

The full collection takes 50 TB, and the branch has 500 GB to spare.
Visible links let it keep a shard instead. Starting from the collection
root `R1`, it follows the link to `B1` and its pages but stops at `A`.
It need not know that `A` is an atlas, only that it left `A` to others.

The branch can therefore tell an object it chose not to keep from one it
has lost. Its shard boundary ("started at `R1`, stopped at `A`") lives
in the branch's local records and protocol reports, never inside `R1` or
`B1`, so different branches can hold different shards of the exact same
immutable edition. Holding `R1` and `B1` along with the pages also lets
a reader
[check page 7 from a citation](./0002-immutable-content-addressed-merkle-dags.md#verifying-just-the-cited-page).

Two retention choices work without giving the host read keys:

- **Blind sharding for donated preservation** divides a collection using
  only visible links, object sizes, or CID prefixes — needing no key or
  semantic knowledge at all.
- **User-pinned local retention** (such as keeping the local town
  history available offline while leaving the atlas to others, per
  [ADR 0001](./0001-decentralized-local-first-storage.md)) starts from
  the target CID(s) supplied by an authorized reader or catalog; once
  given `B1` to keep or `A` to stop at, the host enforces the pin
  blindly without keys.

## What only a reader can check

An authorized reader checks `B1`'s raw bytes and envelope the same way,
checks `payload_codec`, decrypts and decompresses the payload, and
decodes the book entity. The book needs `P1` and `Q` (via
`ObjectRef::Keyed` or `ObjectRef::Public`), and the visible links list
exactly their bare CIDs.

The atlas is only a mention: the book is complete without it, so `B1`
leaves `A` out of `links` **and** records a bare `Cid(A)` rather than a
keyed capability. That enforces two boundaries at once: a complete copy
of the book does not require storing the atlas, and delegating read
access to `B1` does not leak read access to `A`
([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
Similarly, leaving a replaced edition (`B1` or `R1`) out of required
`links` lets hosts retire older editions (for example, during eager
revocation in
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md))
without making `B2` or `R2` incomplete. Any optional historical
reference an entity carries inside its payload must be distinguished
from required structural children so readers do not treat its omission
from `links` as a missing child.

Because authenticated encryption binds `envelope_version`, `links`, and
`payload_codec` as associated data
([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)), an
attacker without `K_B1` cannot transplant `B1`'s ciphertext into a new
object with altered links. A link mismatch therefore comes from faulty
writer software that held the key.

Suppose faulty software leaves `Q` out of the links. The book gets a
different CID, and a branch that follows its links will truthfully
report a complete copy without page 8. Only a reader can see the
omission. The reader's software must report it even if it already has
`Q`, because hosts will not know to keep that page. An extra link is an
error too, because hosts would store something the book does not need.
The fix is a new book object, with a new CID.

Strictness separates hard rejections from degraded recovery:

- **Hard rejections:** CID hash mismatches (`IntegrityMismatch`),
  malformed or non-canonical envelopes, AEAD decryption failures,
  oversized compressed outputs, and confidentiality downgrades
  (`ObjectRef::Keyed` pointing to an object with `encryption = none`, a
  zero-tolerance safety invariant in
  [ADR 0008](./0008-scorecard-for-evaluating-changes.md) and
  [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md))
  must always be rejected.
- **Link-mismatch recovery:** On an otherwise valid entity whose links
  disagree with its required references, the reader must always report
  the mismatch, though it may still let a user open sibling pages it can
  verify so a writer bug does not put the rest of the book out of reach.

## When something is missing or unfamiliar

Intact bytes, a valid envelope, a complete copy, and a readable book are
separate claims. A host can establish the first three. The fourth takes
a reader with support for the codec and schema, the required key, and
every page.

| Situation | The branch reports | The reader reports |
| --- | --- | --- |
| Tampered or corrupt bytes (`IntegrityMismatch`) | Corrupt data: CID hash mismatch (rejected before parsing or storing) | Corrupt data: CID hash mismatch (rejected before parsing) |
| Unsupported CID hash algorithm | Unverifiable: unsupported hash algorithm (not retained as verified) | Unverifiable: unsupported hash algorithm |
| `Q` cannot be found locally | Incomplete copy: `Q` is unavailable locally | Page 8 is unavailable locally, but page 7 is readable |
| The shard stops at `A` | Whole shard, with `A` left to others | The atlas is unavailable here, but the book is readable |
| Unfamiliar envelope version (`envelope-v2`) | Intact bytes with unknown children, so not a complete copy | The same, until its software is updated |
| Malformed or non-canonical envelope (e.g., unsorted or duplicate links) | Intact bytes, malformed envelope (rejected, not a complete copy) | The same (rejected) |
| Unsupported payload codec stage (e.g., new compression or cipher) | Complete copy, since it ignores the opaque payload section | Intact bytes, unsupported codec stage (before asking for a key), links unchecked |
| Missing key or wrong key on encrypted object | Complete copy | Missing permission (no key) or wrong key (AEAD tag failed on intact bytes) |
| `ObjectRef::Keyed` pointing to `encryption = none` | Complete copy | Rejected: confidentiality downgrade (reference/codec mismatch) |
| Unfamiliar entity schema (e.g., book v2 after codec succeeds) | Complete copy | Intact bytes in an unsupported entity schema, links unchecked |
| The links leave out `Q` (or add an extra link) | Complete copy, since it cannot inspect the payload | Links do not match the book, so page 8 is at risk (or extra child stored) |

Checking the CID hash over raw bytes first rules out damage. Next, the
unencrypted payload codec descriptor lets a reader detect an unfamiliar
compression or encryption stage before asking for a key, and
authenticated encryption (AEAD) separates a wrong key from corruption.
Only after decryption and bounded decompression succeed do the entity
type and schema version identify an unfamiliar book schema (see
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md#4-distinguishing-unsupported-codecs-corruption-and-missing-permission)
for the complete six-step reader pipeline and
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)
for reference/codec cross-checks).

## Alternatives and trade-offs

- **Let each application find its children.** With page references only
  in the encrypted payload, outsiders could not see how objects connect,
  and each CID would be stored once. But finding `Q` or splitting the
  collection would take the key, which
  [hosting should not require](../../README.md#our-goals), and new
  software for every new format. A reader could look up the pages for
  the branch, but then every repair would wait for one.
- **Publish a separate manifest** of everything the book needs. The
  branch could fetch it all at once without seeing how objects connect.
  But then it could not tell which ones a shard should keep together,
  such as a page and the book object that proves its place. Like links,
  a manifest works with any book format but repeats CIDs and can leave
  something out. Unlike links, it can be lost on its own, needs a
  trusted way to tie it to the edition, and must be replaced after every
  correction. Peers can still trade lists to fetch faster, but links
  decide what is complete.
- **Show hosts more**, such as types, page order, or total size. These
  could help a branch choose what to fetch first. But hosts that act on
  types need updates when applications change, and page order shows
  which page a correction touched. An owner can send such hints
  privately instead. In the edition, they stay visible as long as any
  copy exists.

We chose links inside each object because one CID is then enough to
find, check, and repair a book, or a shard of a collection too large for
any one host, without the publisher, a reader, or a software update.

The main cost is that structure and outer metadata stay visible even
when the text is encrypted:

- **Graph structure and sizes:** Anyone who gets these objects can count
  the pages, compare their sizes, and see that `B1` and `B2` share `Q`,
  so one probably revises the other. Someone who owns the same book
  might recognize it from the page sizes alone. Owners can group or pad
  pages, at the cost of larger downloads and less reuse. Encrypting the
  links for hosts alone would shut out other observers, but a branch
  that lost that key could not repair its copy.
- **Payload codec descriptors and compression length:** Anyone holding
  an object's raw bytes can read its unencrypted `payload_codec`
  descriptor (though parent `links` reveal nothing about child codecs),
  and compressing before encrypting leaks length information if
  attacker-chosen text shares an object with secrets (mitigated per
  object with `compression = none` or padding per
  [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)).
- **Access envelopes:** Private editions include unencrypted access
  envelopes (`E1`, `E2`) whose visible links point to the edition root
  (and optional subgroup envelopes) and whose size exposes an upper
  bound on direct recipient slots, mitigated via subgroup envelopes or
  decoy slots
  ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
  Host-visible metadata leakage is governed under
  [ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s privacy scope
  and the separate threat-model ADR.

Each required child's CID is also stored in `links` and again wherever
the entity uses it in the payload (at least twice per unique child).
Giving its position in `links` instead would make omissions impossible,
but nothing would then record which page the writer meant — so a wrong
link could go unnoticed — nor carry per-child decryption capabilities
(`ObjectRef::Keyed`) that must stay strictly inside encrypted payloads
([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
Storing both lets readers compare them. Hosts cannot, so an encrypted
collection depends on its writers and readers to check.

New entity schemas and new payload codec stages (serialization,
compression, or encryption) need no changes from hosts. Two changes do
require host upgrades: a new **envelope version** (until hosts upgrade,
they verify raw bytes as intact but cannot report complete copies) and a
new **CID hash algorithm** (until hosts upgrade, they cannot verify
those CIDs at all). Keep both shared parts small so that they rarely
change.

Later records settle several choices left open here: language-neutral
byte specifications and test vectors
([ADR 0004](./0004-implementation-language-and-stored-formats.md)),
`LocalStore` durability and transport error boundaries
([ADR 0005](./0005-deterministic-simulated-network.md),
[ADR 0006](./0006-transport-independent-service-interfaces.md)),
workspace crate isolation enforcing bare-`Cid` hosts
([ADR 0007](./0007-workspace-layout-and-dependency-rules.md)),
scorecard invariants
([ADR 0008](./0008-scorecard-for-evaluating-changes.md)), self-describing
CIDs, envelope versioning, and composable payload codecs
([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)), and
read access control, `ObjectRef` capabilities, access envelopes, and
revocation
([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
Concrete byte-level wire layouts, concrete cryptographic algorithms,
application schema migration, and how to divide and replicate a
collection remain separate decisions. Whatever they choose, hosts must
be able to hash-verify raw bytes and read visible links without the
payload's key or decoder.
