---
title: Immutable, content-addressed Merkle DAGs
description: How to cite an exact dataset edition and verify one page without trusting its host.
author: Collective contributors
ms.date: 2026-12-23
ms.topic: reference
keywords:
  - adr
  - storage
  - cid
  - content-addressing
  - merkle-dag
estimated_reading_time: 5
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - Networking
---

## Decision summary

Cite a dataset edition by the **content identifier (CID)** of its root object,
not by where it is stored. Use **content addressing**: derive each object's CID
from a cryptographic hash (a fingerprint anyone can recompute) of all its raw
encoded bytes as stored, including the CIDs of its children. Hash the exact raw
bytes as stored — covering both the unencrypted object envelope, links, and
payload codec header
([ADR 0003](./0003-storage-objects-and-application-entities.md),
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)) and any
encrypted payload bytes (only the payload bytes after that header may be
encrypted) — so a host can check an object without permission to read it.
Verify received bytes against their CID before parsing them, never by decoding
and re-serializing
([ADR 0004](./0004-implementation-language-and-stored-formats.md)), discard
mismatched bytes without storing them
([ADR 0006](./0006-transport-independent-service-interfaces.md)), store and
forward verified bytes unchanged, and treat an unknown hash algorithm as
unverifiable
([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)).

Parents may share children. Links cannot form a cycle because a child's CID
must exist before a parent can include it. In this **Merkle directed acyclic
graph (DAG)**, the root CID depends on every object reachable below it.
Required children appear in an object's visible links and govern completeness
and retention; non-required mentions stay inside the payload only
([ADR 0003](./0003-storage-objects-and-application-entities.md)).

Split structures that can grow without bound — large files, catalogs of titles,
directories, and large metadata lists such as access-envelope recipient slots
([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)) —
across multiple bounded objects so that no single object holds them all.

**Scope and exceptions.** All data and metadata that define an edition are
immutable: write new objects along each changed path up to a new root.
Immutable metadata kept outside `R1` so membership changes do not perturb
citations — such as
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
access envelopes (`E1` linking to `R1`) — are also content-addressed DAG
objects. Working drafts and mutable local host records — such as local storage
state, pins, placements, storage budgets, and peer routing records
([ADR 0005](./0005-deterministic-simulated-network.md),
[ADR 0006](./0006-transport-independent-service-interfaces.md)) — are outside
the DAG and may change in place.

Status: Accepted

## One correction, two editions

A researcher cites page 7 of the town history in the
[library collection](./0001-decentralized-local-first-storage.md#when-a-branch-goes-offline).
The title and page number alone won't distinguish the original from a
later correction. The researcher also records the collection's root CID, `R1`.

Suppose each page is a separate object. The labels below stand for CIDs
computed from the stored bytes, not assigned version numbers.

| Object          | Cited edition              | Corrected edition          |
|-----------------|----------------------------|----------------------------|
| Page 7          | `P1`: "1890"               | `P2`: "1891"               |
| Page 8          | `Q`                        | `Q`                        |
| Town history    | `B1` links to `P1` and `Q` | `B2` links to `P2` and `Q` |
| Atlas           | `A`                        | `A`                        |
| Collection root | `R1` links to `B1` and `A` | `R2` links to `B2` and `A` |

A volunteer corrects the year, producing `P2`. Putting `P2` in the
entry for page 7 changes the book's bytes, giving `B2`. Listing `B2`
under the title changes the collection's bytes, giving `R2`. With
`R1`, `B1` and `P1` stored locally (and read access to `R1` and `B1` if
the edition is encrypted, so payload references can be copied alongside
visible links per
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
the volunteer can
[stage this edit offline](./0001-decentralized-local-first-storage.md)
by copying the links to `Q` and `A` without fetching either object.

After the original host leaves, a branch that holds a public cited
edition needs just three more objects to serve both: `P2`, `B2` and
`R2` (plus a new access envelope `E2` for a private edition per
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
It can share one copy of page 8 and the entire atlas across both
editions. The old citation still leads from `R1` through `B1` to `P1`.

## Verifying just the cited page

A reader need not download the 50 TB collection to check one page.
Starting with `R1` from a trusted citation, they can get each object
from a different branch. Recompute each CID from the exact raw received
bytes before parsing, trusting the contents, or following a link
(discarding any hash mismatch without storing it and rejecting any
unknown hash algorithm per
[ADR 0006](./0006-transport-independent-service-interfaces.md) and
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)):

1. Check the collection against `R1`. Its town history entry gives `B1`.
2. Check the book against `B1`. Its entry for page 7 gives `P1`.
3. Check the page against `P1`. Reject the corrected page `P2` even
   though it belongs to a valid edition.

The reader needs the links to `Q` and `A`, not the objects themselves.
But if every copy of `B1` is lost, even a surviving `P1` cannot prove
its place in the cited edition — which is why durability measures count
a page as lost whenever any link on its path from `R1` disappears
([ADR 0008](./0008-scorecard-for-evaluating-changes.md)).

These checks establish which bytes belong at the cited page, not who
wrote them, whether they are accurate, or whether an object's visible
links match every child its payload requires (only an authorized reader
can check link consistency per
[ADR 0003](./0003-storage-objects-and-application-entities.md)). For an
encrypted edition, any bare CID (a root citation, visible link, or
non-required mention) grants no permission to read the book — child
decryption capabilities live separately inside encrypted payloads
(`ObjectRef::Keyed`), while key-committing authenticated encryption
ensures one cited root CID cannot decrypt validly to two different
editions under different keys
([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md),
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
A public-domain edition needs no keys or access envelope, and no CID
can guarantee that anyone still has a copy. Bare root CIDs
`R1` and `R2` alone do not show that one corrects the other or which is
newer, though anyone who inspects the DAG objects can see shared visible
links (`A`, `Q`) and infer that the two editions are likely related
([ADR 0003](./0003-storage-objects-and-application-entities.md),
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).

## Alternatives and trade-offs

- **Assigned identifiers plus version records** let a catalog keep a
  stable book number across edits. The number and version alone cannot
  detect a substituted page. Readers need a separate trusted record
  binding that version to its bytes, and matching copies under different
  numbers takes a separate comparison.
- **A flat manifest** lists the hash of every page by title and page
  number. It also allows verification and reuse. But with only the
  manifest's hash to trust, a reader must obtain and hash the entire
  list to check one entry. One correction replaces the whole list.

For a large collection, we prefer checking and replacing smaller bounded
objects along a path — which also allows enforcing per-object size caps
against untrusted peers
([ADR 0004](./0004-implementation-language-and-stored-formats.md),
[ADR 0006](./0006-transport-independent-service-interfaces.md)). That
advantage depends on keeping lists and chunks bounded: a root that lists
a million books directly has the same problem as a flat manifest.
Splitting adds levels. Each level can cost another fetch — a penalty
magnified on high-latency links like Tor and mitigated by chunked
streaming
([ADR 0006](./0006-transport-independent-service-interfaces.md)) — and
even a one-byte edit requires rewriting every parent on the affected
path (while byte-shifting insertions near the start of a multi-block
file test how well the splitting strategy contains rewrites, per
[ADR 0008](./0008-scorecard-for-evaluating-changes.md)). Splitting too
finely also adds per-edge overhead, because each child CID appears in
both visible links and payload
([ADR 0003](./0003-storage-objects-and-application-entities.md))
alongside a per-edge key in encrypted payloads
([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).

Keeping old editions also takes space. After the correction, a branch
that still serves the cited edition must keep `P1`, `B1` and `R1`
alongside their replacements. It can delete a shared object, such as
the atlas, only when no retained edition, shard
([ADR 0003](./0003-storage-objects-and-application-entities.md)), or
access envelope
([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md))
uses it.

**Cross-edition sharing** (`R1` and `R2` sharing `Q` and `A`) works by
copying existing child references without re-encoding, so it stays
intact even when later writes change compression codecs, hash algorithms
([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)), or
encryption keys
([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
By contrast, **independent-writer deduplication** — two writers
independently producing the same CID for identical content and storing
one copy for both — holds only when their stored bytes match exactly.
Canonical uncompressed, unencrypted encoding guarantees it
([ADR 0004](./0004-implementation-language-and-stored-formats.md),
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)),
whereas different codecs, compression levels, split points, scan
timestamps, or randomized encryption produce distinct CIDs. For private
editions, fresh random per-object keys intentionally trade away
independent-writer deduplication so revoked readers cannot test guesses
against low-entropy edits
([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).

Re-encoding an edition can therefore change its root, and re-hashing an
existing object under a new hash algorithm changes its CID (and any
ancestors re-linked to it). Self-describing CIDs still allow incremental
hash migration without rewriting unchanged subtrees: a newer edition can
use a new hash algorithm for `P2`, `B2` and `R2` while linking directly
to `Q` and `A` under their earlier CIDs
([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)).
Preserving old citations requires keeping the original objects,
published language-independent format specifications and test vectors
([ADR 0004](./0004-implementation-language-and-stored-formats.md)), host
support for the original hash algorithm and envelope version (which
newer mixed-hash editions may also still reference), reader decode-only
support for the original payload codecs and schemas
([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)), and
— for encrypted editions — the relevant access envelopes and authorized
or break-glass recovery keys, not just a list of root CIDs. When a
community uses eager revocation to cut off access to an unchanged
sensitive object (`A` to `A'`) and drops `R1` on cooperating hosts, it
intentionally trades away that historical citation
([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).

Subsequent records build directly on this DAG model: visible links
versus opaque payloads
([ADR 0003](./0003-storage-objects-and-application-entities.md)),
language-independent byte specifications and test vectors
([ADR 0004](./0004-implementation-language-and-stored-formats.md)),
self-describing CIDs and composable payload codecs
([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)), and
read access control and revocation
([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
Concrete byte-level encodings and algorithm selections, how to split
files and lists, edition history, mutable names, and discovery or
replication policy remain separate decisions.
