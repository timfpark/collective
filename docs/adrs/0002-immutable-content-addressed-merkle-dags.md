---
title: Immutable, content-addressed Merkle DAGs
description: How to cite an exact dataset edition and verify one page without trusting its host.
author: Collective contributors
ms.date: 2026-12-22
ms.topic: reference
keywords:
  - adr
  - storage
  - content-addressing
  - merkle-dag
estimated_reading_time: 4
subsystems:
  - Storage
  - Filesystem
  - Versioning
---

## Decision summary

Cite a dataset edition by the identifier of its root object, not by
where it is stored. Use **content addressing**: derive each object's
identifier from a cryptographic hash (a fingerprint anyone can recompute)
of all its encoded bytes, including the identifiers of its children.
Hash the bytes as stored. If an object is encrypted, that means the
encrypted form, so a host can check it without permission to read it.

Parents may share children. Links cannot form a cycle because a child's
identifier must exist before a parent can include it. In this
**Merkle directed acyclic graph (DAG)**, the root identifier depends on
every object below it.

Split lists that grow with the collection, such as its catalog of
titles, across multiple objects so that no single object holds them all.

All data and metadata that define the edition are immutable. Write new
objects along each changed path up to a new root. Working drafts and
local records of where to find copies are outside the edition and may
change in place.

Status: Accepted

## One correction, two editions

A researcher cites page 7 of the town history in the
[library collection](../../README.md#vision). The title and page number
alone won't distinguish the original from a later correction. The
researcher also records the collection's root identifier, `R1`.

Suppose each page is a separate object. The labels below stand for
identifiers computed from the bytes, not assigned version numbers.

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
`R1`, `B1` and `P1` stored locally, the volunteer can
[stage this edit offline](./0001-decentralized-local-first-storage.md)
by copying the links to `Q` and `A` without fetching either object.

After the original host leaves, a branch that holds the cited edition
needs just three more objects to serve both: `P2`, `B2` and `R2`. It
can share one copy of page 8 and the entire atlas across both editions.
The old citation still leads from `R1` through `B1` to `P1`.

## Verifying just the cited page

A reader need not download the 50 TB collection to check one page.
Starting with `R1` from a trusted citation, they can get each object
from a different branch. Recompute each identifier from the received
bytes before trusting the contents or following a link:

1. Check the collection against `R1`. Its town history entry gives `B1`.
2. Check the book against `B1`. Its entry for page 7 gives `P1`.
3. Check the page against `P1`. Reject the corrected page `P2` even
   though it belongs to a valid edition.

The reader needs the links to `Q` and `A`, not the objects themselves.
But if every copy of `B1` is lost, even a surviving `P1` cannot prove
its place in the cited edition.

These checks establish which bytes belong at the cited page, not who
wrote them or whether they are accurate. A root identifier grants no
permission to read the book and cannot guarantee that anyone still
has a copy. Nor do `R1` and `R2` show that one corrects the other or
which is newer.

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

For a large collection, we prefer checking and replacing smaller lists
along a path. That advantage depends on keeping the lists small: a root
that lists a million books directly has the same problem as a flat
manifest. Splitting it adds levels. Each level can cost another fetch,
and even a one-byte edit requires rewriting every parent on the
affected path.

Keeping old editions also takes space. After the correction, a branch
that still serves the cited edition must keep `P1`, `B1` and `R1`
alongside their replacements. It can delete a shared object, such as
the atlas, only when no edition it has chosen to keep uses it.

Independent writers using the same identifier rules get the same
identifier for identical encoded bytes. This enables **deduplication**:
storing one copy for many references. Different encodings of the same
text can produce different identifiers and prevent reuse. So can
splitting it at different points, storing a scan date with it, or
using encryption that produces different output each time.

Re-encoding an edition can therefore change its root, and moving to a
new hash algorithm changes every identifier. Preserving old citations
requires keeping the original objects, the ability to read their
formats, and support for the original hash algorithm, not just a list
of root identifiers.

Exact encodings, how to split files and lists, hash and encryption
algorithms, edition history, mutable names and replication policy are
separate decisions.
