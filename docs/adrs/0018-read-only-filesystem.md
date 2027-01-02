---
title: Read-only filesystem entities and path resolution
description: How readers list a directory and verify a file or byte range in one immutable edition without fetching unrelated content.
author: Collective contributors
ms.date: 2026-12-26
ms.topic: reference
keywords:
  - adr
  - filesystem
  - paths
  - editions
estimated_reading_time: 8
subsystems:
  - Filesystem
  - Versioning
---

## Decision summary

Status: Accepted; amended 2027-01-01 by
[ADR 0046](./0046-adaptive-public-filesystem.md)

**Resolve names from one chosen directory in one immutable edition.**
A directory maps names to files and directories. A file gives its byte
length and either holds the bytes itself or orders references to data
objects. Keep small files inside their own file objects, not inside the
directory. Listing a directory then needs no file contents.

Verify each object on the requested path and only the data objects needed
for the requested bytes. Only a checked directory can establish that a
name is absent. A file listed there but not stored locally is **unavailable
locally**, not missing from the edition.

**Scope.** This is an application view, not a rule for every graph of
objects. Put it in `collective-fs`, a future deterministic contract crate
shared by the command line and simulator. This decision adds no runtime
code. The draft limits do not select a durable layout, file chunking
algorithm or large directory index. Writable overlays and native mounts
are separate decisions.

*ADR 0046 selects the layout for durable public editions. It extends
lookup to verified page proofs without certifying unvisited pages.
The single-object limits and examples below still describe the draft.*

## What identifies a path?

A researcher wants `county-archive/town-history/page-07.txt` as cited,
even after another volunteer corrects the transcription. `county-archive`
is a [local alias](./0011-user-walkthrough-and-day-1-day-2-workflows.md),
not an entry in the archive. Cite the **content identifier (CID)** of the
edition's root directory and the relative path. The CID identifies exact
stored bytes, including the links to children
([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)).

Select the root once. For a
[commit](./0013-commit-history-edition-chaining-and-mutable-heads.md),
use its `data_root`, not the commit, its parents or an access envelope.
Following a living collection must not switch editions midway through a
read. A reader given access to just `town-history` starts there instead:
the lookup has no parent pointer or way to restart at `county-archive`.

## Three application entities

An entity is the application's value inside one object's payload. These
are logical roles, not new format identifiers. Use
[ADR 0016](./0016-application-entity-schemas.md) to identify and decode
each object's own schema.

| Entity | Value | Required children |
| --- | --- | --- |
| Directory | Entries `(name, kind, child)` in strictly increasing name order | One reference per entry, to a directory or regular file of the declared kind |
| File | Byte length and exactly one of inline bytes or an ordered sequence of `(part_length, child)` pairs | None for inline bytes; otherwise one data reference per part |
| Data | A nonempty string of bytes, not necessarily text | None |

Each `child` is an
[`ObjectRef`](./0010-read-access-control-key-distribution-and-revocation.md)
in the parent's payload. `Public` carries a CID for plaintext. `Keyed`
carries a CID and the child's decryption key, a capability to read that
child. Keep keyed references only in encrypted payloads. A bare CID
alone grants no access to encrypted content.

Names belong to entries, not children. Listing returns names and declared
kinds. Check the kind against the child when opening it. Get a file's
length from the file, not a second copy in the directory. Directories
have no byte length. The draft records no owner, permissions, timestamps,
executable bit or extended attributes.

File offsets start at zero. Count decoded content bytes, excluding object
headers, keys and compression overhead. Inline bytes must match the
declared length exactly. Otherwise concatenate whole data objects in
**sequence order**, with no gaps, padding or newline conversion. Require
positive part lengths whose sum equals the file length. Check the sum
using unsigned 64-bit arithmetic and reject overflow. Check each data
object's actual length against its part when read.

Two names, parents or editions may share one immutable child. Replacing
one entry in a new edition need not change the others. Within one parent,
references to the same CID must agree on tag, key if any, kind and any
declared part length. Count every occurrence in the file, even if the
reader can reuse one verified copy.

## Names and confinement

Start at the chosen directory. Look up one name at a time. Every
component except the last must name a directory. The empty sequence
selects the starting directory. In text, separate names with one `/`.
Validate the whole path before lookup. Reject absolute paths, drive
prefixes and leading, repeated or trailing separators. Never clean up
a path, reinterpret escapes or pass it to the operating system.

Apply the same name rules to requests and stored entries. Reject empty
names, `.` and `..`, `/`, backslashes, NUL and other control characters.
Match exact UTF-8 bytes, including case. Sort by unsigned byte order
(shorter prefix first), without locale rules or Unicode normalization.
Reject invalid encoding, out-of-order entries and duplicate names, even
if they point to the same child. Validate **every** entry before returning
a listing or lookup result. Never sort a faulty directory, hide an entry
or take the first match.

The draft accepts only ASCII letters, digits, `.`, `_` and `-`. Reject
a trailing dot and the device names `con`, `prn`, `aux`, `nul`, `com0`
through `com9` and `lpt0` through `lpt9`, ignoring ASCII case and any
extension. Reject a directory containing both `Notes` and `notes` or
any other pair equal after ASCII case folding. This collision check is
not a lookup rule: `notes` alone does not match `Notes`. The restriction
excludes many real archive names but avoids lossy conversion in the
prototype.

There are no symbolic links or special files. Reject them on input;
never follow a link or open a device, socket or named pipe. An adapter
copying to or from a local directory must also reject names that collide
or cannot be represented there. It must stay beneath the selected
directory even if a local component is replaced during the operation.
Use directory-relative operations that cannot follow links or junctions,
or refuse the operation. Checking a string prefix is not sufficient.

## Limits for the first draft

Keep each directory and each file's list of parts in one bounded object
so the prototype can exercise lookup and range reads without choosing an
index or a rule for where to split files.

| Input | Inclusive draft limit |
| --- | --- |
| Name | 1 to 255 bytes |
| Relative path | 64 components and 4,096 bytes including separators |
| Directory | 256 entries |
| File of 0 to 4,096 bytes | Inline only |
| Larger file | 1 to 256 parts of 1 byte to 1 MiB each, at most 256 MiB total |

These limits apply in addition to the object format's
[size, link and decompression bounds](../../spec/formats/draft-object-v0.md#12-normative-draft-object-v0-bounds-and-canonical-summary).
Count entries and parts, not distinct child CIDs. Check limits and that
the encoded fields fit the remaining input before allocating. Refuse an
import that cannot fit. On read, report the failing path or object and
limit; never truncate a file, omit excess entries or report an unsupported
input as an empty directory. Larger structures will need multiple bounded
objects, not exceptions to the object limits.

## Reading just one page

For **each** object needed, try local storage first. Follow
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md):
check the size and verify the exact raw bytes against the expected CID
**before parsing**. Check the envelope, then the payload codec, key
agreement and authenticated decryption, bounded decompression and exact
schema. Reject a keyed reference to plaintext.

From all required references in that object, derive the distinct bare
CIDs sorted by canonical binary bytes. Compare them exactly with the
[visible links](./0003-storage-objects-and-application-entities.md)
**without fetching the children**. Names, file order, repetitions and
keys stay in the payload.

Starting with the root reference `R1`, these are the objects to check
for `county-archive/town-history/page-07.txt`:

1. Listing `county-archive` checks `R1`. It lists `atlas` and
   `town-history` as directories, referring to `A` and `B1`. Neither
   child is needed to list the root.
2. Listing `town-history` also checks `B1`. It lists `blank.txt` (file
   `F0`), `empty` (directory `D0`), `page-07.txt` (file `P1`) and
   `page-08.txt` (file `Q`). All four references count in the link check.
3. Opening page 7 adds only `P1`. Its four inline bytes are `1890`.
   Its links are empty. The verified path is `R1 -> B1 -> P1`; the
   reader never requests `A`, `F0`, `D0` or `Q`. With those three path
   objects and any necessary keys retained, the read works offline.

Opening `blank.txt` instead checks `F0`: length zero, empty inline bytes,
no links. Reading it returns end of file immediately. Listing `empty`
checks `D0`: zero entries, no links. Reading `D0` as a file fails, as
does using `blank.txt` as an intermediate directory.

### Reading part of a larger file

For a range `[start, end)` require `0 <= start <= end <= file_length`.
Use the checked part lengths to locate intersecting parts. Verify and
decode each entire needed data object before returning its slice. An
empty range needs no data. Never claim to have verified unread parts.

For example, a 12,288-byte file lists three 4,096-byte parts `X, Y, X`.
If `Y` sorts before `X` by CID, visible links are `[Y, X]`. Reading
`[4096, 4100)` needs only `Y` after the file. Reading the whole file
returns `X` twice, on either side of `Y`, not the link order.

### Absence requires evidence

Report `page-09.txt` absent only after checking `B1` and finding no
such entry. If `B1` is unavailable, the reader cannot answer. If `P1`
alone is unavailable, listing still works. Opening it offline reports
`UnavailableLocally`. Even a peer's `NotFound` says nothing about
whether the name exists. A missing part fails the requested read;
never substitute zeros or report an early end of file.

Keep [the distinct reader errors](./0011-user-walkthrough-and-day-1-day-2-workflows.md):
discard bytes that fail CID verification, distinguish unsupported schemas
from missing keys, and report malformed fields, wrong child kinds,
inconsistent lengths or a `LinkMismatch` as writer errors after verification.
None establishes absence or justifies blaming the peer for serving intact
bytes. Checking one path does not establish that the edition is complete.

## Why these boundaries?

Generic named maps, ordered sequences and byte leaves would let several
applications reuse the same decoders. But each would still have to say
which maps are directories, which sequences form files and how to check
their lengths. Explicit entities give filesystem readers those rules
without guessing from links or imposing them on book catalogs.

Putting small files directly in directory entries saves an object per
file but downloads unrelated content on every cold listing and removes
the file's separate reference for sharing or delegation. Always using a
data child keeps file metadata small but adds a fetch even for `1890`.
Inlining in the file saves that fetch at the cost of reading the small
body even when asking only for its length.

## Where the reader belongs

Following [ADR 0007](./0007-workspace-layout-and-dependency-rules.md),
`collective-cli` and `collective-sim-cli` will share `collective-fs`
(`kind = "contract"`, `runtime = "deterministic"`). It owns entity
validation, path lookup, listing and range selection above
`collective-object`. Callers supply raw bytes by bare CID. Operating
system I/O stays in edge adapters. Neither `collective-object` nor the
host, storage, sharding or transport layers interpret paths or filesystem
entities.

Use ADR 0016's shared namespaced serialization with a draft identifier.
Do not reinterpret existing book or generic graph objects. Keep their
simulation fixtures unchanged. Changing the bytes creates a new citation.
Durable use requires [published specifications, vectors and independent
verification](./0004-implementation-language-and-stored-formats.md).

## Evidence needed before scaling

Run [ADR 0008](./0008-scorecard-for-evaluating-changes.md) paired
experiments with the same logical corpus, requests, edits, host budgets,
failures and seeds. Vary one choice at a time. Report direct and Tor
separately, with cold and warm caches, Full ADR runs and unseen holdouts.

- **Files:** Compare inline cutoffs, fixed-size and content-defined
  splits on small files, large sequential reads and random ranges.
  Measure read success, median and 95th percentile time to the first
  verified page or 64 KiB, throughput, requests and wire bytes per
  useful byte. After an overwrite and an insertion near the beginning,
  measure reused content, objects rewritten, bytes sent and time to
  durable replication.
- **Directories:** Compare the flat draft where it fits with paged
  ordered and prefix indexes across wide and deep trees. Measure time,
  round trips and bytes for a hit, proven miss, first listing page and
  complete listing. Count metadata bytes, peak memory and objects
  rewritten by an insertion, deletion or rename.

Check these costs against real CPU and disk measurements. Reject results
that depend on incomplete reads, lost names, broken citations or network
traffic for fully retained offline reads.
