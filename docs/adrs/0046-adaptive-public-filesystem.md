---
title: Adaptive directories and file manifests for public editions
description: Choose one reproducible layout for small and large public files and directories, and record its read, edit and compatibility costs.
author: Collective contributors
ms.date: 2027-01-01
ms.topic: reference
keywords:
  - adr
  - filesystem
  - directories
  - chunking
  - citations
estimated_reading_time: 8
subsystems:
  - Filesystem
  - Spec
  - Versioning
  - Docs
---

## Decision summary

Status: Accepted; amends [ADR 0018](./0018-read-only-filesystem.md);
amends [ADR 0032](./0032-collective-0-1-acceptance.md);
amends [ADR 0033](./0033-public-releases-and-local-history.md)

**Keep small directories and file manifests flat. Index each only when
it outgrows the flat form.** A manifest describes how to reconstruct
the bytes of one file. Choose the representation from the final contents,
not how they were edited. Shrinking back across a boundary must restore
the smaller form.

Sam can add photo 257 without changing how readers open a small blog
beside the album. Removing that photo must restore the original album
and every object above it if nothing else changed. We accept more reads
for a long sequential scan in exchange for larger collections, cheaper
small edits and fewer bytes for a short range.

**Scope.** This selects the public filesystem layout for
[#218](https://github.com/timfpark/collective/issues/218), not its byte
encoding. It extends the one-object reader in ADR 0018. On human merge
it resolves only the pending layout decision in ADRs 0032 and 0033.
It does not authorize durable writes, a preview change, new identifiers,
private formats, sharding or a change to replication or retrieval.

## What identifies the same edition?

Choose one immutable directory root and a relative path. A commit
selects the directory through its data root; the note and parents are
not filesystem entries. Under one versioned layout and encoding policy,
identical final public paths, kinds, bytes and included metadata must
give **the same root content identifier (CID) and the same complete map
from reachable CIDs to exact stored bytes**, including interior pages.
Compare the actual maps for clean imports and equivalent incremental
histories. One difference disqualifies the policy. A matching digest or
a successful read alone is not the test.

Apply the same construction after insertion, deletion, rename, undo and
regrowth, rebuilding affected ancestors. Reuse is an optimization, not
an input. Never encode edit order, spare capacity, old cuts or a machine
setting. Do not compare commit IDs, randomized private ciphertext,
different policies or external shard coverings.

### Names, metadata and confinement

Keep [ADR 0018's name rules](./0018-read-only-filesystem.md#names-and-confinement)
for this first durable profile, on both stored entries and requests:

- A component is 1 to 255 ASCII bytes: letters, digits, `.`, `_` or `-`.
  Reject a trailing dot, `.` and `..`. Before the first dot, reject
  `con`, `prn`, `aux`, `nul`, `com0` to `com9` and `lpt0` to `lpt9`
  ignoring ASCII case, even with an extension.
- Sort and match exact unsigned bytes, shorter prefix first. Reject
  duplicates and ASCII case collisions across the **whole directory**,
  including different pages. Never fold case for lookup. This excludes
  spaces and many real names but avoids lossy conversion, locale rules
  and dependence on a platform's Unicode tables.
- Validate the entire relative path before lookup: at most 64 components
  and 4,096 bytes including single `/` separators. The empty path selects
  the chosen root. Reject empty components, absolute paths, drive prefixes,
  backslashes, controls and escapes. Never normalize or restart above
  that root.

Include regular files, hidden entries and empty directories. Store a name,
kind and required child reference per entry. File length and byte order
belong to the file. Exclude timestamps, owners, permissions, executable
bits, extended attributes and local link identities. Two names may share
immutable bytes without promising linked edits. This preserves portable
content, not a backup of operating system attributes.

At import or extraction reject unrepresentable names, local collisions,
symbolic links, junctions and special files. Use directory-relative
operations that prevent escape even during replacement, or refuse.
Never pass a snapshot path straight to the operating system. An incomplete
scan cannot justify omitting a file or recording a removal
([ADR 0023](./0023-working-folders-and-local-editions.md)).

## Choosing and checking objects

Use the [frozen public object profile](../../spec/formats/public-object-v1.md):
SHA-256, no compression or encryption, at most 4 MiB **including** framing
and 4,096 distinct visible links per object. The entity must fit after
the actual envelope and four codec bytes. Check counts, remaining bytes,
depths and unsigned 64-bit sums before allocating or following references.
Reject overflow or excess input explicitly. Never silently change cuts,
truncate, skip entries or try another decoder to fit a limit.

For every object, bound the raw extent and verify the expected CID
**before parsing**. Check all fields in each opened object. Its visible
links must equal the sorted, distinct bare binary CIDs of all required
public references, including those not followed. Keep order and repeated
occurrences in the payload. Declarations for one CID must agree. Verify
the child's role and claims on opening it. Only the application interprets
names and manifests, not [hosts, stores or transports](./0003-storage-objects-and-application-entities.md).

### Directories (topic 023)

Use one flat directory for 0 through 256 names, counting each name even
when children repeat. Above 256, use the tested
[ordered page construction](../../spec/formats/draft-ordered-directory-v0.md#canonical-construction-and-edits):

1. Pack consecutive sorted entries from the left into leaves of 32.
   Group consecutive pages from the left, eight per index, until one
   root remains. Only the right edge may be short. No single-child root.
   Leaves have height zero; at most five index levels allow 1,048,576
   names per directory. Page boundaries are not path components.
2. Each span gives a child reference, exact name count and inclusive
   first and last names. Check height, capacity, disjoint increasing
   ranges and distinct page references. Check the next page against its
   span on descent. At 257 names there are nine leaves, two indexes of
   widths eight and one, then a two-child root. Back at 256 use one flat
   object, not the old pages.
3. For a hit check the containing range down to the entire leaf. For a
   miss inside a range check the leaf; outside the extremes check the
   nearest edge. In a gap verify **both** neighboring edges to the leaves.
   Missing, invalid or incomplete evidence never proves absence.

Validate the whole flat directory for any lookup. In a paged directory
a point proof or listing window checks the visited pages, **not** unseen
ones. List in order without opening the named files or subdirectories.
Only a complete traversal certifies global ordering, collisions and
shared-child agreement. Invalidate the listing on error. Keep the
[mount's full check before iteration](./0042-read-only-snapshot-mounts.md#names-and-open-handles).

### Files (topic 026)

- **Inline:** Store 0 through 16,384 bytes in the file itself, never
  in its directory. This saves a data fetch without forcing a listing
  to download unrelated files.
- **Split:** Above that cutoff, cut the final byte stream with the
  [tested Gear policy](../../crates/collective-sim-cli/docs/external/filesystem-corpus.md#comparing-content-defined-cuts).
  Start at zero. For every byte update the 64-bit running value to
  `2 * value + table[byte]` modulo `2^64`. Use the first 256 SplitMix64
  outputs from state zero. Test after including each byte from 64 KiB:
  require 19 leading zero bits before 256 KiB and 17 thereafter. Cut
  at the first match or at 1 MiB. Reset only at cuts, not at input
  buffers. Keep a nonempty final tail even below the minimum.
- **Flat:** Store one ordered list of lengths and whole data references
  through **both** 256 occurrences and 256 MiB. Reusing one data object
  256 times still consumes all 256 slots. Count decoded bytes, not framing.
- **Indexed:** Beyond either limit the file reference selects an index
  root directly. Apply [anchored grouping](../../spec/formats/draft-file-index-v0.md#canonical-grouping)
  at every level. If the entire level fits in 16 entries, make it the
  root. Otherwise scan from the left, cutting at the first position
  8 through 16 whose child CID's first digest byte has both low bits
  zero, or at 16. Restart at each cut. Keep any nonempty short tail;
  never rebalance. Repeat with the resulting nodes in order.

Height one points to data. Each index is at most 2,048 stored bytes
and at most 2,048 entity bytes. Enforce both a four-level index limit
and a 1 GiB file limit. An anchor pattern requiring a fifth level is
unsupported even below the byte cap. These bounds limit verification
work; the capacity trial did not measure every file up to the cap.

Check positive lengths, totals, child heights and widths, canonical
cuts and right-edge exceptions at each occurrence, including reused
subtrees. For `[start, end)` require `0 <= start <= end <= length`.
Follow only intersecting intervals, verify entire needed data objects
and check lengths before slicing. An empty range needs no data child.
Only full verification establishes all splits and grouping. Never
claim unread bytes are verified or substitute zeros or early end of file.
Keep unsupported schemas, malformed objects, unavailable bytes and
proven absence distinct.

## Evaluation

### Paired simulation

[FSX-13](../../scorecard/records/fsx-13/README.md#integration-not-another-factor)
rejected always-ordered directories with always-indexed files. At 256
names a gap proof needed three requests instead of one; the original
scan took four file metadata requests instead of one. Prefix indexing
also missed its listing and budget goals. A bounded flat-only layout
would keep those reads cheap but fail at name or part 257.

[FSX-18](../../scorecard/records/fsx-18/README.md#serial-layouts-first)
paired five layouts in [#498](https://github.com/timfpark/collective/issues/498)
and [#589](https://github.com/timfpark/collective/issues/589). Full,
frozen Holdout and separately supplied unseen inputs each used 20 seeds
on each network. All supported exact history comparisons passed: 25
for flat and 27 for each other layout. Only both-adaptive supported
257 names and 257 parts above 256 MiB **and** met both serial limits.
It added zero metadata calls across the matched small reads, below the
allowances of one per directory and two per file. Each hybrid failed
the limit for its always-indexed side. No batching or parallelism was
counted toward eligibility.

The [paired factor results](../../scorecard/records/fsx-18/README.md#which-gains-qualified)
explain the choice, not a combined speed guarantee. Compared with the
4 KiB inline control, the 4,097-byte page opened 31.9% sooner direct
and 21.7% sooner on simulated Tor. Fixed 256 KiB versus 1 MiB parts
improved the first 64 KiB by 66.7% and 23.2%. At the smaller target,
Gear reduced bytes sent on the repeated insertion by 98.95% versus
fixed cuts on both networks. Anchors can recover old group boundaries
after a shift; limiting indexes to overflow avoids their small-file cost.
Directory packing can still rewrite a long suffix or oscillate on edits
near 256. Crossing to 257 names in the nested trial wrote 14 objects
including two ancestors.

**Accepted regression:** The original full read still needed 33 serial
calls versus 12: three metadata calls in either case, but 30 data calls
versus nine. Median cold throughput in useful MiB/s, flat to adaptive,
from the [protected comparison](../../scorecard/records/fsx-18/README.md#costs-and-safety):

| Simulated network | Full | Locked | Unseen |
| --- | ---: | ---: | ---: |
| Direct | 1.684 to 1.534 | 1.684 to 1.559 | 1.684 to 1.550 |
| Tor | 0.988 to 0.586 | 0.988 to 0.632 | 0.990 to 0.610 |

Fully retained repeats made no requests. Scheduled failures earned no
latency sample. Directory shard repair missed its simulated Tor deadline;
keep whole-graph replication. The ordinary Stage 2 checks passed for
existing defaults, not a new format. No change to
[ADR 0008](./0008-scorecard-for-evaluating-changes.md) or its floors.

### Matched hardware, not simulation

The [FSX-19 report and authorization](https://github.com/timfpark/collective/issues/218#issuecomment-8289377247)
record the [#634 procedure](../../crates/collective-sim-cli/docs/external/filesystem-hardware.md)
on `5b220df`. The quieter Mac repeat and the original Pi run used one
warmup and five measurements per operation, separately for all three
layouts. The earlier Mac run with competing work was not pooled.
Medians in milliseconds, flat to adaptive:

| Device | Resident 64-byte insert | Cold 64 KiB range replay | Cold full scan replay | Process peak MiB (not median) |
| --- | ---: | ---: | ---: | ---: |
| Mac, APFS SSD | 62.687 to 15.486 | 0.535 to 0.657 | 2.352 to 4.365 | 673 to 161 |
| Pi 4, ext4 microSD | 439.219 to 87.162 | 28.019 to 8.794 | 211.593 to 214.089 | 420 to 95 |

The edit added 105,682 versus 8,411,476 object bytes. Peaks include
setup and different supported inputs. The range used fewer bytes but
one extra access; the Mac timing ranges overlap. We accept the scan cost
for capacity, edit reuse and smaller range transfers, not faster reads
on every machine.

All 120 measured cold replays recorded the expected page-padded storage
reads and zero further bytes on immediate warm repeats. These replayed
verified lengths with synthetic bytes on the **original**, still-flat
metadata, not the transitioned indexes. They show operating-system
storage reads, not cold controller caches or end-to-end durability.
Application reads were resident; ordinary buffered readbacks do not
qualify. Never add these times to simulated latency.

The [#209 observations](https://github.com/timfpark/collective/issues/209)
about dense output and familiar navigation inform the interface, not
the encoding. [ADR 0044](./0044-defer-newcomer-trial-from-filesystem-gate.md)
deferred the five timed trials to M2 without satisfying #493.

## Old citations and next steps

Follow [ADR 0016](./0016-application-entity-schemas.md). Each flat
directory, directory leaf or index, inline or flat file, file index and
data object selects its own exact namespace UUID, type and version.
These are roles, not assigned identifiers. Never inherit a decoder from
a parent. Changed fields, bounds, splitting, grouping, child rules or
meaning require a newly qualified version of the affected policy and
schemas. No unrelated migration.

Ship readers before writers and retain decoders for every released
citation. Reopen the original root and path without converting bytes
on read. Only an explicit edit or migration can write a replacement
root. The preview is not a released predecessor: start with original
files, never draft objects, IDs or caches. Keep the
[public core](./0027-durable-public-object-profile.md) and the separate
[private release requirements](./0036-private-saves-and-adaptive-compression.md)
unchanged.

Under [ADR 0004](./0004-implementation-language-and-stored-formats.md)
the following are separate gates. An identifier change can move anchors
by changing child digests. Rebuild from logical inputs and recheck exact
history independence with the final identifiers; never patch draft bytes.

| Existing work | Required outcome |
| --- | --- |
| [#350](https://github.com/timfpark/collective/issues/350) | Language-neutral candidate bytes and vectors on the frozen #344 core. Cover boundaries and one past, malformed proofs, repeats, transitions and undo. Use isolated stand-ins only. |
| [#351](https://github.com/timfpark/collective/issues/351) | Implement and test deterministic Rust writers and lazy readers in `collective-fs`, separate from production authoring. |
| [#352](https://github.com/timfpark/collective/issues/352) | Independent second-language verification, offline historical reads and compatibility matrix. Require agreement on exact final bytes and human review before freezing fresh identifiers. Stop on any mismatch. |
| [#363](https://github.com/timfpark/collective/issues/363) | Migrate callers and retire only replaced preview paths after verified replacements exist. Preserve released readers, conformance evidence and required simulation controls. |
