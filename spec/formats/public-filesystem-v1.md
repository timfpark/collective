# Public filesystem v1

This specifies the [adaptive layout](../../docs/adrs/0046-adaptive-public-filesystem.md)
on [public object v1](./public-object-v1.md). Adding photo 257 changes
one directory from a list to a tree. Removing that photo must restore
the original bytes, including those of every ancestor.

## Profile selection

**Freeze only on human-approved merge.** Until review of the
[exact evidence](../README.md#public-filesystem-v1-qualification-record)
and a final collision check, this is an isolated proposal, not an
assignment or reservation. That merge freezes this specification, the
[seven schema bindings](../vectors/public-filesystem-v1/bindings.json)
and the [passing vectors](../vectors/public-filesystem-v1/README.md)
together. It does not enable authoring, sharing or a preview upgrade.

Select this policy **before** reading input. `FS_NS` is UUIDv4
`7e16ab78-b862-400f-ba51-0c6fba685005`, the 16 octets
`7e16ab78b862400fba510c6fba685005` in network order. No new registry
octets. Use only the seven version 1 types below. The test-only second
inline version is not assigned. Neither the retired candidate namespace
`cd141aa5-c3a7-45ef-9d85-7216e6390c5a` nor the draft filesystem namespace
`e37cce6b-9a64-4e45-b790-f50720473168` is an alias. An intact unfamiliar
schema gives `UnsupportedSchema`, even under a supported parent.
Never sniff, fall back to another layout or convert on read.

## One object

`||` concatenates octets, hex pairs are single octets and `x[n]` is
exactly `n` consecutive values. No padding, implicit defaults, optional
metadata, indefinite lengths or trailing input. All bounds are inclusive.

```text
raw      = 01 || u(link_count) || cid[link_count] || 01 01 00 00 || entity
entity   = FS_NS || bytes(type) || u(1) || fields
cid      = version || hash || digest_length || digest
public   = 01 01 20 || SHA-256(raw)
ref      = 00 || cid
bytes(x) = u(octet_length(x)) || x
```

- `u` is minimal unsigned LEB128, 0 to `2^64 - 1`. Emit the least
  significant seven bits first; bit 7 is set exactly when another group
  follows. Use one to ten octets. No multibyte value ends in `00`; a
  tenth octet must be `01`. Thus 0, 128 and 256 are `00`, `80 01` and
  `80 02`. Use `u` for the schema version and all filesystem counts,
  heights, widths and lengths. `kind` and reference tags are single
  octets, not registry identifiers.
- Writers use `public` for every content identifier (CID): one octet
  each for CID version, hash algorithm and digest length, then all 32
  SHA-256 digest octets in standard order. Hash **all original raw
  bytes** once, including the envelope and four codec octets but no
  external framing or self CID. Text is lowercase ASCII hex of the
  entire binary CID (70 characters). The envelope version, codec
  version and namespaced serialization are each `01`. Compression and
  encryption are both `00` (none).
- Apply [public v1 registry and CID framing](./public-object-v1.md#profile-selection)
  everywhere, including inside `ref`. Frame unfamiliar non-draft CIDs
  with 1 to 255 digest octets (always 32 for SHA-256). Preserve them
  in order but do not claim their targets are verifiable. No key is
  allowed. `01` in the reference tag is `KeyInPlaintext` immediately;
  any other nonzero tag is malformed.
- Each `ref` is required. The envelope lists **exactly** the bare CIDs
  of all `ref` fields in this object, once each, in strictly increasing
  unsigned binary order, shorter prefix first. No transitive links,
  mentions, order hints or keys. Preserve repetitions and order in the
  entity. Compare all links even for an empty read. Hosts, stores and
  transports need no schema knowledge.
- Limit `raw` to 4,194,304 octets, links to 4,096 and the entity to
  4,194,304 minus the actual envelope length minus four. A `file-index`
  has tighter bounds below. Refuse an input that cannot fit on write;
  never change a cut or omit an entry to make it fit.

## Exact schema triples and fields

`FS_NS` is 16 octets in network order, not UUID text. Each schema below
has that namespace, the **literal ASCII type** shown and version `1`.
Compare all three on **each** object; never inherit a decoder.
The grammar after the prefix, in wire order, is:

```text
directory       = u(n) || entry[n]
directory-leaf  = u(n) || entry[n]
directory-index = u(height) || u(width) || span[width]
entry           = bytes(name) || kind || ref
span            = u(names) || bytes(first) || bytes(last) || ref

inline-file     = bytes(content)
data            = bytes(content)
flat-file       = u(total) || u(n) || part[n]
file-index      = u(height) || u(total) || u(width) || child[width]
part            = u(length) || ref
child           = part                                      (height = 1)
                | u(length) || u(child_width) || u(parts) || ref
                                                            (height > 1)
```

`kind` is `00` for a regular file and `01` for a directory. A directory
root is a `directory` or `directory-index`. A file root is an
`inline-file`, `flat-file` or `file-index`. The entry points **directly**
to that root, never to a wrapper, `data` or a `directory-leaf`.
References to the same CID must agree on kind and every common claim
(page height, count and extremes, or file height, width, parts and
length). Check this within each object and across all visited objects.
Use the selected directory CID for the entire operation. For a
[commit](./public-history-v1.md#commit), start at its `data_root`;
neither the commit nor its ancestry belongs to the filesystem.

## Names and scope

Use the same rules for entry names, span endpoints and query components:

1. Require 1 to 255 octets, each an ASCII letter, digit, `.`, `_` or
   `-`. Reject a trailing dot, `.` and `..`. Up to but excluding the
   first dot (or the whole name without a dot), reject `con`, `prn`,
   `aux`, `nul`, `com0` through `com9` and `lpt0` through `lpt9`,
   ignoring ASCII case.
2. Match and sort exact unsigned bytes, shorter prefix first. Reject
   duplicates and **any** pair equal after mapping `A..Z` to `a..z`
   across the entire directory, not just neighbors or one page. Never
   fold for lookup, normalize, escape or substitute names.
3. Validate the **whole** relative path before fetching. Empty selects
   the root. Otherwise require 1 to 64 components and at most 4,096
   octets including one `/` between components. No empty component,
   absolute path, drive prefix, backslash, control or escape syntax.
   Apply the same limits to every included path. Page edges do not
   count as components.

Include regular files, hidden entries and empty directories. The only
entry metadata is the exact name and kind. Length and bytes belong to
the file. No timestamps, owner, permissions, executable bit, extended
attributes, local link identities, exclusions or edit history. Sharing
an immutable child does not couple subsequent edits.

At import or extraction refuse unrepresentable names, local collisions,
symlinks, junctions and special files. Use directory-relative operations
that prevent escape even during replacement or refuse. Never pass a
snapshot path directly to the operating system. An incomplete or changing
scan is not a deletion or a smaller valid import.

## Directories

Sort the complete input by name; readers reject unsorted input. Count
**names**, not distinct children. Use `directory` for 0 to 256 names
only. At 257 through 1,048,576 names:

1. Pack consecutive entries from the left in `directory-leaf` pages
   of 32, height zero. Pack consecutive pages from the left in groups
   of eight into `directory-index` pages one level higher. Repeat until
   one root remains. Only the rightmost group at each level may be
   short. Keep even a one-child tail, never a one-child root. No empty
   page. At 257 the widths are nine leaves (eight full and one single),
   then `8, 1`, then `2`. At 256 discard the entire page structure.
2. Each span names one child page and commits its exact entry count
   and **inclusive** first and last names. Height `h` is 1 to 5,
   width 1 to 8. Each child holds 1 to `32 * 8^(h-1)` names. All
   except the last must be full; the last must also be full off the
   global right edge. Derive an index's count by summing its spans;
   take the two outer endpoints as its extremes. A root index must
   have at least two children and more than 256 names.
3. Check **all** spans of an opened index. Require `first <= last`,
   equality exactly for one name, and each `last` strictly below the
   next `first`. Page references must be distinct within this directory.
   Check case collisions among known names, including endpoints at
   different entry positions. Repeated descriptions of the same
   position must agree. On descent require the child page type for
   height `h-1`, that exact height, count and both extremes. Validate
   each opened leaf in full. Never treat an interior page as a new
   directory.

### Lookup, absence and listing

Check the entire flat directory for any query. In an index descend into
the span containing the query. For a query below or above all spans,
follow the nearest outer edge to its leaf. In a gap, check **both** the
left neighbor's rightmost path and the right neighbor's leftmost path,
in that order, down to the leaves. Repeat the rule at each level.
Compare exact names in the resulting checked entries. Only a complete,
valid proof with no match gives `Absent`. An unavailable, corrupt or
contradictory proof never does. Repeat from the checked child directory
for each further component. A listed name does not prove availability.
Looking up a final name returns its declared kind and CID without
opening the target. The empty path requires a checked directory root
but no descent. For a further component the declaration must be a
directory; for a byte read it must be a file. On opening, check that
the target actually has that role.

List in entry order, walking pages leftmost first, **without opening**
named children. For windows of up to 32 entries carry the remaining
spans, positions and collision checks forward under the same immutable
root. A failure invalidates the listing, not an end marker. A point
proof or window checks only visited pages. Only a complete listing
certifies global ordering, collisions and consistency of declarations
within that directory. A mount must finish that check before iteration.

## Files

Lengths count decoded content octets without framing. Use `inline-file`
for 0 to 16,384 octets only. Above that, split the **final** byte stream
from offset zero. Each `data` holds one whole nonempty part of at most
1,048,576 octets. Reconstruct by concatenating in occurrence order,
without holes, offsets, padding or text conversion.

### Gear splitting

Generate `table[0..255]` once with SplitMix64. In this algorithm alone,
arithmetic wraps modulo `2^64`. `>>` shifts right with zero fill, `^`
is bitwise exclusive-or. Constants prefixed by `0x` are hexadecimal.

```text
s = 0
for i = 0 through 255:
    s = s + 0x9e3779b97f4a7c15
    z = s
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
    z = (z ^ (z >> 27)) * 0x94d049bb133111eb
    table[i] = z ^ (z >> 31)

h = 0; size = 0
for each unsigned octet b:
    h = 2*h + table[b]
    size = size + 1
    bits = 19 if size < 262144 else 17
    if size == 1048576 or (size >= 65536 and (h >> (64-bits)) == 0):
        emit the current part including b
        h = 0; size = 0
if size != 0: emit the remaining part
```

Update even below the minimum. Reset **only** at a cut, not between
input buffers. The last tail may be one octet. A cut exactly at the
end produces no empty part. As a check, the first and last table words
are `0xe220a8397b1dcdaf` and `0x5a5832bb47bcf19e`.

### Manifest selection and grouping

Use `flat-file` when **both** the occurrence count `n` is 1 to 256 and
`total` is 16,385 to 268,435,456. Otherwise, above either upper bound,
use a `file-index` root. Limit every file to 1,073,741,824 octets.
Each part is one occurrence even when its CID repeats. Start with the
ordered parts. At **every** index level:

1. If the **entire level** has at most 16 entries, put them all in the
   root and stop. Ignore anchors in the root.
2. Otherwise scan from the left. End a group at the **first** position
   8 through 16 (one-based) whose child CID's first **digest** octet
   has both low bits zero, or at 16 regardless. Restart at position 1.
   Keep any nonempty final group, even a single entry. Do not rebalance.
3. Encode each group as one node, derive its CID, then use those nodes
   in order as the next level's children. Refuse a fifth index level,
   even below the byte cap. Do not retry with different anchors.

Check each index against **both** 2,048 raw octets and 2,048 entity
octets including its prefix. With identity transforms the raw limit
always binds first. Height is 1 to 4 and width 1 to 16.
Height 1 and flat manifests point only to `data`. At higher levels
require `file-index` children one level lower. `child_width` is that
child's immediate width (1 to 16); `parts` is its whole subtree's
occurrence count, **not** its link count. This lets a short read check
the root's form without opening every node.

- Each `length` is positive and names the child's entire decoded byte
  length. Sum in order, counting every occurrence; require exact,
  positive `total`. Derive a node's part count by summing `parts`
  (one per `data`). Check running sums against the byte and part caps.
  At most 16,384 parts can fit. For `p` parts require at most
  `p * 1048576` octets and at least `p * 65536`, except that the
  **last** part on the right edge may be as short as one octet.
- An indexed root must exceed the flat limits, have at least two
  entries and have child widths summing to **more than 16**. Otherwise
  it wraps a level that should itself have been the root. No non-root
  group may skip an earlier cut. Only a right-edge group may end
  without a cut; all other groups have at least eight entries. Check
  the declared child widths too. Root starts on the right edge; only
  the last child of a right-edge node inherits that status.
- At height `h > 1`, a child of width `w` declares at most
  `w * 16^(h-2)` parts. It declares at least `w * 8^(h-2)` off the
  right edge, or `(w-1) * 8^(h-2) + 1` on it: only its final branch
  can be short. In particular `parts == child_width` at height 2.
- On **each occurrence**, check opened children against their declared
  roles, height, width, parts and length. For `data`, rescan from
  zero: no cut may precede its end and a nonfinal occurrence must end
  at a cut. Recheck context even for cached or shared subtrees.
  Only checking every occurrence certifies all splits and groups.

### Byte ranges

After checking the path and file root require unsigned offsets
`0 <= start <= end <= total` (`total` is the content length for an
inline file). For `[start,end)` with equal endpoints return no bytes
and open no children. Otherwise use checked prefix sums starting at
zero. Visit only intervals `[lo,hi)` with `lo < end` and `start < hi`,
in order. Verify each needed data object **in full** before slicing
`[max(lo,start)-lo, min(hi,end)-lo)` from it. Never certify unvisited
bytes, substitute zeros or report early end of file on failure.

## Verification, limits and first failure

Stop at the first failure. Apply the [six public checks](./public-object-v1.md#read-order-and-first-failure)
to **every** object. Keep their step, details and fault attribution.

1. Frame the expected CID and check support. Check the raw limit and
   verify the exact received bytes **before parsing**. Only oversized
   or mismatched peer bytes are peer faults. Discard mismatches.
   `UnavailableLocally`, `CorruptLocalData`, unsupported identifiers
   and transport failures are distinct; none proves absence.
2. Check the complete envelope, counts, CID framing and strict link
   order. An unknown envelope means unknown children, not a leaf.
   Hosts stop here. After a matching hash, failures are `PostCid`,
   never serving-peer faults.
3. Check all four codec slots in order. No draft identifiers, including
   in embedded CIDs. Do not inspect a body under an unsupported codec.
4. Check public access. A supplied or expected key fails with
   `ReferenceCodecMismatch`.
5. Check the output bound even with identity transforms.
6. Validate the UUIDv4 prefix, 1 to 64 ASCII type octets matching
   `[a-z][a-z0-9-]*` in full and positive version. An unfamiliar triple
   is `UnsupportedSchema` with CID and triple, before body inspection.
   For a known type apply the following checks in order.

At step 6 check the tighter index byte bounds first (raw, then entity).
Read fields left to right. Reject a short, overlong or overflowing
integer before using it. Check the upper bound, then minimum, then
remaining input **before** allocating, slicing or iterating. Require
at least 8 octets per entry, 10 per span, 6 per part and 8 per higher
file child (a framed CID can be as short as four). Check each item's
values and local relationships before the next, then aggregate claims
and exact end. For local checks allow the final child to be on the
right edge; tighten on descent. Use checked unsigned 64-bit arithmetic
for all counts, sums, offsets and capacities. Never wrap.

| Upper bound exceeded (`BoundsExceeded` field) | Maximum |
| --- | ---: |
| `NameBytes`, `PathBytes`, `Components` | 255, 4,096, 64 respectively |
| `DirectoryEntries`, `LeafEntries` | 256, 32 respectively |
| `DirectoryHeight`, `DirectoryWidth`, `DirectoryNames` (per span) | 5, 8, child capacity respectively |
| `InlineBytes`, `DataBytes` (also part length) | 16,384, 1,048,576 respectively |
| `FlatBytes`, `FlatParts` | 268,435,456, 256 respectively |
| `FileBytes`, `FileParts` | 1,073,741,824, 16,384 respectively |
| `FileHeight`, `FileWidth` (also child width) | 4, 16 respectively |
| `IndexRawBytes`, `IndexEntityBytes` | 2,048 each |

`BoundsExceeded` gives field, actual and limit. Other invalid fields,
minima, names, order, collisions, duplicate page references, impossible
claims, inconsistent declarations for one CID, arithmetic overflow,
truncation and trailing input are `MalformedEncoding`. Compare required
and visible links next: `LinkMismatch` gives both sorted differences
`missing = required - visible` and `extra = visible - required`.
Only then check the expected role (`WrongEntityType` for a known valid
entity in the wrong role), parent claims and contextual rules. False
claims, conflicting declarations across visited objects and noncanonical
forms, edges, cuts or grouping are `MalformedEncoding`. Report the
failing object. Do not fetch children to repair a failure.

An invalid query path (including either path limit) is `InvalidPath`
before lookup; using a file as a directory or conversely gives
`NotDirectory` or `NotFile`. Invalid ranges give `InvalidRange` before
following parts. These are request errors, not bad objects. On full
traversal check `Components`, then `PathBytes` on each extended path
before descent. Reject unsafe imports and over-limit inputs without
producing a root. `DirectoryNames` at import is limited to 1,048,576.
A fifth level during file construction exceeds `FileHeight`.

One point proof visits at most `1 + 2*5` directory pages per component.
A full directory has at most 37,449 pages. A file has at most 4,369
indexes and 16,384 data occurrences. For a full tree check each path,
including shared children, under the path limits. Use finite local
object, byte and work budgets, charging repeated traversal as work.
Check before spending; exhaustion is `ResourceLimit`, an incomplete
operation, never absence, corruption or success.

## Identity and compatibility

For each checkpoint, build once from the complete final public paths,
kinds, bytes and included metadata and separately by applying edits
to the previous tree. Rebuild affected ancestors. Insertion, deletion,
rename, replacement, shrink, undo and regrowth all apply the same rules
from the left. Reuse requires identical fields and valid context; old
cuts, packing and spare capacity are never inputs.

Starting at each directory root, follow verified links to exhaustion.
Require the **same root CID, same reachable CID set and byte-for-byte
equal raw value at every CID**, including all interior nodes. Exclude
unreachable leftovers. A hash summary, object count or successful read
is not this comparison. One difference disqualifies the policy. Do not
compare commit IDs, private randomized ciphertext, other policies or
external shard coverings.

Keep the original decoders, hash verification and vectors for every
released citation, even after retiring a writer. Reopen an old root or
commit offline without modifying the retained bytes. A missing parent
is a history gap, not a missing file. An explicit edit or migration can
produce a new root; it cannot replace the old citation. Start from
original files, never draft objects, test identities or preview caches.

Changes to meaning, bounds, fields, cuts or required children need a
newly qualified policy and affected schema versions. Ship read support
before writers. Follow the [release gate](../../docs/adrs/0027-durable-public-object-profile.md#qualifying-a-candidate-without-reserving-identifiers):
rebuild from logical inputs since child digests and anchors can move.
Any changed byte or mapping invalidates the evidence. Stop on any
disagreement; never freeze a subset or reuse a retired identity.
