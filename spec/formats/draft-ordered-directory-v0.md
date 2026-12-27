# Draft ordered directory pages v0

**Unstable, public simulation only.** These are two new
[namespaced entities](./draft-entity-v0.md), not a change to
[`directory` version 1](./draft-directory-v0.md), its 256-entry limit or
the CLI preview. No durable identifiers are assigned. See the
[vectors](../vectors/draft-ordered-directory-v0/README.md) and the
[comparison](../../crates/collective-sim-cli/docs/external/directory-experiment.md).

## Bytes of one page

Use the [draft object](./draft-object-v0.md) with `0x82` serialization.
The comparison fixes draft SHA-256, envelope and codec version `0x81`,
no compression and no encryption. Each page has its own content identifier
(CID) covering its exact stored bytes. The root reference alone selects
one directory. A page boundary is **not** a path component.

Concatenate the following bytes without padding or trailing fields:

```text
leaf  := uuid || 0c || "ordered-leaf"  || 01 || u(entries) || entry[entries]
index := uuid || 0d || "ordered-index" || 01 || u(height) || u(width)
         || span[width]
entry := name || kind || ref
span  := u(names) || first:name || last:name || ref
name  := u(length) || ascii[length]
ref   := 00 || cid
```

- `uuid` is the filesystem namespace `e37cce6b-9a64-4e45-b790-f50720473168`
  as 16 octets in network byte order. Quoted strings are ASCII. Other
  literal octets are hex. Both types have schema version 1.
- `u` is [minimal unsigned LEB128](./draft-object-v0.md#3-primitive-canonical-encodings)
  (least significant group first, at most ten octets, no overflow).
  Use it also for type lengths and schema versions.
- Use the [flat name and entry rules](./draft-directory-v0.md#names-and-order)
  throughout, including for range endpoints and queries. Lengths count
  bytes, 1 through 255. Sort by exact unsigned bytes, shorter prefix first.
  No normalization. Reject duplicate or ASCII case-colliding names across
  the **whole directory**, not just adjacent entries. Match case exactly.
- `kind` is `00` for a regular file, `01` for a directory. `ref` is a
  public [tagged reference](./draft-object-v0.md#9-tagged-object-reference-objectref)
  with a self-delimiting binary CID. A leaf names files or directory
  roots. An index names only pages in this directory. Shared values
  count once per name; declarations for one CID must agree on kind.
  No file length, contents, timestamps or other metadata are included.
- Every reference is required. The visible links of **each** page are
  exactly its distinct referenced CIDs in canonical binary order. The
  order of links need not be the order of entries or spans.

## Canonical construction and edits

1. Validate the entire input. Sort and pack from the left in consecutive
   groups of 32 names. A leaf has height 0 and `entries` in `0..=32`.
   Use one empty leaf for the empty directory and no other empty pages.
2. While more than one page remains, group them from the left in runs of
   eight. Replace each run with an index one level higher. Within it,
   record each child's exact number of names and inclusive first and
   last names, followed by its reference, in ascending range order.
   Stop at one page. Height is at most 5, so a directory contains at most
   `32 * 8^5 = 1,048,576` names. Reject excess input.
3. Insert, remove or rename in the old directory, then apply the same
   packing rule. Overflow shifts entries to the right, deletion pulls
   entries from the right, empty trailing pages disappear and a sole
   root child replaces its parent. Repeat up to the filesystem root,
   replacing only the affected child reference in each ancestor. No
   history, spare slots or previous cuts enter the encoding.

For example, 256 names fill eight leaves under one index. Name 257
requires nine leaves, two indexes of widths eight and one, and a new
root of width two. Removing any one name restores the two-level shape,
not necessarily the same bytes. Undoing the insertion must restore every
original CID and byte.

## Verification and proofs

Apply [steps 1 through 6](./draft-entity-v0.md#reading-one-object) to
**each** requested page. Limit raw bytes to 4 MiB, links to 4,096 and
decompressed output to 16 MiB. Verify the expected CID before parsing.
Require the exact schema. Preserve `UnsupportedSchema`, reference and
codec errors, `KeyInPlaintext` and `LinkMismatch`. Bad fields, ordering,
collisions or inconsistent spans are `MalformedEncoding`. Failures after
CID verification are not serving-peer faults.

Check counts against bounds and remaining bytes before allocating:
at least eight bytes per entry and ten per span. Reject unsorted input
rather than fixing it. An index has height `h` in `1..=5` and width in
`1..=8` (at least two at the root). Check **all** spans in a visited index:

- Each child has capacity `32 * 8^(h - 1)`. All but the last must have
  exactly that many names. The last has 1 through capacity. Child page
  CIDs must be distinct.
- `first <= last`, with equality exactly for one name. Require each
  `last` to be strictly below the next `first`. Reject case collisions
  among distinct endpoints.
- On every descent require the child's height to be `h - 1`. Compare
  its actual count and extreme names exactly with the parent span.
  For an index use the sum of child counts and the outer endpoints.
  Thus even a short right edge must have the correct height.

For a lookup, descend into the containing range. Before or after the
whole range, descend to the nearest edge. In an internal gap, verify
**both** neighboring edges down to the leaves. Validate each selected
leaf in full and compare the exact name. Only an exhausted, valid proof
can establish absence. A missing page, invalid input, truncated proof,
unavailable peer or CID failure cannot. Repeat from the chosen child
root for each intervening directory; never open a file to answer a
directory question.

For a listing, keep the remaining authenticated spans in order, descend
leftmost first and return successive windows of up to 32 entries. Check
case collisions and repeated child declarations across visited leaves.
The cursor is local to this root and has no stored encoding. An error
invalidates the listing, not an end marker. A point proof or first window
does not certify unvisited pages. Only a complete traversal checks the
entire directory, including nonadjacent case variants.
