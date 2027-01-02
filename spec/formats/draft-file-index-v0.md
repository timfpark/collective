# Experimental public file indexes (`draft-file-index-v0`)

**Unstable, simulation only.** This is an alternative to the flat
[`file` v1](./draft-file-v0.md) list, not an extension of it. The caller
explicitly selects the experiment and grouping. A directory's file entry
then points to an index root. No preview reader, durable identifier or
existing schema changes. See the [vectors](../vectors/draft-file-index-v0/README.md).

## One node

Use [draft objects](./draft-object-v0.md) with draft SHA-256 CIDs
(`81 81 20` followed by 32 digest bytes), envelope and codec version
`81` and [namespaced serialization](./draft-entity-v0.md) `82`. The
public policies write without compression or encryption. Readers accept
supported compression. All references are public. The entity prefix is
the filesystem UUID `e37cce6b-9a64-4e45-b790-f50720473168` in network
byte order, hex `0a`, ASCII `file-index`, then hex `01` (schema version 1).

```text
fields = grouping || height || uvarint(byte_length) || uvarint(count)
         || entry[0] || ... || entry[count - 1]
entry  = uvarint(child_bytes) || child_width_if_index || 00 || child_cid
```

`grouping`, `height`, `child_width_if_index` when present, and reference
tag `00` are single octets. All other integers use
[minimal unsigned LEB128](./draft-object-v0.md#3-primitive-canonical-encodings),
low seven bits first, at most ten octets and at most `2^64 - 1`. Reject
overlong encodings, overflow, truncation and trailing bytes.

- Limit each index to **2,048 stored bytes** and **2,048 decompressed
  entity bytes**, in addition to the draft object limits. Require height
  1 through 4 and 1 through 16 entries. Only a height-one **root** may
  have zero entries, with length zero. There is no inline form.
- Height 1 orders whole [`data` v1](./draft-file-v0.md#data-version-1)
  leaves. Omit the width octet. Each length is 1 through 1,048,576
  decoded bytes. At greater heights include each child's immediate entry
  count (1 through 16). Require an index with that width, the same
  grouping and height exactly one lower. For a parent at height `h > 1`,
  the child's length is at least its width and at most
  `width * 16^(h - 2) * 1,048,576`.
- Start at zero. Add decoded lengths in **entry order**, with checked
  unsigned 64-bit addition. The sum must equal `byte_length` and must
  not exceed 1,073,741,824 bytes (1 GiB). Every occurrence counts,
  including repeated subtrees. References to the same CID must agree on
  kind, height, width and length. Only the visible links remove repeats
  and sort by unsigned canonical binary CID bytes.

## Canonical grouping

Start with an ordered sequence of data references and decoded lengths.
Leaf selection is a separate input. At **every** level:

1. If at most 16 references remain in the **whole level**, encode them
   as the root and stop. Ignore anchors here. Do not add a wrapper.
   A root above height 1 must therefore have child widths summing to
   **more than 16**, not just two or more children.
2. Otherwise scan left to right. Reset the count at each cut. With
   `grouping = 00` (fixed), cut after 16 references. With `01` (anchored),
   cut at the **first** reference from positions 8 through 16 inclusive
   whose first digest octet has both low bits zero, or at 16 if none.
   No other grouping is defined.
3. Emit the remaining nonempty tail as is, even one entry. Never pad,
   rebalance or retain an earlier cut just because that node exists.
   Replace each group with its node's public reference, byte length and
   width, in order. Repeat one height higher. Refuse a fifth height.

Thus fixed groups of 257 leaves give widths `16` sixteen times and `1`,
then `16, 1`, then a two-entry root. In anchored grouping a shifted
suffix can recover its old cuts. Both policies must reproduce the clean
build at **every** height after edits. Reusing an encoded group requires
the same policy, height and entire ordered sequence of child fields.

## Verification and seeks

Follow the [object pipeline](./draft-object-v0.md#11-six-step-verification-and-decoding-pipeline).
Apply the object-wide raw bound and verify the exact received CID before
parsing. A CID mismatch is a peer fault. The tighter index size limit
is a post-CID constraint. Check the decompression bound before expanding,
then the exact schema, fields, remaining input before allocation, and
all required links. Preserve `UnsupportedSchema`, `KeyInPlaintext` and
`LinkMismatch` errors. Invalid fields, inconsistent claims, wrong kinds
and noncanonical grouping are writer errors (`MalformedEncoding`).

Check the root's minimality and each opened node's child widths. A child
is on the right edge only if it is last **and** its parent is on the
right edge, starting with the root. No non-root node can skip an
earlier cut. Only right-edge nodes can end without a cut. Verify these
rules again at each occurrence of a shared node.

Require `0 <= start <= end <= byte_length`. For a nonempty half-open
range follow only intersecting intervals. Check every opened child
against its parent's claims, verifying entire data leaves before taking
slices. An empty range needs just the path and root. Never infer the
validity of an unopened subtree or substitute bytes for an unavailable
child. Establishing whole-tree conformance requires checking all children.
