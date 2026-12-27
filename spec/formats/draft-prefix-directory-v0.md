# Draft hash-prefix directory pages v0

**Public simulation only.** These two [namespaced entities](./draft-entity-v0.md)
do not change [`directory` v1](./draft-directory-v0.md), the
[ordered pages](./draft-ordered-directory-v0.md) or the CLI preview.
There are no durable identifiers. See the [vectors](../vectors/draft-prefix-directory-v0/README.md)
and the [paired experiment](../../crates/collective-sim-cli/docs/external/directory-experiment.md).

## Routing names

Hash the exact ASCII name with SHA-256, without a length, terminator,
path, case folding, child identifier or seed. Read the first 15 bits
most significant bit first, in three groups of five. Each group selects
one of 32 slots. At depth `d`, the prefix is the unsigned integer formed
by the first `5*d` bits, zero at the root. A child in slot `s` has
depth `d + 1` and prefix `32 * prefix + s`.

The hash is only a routing aid. For example, `item-000056` and
`item-000090` both take slots `11, 4, 28` (prefix 11420). Keep both
names. Always compare the complete name bytes, never just the hash.

## Bytes of one page

Use [draft objects](./draft-object-v0.md) with namespaced serialization
`0x82`. The experiment fixes draft SHA-256 content identifiers (CIDs),
envelope and codec version `0x81`, no compression and no encryption.
Concatenate these fields without padding or trailing bytes:

```text
leaf  := uuid || 0b || "prefix-leaf"  || 01 || u(names) || entry[names]
index := uuid || 0c || "prefix-index" || 01 || u(depth) || u(prefix)
         || u(width) || child[width]
entry := u(length) || ascii[length] || kind || ref
child := slot || u(names) || ref
ref   := 00 || cid
```

- `uuid` is the filesystem UUID `e37cce6b-9a64-4e45-b790-f50720473168`
  as 16 octets in network order. Quoted strings are ASCII. Literal
  octets are hex. Type lengths and schema versions (both version 1)
  use the same `u` as the other integers: [minimal unsigned LEB128](./draft-object-v0.md#3-primitive-canonical-encodings),
  least significant group first, at most ten octets, no overflow.
- Use the [flat entry rules](./draft-directory-v0.md#names-and-order).
  Length counts bytes, 1 through 255. `kind` is one octet: `00` for a
  file, `01` for a directory. Sort leaf entries strictly by unsigned
  name bytes, shorter prefix first. Reject duplicates and ASCII case
  collisions across the whole directory, not just within one bucket.
  Repeated references count once per name and must agree on kind.
- `slot` is one octet, 0 through 31. An index lists only occupied slots,
  in strictly increasing order. `width` is 1 through 32. A child's
  `names` is its exact positive subtree count. Child page CIDs in one
  index must be distinct.
- `ref` is a public [tagged reference](./draft-object-v0.md#9-tagged-object-reference-objectref)
  with a complete self-delimiting binary CID. Leaf entries name files
  or directory roots. Index children name pages of this directory.
  All references are required. Each page's visible links are exactly
  its distinct bare CIDs sorted by canonical binary bytes.

## Canonical shape, bounds and edits

1. Validate the input and reject more than 1,048,576 names. Start at
   depth zero. A group of at most 32 names is one leaf. Only the root
   may be empty.
2. For more than 32 names at depths 0, 1 or 2, partition by the next
   five bits. Write an index over the nonempty groups, applying these
   rules recursively to each. Keep a single occupied slot when necessary;
   never skip a level or publish an empty sibling. There is no fill
   target or special last slot.
3. At depth 3, write a single sorted collision leaf of 1 through 256
   names. More than 256 names on one 15-bit route is **unsupported**:
   reject the build, never drop names, reseed or add a fourth index.
   A directory needs at most `1 + 32 + 1024 + 32768` pages. These
   levels do not count as path components.
4. After insertion, removal or rename, apply the same rules to the
   resulting set. Remove empty slots. Collapse every group reduced to
   32 or fewer names into one leaf, even after several levels of splits.
   Replace the resulting reference in each ancestor up to the filesystem
   root. Old page boundaries and enumeration order are not inputs.

## Verification, lookup and listing

Apply the [namespaced verification pipeline](./draft-entity-v0.md#reading-one-object)
to each requested page. Limit raw bytes to 4 MiB, links to 4,096 and
decompressed bytes to 16 MiB. Verify the expected CID over the exact
stored bytes **before parsing**. Require the exact schema. Preserve
`UnsupportedSchema`, codec and reference errors, `KeyInPlaintext` and
`LinkMismatch`. Invalid fields, shapes, ordering and routing are
`MalformedEncoding`. Post-verification failures are not serving-peer faults.

Check counts against bounds and remaining bytes before allocating: at
least eight bytes per entry and seven per index child. On **every**
visited index check depth and prefix against the route from the root,
all slots and counts, and the sum (33 through 1,048,576). Each child
of an index at depth `d` holds at most `256 * 32^(2-d)` names. On
descent require the child sum or leaf length to equal the parent count.
Check **every** name in a visited leaf against the entire route to it.
Reject unsorted leaves rather than repairing them.

For a point lookup, follow just the selected slot at each index. An
unoccupied slot in a checked index or no exact match in a checked leaf
proves absence. A missing, stale or invalid required page never does.
Repeat from the named child root for each intervening directory. A
point proof does not certify unvisited pages or open the named file.

For a listing, check all pages, including cross-bucket case and kind
consistency, before returning any entries. Hash order is not name order.
Sort the union by the same unsigned name bytes and return consecutive
windows of 32, with only the last possibly short. An empty directory
has no windows. The cursor is local to one immutable root, with no
stored encoding or resume token for another snapshot.
