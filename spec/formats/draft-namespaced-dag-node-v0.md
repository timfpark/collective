# Namespaced draft DAG nodes (`draft-namespaced-dag-node-v0`)

**Opt-in simulation draft, not durable.** `dag-node` version 1 in the
[core draft namespace](./draft-entity-v0.md#entity-bytes) describes a
generic node in a directed acyclic graph (DAG). A leaf holds opaque bytes.
A branch maps opaque byte strings to children. Neither the keys nor the
data have filesystem semantics. See the
[conformance vectors](../vectors/draft-namespaced-dag-node-v0/README.md).

## Entity bytes

Use [draft-object-v0](./draft-object-v0.md) with serialization `0x82`.
Before compression and encryption, concatenate exactly:

```text
prefix = d767acf7bf5c45e5885c6dc4fd70e5d7 || 08 || ASCII("dag-node") || 01
node   = prefix || (leaf | branch)
leaf   = 00 || bytes(data)
branch = 01 || uvarint(entry_count) || entry[entry_count]
entry  = bytes(key) || object_ref
```

Hex pairs denote octets. The UUID is in network byte order. All lengths,
counts and the schema version use [minimal unsigned LEB128](./draft-object-v0.md#3-primitive-canonical-encodings)
through `2^64 - 1` (at most ten octets). `bytes(x)` is the octet count
followed by exactly those octets. Empty data, empty branches and an empty
key are valid. No trailing bytes are allowed.

- Order entries by strictly increasing unsigned lexicographic order of
  the key octets, ignoring length prefixes. A shorter prefix sorts first.
  Do not normalize, reorder or merge keys on read.
- Every entry carries one required [tagged object reference](./draft-object-v0.md#9-tagged-object-reference-objectref):
  `00 || cid` for a public child or `01 || cid || bytes(object_key)` for
  an encrypted child. The latter requires an **encrypted parent** and a
  1 to 255 octet object key. Use the complete self-delimiting binary
  content identifier (CID). Check the child's own reference against its
  codec when opening it.
- Preserve every occurrence of a repeated child. For the visible links,
  take only the bare child CIDs, sort by unsigned lexicographic order of
  their complete binary encodings and remove duplicates. A leaf has no
  links. Keys, reference tags and multiplicity never enter the envelope.

## Reading and failures

1. Follow the [object pipeline](./draft-object-v0.md#11-six-step-verification-and-decoding-pipeline).
   Check CID support, limit raw input to 4 MiB and verify the **exact**
   received bytes before parsing. Only oversize raw input and `CidMismatch`
   are peer faults. Blind hosts stop after validating the envelope and
   its at most 4,096 links. They can retain and serve either layout.
2. Check serialization support before permissions, then decrypt and
   decompress as declared. The 16 MiB output limit includes the prefix,
   even without compression. Durable readers and writers reject both drafts.
3. Select the layout independently at every hop. Serialization `0x81`
   requires the original `85 81` prefix instead of the one above, followed
   by the same leaf or branch fields. Serialization `0x82` requires the
   [exact triple](./draft-entity-v0.md#reading-one-object). A malformed
   prefix is `MalformedEncoding`. For a different well-formed triple,
   report `UnsupportedSchema` with the CID and full triple **before**
   examining the body. Never sniff a UUID, retry another layout or
   rewrite a citation on read.
4. Check lengths against remaining input before slicing or allocating.
   Each entry needs at least six octets (length, tag and a minimum
   four-octet CID). Reject a count above `floor(remaining / 6)` before
   iterating. Reject unknown tags, non-minimal or overflowing integers,
   truncation, misordered or duplicate keys and trailing bytes as
   `MalformedEncoding`. Apply the object key bound (`BoundsExceeded(KeyBytes)`)
   and the **distinct** child limit (`BoundsExceeded(LinkCount)`).
   Reject a keyed reference in plaintext on read and write as
   `KeyInPlaintext` (the original layout retains `MalformedEncoding`).
5. Without opening any child, compare the projected links to the envelope.
   On `LinkMismatch` report both sorted differences:
   `missing = required - visible` and `extra = visible - required`.

Every failure after the CID verifies has `PostCid` attribution. An edit
can write the new layout along a changed path and keep every untouched
reference verbatim, including references to original nodes.
