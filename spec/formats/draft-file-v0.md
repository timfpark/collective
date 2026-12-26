# Draft files and data v0 (`draft-file-v0`)

**Unstable, non-durable.** These are the two file-related schemas from
[ADR 0018](../../docs/adrs/0018-read-only-filesystem.md). Each file
occupies one object. A small file holds its own bytes; a larger file
lists whole data objects in reading order. This draft does not prescribe
where to split a file. See the [test vectors](../vectors/draft-file-v0/README.md).

## Identity and framing

Use [draft objects](./draft-object-v0.md) with draft content identifier
(CID), envelope and codec versions `0x81` and the
[namespaced serialization](./draft-entity-v0.md) `0x82`. The CID hashes
the entire stored object, not the file contents. The existing hash,
compression and encryption rules apply unchanged. Durable readers and
writers must reject drafts. Never promote draft identifiers in place.

Before compression and encryption, concatenate the following fields:

```text
entity = namespace_uuid[16] || 04 || type[4] || 01 || fields
```

`namespace_uuid` is `e37cce6b-9a64-4e45-b790-f50720473168` in network
byte order. The type is the exact ASCII string `file` or `data`. Hex
`04` and `01` are the type length and schema version 1. These schemas
assign no new codec or one-byte entity identifiers.

File and data lengths and counts use
[minimal unsigned LEB128](./draft-object-v0.md#3-primitive-canonical-encodings)
(`uvarint`, least significant seven bits first, at most ten octets,
maximum `2^64 - 1`). Reject overflow, overlong encodings, truncation
and trailing bytes. All limits below are inclusive, in addition to the
[object limits](./draft-object-v0.md#12-normative-draft-object-v0-bounds-and-canonical-summary):
4,194,304 stored bytes, 16,777,216 decompressed entity bytes and 4,096
distinct links per object.

## `data` version 1

```text
fields = uvarint(length) || content[length]
```

Require 1 to 1,048,576 octets (1 MiB maximum). Content is arbitrary
binary data. There are no child references or visible links.

## `file` version 1

```text
fields = uvarint(file_length) || form || body

form 00: body = content[file_length]
form 01: body = uvarint(part_count) || part[0] || ... || part[part_count - 1]
         part = uvarint(part_length) || object_ref
```

`form` is one octet, not a format identifier. No other values are valid.
Count decoded content bytes only, excluding all framing and keys.

| File length | Required form | Body and links |
| --- | --- | --- |
| 0 to 4,096 | `00` (inline) | Exactly the stated bytes, no second length and no links. An empty file's fields are `00 00`. |
| 4,097 to 268,435,456 (256 MiB) | `01` (parts) | 1 to 256 parts, each 1 to 1,048,576 bytes. At most 256 distinct links. |

Each [tagged reference](./draft-object-v0.md#9-tagged-object-reference-objectref)
is required: `00` followed by a self-delimiting CID for public data, or
`01` followed by a CID, `uvarint(key_length)` and 1 to 255 key bytes
for encrypted data. Only an encrypted file may carry a keyed reference.
References to the same CID must agree on tag, key and part length.

Start at offset zero. Add each part length with checked unsigned 64-bit
arithmetic, rejecting overflow. Count **every occurrence** toward both
the part count and the sum. The sum must equal `file_length`. Concatenate
the complete decoded data strings in sequence order, with no gaps,
padding or text conversion. Never truncate an input to make it fit.

For visible links only, take the distinct bare child CIDs and sort by
unsigned lexicographic order of their complete binary encodings. For
example, parts `X, Y, X` of 4,096 bytes each give a 12,288-byte file.
If `Y` sorts before `X`, the links are `Y, X`, not the reading order.

## Verification and errors

1. For each object follow the [six-step pipeline](./draft-object-v0.md#11-six-step-verification-and-decoding-pipeline).
   Check the size and verify the exact raw bytes against the expected CID
   **before parsing**. A mismatch is a serving-peer fault. Hosts stop
   after the envelope. Readers check the codec, key agreement and bounded
   decoding before selecting the exact schema.
2. At step 6 check bounds and remaining input before allocating. Each
   part takes at least six octets: a length, a reference tag and a CID
   of at least four octets. Never allocate file contents from a declared
   total. Reject invalid fields, forms, counts and lengths as
   `MalformedEncoding`. Report a keyed reference in a plaintext payload
   as `KeyInPlaintext`. Check all [required links](./draft-entity-v0.md#required-children)
   without fetching children. Report `LinkMismatch` with both sorted
   differences; never repair a faulty list.
3. When reading a part, verify its entire object using its own reference
   and schema. A known wrong kind or a decoded data length different
   from `part_length` is `MalformedEncoding`. An unfamiliar schema is
   `UnsupportedSchema`. Never substitute bytes for an unavailable part
   or claim to have verified unread parts. Failures after a successful
   CID check are not serving-peer faults.
