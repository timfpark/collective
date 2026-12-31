# Draft namespaced entities v0 (`draft-entity-v0`)

**Unstable, non-durable.** Serialization `draft-namespaced-v1` (`0x82`)
uses the [draft object](./draft-object-v0.md) envelope, content identifier
(CID), codec header, compression, encryption and bounds unchanged. Durable
readers and writers must reject this serialization. Never promote it in
place. See [ADR 0016](../../docs/adrs/0016-application-entity-schemas.md)
and the [conformance vectors](../vectors/draft-entity-v0/README.md).

## Entity bytes

Before compression and encryption, concatenate exactly:

```text
namespace_uuid[16] || uvarint(type_len) || entity_type[type_len]
                   || uvarint(schema_version) || entity_fields
```

- The namespace owner generates one UUIDv4 and publishes it with the
  schemas. Encode its 16 octets in network byte order, not UUID text or
  a display name. Compare all 16 octets. The draft filesystem namespace
  is `e37cce6b-9a64-4e45-b790-f50720473168`. Its
  [file and data](./draft-file-v0.md) and
  [directory](./draft-directory-v0.md) schemas specify their own fields.
  Collective's **core draft namespace** is
  `d767acf7-bf5c-45e5-885c-6dc4fd70e5d7`. Its assignments include
  [`commit` v1](./draft-namespaced-commit-v0.md),
  [`history-index` v1](./draft-namespaced-history-index-v0.md),
  [`access-envelope` v1](./draft-namespaced-access-envelope-v0.md),
  [`dag-node` v1](./draft-namespaced-dag-node-v0.md) and
  [`policy-record` v1](./draft-namespaced-policy-record-v0.md).
  The [library fixtures](./draft-namespaced-library-v0.md) use a
  separate application namespace, `ed9d3adb-e0e5-496f-a443-bbbeb834887c`.
- `entity_type` is 1 to 64 ASCII bytes matching `[a-z][a-z0-9-]*` in
  full. Do not normalize or fold case. Check the length against both
  the limit and the remaining bytes before slicing or allocating.
- Both integers use [minimal unsigned LEB128](./draft-object-v0.md#3-primitive-canonical-encodings)
  (at most ten octets). `schema_version` is in `1..=2^64 - 1`. Version
  128 is `80 01`: the draft identifier range applies to the serialization,
  not the UUID, name or version.
- The prefix takes 19 to 91 bytes. The exact schema defines the remaining
  fields, their canonical encoding, bounds and required children. The whole
  entity fits the 16 MiB decompressed limit. The 4 MiB raw object and
  4,096 distinct link limits still apply.

Only the serialization ID goes in the codec header. The application owns
the triple and the field codecs. Changing a field, its meaning, validation
or required references needs a new version. Never reuse a retired triple.
The [retired serialization `0x81` and one-byte tags](./draft-object-v0.md#2-identifier-namespaces-and-draft-registry)
are not aliases. Reject `0x81` at the codec check, not as a schema error.

## Reading one object

1. Follow [steps 1 through 5](./draft-object-v0.md#11-six-step-verification-and-decoding-pipeline).
   Check the exact received bytes against the expected CID before parsing.
   Hosts stop after verifying the envelope. Readers require `0x82` at
   step 3, before checking keys, for this layout. Never sniff entity bytes
   or retry a different serialization.
2. At step 6 reject truncated prefixes, invalid names, zero versions,
   overlong integers and overflow as `MalformedEncoding`. Select exactly
   one built-in decoder by `(namespace_uuid, entity_type, schema_version)`.
   Reject conflicting decoder definitions. With no match, report
   `UnsupportedSchema` with the CID and full triple. Do not interpret the
   body or infer children from the unknown schema.
3. Check all field constraints and consume the entire body. Reject trailing
   bytes. Verify required references before returning or translating the
   value. Failures after CID verification are never serving-peer faults.

Select a decoder independently for each object, not once per edition.
Retain earlier durable decoders when writers change. Reading never rewrites
a citation.

## Required children

Use [tagged `ObjectRef` values](./draft-object-v0.md#9-tagged-object-reference-objectref)
for every required child, including nested and repeated occurrences. A
keyed reference in plaintext is `KeyInPlaintext`. A bare CID mention
contributes no link. Filesystem references to one CID in one parent must
agree on tag and key ([ADR 0018](../../docs/adrs/0018-read-only-filesystem.md)).

On write, project required references to bare CIDs, sort by unsigned
lexicographic order of their complete binary encodings and remove duplicates.
This is the entire visible link list. On read, compare the derived set with
the verified links without fetching children. Report `LinkMismatch` with
both sorted differences: `missing = required - visible` and
`extra = visible - required`. Never repair the input.
