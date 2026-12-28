# Namespaced draft access envelopes (`draft-namespaced-access-envelope-v0`)

**Opt-in simulation draft, not durable.** This assigns `access-envelope`
version 1 in the [core draft namespace](./draft-entity-v0.md#entity-bytes).
Use serialization `0x82`. The [original envelope](./draft-object-v0.md#10-access-envelope-accessenvelope)
in serialization `0x81` keeps its own bytes and content identifier (CID).
Durable readers and writers reject both. See the
[conformance vectors](../vectors/draft-namespaced-access-envelope-v0/README.md).

## Entity bytes

An access envelope binds opaque recipient grants to one target. It is a
plaintext object, distinct from the host-readable envelope of every object.
Concatenate these fields before optional compression:

```text
core      = d767acf7bf5c45e5885c6dc4fd70e5d7
prefix    = core || 0f || ASCII("access-envelope") || 01
entity    = prefix || target || uvarint(slot_count) || slots
          || uvarint(subgroup_count) || subgroups || roster
target    = 00 || cid
slots     = slot_count consecutive bytes(wrapped_grant) values
subgroups = subgroup_count consecutive (00 || cid) values
roster    = 00 | 01 || bytes(encrypted_roster)
```

Hex pairs denote octets. The UUID is in network byte order. Use
[minimal unsigned LEB128](./draft-object-v0.md#3-primitive-canonical-encodings)
for lengths, counts and the schema version (at most ten octets, through
`2^64 - 1`). Each slot occupies at least two octets including its length.
`bytes(x) = uvarint(octet_count) || x`. Each `cid` is a complete
[self-delimiting binary CID](./draft-object-v0.md#4-content-identifier-cid).

- Both the target and each subgroup use the **keyless** tag of a
  [public reference](./draft-object-v0.md#9-tagged-object-reference-objectref).
  The target field identifies what the grants bind. It is **not** the
  capability used to open the target. Never put a key in these fields.
- Zero slots are allowed. Each slot is nonempty. Sort slots strictly by
  unsigned lexicographic order of their contents, excluding length prefixes.
  The optional encrypted roster is nonempty when present. Neither opaque
  field contributes links. This format does not select a wrapping algorithm.
- Allow 0 to 4,095 subgroup envelopes. Their CIDs must be strictly
  increasing in unsigned binary order and must not include the target.
  The entire visible link list is the sorted union of the target CID
  and subgroup CIDs, with no tags or keys.

## Reading and failures

1. Follow the [object pipeline](./draft-object-v0.md#11-six-step-verification-and-decoding-pipeline).
   Reject unsupported CIDs as unverifiable. Limit raw input to 4 MiB
   and verify the exact bytes against the requested CID before parsing.
   Only oversize raw input and a CID mismatch are peer faults. Blind
   hosts stop after checking the visible envelope and its 4,096-link bound.
2. Check codec support before keys. When reading an access envelope,
   reject outer encryption as `MalformedEncoding` immediately after
   this check. Enforce the 16 MiB output bound including the entire
   prefix, even without compression.
3. Parse the [namespaced prefix](./draft-entity-v0.md#reading-one-object).
   A malformed prefix is `MalformedEncoding`. For any other well-formed
   triple report `UnsupportedSchema` with the CID and full triple without
   reading the body.
4. Check counts and lengths against remaining bytes and bounds before
   allocating or slicing. Reject `1 + subgroup_count` above the link
   bound as `BoundsExceeded(LinkCount)`. Reject a keyed reference as
   `KeyInPlaintext`, misordered or duplicate subgroup CIDs as
   `UnsortedOrDuplicateLinks`, and other field violations, including
   invalid tags, non-minimal integers, truncation and trailing bytes, as
   `MalformedEncoding`. Reject rather than reorder or deduplicate.
5. Depth starts at 1. Zero is malformed. Depth above 2 or any subgroup
   at depth 2 that declares another subgroup is
   `BoundsExceeded(AccessEnvelopeDepth)`. Check links without opening
   children. On `LinkMismatch` report both sorted differences:
   `missing = required - visible` and `extra = visible - required`.

All failures after CID verification are `PostCid`. Only after these checks
may a reader consult grants. No matching grant means `MissingPermission`.
An opened grant must yield a keyed reference to **exactly** the bound CID;
otherwise it is malformed. Follow that reference, not the keyless binding.
Reject a plaintext target as `ReferenceCodecMismatch` and authentication
failure as `DecryptionFailed`. See [ADR 0010](../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md).

## Resolving a head target

A head names a public commit or an access envelope. Verify and decode
the outer object without a key before selecting the entity. An encrypted
object at this point gives `MissingPermission`, not evidence of either kind.

- In serialization `0x81`, require the original pair `81 81` (access
  envelope) or `87 81` ([commit](./draft-commit-v0.md)).
- In `0x82`, match the complete core `access-envelope` v1 or
  [`commit` v1](./draft-namespaced-commit-v0.md) identity. A UUID beginning
  with `81` has no special meaning. Report unsupported identities without
  trying another decoder.

Apply the selected decoder's field, confidentiality and exact link checks.
Choose the layout independently again for a wrapped commit. Never infer it
from the wrapper or rewrite a citation while reading it.
