# Namespaced draft policies (`draft-namespaced-policy-record-v0`)

**Opt-in simulation draft, not durable.** A policy lists the keys that
can authorize its successor and those that can sign heads in this epoch.
It also fixes the next policy's format. This is `policy-record` version 1
in the [core draft namespace](./draft-entity-v0.md#entity-bytes), using
serialization `0x82`. The [original policy](./draft-collection-v0.md)
uses `0x81`. Neither draft is durable. See the
[vectors](../vectors/draft-namespaced-policy-record-v0/README.md).

## Stored bytes

Use the [draft object](./draft-object-v0.md) with envelope version `81`
and payload codec header `81 82 00 00` (no compression or encryption).
Hex pairs denote octets. Concatenate exactly:

```text
policy_record = schema || uvarint(policy_seq) || linkage || next_policy_format
              || governance || publishers || uvarint(min_head_seq)
schema        = namespace_uuid[16] || uvarint(type_len) || entity_type[type_len]
              || uvarint(policy_version)
linkage       = genesis_salt[32] || genesis_cid_format       (policy_seq = 0)
              | collection_id || 00 || prev_policy_cid      (policy_seq > 0)
genesis_cid_format = cid_version || hash_algorithm
next_policy_format = cid_version || hash_algorithm || envelope_version
                   || payload_codec_version || serialization_codec || schema
governance    = uvarint(threshold) || uvarint(count) || count * bytes(public_key)
publishers    = uvarint(threshold) || uvarint(count) || count * bytes(public_key)
```

- Both occurrences of `schema` use the same
  [entity prefix layout](./draft-entity-v0.md#entity-bytes). Their values
  can differ. The first selects the current decoder; the second pins the
  next epoch. The only supported triple is the 16 network-order octets
  `d767acf7bf5c45e5885c6dc4fd70e5d7`, `0d || ASCII("policy-record")`
  and `01`. There is no additional type or version byte.
- All `uvarint`s are minimal unsigned LEB128, at most ten octets, through
  `2^64 - 1`. `policy_version` is positive. Compare the complete integer,
  not an octet. The name must match `[a-z][a-z0-9-]{0,63}` exactly.
  A schema is 19 to 91 octets. Only the five single-octet identifiers
  preceding the scheduled schema obey the format ID ranges. A namespaced
  `next_policy_format` is 24 to 96 octets.
- At genesis the visible links are empty. Otherwise use the binary
  [collection ID](./draft-collection-v0.md#3-self-certifying-collectionid)
  and a [public reference](./draft-object-v0.md#9-tagged-object-reference-objectref)
  to the previous policy (`00` then its complete binary CID). The visible
  links are exactly that bare CID. A keyed or untagged reference is
  malformed. No signing keys or schema fields enter the envelope.
- `bytes(x)` is `uvarint(length) || x`. Keep the
  [original key and threshold rules](./draft-collection-v0.md#51-entity-payload-binary-encoding):
  each list has 1 to 64 distinct keys of 1 to 256 octets, strictly
  increasing in unsigned byte order, and `1 <= threshold <= count`.
  `min_head_seq` is positive. Reject trailing bytes. Keep the 4 MiB raw,
  4,096-link, 16 MiB decoded and 1,024-policy limits. Check lengths
  against bounds and remaining input before slicing or allocating.

## Verification order

Apply [collection verification](./draft-collection-v0.md#91-verify_policy_chain)
including its bounds and fault attribution, with these rules for identities:

1. At genesis, check the expected `CollectionId` against the exact raw
   bytes **before parsing**. Its domain-separated digest commits to the
   serialization and schema. Check the envelope and codec. Select the
   enabled layout by the verified serialization only. A legacy reader
   reports `UnsupportedFormat` for `0x82`. Never sniff a prefix, fall
   back or rewrite. An unknown well-formed genesis triple is
   `UnsupportedSchema` (`PolicyGap`) without reading the body. Compute
   the genesis CID over the original bytes using `genesis_cid_format`;
   its hash algorithm must match the collection ID's.
2. In every accepted policy check the syntax of `next_policy_format`.
   Reject identifier sentinels `00` and `ff` and enforce the active
   draft policy. The **enclosing serialization** fixes the pin layout,
   even for a future codec. A legacy pin is always six octets, including
   one version byte. A namespaced pin always carries the full prefix.
   Unknown but well-formed pins do not prevent use of the current epoch.
3. Before inspecting a successor, its certificate or competing candidates,
   check support for its predecessor's entire pin. Only `81` on a legacy
   chain and `82` on a namespaced chain are supported serializations.
   A scheduled switch in either direction or an unsupported identifier
   is `UnsupportedFormat`; an unknown scheduled triple is `UnsupportedSchema`.
   Both are `PolicyGap`, not a peer penalty or fork. Changing layouts
   requires a new genesis and collection ID.
4. Check the endorsement's collection, next consecutive sequence and
   pinned CID format. Verify the exact raw bytes against that CID before
   parsing. Require the pinned outer format and no compression or
   encryption. A differing serialization or other single-octet identifier
   is `NonCanonicalFormat`. Compare the actual triple with the supported
   pin **before reading fields**. A well-formed mismatch is
   `NonCanonicalSchema` with both triples, even for an unknown version.
   Both violations are `Protocol` errors, before fork classification.
5. Enforce sequence, collection ID, predecessor CID, exact visible links,
   previous governance quorum and local anchor continuity as in the
   original chain. Apply the same checks for paged chains and
   [conflict evidence](./draft-collection-conflict-v0.md). Never advance
   on a failed step.

At either prefix, truncation, an invalid name or length, zero version,
non-minimal integer or overflow is `MalformedEncoding` (`Protocol`).
An unsupported schema error includes the UUID, type and full version.
Raw size or digest failures remain `Peer` faults.

## Detached messages

The record contains no signatures. Keep the [endorsement](./draft-collection-v0.md#7-detached-policyendorsement-record_kind--0x81)
and [signed head](./draft-collection-v0.md#8-bounded-signedhead-record_kind--0x82)
formats, signature roles and domains unchanged. In particular, sign
`ASCII("collective.policy.v1") || 00 || collection_id || u64_be(policy_seq) || policy_cid`
with the **previous** governance keys. The transcript uses eight big-endian
sequence octets, not the wire integer. Sign heads with the **current**
publishers over `ASCII("collective.head.v1") || 00 || signed_head_body`.
The collection ID and policy CID change with the stored bytes; never
reuse signatures across layouts. A scheduled hash change affects the
successor's CID and head hash, not the scheduling epoch's.
