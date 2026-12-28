# Namespaced draft commits (`draft-namespaced-commit-v0`)

**Opt-in simulation draft, not durable.** This is `commit` version 1 in
the [core draft namespace](./draft-entity-v0.md#entity-bytes). The
assignment is immutable. Use serialization `0x82`, never an alias for
the [original commit](./draft-commit-v0.md) in serialization `0x81`.
The same edition data can have two different commit CIDs. Neither draft
passes durable policy. See the [vectors](../vectors/draft-namespaced-commit-v0/README.md).

## Entity bytes

Concatenate these fields before compression and encryption:

```text
prefix      = d767acf7bf5c45e5885c6dc4fd70e5d7 || 06 || ASCII("commit") || 01
body        = data_root || uvarint(parent_count) || parents
            || committed_at || bytes(message)
commit      = prefix || body || author
committed_at = 00 | 01 || u64_be(timestamp)
author      = 00 | 01 || bytes(label) | 02 || bytes(public_key) || bytes(signature)
```

Hex pairs denote octets. Use [draft object primitives](./draft-object-v0.md#3-primitive-canonical-encodings):
minimal unsigned LEB128 integers (at most ten octets), `bytes(x) =
uvarint(octet_count) || x`, and eight big-endian octets for the optional
advisory timestamp. There are no one-byte entity tags inside `body`.

- `data_root` is one [tagged object reference](./draft-object-v0.md#9-tagged-object-reference-objectref).
  The complete visible link list is **only its bare CID**.
- `parents` concatenates 0 to 16 [parent references](./draft-commit-v0.md#4-commit-parent-reference-commitparentref)
  in writer order: `00 || cid` (bare) or `01 || cid || bytes(key)`
  (keyed). A key is 1 to 255 octets. Parent CIDs must be distinct even
  across tags and must not equal the data root CID. No parent contributes
  a link. Opening a parent uses its own declared serialization.
- `message` is 0 to 4,096 UTF-8 octets. An advisory `label` is 1 to 256
  UTF-8 octets. A signed assertion has 1 to 256 public key octets and
  1 to 512 signature octets. Use the [original field bounds and errors](./draft-commit-v0.md#8-normative-draft-commit-v0-bounds-and-fault-attribution).
- Reject a keyed root or parent in plaintext on both write and read
  (`KeyInPlaintext`). Private commits default to no compression. When
  following a keyed reference, reject a plaintext target
  (`ReferenceCodecMismatch`).

## Author assertion

For tag `02`, sign exactly this concatenation:

```text
ASCII("collective-draft-namespaced-commit-author-v1") || 00
    || prefix || body || bytes(public_key)
```

Include all 16 UUID octets, the type length and name, the schema version,
every tag and length in `body`, and every referenced key. Exclude the
author tag, signature length and signature, outer framing and CID.
Never try the [old transcript](./draft-commit-v0.md#63-canonical-domain-separated-commitauthorsigned-transcript).
Verify with the embedded public key and a caller-supplied verifier.
Reject a failed assertion as `InvalidSignature`; never call the verifier
for absent or advisory authors. Erase temporary transcripts after use.
This draft selects no production signature algorithm.

## Reading and failures

Follow the [namespaced read order](./draft-entity-v0.md#reading-one-object)
and [object limits](./draft-object-v0.md#12-normative-draft-object-v0-bounds-and-canonical-summary).
Verify the exact raw bytes against the expected CID before parsing.
Select the layout from the codec header before checking keys, then
authenticate and decompress before examining the entity. Reject a malformed
prefix as `MalformedEncoding`. For any other well-formed triple report
`UnsupportedSchema` with the CID and full triple, without reading the body.
Never sniff or retry another layout.

Check counts and lengths against bounds and available input before allocating
or slicing. Reject invalid tags, flags, UTF-8, duplicate or aliased parents,
non-minimal integers, truncation and trailing bytes as `MalformedEncoding`.
Check plaintext restrictions, then compare the required and visible links
without opening the root. Report both sorted differences on `LinkMismatch`.
Verify any author assertion separately after these checks. Every failure
after CID verification has `PostCid` attribution, never a peer fault.
