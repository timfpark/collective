# Namespaced draft commits (`draft-namespaced-commit-v0`)

**Simulation draft, not durable.** This is `commit` version 1 in
the [core draft namespace](./draft-entity-v0.md#entity-bytes).
Use serialization `0x82`. The [retired one-byte identifiers](./draft-object-v0.md#2-identifier-namespaces-and-draft-registry)
are not aliases. See the [vectors](../vectors/draft-namespaced-commit-v0/README.md)
and the separate [archive page format](./draft-namespaced-history-index-v0.md).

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
advisory timestamp. Never use that timestamp for ordering or security
decisions. There are no one-byte entity tags, collection identifiers or
extension fields inside `body`.

- `data_root` is one [tagged object reference](./draft-object-v0.md#9-tagged-object-reference-objectref).
  The complete visible link list is **only its bare CID**.
- `parents` concatenates exactly `parent_count` references in writer
  order. A genesis commit has no parents. Parent CIDs must be distinct
  even across tags and must not equal the data root CID. No parent
  contributes a link. Opening a parent checks its own codec and schema.
- `message` is UTF-8 and may be empty.
- Reject a keyed root or parent in plaintext on both write and read
  (`KeyInPlaintext`). Private commits default to no compression. When
  following a keyed reference, reject a plaintext target
  (`ReferenceCodecMismatch`).

## Commit parent reference (`CommitParentRef`)

```text
parent = 00 || cid | 01 || cid || bytes(key)
```

Each `cid` is a complete [self-delimiting binary CID](./draft-object-v0.md#4-content-identifier-cid).
Tag `00` is bare and carries no key. Tag `01` is keyed and requires
an encrypted commit. Require 1 to 255 key octets. Reject a longer key
as `BoundsExceeded(KeyBytes)`. Any other tag, empty key, truncation,
non-minimal length or trailing data in a standalone reference is
`MalformedEncoding`.

## Commit author (`CommitAuthor`)

Use `00` for no author. Tag `01` carries a nonempty UTF-8 advisory
label. Tag `02` carries a nonempty opaque public key followed by a
nonempty opaque signature, each length-prefixed as above. Reject any
other tag, empty present field or invalid UTF-8 as `MalformedEncoding`.

For tag `02`, sign exactly this concatenation:

```text
ASCII("collective-draft-namespaced-commit-author-v1") || 00
    || prefix || body || bytes(public_key)
```

Include all 16 UUID octets, the type length and name, the schema version,
every tag and length in `body`, and every referenced key. Exclude the
author tag, signature length and signature, outer framing and CID.
Never retry a different transcript.
Verify with the embedded public key and a caller-supplied verifier.
Reject a failed assertion as `InvalidSignature`; never call the verifier
for absent or advisory authors. Erase temporary transcripts after use.
This draft selects no production signature algorithm.

## Bounds

| Bound | Draft maximum | Error above the bound |
| --- | --- | --- |
| `max_commit_parents` | 16 references | `BoundsExceeded(CommitParents)` |
| `max_commit_message_bytes` | 4,096 octets | `BoundsExceeded(CommitMessageBytes)` |
| `max_author_label_bytes` | 256 octets | `BoundsExceeded(CommitAuthorLabelBytes)` |
| `max_author_public_key_bytes` | 256 octets | `BoundsExceeded(CommitAuthorPublicKeyBytes)` |
| `max_author_signature_bytes` | 512 octets | `BoundsExceeded(CommitAuthorSignatureBytes)` |

Count UTF-8 octets, not characters. A configured parent limit below two
is invalid (`MalformedEncoding`): a writer must be able to record a merge.

## Reading and failures

Follow the [namespaced read order](./draft-entity-v0.md#reading-one-object)
and [object limits](./draft-object-v0.md#12-normative-draft-object-v0-bounds-and-canonical-summary).
An unsupported CID or hash is `Unverifiable`. Check the raw size and
verify the exact raw bytes against the expected CID before parsing;
only oversize input or a digest mismatch is a `Peer` fault.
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
