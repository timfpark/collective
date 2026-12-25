# Draft Commit and History Index Format v0 (`draft-commit-v0`)

> **Status: Unstable / Non-durable draft.**
> This specification defines Collective's Stage 2 simulation wire format for
> immutable commit lineage (`Commit`, `CommitParentRef`, `CommitAuthor`) and
> opt-in blind archival history indexes (`HistoryIndex`). Every assigned
> identifier lives in the unstable draft namespace (`0x80..=0xFE`), **must be
> rejected by durable readers** (`FormatPolicy::DurableOnly`), is **never**
> promised for long-term retention, and will **never** be promoted in place to
> a durable identifier
> ([ADR 0004](../../docs/adrs/0004-implementation-language-and-stored-formats.md),
> [ADR 0009](../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md),
> [ADR 0013](../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)).

## 1. Purpose and scope

This document is the sole byte-level source of truth for `draft-commit-v0`
stored entity payloads, building directly on the primitive encodings, `Cid`,
`ObjectEnvelope`, `PayloadCodecHeader`, `ObjectRef`, and six-step pipeline
specified in [`draft-object-v0.md`](./draft-object-v0.md).

Governing architecture decisions:

- Immutable content-addressed Merkle DAGs
  ([ADR 0002](../../docs/adrs/0002-immutable-content-addressed-merkle-dags.md)).
- Storage objects and application entities (host-versus-reader boundary)
  ([ADR 0003](../../docs/adrs/0003-storage-objects-and-application-entities.md)).
- Language-independent stored formats and test vectors
  ([ADR 0004](../../docs/adrs/0004-implementation-language-and-stored-formats.md)).
- Self-describing CIDs, composable payload codecs, and the six-step pipeline
  ([ADR 0009](../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)).
- Read access control, `ObjectRef`, and forward revocation
  ([ADR 0010](../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md)).
- Threat model and zero-key-leak privacy invariants
  ([ADR 0012](../../docs/adrs/0012-threat-model-and-privacy-goals.md)).
- Commit history, edition chaining, and opt-in blind archival history indexes
  ([ADR 0013](../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)).

Language-neutral binary fixtures and structured metadata locking every rule in
this document live in
[`spec/vectors/draft-commit-v0/`](../vectors/draft-commit-v0/README.md).

## 2. Draft identifier registry

All identifiers obey the namespace rules in
[`draft-object-v0.md` Section 2](./draft-object-v0.md#2-identifier-namespaces-and-draft-registry)
(`0x80..=0xFE` unstable draft; rejected under durable policy):

| Registry | Name | Byte | Status |
| --- | --- | --- | --- |
| Entity type (`entity_type`) | `draft-commit` | `0x87` | Unstable draft |
| Entity schema version (`schema_version`) | `draft-commit-v1` | `0x81` | Unstable draft |
| Entity type (`entity_type`) | `draft-history-index` | `0x88` | Unstable draft |
| Entity schema version (`schema_version`) | `draft-history-index-v1` | `0x81` | Unstable draft |

Draft entity types `0x81` (`draft-access-envelope`), `0x82..=0x84` (Stage 1
library fixtures), `0x85` (`draft-dag-node`), and `0x86` (retired temporary
Stage 2 host commit, removed once `collective-host` migrated to `0x87`) are
already occupied in the simulation draft namespace; `0x87` and `0x88` are
assigned without collision.

## 3. Primitive encodings

This specification reuses the exact primitive encodings defined in
[`draft-object-v0.md` Section 3](./draft-object-v0.md#3-primitive-canonical-encodings):

- `u8`: single unsigned octet (`0x00..=0xFF`).
- `u64_be`: 8-byte unsigned big-endian integer.
- `uvarint`: canonical minimal unsigned LEB128 (`1..=10` bytes, no overlong
  trailing `0x00`, `<= 2^64 - 1`).
- `bytes`: `uvarint(len) || raw_octets[len]`.
- `utf8_string`: `uvarint(byte_len) || utf8_octets[byte_len]`, where
  `utf8_octets` must be valid UTF-8 (RFC 3629).
- `cid_bytes`: self-delimiting binary `Cid`
  ([`draft-object-v0.md` Section 4](./draft-object-v0.md#4-content-identifier-cid)).
- `object_ref`: tagged canonical `ObjectRef`
  ([`draft-object-v0.md` Section 9](./draft-object-v0.md#9-tagged-object-reference-objectref)).

Decoders **must** verify normative bounds and remaining input length before
allocating memory or slicing payloads.

## 4. Commit parent reference (`CommitParentRef`)

Inside a `Commit` entity payload (never inside host-visible
`ObjectEnvelope.links`), each historical parent commit reference uses a tagged
canonical encoding:

```text
commit_parent_ref   := commit_parent_bare | commit_parent_keyed

commit_parent_bare  := 0x00
                    || cid (cid_bytes)

commit_parent_keyed := 0x01
                    || cid (cid_bytes)
                    || key_len (uvarint, 1..=255)
                    || key_bytes (key_len octets)
```

Normative rules:

1. `commit_parent_bare` (`0x00`) carries **zero** key bytes on the wire.
2. Any tag byte other than `0x00` or `0x01` is rejected (`MalformedEncoding`).
3. For `commit_parent_keyed` (`0x01`):
   - `key_len` must be a canonical `uvarint`.
   - `key_len == 0` is rejected (`MalformedEncoding`).
   - `key_len > 255` is rejected (`BoundsExceeded(KeyBytes)`).
   - Fewer than `key_len` remaining bytes is rejected (`MalformedEncoding`).
4. Standalone `CommitParentRef` decoding rejects any trailing bytes.
5. **Key-in-plaintext rule:** `commit_parent_keyed` is valid **only** inside an
   encrypted `Commit` object (`encryption != 0x00`); an unencrypted `Commit`
   carrying any `CommitParentRef::Keyed` is hard-rejected with
   `KeyInPlaintext`.
6. **Confidentiality-downgrade rule (ADR 0010, ADR 0013):** Following a
   `CommitParentRef::Keyed` capability to a target parent commit object whose
   outer `payload_codec` declares `encryption = 0x00` (`none`) is hard-rejected
   with `ReferenceCodecMismatch`.

## 5. Commit author (`CommitAuthor`)

Inside a `Commit` entity payload, optional authorship uses a single-byte tag:

```text
commit_author_opt     := author_none
                       | author_advisory_label
                       | author_signed

author_none           := 0x00

author_advisory_label := 0x01
                      || label_len (uvarint, 1..=max_author_label_bytes)
                      || label_utf8 (label_len octets, valid UTF-8)

author_signed         := 0x02
                      || public_key_len (uvarint,
                                         1..=max_author_public_key_bytes)
                      || public_key (public_key_len octets)
                      || signature_len (uvarint,
                                        1..=max_author_signature_bytes)
                      || signature (signature_len octets)
```

Normative rules:

1. Any tag byte outside `0x00..=0x02` is rejected (`MalformedEncoding`).
2. `author_advisory_label` (`0x01`):
   - `label_len == 0` is rejected (`MalformedEncoding`); use `author_none`
     (`0x00`) to omit authorship.
   - `label_len > max_author_label_bytes` is rejected
     (`BoundsExceeded(CommitAuthorLabelBytes)`).
   - `label_utf8` must be valid UTF-8 (`MalformedEncoding` otherwise).
3. `author_signed` (`0x02`):
   - `public_key_len == 0` or `signature_len == 0` is rejected
     (`MalformedEncoding`).
   - `public_key_len > max_author_public_key_bytes` is rejected
     (`BoundsExceeded(CommitAuthorPublicKeyBytes)`).
   - `signature_len > max_author_signature_bytes` is rejected
     (`BoundsExceeded(CommitAuthorSignatureBytes)`).
   - `public_key` and `signature` are opaque algorithm-agnostic byte strings so
     this format stays free of Step 3 production signature-scheme lock-in.

## 6. Commit entity (`Commit`)

A `Commit` is an ordinary content-addressed stored object conforming to
[`draft-object-v0.md`](./draft-object-v0.md) whose host-visible
`ObjectEnvelope.links` is **strictly `[data_root.cid()]`**. Historical parents
never appear in visible `links`.

### 6.1 Exact entity payload encoding

`Commit` carries **strictly** the ADR 0013 fields below — explicitly **no**
`collection_id` and **no** arbitrary `metadata` extension bag:

```text
commit_payload   := entity_type (u8 = 0x87)
                 || schema_version (u8 = 0x81)
                 || data_root (object_ref)
                 || parent_count (uvarint, 0..=max_commit_parents)
                 || parents[0] (commit_parent_ref)
                 || ...
                 || parents[parent_count - 1] (commit_parent_ref)
                 || committed_at_opt
                 || message_len (uvarint, 0..=max_commit_message_bytes)
                 || message_utf8 (message_len octets, valid UTF-8)
                 || author_opt (commit_author_opt)

committed_at_opt := 0x00
                  | 0x01 || committed_at (u64_be, 8 octets)
```

Normative rules:

1. `commit_payload` byte length must not exceed `max_decompressed_bytes`
   (`BoundsExceeded(DecompressedBytes)`, checked before parsing).
2. `entity_type` must be `0x87` and `schema_version` must be `0x81`; both are
   rejected under `FormatPolicy::DurableOnly`.
3. `data_root` must be a valid canonical `object_ref`.
4. `parent_count` must be a canonical `uvarint` in `0..=max_commit_parents`
   (`max_commit_parents >= 2`); values exceeding `max_commit_parents` fail with
   `BoundsExceeded(CommitParents)`.
5. `parents` preserves exact **writer order** (supporting first-parent mainline
   semantics on merges), must contain **strictly distinct parent CIDs**
   (duplicate parent CIDs — even across mixed `Bare` and `Keyed` tags — are
   rejected as `MalformedEncoding`), and **must be disjoint from `data_root`**
   (any parent whose CID equals `data_root.cid()`, regardless of `Public`/
   `Keyed` or `Bare`/`Keyed` variant, is rejected as `MalformedEncoding` so a
   historical parent can never appear in host-visible `links ==
   [data_root.cid()]`).
6. `committed_at_opt` must start with `0x00` (`None`) or `0x01` followed by an
   8-byte big-endian unsigned integer (`Some(u64)`). `committed_at` is strictly
   advisory; validators never read host wall-clock time or use `committed_at`
   for ordering or security decisions.
7. `message_len` must be a canonical `uvarint` in
   `0..=max_commit_message_bytes`; values exceeding the ceiling fail with
   `BoundsExceeded(CommitMessageBytes)`. `message_utf8` may be empty (`len ==
   0`) and must be valid UTF-8 (`MalformedEncoding` otherwise).
8. `author_opt` must conform to Section 5.
9. No trailing bytes are permitted after `author_opt` (`MalformedEncoding`).

### 6.2 Stored object invariants (Step 6)

After Steps 1–5 of the `draft-object-v0` decoding pipeline succeed:

1. **Hard key-in-plaintext check (`verify_commit_codec`):** If the outer
   `payload_codec` declares `encryption == 0x00` (`none`) and either
   `data_root` is `ObjectRef::Keyed` or any element of `parents` is
   `CommitParentRef::Keyed`, writers and readers **must** reject the commit
   with `KeyInPlaintext` (`FaultAttribution::PostCid`).
2. **Exact visible-link check (`verify_commit_links`):** The object envelope's
   visible `links` must equal `[data_root.cid()]` exactly. Any missing
   `data_root` link or extra link (such as a smuggled parent commit CID) fails
   with `LinkMismatch { missing, extra }` (`FaultAttribution::PostCid`).
3. **Encryption default:** Private encrypted commits default to
   `compression = 0x00` (`none`) per ADR 0010 and ADR 0013.

### 6.3 Canonical domain-separated `CommitAuthor::Signed` transcript

When `author` is `CommitAuthor::Signed { public_key, signature }`, `signature`
authenticates the exact canonical domain-separated byte transcript binding
`(entity_type, schema_version, data_root, parents, committed_at, message,
public_key)`:

- `COMMIT_AUTHOR_SIGNING_DOMAIN` (34 octets, ASCII + trailing `0x00` NUL):
  `collective-draft-commit-author-v1\0`
  (`636f6c6c6563746976652d64726166742d636f6d6d69742d617574686f722d763100`)

```text
commit_author_transcript := COMMIT_AUTHOR_SIGNING_DOMAIN
                         || entity_type (u8 = 0x87)
                         || schema_version (u8 = 0x81)
                         || data_root (object_ref)
                         || parent_count (uvarint)
                         || parents[0] (commit_parent_ref)
                         || ...
                         || parents[parent_count - 1] (commit_parent_ref)
                         || committed_at_opt
                         || message_len (uvarint)
                         || message_utf8 (message_len octets)
                         || public_key_len (uvarint)
                         || public_key (public_key_len octets)
```

Normative verification rules:

1. Readers pass `(public_key, commit_author_transcript, signature)` to an
   explicit caller-supplied signature verifier callback (preserving zero
   production crypto lock-in).
2. If verification returns `false`, readers reject the assertion with
   `InvalidSignature` (`FaultAttribution::PostCid`).
3. For `author = None` or `CommitAuthor::AdvisoryLabel`, the verifier callback
   is not invoked.
4. Implementations should zeroize temporary transcript buffers after signing or
   verifying encrypted commits because `data_root` or `parents` may contain
   `ObjectKey` bytes.

## 7. Opt-in blind archival history index (`HistoryIndex`)

A `HistoryIndex` is an optional immutable stored object allowing blind archival
hosts (holding zero decryption keys) to retain either a rolling window of `N`
editions (`prev_index = None`) or a paged archival chain
(`prev_index = Some(H_prev)`).

### 7.1 Outer codec invariant

A `HistoryIndex` object's outer `payload_codec` **must** declare
`encryption == 0x00` (`none`). Outer-encrypted `HistoryIndex` objects are
rejected immediately after Step 3 with `MalformedEncoding`
(`FaultAttribution::PostCid`), matching `AccessEnvelope`.

### 7.2 Entity payload encoding

```text
history_index_payload := entity_type (u8 = 0x88)
                      || schema_version (u8 = 0x81)
                      || entry_count (uvarint, 1..=max_history_index_entries)
                      || entries[0] (cid_bytes)
                      || ...
                      || entries[entry_count - 1] (cid_bytes)
                      || prev_index_opt

prev_index_opt        := 0x00
                       | 0x01 || prev_index (cid_bytes)
```

Normative rules:

1. `history_index_payload` byte length must not exceed `max_decompressed_bytes`
   (`BoundsExceeded(DecompressedBytes)`, checked before parsing).
2. `entity_type` must be `0x88` and `schema_version` must be `0x81`; both are
   rejected under `FormatPolicy::DurableOnly`.
3. `entry_count` must be a canonical `uvarint` in
   `1..=max_history_index_entries`:
   - `entry_count == 0` is rejected (`MalformedEncoding`).
   - `entry_count > max_history_index_entries` is rejected
     (`BoundsExceeded(HistoryIndexEntries)`).
4. `entries` preserves writer order (for example, newest-to-oldest
   `[E_k, ..., E_{k-N+1}]`) and must contain **strictly distinct bare CIDs**
   (duplicates rejected as `MalformedEncoding`).
5. `prev_index_opt` must start with `0x00` (`None`) or `0x01` followed by a
   self-delimiting `cid_bytes` (`Some(prev_cid)`). Any other flag byte is
   rejected (`MalformedEncoding`).
6. When `prev_index` is `Some(prev_cid)`, `prev_cid` **must not** appear in
   `entries` (`MalformedEncoding`).
7. Total required visible links (`entry_count + (1 if prev_index present else
   0)`) must not exceed `max_links` (`BoundsExceeded(LinkCount)`).
8. No trailing bytes are permitted after `prev_index_opt` (`MalformedEncoding`).
9. **Exact visible-link check (`verify_history_index_links`):** In Step 6,
   `ObjectEnvelope.links` must equal `canonical_sort(entries ∪ prev_index)`
   (unsigned-byte lexicographic order of canonical CID bytes). Any missing or
   extra link fails with `LinkMismatch { missing, extra }`
   (`FaultAttribution::PostCid`).

## 8. Normative `draft-commit-v0` bounds and fault attribution

| Bound | `draft-commit-v0` default | Minimum invariant | Error on violation |
| --- | --- | --- | --- |
| `max_commit_parents` | `16` | `>= 2` | `BoundsExceeded(CommitParents)` |
| `max_commit_message_bytes` | `4,096` (4 KiB) | `>= 0` | `BoundsExceeded(CommitMessageBytes)` |
| `max_author_label_bytes` | `256` | `>= 1` for non-empty labels | `BoundsExceeded(CommitAuthorLabelBytes)` |
| `max_author_public_key_bytes` | `256` | `>= 1` for non-empty keys | `BoundsExceeded(CommitAuthorPublicKeyBytes)` |
| `max_author_signature_bytes` | `512` | `>= 1` for non-empty signatures | `BoundsExceeded(CommitAuthorSignatureBytes)` |
| `max_history_index_entries` | `1,024` | `>= 1` | `BoundsExceeded(HistoryIndexEntries)` |

Fault attribution follows [`draft-object-v0.md` Section 11](./draft-object-v0.md#11-six-step-verification-and-decoding-pipeline):

- Step 1 raw-byte length or digest failures (`RawObjectTooLarge`,
  `CidMismatch`) blame the serving **peer** (`FaultAttribution::Peer`).
- Unsupported or disallowed-draft CID versions or hash algorithms report
  `FaultAttribution::Unverifiable`.
- Every `Commit` and `HistoryIndex` parse, bound, outer-codec,
  `KeyInPlaintext`, `LinkMismatch`, `ReferenceCodecMismatch`, and
  `InvalidSignature` failure occurs after Step 1 CID verification succeeds and
  carries `FaultAttribution::PostCid` (implicating the writer, never an honest
  serving peer).
