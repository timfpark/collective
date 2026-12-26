# Draft Collection Policy and Signed Head Format v0 (`draft-collection-v0`)

> **Status: Unstable / Non-durable draft.**
> This specification defines Collective's Stage 2 simulation wire format for
> self-certifying living collection identifiers (`CollectionId`), authenticated
> per-position policy format specifications (`PolicyFormatSpec`), immutable
> signature-free governance policies (`PolicyRecord`), detached governance
> certificates (`PolicyEndorsement`), and bounded mutable signed heads
> (`SignedHead`). Every assigned identifier lives in the unstable draft
> namespace (`0x80..=0xFE`), **must be rejected by durable readers**
> (`FormatPolicy::DurableOnly`), is **never** promised for long-term retention,
> and will **never** be promoted in place to a durable identifier
> ([ADR 0004](../../docs/adrs/0004-implementation-language-and-stored-formats.md),
> [ADR 0009](../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md),
> [ADR 0013](../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)).
> This specification does not lock in a production signature scheme; callers
> supply explicit key-role-separated verification callbacks.

## 1. Purpose and scope

This document is the sole byte-level source of truth for the policy-chain and
signed-head half of ADR 0013's pure format contract, building directly on the
primitive encodings, `Cid`, `ObjectEnvelope`, and `PayloadCodecHeader` rules in
[`draft-object-v0.md`](./draft-object-v0.md) and complementing the immutable
commit and history-index entities in
[`draft-commit-v0.md`](./draft-commit-v0.md). Conflict and equivocation proof
codecs (`EquivocationProof`, `ConcurrentHeadConflict`,
`PolicyEquivocationProof`, `GovernanceForkConflict`) are specified in
[`draft-collection-conflict-v0.md`](./draft-collection-conflict-v0.md) (using
`record_kind` `0x83..=0x86` under the same `"COLCOLL"` domain prefix) and
compose directly over the canonical `policy_cid`, `head_hash`, and transcript
encodings defined here.

Governing architecture decisions:

- Immutable content-addressed Merkle DAGs
  ([ADR 0002](../../docs/adrs/0002-immutable-content-addressed-merkle-dags.md)).
- Blind-host, schema-agnostic storage objects
  ([ADR 0003](../../docs/adrs/0003-storage-objects-and-application-entities.md)).
- Language-independent stored formats and test vectors
  ([ADR 0004](../../docs/adrs/0004-implementation-language-and-stored-formats.md)).
- Self-describing CIDs and identifier namespaces
  ([ADR 0009](../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)).
- Read access control and bare-CID host boundary (zero `ObjectKey` bytes)
  ([ADR 0010](../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md)).
- Threat model and privacy invariants
  ([ADR 0012](../../docs/adrs/0012-threat-model-and-privacy-goals.md)).
- Commit history, edition chaining, and mutable collection heads
  ([ADR 0013](../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md)).

Language-neutral binary fixtures and structured metadata locking every rule in
this document live in
[`spec/vectors/draft-collection-v0/`](../vectors/draft-collection-v0/README.md).

## 2. Shared primitives and draft identifier registry

This specification reuses `u8`, `u64_be`, canonical minimal unsigned LEB128
(`uvarint`), definite-length `bytes`, and self-delimiting `cid_bytes` verbatim
from [`draft-object-v0.md`](./draft-object-v0.md) (Sections 3–4). All
single-byte format, version, and kind identifiers follow the shared namespace
partition:

| Range | Meaning | Durable reader behavior |
| --- | --- | --- |
| `0x00` | Reserved sentinel (or `none` for optional codec stages) | Malformed where disallowed |
| `0x01..=0x7F` | Frozen durable identifier namespace | Accepted when supported |
| `0x80..=0xFE` | Unstable/draft simulation namespace | **Must reject** (`UnsupportedFormat` / `DraftNotAllowed`) |
| `0xFF` | Reserved upper sentinel | Malformed |

### Assigned `draft-collection-v0` identifiers

| Registry | Name | Byte | Status |
| --- | --- | --- | --- |
| Collection ID version (`collection_id_version`) | `draft-collection-id-v1` | `0x81` | Unstable draft |
| Entity type (`entity_type`) | `draft-policy-record` | `0x89` | Unstable draft |
| Policy version (`policy_version`) | `draft-policy-v1` | `0x81` | Unstable draft |
| Collection record kind (`record_kind`) | `draft-policy-endorsement` | `0x81` | Unstable draft |
| Collection record kind (`record_kind`) | `draft-signed-head` | `0x82` | Unstable draft |
| Endorsement version (`endorsement_version`) | `draft-endorsement-v1` | `0x81` | Unstable draft |
| Head version (`head_version`) | `draft-head-v1` | `0x81` | Unstable draft |

Draft entity types `0x81..=0x88` are occupied by `draft-object-v0` (`0x81`),
Stage 1 fixtures (`0x82..=0x84`), `draft-dag-node` (`0x85`), legacy host
commit (`0x86`), and `draft-commit-v0` (`0x87`, `0x88`); `0x89` is assigned to
`draft-policy-record` without collision. Supported draft hash algorithms are
`draft-sha256` (`0x81`, 32-byte digest) and `draft-sha512` (`0x84`, 64-byte
digest) from [`draft-object-v0.md`](./draft-object-v0.md); `0x82` and `0x83`
remain unassigned for foreign-hash and un-upgraded-host conformance tests.

## 3. Self-certifying `CollectionId`

A `CollectionId` permanently names a living collection by committing to the
exact raw stored object bytes of its immutable `GenesisPolicy` (`policy_seq =
0`) under a domain-separated hash, using a distinct type and text prefix from
`Cid`.

### 3.1 Binary encoding (self-delimiting)

```text
collection_id_bytes := collection_id_version (u8)
                    || hash_algorithm (u8)
                    || digest_len (u8, 1..=255)
                    || digest (digest_len octets)
```

Normative rules:

1. `collection_id_version` must not be `0x00` or `0xFF` (`MalformedEncoding`).
2. `hash_algorithm` must not be `0x00` or `0xFF` (`MalformedEncoding`).
3. `digest_len` must lie in `1..=255` (`0x00` is `MalformedEncoding`). Minimum
   binary length is 4 octets; maximum is 258 octets.
4. For every recognized `hash_algorithm`, `digest_len` must equal its single
   canonical length regardless of `collection_id_version` (`32` for
   `draft-sha256`, `64` for `draft-sha512`).
5. **Domain-separated derivation over raw `GenesisPolicy` bytes:**
   - `COLLECTION_ID_HASH_DOMAIN` (34 octets, ASCII + trailing `0x00` NUL):
     `collective-draft-collection-id-v1\0`
   - Hex:
     `636f6c6c6563746976652d64726166742d636f6c6c656374696f6e2d69642d763100`
   - Digest computation:

     ```text
     digest = Hash(hash_algorithm,
                   COLLECTION_ID_HASH_DOMAIN || raw_genesis_policy_bytes)
     ```

   Because `Cid(GenesisPolicy)` hashes `raw_genesis_policy_bytes` directly
   without `COLLECTION_ID_HASH_DOMAIN`, `CollectionId` and `Cid(GenesisPolicy)`
   always carry distinct digests even under the same `hash_algorithm`.
6. **Canonical ordering:** `CollectionId` values sort in unsigned-byte
   lexicographic order of `collection_id_bytes`.
7. **Standalone parsing:** Zero trailing bytes are permitted after
   `3 + digest_len` octets.
8. **Constant-time verification:** Verifying raw genesis bytes against a
   `CollectionId` checks `collection_id_version` and `hash_algorithm` support
   under active `FormatPolicy` (`UnsupportedFormat` if unknown or disallowed
   draft), checks `len(raw_bytes) <= max_raw_object_bytes` (`RawRecordTooLarge`,
   `Peer` fault), recomputes the domain-separated digest over exact raw bytes,
   and compares in constant time (`GenesisBindingMismatch`, `Peer` fault).

### 3.2 Text encoding

The canonical `draft-collection-v0` text encoding of `CollectionId` is the
strict lowercase ASCII prefix `"col-"` followed immediately by canonical
lowercase hexadecimal (RFC 4648 base16, `'0'..'9'` and `'a'..'f'`) over
`collection_id_bytes`, with no whitespace:

```text
collection_id_text := "col-" || lowercase_hex(collection_id_bytes)
```

Normative text decoding rules:

- Must start with exact lowercase `"col-"` (bare hex `Cid` strings and
  uppercase `"COL-"` are rejected as `MalformedEncoding`).
- Remaining hex length must be even and in `8..=516` ASCII characters (`74`
  total characters for `draft-sha256`, `138` total characters for
  `draft-sha512`).
- Uppercase hex digits (`'A'..'F'`) and whitespace are rejected as
  `MalformedEncoding`.
- Decoded octets must satisfy all Section 3.1 binary rules.

## 4. `GenesisCidFormat` and `PolicyFormatSpec`

Every policy epoch authenticates the exact format used to encode and hash the
canonical `PolicyRecord` object so `policy_cid = Cid(PolicyRecord)` is uniquely
determined by the governance decision and completely independent of both
interchangeable endorsement signature subsets and host-local writer defaults
(ADR 0013).

### 4.1 `GenesisCidFormat` (2 octets, `policy_seq == 0` only)

```text
genesis_cid_format := cid_version (u8)
                   || hash_algorithm (u8)
```

- Neither byte may be `0x00` or `0xFF` (`MalformedEncoding`).
- At `policy_seq == 0`, `genesis_cid_format.hash_algorithm` **must** equal
  `collection_id.hash_algorithm` (mismatch -> `NonCanonicalFormat`), and
  `genesis_cid_format.cid_version` must be supported and allowed under active
  `FormatPolicy` (else `UnsupportedFormat`).

### 4.2 `PolicyFormatSpec` (6 octets, every `PolicyRecord`)

```text
policy_format_spec := cid_version (u8)
                   || hash_algorithm (u8)
                   || envelope_version (u8)
                   || payload_codec_version (u8)
                   || serialization_codec (u8)
                   || policy_version (u8)
```

Compression and encryption for every `PolicyRecord` are unconditionally fixed
to `compression = 0x00` (`none`) and `encryption = 0x00` (`none`) and therefore
do not vary in `PolicyFormatSpec`.

Normative validation splits cleanly into two modes:

1. **Scheduled validation (`PolicyRecord(k).next_policy_format`):**
   - Reject `0x00` or `0xFF` in any field (`MalformedEncoding`).
   - Under `FormatPolicy::DurableOnly`, reject any draft ID (`0x80..=0xFE`) in
     any field (`UnsupportedFormat`, `DraftNotAllowed`).
   - Permit unrecognized future IDs so an un-upgraded host can still accept
     `PolicyRecord(k)` and verify epoch-`k` heads when stewards schedule a
     future migration for epoch `k + 1`.
2. **Active support validation (when verifying `PolicyRecord(k + 1)` under
   `PolicyRecord(k).next_policy_format`):**
   - Run scheduled validation first, then verify every one of the six fields is
     supported by the reader and permitted under active `FormatPolicy`.
   - Any unrecognized or policy-disallowed field returns `UnsupportedFormat`
     (`PolicyGap`) **before** inspecting `PolicyRecord(k + 1)`'s bytes, so
     un-upgraded hosts never misclassify a scheduled migration as
     `NonCanonicalFormat` or a governance fork.

## 5. Immutable `PolicyRecord` object

A `PolicyRecord` is a signature-free, canonical, uncompressed, unencrypted
immutable stored object conforming to [`draft-object-v0.md`](./draft-object-v0.md):

- Outer `ObjectEnvelope.links`:
  - `[]` when `policy_seq == 0` (`GenesisPolicy`);
  - `[prev_policy_cid]` when `policy_seq >= 1`.
- Outer `PayloadCodecHeader`:
  - `compression == 0x00` (`none`) and `encryption == 0x00` (`none`) always;
    any non-zero compression or encryption is rejected as `NonCanonicalFormat`.
  - For `policy_seq >= 1`, `envelope_version`, `payload_codec_version`,
    `serialization_codec`, and `policy_version` must match
    `PolicyRecord(k - 1).next_policy_format` exactly (any mismatch ->
    `NonCanonicalFormat`).

### 5.1 Entity payload binary encoding

```text
policy_record_payload := entity_type (u8 = 0x89)
                      || policy_version (u8 = 0x81)
                      || policy_seq (uvarint)
                      || linkage_fields
                      || next_policy_format (6 octets)
                      || governance_threshold (uvarint, 1..=u16::MAX)
                      || governance_key_count (uvarint, 1..=max_governance_keys)
                      || governance_keys[0..governance_key_count] (key_bytes)
                      || publisher_threshold (uvarint, 1..=u16::MAX)
                      || publisher_key_count (uvarint, 1..=max_publisher_keys)
                      || publisher_keys[0..publisher_key_count] (key_bytes)
                      || min_head_seq (uvarint, >= 1)

linkage_fields (policy_seq == 0):
    genesis_salt (32 fixed octets)
 || genesis_cid_format (2 octets)

linkage_fields (policy_seq >= 1):
    collection_id (collection_id_bytes)
 || prev_policy_cid (cid_bytes)

key_bytes := key_len (uvarint, 1..=max_public_key_bytes)
          || key_octets (key_len octets)
```

Normative rules:

1. `len(policy_record_payload) <= max_decompressed_bytes` (checked before
   parsing).
2. `entity_type` must equal `0x89` (`MalformedEncoding` otherwise).
3. `policy_version` must not be `0x00` or `0xFF` (`MalformedEncoding`), must be
   supported and allowed under active `FormatPolicy` (`UnsupportedFormat`), and
   for `policy_seq >= 1` must equal `prev.next_policy_format.policy_version`
   (`NonCanonicalFormat`).
4. `governance_key_count` must satisfy `1 <= count <= max_governance_keys`
   (`0` -> `InvalidThreshold`; over limit -> `BoundsExceeded(GovernanceKeys)`).
   `governance_threshold` must satisfy `1 <= t <= governance_key_count`
   (`InvalidThreshold` otherwise).
5. `governance_keys` must be **strictly ascending** in unsigned-byte
   lexicographic order of `key_octets` (unsorted or duplicate keys ->
   `UnsortedOrDuplicateKeys`). Each key length must lie in
   `1..=max_public_key_bytes`.
6. `publisher_key_count`, `publisher_threshold`, and `publisher_keys` obey the
   exact same rules with `max_publisher_keys` (`BoundsExceeded(PublisherKeys)`,
   `InvalidThreshold`, `UnsortedOrDuplicateKeys`).
7. `min_head_seq` must be `>= 1` (`0` -> `MalformedEncoding`).
8. Zero trailing bytes are permitted after `min_head_seq` (`MalformedEncoding`).

## 6. Domain-separated protocol records (`PolicyEndorsement` and `SignedHead`)

`PolicyEndorsement` and `SignedHead` are detached / mutable protocol records
kept outside immutable DAG objects (in `LocalStore` metadata and peer wire
messages). Every standalone binary encoding starts with a fixed 9-byte domain
prefix followed by its version byte:

```text
collection_record_header := COLLECTION_RECORD_DOMAIN_MAGIC (8 octets)
                         || record_kind (u8)
                         || record_version (u8)
```

`COLLECTION_RECORD_DOMAIN_MAGIC` is the exact 8-byte sequence:

```text
00 43 4f 4c 43 4f 4c 4c   (0x00 || ASCII "COLCOLL")
```

Because byte `0` is `0x00` (`RESERVED_ZERO`), neither record can ever be parsed
as an edition `ObjectEnvelope` (which rejects `0x00` as
`UnknownEnvelopeVersion`), and `"COLCOLL"` cannot collide with `draft-shard-v0`
(`"COLSHARD"`). `record_kind` separates `PolicyEndorsement` (`0x81`) from
`SignedHead` (`0x82`); receiving the wrong `record_kind` yields
`UnexpectedRecordKind`.

### 6.1 Key-signature entry (`key_sig_bytes`)

Both `PolicyEndorsement` and `SignedHead` encode signature entries as:

```text
key_sig_bytes := public_key_len (uvarint, 1..=max_public_key_bytes)
              || public_key (public_key_len octets)
              || signature_len (uvarint, 1..=max_signature_bytes)
              || signature (signature_len octets)
```

Within every signature list:

- Count must be at least `1` and at most `max_governance_keys` (for
  `PolicyEndorsement`) or `max_publisher_keys` (for `SignedHead`).
- Entries must be **strictly ascending** by unsigned-byte lexicographic order
  of `public_key` with **zero duplicate public keys**
  (`UnsortedOrDuplicateKeys`).
- Empty keys or signatures are `MalformedEncoding`; oversize keys or signatures
  are `BoundsExceeded(PublicKeyBytes | SignatureBytes)`.

## 7. Detached `PolicyEndorsement` (`record_kind = 0x81`)

### 7.1 Binary encoding

```text
policy_endorsement_bytes := COLLECTION_RECORD_DOMAIN_MAGIC (8 octets)
                         || record_kind (u8 = 0x81)
                         || endorsement_version (u8 = 0x81)
                         || collection_id (collection_id_bytes)
                         || policy_seq (uvarint, >= 1)
                         || policy_cid (cid_bytes)
                         || signature_count (uvarint, 1..=max_governance_keys)
                         || governance_signatures[0..signature_count]
                            (key_sig_bytes)
```

Normative rules:

1. `len(policy_endorsement_bytes) <= max_endorsement_bytes` (checked before
   parsing; `BoundsExceeded(EndorsementBytes)`).
2. `endorsement_version` must not be `0x00` or `0xFF` (`MalformedEncoding`),
   and must be supported and allowed under `FormatPolicy` (`UnsupportedFormat`).
3. `policy_seq` must be `>= 1` (`0` is rejected as `MalformedEncoding`, because
   `GenesisPolicy` is self-certified by `CollectionId` and carries no
   endorsement).
4. `governance_signatures` must satisfy Section 6.1.
5. Zero trailing bytes are permitted (`MalformedEncoding`).

### 7.2 Canonical governance signing transcript

Every signature in `governance_signatures` authenticates:

- `POLICY_ENDORSEMENT_SIGNING_DOMAIN` (21 octets, ASCII + trailing `0x00` NUL):
  `collective.policy.v1\0`
  (`636f6c6c6563746976652e706f6c6963792e763100`)

```text
policy_endorsement_transcript := POLICY_ENDORSEMENT_SIGNING_DOMAIN
                              || collection_id (collection_id_bytes)
                              || policy_seq (u64_be, 8 octets)
                              || policy_cid (cid_bytes)
```

Because `PolicyRecord` carries zero signatures and `policy_cid` is pinned by
`PolicyRecord(k - 1).next_policy_format`, two distinct valid steward quorums
(`A + B` vs. `A + C`) endorse the exact same `policy_cid` and sign the exact
same transcript bytes.

## 8. Bounded `SignedHead` (`record_kind = 0x82`)

`SignedHead` binds a mutable living collection tip to strictly bare `Cid`
values (`target_cid` and optional `history_index`) — **never** carrying
`ObjectKey` or `ObjectRef` bytes on the wire (ADR 0010, ADR 0012, ADR 0013).

### 8.1 Self-describing `HeadHash`

Canonical head body hashes (`head_hash` and `prev_head_hash`) are
self-delimiting and pinned to the active epoch's canonical `hash_algorithm`:

```text
head_hash_bytes := hash_algorithm (u8)
                || digest_len (u8, 1..=255)
                || digest (digest_len octets)
```

- `hash_algorithm` must not be `0x00` or `0xFF` (`MalformedEncoding`).
- `digest_len` must be in `1..=255` and must match the canonical digest length
  for any recognized `hash_algorithm` (`32` for `draft-sha256`, `64` for
  `draft-sha512`).
- Domain-separated hash over `signed_head_body`:
  - `SIGNED_HEAD_HASH_DOMAIN` (30 octets, ASCII + trailing `0x00` NUL):
    `collective-draft-head-hash-v1\0`
    (`636f6c6c6563746976652d64726166742d686561642d686173682d763100`)

  ```text
  head_hash(head, alg) = Hash(alg, SIGNED_HEAD_HASH_DOMAIN || signed_head_body)
  ```

### 8.2 Binary encoding

```text
signed_head_bytes := COLLECTION_RECORD_DOMAIN_MAGIC (8 octets)
                  || record_kind (u8 = 0x82)
                  || signed_head_body
                  || signature_count (uvarint, 1..=max_publisher_keys)
                  || publisher_signatures[0..signature_count] (key_sig_bytes)

signed_head_body  := head_version (u8 = 0x81)
                  || collection_id (collection_id_bytes)
                  || policy_seq (uvarint)
                  || policy_cid (cid_bytes)
                  || seq (uvarint, >= 1)
                  || target_cid (cid_bytes)
                  || prev_head_hash_opt
                  || history_index_opt
                  || issued_at_opt
                  || valid_until_opt

prev_head_hash_opt := 0x00 | 0x01 || head_hash_bytes
history_index_opt  := 0x00 | 0x01 || cid_bytes
issued_at_opt      := 0x00 | 0x01 || issued_at (u64_be, 8 octets)
valid_until_opt    := 0x00 | 0x01 || valid_until (u64_be, 8 octets)
```

Normative rules:

1. `len(signed_head_bytes) <= max_signed_head_bytes` (checked before parsing;
   `BoundsExceeded(SignedHeadBytes)`).
2. `head_version` must not be `0x00` or `0xFF` (`MalformedEncoding`), and must
   be supported and allowed under `FormatPolicy` (`UnsupportedFormat`).
3. `seq` must be `>= 1` (`0` -> `MalformedEncoding`).
4. Optional presence flags must be strictly `0x00` or `0x01`
   (`MalformedEncoding`).
5. **Timestamp consistency (ADR 0013):**
   - If `valid_until` is `Some`, `issued_at` **must** also be `Some`
     (`MalformedEncoding` when `issued_at == None && valid_until.is_some()`).
   - When both are `Some`, `valid_until >= issued_at` must hold
     (`MalformedEncoding` when `valid_until < issued_at`).
6. `publisher_signatures` must satisfy Section 6.1.
7. Zero trailing bytes are permitted (`MalformedEncoding`).

### 8.3 Canonical publisher signing transcript

Every signature in `publisher_signatures` authenticates:

- `SIGNED_HEAD_SIGNING_DOMAIN` (19 octets, ASCII + trailing `0x00` NUL):
  `collective.head.v1\0`
  (`636f6c6c6563746976652e686561642e763100`)

```text
signed_head_transcript := SIGNED_HEAD_SIGNING_DOMAIN
                       || signed_head_body
```

## 9. Ordered pure clock-free verification rules

All cryptographic verification stays strictly pure and clock-free (zero wall
clock, zero ambient randomness, zero I/O). Callers supply explicit
role-separated verifier callbacks (`GovernancePublicKey` for `PolicyEndorsement`
and `PublisherPublicKey` for `SignedHead`) with no permissive fallback.

### 9.1 `verify_policy_chain`

Given `expected_collection_id`, `genesis_raw_bytes`, ordered `successors` for
`policy_seq = 1..=m`, optional local `anchor = (accepted_policy_seq,
accepted_policy_cid)`, bounds, `FormatPolicy`, and `verify_governance`:

1. Validate bounds and enforce `1 + len(successors) <= max_policy_chain_len`.
2. **Genesis (`policy_seq == 0`):**
   - Check `expected_collection_id` support under `FormatPolicy`
     (`UnsupportedFormat`).
   - Enforce `len(genesis_raw_bytes) <= max_raw_object_bytes`
     (`RawRecordTooLarge`, `Peer` fault) and constant-time
     `H_col(genesis_raw_bytes) == expected_collection_id`
     (`GenesisBindingMismatch`, `Peer` fault).
   - Validate outer `envelope_version`, `PayloadCodecHeader` (`compression ==
     none`, `encryption == none` -> else `NonCanonicalFormat`), `entity_type ==
     0x89`, `policy_version`, `PolicyRecord` payload with `policy_seq == 0`,
     and `ObjectEnvelope.links == []` (`LinkMismatch`).
   - Enforce `genesis_cid_format.hash_algorithm ==
     expected_collection_id.hash_algorithm` (`NonCanonicalFormat`) and
     `genesis_cid_format.cid_version` support (`UnsupportedFormat`).
   - Compute canonical `Cid(P_0)` under `genesis_cid_format`.
3. **Each successor (`policy_seq = k` for `k = 1..=m`):**
   - **Check `P_{k-1}.next_policy_format` support FIRST:** if any of its six
     fields is unsupported or disallowed by `FormatPolicy`, stop immediately
     with `UnsupportedFormat` (`PolicyGap`).
   - Validate `endorsement` version, `collection_id == expected_collection_id`,
     `endorsement.policy_seq == k` (`PolicySequenceMismatch`), and
     `endorsement.policy_cid`'s `(cid_version, hash_algorithm)` against
     `P_{k-1}.next_policy_format` (`NonCanonicalFormat`).
   - **Raw-byte CID verification before parsing (`Peer` fault):** enforce
     `len(raw_policy_bytes) <= max_raw_object_bytes` and constant-time
     `endorsement.policy_cid.verify(raw_policy_bytes)` (`CidMismatch`).
   - **Mandated format canonicality checks:** verify outer `envelope_version`,
     `payload_codec_version`, `serialization_codec`, `compression == none`,
     `encryption == none`, and `policy_version` match
     `P_{k-1}.next_policy_format` exactly (any mismatch ->
     `NonCanonicalFormat`).
   - Decode `PolicyRecord`, verify `policy_seq == k`, `collection_id`,
     `prev_policy_cid == Cid(P_{k-1})`, and `ObjectEnvelope.links ==
     [Cid(P_{k-1})]`.
   - Verify every `(pk, sig)` in `endorsement.governance_signatures` belongs to
     `P_{k-1}.governance_keys` (`UnauthorizedSigner`) and passes
     `verify_governance` over `policy_endorsement_transcript`
     (`InvalidSignature`), and that verified distinct signers meet
     `>= P_{k-1}.governance_threshold` (`InsufficientQuorum`).
4. **Optional local anchor continuity & rollback check:**
   - If `m < anchor.accepted_policy_seq` -> `PolicyRollback`.
   - If `Cid(P_{anchor.accepted_policy_seq}) != anchor.accepted_policy_cid` ->
     `PolicyAnchorMismatch`.

Two-epoch hash migration (`H1 -> H2`) executes cleanly across Steps 2–3:
`P_0` uses `H1` (`draft-sha256`), `P_1` is encoded/hashed under `H1` while
setting `P_1.next_policy_format` to `H2` (`draft-sha512`), and `P_2` is
encoded/hashed under `H2` while linking `prev_policy_cid = Cid_H1(P_1)`
(mixed-hash child linking per ADR 0009).

### 9.2 `verify_signed_head`

Given `head`, a `VerifiedPolicyChain` (active epoch `k`), optional
`local_head_pos = (head_policy_seq, head_seq)`, bounds, `FormatPolicy`, and
`verify_publisher`:

1. Validate `head` version and structural invariants against bounds and
   `FormatPolicy`.
2. Verify `head.collection_id == chain.collection_id` (`CollectionIdMismatch`).
3. Compare `head.policy_seq` against `chain.active_policy_seq`:
   - `< active_policy_seq` -> `HeadRollback`.
   - `> active_policy_seq` -> `UnknownPolicyEpoch`.
4. Verify `head.policy_cid` uses the active epoch's `(cid_version,
   hash_algorithm)` (`NonCanonicalFormat`) and equals `chain.active_policy_cid`
   (`PolicyCidMismatch`).
5. If `head.prev_head_hash` is `Some(prev)`, verify `prev.hash_algorithm ==
   chain.active_hash_algorithm` (`NonCanonicalFormat`).
6. Verify `head.seq >= active_policy.min_head_seq` (`HeadSeqBelowPolicyMin`).
7. Verify every `(pk, sig)` in `head.publisher_signatures` belongs to
   `active_policy.publisher_keys` (`UnauthorizedSigner`) and passes
   `verify_publisher` over `signed_head_transcript` (`InvalidSignature`), and
   that verified distinct signers meet `>= active_policy.publisher_threshold`
   (`InsufficientQuorum`).
8. Compute epoch-pinned `head_hash = head_hash(head, active_hash_algorithm)`.
9. Compare lexicographic `incoming = (head.policy_seq, head.seq)` against
   `local_head_pos`:
   - `incoming < local_head_pos` -> `HeadRollback`.
   - `incoming == local_head_pos` -> `VerifiedSignedHead` with
     `HeadOrdering::Equal` (idempotent same-body signer union or downstream
     conflict classification).
   - `incoming > local_head_pos` -> `VerifiedSignedHead` with
     `HeadOrdering::Advances` (including `(k + 1, 1) > (k, u64::MAX)` recovery
     after sequence exhaustion).

`verify_signed_head` never reads a clock and never rejects a head past
`valid_until`.

### 9.3 Soft freshness evaluation (`evaluate_head_freshness`)

Evaluated separately using an explicitly injected `now_unix_secs: u64`:

- `valid_until == None` -> `HeadFreshness::Unbounded`
- `valid_until == Some(u)` and `now_unix_secs <= u` ->
  `HeadFreshness::Fresh { valid_until: u, remaining_secs: u - now_unix_secs }`
- `valid_until == Some(u)` and `now_unix_secs > u` ->
  `HeadFreshness::Stale { valid_until: u, overdue_secs: now_unix_secs - u }`
  (surfaces soft `STALE HEAD WARNING` without invalidating verification)

**Host integration (non-normative).** The
[local collection state machine](../../crates/collective-host/docs/internal/collection.md)
retains the exact policy objects and canonical certificates and heads. Its
`collection.*` keys, rollback floor, readable pointer, and flush boundaries
are local storage details, not new fields in the signed bodies. Crash recovery
in simulation does not promote these draft formats to durable identifiers.
The [scoped peer exchange](../../crates/collective-host/src/collection/wire/mod.rs)
pages the original policy objects and detached endorsements from genesis
and returns a head for a specific policy CID. Its draft transport framing
is outside the object hashes and signing transcripts. Bad signatures,
skipped epochs and noncanonical formats are malformed peer replies; an
unsupported scheduled migration remains a `PolicyGap`.

## 10. Normative `draft-collection-v0` bounds and fault attribution

| Bound | `draft-collection-v0` default | Minimum invariant | Error on violation |
| --- | --- | --- | --- |
| `max_governance_keys` | `64` | `1..=65,535` | `BoundsExceeded(GovernanceKeys)` |
| `max_publisher_keys` | `64` | `1..=65,535` | `BoundsExceeded(PublisherKeys)` |
| `max_public_key_bytes` | `256` | `>= 1` | `BoundsExceeded(PublicKeyBytes)` |
| `max_signature_bytes` | `512` | `>= 1` | `BoundsExceeded(SignatureBytes)` |
| `max_endorsement_bytes` | `65,536` (64 KiB) | `>= 10` | `BoundsExceeded(EndorsementBytes)` |
| `max_signed_head_bytes` | `65,536` (64 KiB) | `>= 10` | `BoundsExceeded(SignedHeadBytes)` |
| `max_policy_chain_len` | `1,024` | `>= 1` | `BoundsExceeded(PolicyChainLength)` |

Fault attribution:

- **`Peer`:** `RawRecordTooLarge`, `CidMismatch`, `GenesisBindingMismatch`
  (raw-byte failures before parsing).
- **`PolicyGap`:** `UnsupportedFormat` (un-upgraded host or
  `FormatPolicy::DurableOnly`; never penalize honest peers and never classify
  as a fork).
- **`Protocol`:** `NonCanonicalFormat`, `MalformedEncoding`, `BoundsExceeded`,
  `UnexpectedRecordKind`, `UnsortedOrDuplicateKeys`, `InvalidThreshold`,
  `LinkMismatch`, `CollectionIdMismatch`, `PolicySequenceMismatch`,
  `PrevPolicyCidMismatch`, `PolicyCidMismatch`, `UnauthorizedSigner`,
  `InvalidSignature`, `InsufficientQuorum`, `PolicyRollback`,
  `PolicyAnchorMismatch`, `HeadRollback`, `HeadSeqBelowPolicyMin`, and
  `UnknownPolicyEpoch`.
