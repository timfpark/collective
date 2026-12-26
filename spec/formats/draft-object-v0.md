# Draft Object Format v0 (`draft-object-v0`)

> **Status: Unstable / Non-durable draft.**
> This specification defines Collective's Stage 1–2 in-memory simulation wire
> format. Every assigned identifier lives in the unstable draft namespace
> (`0x80..=0xFE`), **must be rejected by durable readers**, is **never**
> promised for long-term retention, and will **never** be promoted in place to
> a durable identifier
> ([ADR 0004](../../docs/adrs/0004-implementation-language-and-stored-formats.md),
> [ADR 0009](../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)).
> In particular, the draft encryption stage (`0x81`) is a deterministic
> simulation stand-in — **not** an audited production cipher — and must never
> be used to protect real confidential data.

## 1. Purpose and scope

This document is the sole byte-level source of truth for `draft-object-v0`
stored objects, **content identifiers (CIDs)** (cryptographic hashes naming
exact stored object bytes), **object envelopes** (the host-readable header
carrying visible child links), **payload codec headers** (the three-stage
reader decoding descriptor), **object references** (tagged payload
capabilities), and **access envelopes** (recipient-anonymous lockboxes wrapping
private edition roots).

Governing architecture decisions:

- Immutable content-addressed Merkle DAGs
  ([ADR 0002](../../docs/adrs/0002-immutable-content-addressed-merkle-dags.md)).
- Storage objects and application entities (host-versus-reader boundary)
  ([ADR 0003](../../docs/adrs/0003-storage-objects-and-application-entities.md)).
- Language-independent stored formats and test vectors
  ([ADR 0004](../../docs/adrs/0004-implementation-language-and-stored-formats.md)).
- Self-describing CIDs, composable payload codecs, and the six-step pipeline
  ([ADR 0009](../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)).
- Read access control, `ObjectRef`, and `AccessEnvelope`
  ([ADR 0010](../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md)).

Language-neutral binary fixtures and structured metadata locking every rule in
this document live in
[`spec/vectors/draft-object-v0/`](../vectors/draft-object-v0/README.md).

## 2. Identifier namespaces and draft registry

All single-byte format, version, algorithm, and entity identifiers share one
namespace partitioning rule:

| Range | Meaning | Durable reader behavior |
| --- | --- | --- |
| `0x00` | Reserved unassigned sentinel, or `none` for optional codec stages (`compression`, `encryption`) | Valid only where `none` is explicitly allowed; malformed elsewhere |
| `0x01..=0x7F` | Frozen durable identifier namespace | Accepted when supported by the reader |
| `0x80..=0xFE` | Unstable/draft identifier namespace (Stage 1–2 simulation) | **Must reject** under durable policy; never promoted in place |
| `0xFF` | Reserved upper sentinel | Rejected as unsupported or malformed |

### Assigned `draft-object-v0` identifiers

| Registry | Name | Byte | Status |
| --- | --- | --- | --- |
| CID version (`cid_version`) | `draft-cid-v1` | `0x81` | Unstable draft |
| Hash algorithm (`hash_algorithm`) | `draft-sha256` (SHA-256, 32-byte digest) | `0x81` | Unstable draft |
| Hash algorithm (`hash_algorithm`) | `draft-sha512` (SHA-512, 64-byte digest) | `0x84` | Unstable draft |
| Envelope version (`envelope_version`) | `draft-envelope-v1` | `0x81` | Unstable draft |
| Payload codec version (`payload_codec_version`) | `draft-codec-v1` | `0x81` | Unstable draft |
| Serialization (`serialization`) | `draft-canonical-v1` | `0x81` | Unstable draft |
| Serialization (`serialization`) | [`draft-namespaced-v1`](./draft-entity-v0.md) | `0x82` | Unstable draft |
| Compression (`compression`) | `none` (Stage 1 default) | `0x00` | Universal |
| Compression (`compression`) | `draft-rle-v1` (bounded RLE simulation codec) | `0x81` | Unstable draft |
| Encryption (`encryption`) | `none` | `0x00` | Universal |
| Encryption (`encryption`) | `draft-aead-v1` (simulation stand-in AEAD) | `0x81` | Unstable draft |
| Entity type (`entity_type`) | `draft-access-envelope` | `0x81` | Unstable draft |
| Entity schema version (`schema_version`) | `draft-access-envelope-v1` | `0x81` | Unstable draft |

## 3. Primitive canonical encodings

All multi-byte fields use explicit endianness and definite lengths. Indefinite
or streaming length markers are forbidden.

### 3.1 Fixed unsigned integers

- `u8`: one unsigned octet (`0x00..=0xFF`).
- `u32_be`: 4-byte unsigned big-endian integer (used inside cryptographic
  transcripts).
- `u64_be`: 8-byte unsigned big-endian integer (used inside cryptographic
  transcripts).

### 3.2 Canonical minimal unsigned LEB128 (`uvarint`)

Variable-length counts and byte lengths are encoded as **canonical minimal
unsigned LEB128** representing an unsigned 64-bit integer (`0..=2^64 - 1`):

- Emit 7 bits at a time, least-significant group first.
- Set the high bit (`0x80`) on every byte except the final byte; clear the high
  bit on the final byte.
- Maximum encoded length is **10 bytes**. If a 10th byte is present, its value
  must be `0x01` (any value `> 0x01` overflows 64 bits and must be rejected).
- **Shortest encoding rule (mandatory):** If more than 1 byte is emitted, the
  final byte **must not** be `0x00`. Encodings such as `80 00` for `0` or
  `85 00` for `5` are non-canonical and **must be rejected**.
- Reaching end of input while the high bit `0x80` is set is a truncated
  encoding and **must be rejected**.

Examples:

- `0` -> `00` (1 byte)
- `127` -> `7f` (1 byte)
- `128` -> `80 01` (2 bytes)
- `255` -> `ff 01` (2 bytes)
- `16384` -> `80 80 01` (3 bytes)
- `2^64 - 1` -> `ff ff ff ff ff ff ff ff ff 01` (10 bytes)

### 3.3 Definite-length byte strings (`bytes`)

```text
bytes := uvarint(len) || raw_octets[len]
```

Decoders **must** compare `len` against normative bounds and remaining input
bytes before allocating memory or slicing `raw_octets`.

## 4. Content identifier (`Cid`)

A `Cid` identifies exact raw stored object bytes and the cryptographic hash
algorithm used to verify them. It never carries payload codec metadata or
decryption keys.

### 4.1 Binary encoding (self-delimiting)

```text
cid_bytes := cid_version (u8)
          || hash_algorithm (u8)
          || digest_len (u8)
          || digest (digest_len octets)
```

Normative rules:

1. `cid_version` must not be `0x00`.
2. `hash_algorithm` must not be `0x00`.
3. `digest_len` must be in `1..=255` (`0x00` is malformed). Minimum binary
   length is 4 bytes; maximum is 258 bytes.
4. Every recognized `hash_algorithm` fixes exactly **one** canonical
   `digest_len` regardless of `cid_version`. For `draft-sha256` (`0x81`),
   `digest_len` must be `32` (`0x20`), and `digest = SHA-256(raw_object_bytes)`
   per FIPS 180-4. For `draft-sha512` (`0x84`), `digest_len` must be `64`
   (`0x40`), and `digest = SHA-512(raw_object_bytes)` per FIPS 180-4 (leaving
   `0x82` and `0x83` unassigned for foreign-hash and un-upgraded-host
   conformance tests).
5. **Self-delimiting forward compatibility:** Because `digest_len` appears at
   byte offset 2, any parser reading a sequence of CIDs (such as visible
   object `links`) reads `3 + digest_len` bytes even when `cid_version` or
   `hash_algorithm` is unrecognized, allowing older hosts to parse, sort-check,
   and skip unfamiliar child CIDs without losing subsequent links.
6. **Hash boundary:** Hosts and readers always hash the exact received
   `raw_object_bytes` before parsing — never by decoding and re-serializing.
7. **Canonical ordering:** CIDs sort in strict **unsigned-byte lexicographic
   order** of `cid_bytes` (comparing byte 0 first, then byte 1, and so on;
   shorter prefix sorts before longer extension).
8. **Standalone parsing:** No trailing bytes are permitted after
   `3 + digest_len` bytes.

### 4.2 Text encoding

The `draft-object-v0` canonical text encoding of a `Cid` is strict **lowercase
hexadecimal** (RFC 4648 base16 using ASCII `'0'..'9'` and `'a'..'f'`) over
`cid_bytes`, with no `0x` prefix and no whitespace.

Normative rules for text decoding:

- Length must be even and in `8..=516` ASCII characters (`70` characters for
  `draft-sha256`, `134` characters for `draft-sha512`).
- Uppercase hex digits (`'A'..'F'`), prefixes, and whitespace **must be
  rejected** as malformed.
- Decoded octets must satisfy all binary `Cid` rules in Section 4.1.

## 5. Object envelope (`ObjectEnvelope`)

Every stored object's raw bytes consist of a host-readable object envelope
prefix followed immediately by an opaque payload section:

```text
raw_object_bytes := object_envelope_prefix || payload_section

object_envelope_prefix := envelope_version (u8)
                       || link_count (uvarint)
                       || links[0] (cid_bytes)
                       || ...
                       || links[link_count - 1] (cid_bytes)

payload_section := remaining octets to end of raw_object_bytes (0 or more)
```

Normative rules:

1. `raw_object_bytes` must contain at least 1 byte (`envelope_version`).
2. **Envelope version checked first:** If `envelope_version` is reserved
   (`0x00`), unsupported, or a draft ID under durable policy, parsers **must**
   fail with `UnknownEnvelopeVersion` ("intact bytes, unknown children") and
   **must never** interpret the object as having zero links.
3. `raw_object_bytes` length must not exceed `max_raw_object_bytes`.
4. `link_count` must be a canonical `uvarint` and must not exceed `max_links`.
5. Exactly `link_count` self-delimiting `cid_bytes` entries must follow
   immediately without truncation.
6. `links` must be **strictly ascending** in unsigned-byte lexicographic order
   of `cid_bytes` (no unsorted pairs and no duplicate CIDs). Non-canonical link
   lists **must be rejected**, never silently sorted or deduplicated on read.
7. **Host boundary:** Hosts stop after Step 2 and treat `payload_section` as
   completely opaque bytes (even if empty or carrying unfamiliar payload
   codecs).

## 6. Payload codec header and payload bytes

Readers (never hosts) split `payload_section` into a fixed 4-byte unencrypted
header followed by `payload_bytes`:

```text
payload_section := payload_codec (4 octets) || payload_bytes (remaining octets)

payload_codec := payload_codec_version (u8)
              || serialization (u8)
              || compression (u8)
              || encryption (u8)
```

Normative rules:

1. If `payload_section` is shorter than 4 bytes, readers reject it as
   `MalformedEncoding`.
2. `payload_codec_version` and `serialization` must not be `0x00`
   (`MalformedEncoding`).
3. Every field must be supported by the reader and permitted under the active
   format policy (durable readers reject draft IDs in `0x80..=0xFE` with
   `UnsupportedCodec` / `DraftNotAllowed`).
4. **Stage order (fixed in `draft-codec-v1`):**
   - Writers apply `serialize -> compress -> encrypt`.
   - Readers apply `decrypt -> decompress -> deserialize`.
5. **Contiguous associated data prefix:** Because `object_envelope_prefix` and
   `payload_codec` sit contiguously at the start of `raw_object_bytes`, readers
   pass the exact raw slice:

```text
associated_data := object_envelope_prefix || payload_codec
```

directly to AEAD decryption with zero re-encoding.

## 7. Draft compression stages

### 7.1 `none` (`0x00`, Stage 1 default)

No framing bytes are added: `compressed_bytes == serialized_entity_bytes`.
Readers still enforce `length(compressed_bytes) <= max_decompressed_bytes`
before accepting the payload (`BoundsExceeded(DecompressedBytes)`).

### 7.2 `draft-rle-v1` (`0x81`, unstable simulation codec)

A minimal, self-describing, lossless run-length byte codec for Stage 1
simulation and bounded-decompression testing:

```text
draft_rle_stream := decompressed_len (uvarint) || packet*

packet := literal_packet | repeat_packet

literal_packet := ctrl (u8 in 0x00..=0x7F)
               || raw_octets[ctrl + 1]             // 1..=128 literal bytes

repeat_packet  := ctrl (u8 in 0x80..=0xFF)
               || value (u8)                       // (ctrl - 0x80 + 2) copies
                                                   // (2..=129 repeated bytes)
```

Decoder rules:

1. Decode `decompressed_len` as a canonical `uvarint`; any failure yields
   `DecompressionFailed`.
2. **Pre-allocation bound check:** If `decompressed_len > max_decompressed_bytes`,
   immediately reject with `BoundsExceeded(DecompressedBytes)` **without**
   allocating `decompressed_len` bytes.
3. Decode packets until the stream ends. If any packet is truncated or causes
   cumulative output to exceed `decompressed_len`, reject with
   `DecompressionFailed`.
4. After the final byte of input is consumed, output length must equal
   `decompressed_len` exactly; otherwise reject with `DecompressionFailed`.

Encoder rules (canonical deterministic greedy writer):

- Emit `uvarint(length(input))`.
- Scan left to right: if the current byte repeats at least twice consecutively,
  emit a repeat packet covering up to 129 identical bytes; otherwise accumulate
  up to 128 literal bytes (stopping immediately before any run of 2 or more
  identical bytes) and emit a literal packet.
- Empty input encodes to the single byte `00`.

## 8. Draft stand-in key-committing AEAD (`draft-aead-v1`, `0x81`)

> **Warning:** `draft-aead-v1` is a deterministic Stage 1 simulation stand-in
> built solely from SHA-256 so wrong-key, key-commitment, and tampered
> associated-data paths exercise the exact Step 3 error taxonomy. **Do not use
> it for real secrets.**

### 8.1 Wire framing inside `payload_bytes`

```text
draft_aead_payload := nonce (16 octets)
                   || commitment_tag (32 octets)
                   || ciphertext (N octets, N >= 0)
                   || auth_tag (32 octets)
```

Minimum length is `80` octets (`16 + 32 + 32`). Any input shorter than 80
octets fails decryption with `DecryptionFailed`.

### 8.2 Domain-separation constants (ASCII plus trailing `0x00` NUL byte)

- `COMMIT_DOMAIN` (32 bytes):
  `collective-draft-aead-v1-commit\0`
  (`636f6c6c6563746976652d64726166742d616561642d76312d636f6d6d697400`)
- `STREAM_DOMAIN` (32 bytes):
  `collective-draft-aead-v1-stream\0`
  (`636f6c6c6563746976652d64726166742d616561642d76312d73747265616d00`)
- `MAC_DOMAIN` (29 bytes):
  `collective-draft-aead-v1-mac\0`
  (`636f6c6c6563746976652d64726166742d616561642d76312d6d616300`)

### 8.3 Encryption and decryption algorithm

Given symmetric key `key` (`1..=255` octets; 32 octets recommended), caller-
supplied `nonce` (16 octets), `associated_data` (`object_envelope_prefix ||
payload_codec`), and `plaintext` (`N` octets, requiring at most `2^32 - 1`
32-byte blocks):

1. **Key-commitment tag (32 octets):**

   ```text
   commitment_tag = SHA-256(
       COMMIT_DOMAIN
       || u64_be(len(key))
       || key
       || nonce
   )
   ```

2. **Counter-mode keystream XOR (`N` octets):**
   For each 32-byte block index `i = 0, 1, ..., ceil(N / 32) - 1`:

   ```text
   ks_i = SHA-256(
       STREAM_DOMAIN
       || u64_be(len(key))
       || key
       || nonce
       || u32_be(i)
   )
   ciphertext[32*i + j] = plaintext[32*i + j] XOR ks_i[j]
   ```

3. **Authentication tag (32 octets):**

   ```text
   auth_tag = SHA-256(
       MAC_DOMAIN
       || u64_be(len(key))
       || key
       || nonce
       || commitment_tag
       || u64_be(len(associated_data))
       || associated_data
       || u64_be(len(ciphertext))
       || ciphertext
   )
   ```

4. **Decryption verification:** Recompute `expected_commitment` and
   `expected_auth` from `(key, nonce, commitment_tag, associated_data,
   ciphertext)`. Compare both in **constant time** without short-circuiting.
   Only if both tags match exactly, XOR `ciphertext` with `ks_i` to recover
   `plaintext`; otherwise return `DecryptionFailed` and emit no plaintext.

## 9. Tagged object reference (`ObjectRef`)

Inside serialized application entity payloads (never inside visible object
`links`), every navigable child reference uses a tagged canonical encoding:

```text
object_ref := object_ref_public | object_ref_keyed

object_ref_public := 0x00
                  || cid (cid_bytes)

object_ref_keyed  := 0x01
                  || cid (cid_bytes)
                  || key_len (uvarint, 1..=255)
                  || key_bytes (key_len octets)
```

Normative rules:

- `object_ref_public` carries **zero** key bytes on the wire.
- Any tag byte other than `0x00` or `0x01` is rejected (`MalformedEncoding`).
- For `object_ref_keyed`:
  - `key_len` must be a canonical `uvarint`.
  - `key_len == 0` is rejected (`MalformedEncoding`).
  - `key_len > 255` is rejected (`BoundsExceeded(KeyBytes)`).
  - Fewer than `key_len` remaining bytes is rejected (`MalformedEncoding`).
- Standalone `ObjectRef` decoding rejects any trailing bytes.

## 10. Access envelope (`AccessEnvelope`)

An `AccessEnvelope` is stored as an ordinary object whose outer `payload_codec`
**must** declare `serialization = 0x81` and `encryption = 0x00` (`none`).
Its visible object `links` **must** equal the canonical sorted unique union
`{ target_cid } ∪ subgroup_links`.

### 10.1 Entity payload encoding

```text
access_envelope_payload := entity_type (u8 = 0x81)
                        || schema_version (u8 = 0x81)
                        || target_cid (cid_bytes)
                        || slot_count (uvarint)
                        || slots[0] (bytes)
                        || ...
                        || slots[slot_count - 1] (bytes)
                        || subgroup_count (uvarint)
                        || subgroup_links[0] (cid_bytes)
                        || ...
                        || subgroup_links[subgroup_count - 1] (cid_bytes)
                        || roster_present (u8: 0x00 or 0x01)
                        || [if roster_present == 0x01: roster (bytes)]
```

Normative rules:

1. `access_envelope_payload` byte length must not exceed
   `max_decompressed_bytes` (`BoundsExceeded(DecompressedBytes)`, checked
   before parsing or allocating variable-length fields).
2. `entity_type` must be `0x81` and `schema_version` must be `0x81` (rejected
   under durable policy).
3. `target_cid` must be a valid self-delimiting `cid_bytes`.
4. `slot_count` must be a canonical `uvarint`. Each slot is a definite-length
   `bytes` value with `len >= 1` (`len == 0` rejected as `MalformedEncoding`).
   `slots` must be **strictly ascending** in unsigned-byte lexicographic order
   of slot contents with no duplicates.
5. `subgroup_count` must be a canonical `uvarint`, and `1 + subgroup_count`
   must not exceed `max_links` (`BoundsExceeded(LinkCount)`). `subgroup_links`
   must be strictly ascending and duplicate-free in canonical `cid_bytes`
   order, and must **not** contain `target_cid`.
6. `roster_present` must be `0x00` (absent; zero bytes follow) or `0x01`
   (present; followed by definite-length `bytes` with `len >= 1`). Any other
   flag byte or `len == 0` when present is rejected (`MalformedEncoding`).
7. No trailing bytes are permitted after the roster field.
8. **Nesting depth cap (ADR 0010):** 1-based nesting depth must satisfy
   `1 <= depth <= 2`. An envelope at `depth == 2` (a subgroup/role envelope)
   must have `subgroup_count == 0`; traversing further subgroup links would
   reach depth 3 and is rejected with `BoundsExceeded(AccessEnvelopeDepth)`.

## 11. Six-step verification and decoding pipeline

Every conforming reader executes these six steps in strict order:

| Step | Layer | Checks performed | Error class | Fault attribution |
| --- | --- | --- | --- | --- |
| 1a | Host & Reader | Check `cid_version` and `hash_algorithm` support under policy | `UnsupportedCidVersion`, `UnsupportedHashAlgorithm` | `Unverifiable` |
| 1b | Host & Reader | Enforce `len(raw_object_bytes) <= max_raw_object_bytes` before hashing | `RawObjectTooLarge` | `Peer` |
| 1c | Host & Reader | Recompute digest over exact received `raw_object_bytes` and compare in constant time | `CidMismatch` | `Peer` |
| 2 | Host & Reader | Parse `ObjectEnvelope`: check `envelope_version`, canonical `link_count <= max_links`, self-delimiting child CIDs, strict link sorting/uniqueness (hosts stop here) | `UnknownEnvelopeVersion`, `MalformedEncoding`, `BoundsExceeded`, `UnsortedOrDuplicateLinks` | `PostCid` |
| 3 | Reader only | Parse 4-byte `payload_codec` from `payload_section` and validate all version/stage IDs under policy (before checking keys) | `MalformedEncoding`, `UnsupportedCodec` | `PostCid` |
| 4 | Reader only | Check reference/codec key agreement; if encrypted, verify key commitment and AEAD tag binding `associated_data` and decrypt | `MissingPermission`, `ReferenceCodecMismatch`, `DecryptionFailed` | `PostCid` |
| 5 | Reader only | Decompress within `max_decompressed_bytes` | `BoundsExceeded(DecompressedBytes)`, `DecompressionFailed` | `PostCid` |
| 6 | Reader only | Deserialize with the declared serialization and cross-check required child CIDs against visible `links` (reporting both missing and extra links) | `MalformedEncoding`, `LinkMismatch`; see also [namespaced entity errors](./draft-entity-v0.md#reading-one-object) | `PostCid` |

### Reference-versus-codec agreement (Step 4, ADR 0010)

| Caller key supply / reference | Declared `encryption` | Result |
| --- | --- | --- |
| No key (`ObjectRef::Public`) | `none` (`0x00`) | Valid; pass `payload_bytes` directly to Step 5 |
| Key supplied (`ObjectRef::Keyed`) | Supported AEAD (`0x81`) | Valid; decrypt with `associated_data` |
| No key (`ObjectRef::Public`) | Supported AEAD (`0x81`) | Reject with `MissingPermission` |
| Key supplied (`ObjectRef::Keyed`) | `none` (`0x00`) | Reject with `ReferenceCodecMismatch` (never downgrade silently) |

Once Step 1 succeeds, the serving peer delivered the exact requested bytes;
every Step 2–6 failure implicates the object writer, format support, or caller
credentials — never the serving peer.

## 12. Normative `draft-object-v0` bounds and canonical summary

| Bound | `draft-object-v0` default | Enforced at |
| --- | --- | --- |
| `max_raw_object_bytes` | `4,194,304` (4 MiB) | Step 1 (peer fault) & encode/Step 2 |
| `max_links` | `4,096` | Step 2 & `AccessEnvelope` decode |
| `max_decompressed_bytes` | `16,777,216` (16 MiB) | Step 5 (before full allocation), encode, & `AccessEnvelope` decode |
| `max_digest_bytes` | `255` | `Cid` binary/text framing |
| `max_key_bytes` | `255` (32 recommended) | `ObjectRef::Keyed` framing |
| `max_access_envelope_depth` | `2` | `AccessEnvelope` traversal |

Canonicality invariants required of every conforming decoder:

- Minimal `uvarint` encodings only (no overlong trailing `0x00` bytes).
- Definite lengths only (no indefinite markers).
- Strictly ascending, duplicate-free `links`, `subgroup_links`, and `slots`.
- Exact-length standalone encodings (zero trailing bytes).
- Unambiguous optional-field flags (`0x00` vs `0x01`).
- Raw-byte hashing before parsing (never re-serialize to verify a CID).
