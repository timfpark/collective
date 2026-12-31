# `draft-object-v0` test vectors

> **Status: Unstable / Non-durable draft fixtures.**
> These fixtures lock the exact byte layout of
> [`spec/formats/draft-object-v0.md`](../../formats/draft-object-v0.md) for
> Stage 1–2 simulation conformance testing. They do not represent a frozen
> durable stored format
> ([ADR 0004](../../../docs/adrs/0004-implementation-language-and-stored-formats.md),
> [ADR 0009](../../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)).

## Layout

- `manifest.json` — structured language-neutral metadata pairing every binary
  fixture with its lowercase hexadecimal bytes, logical fields, expected
  content identifier (CID), and expected error/fault attribution.
- `valid/` — valid objects (`P1`, `Q`, `A`, `B1`, `R1`, encrypted objects with
  fixed keys and nonces, self-delimiting foreign child CIDs, `draft-rle-v1`
  compressed object), `draft-sha256` and `draft-sha512` `Cid`,
  `ObjectRef::Public` and `ObjectRef::Keyed` fixtures.
- `boundary/` — exact-limit fixtures (canonical 64-byte `draft-sha512` CID
  boundary, minimum 6-byte object with empty entity, 128-link 2-byte `uvarint`
  boundary, multi-byte UTF-8 entity and 255-byte `ObjectKey` boundary).
- `malformed/` — negative fixtures covering truncation, trailing bytes,
  non-canonical `draft-sha256` and `draft-sha512` CID digest lengths,
  non-canonical `uvarint`s, unsorted/duplicate links, single-bit CID mismatch,
  declared lengths past EOF or over normative bounds, unfamiliar envelope
  versions, unsupported codecs, wrong keys, tampered associated data,
  `ObjectRef::Keyed` targeting `encryption = none`, decompression bombs, link
  mismatches and durable-policy draft rejection. `object-retired-serialization`
  has a valid CID but must fail at step 3 with `UnsupportedCodec`
  (`Serialization`, `0x81`, `Unknown`).

Stored objects here use `0x82` with opaque test bytes to exercise framing,
not a complete application schema. See the [entity](../draft-entity-v0/README.md)
and [access envelope](../draft-namespaced-access-envelope-v0/README.md)
suites for schema, field and nesting checks.

## Fixture entity convention for `B1`, `R1`, and `B1_enc`

The storage-object layer does not define application schemas (`Book`,
`Collection`). In fixtures marked `"entity_refs_convention": true`, the
example `entity_bytes` encode `uvarint(ref_count) || object_ref*` solely so
conformance tests can parse embedded `ObjectRef` entries, exercise Step 6
visible-link cross-checks, and walk the `R1 -> B1 -> P1, Q` and
`B1_enc -> P1_enc, Q` graphs end to end.
