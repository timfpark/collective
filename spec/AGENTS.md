# Working in `spec/`

Follow the [repository guidance](../AGENTS.md) and [`spec/README.md`](./README.md).
This directory defines Collective's language-neutral stored-format
specifications and conformance fixtures outside `crates/`
([ADR 0004](../docs/adrs/0004-implementation-language-and-stored-formats.md),
[ADR 0009](../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)).

## Authoritative byte specifications

- Byte-level documents under [`spec/formats/`](./formats/README.md) are the
  sole source of truth for everything stored inside immutable editions — never
  Rust type definitions or serialization library defaults.
- Every field encoding must specify exact endianness, canonical minimal
  unsigned LEB128 (`uvarint`) rules, normative size/count bounds, and ordered
  fault attribution (raw-byte CID verification before parsing).

## Draft vs. durable identifier namespaces

Per [ADR 0009](../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)
and [`draft-object-v0.md`](./formats/draft-object-v0.md):

- `0x00`: reserved sentinel, or `none` for optional `compression`/`encryption`
  stages.
- `0x01..=0x7F`: frozen durable identifier namespace. Never assign or freeze a
  durable ID until its spec, valid/boundary/malformed test vectors, and an
  independent second-language verifier under `spec/verifiers/` pass
  [ADR 0004](../docs/adrs/0004-implementation-language-and-stored-formats.md)'s
  publication gates.
- `0x80..=0xFE`: unstable/draft simulation namespace (Stage 1–2). Durable
  readers must reject draft IDs, and draft IDs are **never** promoted in place
  to durable IDs.
- `0xFF`: reserved upper sentinel (rejected as unsupported or malformed).

## Keeping vectors and conformance tests in sync

- Every format change in [`spec/formats/`](./formats/README.md) must update
  matching binary fixtures and `manifest.json` metadata under
  [`spec/vectors/`](./vectors/README.md) covering valid, boundary, and
  malformed inputs (including error/fault attribution and
  [ADR 0010](../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md)
  reference/codec checks).
- Keep [`collective-object`](../crates/collective-object/README.md) and its
  conformance suite
  ([`draft_object_v0_vectors.rs`](../crates/collective-object/tests/draft_object_v0_vectors.rs))
  strictly synchronized with the spec and vectors.
- Keep the [public candidate verifier](./verifiers/public.mjs) independent.
  Use only the published specifications, fixture tables and examples, and
  Node.js 24 built-ins. Never import, generate from or invoke the Rust codecs.

```sh
./tools/check-spec-conformance
cargo test --locked -p collective-object
./tools/check
```
