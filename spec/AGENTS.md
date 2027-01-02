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

See the [durable assignments](./formats/README.md#durable-registry)
and [draft registry](./formats/draft-object-v0.md#2-identifier-namespaces-and-draft-registry).
Select the profile before reading any bytes. Never fall back to the other.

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
- `0xFF`: reserved upper sentinel (malformed in public v1).

Keep [public object v1](./formats/public-object-v1.md),
[public history v1](./formats/public-history-v1.md) and
[public collection v1](./formats/public-collection-v1.md), their identifiers,
schema triples and vectors immutable. Follow [ADR 0027](../docs/adrs/0027-durable-public-object-profile.md#qualifying-a-candidate-without-reserving-identifiers)
for a new version. Never reuse the retired `0xe1..=0xe6` or `0xf1..=0xf5`
test octets or test namespaces.

For [public filesystem v1](./formats/public-filesystem-v1.md), require
human approval of the [exact evidence](./README.md#public-filesystem-v1-qualification-record)
and recheck the target branch for a namespace collision immediately before
merge. Only that merge freezes the specification, seven triples and vectors
together. Until then the review table makes no reservation. Stop on any
disagreement or changed byte and requalify. Keep the approved bytes and
readers immutable. Neither the retired candidate UUID nor the extra inline
test version is a released schema. Do not enable authoring or change the
preview as part of a format freeze.

## Keeping vectors and conformance tests in sync

- Every format change in [`spec/formats/`](./formats/README.md) must update
  matching binary fixtures and `manifest.json` metadata under
  [`spec/vectors/`](./vectors/README.md) covering valid, boundary, and
  malformed inputs (including error/fault attribution and
  [ADR 0010](../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md)
  reference/codec checks).
- Keep the [public](../crates/collective-object/tests/public_v1/main.rs)
  and [draft](../crates/collective-object/tests/draft_object_v0_vectors.rs)
  Rust conformance suites synchronized with their own specifications.
- Keep the [public verifier](./verifiers/public.mjs) and
  [collection verifier](./verifiers/collection.mjs) independent of Rust.
  Use only the published specifications, fixture tables and examples, and
  Node.js 24 built-ins. Never import, generate from or invoke the Rust codecs.
  Pin the [collection assignments](./vectors/public-collection-v1/bindings.json)
  independently. Check the same signed records and proof traces in both
  languages. Never select a profile or binding table from input.
- Keep the [filesystem verifier](./verifiers/filesystem.mjs) separate
  from the [fixture builders](./verifiers/filesystem-fixtures.mjs) and
  [release replay](./verifiers/rebuild-filesystem.mjs). Check the same
  [examples](./vectors/public-filesystem-v1/README.md) in both languages,
  including exact reachable bytes, not just roots, after every edit.

```sh
./tools/check-spec-conformance
cargo test --locked -p collective-object
cargo test --locked --offline -p collective-fs --lib public_v1
cargo test --locked -p collective-parity --test public_collection_v1
./tools/check
```
