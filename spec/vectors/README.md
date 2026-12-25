# Stored-format test vectors

This directory holds language-neutral **test vectors** — valid, boundary, and
malformed inputs paired with exact expected bytes and **content identifiers
(CIDs)** (cryptographic hashes naming stored objects). Both Collective's Rust
crates and independent decoders verify against these vectors
([ADR 0004](../../docs/adrs/0004-implementation-language-and-stored-formats.md)).

## Vector suites

| Suite | Specification | Coverage |
| --- | --- | --- |
| [`draft-object-v0/`](./draft-object-v0/README.md) | [`draft-object-v0.md`](../formats/draft-object-v0.md) | Valid, boundary, and malformed `.bin` fixtures plus structured `manifest.json` metadata |
| [`draft-shard-v0/`](./draft-shard-v0/README.md) | [`draft-shard-v0.md`](../formats/draft-shard-v0.md) | Valid, boundary, and malformed shard descriptor and paged Merkle manifest `.bin` fixtures plus `manifest.json` metadata |

## Status

`draft-object-v0` and `draft-shard-v0` simulation test vectors are committed
and verified in CI. No frozen durable format vectors are committed yet.
