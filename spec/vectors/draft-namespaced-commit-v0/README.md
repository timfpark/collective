# Namespaced draft commit vectors

These [commit v1](../../formats/draft-namespaced-commit-v0.md) fixtures
are public simulation inputs, not durable data. The
[manifest](./manifest.json) names the exact schema. Each `file` holds
the complete stored object. `raw_hex`, `entity_hex`, binary `cid` and
`links` use lowercase hex. `serialization` is a decimal octet. No fixture
uses compression. For encryption, use the public test `key_hex` and
`nonce_hex` with the [draft simulation codec](../../formats/draft-object-v0.md#8-draft-stand-in-key-committing-aead-draft-aead-v1-0x81).

- `signed-merge` cites `genesis` and `linear` in that order.
  `encrypted-keyed` refers to the [encrypted leaf](../draft-entity-v0/README.md)
  and has one keyed parent (`encrypted-genesis`) and one bare parent.
- `boundary` includes an empty message, times zero and `2^64 - 1`, 16
  parents, a 256-octet label, a 4,096-octet message and maximum author
  key and signature lengths. Timestamps are decimal strings or null.
- `malformed` always has a correct raw CID. `expected_error` gives the
  variant, fault attribution and, where applicable, the exact unknown
  triple, exceeded bound or link differences. Check signatures only
  after the entity and its links pass. A replayed signature from the
  retired draft must fail. `namespaced-in-legacy` fails earlier, at the
  serialization check (`UnsupportedCodec`, `Unknown`).

For `fixture_sig_convention = sha256_pk_transcript`, the fixture signature
is `SHA-256(public_key || expected_transcript)`. `max-signed-author`
instead supplies an opaque signature to check the exact verifier inputs.
This is a deterministic **test double**, not a secure signature scheme.
Compare both `expected_transcript_hex` and `signature_hex` byte for byte.
No secret signing material is needed.

Run the [Rust conformance tests](../../../crates/collective-object/tests/commit/namespaced.rs)
with `cargo test --locked -p collective-object --test draft_object_v0_vectors`.
