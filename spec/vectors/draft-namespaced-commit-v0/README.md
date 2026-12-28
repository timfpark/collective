# Namespaced draft commit vectors

These [commit v1](../../formats/draft-namespaced-commit-v0.md) fixtures
are public simulation inputs, not durable data. The
[manifest](./manifest.json) names the exact schema. Each `file` holds
the complete stored object. `raw_hex`, `entity_hex`, binary `cid` and
`links` use lowercase hex. `serialization` is a decimal octet. No fixture
uses compression. For encryption, use the public test `key_hex` and
`nonce_hex` with the [draft simulation codec](../../formats/draft-object-v0.md#8-draft-stand-in-key-committing-aead-draft-aead-v1-0x81).

- `genesis` and `signed-merge` use the same fields before the author as
  the [original public genesis and merge](../draft-commit-v0/README.md).
  Reopen each with its own CID and transcript. The encrypted example
  refers to the [encrypted leaf](../draft-entity-v0/README.md) and has
  one keyed and one bare parent.
- `boundary` includes an empty message, times zero and `2^64 - 1`, 16
  parents, a 128-octet UTF-8 message and a 256-octet label. Timestamps
  are decimal strings or null.
- `malformed` always has a correct raw CID. `expected_error` gives the
  variant, fault attribution and, where applicable, the exact unknown
  triple, exceeded bound or link differences. Check signatures only
  after the entity and its links pass. The legacy signature replay
  uses the original valid signature on the new layout.

For `fixture_sig_convention = sha256_pk_transcript`, the fixture signature
is `SHA-256(public_key || expected_transcript)`, as in the original suite.
This is a deterministic **test double**, not a secure signature scheme.
Compare both `expected_transcript_hex` and `signature_hex` byte for byte.
No secret signing material is needed.

Run the [Rust conformance tests](../../../crates/collective-object/tests/commit/namespaced.rs)
with `cargo test --locked -p collective-object --test draft_commit_v0_vectors`.
