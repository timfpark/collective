# Namespaced draft history index vectors

The [manifest](./manifest.json) identifies the immutable draft
[`history-index` v1](../../formats/draft-namespaced-history-index-v0.md)
schema. Each `file` is a complete stored object. `raw_hex`, `entity_hex`,
the binary `cid` and all child CIDs use lowercase hex. `serialization` is
a decimal octet. The `entries` array preserves payload order; `links`
is the sorted projection including `prev_index` when present.

- `rolling` lists the [linear and genesis commits](../draft-namespaced-commit-v0/README.md).
  `paged` lists the signed merge and links `rolling` as its predecessor.
  `single` is the smallest page by entry count.
- Every negative example has a valid CID. Compare `expected_error`
  including fault attribution, bounds, unknown identity or both sorted
  link differences. Only `encrypted-index` uses outer encryption. Its
  public `key_hex` and `nonce_hex` reproduce the raw fixture; a page
  reader must reject that header without asking for the key.
  `retired-serialization` must yield `UnsupportedCodec` at step 3.

These are public, non-durable simulation fixtures. Run the
[Rust conformance tests](../../../crates/collective-object/tests/commit/namespaced.rs)
with `cargo test --locked -p collective-object --test draft_object_v0_vectors`.
