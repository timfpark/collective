# Namespaced draft history index vectors

The [manifest](./manifest.json) identifies the immutable draft
[`history-index` v1](../../formats/draft-namespaced-history-index-v0.md)
schema. Each `file` is a complete stored object. `raw_hex`, `entity_hex`,
the binary `cid` and all child CIDs use lowercase hex. `serialization` is
a decimal octet. The `entries` array preserves payload order; `links`
is the sorted projection including `prev_index` when present.

- `rolling-mixed` includes [new](../draft-namespaced-commit-v0/README.md)
  and [original](../draft-commit-v0/README.md) commit citations.
  `paged-legacy-predecessor` also links the original rolling window.
  `single` is the smallest page by entry count.
- Every negative example has a valid CID. Compare `expected_error`
  including fault attribution, bounds, unknown identity or both sorted
  link differences. Only `encrypted-index` uses outer encryption. Its
  public `key_hex` and `nonce_hex` reproduce the raw fixture; a page
  reader must reject that header without asking for the key.

These are public, non-durable simulation fixtures. Run the
[Rust conformance tests](../../../crates/collective-object/tests/commit/namespaced.rs)
with `cargo test --locked -p collective-object --test draft_commit_v0_vectors`.
