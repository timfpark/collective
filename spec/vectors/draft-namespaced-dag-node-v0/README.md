# Namespaced draft DAG node vectors

The [manifest](./manifest.json) identifies the core
[`dag-node` v1 schema](../../formats/draft-namespaced-dag-node-v0.md).
Each `file` contains one whole stored object. Compare `raw_hex`, the
requested `cid`, sorted visible `links` and decompressed `entity_hex`.
Bytes and binary CIDs use lowercase hex. `serialization` and `compression`
are decimal octets. `max_links` is an optional tighter reader and writer
limit, not part of the object.

- `legacy-leaf` and `opaque-leaf` hold the same `leaf_hex` under different
  serializations. `mixed-branch` references both. `entries` are in payload
  order: each has an opaque `key_hex`, a child `cid` and, only for a keyed
  child, `object_key_hex`. Top-level `key_hex` and `nonce_hex` are public
  test inputs for reproducing the encrypted examples.
- `one-link` has two keys (empty and 128 octets) naming one child. The
  other boundaries cover empty nodes and a compressed 128-octet leaf.
- Compare each `expected_error` including its step and fault attribution.
  Only `cid-mismatch` has damaged bytes: stop before parsing the envelope.
  `tag-shaped-uuid` would be a valid original leaf if read under the wrong
  serialization. The unknown identity, not that leaf, is the result.

Run the [Rust conformance tests](../../../crates/collective-host/tests/dag_edits_commits_retire/vectors.rs)
and [mixed-tree tests](../../../crates/collective-host/tests/dag_edits_commits_retire/namespaced.rs)
with `cargo test --locked -p collective-host --test dag_edits_commits_retire`.
