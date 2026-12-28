# Namespaced draft access envelope vectors

The [manifest](./manifest.json) names the exact
[`access-envelope` v1](../../formats/draft-namespaced-access-envelope-v0.md)
identity. Each `file` is a complete stored object. `raw_hex`, `entity_hex`,
binary CIDs, slots and roster bytes use lowercase hex. `serialization`
and `compression` are decimal octets. `depth` is a reader input, not a
stored field. Compare the logical fields and all sorted visible `links`.

- `edition-with-subgroup` has the same logical fields and links as the
  [original access envelope](../draft-object-v0/README.md), not its CID.
  The subgroup sorts before the target.
- `empty-depth-two` binds the [namespaced encrypted commit](../draft-namespaced-commit-v0/README.md)
  without any direct slots. `compressed-slot-128` binds the
  [original encrypted genesis](../draft-commit-v0/README.md) and crosses
  the one-octet length boundary. Slots and rosters are opaque test data.
- Negative cases have valid CIDs. Check `expected_error`, including
  fault attribution and any bounds, unknown triple or link differences.
  `tag-shaped-uuid` is a foreign `commit` whose bytes would also parse
  as an original envelope with matching links. Only `0x82` applies.
  `encrypted-envelope` uses public, all-zero test inputs to reproduce
  the forbidden outer encryption. Reject the header before asking for a key.

Run the [Rust conformance tests](../../../crates/collective-object/tests/commit/namespaced.rs)
with `cargo test --locked -p collective-object --test draft_commit_v0_vectors`.
