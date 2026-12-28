# Namespaced draft policy vectors

The [manifest](./manifest.json) and binary fixtures exercise the
[core `policy-record` v1 draft](../../formats/draft-namespaced-policy-record-v0.md).
Each `file` is a complete stored object, identical to `raw_hex`.
`policy_cid` hashes those bytes, not a decoded value. `collection_id`
uses the domain-separated hash of genesis. All binary fields use
lowercase hex. Versions in error triples are decimal strings so readers
can compare all 64 bits.

- **Valid:** Read `genesis`, `rotation` and `migration` in sequence.
  The salt, key lists and quorums match the
  [collection chain](../draft-collection-v0/README.md). Epoch 1 rotates
  keys and schedules SHA-512. Epoch 2 uses SHA-512, links to a SHA-256
  predecessor and schedules schema version 128. Its `signed_head` still
  verifies in epoch 2 and targets the
  [namespaced genesis commit](../draft-namespaced-commit-v0/README.md).
- **Boundary:** Each genesis and `next_policy_format_hex` must round-trip.
  Attempting the next step produces `activation_error` before inspecting
  the supplied bytes or endorsement. `schedule-legacy` is a namespaced
  record with a complete pin scheduling retired serialization `81`.
  Activation fails with `UnsupportedFormat` (`Unknown`).
- **Malformed:** Use each epoch-zero object independently and each
  epoch-one object after `valid/genesis.bin`. Check `expected_error`
  including fault attribution. The unknown genesis triples have no body;
  the foreign UUID begins with `89 81`, and version 257 has low byte `01`.
  Neither is an alias. Both genesis and successor objects with serialization
  `81` are unsupported. A successor's schema violation must not become a
  governance fork even alongside a valid candidate.

`endorsement_hex` and `signed_head.raw_hex` are separate protocol messages,
not part of the policy object. Compare `expected_transcript_hex` for each
and `expected_head_hash_hex` for the head. Use the
[role-separated fixture signatures](../draft-collection-v0/README.md#deterministic-fixture-signature-convention),
not a production signing scheme. `replayed-legacy-signatures` substitutes
the retired draft's epoch-one signatures only.

Run the [Rust checks](../../../crates/collective-object/tests/collection/namespaced.rs)
with `cargo test --locked -p collective-object --test draft_collection_v0_vectors`.
