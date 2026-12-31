# `draft-directory-v0` test vectors

The [manifest](./manifest.json) pairs each [directory](../../formats/draft-directory-v0.md)
fixture with the exact stored bytes (`file` and `raw_hex`), draft SHA-256
`cid`, visible `links` and decoded `entity_hex`. Hex is lowercase. All
objects use namespaced serialization without compression. Where present,
`nonce_byte` repeated 16 times is the draft encryption nonce. Keys are
32 zero bytes except for the second child in `conflicting-keys`, which
uses 32 bytes of `01`. These are public simulation inputs only.

- `valid` and `boundary` give the exact schema and ordered `entries`.
  Each entry's `cid` and `keyed` describe a required reference, including
  repeats. Reversing the input list must produce identical bytes and CID.
- `listing` names the `empty` directory and twice refers to an opaque
  file (draft SHA-512 over the ASCII test input `opaque-file`).
  `encrypted-aliases` names `encrypted-empty` twice. Neither listing
  needs file bytes or child decoders.
- `name-limits` pairs a 255-byte name with a single-byte name.
  `entry-limit` has 256 names for the same minimum-length CID `818201ab`;
  `entry-overflow` adds one. Even with this unfamiliar hash, a reader can
  check the CID framing and list names without opening the child.
- `malformed` and `unsupported` have valid CIDs and fail at step 6 with
  the stated `error` and `fault`. `link-mismatch` gives both sorted
  differences. An unknown schema must stop decoding even when its body
  would be missing or invalid for version 1.

Durable readers reject all rows at the CID version check. Run the
[conformance tests](../../../crates/collective-fs/tests/draft_directory_v0_vectors.rs)
with `cargo test --locked -p collective-fs`.
