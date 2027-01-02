# `draft-ordered-directory-v0` test vectors

The [manifest](./manifest.json) gives the exact stored `file`, `raw_hex`,
draft SHA-256 `cid`, visible `links`, `entity_hex` and schema for each
[page](../../formats/draft-ordered-directory-v0.md). Hex is lowercase.
All fixtures use `0x82` serialization, no compression and no encryption.
Load the binary files by CID before checking a root.

- `valid` and `boundary` give ordered `names`, their common `kind` and
  `entry_cid`. The latter two fields apply only to listed names. The
  minimum-length CID `818201ab` deliberately has no file bytes. `split`
  binds the 32 names of `full-leaf` and the one name in `last`. Reversing
  the input must reproduce all three pages. `max-name` is 255 bytes.
- `malformed` and `unsupported` have correct CIDs and the indicated step,
  fault attribution and error. Traverse to the end: some failures require
  following links. `proof` also names a lookup that must fail, not miss.
  `false-height`, `false-count` and `false-fence` contradict their children.
  `cross-page-case` hides the pair `N15` and `n15` inside two otherwise
  valid leaves. `cross-page-kind` gives one child two kinds.
- `key-in-plaintext` uses 32 zero octets as an invalid public field.
  `link-mismatch` lists the sorted link differences. `unknown-version`
  must fail schema selection before interpreting the body.

Run the [conformance suite](../../../crates/collective-fs/tests/draft_ordered_directory_v0_vectors.rs)
with `cargo test --locked -p collective-fs`.
