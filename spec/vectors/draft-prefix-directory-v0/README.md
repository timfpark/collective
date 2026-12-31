# `draft-prefix-directory-v0` test vectors

The [manifest](./manifest.json) gives each [page](../../formats/draft-prefix-directory-v0.md)'s
binary `file`, `raw_hex`, SHA-256 `cid`, visible `links`, `entity_hex`
and exact schema. Hex is lowercase. All use `0x82` serialization with
no compression or encryption. Load the binary files by CID. Only the
`pages` group needs a parent context rather than a root read.

- `valid` and `boundary` supply the full byte-ordered `names` with a
  common `kind` and `entry_cid`. The short CID `818201ab` has no file
  bytes. Reversing the input must reproduce every page and root.
- `split` lists the 32 names in slot 11 and one in slot 22. The last
  bucket supplies the **first** name. `max-name` is 255 bytes.
- `terminal` uses the three child objects in `pages`. All 256
  names have route `11, 4, 28`. `overflow_name` hashes there too but is
  absent. Inserting it must fail. Removing names down to 32 leaves
  one root leaf, with no index.
- `malformed` and `unsupported` have correct CIDs. Check the stated step,
  fault attribution and error **before** returning any listing window.
  `proof` names a point request that must also fail. The wrong prefix,
  slot, count, total and premature tail contradict otherwise valid
  children. The cross-page fixtures place conflicting declarations in
  different buckets. `unknown-version` has an uninterpreted body.

Run the [conformance tests](../../../crates/collective-fs/tests/draft_prefix_directory_v0_vectors.rs)
with `cargo test --locked -p collective-fs --test draft_prefix_directory_v0_vectors`.
