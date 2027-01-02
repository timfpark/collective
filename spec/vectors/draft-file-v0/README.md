# `draft-file-v0` test vectors

Each `file` in the [manifest](./manifest.json) contains the exact stored
bytes of one [file or data object](../../formats/draft-file-v0.md).
`cid` is its draft SHA-256 content identifier. `links` lists the visible
child identifiers in envelope order. All hex is lowercase. All objects
use serialization `0x82`, the stated `compression` and no encryption.
For entities up to 256 bytes, `entity_hex` also gives the exact bytes
before compression.

- `length` counts decoded content bytes. `bytes_hex` gives the content
  directly, or `fill_byte` gives one octet repeated `length` times.
- `parts` lists required public references and lengths in file order.
  `repeat` (default 1) expands that entry **in the fixture description
  only**. The binary contains each occurrence separately.
- `valid/repeated-parts.bin` reads `data-x`, `data-y`, `data-x`, but
  lists only `data-y`, `data-x` in its envelope.
- `boundary` covers the empty file, the 4,096/4,097-byte transition,
  one-byte and 1 MiB leaves, and one or 256 copies of the same 1 MiB leaf.
  The last file represents 256 MiB without needing a 256 MiB fixture.
- `malformed` objects have **valid CIDs** and fail at step 6 with the
  stated `error` and `fault`. `missing` and `extra` give both link
  differences. `wrapping-lengths` would sum to 4,097 if a reader wrapped
  unsigned 64-bit arithmetic. The plaintext key case uses only zero bytes
  as test input.

Run the [conformance tests](../../../crates/collective-fs/tests/draft_file_v0_vectors.rs)
with `cargo test --locked -p collective-fs`.
