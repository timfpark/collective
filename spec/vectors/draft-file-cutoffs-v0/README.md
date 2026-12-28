# Experimental inline cutoff vectors

The [manifest](./manifest.json) gives exact bytes in the named files,
draft SHA-256 CIDs and visible links for the [two experimental versions](../../formats/draft-file-cutoffs-v0.md).
All objects are public and uncompressed. `fill_byte` repeats for `length`
content bytes. `child_file` gives the complete `data` v1 object for a
one-part file. It is not part of the file's encoded body.

Accept `valid` and `boundary`, including the last inline and first
referenced length for each version. `malformed` objects have correct
CIDs. Reject at the specified step without opening a child. Even valid
objects are unsupported for a reader registered only for `file` v1.

Run the [conformance tests](../../../crates/collective-fs/tests/draft_file_v0_vectors.rs)
with `cargo test --locked -p collective-fs --test draft_file_v0_vectors`.
