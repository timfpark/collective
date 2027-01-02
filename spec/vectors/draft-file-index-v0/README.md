# Experimental file index vectors

The [manifest](./manifest.json) names exact, uncompressed
[`file-index` v1](../../formats/draft-file-index-v0.md) objects, their
draft SHA-256 CIDs and envelope links. Expand `repeat` (default 1) in
place in `children`; it is not a field in stored bytes. Height-one
entries refer to the [data fixtures](../draft-file-v0/manifest.json).
Higher nodes refer to earlier vectors.

- `valid` includes repeated leaves and two identical eight-reference
  anchored nodes followed by one byte. The first digest octet of
  `data-max` is hex `34`, an anchor.
- `boundary` covers zero and one entry, full groups, height changes,
  maximum height and a short root that must ignore a possible cut.
- `malformed` objects have valid CIDs. Check the specified step, fault
  and error. When `child_index` is present, first accept the root, then
  open that zero-based child with `child_file`. For example, the valid
  nine-entry root skips a mandatory cut when used below another root.

Run the [conformance suite](../../../crates/collective-fs/tests/draft_file_index_v0_vectors.rs)
with `cargo test --locked -p collective-fs`.
