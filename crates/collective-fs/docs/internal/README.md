# Working on `collective-fs`

- Keep the [schema identity and reference contract](../../src/lib.rs)
  independent of wire layouts. Keep temporary codecs, identifiers and limits
  inside [draft](../../src/draft.rs), not in callers or storage hosts.
- Add field codecs as separate modules. Use the shared object pipeline and
  exact decoder selection. Return any unread bytes for the common end check.
  Enumerate every required `ObjectRef`, including repeats, but not mentions.
  See [ADR 0016](../../../../docs/adrs/0016-application-entity-schemas.md)
  and [ADR 0018](../../../../docs/adrs/0018-read-only-filesystem.md).
- [File and data codecs](../../src/draft/file.rs) share construction checks
  on read and write. Check the declared count before allocating the part
  list. Check each child's actual length only when opening that part.
- The [directory codec](../../src/draft/directory.rs) shares name and
  alias checks between construction and decoding. Only the writer sorts.
  Keep entries immutable after validation so a lookup cannot hide a bad
  entry later in the list.
- Keep [entity tests](../../tests/draft_entity_v0_vectors.rs),
  [file tests](../../tests/draft_file_v0_vectors.rs) and
  [directory tests](../../tests/draft_directory_v0_vectors.rs) in sync with
  their [conformance vectors](../../../../spec/vectors/README.md) using the
  [shared test support](../../tests/support/mod.rs).
  Run `cargo test --locked -p collective-fs`.
