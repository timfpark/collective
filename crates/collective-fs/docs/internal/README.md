# Working on `collective-fs`

- Keep the [schema identity and reference contract](../../src/lib.rs)
  independent of wire layouts. Keep temporary codecs, identifiers and limits
  inside [draft](../../src/draft.rs), not in callers or storage hosts.
- Add field codecs as separate modules. Use the shared object pipeline and
  exact decoder selection. Return any unread bytes for the common end check.
  Enumerate every required `ObjectRef`, including repeats, but not mentions.
  See [ADR 0016](../../../../docs/adrs/0016-application-entity-schemas.md)
  and [ADR 0018](../../../../docs/adrs/0018-read-only-filesystem.md).
- Keep the [conformance tests](../../tests/draft_entity_v0_vectors.rs) and
  [vectors](../../../../spec/vectors/draft-entity-v0/README.md) together.
  Run `cargo test --locked -p collective-fs`.
