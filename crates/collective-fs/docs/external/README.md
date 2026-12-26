# Using `collective-fs`

The [application contract](../../src/lib.rs) identifies each entity by
namespace UUID, local type name and version. A child has its own schema.

- Use the [draft reader](../../src/draft.rs) with the expected `ObjectRef`,
  exact stored bytes and the application's built-in decoders. It returns a
  value only after checking its required references against visible links.
  It does not fetch children. `UnsupportedSchema` identifies the object and
  the full unknown schema; it does not mean the bytes were damaged.
- The [draft writer](../../src/draft.rs) derives the links from the same
  references. Only the resulting bare content identifier and stored bytes
  belong at the storage boundary.

The [draft format](../../../../spec/formats/draft-entity-v0.md) requires
explicit draft permission. It is not for durable data or real secrets.
