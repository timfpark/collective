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

## One directory

Build a [directory](../../src/draft/directory.rs) with `Directory::new`
and pass it to `encode_entity`. The writer accepts any enumeration order,
not duplicate or case-colliding names. `Directory::decode` checks the
entire stored directory before `entries` or `lookup` can expose a result.
Neither operation needs the children.

Use `validate_name` for a single component, not a path. `lookup` matches
case exactly. Only `Ok(None)` means the name is absent. A hit gives the
declared kind and child reference, not a guarantee that the child is
available or has that kind.

The [draft format](../../../../spec/formats/draft-entity-v0.md) requires
explicit draft permission. It is not for durable data or real secrets.
