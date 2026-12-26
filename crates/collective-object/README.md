# `collective-object`

- **Kind:** `contract`
- **Runtime:** `no_std`
- **Workspace dependencies:** None

`collective-object` defines how to encode and verify stored objects, access
envelopes, commit history, collection policies and signed heads, and shard
manifests. It also provides an opt-in draft shard recovery codec. It uses
`core` and `alloc` without I/O or an async runtime.

[Blind hosts](../../docs/adrs/0003-storage-objects-and-application-entities.md)
verify the exact stored bytes against a content identifier (`Cid`) before
parsing visible links. Host, storage, and transport interfaces use bare CIDs
and treat payloads as opaque. `ObjectRef`, `ObjectKey`, and application
schemas stay out of those interfaces.

- [Public interface and format specifications](./docs/external/README.md)
- [Internal modules, invariants, and tests](./docs/internal/README.md)
