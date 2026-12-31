# `collective-object`

- **Kind:** `contract`
- **Runtime:** `no_std`
- **Workspace dependencies:** None

`collective-object` encodes and verifies [public objects](../../spec/formats/public-object-v1.md),
[commits and history indexes](../../spec/formats/public-history-v1.md)
under `FormatPolicy::DurableOnly`. This freezes the core formats, not
a filesystem layout or a save command. `AllowDraft` keeps the simulation
and preview separate. Access envelopes, policies, signed heads, shard
manifests and recovery codecs remain drafts in the library. Only tests
use the [public collection candidate](../../spec/formats/candidate-public-collection-v1.md).
The library uses `core`
and `alloc` without I/O or an async runtime.

[Blind hosts](../../docs/adrs/0003-storage-objects-and-application-entities.md)
verify the exact stored bytes against a content identifier (`Cid`) before
parsing visible links. Host, storage, and transport interfaces use bare CIDs
and treat payloads as opaque. `ObjectRef`, `ObjectKey`, and application
schemas stay out of those interfaces.

- [Public interface and format specifications](./docs/external/README.md)
- [Internal modules, invariants, and tests](./docs/internal/README.md)
