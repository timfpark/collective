# `collective-fs`

- **Kind:** `contract`
- **Runtime:** `deterministic`
- **Workspace dependencies:** [`collective-object`](../collective-object/README.md)

This is the application layer for the command line and simulator to share.
It checks [versioned entities](../../docs/adrs/0016-application-entity-schemas.md)
and their required children without teaching storage hosts about schemas.
It encodes and verifies [bounded draft directories](../../spec/formats/draft-directory-v0.md)
and looks up one exact name without opening children. It does not yet
decode files or walk paths, and performs no operating system I/O.

- [Public interface](./docs/external/README.md)
- [Internal modules and tests](./docs/internal/README.md)
