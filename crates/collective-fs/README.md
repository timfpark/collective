# `collective-fs`

- **Kind:** `contract`
- **Runtime:** `deterministic`
- **Workspace dependencies:** [`collective-object`](../collective-object/README.md)

This is the application layer for the command line and simulator to share.
It checks [versioned entities](../../docs/adrs/0016-application-entity-schemas.md)
and their required children without teaching storage hosts about schemas.
It does not define file or directory layouts yet, perform operating system
I/O, or store objects on disk.

- [Public interface](./docs/external/README.md)
- [Internal modules and tests](./docs/internal/README.md)
