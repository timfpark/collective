# `collective-fs`

- **Kind:** `contract`
- **Runtime:** `deterministic`
- **Workspace dependencies:** [`collective-object`](../collective-object/README.md);
  optional [`collective-runtime`](../collective-runtime/README.md)

This is the application layer for the command line and simulator to share.
It checks [versioned entities](../../docs/adrs/0016-application-entity-schemas.md)
and their required children without teaching storage hosts about schemas.
It encodes and verifies [draft files and data](../../spec/formats/draft-file-v0.md)
and [bounded draft directories](../../spec/formats/draft-directory-v0.md).
The [reader](./src/draft/reader.rs) resolves relative paths from one
directory, lists names without opening children and reads whole files or
byte ranges using caller-supplied object bytes. The writer builds
reproducible public snapshots in memory. Neither performs operating system I/O.
The preview and the [membership trial](./docs/external/README.md#temporary-snapshot-membership)
share one public link grammar. Only the trial borrows readers on demand
from a byte-budgeted catalog of temporary names.
The simulator can also opt into
[alternate inline cutoffs](./docs/external/README.md#experimental-inline-cutoffs),
[bounded file indexes](./docs/external/README.md#experimental-file-indexes)
and [directory layout comparisons](./docs/external/README.md#directory-experiments)
without changing the preview's reader, writer or file format.

The [adaptive public filesystem v1 implementation](./docs/external/README.md#offline-public-filesystem-v1)
builds, edits and verifies durable public trees. Working-folder review
uses it separately from the draft preview. Only offline tests enable
the synthetic upgrade reader.

- [Public interface](./docs/external/README.md)
- [Internal modules and tests](./docs/internal/README.md)
