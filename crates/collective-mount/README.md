# `collective-mount`

- **Kind:** `implementation`
- **Runtime:** `isolated`
- **Workspace dependencies:** [`collective-fs`](../collective-fs/README.md)
  and [`collective-object`](../collective-object/README.md)

An opt-in [Linux FUSE trial](../../docs/adrs/0042-read-only-snapshot-mounts.md#native-prototype)
for fixed synthetic public snapshots. It translates filesystem operations
to verified reads, never to paths on the host. It is not in the preview.
The [paired benchmark](../collective-sim-cli/docs/external/mount-benchmark.md)
uses the same bounded source and cache with and without the adapter.

- [Trial guide and native verification](./docs/external/README.md)
- [Implementation and driver-free tests](./docs/internal/README.md)
