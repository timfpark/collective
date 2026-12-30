# collective-storage-fs

- **Kind:** `implementation`
- **Runtime:** `io`
- **Workspace dependencies:** `collective-object`, `collective-storage`

## Responsibility

Protect account records before they reach a storage engine. Store verified
objects, namespaced metadata and pins in a private
[SQLite WAL](../../docs/adrs/0031-select-sqlite-wal-for-local-storage.md)
database with an authenticated inventory and separate logical and physical
space limits. Keep
generation keys in an [enrolled KeePassXC vault](./docs/external/linux.md)
on Linux or in the macOS Data Protection Keychain of a
[signed bundle](../../platform/macos/README.md)
([ADR 0026](../../docs/adrs/0026-local-store-protection.md)). The SQLite
adapter is internal. It does not change the CLI preview.

- [Using the protection layer](./docs/external/README.md)
- [Module layout and invariants](./docs/internal/README.md)
