# collective-storage-fs

- **Kind:** `implementation`
- **Runtime:** `io`
- **Workspace dependencies:** `collective-object`, `collective-runtime`, `collective-storage`

## Responsibility

Implement `LocalStore` for one account owner. Flush protected objects,
metadata, pins and deletions together in a private
[SQLite WAL](../../docs/adrs/0031-select-sqlite-wal-for-local-storage.md)
database. Verify interrupted writes on an isolated copy and reclaim
unreferenced objects under logical and physical space limits. Export
encrypted backups and verify a fresh store before activating it read-only. Keep
generation keys in an [enrolled KeePassXC vault](./docs/external/linux.md)
on Linux or in the macOS Data Protection Keychain of a
[signed bundle](../../platform/macos/README.md)
([ADR 0026](../../docs/adrs/0026-local-store-protection.md)). The CLI
preview still uses memory.

- [Using the store and protection layer](./docs/external/README.md)
- [Module layout and invariants](./docs/internal/README.md)
