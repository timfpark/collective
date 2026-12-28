# collective-storage-fs

- **Kind:** `implementation`
- **Runtime:** `io`
- **Workspace dependencies:** `collective-object`, `collective-storage`

## Responsibility

Protect account records before they reach a storage engine. Authenticate
the inventory and open account-private files on Linux and macOS. Keep
generation keys in an [enrolled KeePassXC vault](./docs/external/linux.md)
on Linux or in the macOS Data Protection Keychain of a
[signed bundle](../../platform/macos/README.md)
([ADR 0026](../../docs/adrs/0026-local-store-protection.md)). This is
not a disk `LocalStore` or a change to the CLI preview.

- [Using the protection layer](./docs/external/README.md)
- [Module layout and invariants](./docs/internal/README.md)
