# collective-storage-trial

- **Kind:** `binary`
- **Runtime:** `io`
- **Workspace dependencies:** `collective-runtime`, `collective-storage`,
  `collective-storage-fs`

## Responsibility

This non-shipping harness exercises [ADR 0025's storage trial](../../docs/adrs/0025-local-storage-and-crash-consistency.md#evaluation).
It checks a memory double and compares bundled SQLite, redb and separate
files with SQLite metadata. Each timing run pairs
[protected records](../../docs/adrs/0026-local-store-protection.md)
with a disposable diagnostic control. Separate safety runs interrupt
saves, race two writers and scan protected disk images before cleanup.
Only generated buffers and temporary keys are used. No account storage,
power-loss certification or production backend selection.

- [Commands and evidence](./docs/external/README.md)
- [Modules and invariants](./docs/internal/README.md)
