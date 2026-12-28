# Account protection internals

- [Linux provider](../../src/secret_service/mod.rs): [Check](../../src/secret_service/login.rs)
  the local socket and owner process (strict `/proc/<pid>/exe` inode check
  when readable, or installed enrolled binary plus readable `/proc/<pid>`
  status/cmdline/cgroup checks when `PR_SET_DUMPABLE=0` returns `EACCES`).
  [Pin](../../src/secret_service/bus.rs) the unique bus owner and recheck
  the enrolled collection without a property cache.
  [Item operations](../../src/secret_service/items.rs) use only that
  collection, negotiate a fresh [encrypted transfer](../../src/secret_service/transfer.rs)
  for initial unlock and post-save persistence verification, and use
  lightweight signal + owner/collection/item lock-state checks during
  active operations without repeating `GetSecret` or prompting. See
  [setup](../external/linux.md).
- [macOS provider](../../src/keychain/mod.rs): [Build](../../build.rs)
  the [Swift bridge](../../../../platform/macos/Bridge.swift) into the
  caller, never a helper process. [SecItem](../../../../platform/macos/Keychain.swift)
  checks the signed group and login and forbids prompts. Each recheck
  reads the exact item and compares freshly derived keys in locked memory.
  Only an explicit not-found status establishes absence.
- [Keys](../../src/keys.rs): Generate selectors, keys and nonces with the
  OS random source. Derive four role keys using libsodium via `alkali`.
  Provider and resident secrets use locked, non-inherited mappings. Check
  the lock on short-lived sodium buffers too. Wipe before unlocking.
  The lease mutex serializes access with close. An error drops both keys
  and provider access. Callers own returned records, not scratch space.
- [Records](../../src/record.rs): Blind the exact framed name with
  HMAC-SHA-256. An encrypted locator hides kind and sealing revision.
  Bind it and the expected location to the XChaCha20-Poly1305 body.
  Verify raw object bytes before sealing and after opening, without parsing.
- [Checkpoints](../../src/protection.rs): Seal a digest of count, tokens,
  lengths and exact sealed bytes in token order. Batch access checks by
  byte and row count when hashing or listing names. Only the authenticated
  view uses locators to find rows reused from older revisions. Sort opened
  names in memory. A whole consistent rollback needs separate evidence.
- [Paths](../../src/private.rs): Check owner, exact modes, link count,
  mounts and access control lists on open descriptors. Reject inherited
  permissions before creating children. Never reopen via a resolved alias.

The [isolated bus](../../src/secret_service/tests.rs),
[Keychain double](../../src/keychain/tests.rs) and [record tests](../../tests/protection.rs)
use in-memory items. On macOS, the [native tests](../../tests/keychain.rs)
also check real query dictionaries without accessing a user's keys.
The [path tests](../../tests/private.rs) use disposable directories. None
replaces [ADR 0026's release evidence](../../../../docs/adrs/0026-local-store-protection.md#evidence-required-before-release).
