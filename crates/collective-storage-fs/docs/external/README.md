# Protecting an account store

The [public API](../../src/lib.rs) implements the
[storage protection contract](../../../collective-storage/src/protection/mod.rs).
The [internal SQLite adapter](../internal/README.md#account-store) can
reopen a cleanly closed inventory of objects, metadata and pins under two
space limits. It is not a public `LocalStore` and does not yet recover
interrupted writes or certify a saved edition.

## Open one generation

- On Linux, [LinuxSecretService](../../src/secret_service/mod.rs) requires
  an [enrolled KeePassXC vault](./linux.md). On macOS, use
  [MacKeychain](../../src/keychain/mod.rs) in a
  [signed bundle](../../../../platform/macos/README.md).
- With either `StoreKeyProvider`, check for an orphan before confirmed
  first use. After flushing a new generation, `unlock` it again and verify
  its checkpoint before switching. Retire the obsolete item only after
  reopening the durable selection. Neither provider is wired into the CLI.
- Under exclusive ownership, supply [SodiumProtection](../../src/keys.rs)
  with callbacks for the provider item and the original access lease.
  `provision` is for confirmed creation or rotation only. `unlock` reads
  exactly one existing item. Neither authenticates the store by itself.
- Opening disables process core dumps. Finish credential changes first.
  No fork-only workers or child callbacks before exec. Require disabled
  or encrypted swap and sleep images. On access loss or cancellation,
  stop work and `close` the capability. A failed check requires a new unlock.

## Check a snapshot

- [Verify the inventory](../../src/protection.rs) against the expected
  committed identity, revision and proof before any lookup. Reject duplicate
  tokens when loading rows. `get` checks the original name and object CID;
  `keys` returns canonical logical order. A missing row in the committed
  inventory is corruption, not a cache miss. Object records require
  [durable CIDs](../../../../spec/formats/public-object-v1.md); the
  default draft verifier is not a fallback.
- Use `insert_new` for new staging rows. Seal a checkpoint over the complete
  intended inventory, not over unverified data found during recovery.
  The engine owns the atomic switch, freshness evidence and flush barrier.
  Never persist draft objects. See [ADR 0025](../../../../docs/adrs/0025-local-storage-and-crash-consistency.md).

## Open private paths

Bind [PrivateDirectory](../../src/private.rs) to an independently trusted
open directory on the expected volume. Use one generic name or opaque
selector at a time, including for staging and backups. Recheck retained
handles before reuse. Only writable local APFS with ownership enabled
or Linux ext-family and Btrfs mounts with the required checks qualify.
Unknown and virtual filesystems are not evidence of safe storage.
