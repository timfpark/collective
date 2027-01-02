# Protecting an account store

The [public API](../../src/lib.rs) implements
[`LocalStore`](../../../collective-storage/src/contract.rs) and the
[storage protection contract](../../../collective-storage/src/protection/mod.rs).
It does not save a working folder, certify a complete edition or start
a share. The [storage commands](../../../collective-cli/docs/external/storage.md)
use it separately from the in-memory preview.

The non-default `parity-harness` feature is only for the
[non-shipping storage checks](../../../collective-parity/docs/external/storage-parity.md).
It provides disposable key custody and deliberate interruptions. Never
enable it in an application or use it on an account store.

## Use the account store

- Give [FsLocalStore](../../src/objects/adapter.rs) a trusted
  [private directory](#open-private-paths) and the platform provider below.
  Use `create_confirmed` only for an explicitly approved new account.
  Set [Limits](../../src/objects/capacity.rs) for logical bytes and peak disk
  allocation, including recovery space. `open` never initializes a store.
- Use one owner on a blocking I/O thread. `Busy` on open means another
  process holds the account lock. Share the handle and hold the host's
  write gate across a batch. Changes are live until `flush` makes them
  durable together. Dropping the owner does not flush.
- On a clean handle `preflight_puts` checks a whole batch of distinct
  object, pin and metadata records without staging them. It charges net
  logical growth and probes peak disk space, including recovery. Keep
  the gate through the actual puts and flush. Later I/O can still fail.
- Use `FsLocalStore::lock` to acquire a `LockedAccount` before provider
  lookup. `has_store` distinguishes an empty directory from an existing
  store or abandoned files. Consume the lock with `open` or
  `create_confirmed`. `cancel_on` binds cancellation to this owner only.
- On `OutcomeUnknown`, stop. Reopen and check the recovered `checkpoint`
  and records before retrying. An interrupted flush can have committed even
  if its reply was lost. If verification fails, preserve the store and key.
  `LocalStore::verified_generation` checks every sealed row on a clean
  handle. Unlike `checkpoint`, its identity never survives a reopen.
- Bind a [RetentionSource](../../src/objects/gc.rs) for tips, history,
  placements and active readers. Without it, opaque metadata blocks
  reclamation. Flush releases before deleting objects or calling
  `collect_garbage`. The latter requires a clean batch and flushes its
  removals before reporting usage. Missing children block collection.

## Back up or restore

Use the [standalone storage commands](../../../collective-cli/docs/external/storage.md#back-up-and-restore-offline).
With the host stopped, bind an `ArchiveLocation` to an existing private
directory. A `BackupPipe` accepts only a private inherited read pipe.
Supply a fresh independent key per export. `FsLocalStore::backup` needs
a clean store and never overwrites a file. Test a restore separately.

`VerifiedBackup::open` authenticates the whole stream before provisioning.
Check the destination against application bindings without acting on
individual records. On confirmation, give `LockedAccount::restore_confirmed`
the reviewed limits and archive. A fresh key and generation can coexist
with the original. Missing folders do not prevent verified reads.
`pending_restore` survives restart. `reconcile` needs both exclusive
owners, matching independent evidence and the caller's fresh application
checks. Ordinary metadata, flush and garbage collection cannot clear it.

## Rotate or retire

- See the [terminal review](../../../collective-cli/docs/external/storage.md#change-the-storage-key).
  Bind consent to `FsLocalStore::review_target`, rechecked under the
  account lock. Use an interactive provider. Keep the host write gate
  through the whole operation, including each vault confirmation.
- `rotate_confirmed` flushes the batch, reserves peak space and builds
  a separately protected generation. Existing v1 stores need no conversion
  to open. Only explicit rotation introduces the v2 generation selector.
- Reopen on failure. `pending_rotation` reports whether the original or
  replacement is active. Normal use never deletes the spare. With fresh
  consent `rotate_confirmed` finishes that cleanup **instead of** starting
  another rotation. Check the returned `Rotation` before reporting success.
- `retire_confirmed` consumes the handle after separate loss confirmation.
  Check `LockedAccount::retirement_pending` before `has_store`. A partial
  retirement blocks normal use. Only `finish_retirement_confirmed` with
  renewed consent can finish it. Neither drop nor shutdown retires a store.

## Open one generation

- On Linux, [LinuxSecretService](../../src/secret_service/mod.rs) requires
  an [enrolled KeePassXC vault](./linux.md). On macOS, use
  [MacKeychain](../../src/keychain/mod.rs) in a
  [signed bundle](../../../../platform/macos/README.md).
- `FsLocalStore` takes the lock before checking for an orphan or unlocking.
  It verifies the persisted key against the empty database before
  publishing a new header. Never infer absence from an unlock failure.
- Under exclusive ownership, supply [SodiumProtection](../../src/keys.rs)
  with callbacks for the provider item and the original access lease.
  `provision` is for confirmed creation or rotation only. Only explicit
  restore uses `provision_restore` alongside unrelated items. `unlock` reads
  exactly one existing item. Neither authenticates the store by itself.
- Opening disables process core dumps. Finish credential changes first.
  No fork-only workers or child callbacks before exec. Require disabled
  or encrypted swap and sleep images. On access loss or cancellation,
  stop work and `close` the capability. A failed check requires a new unlock.

## Use daily signing keys

Only the [publisher workflow](../../../collective-cli/docs/internal/README.md#publisher-identity)
uses [daily keys](../../src/signing.rs). Use `FsLocalStore::signing` under
the account lock on a clean batch. Generate separate publisher and
governance proposals. After confirmation, protect their random lookup
names in account metadata before inserting the items. Never replace an
item on an uncertain result. Reopen for each use and check both role and
verification key. Only the external governor's **public** key belongs
online. Storage access does not confer policy or release authority.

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

Use [PrivateLocation](../../src/private/location.rs) to inspect the login
volume without creating directories. `existing` checks for an anchored
directory. Only confirmed setup calls `prepare`. For an already trusted
private tree, `inspect_descendant` confines the walk to that tree.
