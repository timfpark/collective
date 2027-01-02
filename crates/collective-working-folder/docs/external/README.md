# Using working folders

Capture `Directory::current()` in the caller. Keep it open while an
attached owner reopens and compares both parts of `Directory::location()`
(physical path and device/inode pair). Use `Registry::resolve`
to find the enclosing folder. Only `Ok(None)` means outside. Always
review from the registered root, not the caller's subdirectory.
Pass the checked root handle and entry filter to the
[CLI review](../../../collective-cli/docs/internal/README.md#reviewing-the-whole-folder).

## Open or register

For [`collective create`](../../../collective-cli/docs/external/storage.md#register-this-folder),
check syntax with `validate_exclusions` before setup. After verifying
storage, take the catalog's `into_registry()` view and `bind` the proposed
folder **in memory** for review. This does not persist a registration.

Use the [catalog](../../src/catalog.rs) with the same trusted account
directory and [protected store](../../../collective-storage-fs/docs/external/README.md#use-the-account-store).
The store holds the exclusive process lock. Use the owner's write gate
as well. `Catalog::register` needs a clean batch and an OS-seeded random
stream. It flushes one binding. `Catalog::open` never registers or repairs
anything. Do not use a session directory or a marker in the working tree.
For [offline restore](../../../collective-cli/docs/external/storage.md#back-up-and-restore-offline),
`catalog::BindingRecord` can report one authenticated location and last
recorded edition even when another root is missing. A matching location
alone never authorizes a save or rebind.

## Reconnect a working folder

**One unavailable folder blocks the whole account's catalog**, including
opening another folder, preparing a save or registering a new one. The
catalog checks all the locations before deciding which folder you are in.
An empty mount point is not evidence that you deleted your files.

1. Stop on `Changed` or `Inaccessible`. Keep the working files, protected
   account store and its key. Don't create a directory at the missing
   path, copy files over it, substitute a link or edit the registration.
2. Check the volume and mount point in Disk Utility on macOS or with
   `findmnt --target` on Linux. Reconnect and unlock the **original**
   volume at the same location. Check that the original directory is
   back at its exact path and you can read and enter it.
3. Open the catalog again. Check the reported root, exclusions and last
   saved edition before a fresh review. If another root is unavailable,
   reconnect it too. Never resume a failed review as a list of removals.

Even the right disk may get a different device number. If the identity
still differs or the filesystem can't report directory creation time,
try the original mount configuration and filesystem driver. If that
fails, preserve the files and account for recovery. There is no override.
For a **new** folder, choose a local volume that reports stable identity
before registering. A copy cannot recover an existing history. See the
[compatibility matrix and proposed recovery policy](../internal/identity.md).
`create` cannot rebind a missing folder. The preview's readers and
shares never open this catalog.

## Prepare one save

1. Use `Catalog::history` for the captured caller. `History::edition`
   maps a number to one commit. A gap returns `UnavailableLocally`;
   a missing retained record is `CorruptLocalData`.
2. Use `History::propose` with a fresh operation ID, the reviewed number
   and the [public v1 commit](../../../collective-object/docs/external/history.md#commits).
   At confirmation recheck the reviewed files. Under the write gate call
   `Catalog::prepare_save` before staging anything. A changed base requires
   a new review. Keep the original request: the same owner can reuse its
   graph check after reauthenticating an unchanged inventory. Otherwise
   preparation walks the retained graphs again.
3. The [save coordinator](../../../collective-cli/docs/internal/README.md#saving-and-recovering)
   must check space, stage the verified graph,
   commit, returned pin and all metadata puts, then flush once. Hold
   the gate through success or isolation of the failed batch. On a lost
   reply recover the store and call `Catalog::open` for a full check
   before using `History::outcome` for the exact request. After restart
   match the operation, folder, expected revision, base and proposed
   commit against the authenticated receipts. Never replay automatically.

This is not a save command or a filesystem encoder. No catalog operation
opens a listener, joins a collection or grants permission to share.
