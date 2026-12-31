# Using working folders

Capture `Directory::current()` in the caller. Use `Registry::resolve`
to find the enclosing folder. Only `Ok(None)` means outside. Always
review from the registered root, not the caller's subdirectory.
Pass the checked root handle and entry filter to the
[CLI review](../../../collective-cli/docs/internal/README.md#reviewing-the-whole-folder).

## Open or register

Use the [catalog](../../src/catalog.rs) with the same trusted account
directory and [protected store](../../../collective-storage-fs/docs/external/README.md#use-the-account-store).
The store holds the exclusive process lock. Use the owner's write gate
as well. `Catalog::register` needs a clean batch and an OS-seeded random
stream. It flushes one binding. `Catalog::open` never registers or repairs
anything. Do not use a session directory or a marker in the working tree.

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
3. The save coordinator must reserve space, stage the verified graph,
   commit, returned pin and all metadata puts, then flush once. Hold
   the gate through success or isolation of the failed batch. On a lost
   reply recover the store and call `Catalog::open` for a full check
   before using `History::outcome` for the exact request. Never replay
   it automatically.

This is not a save command or a filesystem encoder. No catalog operation
opens a listener, joins a collection or grants permission to share.
