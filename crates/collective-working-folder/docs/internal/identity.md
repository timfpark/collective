# Working-folder identity across mounts

At registration and on reopen, [the catalog](../../src/catalog/records.rs)
needs the physical path, device number, inode (directory number on that
device) and creation time in nanoseconds since the Unix epoch. On reopen
a different device or inode yields `Changed`. If both match, a different
creation time also yields `Changed`. A missing root or a failure to read
creation time yields `Inaccessible`. Neither means outside the folder.
Modification and status-change times are not substitutes.
See [how to reconnect](../external/README.md#reconnect-a-working-folder).

## Compatibility matrix

The [account store mount checks](../../../collective-storage-fs/docs/external/README.md#open-private-paths)
and working-folder checks are separate. The account needs writable local
APFS with ownership enabled or a qualifying Linux ext-family or Btrfs
mount. A working folder can be on another volume. Its filesystem name
alone guarantees neither a stable device number nor a usable birth time.
Linux needs `openat2` for [no-link opens](../../src/handles.rs) and the
kernel and filesystem must expose birth time to Rust's `Metadata::created`.

| Case | macOS/APFS | Linux ext-family (including ext4) | Linux Btrfs | Controlled checks on macOS, not physical remounts |
| --- | --- | --- | --- | --- |
| Ordinary process restart | Observed: a new process reopened both folders, including from a subdirectory | Untested | Untested | Protected memory recovered the same binding and saved edition. |
| Reboot or remount | Untested | Untested | Untested | Changing just the device, inode or birth time by one unit refused access. Restoring the exact identity allowed preparation again. |
| Creation time unavailable | Not observed on this volume | Untested | Untested | Injected `Unsupported` refused both first registration and reopen. |
| Volume absent or replaced | No actual unmount | Untested | Untested | A rename exposed a missing path, then an empty directory, then an identical copy. None could replace the original or authorize removals. |
| One of two roots unresolved | Simulated | Untested | Untested | Both folders blocked. Returning the original restored both without a new binding. |

`Catalog::open` returns no partial catalog. `register` opens it first;
`prepare_save` rechecks every location even on a verified, unchanged
store. Skipping a missing root could allow a conflicting registration.
The failure affects catalog access, not retention of saved editions.

## Reproduce

Observed on macOS 26.7.4 (Darwin 25.6.0, arm64), local journaled APFS
with ownership enabled, Rust 1.100.0. The ordinary restart test also
passed on `aecf5f3`. Record the revision, OS and kernel, filesystem and
mount options for both the checkout and temporary directory. On Btrfs
keep the same subvolume. Don't assume every ext-family inode stores a
birth time.
Use the [disposable storage prerequisites](../../../collective-parity/docs/external/storage-parity.md#reproduce-the-report).
Linux tmpfs and overlayfs exercise account-store refusal, **not** a disk
restart. Run from the repository root:

```sh
git rev-parse HEAD
rustc --version
cargo test --locked -p collective-working-folder
cargo test --locked -p collective-cli --bin collective an_empty_mount_point
cargo test --locked -p collective-parity --test storage_parity process::catalog::
```

The [memory tests](../../src/catalog/tests.rs) change only the observed
identity, comparing all binding, label and pending-tip rows and pins.
The [review test](../../../collective-cli/src/working_folder/tests/review.rs)
checks a saved file before and after the empty mount point. The
[SQLite tests](../../../collective-parity/tests/storage_parity/process/catalog.rs)
use disposable keys and real directory swaps. Only the nested restart
test opens the saved folders in a fresh reader process.

For a physical trial, use an ordinary, persistent test directory on a
disposable volume, not an account or the system temporary directory.
With `TMPDIR` set to a writable temporary directory off that volume, run
this from the test directory twice, then again after a normal reboot or
safe eject and remount at the original physical path. Leave the volume
before ejecting. Keep the before/after results locally; record which
fields changed or were unavailable, not paths or identifiers.

```sh
(
set -eu
probe=$(mktemp -d "$TMPDIR/folder-probe.XXXXXX")
trap 'rm -f "$probe/read"; rmdir "$probe"' EXIT
rustc -o "$probe/read" - <<'RS'
use std::{fs::File, os::unix::fs::MetadataExt, time::UNIX_EPOCH};
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let m = File::open(".")?.metadata()?;
    println!("device={} inode={}", m.dev(), m.ino());
    let birth = m.created()?.duration_since(UNIX_EPOCH)?;
    println!("birth_ns={}", birth.as_nanos());
    Ok(())
}
RS
"$probe/read"
)
```

This measures OS metadata only. Rerunning the test suite creates fresh
fixtures; it cannot prove catalog recovery across a reboot.

## Proposed rebinding policy, not implemented

Limit recovery to a changed device number on the **same directory on
the original volume at the registered path**. This is not permission to
move a history to a copy. Follow [ADR 0023](../../../../docs/adrs/0023-working-folders-and-local-editions.md#which-folder-and-which-changes)
and [ADR 0025](../../../../docs/adrs/0025-local-storage-and-crash-consistency.md#one-save-one-durable-outcome).

1. Under exclusive account ownership, authenticate the original binding
   and retained history. Require independent evidence recorded **before**
   disconnection in protected account storage: a stable volume identity
   and a persistent directory identifier with a reuse-resistant generation.
   Verify both against the opened directory, plus inode and birth time.
   Today's binding lacks that extra evidence. Refuse absent evidence,
   ambiguous clones, changed or unavailable birth time and replacements.
   Path, matching contents, a marker file or consent alone prove nothing.
2. Reopen without following links. Check every other registration and
   the account directory. Reject aliases, equality and nesting in either
   direction, even below exclusions. If another root cannot be checked,
   refuse, including when several roots changed on the same volume.
   Never drop an offline binding to unblock unrelated work.
3. Show the old and proposed locations and identities, what changed,
   fixed exclusions and last saved edition. Require explicit local owner
   confirmation of that one change, default no. Under the write gate
   recheck the handles, evidence, overlaps and reviewed account state.
   Stop on cancellation, a race, damage or an uncertain save.
4. Flush only the protected location update and its recovery record
   together. Preserve the folder key, exclusions, saved base, labels,
   receipts, pins and pending tip. Invalidate previous reviews without
   inventing a save. After interruption verify the old or complete new
   binding before allowing writes; never replay on uncertainty. Do not
   change working files, infer deletions or grant sharing permission.
