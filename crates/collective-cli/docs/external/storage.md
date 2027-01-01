# Prepare protected storage

Storage is optional for the [public preview](./README.md). The commands
work locally. Neither `status` nor `init` registers a folder, saves files,
imports drafts, makes a backup, donates space or grants permission to share.
**Losing the key loses work without an independent backup.**

For a [controlled installation](../../../../docs/prototype-packages.md),
stop before upgrading. Keep the same login, key service, store and
enrollment. After upgrading or reinstalling, check `storage status`;
never run setup to repair a failed reopen.

```sh
collective storage status
collective storage init
collective storage status --non-interactive
```

`storage status` reports `Account store: not initialized.` only for a
known unused location. Otherwise it checks key access and verifies the
protected inventory. It never creates account directories, settings or
keys. Opening can require disk space and writes for protected crash
recovery. A successful check does not guarantee future access.

`storage init` shows the owner, paths, limits and key requirements on
standard error. Check them before typing `y`. Return, end of input or
`no` declines. Piped input, redirected prompts, `--non-interactive` and
`--yes` cannot approve setup. Success prints a receipt on standard error.
An existing verified store needs no setup. Running `init` again cannot
replace a key, change settings or resize it.

## Prepare the key service first

**macOS:** Use the executable inside the [signed app bundle](../../../../platform/macos/README.md)
in your unlocked login. The Data Protection Keychain must allow access
without prompting. A bare Cargo build can still run the preview.

**Linux:** [Prepare a dedicated KeePassXC vault](../../../collective-storage-fs/docs/external/linux.md)
in the owning desktop session. Keep it local, encrypted and unsynchronized.
Use a non-sensitive label. Setup asks for missing values. You can supply:

| Option on `storage init` or `storage restore` | Value |
| --- | --- |
| `--keepassxc-bin` | Absolute path of the installed `keepassxc` executable. |
| `--secret-collection-path` | Direct object path under `/org/freedesktop/secrets/collection/`, not an alias. |
| `--secret-collection-label` | Exact unlocked vault label. |
| `--session-bus` | Local address, default `unix:path=/run/user/<euid>/bus` for the effective user ID. |

Never give Collective a login password, storage key or vault filename.
Choose **Allow**, not **Allow Once**, in KeePassXC. After it adds the
item, save the vault, close it and reopen it **from disk** before
confirming in the calling terminal. Cancelling here can leave a key
without a store.

## Paths and space

Defaults use the effective user's system home, not shell settings:

- Linux: `.local/share/collective`, with the four settings above in
  `.config/collective/linux-enrollment`.
- macOS: `Library/Application Support/Collective`.

`--store-dir <absolute-directory>` selects the account directory, **not**
its `store/` child. Linux also accepts `--enrollment-file <absolute-file>`.
Repeat overrides on each storage command. Use dedicated private directories
(`0700`) and files (`0600`) without links or access control lists on the
local account volume (APFS with ownership, ext4 or Btrfs). Keep settings
outside the account directory and both outside folders you share.
Changing a directory does not isolate keys. For isolated Linux use,
specify both overrides and a separate vault.

On `init`, `--logical-limit` defaults to `1GiB` for data and records.
`--disk-limit` defaults to `6GiB` including recovery. Use positive whole
bytes or integers followed by `MiB` or `GiB`. Disk must cover both the
logical limit and a `4MiB` minimum. With only a logical limit, disk is
six times that limit or `4MiB`, whichever is larger. These are ceilings,
not preallocation.

## Back up and restore offline

Stop `collective host` first. These commands need exclusive ownership,
never contact peers and never save preview sessions or sharing consent.
They are the spellings of `backup` and `restore` in the
[M2 exercise](../../../../docs/adrs/0032-collective-0-1-acceptance.md#m2-my-protected-collection).
They protect **account storage**, not unsaved working files, signing
authority or separate content keys.

Use a separate offline vault that can start a command with a private
anonymous pipe open for reading. For **each new backup**, have the vault
generate and retain a new random 256-bit key. It must send exactly 32
raw bytes, then close the pipe. For restore send that same key. The
number after `--key-fd` is the inherited descriptor, **not the key**.
Use a descriptor above 2, distinct from standard input, output and error.
No terminal, socket, named pipe, file, hex, newline or all-zero value.
Never use arguments, environment variables or a file next to the archive
to supply a secret. Collective cannot check how the vault generated or
kept the key. Losing either part prevents recovery.

For example, with the vault supplying descriptor 3 on each invocation:

```sh
collective storage backup /media/offline/private/copy-1 --key-fd 3
collective storage restore /media/offline/private/copy-1 --key-fd 3 \
  --store-dir /home/sam/restore-test
collective storage status --store-dir /home/sam/restore-test
```

1. **Export.** Choose a new filename in an existing private `0700`
   directory outside working folders and the store. Use a neutral name.
   The archive is a single-link `0600` file. A separately mounted local
   volume, including removable media, must enforce the same ownership,
   permissions, link, access-list and sync checks as the store. No network
   volume, automatic copy or overwrite. Only backup accepts
   `--non-interactive` among these three operations. The provider must
   already allow access. A flushed archive is **not proof of recovery**.
2. **Test a restore.** Compare the snapshot identifier with the export
   receipt. Choose a new, empty account directory on the login volume.
   Check both space limits before answering `y` in a terminal. Each
   unspecified limit comes from the archive, not the setup defaults.
   `--logical-limit` and `--disk-limit` must cover the inventory and
   recovery. A new local key is provisioned without replacing another.
   On Linux use the enrollment options above and confirm the vault save,
   close and reopen again. A test in the same login is not a fresh-device
   trial. Wrong keys, incomplete archives and damaged records cannot
   select a partial store. Preserve interrupted files and provider items;
   never retry into a nonempty directory.
3. **Check before writing.** Restore reopens the new store, reports
   each folder, edition history and policy/head rollback limits, and
   leaves it **read-only**, even after restart. Files are never copied
   back or rebound. A missing or changed folder does not prevent reading
   the store. [Reconnect the original folder](../../../collective-working-folder/docs/external/README.md#reconnect-a-working-folder)
   before trying to enable writes.

```sh
collective storage reconcile --store-dir /home/sam/restore-test
```

Reconciliation compares the restored data with the independently opened
current original. The original defaults to the normal account path; use
`--known-store-dir <absolute-directory>` if it was elsewhere. Use the
same Linux enrollment for both. This version requires the exact original
generation, revision and inventory. A newer save, conflicting evidence,
unverified history or missing proof stops the operation. If the original
key or machine is lost, the restored data remains available read-only;
the backup cannot prove its own freshness. There is no force option or
peer lookup. Only after the checks pass, confirm in the terminal to allow
writes. Both restore and reconciliation default to **no**.

## Owners and recovery

`collective status` shows owners without using the key service. Setup
and status use the running foreground host or open and close the store
themselves. The host keeps one verified store until access fails or it stops.
`collective stop` releases access, not saved work. On Linux an owner
without a terminal, or a check with `--non-interactive`, needs an already
unlocked and authorized service.

Status reports go to standard output. Reviews, receipts and diagnostics
go to standard error. Success exits `0`, refusal or failure
`1`, invalid options `2`, interruption `130`. On `Busy` or `UNKNOWN`, check
the owning terminal. Do not break locks. On access loss, unlock in the
owning login. After an interruption or `Outcome unknown.`, keep every
part and run `storage status` with the same paths before retrying.
For missing or mismatched parts or `CorruptLocalData`, preserve both
the store and key. Recover the original pair or a verified independent
backup. Never delete a key to start over. See
[recovery guidance](../../../../docs/adrs/0041-protected-storage-setup.md#when-is-it-safe-to-proceed).
