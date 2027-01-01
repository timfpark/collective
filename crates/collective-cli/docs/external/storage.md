# Prepare protected storage

Storage is optional for the [public preview](./README.md). These two
commands work locally. Neither registers a folder, saves files, imports
drafts, makes a backup, donates space or grants permission to share.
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

| Option on `storage init` | Value |
| --- | --- |
| `--keepassxc-bin` | Absolute path of the installed `keepassxc` executable. |
| `--secret-collection-path` | Direct object path under `/org/freedesktop/secrets/collection/`, not an alias. |
| `--secret-collection-label` | Exact unlocked vault label. |
| `--session-bus` | Local address, default `unix:path=/run/user/<euid>/bus` for the effective user ID. |

Never give Collective a password, key or vault filename. Choose **Allow**,
not **Allow Once**, in KeePassXC. After it adds the item, save the vault,
close it and reopen it **from disk** before confirming in the calling
terminal. Cancelling here can leave a key without a store.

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

## Owners and recovery

`collective status` shows owners without using the key service. A storage
command uses the running foreground host or opens and closes the store
itself. The host keeps one verified store until access fails or it stops.
`collective stop` releases access, not saved work. On Linux an owner
without a terminal, or a check with `--non-interactive`, needs an already
unlocked and authorized service.

Status reports go to standard output. Success exits `0`, refusal or failure
`1`, invalid options `2`, interruption `130`. On `Busy` or `UNKNOWN`, check
the owning terminal. Do not break locks. On access loss, unlock in the
owning login. After an interruption or `Outcome unknown.`, keep every
part and run `storage status` with the same paths before retrying.
For missing or mismatched parts or `CorruptLocalData`, preserve both
the store and key. Recover the original pair or a verified independent
backup. Never delete a key to start over. See
[recovery guidance](../../../../docs/adrs/0041-protected-storage-setup.md#when-is-it-safe-to-proceed).
