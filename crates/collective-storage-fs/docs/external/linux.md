# Keep a Linux storage key in KeePassXC

[LinuxSecretService](../../src/secret_service/mod.rs) keeps one key per
store generation. It uses a pure Rust client for the FreeDesktop Secret
Service protocol used by `libsecret`, not the C library. This lets the
adapter check the service owner and require encrypted transfer without a
plaintext fallback. [CLI storage setup](../../../collective-cli/docs/external/storage.md)
records the four non-secret settings outside the account store after
confirmation. The public preview still runs in memory.

## Enroll one local vault

1. In the owning user's desktop session, start a trusted installation of
   [KeePassXC](https://keepassxc.org/docs/). Create a dedicated encrypted
   database with a strong password and a unique, non-sensitive database
   name. Save it locally outside any synchronized folder. Keep the
   password in KeePassXC's unlock dialog, never in Collective.
2. Under **Tools > Settings > Secret Service Integration**, enable the
   service. Only one provider can own it. Under **Database > Database
   Settings > Secret Service Integration**, expose a dedicated group.
   Save, close and reopen the database. Other applications in this login
   session may see lookup attributes. Do not expose unrelated entries.
3. Supply [LinuxEnrollment](../../src/secret_service/login.rs) in memory
   from trusted setup, not a store header. Pin the canonical installed
   executable, the direct collection object path under
   `/org/freedesktop/secrets/collection/` and the exact unlocked database
   label. Use one explicit session bus address such as
   `unix:path=/run/user/1000/bus` for user 1000. Never supply a database
   file path, password or key. No alias, provider search or auto-start.

Native, Nix and Snap installs require an installed canonical executable
named `keepassxc`. When `/proc/<pid>/exe` is readable (such as Snap
builds), the adapter checks the running binary's canonical path and inode
directly and rejects deleted binaries. Native and Nix KeePassXC release
builds set `PR_SET_DUMPABLE=0`, making `/proc/<pid>/exe` unreadable
(`EACCES`) even to same-UID processes; in that case the adapter verifies
the installed enrolled executable on disk together with the owner's
readable `/proc/<pid>` metadata (`Name`, all four `Uid` fields matching
the owning account, same PID namespace via `NSpid`, `cmdline` `argv[0]`
and cgroup). Flatpak, AppImage, deleted executables, cross-UID or setuid
owners and sessions where `/proc` owner metadata cannot be verified are
unsupported. The socket must belong to the user inside a user-owned
`0700` directory. The socket itself may be `0666`.

## Confirm changes and reopen

- Hold the account lock. Use `interactive` for explicit creation, rotation
  or retirement. When KeePassXC prompts to authorize access to the item,
  choose **Allow** (remember for the session), not **Allow Once**:
  KeePassXC consumes a one-shot grant during `GetSecret`, so the
  immediate post-read lock check sees the item locked again and fails the
  lease. The confirmation callback must require **save, close and reopen
  from disk** after each change, including a retried deletion. Cancel if
  unsure. Secret Service cannot prove a disk save. The adapter checks the
  result over a new connection, not the session that made the change.
  [Rotation](../../../collective-cli/docs/external/storage.md#change-the-storage-key)
  asks once for the new item and separately for deletion of the obsolete
  item. Retiring a store with unfinished cleanup can require two deletion
  confirmations. Keep the enrollment and the vault itself. The same
  confirmation applies separately to each
  [daily signing item](./README.md#use-daily-signing-keys) in the same
  vault. Closing it ends the storage lease. Keep the account lock until
  the owner reopens and verifies the same generation.
- `unattended` only reads previously provisioned items. KeePassXC stores
  per-client item authorizations only in memory per D-Bus connection
  unique name and discards them on disconnect, so a fresh `unattended`
  process cannot inherit an earlier interactive grant. Unattended access
  succeeds without prompting only when the login session and vault are
  already unlocked **and** KeePassXC's **Confirm access to item** setting
  (under **Tools > Settings > Secret Service Integration**) is disabled.
  A required prompt or cold boot without unlock stops the operation.
  There is no boot helper. Neither mode asks for login credentials.

## Recover access

Format a protection failure with `LinuxCustodyError` instead of logging
provider diagnostics. On lock, cancellation, denial or service loss,
stop work and unlock or restore access in the owning account. Obtain a
fresh lease. If the owner changed, reconnect and verify enrollment again.

If the item or store is missing, or verification fails, check the account,
machine and volume. Preserve both sides, including interrupted creations.
Never replace a key to retry. Recover the original pair or restore a
verified independent backup. A disk copy alone lacks the key. Keep both
generations on an uncertain switch until [recovery](../../../../docs/adrs/0026-local-store-protection.md#losing-a-machine-or-changing-a-key)
verifies which one is current.
