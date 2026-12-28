# Keep a Linux storage key in KeePassXC

[LinuxSecretService](../../src/secret_service/mod.rs) keeps one key per
store generation. It uses a pure Rust client for the FreeDesktop Secret
Service protocol used by `libsecret`, not the C library. This lets the
adapter check the service owner and require encrypted transfer without a
plaintext fallback. The [CLI preview](../../../collective-cli/README.md)
still runs in memory. It does not enroll a vault or save a store.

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

Native, Nix and Snap installs require a visible canonical executable
named `keepassxc`. Flatpak, AppImage, deleted executables and sessions
where the owner cannot be verified through `/proc` are unsupported.
The socket must belong to the user inside a user-owned `0700` directory.
The socket itself may be `0666`.

## Confirm changes and reopen

- Hold the account lock. Use `interactive` for explicit creation, rotation
  or retirement. Grant access to the specific item in KeePassXC. The
  confirmation callback must require **save, close and reopen from disk**
  after each change, including a retried deletion. Cancel if unsure.
  Secret Service cannot prove a disk save. The adapter checks the result
  over a new connection, not the session that made the change.
- `unattended` only reads previously provisioned items. The login session,
  unlocked vault and authorization for repeated reads must already exist.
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
