---
title: Preparing protected storage for the first save
description: How to prepare one account, check it offline and keep a failed unlock from becoming a new store.
author: Collective contributors
ms.date: 2026-12-31
ms.topic: reference
keywords:
  - adr
  - cli
  - storage
  - first use
  - recovery
estimated_reading_time: 12
subsystems:
  - CLI
  - Storage
  - Docs
---

## Decision summary

**Offer setup at the first `collective create`.** Show where local
copies will go, the space limits, who keeps the key and what losing it
means. Ask before preparing storage for this computer's login account.
Then ask separately before registering the folder. Both default to no.
Only `commit` saves an edition.

**Use `collective storage init` for the same setup without a folder.**
Require a person at a terminal. `collective storage status` checks
access without initializing. Open on demand in the foreground host or,
if none is running, in the command itself. Never replace a missing key
or treat an open failure as first use.

**Scope.** [#606](https://github.com/timfpark/collective/issues/606)
decides the command-line interface (CLI) for
[M1](./0032-collective-0-1-acceptance.md#m1-my-collection) on macOS
and Linux. **All transcripts are proposed. Human merge required.**
No change to the executable, storage format, key providers, services
or network access. The preview still needs no store.

Status: Accepted; amends
[ADR 0019](./0019-cli-sessions-and-hosting-consent.md);
amends [ADR 0023](./0023-working-folders-and-local-editions.md);
amends [ADR 0026](./0026-local-store-protection.md);
amends [ADR 0035](./0035-collection-cli.md)

## Sam starts offline

Sam has a new installation and a blog, not a database to administer.
Requiring a separate setup command would make him learn about storage
before starting his collection. Silently setting it up at install,
host startup or first lookup could create a key he doesn't know he
needs, even on the wrong disk. Offer setup where he first needs it.
The cost is an extra decision and, on Linux, a vault to prepare.

On a Mac, `index.html` contains `Hello` and a newline. No host is
running. The initial check is optional. The terminal shows both streams.

```text
$ cd /work/blog
$ collective storage status
Account store: not initialized.
$ collective create
Standalone | Local copies, folder settings and history for this account
Store: /Users/sam/Library/Application Support/Collective/store
Limits: 1 GiB of data and records; 6 GiB on disk including recovery.
Key: unlocked macOS Data Protection Keychain on this Mac. Signed app required.
Lose the key and you lose work without an independent backup.
Originals stay unchanged. No backup, sharing, publication or donation.
Prepare protected storage? [y/N] y
Account store ready. No folder registered yet.
Start a local collection in /work/blog (index.html, 6 B)? [y/N] y
Files unchanged. No editions yet.
$ collective commit "First"
/work/blog | First save | Add index.html (6 B): Hello
Save here? [y/N] y
Edition 1 saved on this computer only. 0 other copies confirmed.
```

Preparation creates an empty protected store. Registration records the
folder's identity, location and exclusions, not its files. Keep
[the separate save review](./0035-collection-cli.md#sam-saves-the-whole-folder).
Report a save only after the bytes, pin against eviction, history and
folder state can [recover together](./0025-local-storage-and-crash-consistency.md#one-save-one-durable-outcome).
None of these actions contacts peers, opens a peer port or changes an
existing share. Donation starts at **0 B**.

After exiting every process, Sam unlocks his login and returns offline:

```text
$ collective storage status --non-interactive
Account store: verified. Standalone check finished.
$ collective open --edition 1 index.html
Hello
Verified index.html in edition 1.
```

`storage status` verifies the store, not the completeness of an edition
or continued access after exit. Each standalone command reopens it.
On a prepared account `create` goes straight to folder review.

### Decline, retry or prepare separately

Use **one** setup routine and the same disclosure for `storage init`
and first-use `create`. Show the actual owner, paths, both limits and
platform requirements before consent. Require a visible prompt and
interactive terminal (TTY) at the caller on **both** platforms. Only
an explicit yes approves that proposal. Do not remember the answer.

| Situation | Result and next action |
| --- | --- |
| No, Return or end of input at the initial storage question | `Storage not prepared. Nothing written.` Exit `1`. No disk writes or key creation. Retry `create` or run `collective storage init` for a fresh review. |
| Decline registration after setup | `Storage ready. Folder not registered.` Exit `1`. Keep the verified store. Retry `create`, not initialization. |
| `storage init` on a verified existing store | `Already initialized. Run collective storage status.` Exit `1`. No reset, migration, enrollment change or resizing. |
| No TTY or `--non-interactive` at setup, including first `create` | `Run collective storage init in a terminal first.` Exit `1` before any writes, even with a running host. No piped approval or `--yes` bypass. |

Scripts can supply every setup option to `storage init` for a repeatable
interactive review. Afterward use `--non-interactive` for checks and
reads with an already accessible key. It never approves a folder or save.
No separate unlock command: unlock in the key service and check again.

Exit `0` on success. Write the requested status report or exact file
bytes to standard output. Prompts, receipts, verification notices and
errors go to standard error. Leave standard output empty on refusal.
Invalid options or sizes exit `2`, operational failures `1` and
interruption `130`. Keep [the existing read errors](./0019-cli-sessions-and-hosting-consent.md#verified-output-and-recoverable-failures).

## Where the store lives

Use the effective user ID (`euid`) and the operating system's account
record, `getpwuid_r(geteuid())`. Ignore `HOME` and `XDG_DATA_HOME`.
Under that account's home (`pw_dir`) use:

| Platform | Durable account directory |
| --- | --- |
| Linux | `<pw_dir>/.local/share/collective` |
| macOS | `<pw_dir>/Library/Application Support/Collective` |

`--store-dir <path>` selects an absolute **account directory**, not
the adapter's `store/` child. Allow it in release builds too. Repeat
the override on each durable command. No environment override, path
from imported files, search for another store or implicit move. Keep
the account directory and Linux settings outside imported content.
Reject overlap in either direction before setup or registration, even
for excluded paths.

1. Establish the expected volume independently from trusted system
   account and mount information. Walk from a trusted open root one
   component at a time, checking ancestors against redirection. Reject
   `..`, symbolic links, unexpected mount crossings and substitutions.
   An empty directory under a missing mount is not a new location.
2. Only after a yes to setup, create missing directories with `0700`
   and sync their parents. Never create directories on reopen or status.
   For defaults **and** overrides, match the absolute name to the
   independently obtained directory handle with
   [`PrivateDirectory::anchor`](../../crates/collective-storage-fs/src/private.rs).
   Opening the supplied path twice does not establish trust.
3. Require a writable local volume: APFS with ownership enabled on
   macOS, ext4 or Btrfs on Linux. Require working locks and durable
   syncs. Check private directories (`0700`) and single-link regular
   files (`0600`) for `euid` ownership and no access control lists,
   including inherited permissions. Recheck handles before reuse.
   Stop on uncertainty. Never repair permissions or try a temporary disk.

## Which process answers?

Keep [account-only control](../../crates/collective-cli/docs/internal/README.md#account-only-control)
separate from storage. Local inter-process communication (IPC) uses
private Unix sockets in the Linux runtime directory or macOS user
temporary directory. These can disappear at reboot. They contain
neither history nor proof of ownership of the store.

- **Select once.** Use the [registry's `account_lock`](../../crates/collective-cli/src/session/registry.rs)
  only as a short selection gate. Never hold it across prompts, key
  service calls or store I/O. Use non-creating discovery before consent.
  If a host is running, check the account at both ends and keep that
  connection. Forward `storage status`, confirmed `storage init` (also
  from `create`) and later durable operations to it. Send bounded
  requests and non-secret settings, never keys, passwords or an
  unlocked handle. No peer interface.
- **Without a host**, reserve a volatile standalone storage slot under
  the gate before opening. For new setup, do this only after consent,
  rechecking host absence. If the selection changed, stop and review
  again. `collective status` shows the active owner without unlocking.
  Concurrent host startup sees the slot and refuses to take over. A
  second standalone opener reports busy. A reader or share is not a
  storage owner.
- **Lock the store.** Only the selected owner uses the key service.
  Recheck the approved target, enrollment and limits. The exclusive
  `flock` taken by `FsLocalStore` on the stable account directory,
  not the socket gate or a replaceable database file, decides ownership.
  Hold it through inspection, provisioning, recovery and use until close.
  Serialize host opens. The host can keep one verified handle between
  calls to the same target. Refuse a conflicting target. On `Busy`,
  check the owner. Never break a lock or retry automatically.
- **Release.** On standalone exit, owner Ctrl-C, terminal loss or
  `collective stop`, stop admitting work, cancel and drain it, close
  the store and key access, then release the slot before reporting
  shutdown. A client interrupt affects its command, not the host.
  Stopping never deletes saved work. [Stale socket recovery](../../crates/collective-cli/docs/external/README.md#after-a-crash)
  cannot recover a store or transfer consent.

`collective host` starts empty. Open storage lazily on the first durable
request, never at startup. Keep `join`, `serve`, session status and the
unsigned [preview](../../crates/collective-cli/docs/external/README.md)
usable without a store or enrolled provider. It stays public, in memory
and on explicit loopback only. Reject private and Tor-only inputs before
dialing. Never promote preview bytes or silently migrate an existing store.

## Who keeps the key?

Use [ADR 0026's protection](./0026-local-store-protection.md) even
for public data. The local key protects records and hides lookup names
on disk, including during recovery. It neither encrypts Sam's ordinary
files nor provides [private object encryption](./0036-private-saves-and-adaptive-compression.md#one-folder-three-protections).
It grants no right to read another person's collection.

**macOS.** Run the executable inside the [signed app bundle](../../platform/macos/README.md)
with its embedded provisioning profile and stable private access group.
Use `MacKeychain` in the owner's unlocked login, on this Mac only, with
no synchronization. If Keychain would need a prompt, fail even during
interactive setup. Unlock through macOS or reinstall the correctly signed
bundle for the same group. No unsigned binary, file keychain or daemon.

**Linux.** First [prepare KeePassXC](../../crates/collective-storage-fs/docs/external/linux.md)
in the owning desktop session. Use a dedicated password-protected vault
saved locally, not synchronized. Expose only its dedicated group through
Secret Service. Give it a unique, non-sensitive label. Save, close and
reopen it. Keep the password in KeePassXC.

For `storage init` take these four non-secret `LinuxEnrollment` fields.
Prompt for missing values at the caller, including during inline setup.
Display the proposed bus address verbatim for confirmation.

| Option | Trusted input |
| --- | --- |
| `--keepassxc-bin` | Canonical installed `keepassxc` executable. |
| `--secret-collection-path` | Direct object path under `/org/freedesktop/secrets/collection/`, never an alias. |
| `--secret-collection-label` | Exact unlocked vault label. |
| `--session-bus` | One local session bus address. Default `unix:path=/run/user/<euid>/bus`. Never probe `DBUS_SESSION_BUS_ADDRESS`. |

The bus is the login session's local communication channel. Verify its
socket, running service owner, executable and collection through the
adapter. Require encrypted transfer. Never discover or start a provider
or trust settings from a store header.

After consent, persist **only these four fields** outside the account
directory in `<pw_dir>/.config/collective/linux-enrollment`. Allow
`--enrollment-file <path>` on setup and reopen. Apply the same owner
and no-link checks (`NO_SYMLINKS`, private parent `0700`, file `0600`).
Install and sync before creating a key, without overwriting another
enrollment. Revalidate on each open. Isolated runs must specify both
path overrides and use a separate vault. A different directory alone
does not isolate keys.

For example, Sam prepares storage separately on Linux with a foreground
host. Here he supplies the missing fields at the terminal:

```text
$ collective storage init --logical-limit 512MiB
KeePassXC program: /usr/bin/keepassxc
Collection path: /org/freedesktop/secrets/collection/c1
Unlocked vault label: Local
Session bus: unix:path=/run/user/1000/bus
Foreground host | Local copies, folder settings and history for this account
Store: /home/sam/.local/share/collective/store
Save these settings in /home/sam/.config/collective/linux-enrollment
Limits: 512 MiB of data and records; 3 GiB on disk including recovery.
Key: unlocked local KeePassXC vault. Choose Allow, not Allow Once.
Lose the key and you lose work without an independent backup.
Originals stay unchanged. No backup, sharing, publication or donation.
Prepare protected storage? [y/N] y
Save the vault in KeePassXC. Close it and reopen it from disk.
Did you reopen the saved vault? [y/N] y
Account store ready. No folder registered yet.
```

Always use `LinuxSecretService::interactive` for setup. **Allow Once**
can expire on the first read. After adding the item, require the
save-close-reopen confirmation, not just a successful read from memory.
With a host, relay this question and answer over the **same** private
exchange to the calling TTY. The host keeps the lock. The provider
checks again over a fresh connection. Denial, timeout or disconnect
here can leave an orphaned key. Stop for recovery, not a second attempt.

On reopen use `interactive` only if the **owning process** has a TTY
and `--non-interactive` was not requested. Otherwise use
`LinuxSecretService::unattended`.
Forward the flag even to a host with a terminal. A fresh connection
does not inherit a previous **Allow**. Unattended access needs an
already unlocked session and vault with **Confirm access to item**
disabled. Never change that setting for the user. If a prompt is
needed, fail and suggest interactive access.

## When is it safe to proceed?

Use the [existing store contract](../../crates/collective-storage-fs/docs/external/README.md#use-the-account-store),
not a CLI marker or a second initialization protocol.

1. **Distinguish absence from damage.** Report `Account store: not initialized.`
   (exit `0`) only for a known unused location, with no evidence of
   prior or pending setup. Check for an orphan in the configured provider.
   On a pristine Linux account with no enrollment, report local absence
   without searching for a vault. This is not permission to provision.
   Neither status command nor a read can initialize. Never offer setup
   because a lookup or unlock failed, a file went missing or a mount
   is unavailable.
2. **Create once.** Only confirmed setup calls `FsLocalStore::create_confirmed`.
   Under the lock require no existing store or unfinished creation.
   The provider must verify there is no matching item. Reserve space
   before provisioning a fresh key without replacement. Flush the
   protected empty inventory and its authenticated checkpoint (the
   record binding contents and limits).
   Reacquire the **persisted** key and reopen and verify that inventory
   before publishing the header. Only then say `Account store ready.`
3. **Verify on reuse.** `FsLocalStore::open` never initializes. Treat
   the header as a hint until authenticated with the exact matching
   item. Check identity, generation, checkpoint and every record.
   `storage status` is read-only for account data: no registration,
   settings changes or new keys. Normal open can still require space
   and writes for [protected recovery](../../crates/collective-storage-fs/docs/internal/README.md#account-store)
   on an isolated copy before touching the original. On an open host
   verify the clean inventory and current access, not a cached success.

| Problem | Stop and explain on standard error |
| --- | --- |
| Locked, denied, cancelled or unavailable | Unlock or restore access in the owning login. Recheck before each operation and during long work. On relock or service loss stop affected work, close the handle, clear keys and require a fresh unlock. |
| Interrupted setup | Keep all parts. Run `storage status` with the same paths. If the pair verifies, continue with `create`, not `init`. Only a proven unused location and absent item allow fresh setup with new consent. |
| Orphaned store or key, missing enrollment | Check the account, machine, volume and enrollment. Preserve both sides. Recover the original pair or restore a verified independent backup. A disk copy alone lacks the key. Never delete an item to retry. |
| Mismatch or unauthenticated header | `Cannot verify this store with this key.` Wrong key and damage can look alike. Do not reset either. |
| Corrupt records or unsupported version | Withhold affected bytes, block dependent writes and recover a known good copy or use a compatible build. Never report empty history. |
| Uncertain ownership or lost reply | `UNKNOWN: check the owning terminal`. Check `collective status`. Never attach to a replacement or replay standalone. |
| A write may have completed (`OutcomeUnknown`) | `Outcome unknown.` Block writes and reclamation. Reopen and verify the selected checkpoint and operation result. Check `storage status` and, for saves, `history` before retrying. Stay blocked if ambiguous. |

No plaintext or memory fallback. Never accept a vault filename or
credentials as enrollment. Keep secrets out of arguments, environment,
settings, control messages, output, traces and logs. Use safe provider
errors, not raw diagnostics, even with `--verbose`.

## How much space?

Default to **1 GiB logical and 6 GiB peak disk**. These are ceilings
for the account, not preallocation or donation. One GiB leaves room
for many revisions of a small text blog without committing most of a
laptop's disk to an accidental import. Equal ceilings stop saves early:
the [SQLite write-ahead log](./0031-select-sqlite-wal-for-local-storage.md)
(WAL) records changes before they reach the main file. Allow roughly
four to six times the database image for growth, log and isolated
recovery. Six times the logical limit is a starting allowance, not
a guarantee that every mix of small files and metadata will fit.

On `storage init`, accept `--logical-limit` and `--disk-limit` as
positive whole bytes or integers with binary `MiB` or `GiB` suffixes.
Use checked `u64` arithmetic throughout. With only a logical limit,
derive `disk = max(4 MiB, 6 * logical)`; `512MiB` gives `3 GiB`. With
only a disk limit keep `1 GiB` logical. Reject overflow, zero,
`disk < logical` or disk below `4 MiB` (empty-store overhead) before
asking. Show both final limits. Pass them as `Limits { logical, disk }`
to seal in the initial checkpoint.

Count distinct raw objects, metadata namespaces, keys and values and pins
against [logical space](./0025-local-storage-and-crash-consistency.md#space-to-finish-or-recover).
For [peak space](../../crates/collective-storage-fs/src/objects/capacity.rs)
count existing allocations and leftovers, protected rows, indexes,
block rounding, WAL and recovery space. Check actual free space and
quotas at creation, before staging and again at flush. Never spend
anticipated deletions.

On a known refusal report, for example, `Not saved: 1 GiB data limit
reached. Review a smaller change.` Or `Not saved: insufficient disk
space for recovery.` Show needed and available bytes when known.
Distinguish a configured ceiling from a full volume. Free space outside
the store for the latter. Keep edits and earlier saves. Never raise a
limit, omit files or evict retained work silently. A later disk or sync
failure can still leave an unknown outcome.

## Verification and handoff

These are requirements for [#385's five questions](https://github.com/timfpark/collective/issues/385#issuecomment-8236855333),
including the [clarifications](https://github.com/timfpark/collective/issues/385#issuecomment-8238046613)
and [first-use cases](https://github.com/timfpark/collective/issues/606#issuecomment-8238739855),
not test results. Keep [ADR 0007](./0007-workspace-layout-and-dependency-rules.md)
and `tools/check-workspace-deps` unchanged.

| Question | Evidence for `./tools/check` |
| --- | --- |
| Q1. Commands | Exercise the shared setup routine, `storage init` and `storage status` standalone and attached. Check both streams, exits, decline with zero writes, retry, no TTY, offline reopen and an unsigned, unenrolled preview with no store access. |
| Q2. Location and owner | Isolate paths. Reject overlap, links, bad modes, changed volumes and conflicting overrides. Race startup and two opens. Check busy, lost replies, visible ownership and release on interrupt and `stop`. |
| Q3. Key access | Script missing fields, isolated enrollment, the caller's vault confirmation, disconnects, unattended refusal, relock, orphaned and mismatched pairs. Assert no replacement, disclosure or false success. |
| Q4. Limits | Check defaults and derived values, exact fit, one byte over, floor, overflow, quota and recovery shortages. Verify previous pins and history survive. |
| Q5. Test boundary | In `collective-cli` use a thin internal `AccountStoreBackend` trait: production wires `PrivateDirectory`, `FsLocalStore` and the platform provider. Under `#[cfg(test)]` use `MemoryLocalStore` and `collective_storage::protection::scripted` with real `flock` in isolated temporary directories and real Unix-socket [control](../../crates/collective-cli/src/control.rs). |

Keep [#348's real-disk checks](../../crates/collective-parity/docs/external/storage-parity.md)
in `collective-parity` under `./tools/check`: `FsLocalStore` with
`DisposableProvider`, competing processes, crash cuts and repeated
recovery. `collective-storage-fs/parity-harness` stays a direct
`collective-parity` dev-dependency only, never enabled by the CLI.

Separate [#388](https://github.com/timfpark/collective/issues/388)
qualification uses fresh processes running the real `collective` on
supported hardware, standalone and attached. Verify persisted reopen,
denial and access loss with a signed macOS `.app` and an enrolled
Linux KeePassXC vault in isolated accounts. Neither doubles nor process
death prove provider persistence or [power-loss safety](./0026-local-store-protection.md#evidence-required-before-release).

Use the existing [folder catalog (#349)](../../crates/collective-working-folder/docs/external/README.md).
[#331](https://github.com/timfpark/collective/issues/331) calls #385's
routine from `create` and tests separate registration consent.
[#354](https://github.com/timfpark/collective/issues/354) owns `commit`,
[#358](https://github.com/timfpark/collective/issues/358) offline restart
and [#359](https://github.com/timfpark/collective/issues/359) competing
and interrupted saves. These are handoffs, not new stories or prerequisites.
