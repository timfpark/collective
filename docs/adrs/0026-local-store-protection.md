---
title: Local store protection and host-local keys
description: How to keep an account's saved editions, notes and holdings private on disk and recover them after a key or machine is lost.
author: Collective contributors
ms.date: 2026-12-31
ms.topic: reference
keywords:
  - adr
  - storage
  - encryption
  - key management
  - recovery
estimated_reading_time: 12
subsystems:
  - Storage
  - CLI
---

## Decision summary

Status: Accepted; amends [ADR 0012](./0012-threat-model-and-privacy-goals.md);
amended 2026-12-31 by [ADR 0041](./0041-protected-storage-setup.md);
amended 2027-01-01 by [ADR 0049](./0049-resuming-local-saves.md) (proposed)

**Encrypt and authenticate every durable account store, even for public
editions.** Protect the contents, the names used to find them and every
copy Collective makes while saving or recovering. Use a random storage
key for this account and store on this machine. Keep it in the operating
system's local key service, not beside the data.

**One process opens the store.** Use the explicitly started foreground
`collective host` or the standalone command. If ownership, protection or
the key is in doubt, stop and explain how to recover. Never open in
plaintext, silently replace a key or mistake a failure for an empty history.

**Scope.** [Topic 005, S3 (#335)](https://github.com/timfpark/collective/issues/335)
supersedes ADR 0012's conditional "when enabled" and "recommended default"
wording for durable stores. There is no opt-out. This decision neither
selects an engine nor implements disk storage. It does not encrypt the
user's ordinary files, make public data private on the wire or change the
[disposable, in-memory preview](./0019-cli-sessions-and-hosting-consent.md).

*ADR 0041 requires an interactive terminal for first use on both
platforms. Keep Linux enrollment settings outside the store. Unattended
access can reopen an existing store, never provision one.*

*ADR 0049 proposes keeping the restore read-only when the original
computer is lost. With separate consent, use the verified editions in
a new working copy in a different protected store. This neither clears
the restore's write block nor restores publishing or serving authority.*

## Why protect a public book?

A volunteer shares edition 2 of a book. Readers may see every page. That
does not invite them to read the correction note, find edition 1 or learn
which other books the volunteer keeps. Even without a title, a scanner
can look for a known **content identifier (CID)**, the fingerprint of an
object's exact bytes. Encrypting just the pages leaves that test intact.
Even an already encrypted object has the same bytes on every host.

Protect the account store against someone inspecting its files or a
storage volume without the key. **Blinding** means that knowing a CID
does not give the scanner its lookup key or filename. Under
[ADR 0023](./0023-working-folders-and-local-editions.md) the source
folder, editor backups and files the user redirects or exports remain
ordinary files. Keep the store outside that tree. Protect Collective's
copy from the first write, not just after a successful commit.

## What reaches the disk?

Use **authenticated encryption**: check that the bytes and their intended
use match before releasing any plaintext. Apply it **before** passing
account data to the storage engine.

| Choice | Why |
| --- | --- |
| **Use [libsodium](https://doc.libsodium.org/secret-key_cryptography/aead/chacha20-poly1305/xchacha20-poly1305_construction) per record.** | The same maintained implementation protects database rows and separate files. Independent records allow random reads. We pay for tags, protected indexes and checking that the right records are present. |
| [SQLCipher](https://www.zetetic.net/sqlcipher/design/) | Authenticates SQLite pages and encrypts data pages in journals. It needs care with temporary storage and cannot cover external object filenames, other engines or exports by itself. |
| Permissions and full-disk encryption alone | Permissions are required and volume encryption helps with a stolen disk. Neither stops a scanner with read access to files on a mounted volume or to a copied database. A key file alongside the database fails the same test. |

Use the library operations below, not a new cipher or an edition codec.
A **generation** is a complete store under one storage key. Normal saves
do not change that key. Draw all new keys, random identifiers and nonces
from the operating system's cryptographic random source. Stop on failure.

1. Use libsodium's [key derivation](https://doc.libsodium.org/key_derivation)
   with distinct contexts to derive object, metadata, control and lookup
   keys from the random 256-bit generation key. Keep these independent of
   [content keys](./0010-read-access-control-key-distribution-and-revocation.md),
   reader credentials, [peer identities](./0021-scoped-peer-identities.md)
   and [signing keys](./0013-commit-history-edition-chaining-and-mutable-heads.md).
   No reuse or derivation between roles. Unlocking the store grants no
   private content access or authority to serve or sign.
2. For exact lookup use the full
   [HMAC-SHA-256](https://doc.libsodium.org/advanced/hmac-sha2) keyed hash
   of an unambiguously framed record kind, namespace and canonical CID or
   metadata key. Use these opaque tokens or random names for files. No
   public hashes, CID prefixes, paths or titles. Keep the original CID
   or metadata key inside the ciphertext. Check it on lookup and reject
   collisions rather than overwriting. Enumerate in canonical order in
   memory, not token order.
3. Seal each record with **XChaCha20-Poly1305**. Generate a fresh random
   192-bit nonce (a one-use value) for every encryption, including retries.
   Never reuse a nonce under a key. Bind the local format version, store,
   generation, purpose, expected token and revision as associated data
   (authenticated context, not a place to store secrets). Check against
   the expected location, not just fields supplied by the record.
4. Keep an authenticated checkpoint: a record of the committed inventory
   that binds each token to its exact sealed bytes. Check it before
   relying on a lookup, absence, pin or recovery decision.
   A dropped row, swapped file or stale record must not turn into a
   cache miss or permission to discard data. The engine may page this
   inventory. Its recovery machinery must work on protected records only.

Protect raw objects including links and codec headers, cached access
envelopes, indexes, pins, placements, usage and limits. Include metadata
keys and values, folder paths and bindings, exclusions, edition labels,
notes, pending tips, rollback evidence and recovery instructions. Use
generic engine names. Allow only engine bookkeeping, opaque selectors,
local version and cryptographic framing in the clear, not object framing
or account records.

Apply the same rule to write-ahead logs, rollback journals, checkpoints,
temporary files, spills, freed pages, compaction, migration, abandoned
writes and managed backups. Disable any path that could spill plaintext,
including diagnostic dumps. Deleting a clear file later is not protection.

The [in-memory `LocalStore`](../../crates/collective-storage/docs/external/README.md#store-data-locally)
still takes bare `Cid` values and exact bytes. Verify against the CID
before storage and again after local authentication, **before parsing**.
Return those bytes unchanged, never a re-encoding or a local wrapper.
Neither CID semantics nor peer bytes change. The storage adapter needs
no application schema.

## Who can open the store?

Follow [ADR 0019](./0019-cli-sessions-and-hosting-consent.md). Attach to
the foreground host if present. Verify both ends of the account-private
local channel and send operations, never keys. Otherwise run standalone.
In either case the owner takes the same exclusive account lock before
inspecting or creating the store. Hold it across generations until close.
Only the owner talks to the key service. On contention or uncertain
ownership, report busy or `UNKNOWN`. Never take over, replay the command
or start a service.

Use an account-owned local directory (`0700`), files (`0600`) and a
private control endpoint. Create with those restrictions from the start.
Check ownership and effective permissions, including inherited access
lists. Open relative to trusted directory handles; reject links, path
substitution and unsafe or missing mounts. Apply this to staging and
backup destinations too.

### Supported unlock paths

These are requirements for a durable release, not features of the preview.
Use only local, persistent, non-synchronizing key storage. Service labels
and search attributes may be public: use only an application label and
opaque random store and generation identifiers.

- **macOS:** Use the [Data Protection Keychain](https://developer.apple.com/documentation/technotes/tn3137-on-mac-keychains)
  through `SecItem` in the user's login context. Package the single
  executable with the signed bundle, provisioning profile and private
  access group this requires. Select `kSecUseDataProtectionKeychain`,
  disable synchronization and require
  [`kSecAttrAccessibleWhenUnlockedThisDeviceOnly`](https://developer.apple.com/documentation/security/ksecattraccessiblewhenunlockedthisdeviceonly).
  An unsigned build, a system daemon or switching to the default file
  keychain is not a supported substitute.
- **Linux:** Use [libsecret](https://gnome.pages.gitlab.gnome.org/libsecret/)
  on the account's local session bus. Support a provisioned
  [KeePassXC](https://keepassxc.org/docs/) Secret Service with a dedicated,
  password-protected, locally saved encrypted vault. Verify the enrolled
  service owner and collection, require encrypted local secret transfer
  and confirm persistence. Trust the login session, not isolation from
  other applications running as that user. The
  [Secret Service interface](https://specifications.freedesktop.org/secret-service/latest/ch01.html)
  alone guarantees neither encrypted storage nor private lookup attributes.
  Reject unverified providers, session-only collections, plaintext stores
  and automatic backend selection.

These services let the user unlock once without giving Collective a
login password. Binding [systemd credentials](https://www.freedesktop.org/software/systemd/man/latest/systemd-creds.html)
to a hardware security chip could support servers before login but adds
hardware and boot policy requirements. Protecting a credential solely
with another file on the same volume is insufficient.

**Unattended use** requires an already provisioned, unlocked service
that authorizes the owner without interaction. A headless command can
use that session or attach to its running host. No login session, no
service, a required prompt or a cold boot without unlock means no
unattended access. Unlock interactively through the provider and retry.
Do not ask for a login password, install a boot helper or try another
provider. Other configurations and platforms are unsupported for now.

### First use and restart

1. **Create only on explicit confirmation**, with a known new location
   and no prior store, pending initialization or matching provider entry.
   A read, failed lookup or missing file is not a request to initialize.
   Explain that losing the key loses any work not independently backed up.
2. Generate random store and generation identifiers and a fresh storage
   key. Create a new provider item without replacing another. Write and
   flush an authenticated empty generation. Before making it current,
   verify that the **persisted** item reopens it. A cached read is not
   enough: where the provider cannot confirm persistence, require the
   user to save, close and reopen the vault from disk. Apply this check
   to each new key. If interrupted, preserve any one-sided state for
   explicit recovery; finish only a verified matching pair.
3. **Reopen without creating.** A small header selects the current
   generation. Treat its version and opaque identifiers as untrusted
   hints. Require the one matching provider item
   and authenticate the store identity, generation and checkpoint before
   modifying the original. If the engine needs to replay a journal
   first, use an isolated protected copy. Reject unknown versions.
   Neither a plaintext store nor a preview cache is migration input.

Recheck access before each operation and during long work. On detected
lock, loss of authorization, service failure or session end, stop affected
work, close the store and require a fresh unlock. Do not continue on a
cached key. A screen lock need not lock every provider. A standalone
command releases access on exit; a host must also release it on `stop`.

Never put secrets in peer traffic, client messages, command-line arguments,
environment variables, configuration, output, logs, traces or errors.
Keep key buffers redacted, locked out of swap and inaccessible to child
processes. Disable core dumps and require disabled or encrypted swap and
sleep images. Minimize copies. [Zero owned buffers](https://doc.libsodium.org/memory_management)
for storage, derived and backup keys and temporary plaintext as soon as
their use ends, including on error, cancellation, relock and close. Do
not promise to clear another process's memory or run cleanup after a
power cut.

### Failure messages

Fail with a nonzero result and a safe explanation on standard error,
not data on standard output. Do not fall back to memory, contact peers,
start serving or modify suspect data to make an open succeed.

| Condition | What to tell the user |
| --- | --- |
| Locked, denied, cancelled or unavailable | Unlock the key service in the owning account or restore access and retry. For an unsupported setup, name the required provider. |
| Missing key, orphaned item or store | Check the account, machine and volume. Preserve both sides. Recover the original pair or restore a verified backup. |
| Wrong key or unauthenticated header | `Cannot verify this store with this key.` Wrong credentials and damaged bytes can look alike. Do not reset either. |
| Failed record authentication or CID check | Report local corruption (`CorruptLocalData`), never `UnavailableLocally` or peer fault. Withhold affected bytes and stop dependent writes. Recover from a known good copy. |
| Uncertain save or key change | `Outcome unknown.` Reopen and verify the recorded outcome before retrying. If still ambiguous, block writes for recovery. |

## Losing a machine or changing a key

**Backup.** A disk copy alone is not a recovery plan. With the host
stopped, take the lock and export one verified, flushed snapshot of the
objects and account metadata. Stream directly from memory through
[libsodium secretstream](https://doc.libsodium.org/secret-key_cryptography/secretstream)
under an independent random 256-bit key per backup. Supply that key
from a separate offline vault over a private local pipe. Never export
the host key or put the recovery secret with the archive. Include the
inventory and snapshot identity inside the encrypted stream. Flush and
test a restore with the separately kept key before claiming recoverability.

**Restore explicitly** to a new protected location with a fresh local
key. Verify every chunk, the final tag, exact end of stream, inventory,
object CIDs and metadata before switching. Flush and reopen the result.
Keep the original untouched on failure. Show which snapshot was recovered;
recheck folder identities and reconcile newer known history and rollback
limits before enabling writes. Never replace working files or restore
permission to serve. Without the original key, only independently backed
up state with its matching recovery secret survives. There is no reset
that decrypts the rest.

**Rotate** on request or after suspected exposure, on a trusted machine.
Under the exclusive lock, pause writes, flush and reserve space for a
second complete generation within the budget. If it will not fit, stop
without evicting anything. Keep the old key and store. Provision a new
provider item with an independent key. Re-encrypt every record and rebuild
all lookup tokens and filenames. Verify, flush and reopen the complete
replacement before atomically switching the authenticated header to the
new generation. Acknowledge only after the switch is durable.

After a crash follow only the verified committed header: old before the
switch, new after it. Never mix generations or try the older key because
the selected one failed. Keep both until recovery proves the outcome.
Only after a successful reopen through the durable header remove the
obsolete files and provider item. Verify removal; report and retry
incomplete retirement. Retiring the store or a backup requires separate,
explicit confirmation of the loss and removal of its key and copies.
Stopping or uninstalling is not retirement.

**Limits.** The store's existence, engine, file counts, sizes, timestamps,
repeated tokens within a generation and access patterns can reveal or
suggest activity and content. Without an independent record of freshness,
an older, consistent checkpoint and its data can still authenticate.
Protection cannot prevent deletion. This does not defend against
a compromised live account, provider or operating system. Rotation cannot
recall exposed bytes or keys. Snapshots, provider history and flash media
preclude a promise of physical erasure.

## Evidence required before release

Keep operating-system access and real randomness in the I/O adapter
([ADR 0007](./0007-workspace-layout-and-dependency-rules.md)). Inject a
protection capability, not raw secrets, into the storage contract.
Pair `MemoryLocalStore` with scripted provider, entropy and protection
doubles. Repeat identical operation and crash traces with fixed test-only
keys, failed unlocks, lock loss, rejected tags and cuts at each creation,
flush, switch and retirement step. Compare visible results, durable
state, budgets and pins. These doubles cannot certify disk protection.

Repeat on **real disks with both supported providers**, in fresh processes
standalone and through a host. Require independent review of key handling,
clearing and the storage integration under ADR 0012.

| Exercise | Required observation |
| --- | --- |
| Save identical objects on two hosts, restart offline, exchange store copies | Different keys, tokens and ciphertext; identical verified bytes and CIDs on the right host. The other host cannot open the copy. Pins, labels and pending work survive. |
| Deny, lock, remove or replace the key; lose the service mid-operation; race two owners | No competing writer, leaked secret, new key, false success or lost acknowledged save. Restoring access allows safe restart. Check arguments, output, diagnostics and network traffic. |
| Flip, truncate, swap, omit or replay individual records, including indexes and pins | Reject before use. Never release unauthenticated data or evict on damaged retention state. |
| Cut power during initialization, save, compaction and rotation, including either side of key deletion | Recover the old generation before the switch and the new one after it. Preserve acknowledged saves. Block on ambiguity. Exercise low space and failed cleanup. |
| Restore on another machine, then repeat with a wrong backup key, truncation and interrupted restore | Only the complete snapshot opens, under a new local key. The original and working files remain unchanged. |
| Inspect cold images without keys, including filenames, free pages, archives and transient files captured **before cleanup** during writes, rollback, compaction, rotation, backup and restore | Zero known payloads, binary or textual CIDs, raw digests or known ciphertext hashes, recognizable object or access-envelope framing, clear pin lists, working paths, notes or key material. Check the scanner against known matches in memory first. |

## Existing storage work

- [ADR 0025](./0025-local-storage-and-crash-consistency.md)
  ([#334, S1](https://github.com/timfpark/collective/issues/334)) owns the
  injected boundary, crash and flush contract, budgets and predeclared
  comparison, not the provider, cryptography or engine choice.
- [#340 (S2)](https://github.com/timfpark/collective/issues/340) follows
  ADR 0025 and this decision. Compare SQLite, redb and immutable files
  with embedded
  metadata under the same protection, sync barriers, budgets, workload
  and cache treatment. **Rank protected runs only**, including real time
  and space overhead. Failed protection or durability vetoes a candidate
  regardless of speed. Record a reviewed choice or no winner.
- [#345 (S4)](https://github.com/timfpark/collective/issues/345) implements
  protected key access and immutable objects on the selected engine.
  [#344](https://github.com/timfpark/collective/issues/344) separately gates
  the durable public core format. Never persist draft objects.
- [#346 (S5)](https://github.com/timfpark/collective/issues/346) protects
  metadata, blinded indexes, pins, usage and capacity enforcement.
  [#347 (S6)](https://github.com/timfpark/collective/issues/347) implements
  real barriers, process serialization and interrupted-write recovery.
  [#348 (S7)](https://github.com/timfpark/collective/issues/348) checks
  contract and crash-trace parity and the real-disk cases above.
- [#349](https://github.com/timfpark/collective/issues/349) protects the
  folder catalog, stable folder keys and retained edition labels.
  [#330](https://github.com/timfpark/collective/issues/330) coordinates
  objects, pinned commits, pending tip and catalog from the expected
  base, acknowledging only after the durable barrier.
  [#358](https://github.com/timfpark/collective/issues/358) and
  [#359](https://github.com/timfpark/collective/issues/359) check process
  restart and competing or interrupted saves. None waits for private
  authoring, which ADR 0023 defers.

For #340 also pair each protected run with an **unprotected diagnostic
only** to isolate overhead. Change only protection. Use the same generated
opaque buffers in a disposable benchmark directory, never an account
store, user data or persisted draft objects. Clean up on success, failure
or interruption. This is not a product mode or a baseline for selection.
