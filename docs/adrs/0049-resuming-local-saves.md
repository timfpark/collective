---
title: Resuming local saves after losing a computer
description: What Sam must keep separately to save the next edition on a new computer without losing a later save or creating two writers.
author: Collective contributors
ms.date: 2027-01-01
ms.topic: reference
keywords:
  - adr
  - offline recovery
  - working folders
  - local history
  - backup
estimated_reading_time: 11
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - CLI
  - Docs
---

## Decision summary

Status: Proposed; amends
[ADR 0023](./0023-working-folders-and-local-editions.md);
amends [ADR 0025](./0025-local-storage-and-crash-consistency.md);
amends [ADR 0026](./0026-local-store-protection.md);
amends [ADR 0032](./0032-collective-0-1-acceptance.md)

**Restore for reading first.** Without the original computer, continue
the same local history only if Sam can prove which save was last **and**
transfer the sole right to make the next one. Require an independent
**witness**: a separately held offline device that records each change,
cannot be copied or wound back and authorizes only one writer at a time.
Neither a backup key nor a fresh local storage key does that.

**Keep the M7 write test open.** No such witness or transfer has been
qualified. [M2](./0032-collective-0-1-acceptance.md#m2-my-protected-collection)
requires historical reads without it. Starting a new history does not
pass [M7](./0032-collective-0-1-acceptance.md#m7-readable-in-the-future).

**Scope.** [#713](https://github.com/timfpark/collective/issues/713)
proposes an opt-in rule from creation for one author with one complete
ordinary folder in a dedicated account store. Human triage and merge
required. No change to commands, formats, providers or existing stores.
No permission to publish, serve or run a trial.

## Why a second copy of a receipt is not enough

Sam backs up edition 4. Consider two losses: the laptop disappears
that night, or it disappears **after** acknowledging edition 5. The
archive, its key, a signed export receipt and the files copied that
night are identical in both cases. Even a perfect restore cannot tell
whether the next number is 5. The same problem arises if Sam learned
of a new policy but never edited a file.

[Today's restore](../../crates/collective-cli/docs/external/storage.md#back-up-and-restore-offline)
from [#384](https://github.com/timfpark/collective/issues/384) persists a
write block across restart. `storage reconcile` requires an independently
opened current original with the exact store, generation, revision and
inventory, plus [application checks](../../crates/collective-cli/src/session/storage/offline/audit.rs).
Keep that rule for existing stores. No after-the-fact enrollment from
an archive, a path, a timestamp, a highest number or Sam's recollection.

| Choice after loss | What Sam gets |
| --- | --- |
| Keep the restore read-only (default) | Verified historical reads even if the last save cannot be established. Never describe the archive as current. |
| Explicitly start an [independent copy](./0023-working-folders-and-local-editions.md#starting-from-someone-elses-work) | Copy only authorized, verified files to a new location. Register separately in another store with a new folder identity. The first commit has no parent and starts at 1. Inherit no labels, destination or permissions. Keep the restore blocked. |
| Transfer one witnessed history | Keep the folder's identity, every label and the exact parent for the next save. Sam must connect the witness for every change, not just at backup time. |

A peer could help compare histories but cannot be required offline.
Freezing the laptop permanently at export would cover a planned move,
not an unexpected loss while Sam is still editing.

## What to keep before loss

**Writer.** At registration bind the witness to Sam's independent
transfer credential, the first writer, the original store and the
stable [folder key](../../crates/collective-working-folder/docs/internal/README.md).
This key identifies the local history, not a path or a public
collection. Preserve in protected account records and objects:

- The physical binding (resolved path, device, directory number and
  creation time), binding revision, fixed exclusions, protection mode,
  access decisions and recovery history.
- Every save receipt (operation, expected base, label and commit) and
  the commit's note, parent and directory root. A content identifier
  (CID) names exact stored bytes. Keep the highest allocated label,
  last saved base, local tip (newest commit) and each edition's pin
  against eviction. A parent mention does not retain the parent.
- For each public collection, its identity, policies and endorsements
  from the first policy, trusted and accepted policy positions **and
  CIDs**, minimum sequence and highest verified **head** (the signed
  pointer to a publication). Keep the exact head body and signatures,
  last readable head, publication numbers, release ancestry, source
  mappings and evidence of conflicts or pending operations. Preserve
  the [rollback limits](./0013-commit-history-edition-chaining-and-mutable-heads.md):
  a readable older release cannot lower the highest verified position.
  Distinguish proven absence of a publication from missing proof.

**Encrypted backup.** With the host stopped and the exclusive lock
held, export one verified, flushed snapshot under
[ADR 0026](./0026-local-store-protection.md#losing-a-machine-or-changing-a-key).
Its **checkpoint** binds the source store, key generation and revision
to a digest of the complete inventory. Include the records above, limits,
every retained raw object, envelopes protecting content keys and public
proofs. Keep old encodings unchanged. Flush and test a read-only restore.
Neither unsaved edits nor excluded files are backed up. After any change
to the checkpoint, the previous archive no longer suffices to continue.

**Sam's separate recovery material.** Keep the independent random
256-bit key for each archive in an offline vault, supplied by private
pipe. Separately retain authorized content recovery credentials for
**every** retained private edition, including earlier key generations.
Record the expected history and witness identities independently of the
archive and protect the owner's transfer credential separately from
read access. Never export the host key or depend on the old operating
system key service. Do not recover signing keys, network identities or
serving consent from a backup. No secrets beside the archive, in
arguments, logs, links or reports. Keep content keys out of blind host
and storage interfaces.

### What makes the witness current?

Require direct, authenticated access to the enrolled device, not a
saved reply. Protect its records like account metadata. It holds the
history identity, current writer and store, a never-reused writer
generation and a strictly advancing change number. Bind these to the
exact source checkpoint, including the last save and all rollback
limits. Compare logical records, not ciphertext resealed under a fresh
key. Keep the device apart from the computer and archive between uses.
A vault that can be restored to yesterday's state cannot be the witness.

From registration, require this rule for **every** change, including
saves, binding, custody, access, retention, signing reservations,
policy and head advances and transfers. No cached permit, second
enrollment or fallback to ordinary reconciliation. Use a store version
that older writers must reject, not metadata they could ignore.

1. Under exclusive ownership recheck the reviewed state and reserve
   space. For an ordinary change authenticate the current writer.
   **For a transfer only**, Sam's enrolled credential can instead
   authorize one specific replacement writer, store and folder without
   the old computer. Against the exact current writer generation and
   checkpoint, have the witness durably reserve one operation and its
   exact successor. Until resolved it must refuse all competitors.
2. Flush the complete change and operation-bound outcome together
   [on disk](./0025-local-storage-and-crash-consistency.md#one-save-one-durable-outcome).
   Reopen and verify the decision and promised data. Even after this
   switch, the store stays read-only until the witness agrees.
3. Have the witness durably select that exact successor once. Require
   both decisions to agree before acknowledging success. Include a
   completed save even if Sam never received the reply. Never let a
   backup advance the witness to whatever the disk happens to contain.

These are two failure sites, not one atomic disk write. Before
reservation the old state stands. With a reservation, recover only the
recorded operation: finish a proven complete switch or close a proven
abort without reusing the change number. Finding only the old backup
does not prove an abort. After selection, report the recorded result,
never replay the write. On uncertain flush or disagreement report
`Outcome unknown.` Block writes and reclamation, preserve both sides
and allow only independently verified reads. Losing either device
during a pending change can leave the history permanently read-only.

## How to change computers

1. **Restore, still read-only.** Stop the host. Lock a new, empty,
   private account location. Authenticate the stream through its final
   tag and exact end, inventory, metadata and object CIDs. Check both
   space limits. On default-no terminal approval provision a fresh
   [local key](./0041-protected-storage-setup.md), flush and reopen
   through the persisted key and committed store. Never replace a key
   or select a partial restore. Recover content access separately.
2. **Check history without opening the old folder.** Select the
   authenticated folder record explicitly for historical reads. Verify
   raw bytes against each CID before parsing. With authorized readers
   check encodings, schemas, required links, paths and file bytes for
   every retained edition. Check receipts, parents, pins, base and tip.
   Verify [public proofs](./0033-public-releases-and-local-history.md#who-can-sign-and-what-advances)
   independently. Never treat a missing working directory as deletions.
3. **Compare before offering continuation.** Require the exact latest
   settled witness state, including the source snapshot identity and
   inventory, and consistency with every other known receipt and floor.
   Reject gaps, unresolved decisions and conflicts. Refuse a second
   registration, unrelated tip or unverified pin rather than opening
   a partial writable catalog.
4. **Make a new working folder by separate consent.** Show the saved
   scope, exclusions and plaintext exposure. Create a previously absent
   directory chosen by Sam, never by the archive. Check the parent and
   local volume before creation. Use trusted handles without following
   links. Check the new directory identity. Reject aliases and overlap
   with registrations, account or recovery material before writing.
   Copy the **whole last local edition**, not just the published blog.
   Never replace a file.
   Reopen and rescan every name, kind and byte, including hidden entries
   and empty directories. Compare with the verified tree, not a fresh
   encryption of it. Reject extras, collisions and incomplete scans.
   An interrupted copy is unbound; preserve it and start elsewhere.
5. **Transfer, do not save.** Show old and new bindings, history,
   exclusions, last save, limits and which writer will lose authority.
   Require the owner's independent authorization and fresh default-no
   terminal confirmation. Under the write gate recheck the handles,
   contents, permissions, proofs and expected state. Use the witnessed
   transition above to assign the new store and writer a new generation.
   Persist the new binding revision, its predecessor, recovery outcome
   and conditional change of write block together. Record the binding
   change separately from save receipts. Never invent a save to advance
   the revision. Invalidate earlier reviews, including on the old writer.
   Only the selected writer with a matching live witness may now commit.
   Preserve the folder key, receipts, labels, pins, base, tip and floors.
   Do not create an edition, change mode or activate a public role.

This replaces a **lost** physical directory; it does not claim the new
one is the original. [#625](https://github.com/timfpark/collective/issues/625)
measures [remounting the same directory](../../crates/collective-working-folder/docs/internal/identity.md)
on the original volume. A changed device number, matching files or a
v1 binding alone cannot authorize either procedure. Ordinary discovery
still stops on any unresolved registration.

## Sam's first save after recovery

Proposed transcript, not instructions for today's CLI. Use the
[M3 fixture](./0032-collective-0-1-acceptance.md#m3-my-publication)
in older package N. `C4` is local commit 4. `F1` and `F2` are the
original [snapshot citations](./0038-link-targets.md) for the two
public **directories**, not the commits. Each text value ends in one
newline. `open` writes only verified bytes to standard output. Actions
in brackets describe steps, not new flags.

```text
N     [Stop the host. Stay offline. Back up after Publication 2.]
      collective storage backup /media/private/copy --key-fd 3
      -> Flushed. Test restore read-only. Witness still names C4.
      [Lose the laptop. No source store, old key service or peer.]
N+1   [Clean device. Supply archive key by pipe. Choose new account.]
      collective storage restore /media/private/copy --key-fd 3 \
        --store-dir /home/sam/.local/share/collective
      Restore under a fresh local key? [y/N] y
      -> Read-only. Original folder unavailable. Nothing shared.
      [Restart. Unlock content separately. Select the saved web/ history.]
      -> 4 Correction, 3 Private note three, 2 Private note two, 1 First
      collective open '<F1>' posts/hello-world.html -> Hello
      collective open '<F2>' posts/hello-world.html -> Hello again
      [Check all four editions and both releases against the originals.]
      [Authenticate witness and owner. Match C4 and Publication 2 proofs.]
      Copy private edition 4 to new /work/web as ordinary files? [y/N] y
      Replace the lost binding and disable the old writer? [y/N] y
      -> Interrupted after local switch, before witness confirmation.
      [Restart. Writes blocked. Check the reservation, disk and folder.]
      -> Finish that transfer only. Last save: 4. No new edition.
      [In /work/web edit blog/posts/hello-world.html to New.]
      collective commit "New edition"
      -> Hello again -> New. Other files unchanged. Exclude scratch.txt.
      Save private edition 5 here? [y/N] y
      [Both decisions durable. Lose the reply. Edit again to Later.]
      [Restart. Check the recorded outcome, not a second commit.]
      collective history -> 5 New edition, 4 Correction, 3 Private note three,
                            2 Private note two, 1 First
      collective open --edition 5 blog/posts/hello-world.html -> New
      collective open --edition 4 blog/posts/hello-world.html -> Hello again
      collective open '<F1>' posts/hello-world.html -> Hello
      collective open '<F2>' posts/hello-world.html -> Hello again
      collective status -> Later unsaved. Sharing nothing. Donated: 0 B.
```

Recheck the whole folder, base, tip, exclusions and reviewed bytes at
confirmation. Flush commit 5, its objects, pin, label, base, tip and
receipt together, exactly once. Its sole parent is **C4**, not
Publication 2. Use current approved private defaults for changed objects
without widening access. Recheck every old label, CID, citation and
byte. `Pending` on the lost laptop was never saved. No existing working
file changes during recovery. Require zero network traffic, listeners
and donations throughout recovery and the save, including failures.
Nothing signed, published, announced or shared. Report 0 other copies
confirmed.

## Refusals and limits

| Try this | Required result |
| --- | --- |
| Valid backup through 4, witness through 5 or a later policy only | Historical reads only. Seek the matching backup. Neither the witness nor a citation supplies missing bytes. |
| Missing, reset, copied or conflicting witness; correct archive but no transfer authority | Keep the write block across restart. No force option, replacement witness or confirmation-only bypass. |
| Wrong archive key, truncation, tampering, interruption or quota failure | No partial promotion or overwrite. Preserve existing stores and keys. |
| Missing, locked or wrong content credentials, corruption or unsupported data | Withhold affected bytes and prevent continuation. Never substitute plaintext or another edition. |
| Destination occupied, swapped or edited during review, or identity uncertain on restart | Preserve the files. Stop the transfer. Never silently rebind, infer removals or replay a review. |
| Two restores race, or the laptop saves during review | Only the exact reserved successor can win. Reject the stale request even if the files match. |
| The laptop returns after transfer | Its writer generation has expired. With or without the device, refuse the old writer's next save. Preserve its files and allow verified reads only. |
| Different commits for one label, competing policy branches or signed heads, or evidence of a second writer outside the witness | Freeze changes. Keep both histories and proofs for separate investigation. Never choose by time, merge automatically or lower a rollback limit. |

Offline proof covers the enrolled local writer and what it learned,
not unseen public updates. It cannot erase a lost machine, revoke
exposed keys or stop compromised software. Publication still requires
separate authority, review and refresh under ADR 0033. If exclusive
custody or protection against replay cannot be demonstrated, support
only reads and explicitly independent copies after loss.

## Evidence and follow-up for human triage

**Before [#563](https://github.com/timfpark/collective/issues/563)
starts, triage one M2 follow-up: preserve protected recovery inputs
across save and export.** Have [#547](https://github.com/timfpark/collective/issues/547)'s
writer retain the binding, receipts, per-edition access evidence and
applicable floors with the save. #384 already authenticates a snapshot.
Add a separately protected record of the expected history, checkpoint
and inventory for comparison on restore. Test omitted records, mismatched
credentials and stale pairs. This identifies a backup, **not** the
latest save. Agree the inputs with #563 before fixing the M7 corpus.

For #563, provide a read-only history selector without a live directory.
M2 still ends with both exact historical reads on a clean device,
including compressed and skipped inputs, with no witness, rebinding
or resumed write required.

- **Separate implementation decisions.** Qualify witness custody,
  rollback resistance, exclusive transfer and refusal by older clients
  independently before enrolling any writer. Then triage the guarded
  writer and backup integration, and separately the folder transfer and
  first save. Exercise the refusals above, concurrent owners and cuts
  on both sides of every barrier, including repeated recovery. Require
  real provider, power-loss and independent security evidence. Keep
  [ADR 0036](./0036-private-saves-and-adaptive-compression.md) and
  [ADR 0040](./0040-provisional-algorithm-selection.md)'s private
  format gates. This proposal queues none of that work.
- **[#570](https://github.com/timfpark/collective/issues/570), preserve.**
  Capture a versioned, immutable corpus from packaged N: build and
  toolchain fingerprints, expected files and digests, raw objects,
  signed proofs, fixed and living links, labels, bindings, archive
  and expected successor checks. Retain each version and its decoder
  for later releases. Keep synthetic credentials and live
  witness state protected separately. Reserve independently enrolled
  fixtures for irreversible write trials. Never clone or reset a
  witness or regenerate old bytes with the new writer.
- **[#571](https://github.com/timfpark/collective/issues/571), demonstrate.**
  A human runs a distinct packaged candidate offline on a clean device
  with the publisher disconnected. Cross-check all supported versions,
  public v1, encrypted, compressed, skipped and shared content with
  an independent reader before and after the transcript. Record builds,
  platform, corpus fingerprints, expected and observed results, traffic
  counts, refusals, limitations and signed-off compatibility matrix
  without secrets. A seed corpus, simulation or same-build rehearsal
  cannot pass. Missing evidence, disagreement or an unproven transfer
  leaves M7 open, even if every old file opens.
