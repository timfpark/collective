---
title: Resuming local saves after losing a computer
description: How Sam can build on a verified edition in a new working copy without claiming the backup is current or taking over publication.
author: Collective contributors
ms.date: 2027-01-01
ms.topic: reference
keywords:
  - adr
  - offline recovery
  - working copies
  - local history
  - backup
estimated_reading_time: 8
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

**[Git's data model, not Git's user experience.](../../README.md#our-goals)**
Sam wants to keep building his collection. Show him which edition he
recovered and warn that later changes may be missing. Ask whether he
wants to keep working in a new folder. He shouldn't have to name a
branch, find the old computer or connect another device to save.

**Preserve the history, not exclusive control of it.** Restore for
reading first. With permission, make a new private **working copy**:
an ordinary folder with its own identity and the verified editions
from the backup. Its next save names the recovered commit as its parent.
The original can keep changing too. Neither copy can publish or share
anything just because it can save.

**Scope.** [#713](https://github.com/timfpark/collective/issues/713)
covers one author recovering the complete private history of one
ordinary folder. [M2](./0032-collective-0-1-acceptance.md#m2-my-protected-collection)
still requires historical reads only. For
[M7](./0032-collective-0-1-acceptance.md#m7-readable-in-the-future)
we propose proving ancestry, **not** that Sam recovered the last save
on every computer. Keep the write test open pending human approval and
evidence. This design changes no commands, formats, providers or existing
stores. It authorizes no trial or deployment.

## Two copies of one collection

Sam backs up edition 4. His laptop disappears. It might have saved
edition 5 or learned of a change in publishing rights since the backup.
The archive and its receipt would look exactly the same either way.
They can tell Sam **where he can start**, not where everyone stopped.

Suppose the laptop turns up with a draft Sam had forgotten:

```text
                       +-- Laptop: edition 5, "Draft" (C5a)
1 -- 2 -- 3 -- 4 (C4) -+
                       +-- New computer: edition 5, "New edition" (C5b)
```

A **commit** records an edition and its parents. Its content identifier
(CID) names its exact stored bytes. `C5a` and `C5b` are different commits
with the same parent, `C4`. Both are valid. **Edition 5** is a convenient
name within one working copy, never a global number. Keep each number
tied to its commit in that copy. When comparing copies use the CIDs
and [parent history](./0013-commit-history-edition-chaining-and-mutable-heads.md),
not names, dates or the largest number.

This follows [ADR 0001](./0001-decentralized-local-first-storage.md#alternatives-and-trade-offs):
independent edits can diverge. Preserve both results. Never pick a
winner, overwrite one copy or merge automatically. How people compare
and combine changes later is a separate decision.

### Why not require one writer?

Proving **exclusive continuation** after loss would require evidence
outside the backup. A separate hardware witness that cannot be copied
or reset would have to record every change and disable the old writer.
Losing it could stop ordinary saves. Waiting for peers instead would
prevent offline work. Reject both requirements: making a private
descendant needs neither exclusive ownership of the collection nor
proof that no later edition exists.

**Reading only** remains the default. A
[files-only copy](./0023-working-folders-and-local-editions.md#starting-from-someone-elses-work)
is still useful when starting from someone else's snapshot. It starts
at edition 1 with no parent. A link, a joined reader or matching files
do not give access to someone's private history. Sam's own verified
backup lets him keep that history instead of starting over.

## What to keep before loss

**Local saves.** Keep the following in protected account records and
objects. No special enrollment at creation or extra step per save:

- The [folder key](../../crates/collective-working-folder/docs/internal/README.md)
  identifying this working copy, its binding to a physical directory
  (path, device, directory number and creation time), binding revision,
  fixed exclusions, protection mode, access decisions and recovery history.
- Every save receipt (operation, expected base, label and commit) and
  the commit's note, parent and directory root. Keep the highest allocated
  number, last saved base, local tip (newest commit) and a pin protecting
  each edition from eviction. Naming a parent does not retain it.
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
Neither unsaved edits nor excluded files are backed up.

**Sam's separate recovery material.** Keep the independent random
256-bit key for each archive in an offline vault, supplied by private
pipe. Separately retain authorized content recovery credentials for
**every** retained private edition, including earlier key generations.
Keep the expected folder identity, checkpoint and last backed-up commit
with the protected recovery material, apart from the archive. Compare
them automatically, not by asking Sam to type identifiers. They identify
this backup, not the latest save.

Never export the host key or depend on the old operating system key
service. No secrets beside the archive, in arguments, logs, links or
reports. Keep content keys out of blind host and storage interfaces.

## How to keep working on a new computer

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
3. **Offer a working copy only for a verified history.** Match the
   separate recovery record. Show the collection, backed-up edition,
   any known later saves, exclusions and space needed for another copy.
   Use normal protected setup for a **different, empty store** with its
   own key. Ask separately before creating ordinary, unencrypted working
   files. Both choices require terminal confirmation and default to no.
4. **Copy the whole backed-up edition**, not just the published blog.
   Create a previously absent directory chosen by Sam, never by the
   archive. Check the parent, volume and new directory identity without
   following links. Reject aliases and overlap with registered folders,
   stores or recovery material. Never replace a file. Reopen and compare
   every name, kind and byte with the verified tree, including hidden
   entries and empty directories. Reject extras and incomplete scans.
5. **Register the copy, not a new save.** Under the destination's
   exclusive lock recheck the source, permissions, directory handles and
   contents. Assign a fresh folder key and binding. Record the source
   checkpoint and original receipts as history, not operations to replay.
   Preserve the exclusions, protection, label-to-CID mappings and highest
   allocated number, including gaps. Set the new base and tip to the
   backed-up commit. Protect Sam's access to each edition and pin each
   commit and public release independently. Install the records, exact
   objects, pins, usage and operation result in
   [one durable decision](./0025-local-storage-and-crash-consistency.md#one-save-one-durable-outcome).
   Reopen and verify before reporting success. The new copy must work
   without the archive or restored store.

Sam's verified access to the full history and his consent authorize
the new copy. The fresh storage key protects it; it does not grant
access to old editions or the right to change the original.

This costs space for another protected copy. In return,
[today's restore and `storage reconcile`](../../crates/collective-cli/docs/external/storage.md#back-up-and-restore-offline)
stay unchanged. The restore remains write-blocked across restarts.
Only an independently opened, matching current original can satisfy
reconciliation. Never force it, silently rebind during discovery or
confuse a new copy with
[remounting the original directory](../../crates/collective-working-folder/docs/internal/identity.md)
([#625](https://github.com/timfpark/collective/issues/625)).

## What followers see

Nothing changes for followers. Keep public releases, citations and
proofs readable, not active publishing destinations. Do not inherit
signing keys, network identities, grants or consent to serve. Protect
new changes for Sam alone under
[ADR 0036](./0036-private-saves-and-adaptive-compression.md). Never
reuse an old audience for new work.

Only an authorized publisher can advance a public collection. Require
[separate review, refresh and signing](./0033-public-releases-and-local-history.md#install-exactly-one-successor)
against the public release history, never the private saves. Reconcile
all known policy and publication evidence first. Never lower a verified
position or treat missing proof as permission to start over. If authority
or the next public release is in doubt, stop publication. A private
save is still a private save. [Sharing](./0035-collection-cli.md) needs
its own consent.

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
      [Keep recovery material separately. Test restore read-only.]
      [Lose the laptop. No source store, old key service or peer.]
N+1   [Clean device. Supply archive key by pipe. Choose new account.]
      collective storage restore /media/private/copy --key-fd 3 \
        --store-dir /home/sam/restore
      Restore under a fresh local key? [y/N] y
      [Restart. Unlock content separately. Select the saved web/ history.]
      -> Restored web through edition 4. Later changes may be missing.
      -> Read-only. Nothing shared.
      -> 4 Correction, 3 Private note three, 2 Private note two, 1 First
      collective open '<F1>' posts/hello-world.html -> Hello
      collective open '<F2>' posts/hello-world.html -> Hello again
      [Check all four editions and both releases against the originals.]
      [Choose /work/web. Review space, storage protection and exclusions.]
      Prepare separate protected storage on this computer? [y/N] y
      Keep working from edition 4 in /work/web as ordinary files? [y/N] y
      [Interrupt after registration is durable but before the reply.]
      [Restart with only the new store. Verify the recorded result.]
      -> Ready. Editions 1 through 4. New saves are private.
      [In /work/web edit blog/posts/hello-world.html to New.]
      collective commit "New edition"
      -> Hello again -> New. Other files unchanged. Exclude scratch.txt.
      Save private edition 5 here? [y/N] y
      [Lose the reply after the save is durable. Edit again to Later.]
      [Restart. Check the recorded outcome, not a second commit.]
      collective history -> 5 New edition, 4 Correction, 3 Private note three,
                            2 Private note two, 1 First
      collective open --edition 5 blog/posts/hello-world.html -> New
      collective open --edition 4 blog/posts/hello-world.html -> Hello again
      collective open '<F1>' posts/hello-world.html -> Hello
      collective open '<F2>' posts/hello-world.html -> Hello again
      collective status -> Later unsaved. Sharing nothing. Donated: 0 B.
```

Use the ordinary save path. Recheck the whole folder, base, tip,
exclusions and reviewed bytes at confirmation. Flush commit 5, its
objects, pin, label, base, tip and receipt together, exactly once.
Its sole parent is **C4 by bare CID**, not Publication 2 or a recreated
commit over the same files. `Pending` on the lost laptop was never saved.
Report 0 other copies confirmed. Require zero peer traffic, listeners,
donations, signing, publication or sharing, including on failure.

## Refusals and limits

| Try this | Required result |
| --- | --- |
| Valid backup through 4, evidence of a later save or policy | Warn Sam. Offer to build only on the verified edition 4, never claim it is current. Preserve newer evidence. |
| Missing or mismatched recovery record, unresolved save, conflicting receipts for one label in the same copy, missing parent or pin | Allow only independently verified reads. Preserve the evidence. No writable copy, guessed history or force option. |
| Wrong archive key, truncation, tampering, interruption or quota failure | No partial promotion or overwrite. Preserve existing stores and keys. |
| Missing, locked or wrong content credentials, corruption or unsupported data | Withhold affected bytes and refuse the working copy. Never substitute plaintext or another edition. |
| Destination occupied, swapped or edited during review, or interrupted while copying files | Stop. Preserve the files. Leave an incomplete directory unregistered. Never infer removals or retry over it. |
| Uncertain registration or save after interruption | Report `Outcome unknown.` Block writes and reclamation in that store. Recover the old or complete new state from its durable decision. If only the reply was lost, report the recorded result without repeating the write. |
| Two saves race in one working copy | Only one can advance the reviewed base. Reject the stale review. A second, independent working copy has its own base. |
| Competing policies or signed public updates | Preserve all evidence and the last readable release. Apply ADR 0013's conflict rules. Diverging private saves do not resolve a public conflict. |

Recovery cannot find unbacked changes, erase the old machine or revoke
exposed keys. A returning laptop can still save in its own working copy.
Neither machine can prove offline what the other has done.

## Evidence and follow-up for human triage

**Before [#563](https://github.com/timfpark/collective/issues/563),**
agree which records [#547](https://github.com/timfpark/collective/issues/547)
keeps at save time and which export evidence accompanies
[#384](https://github.com/timfpark/collective/issues/384)'s authenticated
backup. Test missing records and mismatched credentials. M2 must let Sam
select the saved history without a live directory and reopen both exact
editions offline, including compressed and skipped inputs. No new
working copy or resumed save is required for M2.

- **Separate implementation work.** Triage the protected history import,
  folder creation and first save separately from M2. Test concurrent
  owners and interruption on both sides of every durable decision with
  real providers and power-loss evidence. Keep the private format gates
  in [ADR 0036](./0036-private-saves-and-adaptive-compression.md) and
  [ADR 0040](./0040-provisional-algorithm-selection.md). This proposal
  queues no work.
- **[#570](https://github.com/timfpark/collective/issues/570), preserve.**
  Capture a versioned, immutable corpus from packaged N: build and
  toolchain fingerprints, expected files and digests, raw objects,
  signed proofs, fixed and living links, labels, bindings, archive
  and expected parent CID. Retain each version and its decoder. Protect
  synthetic recovery material separately. Never regenerate old bytes
  with the new writer.
- **[#571](https://github.com/timfpark/collective/issues/571), demonstrate.**
  A human runs a distinct packaged candidate offline on a clean device
  with the publisher disconnected. Cross-check all supported versions,
  public v1, encrypted, compressed, skipped and shared content with
  an independent reader before and after the transcript. Verify every
  old label, CID, citation and byte. Repeat from the same backup with a
  different edit. After restart prove both copies have distinct folder
  keys and distinct commits for edition 5, each with **only C4** as its
  parent. Verify both contents and the unchanged read-only source.
  Record builds, platform, corpus fingerprints, results, traffic counts,
  refusals, limitations and a signed-off compatibility matrix without
  secrets. Missing evidence, disagreement, a files-only copy, a seed
  corpus, simulation or a same-build rehearsal cannot pass M7.
- **Ease of use, advisory only.** Propose a separate
  [scorecard exercise](./0034-qualifying-scorecard-dimensions.md#d8-ease-of-use)
  from recovery through the first new save. Count every action, including
  setup, credentials and confirmations. With at least five newcomers,
  record unassisted completion, time, help and failures. Check whether
  they can tell which edition they recovered and what others can see.
  No change to scorecard thresholds or baselines.
