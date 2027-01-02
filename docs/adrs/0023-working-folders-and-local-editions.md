---
title: Working folders and local editions
description: How to start a collection in an ordinary folder, save corrections offline and read earlier editions without replacing files.
author: Collective contributors
ms.date: 2026-12-31
ms.topic: reference
keywords:
  - adr
  - cli
  - filesystem
  - authoring
  - history
estimated_reading_time: 11
subsystems:
  - CLI
  - Filesystem
  - Versioning
  - Storage
---

## Decision summary

Status: Accepted; amends
[ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md);
amended 2026-12-27 by [ADR 0027](./0027-durable-public-object-profile.md);
amended 2026-12-29 by [ADR 0033](./0033-public-releases-and-local-history.md);
amended 2026-12-30 by [ADR 0035](./0035-collection-cli.md);
amended 2026-12-30 by
[ADR 0036](./0036-private-saves-and-adaptive-compression.md);
amended 2026-12-31 by [ADR 0039](./0039-independent-snapshot-shares.md);
amended 2026-12-31 by [ADR 0041](./0041-protected-storage-setup.md);
amended 2027-01-01 by [ADR 0049](./0049-public-direct-handoff.md)
(pending human approval);
amended 2027-01-01 by [ADR 0050](./0050-resuming-local-saves.md) (proposed)

**Start in the folder you already use.** Run `collective create` once.
Edit files with ordinary applications. From anywhere inside the folder,
`collective status` shows what would be saved and `collective commit`
records one edition of the whole folder on this computer. Use
`collective history` and `collective open --edition` to read an earlier
version without replacing today's work.

**Saving is not sharing.** No peer requests, serving, donations or
publication. To share one saved version without publishing a collection,
confirm `collective serve --edition <n>`. Joining someone else's
collection gives you a reader, not their working folder. An editable
copy starts a history of your own.

**Scope.** [Topic 022](https://github.com/timfpark/collective/issues/305)
decides the future command-line interface (CLI). Start with one author,
one ordinary folder and files suitable for a plaintext public edition.
No mount or running service required. This does not implement commands,
choose a disk store or freeze a format. The
[current preview](../../crates/collective-cli/docs/external/README.md#commands-and-exit-codes)
still has no edition history. It remains disposable, public, in memory
and limited to explicit loopback addresses on this machine. Reject private
and Tor-only inputs before dialing.

*The folder still has one local history. Under ADR 0033, publication
consumes a separate pending public commit, never the folder tip. A
separate grant can offer that release and its public proofs. Neither
form of `serve` below gains permission to serve commits or history.*

*ADR 0035 keeps whole-folder saves as the default. Later `--only` and
`--choose` select changes for one complete local edition, not a staging
area or a publication filter. `share --edition` is the preferred spelling
of `serve --edition`.*

*ADR 0036 keeps the public-only examples as a parallel baseline. New
general-purpose collections save privately by default. A saved-edition
share must refuse private editions. Making selected files public requires
a separate, explicitly reviewed public tree.*

*ADR 0039 allows independent offers once named sharing ships. Confirm
each saved public tree separately. Neither a later save nor withdrawal
of another offer changes that permission.*

*ADR 0041 adds a separate first-use question before the registration
examples below. Preparing storage does not register the folder, and
declining registration leaves a prepared store intact.*

*In ADR 0049's proposed direct mode, `share --publication` needs its
own confirmation for one public commit, its proofs and its verified
tree. Signing grants no access. Directory and `--edition` shares stay
tree-only and never expose local history or gain a wider route.*

*ADR 0050 proposes a new working copy from a verified backup of Sam's
own history. Give the folder a new identity but keep the saved editions
and their numbers. The next save builds on the recovered edition.
This is neither a files-only copy from a reader nor a way to rebind
a missing folder during discovery.*

## A volunteer's first correction

A volunteer wants to correct `1890` to `1891` and still be able to show
what the original said. Asking them to serve the folder twice would give
them two links, no saved history and an audience they never asked for.
The [interim observation](https://github.com/timfpark/collective/issues/209#issuecomment-8126069418)
motivates this design, not a claim that anyone has tried it.

| Task | Recommended action | What it means |
| --- | --- | --- |
| Start my collection | `collective create` | Use this folder. Leave the files alone. |
| Make a correction | Save in your usual editor | Change the working file, not a saved edition. |
| Check my work | `collective status` | Show the folder, changes, exclusions and sharing. |
| Save an edition | `collective commit "Correct the year on page 7"` | Keep the reviewed version here with a short note. |
| Find an edition | `collective history` | Show the saved numbers and notes, newest first. |
| Read an old page | `collective open --edition 1 page-07.txt` | Print that page. Do not change the folder. |
| Share a saved edition | `collective serve --edition 2` | Offer that edition's files only, after confirmation. |

Keep Git's distinction between working files, review, local history and
publication. Drop the separate list of staged changes: no `add`, branch,
remote, `HEAD` or Git installation. The trade-off is that all included
changes go into one edition. Finish or move unrelated work out first.

Reading an edition never switches the folder to it. To bring a passage
back, copy it into the editor, review and save a new edition. No choice
among `checkout`, `switch`, `restore` and `reset`.

### Start with an empty or existing folder

These are **design transcripts**, not instructions for the preview.
Start in `/work` with no sessions running. For a new folder:

```text
$ mkdir town
$ cd town
$ collective create
Start a local collection in /work/town (empty)? [y/N] y
No editions yet. Put your files here, then run collective status.
$ printf '1890\n' > page-07.txt
$ printf '1892\n' > page-08.txt
```

Instead, if `town` already contains those two files:

```text
$ cd town
$ collective create
/work/town contains page-07.txt and page-08.txt.
Start a local collection here? [y/N] y
Files unchanged. No editions yet. Try collective status.
```

Both starts continue here:

```text
$ collective status
Folder: /work/town | No editions yet
New: page-07.txt, page-08.txt | Left out: nothing
Sessions stopped | Serving: nothing | Donated: 0 B | Not published
$ collective commit "First transcription"
/work/town: add page-07.txt and page-08.txt. Keep both here? [y/N] y
Edition 1 saved on this computer only. 0 other copies confirmed.
```

`create` and `commit` are the only required Collective commands for
the first edition. For each correction only `commit` is required.
`status` is a read-only preview, not a prerequisite or a saved selection.
Each write shows its own proposal and needs confirmation.

### Correct page 7 offline

In `nano` change `1890` to `1891`, save and exit. Suppose you also put
a reminder in the wrong folder. Catch it in the review and move it out
without losing it.

```text
$ nano page-07.txt
$ printf 'Check the map\n' > notes.txt
$ collective status
Folder: /work/town | Last saved: edition 1
Changed: page-07.txt (1890 -> 1891) | New: notes.txt
Unchanged: page-08.txt | Left out: nothing
Sessions stopped | Serving: nothing | Donated: 0 B | Not published
$ mv -i notes.txt ../notes.txt
$ collective commit "Correct the year on page 7"
/work/town: change page-07.txt (1890 -> 1891), keep page-08.txt.
Save edition 2 on this computer? [y/N] y
Edition 2 saved on this computer only. 0 other copies confirmed.
```

### The same correction in a future virtual folder

Filesystem in Userspace (FUSE) could present the same edition 1 at
`/mnt/town`. Assume a writable local draft, not a joined reader. The
directory and page 7 are here; page 8 is listed but was never fetched.
Disconnect and make the same edit, this time without the reminder.

```text
$ cd /mnt/town
$ nano page-07.txt
$ collective status
Folder: /mnt/town | Last saved: edition 1
Changed: page-07.txt (1890 -> 1891) | Left out: nothing
Unchanged: page-08.txt (kept in the edition, unavailable offline)
Sessions stopped | Serving: nothing | Donated: 0 B | Not published
$ collective commit "Correct the year on page 7"
/mnt/town: change page-07.txt (1890 -> 1891), keep page-08.txt.
Save edition 2 on this computer? [y/N] y
Edition 2 saved on this computer only. 0 other copies confirmed.
Only page-07.txt is available offline.
$ collective open --edition 2 page-08.txt
Edition 2 lists page-08.txt. Not on this computer. Get it when online.
```

### Read both versions in either folder

Start another edit. Neither read should disturb it. The terminal shows
both streams. `open` writes only the exact verified file bytes to standard
output. Notices, prompts and errors go to standard error.

```text
$ printf 'Check the date\n' >> page-07.txt
$ collective history
2  Correct the year on page 7
1  First transcription
$ collective open --edition 1 page-07.txt
1890
Verified page-07.txt in edition 1.
$ collective open --edition 2 page-07.txt
1891
Verified page-07.txt in edition 2.
$ cat page-07.txt
1891
Check the date
```

## Which folder and which changes?

Bind `create` to the resolved current directory of the **caller**, by
location and directory identity. Keep the binding, exclusions, history
labels and recovery information in account-private storage outside the
content tree. Never import that storage, follow a link to it or accept
instructions from a file in a downloaded tree.

- In a subdirectory, select the one registered enclosing folder. Show
  its full path and the last saved edition. Review and commit the entire
  folder, including changes outside the subdirectory. Edition paths
  start at that root.
- Outside, `status` still reports account sessions and says
  `No working folder here`. Suggest changing directory or
  `collective create`. Commands needing a folder fail rather than
  guessing from a joined name, a running host or the last folder used.
- Reject overlapping registrations. On ambiguous, moved, replaced or
  inaccessible roots, including a missing mount, stop before writing.
  Show the conflicting locations when known. Return to the original
  folder or reconnect it and check `status`; never pick the nearest
  match or treat an empty mount point as a cleared collection.

Include regular files, hidden names and directories, even empty ones.
For your own folder, you can leave out an exact relative path and its
descendants at setup (`collective create --exclude notes.txt`). Keep
this boundary fixed. Show exclusions separately at review and confirmation;
never turn an exclusion into a removal. Do not guess from editor filenames
or Git settings.

Review against the last saved edition. Show additions, changes, removals
and what stays, with a short comparison for small text changes. Identify
binary changes by path and size. `commit` reviews a fresh snapshot, not
an earlier `status`. Recheck the folder, base edition and contents at
confirmation. If they changed, cancel and suggest `status`. Save only
the reviewed bytes; later edits stay pending. Declining never modifies
files. Reject unsafe names, collisions, symbolic links, special files,
incomplete scans and exceeded limits rather than skipping entries
([ADR 0018](./0018-read-only-filesystem.md#names-and-confinement)).

### Why start with ordinary folders?

An **ordinary folder** works with existing tools without a driver or
second copy to edit. It costs a complete scan and enough room for the
working set and saved versions. Propose a removal only after a successful
inspection of a previously included path's containing directory proves
it gone. Name removals explicitly at confirmation. An access error,
changing directory or failed read is not evidence of deletion.

A **managed checkout** could copy selected paths and remember which
ones came from which edition. It saves space on large collections but
requires a second inventory to distinguish deletions from paths never
copied. A **writable overlay** instead reads from a fixed edition on
demand and records writes and explicit removals locally. It avoids
copying the whole tree but needs a driver and recoverable draft storage.
Leave mounts and drivers to topic 024.

For either partial view, combine the recorded changes with the verified
original directory, **not** a listing of what's cached. Carry forward
unchanged references, including unfetched siblings. Only a deliberate
removal against a known entry can drop it. If page 7 itself or required
directory information is unavailable, fail the operation that needs it.
Report `Unavailable offline`, not an empty file or a missing name.
Ordinary online reads could fetch missing bytes; review and commit must
never do so.

## Starting from someone else's work

`join` stays read-only. A link or temporary local name gives no right to
edit the source or publish to it. Later, with a **durable** public reader
named `town` already joined, start an independent copy in an empty folder:

```text
$ mkdir /work/my-town
$ cd /work/my-town
$ collective create --from town
Copy page-07.txt and page-08.txt from town into /work/my-town? [y/N] y
Your copy is ready. No editions yet. The original is unchanged.
$ collective commit "Start my copy"
/work/my-town: add page-07.txt and page-08.txt. Keep both here? [y/N] y
Edition 1 saved on this computer only. 0 other copies confirmed.
```

Resolve the name once to the verified snapshot. Show the source, exact
scope and destination. Require every selected entry to be locally
available, readable, verified and safe to copy. Install the copy and
binding together or neither, never over existing files. If page 8 is
unavailable offline, leave the destination untouched. Explicitly obtain
the missing data for that same snapshot when online and retry.

For a large archive, select a complete subdirectory instead, for example
`create --from county/town`. That directory becomes the entire new
collection. Do not import the source's history, credentials, permissions
or publishing destination. Leaving the reader won't remove the copy.

## One history, not two

Use [ADR 0013's lifecycle](./0013-commit-history-edition-chaining-and-mutable-heads.md#offline-lifecycle-staged-drafts-local-commits-and-published-heads)
and the [host commit API](../../crates/collective-host/docs/external/commit.md):

1. The **working folder** is the mutable draft. `create` registers it,
   not a network identity. The
   [filesystem application](../../crates/collective-fs/docs/external/README.md)
   builds an immutable directory root `R1` from the reviewed files. Store
   changed objects locally, children first. The host need not understand
   filenames. A content identifier (CID) identifies exact stored bytes.
2. Call `Host::commit_edition` with `R1` as `data_root`, the message and
   no parents for the first commit `C1`. The correction `C2` links only
   to the new directory root `R2`. Its payload records `C1` as its single
   parent by bare CID. Pin each commit and record the **local tip** (newest
   local commit) by bare CID under a stable folder key in
   `collection.local_commits`. Further offline commits build on this
   pending tip, without advancing a published collection.
3. Use `walk_commit_history` locally, with bounded walks and remote
   fallback off. An unavailable parent is a gap, not the beginning of
   history. Edition numbers are stable local labels for commit CIDs,
   never renumbered or reused. Use `read_commit` with local-only access
   and resolve the requested path from its `data_root`. Verify raw bytes
   against each CID before parsing and check child links. Only a verified
   directory can prove a name absent. Never substitute a newer edition.

Cite `R1` and the path for exact content, or `C1` for the edition with
its history information. Neither means `latest`. Under the
[#217 history-independence rule](https://github.com/timfpark/collective/issues/217),
importing `1891` directly and correcting `1890` to `1891` must yield
identical public filesystem roots and reachable object bytes for the
same final paths, kinds, bytes and included metadata under one versioned
layout and encoding policy. The commits can differ: one has a parent and
the other does not. No such equality is required across policies or for
randomized encryption.

## What can others read?

Follow [ADR 0019](./0019-cli-sessions-and-hosting-consent.md): attach to
an explicitly started `collective host` or run standalone. Never start
a service. Keep account status, including owner, audience, listener,
donation and any separate share. Add folder information in the shell,
not at `reader>`. `status` never polls peers. Report `UNKNOWN` when
ownership is uncertain, not `Stopped` or `Serving: nothing`.
Keep `open <link> <path>`, `open <alias>/<path>` and `serve <directory>`
as snapshot commands; only the explicit `--edition <n>` form selects
local history.

| Action | Example status | What changed |
| --- | --- | --- |
| Save in the editor | `Changes not in edition 1` | Working files only. |
| Commit locally | `Edition 2 saved here. Not published.` | No listener, announcement, donation, peer traffic or change to any existing share or published edition. |
| Confirm standalone `serve <directory>` | `Serving town to anyone on this machine until the serve terminal closes` | Only the confirmed directory snapshot, not later edits or history. `unserve` stops delivery, not copies already made. |
| Confirm standalone `serve --edition 2` | `Serving edition 2 of town to anyone on this machine until the serve terminal closes` | Only edition 2's verified file tree (`R2`), not uncommitted edits, exclusions, commit notes or earlier editions. |
| Authorized `publish` later | `Edition 2 announced. 0 other copies confirmed.` | Followers can learn which edition to request. An announcement does not prove anyone holds the files. |
| Receive confirmations | `2 other libraries confirmed the update. 1 confirmed the entire edition.` | Count only the exact data each peer verified and flushed to durable storage. |

`serve <directory>` reviews the actual directory on disk, **not** the
last commit. Its preview includes hidden files; do not rely on edition
exclusions to protect a directory share. Inside a working folder,
`collective serve --edition <n>` reviews saved edition `<n>` from local
history instead. `<directory>` and `--edition <n>` are mutually
exclusive, and bare `collective serve` fails with a hint showing both
forms rather than guessing between working files and the latest commit.

`serve --edition <n>` serves only that edition's immutable directory
root (`R_n`) and its reachable file objects. Both forms of `serve` use
[ADR 0019's consent rules](./0019-cli-sessions-and-hosting-consent.md)
for each [independent offer](./0039-independent-snapshot-shares.md).
For durable snapshots both use
[ADR 0027's versioned link](./0027-durable-public-object-profile.md#two-public-links-no-automatic-upgrade),
not the preview link. Neither serves the `Commit` object (`C_n`),
commit notes, parent references or earlier editions, even if a peer
knows their CIDs. Serving a `Commit`
object (`C_n`) for history-bearing citations is deferred to a separate
decision so sharing one edition cannot accidentally expose earlier
drafts or notes.

Resolve `--edition <n>` locally without peer fetches and verify every
reachable directory and file object before offering confirmation. If any
entry in the edition is missing locally (such as an unfetched sibling in
a future partial folder), fail closed without opening a listener, name
the unavailable paths and tell the caller to obtain them when online and
retry. Review the edition number or folder, every included name, size,
audience and owner lifetime before confirming. A host keeps the share
after the calling shell exits. Neither serving nor stopping rewrites
history.

A [living collection](../../crates/collective-host/docs/external/collection.md)
has a separate `CollectionId`, policy and signed pointer to the latest
edition (`SignedHead`). Neither form of `create` grants this authority.
Only an explicitly bound folder can offer `collective publish`. Confirm
the saved edition, destination and audience. Never include unsaved edits.
Online, refresh and verify the collection's policies and heads before
signing. Stop on a stale base, conflict or insufficient publisher
authority. Keep local work for review; never force an update.

`publish_head` rechecks the successor, exact pending tip and ancestry,
consumes that tip and flushes the head locally **before** advertising.
Keep the folder's saved base even after publication. A delivery failure
does not undo that flush: report `Signed here. Delivery not confirmed.`

Count distinct other peers' matching durable confirmations of **head
and target** separately from confirmed correction objects. Neither
proves a complete copy without verification and flush of every reachable
object. Followers distinguish `latest_verified_head` from
`active_readable_head`: keep reading the previous edition until the
new target passes validation.

## What survives a restart?

Editor-saved files follow the ordinary filesystem's guarantees. Unsaved
editor buffers are not covered. A future overlay must preserve its
acknowledged draft writes and removals across restart. Closing a terminal,
stopping a host or rebooting must not erase the working folder, its
binding or saved editions. Nor does restart restore sharing consent.

Keep each local edition until explicitly released. Pinning `C2` does
**not** retain `C1`. Protect the commit, paths, data and metadata needed
to reopen each saved version. For a partial folder, guarantee only the
retained paths and report that limit. Check space before accepting a save;
never evict earlier editions to fit.

Serialize saves for a folder. Require a recoverable transition from the
expected base to the new edition. Report success only after the objects,
pins, pending tip and recoverable folder state have crossed the
[`LocalStore::flush` barrier](../../crates/collective-storage/docs/external/README.md#store-data-locally).
The host's commit flush alone does not coordinate an editor or recover
folder metadata.

| Result | Recovery |
| --- | --- |
| `Nothing changed` | No new edition. Show the last number, or suggest adding files to a new empty folder. |
| `Unavailable here` or `Permission denied` | Name the blocked path. Obtain the missing content or access and review again. Never omit it silently. |
| `Not saved: disk full` or failed write | Keep edits and the prior edition. Free space or repair storage, then check `status`. |
| `Another edition was saved first` | Stop. Inspect `history` and compare with the newer edition before reapplying changes. No automatic merge. |
| Interrupted save or uncertain flush | On restart verify the recorded outcome: old edition with edits pending, or the complete new save with later edits pending. Check `status` and `history` before retrying. If indeterminate, block writes for recovery; never replay blindly. |

This requires a
[crash-tested persistent store](./0025-local-storage-and-crash-consistency.md)
with [at-rest protection](./0012-threat-model-and-privacy-goals.md) and
approved durable object, filesystem and commit formats. An in-memory
flush cannot make data survive a process exit. Apply
[ADR 0004's release gates](./0004-implementation-language-and-stored-formats.md#when-a-specification-is-ready-for-durable-data),
including published specifications, vectors and independent verification.
Never persist or promote preview objects or draft identifiers. Start
from original files, not a preview cache.
[#218](https://github.com/timfpark/collective/issues/218) decides the
filesystem layout. [#363](https://github.com/timfpark/collective/issues/363)
covers migration and preview retirement.

## Follow-up for human triage

After merge, consider these separately. This decision does not queue work.

| Work | Depends on | Check |
| --- | --- | --- |
| A. Folder discovery and review | This decision | Nested paths, exclusions, link swaps, failed scans and deliberate removals in disposable fixtures. |
| B. Recoverable local save | Durable formats including #218 and a persistent store | Interrupt each write and flush; reopen both versions and preserve later edits. |
| C. Single-author commands and help | A and B | Repeat the ordinary transcript across processes offline. Check exact output bytes, `serve --edition` snapshot isolation, unchanged shares and zero peer requests. |
| D. Independent copy | C and a durable joined reader | Refuse incomplete imports and occupied destinations. Prove the source and its permissions never change. |
| E. Partial-folder comparison | C and a topic 024 adapter | Repeat the correction offline. Keep the unfetched sibling, refuse incomplete `serve --edition` shares and drop only a deliberately removed entry. |

Defer multi-writer merges, private authoring, commit-object serving,
network rollout, new codecs and mounts. The decision needs neither
layout experiment results nor a completed trial. It does not activate
Stage 4.

Give first-time volunteers the two pages and a stray note, **not** these
commands. Ask them to save the pages without the note, correct the year
offline, restart, and show both years without losing a third edit. Then
offer a read-only link and ask for an independent correction. Observe
mistakes, recovery and requests for help. Ask which folder was affected,
what survives shutdown, why page 8 might not open, who can see the
correction and what would prove another complete copy. These are future
questions, not results from five participants. Leave
[#209](https://github.com/timfpark/collective/issues/209) open for its
human facilitator.
