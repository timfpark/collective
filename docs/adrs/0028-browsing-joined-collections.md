---
title: Browsing multiple joined collections
description: How to compare public snapshots without changing what you share or which edition a path selects.
author: Collective contributors
ms.date: 2026-12-31
ms.topic: reference
keywords:
  - adr
  - cli
  - filesystem
  - readers
  - aliases
estimated_reading_time: 10
subsystems:
  - CLI
  - Filesystem
  - Docs
---

## Decision summary

Status: Accepted; amends
[ADR 0019](./0019-cli-sessions-and-hosting-consent.md);
amended 2026-12-30 by [ADR 0035](./0035-collection-cli.md);
amended 2026-12-30 by [ADR 0037](./0037-fixed-and-following-readers.md);
amended 2026-12-31 by [ADR 0039](./0039-independent-snapshot-shares.md);
amended 2026-12-31 by [ADR 0045](./0045-joined-snapshot-membership.md)

**Join several snapshots under one owner.** Give each snapshot's verified
root directory a temporary local name (an **alias**). `collective ls`
lists those names without asking peers. `collective open town/page-07.txt`
reads from one snapshot. Never search other collections for a match.
`collective leave town` closes only that reader.

**Keep one explicitly started foreground host or one standalone reader
prompt, never a background service.** The prompt can add another join
without moving the reader. Keep at most one separately confirmed share
in the eight-join control. Reading grants no right to serve, publish or edit.

**Scope.** [#426](https://github.com/timfpark/collective/issues/426)
changes the command-line interface (CLI) design, not the
[current single-reader preview](../../crates/collective-cli/docs/external/README.md#join-a-draft-public-snapshot).
Keep the preview public, in memory, on explicit same-machine loopback
addresses only, with 0 B donated. No persistent joins, new link or object
formats, mounts, private authoring or wider network access.

*ADR 0035 adds `join --as` and local `rename` and shortens default
notices. It preserves the snapshot binding, navigation from `[/] reader>`,
independent `leave` and resource limits here. It adds no subscription.*

*ADR 0037 keeps temporary snapshots distinct from saved living joins.
For a living link, compare collection identity and reader choice, not
directory CIDs. Each read still selects one immutable root.*

*ADR 0039 replaces the single-share status and withdrawal rules below
when named sharing ships. The offers share one separate 16 MiB store,
never the reader cache. Reader limits, aliases and `leave` are unchanged.*

*ADR 0045 separates temporary membership from active reads, cached
bytes and retained copies for an opt-in comparison. Keep the eight
slots and controls below until the evidence supports a change and a
human approves it.*

## Comparing two pages

Both the town archive and the music library have a `page-07.txt`.
Today even a second, differently named join requires leaving the first
reader and losing its cache. A one-shot read helps only if you already
know the path. Keep the two directories separate and put a read-only
list of local names **above** them. This list has no stored object,
content identifier (CID) or place in either archive.

Both transcripts below are **proposed, not current commands**. Each
`<...-link>` stands for one complete draft public link. `T`, `M` and `S`
abbreviate the full root CIDs identifying the exact town, music and
notices snapshots. The two top-level pages contain `1890` and `Waltz`.
The band's page inside `town/music` contains `Band`. All three end in
a newline. The examples combine both output streams and omit repeated
network notices. Cache counts are illustrative.

### Foreground host

In terminal A, start the owner. It stays in the foreground and reports
activity counts, not names, links or file contents.

```text
$ collective host
DRAFT PUBLIC | Foreground host. Ctrl-C here or collective stop to exit.
Donated: 0 B | Peer listener: none | Serving: nothing
```

In terminal B on the same account, first confirm a separate share. The
two links to read came from other accounts on this machine.

```text
$ collective serve ./notices
DRAFT PUBLIC | Attached to host | Direct (loopback only; not anonymous)
Snapshot: /work/notices (1 file, 5 B): hours.txt
Anyone on this machine can read it. Closing this tab will NOT stop sharing.
Share until collective unserve or the foreground host exits? [y/N] y
<notices-link>
$ collective ls
No collections joined. Try collective join '<link>'.
$ collective join '<town-link>'
Joined town at T (root verified). Reader only. Still serving 1 snapshot.
$ collective ls
town
$ collective join '<music-link>'
Joined music at M (root verified). Reader only. Still serving 1 snapshot.
$ collective ls
music
town
$ collective ls town/archive
notes.txt
$ collective open town/page-07.txt
1890
VERIFIED town/page-07.txt against T (5 B)
$ collective status
DRAFT PUBLIC | Owner: foreground host | Control: this account only
Readers: 2 joined, 0 joining, 0 leaving | 8 slots
music at M | root verified | 160 B cached
town at T | root verified | 640 B cached
Reader cache: 800 B / 16 MiB | evictable RAM
Offline copies: none | Donated: 0 B | Announcing: no
Network: Direct (loopback only; not anonymous)
Serving: notices at S (confirmed) until unserve or host exit
Peer listener: 127.0.0.1:49154 | anyone on this machine
$ collective leave town
Left town. Still serving notices at S.
$ collective ls
music
$ collective open music/page-07.txt
Waltz
VERIFIED music/page-07.txt against M (6 B)
```

Bare `collective ls` takes a local snapshot of the joined names. Print
one alias per line in unsigned byte order, even for one join. With none,
succeed with empty standard output (stdout) and a hint on standard error
(stderr). Use `collective ls town` to list the actual town directory.
Joined paths in the shell always start with an alias, regardless of
the prompt location.
`open <link> <path>` remains a separate temporary read, not a join.

### Standalone

On a fresh run without a host, the first `join` owns the whole reader
list. The location in brackets belongs to this prompt alone. Paste a
second link directly at `reader>` without shell quotes. No second
terminal, new process or transfer of ownership is needed.

```text
$ collective join '<town-link>'
DRAFT PUBLIC | Standalone reader | Direct (loopback only; not anonymous)
Joined town at T (root verified). Donated: 0 B | Serving: nothing
Try: open town/page-07.txt
[/] reader> help
join <link>      Add a collection here without changing location.
ls [path]        List joins at / or entries in a directory.
cd <directory>   Enter a directory. Use cd / to return to the joins.
open <path>      From / use open town/page-07.txt.
                 After cd town use open page-07.txt.
status           Show readers, cache and sharing.
leave [alias]    Leave a named collection or the current one.
help             Show these commands.
[/] reader> ls
town
[/] reader> cd town
[/town] reader> ls
archive/
music/
page-07.txt
[/town] reader> open page-07.txt
1890
VERIFIED town/page-07.txt against T (5 B)
[/town] reader> cd archive
[/town/archive] reader> join <music-link>
Joined music at M (root verified). Reader only.
[/town/archive] reader> ls
notes.txt
[/town/archive] reader> cd /
[/] reader> ls
music
town
[/] reader> cd town
[/town] reader> open music/page-07.txt
Band
VERIFIED town/music/page-07.txt against T (5 B)
[/town] reader> leave
Left town.
[/] reader> open music/page-07.txt
Waltz
VERIFIED music/page-07.txt against M (6 B)
[/] reader> leave music
Left music. Standalone reader closed.
```

Start at the virtual root `/` even with one join. The suggested first
`open town/page-07.txt` and `ls town` still work. To use
[today's shortcuts](../../crates/collective-cli/docs/external/README.md#reader-commands)
like `ls archive` and `open page-07.txt`, first `cd town`. Teach this
in `help` rather than changing the meaning of a path on the second join.

At `/`, the first name selects an alias. Inside, **every** component
is relative to the displayed directory. In `town`, `music` means a
child of `town`. If that lookup fails, never retry at the alias `music`.
`ls` and `open` never move the prompt. Change location only after `cd`
verifies the target directory. `cd /` is a local reset, the sole
exception for a leading slash. It selects the list, not an operating
system path, a parent of the snapshot or a new permission.

## Which bytes does a name select?

1. **Check the whole link and policy** in the client and owner before
   lookup, dialing or connection reuse. Keep
   [ADR 0019's draft restrictions](./0019-cli-sessions-and-hosting-consent.md#a-narrow-draft-exception):
   one explicit `127.0.0.1` or `[::1]` address and port. Reject private,
   living, Tor-only, mixed or malformed inputs without dialing or echoing
   them. No discovery, name resolution, redirects or fallback.
2. **Verify before binding.** For a new root, check local bytes first,
   then only its supplied peer. Verify the exact bytes against the CID
   before parsing. Require a supported public directory with valid names,
   schema and matching visible child links. Fetch no children. Have an
   attached client check the result before committing, without an extra
   user prompt. Bind the alias, root and hint together. Show the chosen
   name and full CID to the caller.
3. **Resolve once.** Capture the particular join, root and relative path
   at dispatch. Apply [ADR 0018](./0018-read-only-filesystem.md#names-and-confinement)
   to the entire path inside that root before lookup. Include the prompt's
   current directory in the 64-component and 4,096-byte limits. Reject
   absolute paths, drive prefixes, empty components, backslashes, `.` and
   `..`. Never normalize, follow links or pass these names to the operating
   system. Cite the root CID and relative path, not the alias or location.

Use [ADR 0011's local names](./0011-user-walkthrough-and-day-1-day-2-workflows.md).
The checked link label is a suggestion, not an identity or permission.
Compare occupied aliases without ASCII case distinctions but require the
displayed spelling for lookup. Serialize name allocation at the owner.

| Input | Result |
| --- | --- |
| Two sources suggest `town` for distinct roots | Keep `town`. Choose the first free `town-2`, `town-3`, etc. Shorten the stem to keep the suffix within the existing 32-byte alias limit. Never replace or renumber a join. |
| Repeat a link to an active root | Report `Already joined` with its alias and CID, even at capacity. No dial, new slot or source change. A different label or peer for that CID also leaves the original hint in place. Say so; leave and rejoin to change it. |
| Two editions of the same collection | Different directory CIDs get independent joins, for example `town` and `town-2`. Neither follows updates or implies which edition is newer. |

For each required object, try the cache first and verify the exact bytes
against the expected CID before parsing. Listing checks directory
metadata, not the listed children. Only a verified parent proves a name
absent (exit `3`). Missing directory data or an unfetchable listed file
is unavailable (`4`), not absent. Keep
[the distinct failures](./0019-cli-sessions-and-hosting-consent.md#verified-output-and-recoverable-failures)
for invalid paths (`2`), unsupported formats (`5`), corrupt bytes (`6`)
and inconsistent verified objects (`7`). Never try another join's peer.
Emit no partial listing or file on verification failure. `open` writes
only complete verified file bytes to stdout. Prompts, help, notices,
verification and errors go to stderr.

## Reading status and bounding memory

`status`, alias listings and `help` never poll peers, even after eviction.
Read the status lines as follows:

- **Owner and readers:** identify the foreground host or the standalone
  `join` and `serve` terminals separately. Only this account controls
  them. Count active, preparing and closing readers separately. Only
  active joins appear by name. `root verified` records the check at join,
  not current availability, publisher identity or completeness. Omit
  reader addresses.
- **Cache:** show each join's currently cached bytes and the shared
  total below. Neither means an offline copy, donated space or a share.
  No announcements. The network line describes the permitted transport,
  not a successful connection.
- **Serving and listener:** show nothing and no listener, a pending
  unconfirmed request with no listener, or the one confirmed snapshot,
  root, audience, endpoint and lifetime. Only `serve` after review and
  explicit consent can open that listener. Its separate store supplies
  only the approved tree, never reader data, even for matching names
  or CIDs. `unserve` stops just that share.

Use **eight reader slots per account**, including reservations and
readers still closing. Allow one new join to verify at a time and two
concurrent joined reads across all aliases, so one slow read need not
block comparison. Refuse excess work before dialing (`Busy` or
`Reader limit reached`, exit `1`). Keep local control available.

Keep **16 MiB total**, not 16 MiB per join, for verified raw objects
including roots. Charge each CID once globally. A join counts each
resident object it has used once, so the lines can overlap. Reuse bytes
only by the expected CID on a separately checked path, never by filename.
On insertion, evict least recently used objects across all joins, including
roots, skipping objects in use. Update all affected counts together.
Never evict a join or its location. A large read can make another reader
fetch again. If too few bytes are evictable, finish a verified read
without caching the new object.

Stage a join separately. Before committing, ensure the root fits after
eligible evictions or fail busy without evicting anything. A failed or
cancelled join releases its reservation and temporary data. It binds no
name and changes no other reader, prompt location or share. A failed
first standalone join returns to the shell.

The cache limit is not total process memory. Exclude the share's separate
16 MiB store and temporary one-shot reads. Bound work buffers per operation
by the [draft object limits](../../spec/formats/draft-object-v0.md#12-normative-draft-object-v0-bounds-and-canonical-summary)
(4 MiB raw, 16 MiB decoded) and the
[file limit](./0018-read-only-filesystem.md#limits-for-the-first-draft)
(256 MiB before output).

## Leaving, interruption and restart

Choose the owner once through
[account-private control](./0019-cli-sessions-and-hosting-consent.md#which-process-owns-the-work).
Attach to an explicit host if running. Start standalone only on confirmed
host absence. Never transfer sessions between the two modes.
While a standalone reader owns the list, another shell can list, read,
check status or leave through it. Reject a second shell `join` and point
to `join <link>` in the owning prompt. Never start a host over standalone
sessions. A standalone `serve` can run in its own terminal.

- `leave <alias>` always names a join, not a directory. Bare `leave`
  works only inside a collection at the prompt. At `/` require a name
  even with one join (`2`). An unknown alias reports `Not joined` (`1`)
  without changing anything. A failed prompt action shows its code and
  leaves the prompt usable.
- Stop admitting work for the selected join. Cancel and drain its reads
  before acknowledging or reusing its alias. Discard late replies, cache
  writes and location changes. A result already handed to a caller still
  belongs to the old root. Release only that join's name, hint, connections
  and cache claims; discard objects no remaining reader uses. A reused
  alias gets a fresh binding. Never resolve an old operation against it.
- Leaving another collection preserves the prompt location. Leaving
  the current one, even from another shell, discards pending input for
  that location and returns to `/`, never to a survivor. The last leave
  ends standalone `join` including any pending addition, not a host or
  share. An idle host still reports its ownership and zero joins.
- Closing a client tab leaves successful joins with the host. Interrupting
  a client cancels just its operation (`130`). End of input closes the
  whole standalone prompt. Ctrl-C, terminal loss or owner exit releases
  everything **that process** owns, including all joins and any host-owned
  share, never a separate standalone share.
- `collective stop` ends the account's host or all standalone sessions.
  Cancel pending work and wait for connections and control endpoints to
  close. Only confirmed absence means `Stopped`. Uncertain ownership or
  a lost acknowledgement means `UNKNOWN: check the owning terminal`
  (`1`). Check `status` before retrying. Never replay, take over or
  assume a failed connection means absence. Restart empty, without
  restored joins, hints, cache, location, listener or consent.

## Why not require aliases on every command?

`open town/archive/notes.txt` is unambiguous and convenient in scripts.
Keep that rule in the shell. Repeating a long prefix for every nearby
page is tedious at a prompt. A visible location shortens those reads at
the cost of tracking it through failures and leaves. Starting at `/`
costs one `cd` for shortcuts but avoids guessing from the number of joins
or hiding real directories when a new alias arrives.

## How to check the decision

**Uncoached task.** Give readers two links and a running notices share.
Ask them to compare page 7 in both archives, find the town band's page,
close just the town archive and show what remains readable and by whom.
Give no commands. Compare alias-only and navigable prompts, varying which
comes first. Record wrong turns, help requests, recovery and whether
readers can identify the source of each page and predict what closing
each terminal will stop. These are proposed trials, not results.

Split implementation into three small changes in `collective-cli`:

1. **Session ownership and cache.** Exercise duplicate and competing
   joins, slot exhaustion, shared CIDs, eviction and cancellation. Delay
   a reply, leave and reuse the alias for another root. Check that the
   late reply has no effect, the byte counts are exact and a simultaneous
   read of the other collection completes.
2. **Shell and prompt.** Add local listings, status, prompt joins,
   navigation and contextual help. Cover zero, one and many joins, the
   single-reader transition, child/alias collisions, invalid paths and
   external leave while the prompt is idle.
3. **Real processes.** Extend the
   [walkthrough](../../crates/collective-cli/tests/walkthrough.rs) in
   both modes. Observe two loopback sources with the overlapping names
   above and a third, confirmed share. Check root-only joins, zero peer
   requests for local commands, exact stdout and root receipts on stderr.
   Disconnect one source, corrupt a response and fail a new join. Check
   absence versus unavailability, no wrong-root retry and no leaked bytes.
   After leaving `town`, read `music` and independently fetch `S`, but
   not a reader-only object, from the listener. Check lost control,
   owner exit, stop and empty restart.

Keep [#353](https://github.com/timfpark/collective/issues/353)'s working
folder status separate from account sessions. The durable public reader
in [#357](https://github.com/timfpark/collective/issues/357) can proceed
independently. Select its [versioned link](./0027-durable-public-object-profile.md#two-public-links-no-automatic-upgrade)
and verifier separately, never by upgrading a draft join.
[#361](https://github.com/timfpark/collective/issues/361) owns confirmed
saved-edition sharing. [#332](https://github.com/timfpark/collective/issues/332)
can resolve one verified source for an [independent copy](./0023-working-folders-and-local-editions.md#starting-from-someone-elses-work);
joining creates neither a working folder nor permission to change the source.
