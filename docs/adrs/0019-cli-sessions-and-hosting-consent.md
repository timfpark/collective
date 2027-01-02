---
title: CLI sessions and explicit hosting consent
description: How to read or share directly, or keep a visible foreground host for repeated commands.
author: Collective contributors
ms.date: 2026-12-31
ms.topic: reference
keywords:
  - adr
  - cli
  - consent
  - hosting
  - onboarding
estimated_reading_time: 12
subsystems:
  - Storage
  - Filesystem
  - Networking
---

## Decision summary

Status: Accepted; amends
[ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md);
amends [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md);
amended 2026-12-28 by [ADR 0028](./0028-browsing-joined-collections.md);
amended 2026-12-30 by [ADR 0035](./0035-collection-cli.md);
amended 2026-12-30 by [ADR 0037](./0037-fixed-and-following-readers.md);
amended 2026-12-31 by [ADR 0039](./0039-independent-snapshot-shares.md);
amended 2026-12-31 by [ADR 0041](./0041-protected-storage-setup.md);
amended 2027-01-01 by [ADR 0049](./0049-public-direct-handoff.md)
(pending human approval)

**Use one `collective` executable. Never start a background service.**
Commands attach to the account's explicitly started `collective host` if
it is running. Otherwise they run in the invoking process:

- **One terminal:** `open <public-link> <path>` reads a verified file and
  exits. `join <link>` stays open for browsing. `serve <directory>` stays
  open to share one confirmed snapshot. Nothing outlives its owner.
- **Repeated use:** `collective host` occupies a terminal and shows live
  activity. Commands in another shell return to that shell. The host owns
  the reader and any confirmed share until withdrawn or the host exits.
  Ctrl-C in the host terminal or `collective stop` ends both.

**Reading does not make you a provider.** Starting a host grants no
permission to serve. Start with **0 B donated**, an evictable cache, no
peer listener, no announcements and no re-serving. A storage limit is a
ceiling, not permission to fill it. Keeping a file offline, donating space
and serving bytes each need their own consent.

**Scope and exception.** This specifies the command-line interface (CLI),
not a shipped feature. Permit draft objects outside simulation only for a
disposable, public preview in memory. Require explicit peer addresses on
this machine's loopback interface. Reject private and Tor-only inputs
before dialing. Durable readers still reject drafts. This changes no
stored format and does not activate Stage 4.

*ADR 0028 replaces the one-reader limit and the corresponding prompt,
cache and `leave` rules below. One owner can keep several joined snapshots.
The single-share limit, explicit consent and draft exception stand.*

*ADR 0035 teaches `share` and `unshare`, keeping `serve` and `unserve`
compatible. Show what remains after each action. Naming a share does
not permit a second one or change who owns it.*

*ADR 0037 lets a durable reader save a collection choice, not a running
session. A separate rolling pin can replace one offline copy within an
explicitly approved limit. Fixed pins and the draft exception stand.*

*ADR 0039 replaces the one-share limit below when named controls ship.
The explicit host or first standalone share terminal owns up to four
separately confirmed offers. Closing that owner ends all its offers.
The draft exception and the separation from reading stand.*

*ADR 0041 adds a standalone storage owner to `status` and `stop`.
A foreground host opens protected storage only on demand. Starting
the host and using the preview still require no store or key service.*

*ADR 0049 proposes one exception for a separately selected public
prototype. Confirm a publication share before a foreground host may
accept reads from a second computer on the approved route. Restart
restores no permission. The preview and snapshot shares stay on loopback.*

## Two different requests

The [Freenet discussion](https://news.ycombinator.com/item?id=51052051)
illustrates two reasons not to try a reader: worry about
[hosting material you did not choose](https://news.ycombinator.com/item?id=51060525)
and [being unable to stop serving](https://news.ycombinator.com/item?id=51055161)
without removing the software. Treat these as user concerns, not claims
about another product. Storing something unreadable is still storing it.
Closing a window is useful only if you know which window owns the work.

A librarian wants to offer one folder. A visitor wants to read one page.
Both should be able to tell **what is running, what others can fetch and
how to stop it** without inspecting processes or deleting their files.
Someone doing this every day also wants to reuse a verified directory
across ordinary shell commands without keeping a reader prompt open.

## One directory, one link

These are design transcripts. The example package installs just `collective`
per user. The librarian and visitor use separate accounts on the same
machine. They share neither installation nor local state. `R` abbreviates
the full root content identifier (CID), a hash identifying the snapshot.
The link illustrates the visible draft warning and bundled peer address,
not a new link encoding. The terminal shows both output streams.

### Librarian without a running host

```text
$ winget install --scope user Collective.Preview
Installed collective. No service installed or started.
$ collective serve ./town
DRAFT PUBLIC | Network: Direct (loopback only; not anonymous)
Snapshot: C:\Library\town (1 file, 5 B): page-07.txt
Anyone on this machine could read it.
Share this snapshot until stopped or this terminal closes? [y/N] y
Serving town at R. No live updates. Ctrl-C or collective stop to end.
collective://public/R?draft=1&name=town&peer=127.0.0.1:49152
```

Show the resolved directory, contents including hidden files, size,
audience and lifetime **before** listening. Declining, an unreadable or
out-of-scope entry, or exceeding the memory bound fails closed: no partial
share, listener or link. Never follow a link outside the directory. Serve
only objects in the confirmed snapshot, even if a peer knows the CID of
another local object. No uploads, live filesystem access, sibling folders,
reader cache or subsequent edits. To share a change, withdraw the old
snapshot and serve again.

### Visitor

The visitor starts with no executable, identity, settings, host or cache.
Under the [step rubric](./0008-scorecard-for-evaluating-changes.md#8-ease-of-use)
count **1** install, **2** receive and copy the librarian's one public link,
**3** join, **4** open and view the file. The verified directory supplies
the suggested path. No second string, setup command, second terminal,
mount, storage choice or listing is needed.

```text
$ winget install --scope user Collective.Preview
Installed collective. No service installed or started.
$ collective join 'collective://public/R?draft=1&name=town&peer=127.0.0.1:49152'
DRAFT PUBLIC | Network: Direct (loopback only; not anonymous)
Joined town at R (root verified). Reader only: 0 B donated, not serving.
Try: open town/page-07.txt
reader> open town/page-07.txt
DRAFT PUBLIC | Network: Direct (loopback only; not anonymous)
1890
VERIFIED town/page-07.txt against R (5 B)
```

`reader>` is the still-running `join`, not a shell to start separately.
Here the file contains `1890` and one line feed. Verification means the bytes
match the root in the supplied link, **not** that the librarian is trusted,
that this is the latest version or that any other copy exists.

After the first read, the visitor can explore, check participation and
leave. The librarian is still serving.

```text
reader> ls town
DRAFT PUBLIC | Local cache; 0 peer requests
page-07.txt
reader> status
DRAFT PUBLIC | Standalone reader: town at R
Cache: evictable RAM only | Offline copies: none
Donated: 0 B | Peer listener: none | Announcing: no | Serving: nothing
reader> leave town
Left town. Reader closed; name, hints and cache discarded.
$ collective status
Stopped. No peer listener. No automatic start.
$ winget uninstall --scope user Collective.Preview
Removed collective.
```

### Alternative: read a known path once

Instead of joining, a visitor who already knows the path can paste the
same public link (abbreviated below) directly into `open` after install:

```text
$ collective open '<public-link>' page-07.txt
DRAFT PUBLIC | Standalone | Network: Direct (loopback only; not anonymous)
1890
VERIFIED page-07.txt against R (5 B)
$ collective status
Stopped. No peer listener. No automatic start.
```

Resolve the path **within the linked snapshot**. Verify the root, path
and file just as for a joined read. Discard the temporary state on success,
failure or interruption. This form never creates or replaces a join, even
when run through a host. The four-step walkthrough uses `join` so a visitor
need not obtain a path separately.

### Librarian stops sharing

From another shell **of the librarian's account**:

```text
$ collective status
DRAFT PUBLIC | Standalone serve: town at R on 127.0.0.1:49152 until stopped
Control: this account only | Donated: 0 B | Announcing: no
$ collective stop
Stopped. Peer listener and connections closed; snapshot discarded.
$ collective status
Stopped. No peer listener. No automatic start.
$ winget uninstall --scope user Collective.Preview
Removed collective.
```

The original `serve` returns to its shell. Ctrl-C there would have stopped
sharing without a second shell or uninstall. Removing the package is
optional, **not** the stop mechanism. Stop and check first; deleting a
binary need not terminate a running process. There is no separate daemon,
startup registration or privileged helper to remove.

## An optional foreground host

Here a librarian checks her own public link using two Terminal tabs on a
Mac. In **tab 1** she explicitly starts a host. It does not detach, open
a peer port, contact peers or restore previous permissions.

```text
$ collective host
DRAFT PUBLIC | Foreground host. Ctrl-C here or collective stop to exit.
Control: this account only | Donated: 0 B | Announcing: no
Peer listener: none | Serving: nothing
```

In **tab 2**, under the same account, every command returns to the shell.
Resolve `./town` relative to the **caller's** directory. Confirm the
snapshot and its longer lifetime in this tab before the host listens.

```text
$ collective serve ./town
DRAFT PUBLIC | Attached to host | Direct (loopback only; not anonymous)
Snapshot: /Users/alice/Documents/town (1 file, 5 B): page-07.txt
Anyone on this Mac could read it. Closing this tab will NOT stop sharing.
Share until collective unserve or the foreground host exits? [y/N] y
Serving town at R. No live updates.
collective://public/R?draft=1&name=town&peer=127.0.0.1:49152
$ collective join 'collective://public/R?draft=1&name=town&peer=127.0.0.1:49152'
DRAFT PUBLIC | Attached to host | Direct (loopback only; not anonymous)
Joined town at R (root verified). Try: collective open town/page-07.txt
$ collective ls town
DRAFT PUBLIC | Local cache; 0 peer requests
page-07.txt
$ collective open town/page-07.txt > copy.txt
DRAFT PUBLIC | Attached to host | Direct (loopback only; not anonymous)
VERIFIED town/page-07.txt against R (5 B)
$ collective leave town
Reader closed. The host is still serving town.
$ collective status
DRAFT PUBLIC | Foreground host | Reader: none | Serving town at R
Peer listener: 127.0.0.1:49152 | Donated: 0 B | Announcing: no
$ collective unserve
Snapshot discarded. Peer listener closed. Foreground host still running.
```

Meanwhile **tab 1** shows activity as it happens. The librarian ends the
host there with Ctrl-C:

```text
Sharing confirmed: 1 snapshot | Direct (loopback only)
Reader joined: root verified
Peer read served | 5 B file verified by local reader
Reader left | Still serving 1 snapshot
Sharing withdrawn | Peer listener closed
^C
Stopped. Connections closed; session state discarded.
```

Send live startup, consent, transfer, error and shutdown notices to
standard error (stderr) only. Report activity and counts, not file bytes,
paths, links, keys, CIDs, peer addresses or rejected input. Keep no log
on disk. The calling tab receives its own results and diagnostics; the
host log is not a second copy of command output.

## Which process owns the work?

Use **private local inter-process communication (IPC)**, an operating-system
channel restricted to the owning account, not a network port. Select the
owner once, before doing the work:

- **Explicit host running:** Attach. `join` establishes the reader in the
  host instead of opening `reader>`. An attached `serve` authorizes only
  the snapshot shown to the caller, not access to a live directory.
- **No host:** Run standalone. Another shell can still use IPC to control
  a standalone `join` or `serve`. `ls town` and `open town/page-07.txt`
  require an active reader; without one, report `Not joined` and suggest
  `join` or a one-shot read. Do not infer a link from a name.
- **Uncertain ownership or lost contact:** Fail with
  `UNKNOWN: check the owning terminal` (exit `1`). A failed connection
  does not prove absence. Never start a second owner, replay a command
  standalone, transfer consent or report `Stopped` on that evidence.
  Check `status` before retrying a change.

Allow one explicit host per account or standalone sessions, never both.
Starting `host` while an owner is active reports a conflict, not a
takeover. In either mode the preview permits at most one joined reader
and one served snapshot per account. Reject a second of either kind.
The reader cache and served snapshot stay separate even in one process.
`status` identifies the owner and reports both roles, including an idle
host. Neither `status` nor `stop` starts a host or contacts a peer.

### What survives?

| Event | Effect |
| --- | --- |
| Attached command returns or its terminal closes | The host keeps confirmed shares and successful joins. Ctrl-C in a client interrupts that operation, not the host. A failed `join` creates no reader. |
| `leave town` | Discard the reader's name, hints and cache. End a standalone `join` but not an explicit host or any share. End of input at `reader>` also leaves. |
| `collective unserve` | Cancel snapshot transfers, close its listener and connections and discard the snapshot. End a standalone `serve` but not a reader or explicit host. Others may still have cached copies. |
| Ctrl-C in the owning terminal, termination request (`SIGTERM`), terminal loss or owner exit | Release everything that process owns: one standalone session or the entire explicit host. A crash also loses its in-memory state. Closing a client tab is not owner exit. |
| `collective stop` | End the explicit host or all standalone sessions for this account only. Cancel transfers, close peer and control endpoints and release session state before reporting success. Confirmed already stopped is a successful no-op. |
| Reboot | Only the installation remains. No restored identity, joins, hints, objects, consent or listener. Rejoin a newly served snapshot explicitly. |

Only `serve` opens a **peer listener**. It answers snapshot reads, never
administration ([ADR 0006](./0006-transport-independent-service-interfaces.md)).
Loopback means connections stay on this machine, **not** this account.
Assume other local users and programs can fetch the public data and the
provider can observe requests. Neither the port nor the link is a secret.
There is no anonymity, confidentiality or secure-erasure promise. Stopping
does not remove originals, shell history, redirected output or others'
copies.

## Consent and withdrawal

Following [ADR 0001](./0001-decentralized-local-first-storage.md), never
infer one permission from another. Show them separately in `status`.

| Choice | Scope and withdrawal |
| --- | --- |
| Read (`join`, `ls`, `open`) | Check locally first; request only missing objects for the selected root, listing or file. No relaying, announcing holdings or sending cached bytes back, even over an outbound connection. `leave` ends the session. |
| Cache | Bound and evict verified read data as needed. This costs memory even at 0 B donated. It is neither a promise of offline access nor space offered to others. Discard on reader exit. |
| Keep offline (`pin add`) | Protect the selected edition and path locally. Report it available offline only after verifying and flushing all necessary data and metadata. `pin remove` releases protection, not other pins. |
| Donate | `storage set --limit 500GB` sets only a hard limit. Require a separate `donation add` confirming a specific edition, a cap within that limit and the risk of storing material the user cannot inspect. `donation remove` stops new work and releases space held solely for that donation. |
| Serve | The confirmation authorizes only the displayed snapshot, audience and owner's foreground lifetime. Withdraw with `unserve` or stop the owner. Neither a pin nor a donation authorizes serving or announcements. |

Disk budgets, pins and donations are **future durable workflows**. Reject
them in the preview (`Not available in draft preview`, exit `2`). In a
durable release these choices survive shutdown until changed or withdrawn;
stopping a host does not delete retained data or authorize a restart.
No grant expands on a budget increase, alias change or new edition.
Never infer consent from an old limit. This replaces the automatic use
of spare capacity in ADR 0011.

## A narrow draft exception

[ADR 0004](./0004-implementation-language-and-stored-formats.md#when-a-specification-is-ready-for-durable-data)
already allows unstable early milestones. Extend ADR 0009's simulation
use of [draft object identifiers](../../spec/formats/draft-object-v0.md)
(`0x80..=0xFE`) **only** to this in-memory, same-machine public preview.
Require an explicitly selected preview build, a visibly marked draft link
and `DRAFT PUBLIC` notices. A link cannot switch a durable reader into
draft mode. Durable readers must reject draft identifiers even if the
warning is stripped. Never promote them in place or persist draft objects,
indexes, keys or session metadata. Recreate from the original directory;
formats may change between builds. The durable publication gates stand.

Apply the same checks standalone and through a host, including one-shot
reads. Validate the **whole** input before any lookup, dial or reuse of a
connection. Accept only a plaintext public snapshot with explicit numeric
loopback hints (`127.0.0.1` or `::1` and a port). Bind only to loopback on
an OS-assigned port. Reject missing, mixed or non-loopback destinations;
no DNS, redirects, proxies, discovery or fallback. Reject private envelopes,
grants, capability bundles, living collection links, onion hints and every
Tor-only requirement (`net=tor`, `--tor-only` or policy) with **zero
dials**, including loopback. Never offer to strip a privacy requirement
or echo a rejected input. Treat the suggested name as an untrusted label,
not a filesystem path or proof of identity.

The release rules for private access, Tor locks and public capability
bundles in [ADR 0012](./0012-threat-model-and-privacy-goals.md) and for
living collections and signed heads in
[ADR 0013](./0013-commit-history-edition-chaining-and-mutable-heads.md)
remain in force. `serve` is not `publish`: it advances no head and confirms
no durable replica.

## Verified output and recoverable failures

Verify each object's exact bytes against its CID **before parsing**.
`join` must verify the root before binding the local name. Check directory
references against visible links along the path and verify every file
chunk. Buffer the bounded file in memory until verified; a late bad chunk
must not leak even a prefix. `open` writes **only the exact file bytes**
to standard output (stdout), with no added newline. `serve` emits only
the public link there. `host` writes nothing to stdout. Prompts, network
notices, verification and errors go to stderr. For example, while joined,
`collective open town/page-07.txt > copy.txt` saves exactly five bytes.
The combined `stdout` examples in ADR 0011 are not the stream contract.

Exit `0` means success, including a verified empty file. A failed read or
verification emits no file bytes. An output-device failure can leave a
partial **verified** write; check the exit status before using a copy.
Shell commands return the codes below. The prompt shows the same code for
a failed action and stays open for correction; clean `leave` returns `0`
from `join`. Interruption returns `130`.

| Exit | Example stderr and recovery |
| --- | --- |
| 1 | `Cannot serve this directory; nothing shared.` Check permissions and size. For `Not joined`, ownership conflicts or control failures, check the owning terminal and `status`. For output failures check the destination. |
| 2 | `Invalid link; no connection attempted.` Copy the entire quoted public link again. For `Private or Tor-only input unsupported; no connection attempted`, use a compatible client, not a direct retry. |
| 3 | `No such name: page-70.txt in town at R.` Only a verified directory can establish absence. Run `ls town` and correct the spelling. |
| 4 | `Page listed but unavailable locally.` If the peer cannot supply it, report `Unavailable from peers` with the reason (not held, unreachable or timed out). Ask the librarian to serve the same snapshot and rejoin with a current hint. Unavailable directory data also means absence is unknown. |
| 5 | `Unsupported format; update required.` An unknown CID or hash is unverifiable. For an unsupported envelope or decoder after a matching hash, say `Bytes intact; cannot read this format.` Use a matching preview or recreate the snapshot. |
| 6 | `Integrity failure: peer bytes did not match the CID; discarded.` Never cache or display them. Retry a trusted link to another explicit source for the same root. |
| 7 | `Bytes intact; directory references disagree with links.` Malformed data after a matching hash is a writer problem, not corrupt peer bytes. Request a corrected snapshot. |

## Alternatives and costs

A managed host could keep a warm cache, free the terminal and let ordinary
shell commands share state. Consider this **rejected** combination of a
background host, a `share` toggle and automatic donation:

```text
$ collective share ./town
Sharing town in the background.
$ collective storage set --limit 500GB
Spare space offered for automatic preservation.
$ collective leave town
Not joined.
$ collective status
Service running. Serving town. Preserving other collections.
$ collective unshare town
No longer serving town. Service still running.
$ collective stop
Service stopped.
```

Closing that terminal would not end sharing, and no visible terminal
would own it. An idle timer leaves an uncertain window. Making `host`
mandatory instead would add a command and a second terminal just to read
one page. Standalone commands alone would force regular users to stay at
a prompt or fetch the same data repeatedly.

The optional host keeps a warm reader cache and frees the **client**
shell, at the cost of an occupied host terminal and two lifetimes to
explain before sharing. Both modes accept memory limits and fewer
automatic replicas. `join` does not mirror a collection.

For a future dedicated server, an operator could run the **same**
foreground command under a supervisor such as macOS `launchd` or Linux
`systemd`. The supervisor would capture stderr and request shutdown, not
grant permission to serve. Remote peers, service installation, restart
policy and durable grants are not part of this preview. Administration
stays local.

## What to test with first-time users

Observe visitors without coaching. Count every action through the verified
page, including unexpected prompts. Can they distinguish a typo from an
offline source, recover safely, and explain why `VERIFIED` promises neither
privacy nor persistence? Ask librarians to decline once, then share just
one folder, identify who can read it and stop without uninstalling. Have
both predict what survives `leave`, `unserve`, closing each tab and
reboot. Can they tell which tab to interrupt from the confirmation, logs
and `status`? Try a fresh read after stopping. Check whether either
mistakes a cache or budget for a pin, donation or permission to serve.

These are questions, not trial results. Two local accounts are not a
clean-machine Stage 4 fixture. The future automated walkthrough should
keep standalone `join` open, count `open` separately and check file bytes
on stdout independently of verification on stderr. Also check one-shot
cleanup, host and client exit separately, and that losing IPC never
replays a command or reports false success. Keep these checks separate
from human trials; **Stage 4 remains inactive**.
