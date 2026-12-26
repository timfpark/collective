---
title: CLI sessions and explicit hosting consent
description: How to read one verified file, share one directory and stop without leaving a service running.
author: Collective contributors
ms.date: 2026-12-26
ms.topic: reference
keywords:
  - adr
  - cli
  - consent
  - hosting
  - onboarding
estimated_reading_time: 9
subsystems:
  - Storage
  - Filesystem
  - Networking
---

## Decision summary

**Reading does not make you a provider.** Use one `collective` executable.
`join` opens a foreground reader session, not a background service. Start
with **0 B donated**, an evictable cache, no peer listener, no announcements
and no re-serving. A storage limit is a ceiling, not permission to fill it.
Keeping a file offline, donating space and serving bytes each need their
own consent.

`serve <directory>` offers **one fixed snapshot** until the librarian
stops it or closes the terminal. `leave` ends a read session; `stop` ends
the caller's local host activity. Neither installation nor a reboot starts
a host.

**Scope and exception.** This specifies the command-line interface (CLI),
not a shipped feature. Permit draft objects outside simulation only for a
disposable, public preview in memory. Require explicit peer addresses on
this machine's loopback interface. Reject private and Tor-only inputs
before dialing. Durable readers still reject drafts. This changes no
stored format and does not activate Stage 4.

Status: Accepted; amends
[ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md);
amends [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)

## Two different requests

The [Freenet discussion](https://news.ycombinator.com/item?id=51052051)
illustrates two reasons not to try a reader: worry about
[hosting material you did not choose](https://news.ycombinator.com/item?id=51060525)
and [being unable to stop serving](https://news.ycombinator.com/item?id=51055161)
without removing the software. Treat these as user concerns, not claims
about another product. Storing something unreadable is still storing it.
Closing a window is not a useful stop control if a service outlives it.

A librarian wants to offer one folder. A visitor wants to read one page.
Both should be able to tell **what is running, what others can fetch and
how to stop it** without inspecting processes or deleting their files.

## One directory, one link

These are design transcripts. The example package installs just `collective`
per user. The librarian and visitor use separate accounts on the same
machine. They share neither installation nor local state. `R` abbreviates
the full root content identifier (CID), a hash identifying the snapshot.
The link illustrates the visible draft warning and bundled peer address,
not a new link encoding. The terminal shows both output streams.

### Librarian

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
reader cache or subsequent edits. To share a change, stop and serve again.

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
DRAFT PUBLIC town at R | Cache: evictable RAM only | Offline copies: none
Donated: 0 B | Peer listener: none | Announcing: no | Serving: nothing
reader> leave town
Left town. Reader closed; name, hints and cache discarded.
$ collective status
Stopped. No peer listener. No automatic start.
$ winget uninstall --scope user Collective.Preview
Removed collective.
```

### Librarian stops sharing

From another shell **of the librarian's account**:

```text
$ collective status
DRAFT PUBLIC | Serving town at R on 127.0.0.1:49152 until stopped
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

## What survives?

The preview permits one foreground reader and one foreground server per
account. Starting another of the same kind reports a conflict rather than
replacing or attaching to it silently. The two roles never share a cache.
`status` reports both, even from the reader prompt.

| Event | Effect |
| --- | --- |
| `open`, `ls` or `status` returns | Only that operation ends. The owning foreground command and its in-memory state remain visible. A failed `join` creates no session. |
| `leave town` | Ends `join` and forgets the snapshot locally. It cannot stop a server, even one in the same account. |
| Foreground command exits, is interrupted, loses its terminal or crashes | That role's connections and memory go away. End of input closes the reader. Closing a separate control shell has no effect on the owner. A visitor may still read bytes already cached after the librarian stops. |
| `collective stop` | Ends both roles for this account only. Cancel transfers, close peer and control endpoints and release session state before reporting success. Already stopped is a successful no-op. |
| Reboot | Only the installation remains. No restored identity, joins, hints, objects, consent or listener. Rejoin a newly served snapshot explicitly. |

While a role runs, the same executable can control it through **private
local inter-process communication (IPC)**, an operating-system channel
restricted to the owning account, not a network port. For example,
`collective ls town`, `collective open town/page-07.txt` and
`collective leave town` from another shell act on the attached reader.
`status` and `stop` never start a host or contact a peer. If shutdown or
absence cannot be confirmed, report `UNKNOWN: check the owning terminal`
and fail, never report `Stopped` merely because IPC failed.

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
| Serve | The confirmation authorizes only the displayed snapshot, audience and foreground lifetime. Stop to withdraw. Neither a pin nor a donation authorizes serving or announcements. |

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

Validate the **whole** input before any lookup, dial or reuse of a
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
the public link there. Prompts, network notices, verification and errors
go to standard error (stderr). For example, while joined,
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
| 1 | `Cannot serve this directory; nothing shared.` Check permissions and size. For local control or output failures check the owning terminal or destination and retry. |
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

Closing that terminal would not end sharing. An idle timer would still
leave an uncertain window, and requiring a separate `daemon start` would
add setup just to read. Prefer `serve` for a visible lifetime, `join`
rather than `sync` for a reader that does not mirror a collection, and
separate `leave` and `stop` for different scopes. The cost is an occupied
terminal, repeated fetches, memory limits and fewer automatic replicas.

## What to test with first-time users

Observe visitors without coaching. Count every action through the verified
page, including unexpected prompts. Can they distinguish a typo from an
offline source, recover safely, and explain why `VERIFIED` promises neither
privacy nor persistence? Ask librarians to decline once, then share just
one folder, identify who can read it and stop without uninstalling. Have
both predict what survives `leave`, terminal close and reboot, check
`status` and try a fresh read after stopping. Check whether either mistakes
a cache or budget for a pin, donation or permission to serve.

These are questions, not trial results. Two local accounts are not a
clean-machine Stage 4 fixture. The future automated walkthrough should
keep `join` attached, count `open` separately and check file bytes on
stdout independently of verification on stderr. Keep that check separate
from human trials; **Stage 4 remains inactive**.
