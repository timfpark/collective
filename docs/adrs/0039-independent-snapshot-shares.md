---
title: Sharing and withdrawing snapshots independently
description: How to stop offering photos without interrupting a blog, a reader or the foreground host.
author: Collective contributors
ms.date: 2026-12-31
ms.topic: reference
keywords:
  - adr
  - cli
  - snapshots
  - consent
  - withdrawal
estimated_reading_time: 11
subsystems:
  - CLI
  - Storage
  - Networking
  - Docs
---

## Decision summary

**One foreground owner can offer up to four public snapshots.** Confirm
each separately. `collective unshare photos` stops delivery of the
photos, not the blog. It leaves readers and an explicit `collective host`
running. Without a host, the first `share` terminal owns all the offers.
Closing the owner ends them all. Never restore permission on restart.

**Store identical bytes once. Check permission separately on every
read.** Give each offer its own listening socket and exact list of
permitted objects. Stop accepting work and finish cancelling that
offer's transfers before reporting withdrawal or reusing its name.

**Scope.** [#509](https://github.com/timfpark/collective/issues/509)
decides future fixed-snapshot sharing. **Human merge required.** The
[preview](../../crates/collective-cli/docs/external/README.md#share-a-directory-and-withdraw-it)
still permits **one** share per account. Keep that limit until the
catalog and named controls ship together. No change to commands, formats
or network access here. No private invitations or publication protocol.

Status: Accepted; amends
[ADR 0019](./0019-cli-sessions-and-hosting-consent.md);
amends [ADR 0023](./0023-working-folders-and-local-editions.md);
amends [ADR 0028](./0028-browsing-joined-collections.md);
amends [ADR 0035](./0035-collection-cli.md)

## Stop offering just the photos

The [feedback on #209](https://github.com/timfpark/collective/issues/209#issuecomment-8194805523)
identified two uncertainties: can I offer two folders, and which command
stops which activity? Joining several collections answers neither.

**Proposed future transcript**, using [#508's vocabulary](./0035-collection-cli.md#stop-just-one-thing).
Sam started `collective host` in another terminal. He already confirmed
his blog and joined a friend's different blog under the same name.
`B`, `P` and `F` abbreviate the full content identifiers (CIDs) of the
three immutable directories. The example combines both output streams.

```text
$ collective share --as photos ./photos
DRAFT PUBLIC | Direct (loopback only; not anonymous)
Actual folder, including hidden files. Save exclusions do not apply.
photos | Directory /demo/photos at P | .credit (5 B), beach.jpg (840 B)
2 files, 845 B. No live updates. Anyone here can keep copies.
Foreground host. Closing this tab will NOT stop sharing.
Share until unshare photos or host exit? [y/N] y
Sharing photos. To withdraw: collective unshare photos
<photos-link>
$ collective shares
blog    directory B  anyone on this machine  host until withdrawn or exit
photos  directory P  anyone on this machine  host until withdrawn or exit
$ collective unserve
Name one share. Try collective shares. Nothing changed.
$ collective unshare photos
Stopped sharing photos. Copies may remain.
Foreground host running. Still sharing blog. Still reading blog.
$ collective link --share blog
<blog-link>
$ collective open blog/index.html
DRAFT PUBLIC | Direct (loopback only; not anonymous)
Friend
VERIFIED blog/index.html at F (7 B)
```

`leave blog` closes the reader at F, not the offer at B. `unshare blog`
closes the last peer listener, not the host. `stop` shuts down **all**
sessions for this account. None deletes originals, saved editions or
pins (copies protected against eviction), recalls downloaded bytes or
withdraws a publication.

## Which terminal owns the offers?

Choose once under the [account lock](../../crates/collective-cli/docs/internal/README.md#account-only-control).
Use private local inter-process communication (IPC) with the operating
system account checked at both ends. Keep the selected channel through
confirmation. Never accept administration over a peer connection.

- **Explicit host:** attach to the account's foreground `collective host`.
  It starts with no peer listener, owns both roles and stays open even
  after the last withdrawal.
- **Confirmed host absence:** the first `share` stays in the foreground,
  separate from any standalone `join` prompt. Say up front that this
  terminal owns all shares. To add another, run `share` in another shell.
  Attach to the existing share owner, **not** the reader. Identify the
  original terminal as owner before asking. Closing the new tab after
  activation does not stop delivery. Withdrawing the first offer leaves
  its terminal running for the others. Show remaining counts there.
  When the last entry, including pending work, retires, refuse new
  attachments and close the standalone control endpoint before
  acknowledging and exiting.
- **Conflict or uncertainty:** refuse a second host or a host over
  standalone sessions. Never adopt sessions, start a background service,
  attach to a replacement or replay a failed call. On unsafe control,
  lost acknowledgement or uncertain ownership, report
  `UNKNOWN: check the owning terminal` (exit `1`). Check `status` before
  retrying. A failed connection does not prove shutdown.

Requiring `host` for a second offer would force Sam to end standalone
sessions first. The cost of keeping them is a shared lifetime: Ctrl-C,
termination or terminal loss at an **owner** ends everything it holds,
not another standalone role. Ctrl-C in a client interrupts only its
command. On `stop`, block new reservations, cancel and drain all owners
and verify endpoint release before success.
After a crash or restart, keep [stale control recovery](../../crates/collective-cli/docs/external/README.md#after-a-crash)
explicit. Restore no offer, pending confirmation, draft bytes or listener.

## From a request to a confirmed share

The **catalog** is the owner's in-memory list of offers. A **grant** is
one approval to deliver an exact set of objects, not a setting on a
folder. Track each entry from pending to active to draining to retired.
Only active entries may serve. Serialize transitions without holding
the catalog lock during review or a slow read.

1. **Reserve.** Allocate an immutable local ID: a fresh owner instance
   plus a never-repeated generation number. Refuse overflow. Reserve a
   slot, capture budget and name before scanning. Use the
   [safe label rules](./0027-durable-public-object-profile.md#two-public-links-no-automatic-upgrade):
   suggest the folder name or `snapshot`, or take `--as <name>`.
   Reject unsafe explicit names and collisions, ignoring ASCII case,
   even with pending or closing entries. Suggest another `--as`; never
   replace or renumber. Look up the exact displayed spelling. This name
   also appears as the preview link's public label. A reader's local
   name (alias) can match it without conflict.
2. **Prepare locally.** Require exactly one source below. Freeze and
   verify it before asking. Keep the candidate private. No peer fetch,
   new listener, usable link or change to an existing offer.
3. **Review in the calling terminal.** Show the name and public label,
   source, full root CID, every relative path and kind including hidden
   entries and empty directories, each file size and totals. Show the
   audience, network exposure, risk of permanent copies, owning terminal,
   effect of closing each tab, withdrawal command and any deadline.
   Default to **no**. Bind explicit approval to this generation and
   exactly this review. Never remember a yes for another offer.
4. **Activate.** For an attached directory, transfer only the bounded
   frozen names and bytes, never a path for the owner to reopen. The
   owner rebuilds and checks the approved root. Recheck the ID, name,
   scope, audience, lifetime, policy and exact resource charges. Require
   the caller's final `COMMIT` on the same IPC exchange. The owning
   terminal uses the same checks locally. Only then bind a listener.
   Make its route, object claims and active record visible together.
   Check the receipt against the selected generation, name and root
   before printing the link.

On decline, end of input, interruption, disconnect before `COMMIT`,
timeout, changed proposal, failed preparation or failed bind, cancel
just that reservation. Drain its work and release provisional resources.
No link. After `COMMIT`, losing the receipt or failing to print the link
**does not prove withdrawal**. Report the error; inspect the owner
rather than trying again automatically.

### What goes into the review?

**`share <directory>` captures the caller's actual directory**, not its
last save. Show the resolved path. Warn that working-folder exclusions
and ignore files **do not filter it**. Keep the
[checked two-pass capture](../../crates/collective-cli/docs/internal/README.md#local-directory-import).
Refuse links, special files, filesystem crossings, unreadable entries or
detected changes during capture. Never reopen files to answer a peer.

**`share --edition <n>` selects a saved public tree** in durable mode
only. Show the selected folder and exact local edition number. Never
guess the latest or accept both sources. The
[sole protected store owner](./0026-local-store-protection.md) resolves
the saved commit locally and verifies its public directory tree. Refuse
a private edition even if unlocked; never convert it. No excluded files,
working edits or later commits. Identify unavailable paths locally and
advise restoring them before retrying.

Walk the whole selected tree. Verify raw bytes against each CID
**before parsing**, check supported public schemas, names, kinds,
lengths and required references against visible links. Reject any gap,
corruption or mismatch. The permitted set is exactly that directory
root and the objects required below it. No containing directory,
adjacent tree, commit, note, parent, history or earlier-only object.
Keep filesystem interpretation at the application boundary; pass only
bare CIDs and verified bytes to the [generic serving path](./0003-storage-objects-and-application-entities.md).

Editing, saving, publishing or following never moves this root or starts
a share. Reading or keeping a copy grants no right to serve it. Sharing
neither publishes an update nor confirms a backup. A different tree,
audience or lifetime requires fresh review.

## How a request selects one grant

`GetObject` names one CID, **not** the enclosing snapshot. A single
listener searching all offers cannot tell which transfers to cancel
for an object in both trees. A new selector would require a separate
protocol decision. Conversely, a complete host and isolated store per
listener would duplicate shared data and multiply idle work.

Use one owner, one accept loop and **one distinct loopback listener per
active grant**. This costs one open socket per offer even when idle.
Bind each accepted connection to the listener's immutable generation,
never a lookup by port. Keep that binding through waits, reuse and
output. A port, connection, label, link or known CID grants nothing.

- Before **each** lookup, including on a reused connection, require the
  same active generation, live consent, eligible audience, permitted
  route, remaining budget and `GetObject` for a CID in **its** set.
  Reject out-of-set CIDs and other operations, including presence probes,
  inventory, writes and stream opens, without inspecting storage or
  revealing holdings. No fallback to a general handler, another grant
  or a reader cache.
- Pool immutable, verified bytes by CID within this serving profile,
  separate from readers. Deduplication saves space, not checks. Two
  offers can include the same photo or even the same root under different
  names. Require two confirmations and independent lists. If both
  include X but only the blog includes Y, deny Y on the photos listener.
  After withdrawing photos, X remains available **through the blog**.
- Keep the grant and work slot through the final write. Recheck after
  waits and guard each write and flush against cancellation. Do not
  return a revoked connection to a pool.

Keep [both link grammars](./0027-durable-public-object-profile.md#two-public-links-no-automatic-upgrade)
unchanged. No grant ID in a URL or peer request. The preview stays
`DRAFT PUBLIC`, plaintext, memory-only, with one explicit numeric
`127.0.0.1` or `[::1]` hint and an OS-assigned listening port. Anyone
on this machine can ask. Check the entire link and both policies before
lookup, dial or reuse. Reject private, living, Tor-only, mixed, malformed
or off-machine inputs with zero dials. No discovery, name resolution,
redirects, fallback, announcements or donation (0 B).

**Even on loopback**, durable [public reads](../../spec/formats/public-object-read-v1.md#permission-and-lifetime)
require a current [scoped contact](./0021-scoped-peer-identities.md)
and [ADR 0022](./0022-peer-session-authentication.md): fresh server and
any named caller proof on the encrypted connection, current admission,
role and exact resource authorization on every operation. Cancel on
expiry or revocation. No draft promotion or plaintext fallback.

## Withdrawing without a race

Resolve a local command once at the owner. Carry the selected ID through
IPC, queued work and receipts. Reject a changed binding; never resolve
a delayed operation against a reused name. Even an identical replacement
gets a fresh generation and review.

- `shares` lists only active offers in byte order by name, with scope,
  audience, owner and end condition. `status` also distinguishes readers,
  reservations and withdrawals; `--verbose` adds costs and serving
  endpoints. These local operations make zero peer requests.
- `link --share <name>` repeats exactly the active URL without polling
  peers or extending consent. For `link <name>`, check for a same-named
  reader even under a separate standalone owner. On a collision,
  [require a role](./0038-link-targets.md#which-name-does-the-command-use).
  Never guess if the other owner cannot be checked.
- `unshare <name>` cancels a reservation or withdraws one active grant.
  Bare `unshare` works for a sole entry. With none, report nothing to
  withdraw. With several, including pending or draining entries, require
  a name. Unknown, stale, already closing or ambiguous targets change
  nothing. Show how to check `shares` and `status`.

Consent ends at withdrawal, loss of authority, owner exit or the
displayed deadline, whichever comes first. Atomically mark the target
**draining**. Exclude it from link lookup, activation, accepts, new
reads and writes. Close its listener, cancel outstanding work and close
its idle and busy connections. Discard late results. Wait for all its
workers, writes and permits to finish, then release its claims and free
only unclaimed bytes. **Only now** retire the ID, allow name reuse and
acknowledge. Report remaining roles from fresh local state. If draining
times out, keep access closed and the slot occupied until cleanup
finishes. Report uncertainty, not success.

Bytes already handed to the operating system may still arrive. An old
link is not guaranteed to go dead forever: after port reuse a fresh
connection can fetch identical bytes **only if independently authorized
now**. The reader still verifies the original root. No old connection,
request, approval or cancellation transfers, even for an identical root.

## Limits for one account

Four slots fit a blog, an album and a separately reviewed successor to
each, **if the bytes fit**. One large tree can still fill the
[preview's 16 MiB store](./0028-browsing-joined-collections.md#reading-status-and-bounding-memory).
These are inclusive ceilings, not up-front allocations or new defaults
today. Count reservations and draining work until released.

| Resource | Aggregate ceiling |
| --- | --- |
| Catalog | 4 entries and 4 MiB for records, names, routing, indexes, object claims and reference counts. |
| Preparation | 1 capture and review at a time. 5 minutes for capture and review, 30 seconds to transfer. 128 MiB temporary memory across caller and owner including paths, input, staging, verification and IPC buffers. Keep the draft limits of 256 entries per directory, 4,096 total and 16 MiB of file bytes **before** deduplication. |
| Serving store | 16 MiB of distinct encoded objects including reserved additions. Charge identical verified bytes once, membership in each offer separately. No borrowing from the 16 MiB reader cache. |
| Peer sockets | 4 listeners. 16 accepted connections including idle and opening, at most 4 per grant. At most 64 sequential requests per connection, 30 seconds to receive and dispatch each and 30 seconds to write. Earlier deadlines win. |
| Delivery | 8 concurrent object reads through delivery, at most 2 per grant. At most 64 KiB incoming per connection and 4 MiB per reply (33 MiB total payload buffers); enforce tighter operation limits too. |
| Local control | Keep 16 simultaneous exchanges per owner, 16 KiB ordinary frames and 2-second ordinary deadline. Reserve control capacity for status, cancellation and shutdown independently of peer work. |

Check known limits before capture, charge temporary allocations before
use and reserve exact incremental costs atomically before activation.
Reject overflow or a full catalog or byte budget explicitly. On contention
return `Busy` locally (exit `1`), `Overloaded` to peers or close excess
connections without queuing. Never evict a grant, reader or pin to admit
another. Per-grant caps leave room for other offers even if one stalls.

## Compatibility and verification

Keep `serve` for `share` and `unserve` for `unshare`, including the
name requirement. Reject incompatible IPC rather than guessing a target.
Keep [output and exit rules](./0035-collection-cli.md#short-output-safe-decisions):
only the requested link on standard output for `share` and `link`;
prompts, errors and receipts on standard error. Log counts only at the
owner. Keep a single `serve <directory>` and bare `unserve` usable for
[#499](https://github.com/timfpark/collective/issues/499) through
[#506](https://github.com/timfpark/collective/issues/506). Match the
eight-reader control, one verification, two reads, 16 MiB shared reader
cache and **one** independent offer. Do not scale both experiments at once.

For [#361](https://github.com/timfpark/collective/issues/361) prove one
authenticated saved-edition offer first, standalone and attached. Refuse
a second without replacement **until named multi-share support ships**.
Then use the same catalog and replace that refusal case with concurrent
isolation, ambiguous withdrawal and over-limit refusal. Keep the original
one-share run. Request known CIDs for excluded and prior-only files,
commits with notes, a pending edit and a later save. Deny all outside
the chosen tree but serve shared bytes reachable within it. Check
unchanged history after withdrawal and restart. Contrast a raw capture
of the same folder including its hidden and excluded entries.

Use the existing follow-ups, not prerequisites for this decision:

| Work | Required evidence |
| --- | --- |
| [#515](https://github.com/timfpark/collective/issues/515) | Both spellings on the single-share path. Decline, end of input, wrong operands, output failure and lost control in both modes. |
| [#516](https://github.com/timfpark/collective/issues/516) | Catalog and per-generation checks behind the existing owner boundary. Test each exact limit, one over, arithmetic overflow, failed bind, cancellation racing commit and last-claim release. |
| [#517](https://github.com/timfpark/collective/issues/517) | Expose named controls together. Check collisions, listing order, exact links, stale targets, pending cancellation and what survives each terminal close. |
| [#518](https://github.com/timfpark/collective/issues/518) | Use isolated test accounts and real processes in both modes. Two readers, two offers, overlapping names and bytes. Independently fetch both roots and exact bytes. Deny disjoint and reader-only CIDs. Stall a write, withdraw, reuse the name and try late replies and reused connections. Verify the survivor, zero peer requests for local control, last listener closure, stop and empty restart. |
| [#520](https://github.com/timfpark/collective/issues/520) | Human-led, uncoached: predict and check what remains after decline, leave, unshare and stop. Distinguish a saved copy from continued delivery. No inferred trial results. |
| [#535](https://github.com/timfpark/collective/issues/535) | Only after separate human triage: test one [public release grant](./0033-public-releases-and-local-history.md#who-can-fetch-what) over a verified session. Its public commit, proofs and tree only. No parent contents, next release or wider route. Never extend a snapshot grant. |

### Scalability experiment

For [#526](https://github.com/timfpark/collective/issues/526), measure
0, 1, 2, 3, 4 and a refused fifth offer. Reuse #500's synthetic
overlapping, identical and disjoint trees and #451's accounting. Vary
idle offers separately from transfers, repeated attachment, failed
confirmation, slow readers and an independent joined read. Record the
reference machine, build, budgets, fixtures, ordered requests, faults
and seeds before comparing.

- **Idle:** after clients disconnect, observe 60 seconds. Require zero
  peer traffic, one listener per offer and no dedicated host, process,
  task, timer or connection per idle entry. Target at most 64 KiB plus
  256 bytes per distinct authorized CID per offer beyond unique object
  bytes. Report allocated costs, resident and peak memory, processor
  time and open handles separately, including the empty owner.
- **Responsive:** on that machine use 1 MiB trees and immediate scripted
  approval. Target 95th percentile at most 500 ms from reservation to
  link, 100 ms for busy or full refusal and 250 ms from withdrawal
  request to drained acknowledgement even with a stalled transfer.
  Report medians, tails, failures, per-offer throughput, cancellation
  time and reclaimed resources. Require continued independent progress.
- **Advisory only:** compare matched supported cases. Separate real
  loopback time from deterministic direct and simulated Tor results.
  Require identical replay, at least 20 paired runs, a paired 95%
  interval excluding zero, Wilcoxon `p < 0.05` and at least 10% improvement
  on the preselected measure to claim a gain. Report unsupported, missed
  and inconclusive cases, never as zero cost. Wrong or leaked bytes,
  stale success, lost grants or pins, surviving work, budget violations
  or replay drift veto adoption. No change to locked controls or limits.
