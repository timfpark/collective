---
title: Public-only direct mode for two computers
description: How Sam can offer one public blog to Maya without letting a link turn on networking or a reader start serving.
author: Collective contributors
ms.date: 2027-01-01
ms.topic: reference
keywords:
  - adr
  - direct networking
  - public releases
  - consent
  - offline reading
estimated_reading_time: 9
subsystems:
  - Networking
  - CLI
  - Versioning
  - Docs
---

## Decision summary

Status: Proposed; amends [ADR 0019](./0019-cli-sessions-and-hosting-consent.md);
amends [ADR 0023](./0023-working-folders-and-local-editions.md);
amends [ADR 0027](./0027-durable-public-object-profile.md)

**Keep ordinary use on loopback. For the two-computer demonstration,
choose a separate public direct mode, version 1.** Both people must
select it locally. Sam can offer one reviewed publication on one
approved route. Maya can verify it from one collection URL, stay on
that publication and separately choose to keep it. **A URL can neither
select the mode nor grant permission.**

**Design only.** [#714](https://github.com/timfpark/collective/issues/714)
proposes these amendments together for
[M5](./0032-collective-0-1-acceptance.md#m5-your-collection-on-your-computer).
Require human triage, affirmative review and human merge. A pending,
negative or inconclusive decision keeps #558 blocked. This record
assigns no identifiers and authorizes no code change, listener,
off-machine test or deployment.

## Which limits are temporary?

**M5 prototype only.** In Public direct v1, one reader initiates all
connections to one server over one approved route on the same private
IPv4 subnet. The reader stays on one public release (`--fixed`) and
never serves it. The contact lasts at most five minutes. A human
authorizes and supervises each run. Both people select the mode
manually. Restart restores no permission to connect or serve.

**Rules for any successor.** Publishing, serving and keeping a copy
are separate choices. Reading never makes someone a host. Authenticate
the server, authorize every request and verify the publisher and the
bytes. Never widen an existing link's reach or switch a Tor-only
connection to direct.

[Pairing owned devices (M9, #704)](https://github.com/timfpark/collective/issues/704)
and [inviting trusted peers (M10, #712)](https://github.com/timfpark/collective/issues/712)
are separate decisions. Use [M11 planning (#711)](https://github.com/timfpark/collective/issues/711)
to assess whether multi-host connections and peer discovery are ready
to replace Public direct v1. Keep the M5 limits in force until a
successor ADR is approved.

## Why not just allow another address?

[The supervised #234 result](https://github.com/timfpark/collective/issues/234#issuecomment-8236748957)
shows one Linux reader reached a Mac on the same local network, received
exact test bytes and stopped cleanly. That was a non-shipping harness,
not a verified publication, a product security review or permission to
repeat the run.

**Loopback only** confines connections to one computer. It is simpler
and remains the safe default, but cannot show that Maya can start empty
on another machine and still read after Sam disconnects. **Widening an
existing link** would let yesterday's input reach a new audience. The
separate version costs two explicit choices and a fresh introduction
when the address changes. Without the approved route, the handoff fails.

Keep [both snapshot grammars](./0027-durable-public-object-profile.md#two-public-links-no-automatic-upgrade)
byte-for-byte unchanged. `draft=1` stays disposable, in memory and on
numeric loopback. A versioned `collective://public/` link still names
only a public directory, with a loopback hint or no hint for local use.
Neither can use the new route. Never convert a draft, add a remote hint
to a citation or reinterpret a loopback collection URL.

## What must each person approve?

Use two clean accounts on two physical computers with synthetic files.
Before taking any link, each person selects **Public direct v1** locally
and explicitly starts a foreground `collective host`. Starting it makes
no peer contact and opens no peer listener. Check the entire input and
both command and host policies before lookup, bind, dial or reuse. No
automatic start, standalone retry or background work.

**Both operators** review the same direction, interfaces, numeric
addresses, port, public audience, traffic limits and end time against
the independently approved run. Only Maya may initiate a connection,
from her approved address and an operating-system-assigned source port
to Sam's one approved high TCP port. Replies use that connection.
Require distinct host addresses on one directly attached private IPv4
subnet (RFC 1918), not a gateway, tunnel, broadcast or control service.
Bind each side to its approved interface and address. Check the route
locally without probing, then check the actual endpoints on connect and
accept. Refuse if the route cannot be enforced.

Show `Direct: peers see addresses and request patterns` on network
actions. Observers can correlate timing and volume. Anyone able to use
the allowed path can copy and redistribute the public blog. An address
restriction does not authenticate Maya. The URL reveals the destination.
Do not promise anonymity, secrecy or recall.

- **Sam** separately approves his publisher identity, the public files
  and signing, then the offer. From a private save, build a new
  [public tree](./0036-private-saves-and-adaptive-compression.md#making-just-the-blog-public)
  of only the reviewed files. Verify the entire proposed release locally.
  Show the collection, publication number, signed pointer (**head**),
  public commit, directory root, names, sizes, proofs, audience, route,
  owner and deadline. Only confirmation of this unchanged proposal may
  open the listener and emit the URL. No other share uses it.
- **Maya** approves contacting that server for that collection, as a
  public reader without a caller identity. Require `join --fixed` and
  show the verified publication and root before saving her choice.
  No following, reader listener, announcement, donation or re-serving.
  Keeping a copy requires another review of the selection and space cost.

Default each review to **no**. Missing input, a changed proposal or
uncertain ownership is not approval. A different route, audience,
publication or longer lifetime requires fresh authorization and consent.

## How can one URL introduce both identities?

Sam gives Maya **U**, the exact output of `collective link --share blog`,
over an authenticated channel independent of the connection being
tested. For example, Maya takes U directly from Sam's live display
in person. The transfer must protect the integrity of the **whole**
URL: the expected collection, serving key and current signed statement
together. A self-signature alone cannot do that. Someone replacing U
could supply both identities. If Maya cannot confirm the source and
intact transfer, stop before contact. No second token, contact file,
copied database, installed trust root or prior peer entry.

Use [#557's introduction](https://github.com/timfpark/collective/issues/557)
with a distinct, mandatory direct prototype link version in the
`collective://collection/<B>` family. The version must match the mode
already selected. Require one canonical, bounded URL and **one** signed
contact, not a list of alternatives. Cap the contact at 16 KiB and
bound the entire encoded input before decoding. Specify and qualify
the exact grammar, limits and rejection examples before use.

1. **Destination.** `B` is the stable collection identifier. The contact
   names a `PublicDirect` server by its serving verification key, pool
   and role. Check that identity, the owner's signature, purpose, version,
   revision, issue and expiry times, single endpoint and connection
   credential binding against the trusted introduction and local history.
   Only public verification evidence travels. No secrets, read keys,
   bearer grants or instructions to follow. A label is just a suggestion.
2. **Live server.** Apply [ADR 0022](./0022-peer-session-authentication.md)
   and require the [ADR 0043 binding](./0043-direct-loopback-sessions.md#q1-how-does-maya-recognize-sam)
   qualified for this version and address class. Use full Transport Layer
   Security (TLS) 1.3, trust limited to this contact, exact adapter key,
   IP and port, and fresh proof of the **separate** serving key on this
   connection. Both ends must agree on protocol, pool, roles, direction,
   anonymous reader, complete contact revision and body, endpoint and
   current admission before HTTP or any collection or object request.
   No early data, resumption, test credentials or downgrade.
3. **Publisher.** Independently [verify the release](./0037-fixed-and-following-readers.md#verify-the-public-record).
   Derive B from the exact initial policy. Check endorsements, authorized
   publisher signatures, minimum position, rollback limits, publication
   number, ancestry and exact commit target. The server cannot choose
   the policy. A head is not a directory. Verify every object's raw
   bytes against its content identifier (CID) before parsing or caching.
   Check schemas and required links. Bind the local name `blog` only
   after verifying the commit and usable directory R. Keep every read
   on R. A fixed reader never checks for newer publications.

[Link roles](./0038-link-targets.md) stay separate. U identifies B, not
a release or perpetual source. A replacement introduction can change U
without changing B. `link --collection blog` repeats the validated U;
`link --snapshot blog` derives **F**, `collective://public/<R>?v=<version>`,
locally with no hint. Never infer U from F. Copying a link makes zero
peer requests and renews nothing.

## What can Sam send?

Bind the listener and its connections to one immutable offer, never
to a lookup by name, port or latest release. `share --edition` and
directory shares remain tree-only. `share --publication 1` requires
[its own grant](./0033-public-releases-and-local-history.md#who-can-fetch-what)
with two independent permissions in the durable public profile:

- [`v1.collection.release.get`](../../spec/formats/public-collection-read-v1.md)
  for B, the approved head hash and each exact approved policy,
  endorsement or signed head page.
- [`v1.object.get`](../../spec/formats/public-object-read-v1.md) for
  each individually allowed bare CID of the public commit and verified
  tree. Neither a head nor a parent mention grants an object read.

Check locally first. Before borrowing a connection and before sending,
check Maya's intent, route and reader session for B. On **every**
request, including reuse and after waits, Sam rechecks route, listener
and contact generation, identity, roles, direction, admission, live
consent, operation, exact resource and remaining limits **before lookup**.
Deny everything else, including presence probes, inventories, streams,
writes and administration. Never search another grant, the reader cache
or a general store. Exclude local saves, notes, skipped identifiers,
private or excluded files, parent contents, archives and later releases,
even from errors.

Enforce per-call bounds and cumulative connection, request, byte, rate
and time limits including setup. Hold permission and the work slot
through the final flush. Recheck before writes and return to the pool;
only a complete reply on a still-current session permits reuse.

## What ends the offer?

[The #556 exception](./0043-direct-loopback-sessions.md#q4-what-survives-a-restart)
is for loopback only. Its disposable key, file and two fingerprint
checks are neither a one-URL introduction nor protection across restarts.
Sam needs a [protected serving key](./0026-local-store-protection.md)
separate from TLS, publishing, reading and storage keys. Maya needs no
serving identity. Both need [recoverable contact history](./0021-scoped-peer-identities.md#which-address-is-current).
Persist issued counters before export and accepted revisions, signed
body identities, conflicts and retirements before use. Require trustworthy
time and an independent rollback checkpoint. Uncertain recovery blocks
networking; never start over as an empty store.

Reject invalid or older contacts without displacing a good one.
A duplicate cannot extend expiry. Different valid bodies at one
revision freeze the peer pending independent resolution. A signed
final withdrawal retires the key; expiry alone does not. A higher
valid revision invalidates old connections even at the same address.
Require a fresh U, approval and handshake, never an automatic move.
A different key needs a new trusted introduction. An offline reader
may not learn a withdrawal until later.

Use the earliest run, contact (at most five minutes from issue),
credential, admission, reader or grant deadline. On expiry,
`unshare blog`, lost authority, route change, uncertain time, unexpected
traffic or owner exit, stop affected work immediately. Atomically block new
accepts, link issuance, lookups and writes for the offer. Close its
listener and idle and busy connections, cancel dials and pending transfers,
discard late results and drain tasks and permits before reporting success.
Never wait for withdrawal delivery. Stopping a share neither retracts
the publication nor recalls sent bytes.

`leave` stops that reader; `stop` ends the account's sessions. Restart
restores **no** mode selection, listener, live route, session or grant.
Require fresh authorization, contact and consent. Protected history,
fixed choices and pins survive shutdown, not permission to reconnect.

## What must the two computers demonstrate?

Proposed [M5 interactions](./0032-collective-0-1-acceptance.md#the-acceptance-transcript),
not commands for today's preview or observed results. Sam saved two
editions privately, restarted and left a further edit unsaved. Both
selected the mode and reviewed the route above. Sam names the offer
`blog`. The transcript abbreviates endpoints, deadline and reviews.

```text
Sam   collective publish --edition 2   -> Review blog/ only. Sign? [y/N] y
      Publication 1 signed here. Delivery not confirmed. Not sharing.
Sam   collective share --publication 1
      B, Publication 1, public commit, proofs and R:
      index.html (6 B), posts/, posts/hello-world.html (12 B)
      Direct, Maya's address to Sam's port. Public, anyone can keep it.
      Share blog until deadline, withdrawal or host exit? [y/N] n
      Not shared. No listener or URL.
Sam   collective share --publication 1 -> Same review. [y/N] y
      Sharing blog. Closing this tab will not stop the foreground host.
Sam   collective link --share blog     -> U
Maya  collective join --fixed '<U>'
      Direct. Server sees my address and requests. Contact for B? [y/N] n
      No connection attempted.
Maya  collective join --fixed '<U>'    -> Same review. [y/N] y
      B, Publication 1, R verified. Save fixed reader blog? [y/N] y
Maya  collective ls blog               -> index.html, posts/
Maya  collective open blog/posts/hello-world.html -> Hello again
Maya  collective link --snapshot blog  -> F
Maya  collective pin add blog          -> Review R and cost. Keep? [y/N] y
      Complete edition retained here.
Sam   collective unshare blog          -> Fresh uncached fetch fails
Sam   collective stop                  -> Disconnect Sam
Maya  collective leave blog            -> Pin remains
Maya  collective stop                  -> Restart offline, empty cache
Maya  collective open '<F>' posts/hello-world.html -> Hello again
Maya  collective open '<F>' index.html             -> Index
```

Report retention only after verifying and durably flushing the entire
selection, proofs, protected metadata and pin together. Interruption,
missing bytes, insufficient space or uncertain flush gives no receipt.
Maya's read is not a backup confirmation for Sam. Compare both offline
files, including the previously unopened index and final newlines, to
the original digests. Require zero offline traffic and 0 B donated.

## When may work proceed?

**Local evidence only for [#558](https://github.com/timfpark/collective/issues/558).**
Require human approval of this design, the positive #234 control and
reviewed M4 results: [#556](https://github.com/timfpark/collective/issues/556)
including binding qualification (#649 and #650), #557, and
[#534 links](https://github.com/timfpark/collective/issues/534),
[#535 delivery](https://github.com/timfpark/collective/issues/535) and
[#536 fixed join](https://github.com/timfpark/collective/issues/536).
Do not substitute the lab proof for any of them. Exercise the installed
host and reader with synthetic fixtures. Use doubles for off-machine
routes; actual test sockets stay on numeric loopback. Prove one-URL
verification and exact reads, unchanged snapshot behavior and zero
unintended destinations from startup through shutdown. No external CI
traffic, firewall or router changes.

| Local case | Required result |
| --- | --- |
| Decline sharing or contact; wrong mode, mixed versions or flags, `--follow`, malformed or draft input | No new listener, URL, dial or reuse. No echo of rejected input. |
| Private invitation, encrypted bundle, onion hint, `net=tor`, `--tor-only` or local Tor-only policy, even alongside an allowed address | Zero lookup, dial or reuse. Never strip a restriction or fall back to direct. |
| Missing or extra endpoint, wildcard, hostname, address alias, public address, wrong interface, port or direction | Refuse before contact. No name resolution, redirects, proxies, discovery, relays or alternate route. |
| Stale, expired, future, withdrawn or substituted contact | No dial or reuse. Ask for a current approved introduction. Never change B or the fixed selection. |
| Wrong peer at the approved port, replay, changed contact during setup or failed admission | Close with zero HTTP writes, collection IDs, CIDs, dispatches or lookups. Distinguish authentication failure from an unreachable server. |
| Two permitted reads on one connection, then a revoked grant or out-of-scope CID or page | Two decisions and exact replies, then no lookup, presence answer or content. No private disclosure even for known CIDs. |
| Bad bytes, gap, conflict or stale head | No new binding or file output. Preserve verified rollback limits and prior selection. Warn on staleness; it does not invalidate F. Only a checked directory proves absence; a listed but unavailable file is not absent. |
| Withdraw, expire, change revision or lose the owner during setup, reuse or reply; restart | No late writes, pooled socket, leaked work or restored permission. Check withdrawal from a fresh reader, not a cache hit. |

**Human evidence only for [#569](https://github.com/timfpark/collective/issues/569).**
Before #558 merges, require independent security review of the **exact**
mode and builds used for #569. Check dependencies, the introduction,
key custody, route enforcement, grants,
refusal traces and teardown. Record reviewer, build digests, findings,
resolutions, limits and verdict. Require a positive result and recheck
any changed build. Before #569 require M1 through M4 (including
[fresh-device recovery](https://github.com/timfpark/collective/issues/563)),
[#567 retention](https://github.com/timfpark/collective/issues/567)
and [#568 verified installations](https://github.com/timfpark/collective/issues/568)
on macOS and Linux.

For **each** run obtain [fresh human authorization](./0032-collective-0-1-acceptance.md#who-can-authorize-a-run)
of those builds, both consenting people, endpoints, interfaces, one
direction and route, port, traffic budgets, time window, abort and
cleanup plan. Keep details private. A human facilitator records sanitized
build and fixture identities, actions, expected and actual bytes, counts,
timing, failures and cleanup on both machines. Only the real handoff
through offline reads can pass. Missing evidence, unexpected traffic
or incomplete cleanup means **hold**. No unattended trial or Internet
rollout.
