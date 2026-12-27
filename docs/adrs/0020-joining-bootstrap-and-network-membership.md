---
title: Joining, bootstrap and network membership
description: How to reach a first peer after the publisher leaves, without a central directory or a commitment to serve.
author: Collective contributors
ms.date: 2026-12-26
ms.topic: reference
keywords:
  - adr
  - networking
  - bootstrap
  - membership
  - simulation
estimated_reading_time: 13
subsystems:
  - Networking
  - Simulation
---

## Decision summary

**Keep the citation. Replace the introductions.** A peer pool is a group
whose members may contact each other under one admission policy. To reach
the first eligible peer (bootstrap), offer a small set of independently
operated community contacts, or **anchors**. Also accept saved contacts
and introductions supplied separately. Then use **bounded peer exchange**:
ask for a few willing peers in the same pool. An anchor is a replaceable
volunteer, not a directory of everyone or an admission authority.

Join the Public Commons without approval. Require a separate invitation
for each Private Community, even for a storage helper who cannot read
the data. A contact is not a connection, a provider or a promise of a
copy. **Reading never volunteers the reader.**

**Scope.** [Topic 035](https://github.com/timfpark/collective/issues/229)
sets rules for future networking and a candidate to test. It selects no
production protocol, vendor or numeric defaults.
[ADR 0019](./0019-cli-sessions-and-hosting-consent.md)'s disposable
public preview stays in memory on explicit same-machine loopback
addresses only. No discovery, extra network reach or persistent contacts.
Reject private and Tor-only inputs there without dialing.

Status: Accepted

## Opening a six-month-old link

Imagine opening the town history on a new laptop. The publisher has
closed. The link names the edition by its root content identifier (CID),
a fingerprint of its exact root bytes. The addresses can go out of date
without changing that fingerprint.

1. Collective checks the public link, warns that direct connections
   reveal the laptop's network address and looks locally. This laptop
   has neither the book nor any saved contacts. The publisher does not
   answer, but the county library, another contact in the link, does.
2. The laptop checks that it reached the expected library. It asks for
   introductions, **not** for the book. The library has no copy. It
   returns a few current contacts, including Hill, a branch that agreed
   to be introduced. Nobody adds the laptop to a public list.
3. Hill's home router blocks incoming calls. In this example Hill has
   chosen to serve and keeps an outgoing connection to a **relay**, a
   machine that forwards encrypted traffic. The laptop can reach Hill
   that way. It verifies Hill at the other end, not just the relay.
4. Now the laptop asks who can supply the root. Hill can. The laptop
   checks the returned bytes against the original CID **before** parsing
   them and verifies the directory before calling the join a success.
   It follows the checked references to the requested page, finding
   sources as needed. It verifies each object's bytes and the path's
   required links before showing the page. The publisher never had to
   come back. The reader donated no space and served nothing.

If **every address in the link fails**, a current introduction from
another library can replace them all. Import it for the same pool and
retry the same citation. A returning reader might already have one.
If there is **no reachable introduction** from any source, stop and
say so. Wait for a contact to return or get a fresh one out of band
(outside Collective), privately from a member for a private pool. If
none can return, that new contact is indispensable. Neither a CID nor
peer exchange can find a first peer from nothing.

If **peers answer but none can supply the data**, say which step failed:
no verified root means no join; a verified root can still leave a listed
page unavailable. Retry later or ask another holder of that edition.
Another introduction cannot rebuild lost bytes. Neither failure proves
global loss. Only a [verified directory](./0018-read-only-filesystem.md)
can establish that a name is absent. Report admission denial, unsupported
formats and discarded corrupt bytes separately from unavailability.

### What we know today

The [host](../../crates/collective-host/src/host/types.rs) starts with
`known_peers`. Its [peer operations](../../crates/collective-host/docs/external/peer.md)
can ask a chosen peer about holdings. The
[private gate](../../crates/collective-host/src/collection/wire/scope.rs)
assumes a locally supplied set of authenticated peers. None of these
supplies that first contact. Both arms of
[ADR 0017's trials](./0017-shard-redundancy-placement-and-repair.md#paired-design)
used an [ideal directory](../../crates/collective-sim-cli/src/experiment/mod.rs)
of flushed providers. They neither demonstrated cold start after
publisher loss nor showed that discovery caused missed repair deadlines.

## What travels with an introduction

Keep the target separate from how to reach someone. A contact suggests
a peer identity valid in one pool, a permitted network and one or more
opaque ways to reach that peer (endpoints). Limit the count and encoded
size of both contacts and endpoints. Record the source and freshness of
each suggestion locally. It is not a transferable endorsement.

| Source | What it supplies | What it cannot do |
| --- | --- | --- |
| Public link | Root CID, optional display name, network requirements and a few contact hints. Prefer different operators, sites and routes. Anyone with the link can see these fields. | A label or hint cannot change the root, prove authorship or require hosting. |
| Private invitation | A steward supplies the pool, admission credential, authorized role and validity, network restrictions and initial private contacts over a protected channel. | A key-free envelope link is not admission. Neither the invitation nor a referral needs a content decryption key. |
| Cached contact | Within its original scope, keep the last accepted endpoint information, expiry, source, last successful contact and local retry state. Protect any permitted durable cache like other local metadata. | Yesterday's session is not current authority, liveness or evidence of holdings. |
| Independent introduction | A library or member supplies fresh contact hints separately, including the intended scope, transport and validity. Import without contacting the original issuer of the link. | It cannot grant entry, weaken a transport lock, replace a trusted identity or redirect the citation. |

Keep [ADR 0011's links](./0011-user-walkthrough-and-day-1-day-2-workflows.md)
key-free. Even a private envelope link reveals its target and contacts,
so send it over a private channel. For a living collection, keep the
collection identity and
[signed head checks](./0013-commit-history-edition-chaining-and-mutable-heads.md);
an anchor cannot select the latest edition. An openly readable encrypted
collection is still **public**. Its reader imports the public capability
bundle separately from peer contact processing and enforces `net=tor`.
Never put admission secrets in links, command arguments or referrals.
Read keys stay with the application, out of peer and storage protocols
([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).

## Joining, staying and leaving

Each peer checks eligibility locally, not through a global registry.
Apply [ADR 0012](./0012-threat-model-and-privacy-goals.md) on both sides
of every operation.

1. **Choose the scope before doing network work.** Validate the whole
   input and enforce the strictest applicable local, invitation and link
   restrictions before lookup, dialing or connection reuse. Never fall
   back to a public pool. A [local read](./0001-decentralized-local-first-storage.md)
   sends no packets, not even a contact refresh. Starting a host does
   not start discovery.
2. **Try different sources.** Mix eligible saved contacts with supplied
   hints. Prefer recent verified service but reserve room for newcomers
   and independent sources. Remove self, duplicates, expired and forbidden
   routes. The network adapter must reject unsafe destinations, including
   referrals to local control services, before connecting. Try another
   source rather than exhaust the budget on one family of referrals.
3. **Verify, then admit.** Use the [scoped identity contract, topic 018](https://github.com/timfpark/collective/issues/230)
   to check that the proposed endpoint belongs to the expected peer
   in this pool, the binding is current and the live connection proves
   the same identity. Public readers need no persistent identity.
   Only the transport can supply an authenticated caller in
   [`PeerContext`](../../crates/collective-transport/src/address.rs).
   A third-party hint cannot update an authenticated address or confer
   continuity after replacement. Reject stale or conflicting updates;
   require fresh confirmation when continuity is unknown. Key formats,
   rotation and handshake details do not belong to membership.
4. **Ask, don't broadcast.** A volunteer can give an anchor a way to
   reach it and permission to pass that contact on within the pool.
   After admission, ask as needed for a few such recently verified
   contacts. Never include the connection list, reader identities,
   holdings or observed caller addresses in replies. Check each candidate
   afresh. Stop on success, cancellation or when candidates or budget
   run out.
5. **Refresh or forget.** While authorized work is active, refresh from
   successful sessions and fresh authenticated updates. Bound validity
   by the issuer's expiry, local lifetime and applicable permissions,
   whichever ends first. Repetition by other peers cannot extend it.
   Drop expired routes, evict stale suggestions first and recheck
   credentials on reconnect and renewal. Suspend use if freshness
   cannot be established. Stop private work on expiry or known revocation.

**Bound the whole search, not just each reply.** Limit stored contacts,
pending work, parallel dials, referral depth, attempts, control bytes and
elapsed time. Charge retries, failed paths and referrals to the same
operation; a new name cannot reset the limits. Bound incoming work by
rate, size, concurrency and lifetime per source and in aggregate. Reserve
capacity for anonymous readers. Cap the share of the table and of the
search filled by one introducer and its descendants. Vary choices among
independent sources using injected randomness. Several names can belong
to one operator (a Sybil attack); neither IP prefixes nor names prove
independence. Use source diversity and local service history even on Tor,
where client IPs are unavailable. Colluding sources can still hide peers.

**A returning laptop.** Read a retained page offline. For a missing page,
try still-valid saved contacts in a fresh outbound session. If the
laptop changed networks, an old route may fail. Back off briefly with
randomized delays, switch paths and ask for replacements. Timeouts,
overload and broken connections are not misbehavior. Let backoff decay;
penalize only demonstrated violations locally, never a third party's
accusation.

**A private blind helper.** A sister library accepts a steward's
invitation, not a reader's key. Peers check each other's current,
collection-scoped admission locally over the authenticated channel
**before** disclosing private contacts, identifiers, links or holdings.
No online steward is required. Reject outsiders before even a presence
probe. Check each operation against the admitted role and local consent.
The helper can separately volunteer to store ciphertext, verify its CIDs
and follow visible links without reading it. Revoking admission ends
network access as peers learn of it; it cannot recall disclosed data or
replace separate read-key revocation. Offline peers may have stale
evidence until renewal.

**Leaving.** End a reader's work, connections and session hints on
`leave`, not an independently confirmed share. Introducing others,
publishing a contact, announcing holdings, relaying, donating, pinning
and serving each need explicit permission. No reader listener or
re-serving, even on an outgoing connection. On withdrawal stop the
affected work immediately, invalidate its routes and send a best-effort
notice over existing authorized sessions. Unrenewed contacts expire
even after a crash. Leaving a pool ends its sessions and refreshes;
it does not erase pins or other people's copies.

Only a verified withdrawal covering the membership, or an authoritative
removal, confirms departure from that pool. A dropped connection, expired
contact or withdrawn address does not. Keep sleeping disks assigned;
reassess expired storage evidence and deficits separately under
[ADR 0017](./0017-shard-redundancy-placement-and-repair.md#repair-corruption-and-retirement).
Never count introductions as independent replicas.

## Four separate questions

One library may do several jobs, but learning something in one role
does not authorize another.

| Question | Result | What the other party learns |
| --- | --- | --- |
| Who could I talk to? | A few scoped candidate contacts, not a map of the pool. | The anchor sees an introduction request, its timing and the audience it serves. It may infer interest from that context. It need not see a target CID. |
| Can we connect? | A policy-allowed path and a checked session, not permission to fetch. | Direct peers can learn each other's network addresses. A relay can observe endpoints, timing and volume even when it cannot read the traffic. |
| Who might have these bytes? | A time-limited provider lead for a bare CID or shard ID. A shard is a set of objects retained together. | Peers asked about an identifier learn that interest. An announcement reveals a claimed holding, never whether it was pinned or donated. |
| Can I verify the read? | The requested raw objects, checked against the citation. Neither a claim nor a successful read proves durable storage. | The provider sees requested identifiers, order and sizes. Object holders see visible links and can inspect public plaintext. |

**Handoff to plan topics 021, 020 and 039.** Supply routing with a
bounded set of eligible neighbors, their scoped logical IDs and local
reachability evidence. Provider lookup can ask through those neighbors
about a bare CID or `ShardId` and return candidates, each subject to
the same connection and admission checks. In the other direction, only
explicitly authorized providers may issue or renew scoped offers.
Expiring an offer does not expel a peer. Leave the routing structure,
query propagation and announcement distribution to those topics. No
holdings in introductions, full peer-list broadcasts or changes to
edition or shard identity. Transfer scheduling belongs to topic 036.

## Getting a connection

Keep [ADR 0006](./0006-transport-independent-service-interfaces.md)'s
`PeerTransport` and `PeerHandler` boundary. The host addresses logical
peers; the [router](../../crates/collective-transport/src/router.rs)
selects permitted opaque endpoints at the process edge. Keep HTTP/1.1
over byte streams as the direct TCP and Tor reference. The current
[HTTP implementation](../../crates/collective-http/docs/external/README.md)
handles bounded exchanges over supplied streams, not Internet connectivity
or bulk streams.

**An outbound-only peer can participate.** A home router using network
address translation (NAT) may reject unsolicited connections. The laptop
can still call out. Do not advertise an inbound route for an outbound-only
peer. Two such peers with no common path cannot reach each other just by
trading addresses. A willing provider needs an actual route, for example
a separately authorized relay path established from inside or, in a Tor
pool, an onion service.

**Keep Tor-only separate.** Tor routes connections through several
relays to hide the caller's address from the destination. Use a Tor-only
router, not a preference. No direct backend, public address lookup,
local broadcast, direct relay or direct fallback, even for bootstrap
or after every bridge fails.
Support independent onion introductions and separately supplied Tor
bridges and pluggable transports when normal Tor entry is blocked. A
bridge gets you onto Tor, not into a peer pool. Keep private discovery
entirely within its invited pool; never search publicly for a private
identifier, even a disguised one.

On a dual-transport host, keep private and Tor-only public traffic on
Tor. Separate direct public, Tor-only public and each private serving
identity, endpoint, cache and advertisement. Use unlinked temporary
outbound identities, not a reader's serving identity. Isolate Tor
circuits and credentials by collection, destination and rotation window.
Timing, rare requests and small pools can still identify activity.

### Iroh as an optional direct-mode adapter

Test actual reuse for **public direct** connections, not as the
membership system. Iroh uses QUIC, an encrypted transport with multiple
streams. An edge adapter could wrap a bidirectional
[Iroh stream](https://docs.iroh.computer/concepts/endpoints)
in the [dialer and listener contracts](../../crates/collective-transport/src/dialer.rs)
and reuse the HTTP framing. Bind Iroh's endpoint ID to the expected
scoped peer, never make it a global Collective identity. Preserve
deadlines, cancellation, byte limits, caller checks and error meanings.
Compose adapters in the binary per
[ADR 0007](./0007-workspace-layout-and-dependency-rules.md). Real I/O
and library types stay out of deterministic host and simulator code.

- [Address lookup](https://docs.iroh.computer/concepts/address-lookup)
  resolves an **already known** endpoint ID, not who holds a book.
  The [N0 preset](https://docs.iroh.computer/connecting/dns-address-lookup)
  publishes a signed address record (normally the home relay, optionally
  direct addresses) and enables public name lookup via DNS. That exposes
  associations and lookup interest. Start without publication, lookup or
  default relays; supply only approved routes. Check outgoing traffic.
  Reject an adapter that cannot keep readers out of public listings.
- [NAT traversal](https://docs.iroh.computer/concepts/nat-traversal)
  can coordinate simultaneous outgoing packets to open a direct path.
  Trying this can reveal addresses to the other peer. Carrier-grade NAT
  (CGNAT), where customers share addresses, or restrictions on QUIC's
  UDP packets can defeat it. Traffic can start and stay on a permitted
  relay if that path works. Upgrade only to a validated direct path to
  the same peer when permitted. If a relay fails, try another mutually
  usable route within budget or report unreachable.
- [Relays](https://docs.iroh.computer/concepts/relays) can carry the
  **entire transfer**, not just the introduction. They are not anonymity
  services. Public capacity is rate-limited and not guaranteed. Paying
  an operator or self-hosting buys control at the cost of bandwidth,
  availability, maintenance and abuse handling. Do not make one fleet
  indispensable or assume that Iroh's reachability figures apply
  to these communities.

## Why this starting point

**Explicit hints alone** are the simplest control: little state and no
exchange traffic. They work when a listed holder answers, but cannot
turn a surviving non-holder into a path to new peers. A shared
**rendezvous service** could keep changing addresses current for everyone.
Requiring it concentrates knowledge of callers, operating costs and the
ability to block entry. Independent anchors can be replaced one at a
time and need only a local view. They still cost volunteer uptime,
disclose some social connections and can leave a small pool isolated.

Borrow specific ideas rather than adopting another membership system:

- [Dat discovery keys](https://dat-ecosystem-archive.github.io/how-dat-works/#discovery-keys)
  separate a lookup label from a readable address. Someone who knows
  the original can still recognize the label; it is not admission.
  [Hyperswarm topics](https://github.com/holepunchto/hyperswarm#hyperswarm-api)
  distinguish looking up servers from announcing one. Keep that
  distinction, not the default of doing both or a public topic for a
  private group.
- [BitTorrent's distributed hash table](https://www.bittorrent.org/beps/bep_0005.html)
  (DHT) spreads lookup work across peers without one tracker. It needs
  initial contacts, maintains routing state and exposes queries to
  other nodes. Do not require a global overlay or UDP to join.
  [Peer exchange](https://www.bittorrent.org/beps/bep_0011.html) instead
  refreshes contacts **after** bootstrap. Borrow bounded updates, not
  disclosure of everyone connected or treating a disconnect as departure.
- [Syncthing introducers](https://docs.syncthing.net/users/introducer.html)
  limit introductions to shared folders. Borrow the scope, not automatic
  device enrollment, removal or transferable introducer authority.
  [Relay fallback](https://docs.syncthing.net/users/relaying.html) and
  retrying a direct path are useful patterns, not permission to register
  with public relays or reveal addresses across privacy boundaries.

## Rollout and reasons to reconsider

The **hypothesis** is that a few independent sources plus limited
exchange improve verified reads after churn enough to justify extra
calls and exposure. No speed or availability win is established. Keep
known-peer operation as the control. Treat existing hints as candidates,
not permissions. Test in opt-in simulations and isolated
lab trials. Keep the preview and ordinary whole-graph replication
unchanged. There is no format migration.

Require [ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s paired
evidence, active floors and protected Holdout before adoption. Also
require independent security review, real network checks including
bridged Tor, and ADR 0012's active-attacker and passive-observer tests
before deployment. Simulation cannot certify privacy. Revisit the
architecture if independent anchors repeatedly disappear together,
biased referrals isolate honest readers, maintenance or relay costs
dominate, or a scoped alternative improves reach without extra disclosure.
Retain the simpler path if gains do not survive those checks.

## Implementation follow-up

Each item below is one pull request. These are outstanding experiments
and gates, not permission to deploy. [#230](https://github.com/timfpark/collective/issues/230)
owns scoped identity; the [preview join](https://github.com/timfpark/collective/issues/201)
does not implement network membership.

### Bootstrap simulation

- **B1. Bound the search for a first peer.** From this decision alone,
  add an opt-in `collective-host` contact policy beside `known_peers`,
  with test doubles for scoped sessions and admission. A stale chain,
  cycle or flood must stop within configured time, byte, contact and
  attempt limits. Show that an independent hint still gets a turn,
  revocation stops use and a reader never advertises itself.
- **B2. Replay a first read after publisher loss.** With B1, add a
  supplemental [simulator workload](../../crates/collective-sim-cli/docs/internal/README.md)
  using the [page fixture](../../crates/collective-sim-cli/src/fixture.rs).
  Compare explicit hints alone with the same hints plus bounded exchange.
  Fix the provider query rule, holdings, budgets and event schedule.
  Hosts see only local state and metered wire replies, never the catalog,
  topology, future events or failure labels. Vary anchor and publisher
  loss, sleep, outbound-only hosts, stale and biased referrals, returning
  readers and absent data. Reproduce success via a surviving anchor,
  failure within budget when all hints fail and recovery with an
  independent introduction. Audit every emission: no private leaks,
  direct dials in Tor-only mode or unwanted offers. A fully local read
  must send zero bytes.
  [#205](https://github.com/timfpark/collective/issues/205) covers a
  filesystem workload, not finding peers.
- **B3. Check whether more readers finish.** In B2's simulator report,
  give the fraction of attempts reaching an eligible peer, joining
  with a verified root and completing a read, separately. Measure
  median and 95th percentile (p50/p95) from cold start through the first
  verified page. Flag censored percentiles per ADR 0008. Count peers
  tried, total peer bytes and control messages and bytes, including
  failures and retries. Report distinct sources of accepted contacts
  and the largest source's share. Use identical paired seeds with
  [injected time and randomness](./0005-deterministic-simulated-network.md).
  Report direct, simulated Tor and mixed runs separately. Before adoption,
  freeze the candidate on the Full suite and confirm a meaningful paired
  gain on protected Holdout with disjoint seeds and no tuning. Preserve
  all [scorecard floors](../../scorecard/README.md). Reject replay drift,
  corrupt acceptance, live or durable storage over budget or pin eviction
  on any seed. Never re-baseline to pass.

### Real-machine reachability

- **R1. Establish a safe direct control.** Extend the non-shipping
  `collective-parity` harness after [#189](https://github.com/timfpark/collective/issues/189)
  (loopback only). Beyond loopback require explicit lab authorization,
  consenting endpoints and reviewed scoped session authentication
  (018 and transport security topic 029). Exchange a fixed public test
  payload over HTTP with transport encryption (TLS) on direct TCP
  between two machines. No draft objects or preview links. Verify exact
  replies, reject a wrong peer, record destinations and prove that
  cancellation ends all work.
  [#208](https://github.com/timfpark/collective/issues/208) checks read
  parity, not traversal.
- **R2. Test whether a home branch becomes reachable.** After R1 and
  validation of the scoped Iroh binding, add the optional adapter to
  the same harness. Repeat matched calls with the same budgets on an
  open path, behind home and carrier NAT, with UDP blocked and with
  controlled relays available, lost and restored. Record connection
  success rate and time to an authenticated session, direct upgrades,
  fraction requiring a relay, relayed bytes, reconnect after address
  change and failover time or failure. Require zero unapproved
  publication and traffic. Advance only an adapter whose measured
  reach and costs justify it; no automatic switch.

### Topic 036: separate shard transfer experiment

- **T1. Measure today's two ways to finish a shard.** Starting from
  [#96](https://github.com/timfpark/collective/issues/96), build an
  opt-in `collective-sim-cli` public-byte fixture. Compare the
  [point pulls](../../crates/collective-sim-cli/src/experiment/transfer.rs)
  with the [existing stream](../../crates/collective-host/src/shard_wire/client.rs),
  which already switches sources for remaining objects but uses one
  active stream. Fix providers in advance, vary source loss mid-transfer
  and verify identical completed bytes on paired direct and simulated
  Tor runs, reported separately. Record unique useful verified bytes
  per elapsed second, p95 verified completion time, completion fraction
  under loss and duplicate/retry bytes including failed transfers.
- **T2. Resume across several providers.** On T1's paired inputs test
  a bounded pipeline of disjoint missing objects through
  [`ShardFetchSource`](../../crates/collective-host/src/shard/fetch.rs).
  Switch sources on interruption; resume only from reverified objects.
  Compare all T1 measures. Inject corruption, duplicate objects, false
  lengths and failed flushes. Enforce [ADR 0014](./0014-shards-as-unit-of-replication.md):
  check raw CIDs before manifest lengths, distinguish bad peer bytes
  from a false manifest, reject unsolicited data, bound intake and
  retries separately from incremental storage, verify links and flush
  objects, inventory and retention metadata before counting a replica.
  No automatic seeding by readers.
- **T3. Compare with a controlled BitTorrent reference.** After T2 and
  an approved non-preview bulk path with non-draft data, run all three
  Collective arms and a pinned [libtorrent](https://www.libtorrent.org/features.html)
  build on the same real-machine rig. Match public payload, peers,
  per-link and total bandwidth, delay, loss and source departures.
  Disable external discovery and reader uploads. Check the same final
  bytes, compare all T1 measures at verification and report flush time
  separately. Do not compare wall time with virtual time or choose a
  transfer protocol in topic 035.
