---
title: Scoped peer identities and authenticated endpoint changes
description: When to recognize a returning library, try a new address or require a new introduction.
author: Collective contributors
ms.date: 2026-12-31
ms.topic: reference
keywords:
  - adr
  - networking
  - peer identity
  - privacy
estimated_reading_time: 12
subsystems:
  - Networking
  - Simulation
---

## Decision summary

**Recognize a serving key within one peer pool, not a device at an
address.** A pool is the set of peers allowed to meet for a particular
purpose. A library can move networks without losing its name in that pool.
A signed contact update says which endpoints (addresses where a service
can be reached) to try. Require fresh proof of control of the same key on
the connection before treating the other end as that peer.

Use separate serving keys and endpoints for direct Public Commons, Tor-only
Public Commons and each Private Community. Readers and publishers use
short-lived outbound identities, never a serving identity. A planned change
of key can demonstrate continuity **only within that scope**. Loss of the
key requires a new introduction. Neither proof grants permission to serve.

**Scope.** This is a design for future networked hosts and simulation.
It selects no handshake, wire encoding, production cryptography or transport
vendor. The [draft preview](./0019-cli-sessions-and-hosting-consent.md)
remains public, in memory and limited to explicit numeric loopback addresses
on one machine. No persistent identity, discovery, announcement or new
network access. Reject private and Tor-only inputs before dialing. Only an
explicitly confirmed share can open a peer listener.

Status: Accepted; amended 2026-12-31 by
[ADR 0043](./0043-direct-loopback-sessions.md)

*Only for the single-object loopback step in ADR 0043, keep the serving
key, revision counter and verified history in memory for one run. Start
over with a fresh key, introduction and consent. The protected-state
requirements below still apply to any identity intended to return.*

## Who can recognize whom?

Cedar Library changes internet providers. Oak wants to recognize Cedar's
service at the new address, not the next tenant at the old one. Oak need
not learn that Cedar also preserves private manuscripts or that someone
at Cedar just read a book.

Use `(scope, role, PeerId)` for comparisons. A serving `PeerId` commits
to one verification key, role and pool. It is independent of addresses,
ports, relay URLs and the software carrying a connection. Generate a fresh
independent key pair locally for each serving role when the operator opts
in. Keep the secret and update counter in protected local state. Never
publish a common device key, certificate, signature or list of aliases.

| Role | Scope of recognition | Endpoint and lifetime |
| --- | --- | --- |
| Direct Public Commons server | One stable name for directly advertised public holdings. Peers can group those holdings. | Only direct contacts for this pool, until rotation or withdrawal. |
| Tor-only Public Commons server | Separate stable name, including for public archives whose access bundle requires Tor. | Its own Tor service (`.onion` address). No direct advertisement or route. |
| Private Community server or blind helper | A separate pseudonym (`CollectionPeerId`) for each invited collection. | Dedicated `.onion` and contact set visible only inside that pool. |
| Outbound reader | No persistent name. Isolate by collection, destination peer and short browsing window, within the selected network policy. | No advertised endpoint. Discard credentials, connections and Tor circuits on switch, idle expiry, window end or reset. |
| Outbound publisher | Fresh identity per publication and destination, separate from reads, service and signing the edition. | No advertised endpoint. Use fresh isolated circuits for Tor and its randomized relay handoff. Retire after the event. |

Cedar serves the direct commons, a Tor-only public archive and two private
collections on one computer. That means **four** independent serving keys
and **three** separate onion services. Never reuse keys, endpoints,
advertisements, credentials, contact stores, connections or circuits
across scopes. Switching from direct to Tor is a new introduction, not an
address change. An outbound-only host advertises no listener. Apply the
[ADR 0012 isolation rules](./0012-threat-model-and-privacy-goals.md)
before lookup, dialing or connection reuse: Tor-only and private scopes
have no direct backend, public address lookup or direct fallback. A dual
host runs separate routes, not one preference list.

## From an introduction to a request

Today [`PeerId` and `PeerContext`](../../crates/collective-transport/src/address.rs)
carry opaque names and optional caller information. The
[router](../../crates/collective-transport/src/router.rs) selects configured
endpoints. [Scoped host operations](../../crates/collective-host/docs/external/peer.md)
check a local list of private members and assume the transport authenticated
any supplied caller. The list cannot authenticate a connection. Distinguish
five decisions:

1. **Candidate.** [Membership (#229)](https://github.com/timfpark/collective/issues/229)
   finds candidates and owns introductions, retry limits and pool admission.
   Pass the locally selected scope, allowed routes, expected name if known,
   opaque endpoint hints, source and any owner-signed evidence separately.
   A link, cached address or third party's assertion is only a hint. At
   most try a bounded, policy-allowed public introduction without sending a
   content request. Never replace a known contact or probe a private pool
   on that evidence.
2. **Authenticated contact.** Check the owner's signed statement against
   the expected scoped key. In the open pool a self-signed contact can
   introduce a **new** peer with no history. It cannot replace Cedar.
   To identify a named branch, compare its key through an independently
   trusted channel, such as a fingerprint exchanged with the librarian.
   A forwarded owner statement is as useful as the original, never fresher.
3. **Verified session.** The [transport adapter](../../crates/collective-transport/src/dialer.rs)
   must verify fresh proof of key possession on this encrypted connection.
   Bind the proof to the channel, both roles and direction, scope, intended
   peer, selected contact revision and endpoint, including any adapter key.
   A recorded proof, a successful dial or an encrypted link to some other
   key is insufficient. Check the server before sending requests. Only
   proof from the **caller** can populate `AcceptedStream.peer_id` and
   hence `PeerContext`. Otherwise leave it `None`, even if a request header
   names a trusted peer. Never downgrade a failed proof to anonymous access.
4. **Admission.** Public Commons is open. For a private pool require a
   current, authorized introduction before dialing and mutual confirmation
   of admission bound to the session before disclosing pool information.
   Membership supplies scope, permitted role, validity and revocation
   state; the session supplies proof of the peer, not membership. Bind
   the client's admission proof to its temporary key without revealing a
   serving name or reusable invitation. If that is unavailable, refuse.
   Keep private names, contacts, object and shard identifiers, child links
   and even existence answers inside the pool.
5. **Authorization.** The host checks the current scope, admission, operation,
   requested resource, local consent and limits on each request or stream,
   including on reused connections. Allow bounded anonymous public reads
   of confirmed shares. No anonymous private probes, privileged calls or
   service credit. No peer can administer the host.

Give the handler the verified scoped caller or `None`, not the socket
address. End the session no later than the earliest applicable contact,
credential or client window expiry. The host addresses logical peers
only. The router enforces policy and selects eligible opaque
`EndpointDescriptor`s; only the edge adapter interprets their bytes
([ADR 0006](./0006-transport-independent-service-interfaces.md)).
Discovery, finding a provider for particular bytes and permission to
transfer them are not consequences of recognizing a key.

### Which address is current?

The serving peer signs one bounded, complete replacement, not individual
hints to merge. Persist each revision before issuing it for that key.
Cover the protocol purpose (contact, rotation or withdrawal), scope, role,
peer and verification key, increasing revision, issue and expiry times,
and the full set of transport-tagged endpoints with any expected adapter
identities. Neither reachability nor ownership of the underlying network
address follows from the signature.

Check bounds, policy, key binding, signature and validity **before**
changing state. Require a finite locally capped lifetime, measured from
issue, not receipt. Use injected time. Reject future or expired statements;
if elapsed time is uncertain after a restart, wait for trustworthy time
and fresh evidence. Never extend validity by replay or clock rollback.

| Evidence for the same scoped key | Action |
| --- | --- |
| Invalid, wrong scope or lower revision | Reject without displacing a good contact. |
| Same revision and same authenticated body | No change, including to expiry. |
| Two valid different bodies at the same revision | Stop using both. Retain the conflict for independent confirmation; arrival order or a later number cannot resolve it. |
| Higher valid revision for an active key | Record the new revision and body identifier together, replace the routes and invalidate old sessions. Never wrap the counter. |
| Expiry, withdrawal or admission revoked | Stop routing and cancel affected dials, streams, pooled connections and resumption rights. Expiry alone does not retire a key. |

Keep the highest accepted revision, body identifier, conflicts and retired
keys even when dropping addresses from the cache. A returning peer
can use a still-valid contact for a **new** session, never as a saved
session or an admission decision. Recheck the revision and permissions
before dispatch so an in-flight dial cannot revive an old route. No cache
can reveal a newer statement withheld while offline. Expiry bounds this
uncertainty; it does not guarantee instant revocation.

## Cedar moves, rotates and leaves

- **Move and return.** Oak knows Cedar's key and contact 7. Cedar moves
  while Oak is offline. On return Oak gets an unverified address from a
  neighbor. Oak does not install it.
  If 7 is still valid, Oak may try it; a new tenant cannot prove Cedar's
  key. On receiving Cedar's valid contact 8, Oak replaces 7 and verifies a
  fresh connection. Replaying 7 fails. If 8 expires, rediscover a newer
  statement for that key in the same pool. Without a reachable source ask
  for a fresh introduction. A timeout warrants backoff, not a finding of
  departure. Local reads still work.
- **Planned rotation.** While the old key is trusted, both old and new keys
  sign the same time-limited transition naming each other, the unchanged
  scope and role, and the next revision of the old key. Retire the old
  name and close its sessions. Require a fresh contact and live proof from
  the successor and check admission anew. A returning Oak needs an
  unbroken, valid transition from its remembered key. Conflicting successors,
  a missing step or expired proof require independent confirmation.
- **Loss or suspected compromise.** On local evidence or trusted notice,
  remove the old routes, close sessions and reject even signed rotations
  from that key. Revoke admission through the pool where applicable.
  A new key at Cedar's old address starts as a stranger. Confirm the new
  fingerprint separately and obtain fresh private admission. Do the same
  if restoring a backup cannot establish the last issued revision. Do not
  infer continuity from a name, disk contents or an invitation.
- **Withdrawal.** Stop the local service immediately, even offline. For
  permanent retirement distribute a signed final withdrawal in that pool
  when possible. Recipients remove routes, close sessions and reject
  further updates by that key. Others may retain stale contacts until
  expiry. Stopping a share is not permission to resume it after restart.

Keep local, aging observations of verified service across an address move.
A proven rotation can preserve the history as one lineage, not two peers.
Never copy live grants, balances or replica claims to a successor. Start
replacements without credit. Do not export reputation or attach it to
readers. If `Cedar-East` and `Cedar-West` answer storage challenges from
one shared disk, count **at most one** independent copy. Different keys
prove neither different disks nor different operators. Never give up a
local copy on that evidence
([ADR 0017](./0017-shard-redundancy-placement-and-repair.md)).

### Reading and helping without serving by default

Pine opens a public page. A local hit sends nothing. Otherwise Pine
authenticates the server, fetches missing objects without identifying a
server of its own and checks each object's exact bytes against its content
identifier (CID) before parsing. Closing the reader discards its temporary
identity. No donation, listener, announcement or re-serving follows.

Willow accepts a helper invitation to one manuscript pool. Donating space
and serving each need separate consent. This blind helper can verify and
relay encrypted bytes using bare CIDs and visible links. It receives no
decryption key (`ObjectKey`). Admission and
[read access](./0010-read-access-control-key-distribution-and-revocation.md)
can be withdrawn independently. No contact carries a read key or says why
an object is kept. A peer name is neither a `CollectionId` nor an author,
publisher or governance signature. Keep those keys separate. Moving or
replacing a peer rewrites no edition, citation or
[signed head](./0013-commit-history-edition-chaining-and-mutable-heads.md).

## Reuse and alternatives

- **One stable device.** [Syncthing device IDs](https://docs.syncthing.net/dev/device-ids.html)
  are fingerprints of certificates checked against a configured list
  during connection setup. Borrow that distinction between lookup and
  authentication. One persistent identity is easy to pair and reconnect,
  but links every use. [Local and global discovery default to on](https://docs.syncthing.net/users/security.html):
  neighbors see the ID and port, and the service can associate the ID
  with an IP address. Do not adopt that identity or discovery model.
- **Use a transport's key directly.** An [Iroh endpoint](https://docs.iroh.computer/concepts/endpoints)
  has a public key as its `EndpointId`. A fresh endpoint normally gets a
  new key; saving its secret preserves the ID across restarts. Reusing
  that ID avoids a second binding but exposes a common handle across
  connections and ties rotation and migration to one backend. Even
  separate Collective aliases for one endpoint leave that link intact.
  [Address lookup](https://docs.iroh.computer/concepts/address-lookup)
  with the [N0 defaults](https://docs.iroh.computer/connecting/dns-address-lookup)
  publishes a signed record mapping the ID to its home relay via Pkarr
  and enables lookup through the Domain Name System (DNS). Publishing
  direct addresses is optional. Signing hides neither the association
  nor the lookup and does not authenticate a Collective contact.
- **Independent Collective keys with an optional adapter mapping (chosen).**
  Keep Iroh only as a direct-mode experiment. Start without automatic
  publication, lookup or relays (`Minimal`), use isolated endpoints per
  role and scope, and bind the exact adapter ID in the signed contact and
  live channel proof. Never cast an `EndpointId` to `PeerId`. An adapter
  key change needs a new contact, not a new Collective name. This costs
  extra keys, checks and connections; a relay can still observe metadata.
  Reject an adapter that cannot suppress unsolicited traffic or isolate
  clients. This does not replace the shared HTTP transport or carry Tor.
- **Rotate everyone on every connection.** This avoids a reusable name
  but loses provider continuity and local service history. Pay the cost
  of short-lived credentials for clients instead, amortizing connection
  setup only within one allowed window.

## Compatibility and evidence needed

Existing names, test identities and address-only links gain no authority.
Treat old hints as candidates; fail closed where a verified binding is
required. Keep handshake design, key formats, wire versions and algorithm
selection for separate work including topic 029. This decision changes no
stored format and claims no measured improvement.

Direct peers can still correlate source IPs. Peers can group requests
within a session. Even on Tor, timing, volume, uptime, distinctive requests
and small pools can link activities. **A peer ID does not promise anonymity.**
Revisit if isolated services exhaust host resources, returning branches
often require manual recovery, update traffic or reconnect time breaches
budgets, or observation or independent review finds unacceptable linkage.

## Implementation follow-up

Each item is one pull request. [#229](https://github.com/timfpark/collective/issues/229)
owns bootstrap, membership policy and the reachability comparison, not
identity proof. Use supplied candidates and admission decisions in these
tests; neither decision waits on the other.

1. **Recognize a moved branch.** After this ADR, add scoped contact checks
   to `collective-transport` with an injected verifier and clock. Only a
   valid newer statement changes the intended route. Test reordered,
   duplicate, expired, conflicting and wrong-pool updates and clock loss.
2. **Recover or retire a name.** After 1, persist `collective-host` contact
   decisions across a test store flush and restart. A proven rotation
   retires the predecessor; loss, withdrawal and conflicting successors
   cannot restore sessions, grants or credit by replay.
3. **Keep callers and sessions separate.** After 1 and 2, enforce session
   scope with a test verifier at `AcceptedStream`, `PeerContext`, the router and
   [`CollectionScope`](../../crates/collective-host/src/collection/wire/scope.rs).
   Hints and headers leave callers unknown. A private probe fails without
   both proofs. Moving, revoking or resetting during a dial or stream
   cannot reuse the old session or affect another scope.
4. **Measure return after a move.** After 3, add a deterministic
   `collective-sim-cli` trial using [host lifecycle events](../../crates/collective-sim/docs/external/README.md).
   Model distinct roles on one host rather than treating the
   [simulator's supplied caller](../../crates/collective-sim/src/network/transport.rs)
   as proof. Pair scoped updates against fixed contacts without automatic
   updates, with identical introductions, churn, faults and seeds. Replay
   moves, sleep through expiry, stale delivery, rotation and key loss with
   and without reintroduction. Report direct, simulated Tor and mixed hosts
   separately: correct reconnects by deadline per eligible return, failures,
   median and 95th percentile time to verified reconnect, update messages
   and bytes including retries. No false continuity; repeat traces must match.
5. **Detect disclosure on every path.** After 4, audit every `collective-sim`
   lookup, dial, handshake, advertisement, request, reply, stream chunk,
   retry and pool or circuit reuse against the permitted roles and pools.
   Include simultaneous serving, reading and publishing. Inject violations
   to prove detection. Require zero cross-scope identity or endpoint reuse,
   private data outside its pool, read key or pin leakage, circuit isolation
   failures or Tor-only direct dials on every seed.
6. **Verify a real connection.** After 3 and topic 029's authenticated
   binding, test a direct dialer and listener outside the preview through
   [HTTP connection reuse](../../crates/collective-http/src/client/pool.rs).
   Require a successful scoped move and reject substituted keys, replay
   on another connection and reuse after withdrawal before sending data.
7. **Validate the Iroh mapping.** After 6 and the controlled direct harness
   from #229, run the same binding cases through an isolated
   `EndpointTransport` candidate. Capture startup through shutdown. Require
   no implicit address publication or lookup, no shared endpoint ID across
   roles and rejection of a mismatched adapter ID. Drop the candidate if
   it fails, regardless of reachability.

Before adoption apply [ADR 0008](./0008-scorecard-for-evaluating-changes.md):
preserve every active floor and safety gate, including byte integrity,
storage budgets, pins and deterministic replay. Compare paired Full runs
and gate on protected Holdout separately per profile. Never rebaseline in
a protocol change. The exhaustive audits are distinct from Stage 3
estimates of reader, holder and publisher attribution using only sampled
observers' transcripts. Stage 3 remains inactive. Before production rollout
also require independent human review of key custody, admission, recovery
and channel binding and real-machine direct and bridged-Tor leak tests.
