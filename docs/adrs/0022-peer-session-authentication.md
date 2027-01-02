---
title: Peer session authentication and per-operation authorization
description: How to verify the library at the other end and decide whether to send the next page.
author: Collective contributors
ms.date: 2026-12-31
ms.topic: reference
keywords:
  - adr
  - networking
  - authentication
  - authorization
estimated_reading_time: 10
subsystems:
  - Networking
---

## Decision summary

Status: Accepted; amended 2026-12-31 by
[ADR 0043](./0043-direct-loopback-sessions.md)

**Authenticate the peer on this encrypted connection. Authorize each
operation separately.** Check the expected server before sending a
request. Name a caller only if the caller proves its identity on the
same connection. A public reader need not give a name. In a Private
Community both sides must also prove current membership before even
asking whether a book is available.

**Reuse the connection, not the permission.** For every request or
stream, recheck admission, local consent and the caller's right to
perform this operation on the requested data. Stop affected work when
that authority ends, even if the connection is still open.

**Scope.** [Topic 029](https://github.com/timfpark/collective/issues/239)
sets requirements for future peer sessions and lab candidates. It adopts
no protocol, library, wire or stored format and authorizes no lab or
deployment. The [draft preview](./0019-cli-sessions-and-hosting-consent.md)
stays public, disposable, in memory and limited to explicit numeric
loopback addresses on this machine. No discovery, persistent identity or
new network access. Only confirmed sharing opens a peer listener. Reject
private and Tor-only inputs before dialing.

*ADR 0043 selects rustls, contact-specific trust and a standard proof
to qualify for the first direct loopback read. The test root and
experimental proof below remain lab candidates only. No implementation
or lab is authorized.*

## Why the second request matters

Pine reads a page from Cedar Library. Cedar stops sharing the book.
Pine asks for the next page on the same connection. It may still be
talking to Cedar, but Cedar must not send the page. Conversely, if
Cedar moves, yesterday's permission to read cannot establish who now
answers at the old address.

Today's [HTTP pool](../../crates/collective-http/src/client/pool.rs)
matches idle connections by peer and endpoint (where to connect). The
[loopback transport](../../crates/collective-http/docs/external/README.md)
is plaintext and authenticates neither side. HTTP supports bounded
requests, not [bulk streams](https://github.com/timfpark/collective/issues/241).
The [contact search](../../crates/collective-host/src/contact/mod.rs)
uses stand-ins for sessions and admission. The configured
[membership list](../../crates/collective-host/src/collection/wire/scope.rs)
assumes a verified caller. None of these supplies the proof below.

## From a referral to a decision

Keep [ADR 0006](./0006-transport-independent-service-interfaces.md)'s
boundary. The host names logical peers and owns operation policy. The
router selects opaque endpoints. Only the adapter behind
[`StreamDialer` or `StreamListener`](../../crates/collective-transport/src/dialer.rs)
interprets the address and verifies the live channel. Across
`PeerTransport` and `PeerHandler`, convey the verified context, expiry
and cancellation signal, not library types, secrets or socket addresses.

1. **Resolve a route.** A local hit sends nothing. Before lookup, dialing
   or reuse, apply the strictest local, link and invitation restrictions.
   A peer pool is a group allowed to meet under one admission policy.
   Keep direct public, Tor-only public and each private pool separate.
   Private and Tor-only routes have no direct backend or public lookup.
   Require a current authorized private introduction before any private
   dial. Reject unsafe destinations, including local control services.
2. **Identify the intended peer.** Require a current contact verified
   under [ADR 0021](./0021-scoped-peer-identities.md)
   ([topic 018](https://github.com/timfpark/collective/issues/230)).
   Check the owner's signature, expected pool, serving role, logical
   name (`PeerId`) and verification key. Select an allowed endpoint and
   any adapter key from that exact revision and authenticated body.
   An address, referral or cached hint cannot replace them. An unknown
   public contact permits at most a bounded introduction, not a content
   request.
3. **Bind the identity to the channel.** Require fresh proof of control
   of the expected key on this end-to-end encrypted connection. A
   **channel binding** ties that proof to this particular handshake.
   Verify it against locally established facts, not values supplied by
   the claimant. Cover protocol purpose and version, pool, intended
   peer, both roles and direction (who calls whom), contact revision
   and body, selected transport, endpoint and adapter identities. Check
   the actual negotiated protocol and endpoint against that selection.
   Neither yesterday's proof nor proof by a relay forwarding the traffic
   identifies the other end.
4. **Check current admission.** [ADR 0020](./0020-joining-bootstrap-and-network-membership.md)
   owns membership. Public Commons is open. In a private pool both
   parties must verify each other's admission for this pool, role and
   session, including validity and known revocations. Bind the caller's
   admission to its temporary key. Never present a serving identity or
   forward a reusable invitation as a reader. Use already shared private
   context. Until both checks pass, exchange only bounded setup evidence:
   disclose no pool names, contacts, object identifiers, links, holdings
   or existence answers. Refuse if the adapter cannot do that.
5. **Check local consent.** Each end checks its operator's choices.
   Reading, keeping a copy, donating space, offering storage, introducing
   peers and serving are separate choices. A storage ceiling, invitation
   or outbound connection does not volunteer a host.
6. **Authorize the operation and resource.** Check outgoing intent before
   sending and incoming requests before lookup or dispatch. Require an
   explicit allowance for the caller's role, direction, operation and
   exact resource in this scope. Check even presence probes, background
   calls, stream opens and resumes. Limit a stream to the authorized
   objects and range. Enforce byte, rate and concurrency limits, open
   and idle deadlines and a finite lifetime. Neither membership nor
   knowledge of an identifier grants access. No peer can administer the
   host.

Server proof says nothing about the caller. Only the accepting transport
may set `AcceptedStream.peer_id` and hence
[`PeerContext::peer_id()`](../../crates/collective-transport/src/address.rs)
from a matching, channel-bound **caller** proof. Bind the caller's
temporary identity or explicit anonymous role into the session. Never
infer a caller from a request header, source address, route or relay.
Reject missing, stale or mismatched required evidence before application
traffic. No failure permits falling back to anonymous access, plaintext,
another pool or a different transport policy.

### Three callers

- **Anonymous public reader.** Pine verifies Cedar. Cedar sees `None`
  and allows a bounded fetch of an object in the confirmed public share,
  not a listing of other roots or a storage offer. Pine verifies the
  exact bytes against the requested content identifier (CID) before
  parsing. Pine earns no service credit and opens no listener.
- **Private blind helper.** Willow joins one manuscript pool by invitation.
  After mutual proof and admission, an authorized pull can fill its
  donated space with the agreed encrypted objects. Willow checks bare
  CIDs and visible links without a
  [read key](./0010-read-access-control-key-distribution-and-revocation.md).
  A read key would not grant network admission either.
  Serving them later requires separate consent, a serving identity and
  authorization for that transfer.
- **Unauthorized caller.** A former member sends a presence probe naming
  Willow in a header. Even a valid session key cannot restore revoked
  membership. Refuse before checking storage; reveal neither presence
  nor absence. Likewise deny an admitted helper asking outside its grant.
  Use [rejection](../../crates/collective-transport/src/error.rs), not
  `NotFound`. A timeout or lost path is not evidence of misconduct.

## When a connection stops being usable

Keep one verified session per connection. A pool match requires the
same scope, peer, contact revision and body, endpoint, adapter binding,
caller, roles, direction and privacy window. Isolate a reader by
collection, destination and browsing window; a publisher by publication
and destination. Neither borrows a serving connection, credential or
Tor circuit. Anonymous and identified sessions cannot substitute for
one another.

Check freshness with trusted, injected time. Stop at the **earliest**
contact, channel credential, admission, idle, client window or local
session deadline. A shorter grant or operation budget ends that work
sooner. Reuse cannot extend validity. Suspend on uncertain time or
rollback. Revocation takes effect locally when learned; offline peers
may have stale evidence until expiry. Bytes already sent cannot be
recalled.

When Cedar's contact 8 replaces 7, invalidate sessions for 7 **even
if the address is unchanged**. A planned key rotation needs fresh
contact, proof and admission for the successor, not transferred grants.
Stop on a conflict. Loss or suspected compromise requires a new
introduction under ADR 0021. Expiry alone is not retirement.

On any invalidation, including expiry, withdrawal, revocation, role
change, reader switch or reset, cancel affected dials, waiting calls
and streams. Close affected idle and checked-out connections and
invalidate resumption rights. Leave unrelated scopes and independently
confirmed shares alone.

Tie checkout to a live validity signal. Recheck after a dial or wait,
at checkout, before writing or dispatching, as streams advance and on
return to the pool. Serialize these decisions with invalidation: a late
completion for 7 can neither start a write nor put its socket back.
Return only a still-current connection after a complete, clean reply.
Cancellation, dropping the operation or a deadline must stop its I/O
and release tasks and permits. Discard interrupted HTTP connections.
The pool never replays an attempted request. Reauthorize even a safe
retry within the original budget.

## Which binding to evaluate

**Direct control.** Use a maintained Transport Layer Security (TLS)
library such as
[rustls](https://docs.rs/rustls/latest/rustls/struct.ConfigBuilder.html)
behind the dialer and listener. For the lab require a full
[TLS 1.3](https://www.rfc-editor.org/rfc/rfc8446.html) handshake over
direct TCP, a dedicated test trust root, normal certificate chain,
validity and service name checks, and the exact adapter key authorized
by the contact. Never turn off verification. For both lab candidates
disable early data (0-RTT), tickets and session resumption: even a
replayed read discloses interest.

Evaluate a signature by the scoped serving key over the context above
and the standard
[`tls-exporter` channel binding](https://www.rfc-editor.org/rfc/rfc9266.html#section-2).
Each side derives the binding locally from the completed connection
using the
[library exporter](https://docs.rs/rustls/latest/rustls/struct.ConnectionCommon.html#method.export_keying_material).
Verify with the expected key before HTTP/1.1 traffic. For a named
caller require its own proof with a distinct caller purpose so neither
proof works in reverse. The exporter alone proves no identity and is
neither a credential nor a secret key. Use one authentication exchange
per connection; close it when the session ends. This adds setup time
and limits reuse but keeps Collective keys independent of adapter keys.

**Why not certificates alone?** Ordinary server verification identifies
a service name, not Cedar in this pool. Mutual TLS can prove client key
possession too. [libp2p TLS](https://github.com/libp2p/specs/blob/master/tls/tls.md)
binds a separate host key to a certificate key and requires both peers
to identify themselves. This can save an exchange, but a stable client
identity links reads even if certificates rotate. Even with temporary
identities we still need scope, contact, admission and consent checks.

**Optional public-direct Iroh experiment.** Iroh's encrypted QUIC
connection can carry multiple streams. A relay might make a home
library reachable but exposes traffic patterns to its operator.
The dialer must compare the
[handshake's remote ID](https://docs.rs/iroh/latest/iroh/endpoint/struct.Connection.html#method.remote_id)
with the server's exact `EndpointId` in the signed contact. Include
it in the live scoped proof using that connection's
[exporter](https://docs.rs/iroh/latest/iroh/endpoint/struct.Connection.html#method.export_keying_material).
Never cast either endpoint ID to `PeerId`. A new server adapter key
needs a new contact. Authorize each stream separately; opening one in
reverse cannot turn a reader into a server. Allow path changes only
within approved routes to the same authenticated endpoint. Reject the
candidate if it cannot isolate endpoints by role and scope, prevent
unapproved traffic or preserve the HTTP contract. Never use it for
private or Tor-only traffic.

## Review and evidence still required

These are prerequisites, not authorization to run a lab.
[Topic 018](./0021-scoped-peer-identities.md#implementation-follow-up)
owns contact validation [#249](https://github.com/timfpark/collective/issues/249),
recovery [#260](https://github.com/timfpark/collective/issues/260),
scoped enforcement [#250](https://github.com/timfpark/collective/issues/250),
HTTP pooling [#263](https://github.com/timfpark/collective/issues/263)
and the common identity tests across adapters.

1. **Isolated binding.** [#240](https://github.com/timfpark/collective/issues/240)
   uses [in-memory streams and test identities](../../crates/collective-parity/docs/external/README.md#isolated-tls-binding).
   Require human review of
   the exact revision, trust configuration, proof inputs and ordering,
   replay rejection, deadlines, cancellation, cleanup and secret handling.
   Demonstrate no application bytes on failed authentication. Record the
   reviewed commit, reviewer, verdict and constraints in the pull request
   before merge. No external destinations or credentials in logs.
2. **Real loopback.** [#264](https://github.com/timfpark/collective/issues/264)
   combines that reviewed binding with #250 and #263. Review passing
   move, reuse, substitution, replay and withdrawal evidence through
   the actual HTTP pool before the
   [two-machine control](./0020-joining-bootstrap-and-network-membership.md#real-machine-reachability)
   (R1, [#234](https://github.com/timfpark/collective/issues/234)).
   R1 uses only fixed public test bytes in the
   [non-shipping harness](../../crates/collective-parity/docs/external/README.md),
   never draft objects, preview links or user data.
3. **Iroh only after R1.** [#252](https://github.com/timfpark/collective/issues/252)
   repeats #264's cases and accounts for traffic from startup through
   shutdown. Start from
   [Minimal](https://docs.rs/iroh/latest/iroh/endpoint/presets/struct.Minimal.html)
   with automatic publication, public address lookup (DNS and Pkarr),
   discovery and default relays disabled. Require zero unapproved
   traffic or identity disclosure. Only a reviewed **pass** for that
   revision can precede the reachability comparison
   (R2, [#242](https://github.com/timfpark/collective/issues/242)).

Each off-machine trial needs separate human approval of consenting
endpoints, routes, relays, traffic and test window. No unattended
external runs. Record sanitized evidence only. Neither simulation nor
passing a lab proves privacy: direct peers see network addresses, and
timing, volume and repeated requests can link activity. Deployment
still requires [independent review and live privacy checks](./0012-threat-model-and-privacy-goals.md)
and [scorecard evidence](./0008-scorecard-for-evaluating-changes.md).
