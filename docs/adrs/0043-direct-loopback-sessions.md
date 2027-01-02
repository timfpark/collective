---
title: Authenticating a direct loopback read
description: How Maya checks that she reached Sam before asking for an object, and how Sam can stop the next read.
author: Collective contributors
ms.date: 2026-12-31
ms.topic: reference
keywords:
  - adr
  - networking
  - tls
  - peer identity
  - consent
estimated_reading_time: 11
subsystems:
  - Networking
  - CLI
  - Storage
  - Docs
---

## Decision summary

Status: Accepted; amends
[ADR 0021](./0021-scoped-peer-identities.md);
amends [ADR 0022](./0022-peer-session-authentication.md);
amended 2027-01-01 by [ADR 0047](./0047-loopback-key-separation.md)

*Effective 2027-01-01, [ADR 0047](./0047-loopback-key-separation.md)
replaces Q1's second certificate and RFC 9261 proof and updates the
corresponding [qualification requirement](#what-blocks-556) to qualify
an RFC 9266-bound Ed25519 serving-signature exchange before HTTP on
rustls. The TLS endpoint checks, Q2 through Q4 and required traces stay
in force.*

**Verify Sam before sending the request.** A content identifier (CID)
lets Maya check the reply. It cannot tell her who will learn what she
asked for. Confirm Sam's public serving key independently, check his
signed address and require fresh proof of that key on the encrypted
connection. Sam must still allow this exact CID on **every** read.

**Use rustls with full Transport Layer Security (TLS) 1.3.** Trust
certificates only for that contact. Qualify TLS Exported Authenticators
for the separate proof of the serving key before HTTP. Keep
implementation on hold pending specification, library support and
independent review.

**Scope.** [#635](https://github.com/timfpark/collective/issues/635)
answers the [four questions on #556](https://github.com/timfpark/collective/issues/556#issuecomment-8245444737).
Use two foreground processes and a numeric loopback address (confined
to one machine) for one synthetic public v1 object. **Durable means
the format, not retention.** Keep keys, history and objects in memory
for this step only. Human merge required. This design assigns no
identifiers, freezes no bytes and authorizes no implementation,
listener, lab or deployment.

## Q1. How does Maya recognize Sam?

### Trust the introduction, not the file

A **contact** is a signed statement of where to try a peer. Anyone can
make a key, sign a contact and listen on a recently vacated port.
Before the first dial, Maya gets two full fingerprints (cryptographic
summaries) from Sam's live display, independently of the contact file:
one for his serving key and one for the current statement. Require both
to match. File ownership, a valid self-signature or trusting the first
connection cannot replace this trusted introduction.

Select the direct public pool (`PublicDirect`) and `Server` role
locally. Check that the logical name (`PeerId`) commits to that pool,
role and exact serving verification key, then verify the owner's
signature on the complete statement and check its history and lifetime.
The name survives a port change. It is neither a network address nor
the identity of the person who published the object.

### Verify the network endpoint

Use [rustls](https://docs.rs/rustls/latest/rustls/) with its AWS-LC
provider via `tokio-rustls`. Require a new full
[TLS 1.3 handshake](https://www.rfc-editor.org/rfc/rfc8446.html) for
each connection. Disable early data (0-RTT), tickets, session caches
and resumption at both ends. Even a replayed read reveals interest.

1. **Trust one issuer for one revision.** Sam generates a fresh private
   certificate authority (CA) in memory. It certifies just two distinct
   keys: the adapter key for the network connection and the scoped
   serving key for the proof below. Erase the issuer's secret after
   issuance. Bind its public certificate and the exact adapter public
   key (SubjectPublicKeyInfo, or SPKI) in the signed endpoint's
   `adapter_id`. Install nothing on the machine. Never take a trust
   anchor from the handshake.
2. **Use ordinary certificate verification.** Give the rustls
   [WebPKI verifier](https://docs.rs/rustls/latest/rustls/client/struct.WebPkiServerVerifier.html)
   only that anchor. Separately check the anchor's CA status, signing
   usage and dates. Require a directly issued, non-CA server certificate,
   valid dates and signatures, allowed algorithms, server authentication
   and digital signature usage. Reject known revocations without online
   lookups. Check the server SPKI **in addition** to the chain and TLS
   handshake signatures.
3. **Name the selected IP.** Use
   [`ServerName::IpAddress`](https://docs.rs/rustls-pki-types/latest/rustls_pki_types/enum.ServerName.html).
   Require the exact IP address in the certificate's subject alternative
   name. No DNS lookup, Server Name Indication (SNI), common name or
   wildcard substitute. A certificate does not check a port. Match the
   actual remote address at the dialer and local address at the listener
   to the signed IP **and port**.
4. **Select one protocol.** Offer and require exactly one versioned
   Collective direct-session value in TLS Application-Layer Protocol
   Negotiation ([ALPN](https://www.rfc-editor.org/rfc/rfc7301.html)).
   It means authenticated setup followed by HTTP/1.1. Plain `http/1.1`
   would promise HTTP immediately. Reject absent, different or lab
   values. The reviewed wire specification must supply the exact value;
   until then there is no permitted match.

System roots cannot distinguish two services at the same loopback IP.
A custom verifier accepting a self-signed leaf by key alone could skip
name, usage or time checks. The extra issuer and certificates cost
setup time and bytes but keep standard verification and confine trust
to this contact. No shared root, test CA or verification bypass.

### Prove the separate serving key

TLS proves live control of the **adapter** key. A signed contact only
shows that Sam authorized that key at some point. Neither proves his
serving key is present now. Mutual TLS alone would also require a
client credential without establishing the selected contact revision.

Choose [TLS Exported Authenticators (RFC 9261)](https://www.rfc-editor.org/rfc/rfc9261.html)
for qualification. This standard lets a peer prove another certified
identity on the same TLS connection. After both sides verify the full
handshake, including the client's `Finished` message, Maya requests a
server authenticator. Validate the second certificate under
the same issuer, name, usage and time rules, matching its SPKI to
the **independently confirmed serving key**, not the adapter key.
Require the standard signature and `Finished` checks. Each side derives
the role-specific binding from its own connection, never from the other
party's message. An empty authenticator means refusal.

The request **context** identifies what this proof covers. Require a
fresh, unpredictable, single-use context. Both sides check it against
local facts: protocol purpose and version, negotiated ALPN, pool,
intended peer, both roles, direction, anonymous or named caller,
revision and identity of the entire signed body, direct transport,
exact endpoint and adapter identity. Sam checks his own current
listener and contact, never just what Maya sent.

**#556 admits only an explicitly anonymous public `Reader`.** Bind that
choice to this session and leave `PeerContext::peer_id()` as `None`.
It does not hide the source address or prevent linking requests.
Reject named mode here. Before allowing it later, verify the server
first, then require a separate client authenticator for an independently
authorized temporary reader key, bound to the same selection in the
opposite direction. Only the accepting adapter can set the caller's
name. Neither a header nor a missing or failed proof can change modes.

Until both ends have accepted setup, allow only bounded TLS and
authentication evidence. No HTTP, operation, CID or presence answer.
On failure close the connection. Never retry as anonymous, use another
route or fall back to plaintext.

**There is a gap.** The [rustls exporter](https://docs.rs/rustls/latest/rustls/struct.ConnectionCommon.html#method.export_keying_material)
is not an authenticator implementation. [RFC 9266](https://www.rfc-editor.org/rfc/rfc9266.html)
identifies a channel, not a peer. Do not promote the parity harness's
signature over that binding or build a new handshake. RFC 9261 supplies
its own exporter rules, not Collective's context, framing or agreement
on completion. [Require these before #556](#what-blocks-556).

## Q2. What do the two operators do?

Proposed command-line interface (CLI), **not available today**. Use
the installed `collective` in two clean, separate accounts without
running hosts. Each process owns its host in the foreground. No
attachment to another session. Refuse uncertain ownership. `C` is the
full [public v1 text CID](../../spec/formats/public-object-v1.md#content-identifier)
of the built-in [synthetic leaf](../../spec/vectors/public-object-read-v1/manifest.json).
`D` is a different valid CID. `K` and `F` abbreviate full fingerprints.

```text
Sam   collective loopback-v1 serve 127.0.0.1 --contact-out sam/one
      Public v1 | Direct, this machine only | Memory only
      Synthetic leaf C, 25 bytes. Anyone here can keep a copy.
      Share for up to 5 minutes or until this terminal closes? [y/N] n
      Not shared. No listener or contact.
Sam   collective loopback-v1 serve 127.0.0.1 --contact-out sam/one
      Same review. [y/N] y
      Serving C at 127.0.0.1:49152. Key K, revision 1, contact F.
      Type withdraw or press Ctrl-C to stop.
      Copy the public contact to Maya's account. Check C, K and F in person.
Maya  collective loopback-v1 fetch --contact maya/one
      Public v1 | Direct, this machine only | No listener. Donated: 0 B
      Enter the two fingerprints from Sam's terminal: K F
      Contact confirmed. Not connected.
      fetch> get C
      Server verified. Verified C (25 bytes). Not retained.
      fetch> get D
      Read refused. No object returned.
Sam   serve> withdraw
      Stopped sharing. Copies may remain.
Maya  fetch> quit
```

Verify the fixed example before review. Show the address choice,
audience, full CID, size, owner and deadline. Only explicit approval
permits binding one OS-assigned port and exporting the signed contact.
Decline, lost input or a changed proposal grants nothing.
Stop and clean up on setup or export failure. Never serve a path,
account contents, a child of C or another object by implication.

Sam transfers **only public contact bytes** for Maya to place in her
own private directory. Use a new owner-only regular file (mode `0600`,
directory `0700`) per handoff. Check the opened file and directory;
reject links, wrong ownership, shared access and replacement races.
Cap input at 16 KiB before parsing. Accept one versioned, signed
binary record: purpose, pool, role, peer, public verification key,
revision, issue and expiry times and one complete direct endpoint
including its adapter binding. A final withdrawal has no endpoint.
Reject noncanonical, duplicate, unknown or trailing data. No secrets
in files, arguments, output, activity records or diagnostics.

Accept only `127.0.0.1` or `::1`, with a nonzero port in the contact
(`127.0.0.1:port` or `[::1]:port`). Check both local policies and the
entire input before lookup, dial or reuse. No hostnames, wildcards,
address aliases, control services, redirects, discovery, proxies or
alternative destinations. Reject private, Tor-only, draft, mixed and
URL inputs without dialing.

Only `get` requests bytes. Check the complete bare CID locally before
dialing. Write only the complete verified raw object to standard output
on success. Discard it after delivery so the next read tests the
connection again, not a cache hit. Use standard error for prompts,
receipts and errors. Distinguish
an untrusted contact, failed peer verification, refusal, lost connection
and corrupt reply. None yields object output.

## Q3. Where does verification live?

Start with a dedicated direct adapter module in `collective-cli`
(`binary`, `io`). Keep socket I/O, OS randomness, trusted time
acquisition, certificate handling and the implementations of
`ContactVerifier` and `SessionVerifier` there. The CLI composes three
interfaces under [ADR 0006](./0006-transport-independent-service-interfaces.md):

1. [Transport contracts](../../crates/collective-transport/docs/external/README.md#use-a-scoped-connection)
   select a verified route and a short-lived reader window for this
   destination and run. The adapter implements `StreamDialer::dial_session`
   and `StreamListener`. Supply opaque evidence, local observations and
   cancellation from the **same stream**. Register no address-only backend.
2. [HTTP](../../crates/collective-http/docs/external/README.md#reuse-a-verified-connection)
   provides framing and the bounded pool. Register `HttpPeerTransport`
   as a session dialer. Only `TransportRouter::open_session` can release
   a verified `RoutedSession` to the client. On acceptance require
   `AcceptedStream::authenticate` against this `SessionAcceptor` before
   `serve_connection` can reach the handler.
3. [Host policy](../../crates/collective-host/docs/external/peer.md#exact-public-object-reads)
   checks object reads. Give `PeerClient` only that session. Use
   `Host::with_public_object_share` for the exact grant. Keep TLS types,
   socket addresses and secrets out of the deterministic core. No
   application schemas or read keys at the host or transport boundary.

Putting verification beside the plain TCP preview in `collective-http`
would burden every framing user with this trust policy. A separate
`implementation`/`io` adapter would let another binary reuse it, but
there is only one consumer. Under [ADR 0007](./0007-workspace-layout-and-dependency-rules.md)
extract it only for real reuse or a hard isolation boundary. An
extracted adapter may depend only on contracts and kits within the
workspace, never on HTTP or host as sibling implementations. Keep
composition and integration tests in the binary.

## Q4. What survives a restart?

**No trusted state.** Select `FormatPolicy::DurableOnly` on host,
client and bounded in-memory store before input. Do not use the
draft default. A memory flush orders changes within the run; it is
not a disk receipt. No pin, publication, donation, announcement,
re-serving by a reader or background service.

Generate a fresh serving key per owner and scope and fresh TLS
credentials per revision. Never reuse or derive them from publisher,
reader, content or account-store keys. Keep one verified
[host contact history](../../crates/collective-host/docs/external/host.md#remember-a-serving-key)
per scope and role through the run, even across disconnects. Record
each next local revision and body identity before export. Never wrap
the counter or evict a decision to make room.

- `serve> move 127.0.0.1 sam/two` requires another review. On approval,
  drain the old listener and grant, bind a new port and issue the next
  complete contact under K. `fetch> update maya/two` checks the signed
  replacement against K. Invalidate the previous generation even if the
  address did not change. Only a new `get` can start a fresh handshake.
- Only a valid higher revision can replace an active contact. Reject
  lower or invalid updates without displacing it. An identical body at
  the same revision cannot extend expiry. Two different valid bodies at
  that revision freeze the peer, even if a higher number arrives.
  Require independent resolution. A verified final withdrawal retires
  the key for the run. Stopping a share cancels it locally without
  waiting for a signed withdrawal to reach anyone.
- Use trusted injected time. Reject future or expired statements.
  Cap validity at five minutes from issue and never extend the approved
  offer. Stop on clock rollback or uncertain time. Expiry bounds the
  risk of a withheld update but does not retire the key.

On exit discard history, erase secrets and remove owned temporary
exports. Copies or crash leftovers confer no trust. Restart requires
fresh independent introduction, new serving credentials and explicit
consent, never a saved listener. **No cross-restart rollback protection.**

This narrow exception to ADR 0021 does not need
[#385](https://github.com/timfpark/collective/issues/385).
Keeping an identity, remembered contacts or objects would require its
single-owner protected store and [ADR 0026](./0026-local-store-protection.md).
Continuity additionally needs reviewed key custody and recovery of
issued counters, accepted revisions and body identities, conflicts,
retirements and time evidence against an independent rollback checkpoint.
If continuity becomes required, block on that work. Never substitute
memory for failed protection or restore permission to serve.

## Evidence required from #556

Use the unchanged [#554 operation](../../spec/formats/public-object-read-v1.md):
`v1.object.get`, wire version `0x01`, one bare CID. Bound the request
at 259 bytes (36 here) and the raw reply incrementally at 4 MiB.
Verify all raw bytes against the CID **before** parsing the envelope,
caching or releasing anything. A mismatch is `IntegrityMismatch`.
An invalid envelope after a match is not a serving-peer fault.

Before borrowing a connection and again before writing, check the
current route, reader window, admission and intent for this operation
and CID. A connection belongs to one verified contact generation,
endpoint, caller and role pair. Never swap in a matching address.

On **every** inbound call, even after a wait, check the accepting
listener, generation, admission, role, direction, consent, operation,
exact `ShareResource::Object(C)` and limits **before storage lookup**.
Reject all probes, other operations and stream opens. Hold the grant
and concurrency slot through the final flush. Only an authorized lookup
can return `NotFound`. Reuse only after a complete, clean reply.
Serialize invalidation with writes, dispatch and return to the pool.
Never replay an attempted request.

For this exercise allow two connections including pending handshakes,
one call at a time on each. Bound buffers, admission rate and idle
time. Limit setup to five seconds and 64 KiB per direction within the
30-second monotonic call deadline through the last byte. Apply the
earliest contact, certificate, admission, grant, reader, idle or owner
deadline. Progress cannot extend an absolute deadline.

Require these traces from isolated installed processes on numeric
loopback and controlled races with contract doubles. Count TLS/setup
separately from attempted HTTP writes, bytes, dispatches and lookups.

| Case | Required observation |
| --- | --- |
| Confirm, then `get C` twice | One full handshake, two authorization decisions and two exact 25-byte replies. A second reader cannot borrow this connection. |
| Wrong fingerprint, bad contact signature, stale or expired contact, forbidden route or already cancelled | Zero dials and zero reuse for the attempt. |
| Wrong peer at the old port, wrong certificate, name, adapter, protocol, role or body, replay on a new connection, failed admission | Close before any HTTP write, CID, dispatch or lookup. No application data in either direction. |
| Move during setup or while idle | Late completion cannot write or return to the pool. The old handle fails. A fresh handshake on revision 2 returns C; replaying 1 cannot restore it. Repeat without changing the port. |
| Learn of a valid final withdrawal | Close existing sessions. Even a higher signed contact for the retired key cannot cause a dial. |
| Ask for D or withdraw permission for C after a successful read, keeping the connection valid | The next call on that socket gets `Rejected` before lookup. No existence answer or object bytes, whether present or absent. |
| Expire, cancel, drop or withdraw during setup, checkout or a blocked reply | Cancel affected work and discard interrupted connections. No more writes or partial result. Already sent bytes cannot be recalled. An unrelated session still works. |
| Withdraw the offer, lose the owner or restart | Stop accepts immediately. Close the listener and idle and busy connections. Drain tasks, timers and permits before reporting success. No restored authority. A leftover file alone cannot reconnect. |

## What blocks #556?

1. **Human decision.** Keep [#556](https://github.com/timfpark/collective/issues/556)
   on clarification hold until a human reviews this ADR, reflects Q1
   through Q4 and the gates below in its scope and acceptance criteria,
   and explicitly releases the hold. Merge is not implementation approval.
2. **Binding qualification.** Require a maintained RFC 9261 integration
   with the selected stack. Publish a versioned, language-neutral
   specification under [spec/formats](../../spec/formats/README.md)
   for scoped key and peer names, signatures and exact contact body
   identity, withdrawal, certificate profile, ALPN, bounded setup,
   context binding within the RFC's 255-byte limit, order, completion,
   failures and handoff to HTTP. Require exact positive, boundary,
   malformed, substitution and replay vectors, independent second-language
   agreement and independent security review. If library support is
   missing, the binding ambiguous or evidence incomplete, stop. A
   different mechanism requires a new human decision.
3. **Implementation review.** Require independent human review of the
   exact build, dependencies, trust configuration, key handling and
   passing traces. Record sanitized counts, cleanup, reviewer, verdict
   and limits, never keys, proofs or captures. Recheck a changed build.
   [#240 and #264](../../crates/collective-parity/docs/external/README.md#isolated-tls-binding)
   supply comparison cases, not production identities, code or approval.

The [draft preview](./0019-cli-sessions-and-hosting-consent.md) stays
unchanged. No new or repurposed links, migration or dependency on a
publication CLI. This step proves neither publisher authority nor
[M4's two-account handoff](./0032-collective-0-1-acceptance.md#a-url-is-not-permission).
Leave one-URL bootstrap to [#557](https://github.com/timfpark/collective/issues/557)
and [link roles](./0038-link-targets.md) to #534.

The supervised lab (#234) needs separate human approval and a positive
result before the off-machine gate (#558). Preserve
[independent review and per-run approvals](./0032-collective-0-1-acceptance.md#who-can-authorize-a-run).
No off-machine testing or deployment follows from a local pass.
