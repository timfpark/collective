---
title: Keeping separate keys for a direct loopback read
description: How Maya could verify Sam's separate serving key and their choice of contact on one TLS connection before asking for an object.
author: Collective contributors
ms.date: 2027-01-01
ms.topic: reference
keywords:
  - adr
  - networking
  - tls
  - peer identity
  - contact revision
estimated_reading_time: 9
subsystems:
  - Networking
  - Docs
---

## Decision summary

Status: Accepted; amends [ADR 0043](./0043-direct-loopback-sessions.md)

**Keep two keys. Qualify a serving signature tied to the TLS connection.**
Maya reveals what she wants as soon as she sends a content identifier
(CID). Before that, she must verify Sam's serving identity and both must
accept the same current **contact**, Sam's signed statement of where and
how to reach him. Transport Layer Security (TLS) 1.3 authenticates the
connection's adapter key. It does not establish either of those facts.

Keep rustls and [Q1's endpoint checks](./0043-direct-loopback-sessions.md#verify-the-network-endpoint).
Instead of a second certificate and TLS Exported Authenticators
([RFC 9261](https://www.rfc-editor.org/rfc/rfc9261.html)), qualify one
Collective exchange **inside TLS, before HTTP**. Sam signs the selection
and a value both sides derive from this connection (a *channel binding*).
Maya verifies it with the serving key she confirmed independently.

**This amendment is accepted, not a qualified protocol.** It replaces only
the serving proof in Q1 of [ADR 0043](./0043-direct-loopback-sessions.md#prove-the-separate-serving-key)
and updates the corresponding [qualification gate for #556](./0043-direct-loopback-sessions.md#what-blocks-556).
ADR 0043's TLS endpoint checks, Q2 through Q4 and required traces remain
in force. #650 must now specify and independently qualify the binding
before #556 can start. Track RFC 9261 separately in #649, not as a
prerequisite or a fallback.

**Scope.** Keep [#693](https://github.com/timfpark/collective/issues/693)'s
limit of two foreground processes on one machine for at most five
minutes: a `PublicDirect` server and an explicitly anonymous `Reader`
using numeric loopback for one synthetic public v1 object. Keep identities,
history and objects in memory for this run. No persistent identity, named
caller, private pool, Tor or relay. This decision changes no dependency,
code, preview or wire format, assigns no identifiers and authorizes no
implementation, listener, network trial, lab or deployment.

## Could Sam use his serving key directly in TLS?

Under [ADR 0021](./0021-scoped-peer-identities.md), Sam's name (`PeerId`)
binds his pool, `Server` role and serving public key, not his address.
Sam signs contacts with the private half of that key pair. ADR 0043
calls for a distinct key for the network adapter on each revision.
Instead, suppose Maya required the TLS certificate's public key to match
the independently confirmed serving key exactly, **in addition** to
normal certificate verification and trust limited to that revision.
Compared with ADR 0043 this would save a key, a certificate and a
second proof exchange.

### What the handshake would prove

The [locked versions](../../Cargo.lock) are rustls 0.23.49,
aws-lc-rs 1.20.0 and tokio-rustls 0.26.6. The lockfile establishes
versions, not capabilities.

- The [parity configuration](../../crates/collective-parity/tests/scoped_tls/tls.rs#L96-L138)
  uses the [AWS-LC provider](https://docs.rs/rustls/0.23.49/rustls/crypto/aws_lc_rs/fn.default_provider.html)
  and [`with_single_cert`](https://docs.rs/rustls/0.23.49/rustls/struct.ConfigBuilder.html#method.with_single_cert)
  with a matching private key. It sets the
  [client](https://docs.rs/rustls/0.23.49/rustls/struct.ClientConfig.html)
  and [server](https://docs.rs/rustls/0.23.49/rustls/struct.ServerConfig.html)
  controls for full TLS 1.3 only. It uses a test key, name and protocol,
  not a qualified contact-signing credential.
- tokio-rustls exposes the [client](https://github.com/rustls/tokio-rustls/blob/8aebb7c9556ea8024c1b974b84a4a6f2e306889a/src/client.rs#L249)
  and [server](https://github.com/rustls/tokio-rustls/blob/8aebb7c9556ea8024c1b974b84a4a6f2e306889a/src/server.rs#L377)
  connections. [rustls connection state](https://docs.rs/rustls/0.23.49/rustls/struct.CommonState.html)
  exposes the handshake kind, version, negotiated protocol and peer
  certificates. The [test client](../../crates/collective-parity/tests/scoped_tls/tls.rs#L149-L171)
  compares the [leaf's public key encoding](https://docs.rs/rustls/0.23.49/rustls/server/struct.ParsedCertificate.html#method.subject_public_key_info)
  (SubjectPublicKeyInfo, or SPKI) with the selected adapter key.

With a supported signing key and a verified certificate, the server's
[`CertificateVerify`](https://www.rfc-editor.org/rfc/rfc8446.html#section-4.4.3)
would prove live use of that key over this handshake, including the
certificate and negotiated protocol. Both sides must verify
[`Finished`](https://www.rfc-editor.org/rfc/rfc8446.html#section-4.4.4).
Sam learns that the client shares the handshake secrets, not who she is,
which trust anchor she used or which contact she accepted.

### Same key, same IP, same port

Maya still trusts revision 1. Sam now offers revision 2 under the same
serving key at exactly the same IP and port. Both statements might still
be within their dates. Checking just the key, address and fixed protocol
would pass for either. **Keep the stronger test:** with a fresh certificate
authority (CA) per revision, Maya trusts only CA 1. Sam's new certificate
under CA 2 must fail verification before HTTP, even with one serving key.

But that rejection is local to Maya. TLS does not require Sam to compare
her selection with his current signed body. Nor does it notice if Sam
switches to revision 2 just after a successful handshake for 1. Inferring
the entire contact from the issuer assumes a unique, current mapping at
both ends. The protocol name is common to all revisions. Neither conveys
the reader's choice to Sam. TLS could protect a later comparison, but the
cited APIs do not demonstrate agreement and explicit acceptance at both
ends. Asking in the first HTTP request would already be too late.

### What the second key buys

For an already selected contact, the adapter key alone cannot make the
separate live serving proof. The serving key alone cannot complete TLS
as the pinned adapter.
A stolen serving key **can** sign false updates naming another adapter.
Both secrets live in one process, so separation limits the damage of
losing one key, not takeover of the process. Suspected compromise requires
stopping and a new introduction.

With one key, a leak of the TLS private key would let someone both sign
contacts and answer as Sam using the current certificate. TLS uses a
server-specific signature context, but sharing a signer would still
require review of key formats, permitted uses and separation of contact
and handshake signatures. Renewing the certificate does not replace the
secret. Replacing the serving key changes `PeerId`. Separate keys let
Sam replace the adapter on every revision without changing his name.
The cost is extra key handling, setup bytes and time.

## What evidence supports the alternatives?

**Wait for maintained RFC 9261 support on the selected stack.** In the
[2027-01-01 assessment](https://github.com/timfpark/collective/issues/649#issuecomment-8275545103)
the registry lookup failed. The [same-day follow-up](https://github.com/timfpark/collective/issues/649#issuecomment-8286942205)
confirmed non-yanked releases of
[rustls](https://github.com/rustls/rustls/releases/tag/v/0.23.49),
[aws-lc-rs](https://github.com/aws/aws-lc-rs/releases/tag/v1.20.0) and
[tokio-rustls](https://github.com/rustls/tokio-rustls/releases/tag/v/0.26.6).
The source and registry searches were not exhaustive.
[rustls/rustls#876](https://github.com/rustls/rustls/issues/876) is a
request, not a released interface. The assessment verified no qualifying
integration and ran no synthetic flows. These are reported findings, not
a fresh compatibility test or proof that no implementation exists.

The [discovery report](../direct-loopback-rfc9261-qualification.md)
found no credible delivery date. Even with RFC 9261, sending a proof
[does not tell Sam](https://www.rfc-editor.org/rfc/rfc9261.html#section-9)
whether Maya accepted it. Collective would still have to specify the
contact selection, completion and handoff to HTTP.

**Change TLS stacks.** The same follow-up found request, generation and
validation [APIs in browntls-tokio 0.3.0](https://docs.rs/browntls-tokio/0.3.0/browntls_tokio/#exported-authenticators)
on a [different stack](https://crates.io/api/v1/crates/browntls-tokio/0.3.0/dependencies).
Its [server test](https://github.com/OxiBelt/browntls/blob/48aca9c551a63fe0e432198579b13ce1fa4ede9c/crates/browntls-core/tests/cases/exported_authenticators.rs#L25-L100)
reused the handshake credential. The
[separate interoperability cases](../direct-loopback-rfc9261-qualification.md#rust-implementation-leads)
use distinct credentials. They do not show Sam checking Maya's contact
before signing or both peers stopping before HTTP on refusal.
[Upstream reported no independent review or audit](https://github.com/OxiBelt/browntls/blob/48aca9c551a63fe0e432198579b13ce1fa4ede9c/README.md#L32-L39).
Migration would require replacing the TLS integration and rechecking
dependencies, trust policy, cancellation and interoperability on Linux
and macOS, plus independent review. Do not switch on API coverage alone.

**Use the existing stack, own the protocol.** The
[rustls exporter](https://github.com/rustls/rustls/blob/b2228364e2f5165f81be82d9d1e8f871a22cf190/rustls/src/conn.rs#L474-L500)
can supply the standard [RFC 9266 channel binding](https://www.rfc-editor.org/rfc/rfc9266.html#section-2)
considered in [ADR 0022](./0022-peer-session-authentication.md#which-binding-to-evaluate).
It identifies a connection, not Sam. The signature supplies the separate
proof. This is not RFC 9261, a change to TLS or adoption of the
[parity exchange](../../crates/collective-parity/docs/internal/README.md#isolated-tls-binding).
The fixture already knows both selections. Here Sam must check Maya's
selection **before** signing.

We avoid waiting for upstream or changing TLS providers, but take
responsibility for specifying, reviewing and maintaining the signed
bytes, message order and failure behavior indefinitely. If reviewers
cannot establish the required properties, stop. Do not implement
RFC 9261 locally or ship a second path.

## When could Maya ask for the object?

These are requirements for qualification, **not observed results**.
[ADR 0022](./0022-peer-session-authentication.md) separates recognizing Sam
on this connection from authorizing even the first read.

1. **Offer.** Sam confirms the exact offer before listening. For each
   revision a fresh in-memory CA certifies only the adapter key. Sam
   erases the CA secret and uses the separate serving key to sign the
   contact binding the public CA certificate and exact adapter SPKI.
   Record the revision and body identity before export. Never share keys
   or credentials across pools, roles, publishing, content or account storage.
2. **Before dialing.** At introduction Maya compares two full fingerprints
   from Sam's live display, independent of the file: the serving key and
   the current statement. Require both to match. Check the
   [owner-only handoff](./0043-direct-loopback-sessions.md#q2-what-do-the-two-operators-do),
   16 KiB cap, canonical signed body, signature, scoped name, policy,
   history and time. Allow only `127.0.0.1` or `::1` with a nonzero port.
   Verify the requested CID locally. Bad input, a forbidden route or
   cancellation means no dial or reuse.
3. **On the actual connection.** Require full TLS 1.3 only. Disable early
   data, tickets, session caches and resumption at both ends. Give the
   [WebPKI verifier](https://docs.rs/rustls/0.23.49/rustls/client/struct.WebPkiServerVerifier.html)
   only this anchor, never system or handshake roots. Keep normal chain
   and signature checks. Separately check CA status and signing usage,
   direct non-CA issuance, server authentication and digital signature
   usage, dates, algorithms, known revocations without online lookups
   and exact adapter SPKI.
   Use [`ServerName::IpAddress`](https://docs.rs/rustls-pki-types/1.16.0/rustls_pki_types/enum.ServerName.html#variant.IpAddress)
   and the exact IP subject alternative name (SAN), no DNS or server
   name indication. Maya's [remote](https://docs.rs/tokio/1.55.0/tokio/net/struct.TcpStream.html#method.peer_addr)
   and Sam's [local](https://docs.rs/tokio/1.55.0/tokio/net/struct.TcpStream.html#method.local_addr)
   IP **and port** must match the contact. Offer and require exactly one
   dedicated, versioned Application-Layer Protocol Negotiation (ALPN)
   value for authenticated setup then HTTP/1.1. Reject missing, different,
   `http/1.1` or lab values. None is assigned here.

### One exchange before HTTP

Each end derives the [RFC 9266 `tls-exporter`](https://www.rfc-editor.org/rfc/rfc9266.html#section-2)
locally from the completed TLS connection. Never accept it from the peer,
send it or use it as a secret key. Run [one authentication exchange](https://www.rfc-editor.org/rfc/rfc9266.html#section-4.1)
per connection. Close TLS when this session ends. The following steps
describe decisions, not assigned wire values.

1. **Maya selects.** Inside TLS she sends only her explicit anonymous
   reader choice, the revision and identity of the **entire signed
   contact body**, and a fresh, unpredictable, single-use challenge.
   No operation or CID. Sam must verify the client's TLS `Finished`
   before processing the selection.
2. **Sam checks, then proves.** Match the selection to his current
   contact, listener and admission before signing. Reject revision 1
   after a move to 2 even at the same key, IP and port. Sam adds his own
   fresh single-use challenge. He signs one canonical record built from
   local facts, never arbitrary bytes supplied by Maya. Use an Ed25519
   serving signature with a purpose distinct from signing contacts. Bind
   purpose and version, negotiated ALPN, `PublicDirect`, peer and serving
   key, anonymous `Reader` and `Server` roles, direction, direct transport,
   endpoint and adapter, revision and body identity, both challenges and
   the local channel binding. Return the new challenge and signature.
3. **Maya accepts the proof.** Reconstruct the record from her verified
   selection, actual connection and the two challenges. Verify the
   signature with the introduced serving key. Recheck the route and
   contact, then confirm this exact exchange inside TLS. **Sending that
   confirmation does not let Maya write HTTP.**
4. **Sam confirms acceptance.** Validate Maya's confirmation and recheck
   the live selection, listener and admission. Send an explicit final
   acceptance for this exchange on the same stream before handing it to
   HTTP. Maya must receive and validate that acceptance and recheck her
   selection before her first HTTP write. Neither a local write nor the
   first HTTP request substitutes for the other side's confirmation.

Only bounded setup evidence is allowed until acceptance. A missing final
confirmation must leave Maya unable to send a request, even if Sam thinks
he sent it. On mismatch, replay, failed admission, expiry, withdrawal,
cancellation or uncertain setup, close with **zero HTTP writes, CIDs,
dispatches, lookups or presence answers**. No retry on the connection,
downgrade or fallback. Sam leaves `PeerContext::peer_id()` as `None`;
anonymous does not mean a hidden address.

### Each read still needs permission

Only then can Maya send [#554's `v1.object.get`](../../spec/formats/public-object-read-v1.md)
for the bare CID `C` in `DurableOnly` (36 bytes here, 259 maximum).
Recheck route, reader window, admission and exact intent before checkout
and writing. On **every** call, including after a wait, Sam checks the
listener, contact generation, admission, roles, direction, operation,
limits and live consent for `ShareResource::Object(C)` **before lookup**.
Hold the grant and slot through the final flush. Reject probes, other
operations and streams. A different CID or a revoked object grant on an
otherwise valid socket gets `Rejected`, never an existence answer. Only
an authorized lookup can yield `NotFound`.

Cap replies incrementally at 4 MiB. Verify all raw bytes against `C`
before parsing or release. Discard mismatches as `IntegrityMismatch`;
an invalid envelope after a match is not a peer fault. Two successful
reads can share one handshake but require two decisions and two exact
[25-byte replies](../../spec/vectors/public-object-read-v1/manifest.json).
Retain neither.

### When to stop

Keep [ADR 0043's history rules](./0043-direct-loopback-sessions.md#q4-what-survives-a-restart).
Remember revision and body together across disconnects. Reject rollback,
future or expired contacts. Duplicates never extend expiry. Conflicting
valid bodies at one revision freeze the peer even if a higher number
arrives. Only a valid higher revision can replace an active contact.
Invalidate the old generation and require a fresh handshake even at the
same address. A signed final withdrawal retires the key for the run.
Expiry alone does not. Use trusted injected time; stop on uncertainty
or clock rollback.

Allow two connections including pending handshakes, one call each at a
time. Bound buffers, admission rate and idle time. Limit setup to five
seconds and 64 KiB each way within a 30-second monotonic call deadline
through the last byte. The earliest contact, certificate, admission,
grant, reader, idle or owner deadline wins. Neither progress nor reuse
extends the offer or the five minutes from issue.

Serialize invalidation with writes, dispatch and return to the pool.
Recheck after waits. Reuse a connection only after a clean, complete reply
for the same selection and reader window. On cancellation, drop, expiry
or loss of authority, stop affected dials, waiters and active work.
Close affected idle and busy sockets, leaving unrelated sessions alone.
A late completion cannot write or rejoin the pool. Never replay an
attempted call or release a partial reply. Stop accepting connections on
offer withdrawal or owner loss and drain tasks, timers and permits.
Do not wait for withdrawal delivery. A peer may not yet know of a change;
already sent bytes cannot be recalled.

## Review and handoff

No wire conformance or implementation pass is claimed here. Record the
reviewer, exact revision, verdict, limitations and resolution of findings
at each gate. Missing evidence, disagreement or an unproved property means
**stop**. Closing an issue is not a pass.

1. **[#702](https://github.com/timfpark/collective/issues/702), human
   decision (passed 2027-01-01).** Independent security review of commit
   `fc4e8e971d3ef3ba84b7ff81bf33e0e96c009270` (`docs/adrs/0047-loopback-key-separation.md`
   blob `ea6563ee2c317c435c2752ccd92a41474b9b539f`) by `security-review`
   with human acceptance (`@tpark_microsoft`).
   - **Verdict:** Approved with caveats (0 blocking findings; 7
     non-blocking invariants carried forward into `#650`).
   - **Limitations:** Design-level manual adversarial and cryptographic
     state-machine inspection only. No concrete wire format, byte-level
     parser or implementation exists yet to audit; no symbolic prover or
     runtime TLS stack tests were executed. Security properties depend on
     the explicit single-machine numeric-loopback, anonymous-reader,
     memory-only, trusted-clock scope.
   - **Resolution of findings:** Local-only revocation checks without
     online lookups are clarified above; all seven non-blocking review
     invariants (explicit Step 3/4 exchange binding and causal linkage,
     exact unbuffered framing across Step 4 to HTTP/1.1 handoff,
     server `send_half_rtt_data = false` / SNI rejection / both-end TLS
     1.3 post-handshake checks, verifier key-distinctness and single-leaf
     `pathLenConstraint=0` checks, local-only revocation checks, disjoint
     domain-separation prefixes / canonical fixed-or-length-prefixed
     signed bytes / strict Ed25519 profile / IPv4-mapped IPv6 rejection,
     and serialization of Sam's Step 4 write/flush with invalidation) are
     mandatory inputs to `#650` below. `#650` is unblocked for
     specification and qualification; `#556` remains blocked until `#650`
     passes independent review.
2. **[#650](https://github.com/timfpark/collective/issues/650), binding
   qualification.** Specify names, signatures, exact contact identity,
   history, withdrawal, certificate and adapter binding, ALPN, canonical
   signed bytes, bounded framing, order, confirmations, failures and HTTP
   handoff in a versioned language-neutral specification. Close every
   `#702` carry-forward invariant: distinct message tags and explicit
   exchange binding/causal linkage for Steps 3 and 4 (never transmitting
   or keying on `tls-exporter`); exact unbuffered framing across the
   Step 4 to HTTP/1.1 handoff; server `send_half_rtt_data = false`,
   ClientHello SNI rejection and both-end TLS 1.3 `HandshakeKind::Full`
   and ALPN post-handshake checks; verifier key-distinctness across
   serving, CA and adapter keys plus single-leaf `pathLenConstraint=0`
   checks; strictly local revocation checks with zero online lookups;
   disjoint domain-separation prefixes across contacts, withdrawals and
   serving proofs, canonical fixed-width or length-prefixed signed bytes
   with fixed-length CSPRNG challenges and exact RFC 9266 parameters,
   strict Ed25519 verification profile and IPv4-mapped IPv6 rejection; and
   serialization of Sam's Step 4 write/flush with invalidation.
   Demonstrate success and refusal on the locked stack with synthetic
   inputs. Rust and an independent second language must agree on exact
   bytes, verdicts and first failures for positive, boundary, malformed,
   substitution and replay vectors. Include lost confirmations,
   cancellation and a move during setup or between acceptance and
   writing. Independently review the exact binding and evidence. No
   product wiring.
3. **[#556](https://github.com/timfpark/collective/issues/556), implementation
   only after reviewed qualification.** [#635](https://github.com/timfpark/collective/issues/635)
   and [#642](https://github.com/timfpark/collective/pull/642) resolved the
   earlier clarification hold.
   Keep Q2 through Q4: foreground serve/fetch and contact workflow,
   dedicated `collective-cli` I/O adapter, memory-only state and fresh keys,
   introduction and consent on restart. Preserve
   [all required traces](./0043-direct-loopback-sessions.md#evidence-required-from-556).
   Require independent human review of the exact build, dependencies,
   trust configuration, key handling, results and cleanup. Recheck changed
   builds. [#234](https://github.com/timfpark/collective/issues/234)
   requires separate approval.

**Separate watch, not a gate.** In [#649](https://github.com/timfpark/collective/issues/649),
check rustls and compatible published Rust crates quarterly and on TLS
dependency upgrades. Record versions, maintenance and conformance evidence
or gaps. A credible release warrants a separate human decision about
migration, not an automatic switch or a second authentication mode.
