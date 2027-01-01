---
title: Keeping separate keys for a direct loopback read
description: What a TLS handshake proves and why Maya and Sam still need to agree on the same signed contact before a request.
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

Status: Proposed. Independent security review and human merge required.

**Retain [ADR 0043 Q1](./0043-direct-loopback-sessions.md#q1-how-does-maya-recognize-sam)
without amendment.** Maya tells Sam what she wants as soon as she sends a
content identifier (CID). Before that, both must agree on the same current
**contact**, Sam's signed statement of where and how to reach him. A full
Transport Layer Security (TLS) 1.3 handshake proves control of the key
in the server certificate, not agreement on the contact.

Keep separate keys for the connection and the serving identity. Retain
rustls with TLS Exported Authenticators
([RFC 9261](https://www.rfc-editor.org/rfc/rfc9261.html)) as the candidate
for proving both on one connection. **Neither approach is qualified.**
Keep #649 on human hold and #650 and #556 blocked.

**Scope.** [#693](https://github.com/timfpark/collective/issues/693)
concerns only two foreground processes on one machine for at most five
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
This would save a key, a certificate and a second proof exchange.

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
as the pinned adapter, even with its own certificate from the same CA.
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
The cost is extra credential handling, setup bytes and time, and waiting
for library support.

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

The [rustls exporter](https://github.com/rustls/rustls/blob/b2228364e2f5165f81be82d9d1e8f871a22cf190/rustls/src/conn.rs#L474-L500)
derives connection-specific material. It does not request, produce or
validate an authenticator. [RFC 9266](https://www.rfc-editor.org/rfc/rfc9266.html)
identifies a channel, not Sam. Do not substitute either, promote the
[parity proof](../../crates/collective-parity/docs/internal/README.md#isolated-tls-binding),
implement RFC 9261 locally or invent a handshake.

**Change TLS stacks.** The same follow-up found request, generation and
validation [APIs in browntls-tokio 0.3.0](https://docs.rs/browntls-tokio/0.3.0/browntls_tokio/#exported-authenticators)
on a [different stack](https://crates.io/api/v1/crates/browntls-tokio/0.3.0/dependencies).
Its [server test](https://github.com/OxiBelt/browntls/blob/48aca9c551a63fe0e432198579b13ce1fa4ede9c/crates/browntls-core/tests/cases/exported_authenticators.rs#L25-L100)
reused the handshake credential. [Upstream reported no independent review
or audit](https://github.com/OxiBelt/browntls/blob/48aca9c551a63fe0e432198579b13ce1fa4ede9c/README.md#L32-L39).
That evidence establishes neither sustained maintenance nor two-key
conformance, refusal behavior or support across our target platforms.
Migration would require replacing the TLS integration and rechecking
dependencies, trust policy, cancellation and interoperability on Linux
and macOS, plus independent review. Do not switch on API coverage alone.

## When could Maya ask for the object?

These are requirements for the retained design, **not observed results**.
[ADR 0022](./0022-peer-session-authentication.md) separates recognizing Sam
on this connection from authorizing even the first read.

1. **Offer.** Sam confirms the exact offer before listening. For each
   revision a fresh in-memory CA issues separate adapter and serving
   certificates. Sam erases the CA secret and signs the contact binding
   the public CA certificate and exact adapter SPKI. Record the revision
   and body identity before export. Never share keys or credentials across
   pools, roles, publishing, content or account storage.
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
   usage, dates, algorithms, known revocations and exact adapter SPKI.
   Use [`ServerName::IpAddress`](https://docs.rs/rustls-pki-types/1.16.0/rustls_pki_types/enum.ServerName.html#variant.IpAddress)
   and the exact IP subject alternative name (SAN), no DNS or server
   name indication. Maya's [remote](https://docs.rs/tokio/1.55.0/tokio/net/struct.TcpStream.html#method.peer_addr)
   and Sam's [local](https://docs.rs/tokio/1.55.0/tokio/net/struct.TcpStream.html#method.local_addr)
   IP **and port** must match the contact. Offer and require exactly one
   dedicated, versioned Application-Layer Protocol Negotiation (ALPN)
   value for authenticated setup then HTTP/1.1. Reject missing, different,
   `http/1.1` or lab values. None is assigned here.
4. **Before HTTP.** After the full handshake including the client's
   `Finished`, Maya requests a server authenticator with a fresh,
   unpredictable, single-use context. Each end checks the context against
   local facts: purpose, version, negotiated ALPN, `PublicDirect`, intended
   peer, anonymous `Reader` calling `Server`, direction, direct transport,
   endpoint, adapter identity, revision and identity of the **entire
   signed body**. Maya uses her verified selection. Sam produces a proof
   only on a match with his current contact and listener. Each derives
   the RFC's role-specific inputs from its own end of this connection.
   Maya checks the second certificate under the same rules, its SPKI
   against the introduced serving key, and the signature and `Finished`
   bound to this request and connection. A recording cannot substitute.
   Sam leaves `PeerContext::peer_id()` as `None`; anonymous does not
   mean a hidden address.
5. **Both must explicitly accept.** RFC 9261 alone does not specify that
   handoff. Until both accept the same selection and current admission,
   allow only bounded setup evidence. At revision 2 Sam must refuse
   Maya's revision 1 context even if TLS succeeded before the move.
   On substitution, replay, an empty proof, failed admission, expiry,
   withdrawal or uncertain completion, close the connection with **zero
   HTTP writes, CIDs, dispatches, lookups or presence answers**. No
   fallback to another caller mode, route or plaintext.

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

Before human acceptance, record an **independent security review of this
decision** on [#693](https://github.com/timfpark/collective/issues/693)
or its pull request: reviewer, exact revision, verdict, limitations and
resolution of findings. No review is claimed here. Missing support,
an unproved property or inconclusive evidence means **stop**. Neither
merging this record nor closing an issue qualifies a mechanism or releases
work. Keep all three gates unchanged:

1. **[#649](https://github.com/timfpark/collective/issues/649), compatibility,
   open on human hold.** Resume only for a concrete first-party or published
   pure-Rust RFC 9261 integration explicitly compatible with the locked
   rustls/AWS-LC and tokio-rustls stack. Verify dated API and release
   references, maintenance within 12 months of assessment and documented
   conformance tests. Require reviewed, reproducible synthetic success and
   refusal using upstream tests or a separately pinned in-memory check,
   not workspace changes. On the same completed full TLS 1.3 connection
   request, produce and validate the distinct serving credential, single-use
   context, signature and `Finished`. Refusal hands nothing to HTTP.
   Record sanitized steps, results and limits. A pass enables only #650.
2. **[#650](https://github.com/timfpark/collective/issues/650), conformance,
   blocked by #649.** Specify names, signatures, exact contact identity,
   history, withdrawal, certificate and adapter binding, ALPN, bounds,
   order, failures and explicit completion at both ends before HTTP in a
   versioned language-neutral specification. All context fields together
   must fit RFC 9261's 255-byte limit. Require exact positive, boundary,
   malformed, substitution and replay vectors, including the same-address
   revision change. Rust and an independent second language must agree on
   bytes, verdicts and first failures. Independently review the exact binding;
   record reviewer, revision, verdict, limitations and findings resolution.
   No product wiring.
3. **[#556](https://github.com/timfpark/collective/issues/556), implementation,
   blocked by reviewed passes on both.** [#635](https://github.com/timfpark/collective/issues/635)
   and [#642](https://github.com/timfpark/collective/pull/642) resolved the
   earlier clarification hold. Only Q1 was reconsidered; it stands.
   Keep Q2 through Q4: foreground serve/fetch and contact workflow,
   dedicated `collective-cli` I/O adapter, memory-only state and fresh keys,
   introduction and consent on restart. Preserve
   [all required traces](./0043-direct-loopback-sessions.md#evidence-required-from-556).
   Require independent human review of the exact build, dependencies,
   trust configuration, key handling, results and cleanup. Recheck changed
   builds. [#234](https://github.com/timfpark/collective/issues/234)
   requires separate approval.
