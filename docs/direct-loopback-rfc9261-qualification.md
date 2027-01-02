# RFC 9261 for a direct loopback read

## Discovery, not qualification (2027-01-01)

**Recommend staying on rustls without waiting for RFC 9261.**
[Discovery](https://github.com/timfpark/collective/issues/719) found no
qualifying integration on the locked stack, no credible upstream delivery
date and no proven substitute. Keep [#649](https://github.com/timfpark/collective/issues/649)
as a nonblocking watch. Do not switch to browntls.

Maya's first HTTP request reveals the content identifier (CID) she wants.
Transport Layer Security (TLS) proves control of the connection's adapter
key. An [Exported Authenticator](https://www.rfc-editor.org/rfc/rfc9261.html)
would let Sam prove his **separate serving key** on that same connection.
Both must also accept the same current **contact**, Sam's signed statement
of where and how to reach him.

**Next action:** The networking maintainer should bring
[proposed ADR 0047](./adrs/0047-loopback-key-separation.md) to independent
security review in [#702](https://github.com/timfpark/collective/issues/702)
on **2027-01-08**. It proposes a signature by Sam's serving key tied to
the completed TLS connection. Trace a change of contact at the same
address and loss of the final confirmation. Stop if Sam could sign a
stale selection or Maya could send HTTP before both accept.

[ADR 0043](./adrs/0043-direct-loopback-sessions.md) governs until human
acceptance of the amendment. Keep #650 and #556 blocked. Human merge of
this report is not that acceptance and authorizes no code, dependencies,
wire changes, peer traffic, lab or deployment.

### What the releases establish

**Reported:** After the [initial registry lookup failed](https://github.com/timfpark/collective/issues/649#issuecomment-8275545103),
the [follow-up](https://github.com/timfpark/collective/issues/649#issuecomment-8286942205)
confirmed the three releases. Neither reported a qualifying synthetic
success or refusal. The cited browntls server test reused its TLS credential.

**Observed in this pass:** The [lockfile](../Cargo.lock) and
[parity dependencies](../crates/collective-parity/Cargo.toml) select the
following stack. The release dates below show maintenance activity within
the last 12 months, not RFC 9261 support. We checked public release records
and source. One rustls registry request returned HTTP 403.

| Release and date | Available interface | What it does not establish |
| --- | --- | --- |
| [rustls 0.23.49](https://github.com/rustls/rustls/releases/tag/v/0.23.49), 2026-12-11 | [`export_keying_material`](https://docs.rs/rustls/0.23.49/rustls/struct.ConnectionCommon.html#method.export_keying_material) derives bytes after the handshake. | Requesting, producing or validating a second identity. |
| [aws-lc-rs 1.20.0](https://github.com/aws/aws-lc-rs/releases/tag/v1.20.0), 2026-12-12 | [AWS-LC provider](https://docs.rs/rustls/0.23.49/rustls/crypto/aws_lc_rs/fn.default_provider.html) and [signature primitives](https://docs.rs/aws-lc-rs/1.20.0/aws_lc_rs/signature/index.html). | Binding a certificate and signature to a request and connection. |
| [tokio-rustls 0.26.6](https://github.com/rustls/tokio-rustls/releases/tag/v/0.26.6), 2026-09-28 | `get_ref` exposes [client](https://docs.rs/tokio-rustls/0.26.6/tokio_rustls/client/struct.TlsStream.html#method.get_ref) and [server](https://docs.rs/tokio-rustls/0.26.6/tokio_rustls/server/struct.TlsStream.html#method.get_ref) connections. | An authenticator API or consent to pass the stream to HTTP. |

We found no first-party RFC 9261 API or documented conformance suite
for that combination. [RFC 9266](https://www.rfc-editor.org/rfc/rfc9266.html)
identifies a channel, not Sam. Neither the raw exporter nor the
[parity test's signature](../crates/collective-parity/docs/internal/README.md#isolated-tls-binding)
over a channel binding implements RFC 9261 or qualifies the proposed
Collective exchange.

### Rust implementation leads

**Third-party prototype using rustls.** The experimental
[attestation-exported-authenticators](https://github.com/tls-attestation/attestation-exported-authenticators/tree/e30acd7e7fcc52fbdadc444601a0b70c6525d739)
project merged [provider support](https://github.com/tls-attestation/attestation-exported-authenticators/pull/39)
on 2026-01-06. Its [manifest](https://github.com/tls-attestation/attestation-exported-authenticators/blob/e30acd7e7fcc52fbdadc444601a0b70c6525d739/Cargo.toml)
says `0.1.0` and allows rustls `0.23.5` and compatible updates. It does
not list tokio-rustls. Its exact crates.io name returned 404.
The [companion demo](https://github.com/ameba23/attestation-exported-authenticators-demo/blob/9cd9a0c597633c455dadd7fc29bdb611c9a13ec0/Cargo.toml)
uses a local path, not another release.

The source provides a [request type](https://github.com/tls-attestation/attestation-exported-authenticators/blob/e30acd7e7fcc52fbdadc444601a0b70c6525d739/src/certificate_request.rs#L137-L165)
and [`Authenticator::new` and `verify`](https://github.com/tls-attestation/attestation-exported-authenticators/blob/e30acd7e7fcc52fbdadc444601a0b70c6525d739/src/authenticator.rs).
Their round-trip test uses fixed exporter inputs. The
[AWS-LC tests](https://github.com/tls-attestation/attestation-exported-authenticators/blob/e30acd7e7fcc52fbdadc444601a0b70c6525d739/src/quic/mod.rs#L267-L355)
exercise attestation over QUIC, a different transport. That
[example](https://github.com/tls-attestation/attestation-exported-authenticators/blob/e30acd7e7fcc52fbdadc444601a0b70c6525d739/src/quic/mod.rs#L126-L197)
passes the request context to both exporters and requests 64 and 32
bytes. [RFC 9261 section 5.1](https://www.rfc-editor.org/rfc/rfc9261.html#section-5.1)
requires empty exporter contexts and the negotiated hash length for
both. We found no documented conformance or refusal test on our stack.

**Published, different TLS stack.** [browntls-tokio 0.3.0](https://crates.io/api/v1/crates/browntls-tokio/0.3.0)
shipped 2027-01-01. Its [dependencies](https://crates.io/api/v1/crates/browntls-tokio/0.3.0/dependencies)
use [browntls-core 0.3.0](https://docs.rs/browntls-core/0.3.0/browntls_core/exported_authenticator/);
rustls and tokio-rustls are test dependencies only.
The [Tokio API](https://docs.rs/browntls-tokio/0.3.0/browntls_tokio/#exported-authenticators)
exposes `request_authenticator`, `authenticator` and `validate_authenticator`.
The [core tests](https://github.com/OxiBelt/browntls/blob/48aca9c551a63fe0e432198579b13ce1fa4ede9c/crates/browntls-core/tests/cases/exported_authenticators.rs)
include the same-key case, context reuse, another connection and refusal.

**New evidence:** The [separate interoperability suite](https://github.com/OxiBelt/browntls/blob/48aca9c551a63fe0e432198579b13ce1fa4ede9c/tests/e2e/README.md#fizz-peer)
describes **distinct** handshake and authenticator credentials, empty
authenticators and bad `Finished` checks. See the `exported-authenticator-*`
cases in [ext_interop.py](https://github.com/OxiBelt/browntls/blob/48aca9c551a63fe0e432198579b13ce1fa4ede9c/tests/e2e/ext_interop.py).
They use a patched C++ Fizz peer, trust two roots and let the connection
continue after rejection. These are useful comparison cases, not evidence
of our single-issuer policy or refusal before HTTP. We found no eligible
candidate for a #649 run.

### Search record and upstream delivery

On 2027-01-01 we checked these public results, first page only:

- crates.io `/api/v1/crates`: [9261](https://crates.io/api/v1/crates?q=9261&per_page=50)
  (five results, including two browntls packages),
  [exported-auth](https://crates.io/api/v1/crates?q=exported-auth&per_page=20)
  and [rfc9261](https://crates.io/api/v1/crates?q=rfc9261&per_page=20)
  (both empty); `/api/v1/crates/attestation-exported-authenticators`.
- GitHub [repository search](https://api.github.com/search/repositories?q=%22exported+authenticators%22+language%3ARust&per_page=10)
  (two results) and indexed code (first 24 files):
  `language:Rust ("RFC 9261" OR "RFC9261" OR "Exported Authenticator" OR "exported_authenticator")`.
  Replacing `language:Rust` with `org:rustls` returned no hits. Ranking,
  names and indexed branches can miss implementations. Missing access
  or a registry miss is not evidence of absence.
- GitHub `/search/issues`, issues and pull requests, all states, 20 per
  query: `org:rustls` with each quoted phrase `Exported Authenticators`,
  `Exported Authenticator`, `RFC 9261`, `RFC9261`. Only
  [rustls/rustls#876](https://github.com/rustls/rustls/issues/876)
  surfaced: a 2021 request, open without comments, assignee or milestone.

The [rustls roadmap](https://github.com/rustls/rustls/blob/2ca1df77470bf62c3ea8232de57baabf5a99e7c1/ROADMAP.md)
lists other priorities. The prototype's [release search](https://api.github.com/search/issues?q=repo%3Atls-attestation%2Fattestation-exported-authenticators+%22release%22&per_page=10),
[releases](https://api.github.com/repos/tls-attestation/attestation-exported-authenticators/releases?per_page=10)
and [milestones](https://api.github.com/repos/tls-attestation/attestation-exported-authenticators/milestones?per_page=10)
were empty. Its provider work is merged, not a commitment to maintain a
general integration. We found no maintainer promise, delivery PR or
scheduled release for this stack.

**Upstream preserves the design but has no timetable.** If pursued, a
human contributor should first discuss scope on rustls/rustls#876 in
their own words per [CONTRIBUTING](https://github.com/rustls/rustls/blob/e5d0d09928db4820e99e8a3bc17599a790fbb9f7/CONTRIBUTING.md).
No outreach was made. Offer one upstream test fixture for a client
requesting a second server credential, covering success and refusal
in memory on the locked stack. Ask whether rustls maintainers would own
the [connection APIs](https://www.rfc-editor.org/rfc/rfc9261.html#section-7).
Alternatively, the attestation project would need to agree to publish,
test and maintain a general pure-Rust integration. Do not fork it or
implement RFC 9261 locally.

Do not plan this milestone around upstream delivery. Without an owner,
agreed test scope and dated release target compatible with the pins,
stop at monitoring. A plan alone does not qualify a release.

### Interim decision brief

**Do not adopt browntls 0.3.0 as a temporary bridge.** Its two-credential
test is available to inspect now. The [registry](https://crates.io/api/v1/crates/browntls-tokio)
showed four releases since 2026-12-26, with 0.3.0 current. That is
recent activity, not evidence of sustained maintenance.

This would replace the TLS stack and provider, **not** the two keys or
RFC 9261. Using the serving key directly in rustls instead would lose
key separation and
[still not confirm the contact](./adrs/0047-loopback-key-separation.md#same-key-same-ip-same-port).
Neither change is approved.

Even for [one synthetic object on loopback](./adrs/0043-direct-loopback-sessions.md#decision-summary),
the RFC 9261 alternative would have to meet all three requirements:

1. **Identity.** Maya independently confirms the full serving-key and
   contact fingerprints, then checks the scoped name, signature, history
   and lifetime. Require full TLS 1.3 with no tickets, resumption or
   early data. Keep [normal certificate checks](./adrs/0043-direct-loopback-sessions.md#verify-the-network-endpoint)
   under only this revision's issuer, exact adapter public key, certified
   IP, actual IP and port at both ends and dedicated negotiated protocol.
2. **Agreement.** After Sam verifies the client's TLS `Finished`, Maya
   requests a proof on that connection. Each side checks the fresh,
   unpredictable, single-use context against local facts: purpose,
   version, negotiated protocol, pool, peer, roles, direction, anonymous
   mode, transport, endpoint, adapter, revision and identity of the entire
   signed body. Sam must match his **current** contact and listener before
   signing. Maya checks the second certificate under the same issuer and
   rules, matches its public key to the introduced serving key and verifies
   the signature and authenticator `Finished` for this request. Require
   explicit acceptance of this selection at both ends before HTTP.
   [Sending a proof](https://www.rfc-editor.org/rfc/rfc9261.html#section-9)
   does not tell Sam that Maya accepted it.
3. **Decisive refusal.** Maya selects revision 1; Sam moves to 2 with
   the same serving key, IP and port. The new issuer must fail Maya's
   old trust check. Even if TLS finished on 1, Sam must reject the stale
   selection. Invalidate pending and pooled sessions on change, including
   between acceptance and writing. Require fresh selection and handshake.
   On mismatch, replay, empty proof, expiry, cancellation or uncertain
   completion, close with zero HTTP writes, CIDs, dispatches, lookups or
   existence answers. No retry by downgrade.

**Missing proof.** The documented [`authenticator_context`](https://docs.rs/browntls-core/0.3.0/browntls_core/exported_authenticator/fn.authenticator_context.html)
expects a [certificate in the response](https://github.com/OxiBelt/browntls/blob/48aca9c551a63fe0e432198579b13ce1fa4ede9c/crates/browntls-core/src/exported_authenticator/mod.rs#L127-L135),
not the incoming **request**. First trace how the
[server API](https://docs.rs/browntls-core/0.3.0/browntls_core/server/struct.ServerConnection.html#method.authenticator)
would expose that context before signing without a local RFC parser.
Then trace loss of the last confirmation and a move during setup under
[ADR 0043's limits](./adrs/0043-direct-loopback-sessions.md#evidence-required-from-556).
Do not invent a handshake or use the first HTTP request as confirmation.

**Cost and exit.** [Upstream](https://github.com/OxiBelt/browntls/blob/48aca9c551a63fe0e432198579b13ce1fa4ede9c/README.md#browntls)
requires Rust 1.101.0 versus [our 1.100.0](../rust-toolchain.toml)
and reports no independent audit. Switching would require independent
review of the dependencies, certificate policy, completion and refusal
traces, cancellation and platform checks on Linux and macOS.
[Support ends at the next release](https://github.com/OxiBelt/browntls/blob/48aca9c551a63fe0e432198579b13ce1fa4ede9c/SECURITY.md#supported-versions).
With no qualified rustls replacement in sight, an expiring exception
would leave no reviewed way back. Instead, assess whether Collective
can maintain [one exchange on rustls](./adrs/0047-loopback-key-separation.md#one-exchange-before-http)
for the long term.

### What would warrant reconsidering RFC 9261?

In #649, check rustls and compatible Rust crates **quarterly and on TLS
dependency upgrades**. Record the date, versions, sources and gaps even
if nothing qualifies. Look for a first-party release or published
pure-Rust integration explicitly supporting the then-locked stack,
versioned API docs, maintenance within 12 months and documented
conformance tests. For a candidate, pin the upstream test
entry point or a separate synthetic in-memory check outside the workspace.
On one completed full TLS 1.3 connection per case, request, produce and
validate a distinct serving credential with a single-use context,
signature and `Finished`. Show refusal with no HTTP handoff. Record exact
versions, steps, sanitized outcomes and limits, never credentials, proofs
or captures. No such run was made here.

Positive evidence warrants a **separate human migration decision**,
not automatic adoption or a parallel mode. It does not release any work.
The [proposed review sequence](./adrs/0047-loopback-key-separation.md#review-and-handoff)
requires human acceptance in #702 before [#650](https://github.com/timfpark/collective/issues/650)
can specify and independently qualify the design. Only reviewed
qualification can enable [#556](https://github.com/timfpark/collective/issues/556).
