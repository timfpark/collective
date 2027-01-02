# Direct loopback binding v1 candidate

**Unqualified proposal for #744. Human merge required.** Maya must know
which server will learn her request. Sam must know which signed address
she selected. This is one proposed exchange for
[ADR 0047](../../docs/adrs/0047-loopback-key-separation.md), not a
reservation, freeze, security approval or permission to start #556.
Check [these exact examples](../vectors/candidate-loopback-v1/README.md)
again on any change. #745 needs the identical proposal on the locked
stack. #650 owns independent review, human acceptance and any freeze.
Stop on ambiguity, missing support, changed scope or disagreement.

## Scope and notation

Select this version **locally**, before input. Two foreground processes,
one machine, at most five minutes, one `PublicDirect` `Server`, one
explicitly anonymous `Reader`, one synthetic public v1 object. No named
client, key rotation, other pool, discovery, proxy, relay, Tor, lab or
alternative handshake. No preview, stored-format or peer operation
identifier is assigned or reused for setup. No protocol sniffing,
negotiation of alternatives, retry on this connection or fallback,
including RFC 9261 or plaintext.

`||` concatenates octets. Quoted strings are exact, case-sensitive ASCII
without quotes or terminator. Hex pairs denote octets. `U16` and `U64`
are unsigned, fixed-width, big-endian integers of two and eight octets.
No variable integers, padding, optional fields, implicit lengths or
extensions. The only other encodings are the specified Ed25519 and
certificate encodings. `H` is SHA-256, all 32 octets. `hex` is lowercase
ASCII, two digits per octet, no separators. Define:

```text
D(x)   = "collective/loopback/1/" || x || 00
ALPN   = "collective-loopback/1"
scoped = "PublicDirect" || "Server" || "Ed25519" || serving
peer   = H(D("peer") || scoped)
K      = hex(H(D("key") || scoped))
```

`serving` is a raw 32-octet verification key. `scoped` names that key;
`peer` is the binary PeerId in this pool and role, not a device, socket
or publisher. No other spelling or algorithm. Compare `(pool, role,
peer)` and the introduced key, never just an address. Use independently
generated keys from an operating system cryptographic random source.
Never share or derive keys across roles, revisions (except the same
owner's serving key), pools, content, accounts or publication.

### Signatures

Use [RFC 8032 PureEd25519](https://www.rfc-editor.org/rfc/rfc8032#section-5.1)
over the exact indicated octets, no prehash or context option. For all
keys `A` and signatures `R || S` (32 octets each component), require:

1. Decode `A` and `R` as canonical compressed Edwards points. Require
   little-endian `y < 2^255 - 19`, with the top bit giving the parity of
   `x` (zero for `x = 0`). Reject invalid points and all small-order
   points (`[8]P` the identity), including for unused presented keys.
2. Require little-endian `S < 2^252 + 27742317777372353535851937790883648493`.
   Never reduce an out-of-range `S`. With the RFC base point `B` and
   `k` the little-endian SHA-512 of `R || A || input` reduced modulo the
   base point order above, require `[S]B = R + [k]A`, not just equality after
   multiplying by eight. No alternate decoding or verification mode.

## Offer and introduction

Follow [ADR 0043's operator boundary](../../docs/adrs/0043-direct-loopback-sessions.md#q2-what-do-the-two-operators-do).
Verify the fixed object before review. Show owner, audience, complete
content identifier (CID), size, address choice and deadline. Require
fresh explicit consent before binding one OS-assigned port. Decline,
uncertain ownership, changed review or lost input grants nothing. Stop
and clean up on failure. Never serve a directory or infer other grants.

Sam transfers only one public record. Use a new owner-only regular file
(`0600` in `0700`) per handoff, including Maya's own copy. Check opened
handles, ownership and access; refuse links, replacement races or
uncertainty. Bound the file at **16,384 octets before parsing**. No
secrets in files, arguments, diagnostics or output. At introduction
compare both `K` and `F` (64 characters each) to Sam's live display
independent of the file. Neither file ownership nor a self-signature
establishes trust. For updates keep the introduced key, not a new pin
from the file.

### One signed statement

```text
common     = scoped || peer || U64(revision) || U64(issue) || U64(end)
endpoint   = "DirectTcp" || address || U16(port)
address    = 04 7f 00 00 01
           | 06 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 01
adapter_id = U16(410) || ca || SPKI(adapter)
adapter_name = H(D("adapter") || adapter_id)
body       = D("contact") || common || endpoint || adapter_id
           | D("withdrawal") || common
record     = body || Sign(serving, body)
body_id    = H(D("body") || body)
F          = hex(body_id)
```

`Sign(key, input)` uses the corresponding private key. The signature
and body identity use the **entire original body**, from the first
domain octet through the last field, excluding the signature, filename
and transfer path. Never reserialize to verify. One contact has exactly
one endpoint; a final withdrawal has none, not even a count. A port is
1 through 65,535. Only `127.0.0.1` or `::1` in the binary forms above:
no other loopback, IPv4-mapped IPv6, zone, hostname, alias or wildcard.
Reject URL, draft, private, Tor-only, mixed, redirect and local control
destinations before lookup, dial or reuse. Check both local policies
and a complete bare public v1 CID locally. Only an explicit read can
start a connection.

Times are whole Unix seconds, UTC, ignoring leap seconds, from 0 through
2,524,607,999 (2049-12-31 23:59:59). Require `1 <= end - issue <= 300`
and `issue <= now < end`. Treat certificate end as exclusive here too.
Use trusted injected time and a monotonic deadline from the remaining
interval, never extended by rounding, progress, a move or reuse. Never
extend the original approved offer or the run. Recheck both clocks;
unavailable time or rollback even on a failed update stops the run.

### Certificate profile

Generate a fresh certificate authority (CA) and adapter per contact.
The CA signs itself and exactly one adapter leaf, **not** the serving
key. Erase its secret after issuance. Install nothing globally. All
three keys must be pairwise distinct, checked by raw verification key
at both ends. A certificate is not a serving proof.

Use X.509 v3 [DER](https://www.rfc-editor.org/rfc/rfc5280#section-4)
(distinguished encoding rules: definite shortest lengths and integers,
omit defaults). No unlisted fields, unique IDs or extensions. Use these
exact templates, including extension order. Both algorithm identifiers
in each certificate and the one in each public key are Ed25519, object
identifier `1.3.101.112`, **absent** parameters. The public key within
SubjectPublicKeyInfo (`SPKI`) and the certificate signature are BIT
STRINGs with zero unused bits:

```text
SPKI(key) = 30 2a 30 05 06 03 2b 65 70 03 21 00 || key
id        = H(SPKI(ca_key))
Name      = SEQUENCE { SET { SEQUENCE { 2.5.4.3, UTF8String(hex(id)) } } }
```

The issuer is `Name` in both. In the signed `TBSCertificate` sequence,
encode explicit version `[0] INTEGER 2`, serial number (CA 1, leaf 2),
signature algorithm, issuer, validity, subject, SPKI, then explicit
`[3]` extensions. Validity is exactly `issue`, `end`, each a UTCTime
`YYMMDDhhmmssZ` with leading zeroes. CA subject is `Name`, leaf subject
the empty sequence. The CA uses `ca_key`; the leaf uses `adapter`.
Sign the original full DER `TBSCertificate` including tag and length
with the CA key. Append the outer algorithm and signature BIT STRING
inside the certificate sequence.

| Certificate | Extension OID in order | Critical | DER value inside extnValue |
| --- | --- | --- | --- |
| CA | 2.5.29.15 key usage | yes | `03 02 02 04` (keyCertSign only) |
| CA | 2.5.29.19 basic constraints | yes | `30 06 01 01 ff 02 01 00` (CA, pathLenConstraint=0) |
| CA | 2.5.29.14 subject key identifier | no | `04 20` then `id` |
| Leaf | 2.5.29.15 key usage | yes | `03 02 07 80` (digitalSignature only) |
| Leaf | 2.5.29.19 basic constraints | yes | `30 00` (non-CA) |
| Leaf | 2.5.29.37 extended key usage | no | `30 0a 06 08 2b 06 01 05 05 07 03 01` (serverAuth only) |
| Leaf | 2.5.29.17 subject alternative name | yes | `30 06 87 04` or `30 12 87 10`, then the exact 4 or 16 address octets, no family byte or port |
| Leaf | 2.5.29.35 authority key identifier | no | `30 22 80 20` then `id` |

CA DER is 410 octets, leaf DER 372 (IPv4) or 386 (IPv6). Reject
intermediates, extra leaves or roots, even if a path could be built.
Path length alone does not enforce single issuance. Require the one
direct issuer and the exact signed adapter SPKI. Check known local
revocations for both certificates and all keys before use and on every
recheck; any match or unavailable local policy stops use. **Zero online
lookups**, including revocation, issuer and name services.

### First failure for records

The following labels are local conformance diagnostics, never wire
messages. Check bounds and remaining input before slicing, allocation
or arithmetic. Stop at the first failure; do not repair bytes.

1. `contact.size` above the file cap; `contact.domain` unless a complete
   domain matches. `contact.layout` unless total length is 679 or 691
   for a contact, 210 for a withdrawal, and the contact's two octets
   before the final CA, SPKI and signature encode 410.
2. `contact.scope` for any other pool, role or algorithm; for a contact,
   `contact.endpoint` for wrong transport, family, address (including
   disagreement with total length) or zero port. `contact.revision` for
   zero, `contact.key` for an invalid serving point, `contact.peer` for a
   name mismatch, then `contact.signature` for any signature failure.
3. `contact.interval` for invalid time range or duration, then
   `contact.future`, then `contact.expired`. For contacts check
   `ca.profile` (including point and exact template), `ca.signature`,
   `adapter.spki` (including point), then `adapter.distinct`.
4. At introduction check `dial.key` then `dial.statement` for the two
   independent comparisons before installing. For a presented leaf
   check `leaf.profile` (template including the presented key's validity),
   `leaf.signature`, then `leaf.adapter` (compare exact SPKI). Profile
   checks include outer structure but not signature content. `Valid`
   means the individual record or leaf passed, **not** a live session.

### History

Keep one in-memory history per scoped peer through disconnects. Start
local revisions at 1. Record each next revision and body identity
together **before** export. Increment by one, never wrap; stop issuing
on exhaustion. A receiver may miss revisions. Preserve the highest
verified revision, body identity, deadline, used CA and adapter keys,
disputes and retirement for the run. Never evict evidence for space.
Bound local issuance and accepted updates at 256 each; stop on exhaustion.

1. Check trusted time first (`history.clock`, terminal). Validate each
   complete record as above. Invalid input does not displace a good
   route. Reject withdrawal without introduction (`history.unknown`),
   changed key (`history.key`), retired (`history.retired`) or frozen
   (`history.frozen`) peer, in order.
2. Reject a lower revision (`history.rollback`). At the highest
   revision, identical body means `history.duplicate`: no change, not
   even to expiry. A different valid body means `history.conflict`,
   including withdrawal versus contact. Freeze both, record the conflict
   and invalidate the route. No higher number resolves it. Require
   independent resolution outside this run.
3. A higher valid final withdrawal retires the key (`history.withdrawn`).
   Retirement survives statement expiry. For a newer contact reject reuse
   of either previous credential key in either role (`history.reused`).
   Otherwise install the complete replacement (`history.installed`),
   including a first confirmed contact. Never merge endpoints. Expiry
   alone makes a route unusable, not retired. A higher valid contact
   can replace it within the offer.
4. Serialize changes with the [live gates](#live-gates-and-handoff).
   Even at the same IP and port a move requires renewed consent, draining
   the old grant and listener, fresh credentials and a new handshake.
   On withdrawal stop locally without waiting for delivery. On exit
   discard history, erase keys and remove owned exports. No continuity
   or automatic restart: new keys, introduction and consent every run.

## One TLS connection

Use rustls with AWS-LC and tokio-rustls for qualification. Require
full TLS 1.3, `TLS_AES_128_GCM_SHA256`, X25519 and Ed25519 server
CertificateVerify. No client certificate. Keep ordinary WebPKI chain,
time, signature and IP checks **in addition** to the profile. Trust
only the selected CA from the authenticated record. No ambient or
handshake trust anchors, common-name or wildcard matching. Verify the
server's own configuration against the current contact as well.

Check these facts in order for conformance. A failed handshake stops
immediately; do not infer a later check or send a diagnostic to a peer.

1. `tls.endpoint`: require the exact signed IP **and port** on Maya's
   actual remote socket and Sam's actual local socket. Use the selected
   IP as `ServerName::IpAddress`, not a DNS name.
2. `tls.config`: disable early data, tickets, session caches and
   resumption at both ends. Server `send_half_rtt_data = false`.
   `tls.sni`: send no Server Name Indication (SNI); reject any
   ClientHello SNI extension. `tls.offer`: require exactly the singleton
   ALPN list containing the 21-octet `ALPN` above. Reject missing,
   alternate, multiple, lab and plain `http/1.1` values.
3. `tls.chain`: require exactly one certificate from the server. Check
   the leaf as above and local revocations (`tls.revoked`); reject
   failure of normal TLS validation regardless of these extra checks.
4. On **both** actual connections after the handshake require TLS 1.3
   and `HandshakeKind::Full` (`tls.full`, no retry handshake), the
   exact selected ALPN (`tls.alpn`) and verified peer Finished
   (`tls.finished`). In particular, Sam cannot process a selection
   before verifying the client's Finished.

Each end now derives `cb` locally on this same stream: the ordinary
TLS 1.3 exporter per [RFC 9266 section 2](https://www.rfc-editor.org/rfc/rfc9266#section-2),
label `"EXPORTER-Channel-Binding"` without NUL, present zero-length
context, output **32 octets**. Never use the early exporter. A missing
value is fatal. Never send, receive, log or use `cb` as a key. Use it
for this one authentication instance only. Close TLS when this upper
layer session ends.

## Four frames before HTTP

One message in each turn, in this order only. `Frame(tag, x)` is
`"CLB1" || tag || U16(length of x) || x`, a seven-octet header; the tag
is one ASCII octet. Below `S`, `P`, `C` and `A` denote **complete**
frames, including headers. `r`, `s` and `u` are independent 32-octet
challenges. Generate each with a cryptographically secure random source
only at its step. Forbid zero, reuse and collisions across all three
roles. Remember consumed values across attempts through the run, even
after failure; fail closed on exhaustion. Never source them from TLS
exporter material.

```text
S = Frame("S", "AnonymousReader" || U64(revision) || body_id || r)
input = D("proof") || ALPN || scoped || peer || "ServerToReader" ||
        endpoint || adapter_name || S || s || cb
P = Frame("P", s || Sign(serving, input))
C = Frame("C", u || H(D("confirm") || S || P || u))
A = Frame("A", H(D("accept") || S || P || C))
```

| Step | Sender | Payload / total octets | Required action before proceeding |
| --- | --- | --- | --- |
| `select` | Maya | 87 / 94 | Send only the explicit anonymous choice, selected revision, complete body identity and fresh `r`. Sam checks each against his current selection. |
| `proof` | Sam | 96 / 103 | Check the live listener, selection and admission **before signing**. Generate `s`. Reconstruct `S` from verified local facts and checked `r`; never sign a supplied blob. Use the actual negotiated ALPN, signed endpoint and adapter matching this stream. |
| `confirm` | Maya | 64 / 71 | Reconstruct `input` from her own selection, connection and challenges. Verify with the introduced serving key. Recheck authority, then generate `u` and confirm this exact proof. **No HTTP yet.** |
| `accept` | Sam | 32 / 39 | Validate `C` against the exact `S` and `P`. Recheck authority. Send and flush explicit acceptance tied to that `C`. Maya must receive, verify and recheck before HTTP. |

`P` binds the connection through the serving signature. The two
distinct, unkeyed hashes bind the exact exchange inside authenticated
TLS. In particular `u` is not available to Sam before Maya's third
frame. Neither a predictable echo of `P`, a local write nor the first
HTTP request substitutes for receiving the other side's confirmation.
This does not prove the client's identity or that a remote process
honestly followed its local checks.

### Exact framing and first failure

Write and flush one whole frame before changing turns. Read exactly
the header, check it, then exactly the prescribed payload into bounded
space. Allow fragmentation, never read ahead. No buffered wrapper,
pipelining, padding, second setup, leftover plaintext, skipped bytes,
early HTTP or handoff of a prefetched suffix. Reject surplus plaintext
already queued by TLS, including coalesced bytes, at each turn boundary.
Do not probe past the boundary by reading the next protocol's bytes.
If exact ownership or the boundary cannot be established, close.

Prefix the first failure below with the **expected** step and a dot.

1. Absent frame at end of stream: `missing`; incomplete header:
   `truncated`; wrong magic/version: `version`; wrong tag: `order`;
   declared count not exactly the table value: `length` (do not wait
   for the body); incomplete payload: `truncated`; queued extra:
   `surplus`. A deadline or cancellation need not wait for EOF.
2. For `select`, compare `mode`, `revision`, `body`, in order. This
   includes a stale revision at unchanged key, IP and port.
3. For each of the first three frames check `challenge` before any
   remaining cryptographic check. Then verify `proof.signature`,
   `confirm.digest` or `accept.digest` as applicable. Compare all octets.

## Live gates and handoff

Bound the owner to two connections **including pending handshakes**,
one call per connection, at most eight new attempts in any rolling
second and 256 per run. Refuse excess immediately. Allow at most 768
remembered challenges per owner. Bound setup buffers to one frame per
direction above TLS and 65,536 octets per direction below TLS including
handshake and record overhead. Enforce incrementally, before exceeding
the bound. Limit setup to five seconds from starting dial or accepting,
inside a 30-second monotonic call budget including checkout, waits and
the last byte. Close after ten seconds idle between calls. Apply the
earliest contact, certificate, admission, grant, reader window, idle,
owner or operation deadline. Equality expires. Progress never resets an
absolute deadline.

Use a single serialized ordering per generation for invalidation and
every check plus nonblocking action. Check before and after every wait,
before each write (including partial writes), flush, dispatch, result
release and pool return. Never keep a permit to write across a wait.
In particular:

1. Gate dial or checkout (`dial`), sending `S` (`select`), signing `P`
   (`sign`), sending `C` (`confirm`), sending `A` (`accept`) and
   **completing its flush** (`flush`). Invalidation competes with
   Sam's Step 4 write **and** flush. If blocked, release the gate, wait
   cancellably and reacquire; losing the race discards the connection.
   A late flush cannot publish a session. No lock delaying invalidation
   through a blocking write.
2. Only after that successful flush can Sam transfer the same stream
   once to HTTP/1.1. Maya needs the complete verified `A` before her
   transfer (`handoff`), and a fresh check immediately before the
   first attempted write (`http`). A lost `A` means **no request**.
   No other task, pool or HTTP parser may use the stream during setup.
3. At any gate, prefix the first local refusal with the gate name:
   `cancelled` (including owner loss or drop), `clock` (uncertain or
   backwards), `expired` (authority or absolute deadline), `limit`
   (byte or resource cap), `changed` (not the same live selection,
   including generation, peer, revision, body, endpoint, adapter and
   window), `listener` (no matching listener), `admission` (lost
   permission or route), `revoked` (local revocation). A failed gate
   wins over the next action. Check received frames in turn order.

On refusal, loss, interruption or uncertainty, stop affected work,
close and discard the stream. Cancel waiters, dials and busy or idle
connections on invalidation. No later writes, reuse, replay or partial
results. No HTTP writes, CIDs, dispatch, lookup or presence answer on
failed setup. Stop accepts on offer withdrawal or owner loss and drain
tasks, timers and permits. Leave unrelated sessions alone. A peer may
not yet know of a change; bytes already sent cannot be recalled.

### A session is not a grant

`http.ready` permits **only the next authorization check**. Preserve
[#554](./public-object-read-v1.md) unchanged. Select `DurableOnly` at
both ends and in memory before input. Recheck route, window, admission
and exact intent before borrowing and writing. Only `v1.object.get`
for one bare CID (36 request octets here, 259 maximum). Sam sees no
caller PeerId; anonymous does not hide an IP. Before **each** lookup,
even on reuse or after waiting, check listener, generation, admission,
roles, direction, limits, operation and live consent for this exact
object. Hold the slot and grant through final flush. Reject probes,
streams and other operations. A different CID or revoked object grant
gets `Rejected`, never a presence answer; only an authorized lookup can
yield `NotFound`.

Cap replies incrementally at 4,194,304 octets. Verify the CID over the
entire original reply before parsing, caching or release; discard a
mismatch as `IntegrityMismatch`. A bad envelope after a match is not
a serving-peer fault. Return only a clean, complete connection to the
same selection and reader window. Two reads need two decisions and two
exact 25-octet [leaf replies](../vectors/public-object-read-v1/manifest.json);
retain neither. No donation, forwarding, background owner or persistence.
