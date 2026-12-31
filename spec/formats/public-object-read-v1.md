# Public object read v1

Fetch **one exact object** by its bare content identifier (CID). This
specifies a bounded request and reply at the
[peer transport boundary](../../crates/collective-transport/src/contract.rs),
not a stored format. Human review of [#554](https://github.com/timfpark/collective/issues/554)
and its [conformance examples](../vectors/public-object-read-v1/README.md)
is the freeze gate. It does not authorize a listener or deployment.

## Operation and peer wire registry

Select the profile locally **before** sending or accepting a request.
Use the exact case-sensitive ASCII operation ID `v1.object.get`
(`76 31 2e 6f 62 6a 65 63 74 2e 67 65 74`). The transport carries the
operation separately from the request bytes. The `v1` in its name does
not select the payload format.

`wire_version` has its own one-octet registry, independent of CID,
hash, envelope, codec and transport adapter versions.

| Octets | Meaning for this operation |
| --- | --- |
| `00`, `ff` | Reserved, malformed |
| `01` | Durable public object read v1, only in `DurableOnly` |
| `02` to `7f` | Unassigned durable versions, unsupported |
| `80` to `fe` | Draft, forbidden in `DurableOnly`. Only `81` selects the existing draft exchange in `AllowDraft`. |

Reject a version outside the selected profile. A draft request requires
draft CID and hash identifiers as well. There is no negotiation,
sniffing, alternate encoding, retry in the other profile or promotion of
preview data. A change in meaning needs a new qualified version. In this
object-only profile reject **all** other operations and all stream opens,
including presence probes, inventory, announcements, collection and
recovery calls, bulk transfers and writes. The separate
[public release operation](./public-collection-read-v1.md) requires
its own explicit grant. It does not change this operation or its bytes.

## Exact bytes

Hex pairs denote unsigned octets. `||` concatenates with no padding,
terminator or implicit fields. All limits are inclusive.

```text
request = 01 || cid_version || hash_algorithm || digest_length || digest
success = raw
```

1. Bound the request at **259 octets** before parsing. Check the wire
   version, then consume exactly one standalone
   [binary CID](./public-object-v1.md#content-identifier) and require
   end of input. No text, tag, key, offset, range, count or extra length.
2. The three CID header fields are each one octet. Check version then
   hash: reject `00`, `ff` and `80` through `fe` in either position.
   `digest_length` is **not** a variable-length integer. Require 1 to
   255 digest octets, exactly 32 for hash `01` (SHA-256) even with an
   unfamiliar CID version. The shortest frame is **5 octets**. The
   supported request is **36 octets**: `01 01 01 20 || SHA-256(raw)`.
3. A well-framed unfamiliar durable version or hash (`02` through `7f`)
   is not an alias. An authorized server unable to verify it answers
   `NotFound`. A client that cannot verify the requested CID fails
   locally with `UnverifiableCid` before sending anything.
4. Success is the **entire, unchanged** [public object](./public-object-v1.md#object),
   at most **4,194,304 octets**, not a decoded entity. The transport
   supplies its extent. No status, wire version, length, echoed CID or
   other bytes surround `raw` in this protocol. A failure carries a
   typed error instead of object bytes. No reply asserts durable storage,
   completeness, authorship or publication.

## Permission and lifetime

Use a previously verified public session. Following
[ADR 0022](../../docs/adrs/0022-peer-session-authentication.md), on the
outbound side select and verify a live public-direct `Reader` session
before dispatch, rejecting unverified, mismatched, expired or revoked
routes without sending the CID (real TLS + HTTP session establishment
and route enforcement belong to
[#556](https://github.com/timfpark/collective/issues/556)). On the
inbound side check the accepting listener, current admission, reader
role, limits and live permission for this operation and **this CID**
before lookup, even on reuse. Deny by default. A CID, a connection, a
cached copy and a grant for a parent confer no permission. Never
disclose presence on denial. Keep the concurrency slot and enforce
consent until the reply completes. No discovery, change of pool or
alternate route is part of the call.

One idempotent call has a finite end-to-end timeout (default 30 seconds)
on the injected monotonic clock, including connection setup and receipt
of the final byte. Deadlines, cancellation and byte caps are local
transport options, not wire fields. Do not start a cancelled call.
Caller cancellation, dropping pending work, shutdown or loss of authority
stops affected work and releases its resources. Never deliver a partial
reply. Progress cannot extend the deadline. A retry is a new authorized
call for the same CID and profile, never a downgrade.

## Verification and failures

Use the [public v1 read order](./public-object-v1.md#read-order-and-first-failure).
Enforce the response cap incrementally. Reject a smaller client cap
locally (`IncompatibleResponseCap`) rather than blaming an honest peer;
clamp larger caps to 4 MiB. A tighter serving grant may refuse a reply,
never truncate it.

| Transport error | Meaning |
| --- | --- |
| `Rejected` | Unsupported, malformed, oversized or unauthorized request, wrong scope or operation, or serving limit refused |
| `NotFound` | Authorized lookup cannot supply an intact, supported object here, not evidence of absence elsewhere |
| `Overloaded` | Capacity, backpressure or local store failure; disclose no account state |
| `Unreachable` | No path or connection lost before completion |
| `TimedOut` | Call deadline expired |
| `Cancelled` | Local cancellation, shutdown or invalidated permission |
| `MalformedResponse` | Broken reply framing or too many bytes |

Within the byte cap, verify the requested CID over **all raw reply
bytes before parsing or caching**. Discard a mismatch as
`IntegrityMismatch` above the transport. Only this and `MalformedResponse`
are peer faults. Never retry a rejection or cancellation as a miss.

After a match check only the envelope, including its minimal unsigned
LEB128 link count (least significant group first), at most **4,096**
strictly increasing bare CIDs and the public identifier rules. An
unknown or disallowed envelope version means `UnknownEnvelopeVersion`,
not a leaf. A malformed or out-of-bounds envelope means `InvalidEnvelope`.
Neither is a peer fault; do not cache either. The serving host likewise
withholds corrupt or invalid local objects. Hosts do not inspect the
codec or application data. Preserve the verified bytes even if a reader
cannot interpret the payload.

HTTP mapping, session establishment, signed releases, collection IDs
and filesystem schemas are outside this specification. The
[preview](../../docs/adrs/0019-cli-sessions-and-hosting-consent.md)
remains draft-only.
