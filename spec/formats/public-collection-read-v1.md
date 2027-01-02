# Public collection read v1

Given an independently obtained collection identifier, check one public
release before asking for its files. A server can withhold an update.
It cannot choose the reader's authority, lower the reader's verified
position or establish a global latest release.

This is a bounded [peer operation](../../crates/collective-transport/src/contract.rs),
not a stored format. Use the frozen [public collection](./public-collection-v1.md)
and [public history](./public-history-v1.md) records unchanged. Review
of [#555](https://github.com/timfpark/collective/issues/555) and the
[independent examples](../vectors/public-collection-read-v1/README.md)
qualifies the exchange, not a listener, lab or deployment.

## Selection and limits

Select the public profile locally before I/O. The exact, case-sensitive
ASCII operation ID is `v1.collection.release.get`. The transport carries
it separately. This control operation uses peer wire version `01` in
both directions, independent of every stored version. As in the
[peer registry](./public-object-read-v1.md#operation-and-peer-wire-registry),
`00` and `ff` are malformed. `02` through `7f` are unsupported, `80`
through `fe` are forbidden drafts. No negotiation, sniffing, draft RPC,
alternate route or retry on another profile. An object-only share
continues to reject this operation.

Hex pairs are octets. `||` concatenates without padding. Use the
[common framing](./public-collection-v1.md#common-framing) as follows:

- `B` is the 35-octet binary collection ID (`21 01 20` and its 32
  digest octets), **not** the genesis content identifier (CID).
  `cid` is `01 01 20` and the SHA-256 digest of the exact raw object.
  `hash` is `01 20` and the 32-octet domain-separated
  [head body digest](./public-collection-v1.md#exact-inputs).
  Require these exact algorithms, lengths and byte order in requests.
- `u` is minimal unsigned LEB128, least significant seven-bit group
  first, bit 7 indicating continuation. No redundant high zero group,
  overflow or more than ten octets. `bytes(x) = u(length(x)) || x`;
  require 1 to 65,536 octets for each `x`. This peer limit fits every
  supported policy, including both lists of 64 keys. Detached records
  include their magic, kind and signatures.
- `tag` and `more` are single octets. `more` is `00` for the last
  offered policy or `01` for another page. It conveys **no authority**.
  No omitted, extra, partial or trailing fields. Bound the entire frame
  before decoding, check lengths against limits and remaining bytes
  before slicing or allocating, and require an exact selector echo.

## Exact exchanges

```text
request = 01 || tag || B || request_suffix
reply   = 01 || tag || reply_suffix
```

Each row is one idempotent request for one page. All bounds include
the prefix, exclude adapter framing and are inclusive.

| `tag` | Page | Request suffix | Reply suffix | Request octets | Maximum reply octets |
| --- | --- | --- | --- | --- | --- |
| `00` | Genesis | Empty | `more \|\| bytes(raw_genesis)` | 37 | 65,542 |
| `01` | Successor | `u(epoch) \|\| previous_policy_cid` | `more \|\| bytes(endorsement) \|\| bytes(raw_policy)` | 73 or 74 | 131,081 |
| `02` | Current | `active_policy_cid` | `bytes(signed_head)` | 72 | 65,541 |
| `03` | Predecessor | `hash` | `bytes(signed_head)` | 71 | 65,541 |

The two policy CID fields are bare `cid` values. `epoch` is 1 through
1,023. A successor page names the exact verified predecessor, not a
peer-supplied offset. The current head is the one confirmed for this
share under the named policy. A predecessor page is addressed by the
hash signed into its child, not an ordinal, parent commit or file CID.
No unsigned publication number, preferred branch or conflict verdict.

Use the [exact object operation](./public-object-read-v1.md#exact-bytes)
for each separately authorized, required public commit. Do not wrap it
in control framing. A refresh of an already proven commit needs no
second copy. Do not request file trees, an optional `HistoryIndex` or
an inventory as part of verification.

## Permission and lifetime

Use one already verified, anonymous public-direct reader connection to
the selected server. Bind the local privacy window to the exact binary
`B`. Require the matching destination, pool, serving and calling roles,
and live route generation before dispatch. No address-only backend,
named-caller substitution, private or Tor fallback, discovery or dial
is part of this operation.

The owner explicitly supplies one checked linear public proof from
genesis through the approved head. Verify policies, signatures and
commit ancestry before offering it. Keep its pages immutable; do not
look up a mutable local tip on behalf of a peer. Never include local
save records, private associations, file paths, credentials, conflict
tables or other account state. A valid signature cannot establish the
owner's approval. A later release requires separate approval.

On every request, including reuse, check the accepting listener,
current admission, role, operation, limits and live grant for `B`, the
approved head hash and **this exact page** before lookup. A historical
step needs its own permission. Neither this grant nor a signed pointer
authorizes any object, even the current commit. Require a separate
per-CID grant for each object. Deny by default, including presence
probes, streams, other control operations and writes. No share starts
a service. Follow [ADR 0022](../../docs/adrs/0022-peer-session-authentication.md)
through the final reply byte, holding the concurrency slot and
interrupting affected work on cancellation, revocation or shutdown.

Enforce the row's reply cap during receipt and a finite end-to-end
deadline per call (default 30 seconds). No automatic retry. In one
check accept at most 1,024 policy pages including genesis, 1,024
heads including current, one object call per needed commit and 64 MiB
total reply bytes. A tighter cumulative verifier budget can stop work
earlier. Stop on exhaustion; never treat a partial walk as complete.

## Verification and first failure

Use the [frozen validation order](./public-collection-v1.md#validation-and-outcomes).
Keep the same verifier across checks, peers, interruptions and retries.

1. Bind the exact genesis bytes to `B` before parsing. Check the whole
   successor pin, including schema, **before requesting** the next page.
   Verify the endorsement's binding, policy CID over raw bytes before
   parsing, linkage and previous governance quorum. Merge verified
   signatures even on matching interior steps. Require the chain through
   the accepted epoch and CID. Stop at a fork, missing step or rollback.
2. Under the final verified policy authenticate the current signed body,
   including the publication number, commit and predecessor. Apply any
   local minimum, compare the signed position and retain conflicts.
   Raise the live floor immediately, even if the next call fails.
3. Only if the verifier needs an earlier step, follow the signed hashes
   backwards. Match each exact body hash and require decreasing positions.
   Authenticate each historical head under its own verified policy.
   Supply the missing steps in forward order to prove continuity; historical
   steps never raise the floor. Check counters, hashes and direct public
   parents. Request a commit only after authenticating its signed target.
   Verify the original object CID **before** parsing. Never restart at a gap.
4. Merge replays without counting a new publication. Retry missing proof
   on a replay. Compare freshness with the supplied UTC seconds. Report
   `STALE HEAD WARNING` past the inclusive deadline. Classify competing
   signed bodies and endorsements locally, including late overlapping
   signers. There is no standalone conflict assertion to trust.

| Result | Meaning |
| --- | --- |
| `Rejected` | Missing permission, wrong scope, malformed request, unsupported request operation or refused serving limit. No presence answer. |
| `NotFound` | Authorized initial policy or current head unavailable here. No conclusion about other peers. |
| `MissingPolicy`, `MissingHead`, `MissingTarget` | A required continuation or commit is absent. Never substitute an empty history. |
| `UnsupportedVersion` or a record `PolicyGap` | Unsupported or forbidden wire version, record, algorithm, pin or schema, or missing policy. No downgrade. |
| `MalformedResponse` | Bad outer framing, excess reply bytes, unexpected selector or unsolicited predecessor body. |
| `IntegrityMismatch` or a record `Peer` fault | Wrong raw bytes, including a mismatched genesis digest. Discard them. |
| `Protocol`, `PostCid` | Invalid authority, rollback or inconsistent signed history; or a target failure after matching the CID. Do not penalize the relay. |
| Conflict | Preserve the verified candidate evidence. Apply the frozen governance, publisher freeze and audit rules. Never pick a winner. |
| `ResourceLimit` | Local limit reached, not a peer fault. |

Preserve `Cancelled`, `TimedOut`, `Overloaded` and `Unreachable` as
distinct transport errors. Only malformed replies and raw integrity
faults warrant peer penalties. No error carries a partial page.

Even a complete proof yields only the signed public commitment and
its bare root. Never promote a readable selection on this evidence
alone. On a gap, failure, conflict or stale result keep the prior
selection. Verify the directory separately before switching. Existing
commit and directory citations and reads in progress never move.
