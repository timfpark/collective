# Public collection v1 examples

**Frozen vectors, synthetic data.** Select [bindings.json](./bindings.json)
version 1 explicitly, before reading the [manifest](./manifest.json).
The [specification](../../formats/public-collection-v1.md#durable-assignments)
uses `POLICY_NS` in network order and a separate octet per other
symbol. Keep the frozen [object](../public-object-v1/bindings.json)
and [history](../public-history-v1/bindings.json) mappings unchanged.
No secret, account, peer, clock, preview cache or real filesystem is
an input.

## Two releases, four saves

Use the frozen synthetic [directory examples](../public-history-v1/README.md#one-directory-different-histories)
as the two approved trees. They share the file name. They do not
define a filesystem. Start with the `genesis` policy, its separate
`binary-id` and `text-id`, then read `four-saves-two-publications`.

| Local source (not encoded) | Public commit | Head position | Public number |
| --- | --- | --- | --- |
| First save | `p1`, first tree, no parents | `h1` at `(0,1)` | 1 |
| Second and third saves | None | No head | No number |
| Fourth save | `p2`, second tree, only parent `p1` | `h2` at `(0,2)` | 2 |

The commits have empty public titles. The `title` commit changes only
the title over `p2`. `archive` lists just `p1` and `p2`. `refresh` and
`after-refresh` give a different sequence of signed updates for those
same two commits. `different-salt` reuses the keys but identifies a
different collection, even with the same `p1`. No public verifier can
distinguish these four local saves from two saves of just the public
files. The association belongs only to this explanation.

## Reading one record

Names in a trace identify rows, not wire fields. `kind` selects the
requested operation. Each `file` is one complete binary input;
`raw_hex` is its exact lowercase hex, without separators. For an array
concatenate literal hex and `count` copies of each `repeat` string.
`cid` is both the complete binary CID in hex and its literal text.
`collection_id` uses the `col-` text form. All 64-bit integers are
decimal strings. Null denotes an absent option, not a missing flag.

- `valid` and `boundary`: encode the logical fields, verify, decode,
  compare every field and re-encode exactly. Compare visible `links`
  for stored objects, including blind relay without schema knowledge.
  For `genesis` derive both the identifier and the CID from the original
  bytes. `next_policy_format.ids` is the five-octet sequence before
  the full schema. All keys are `ED25519`; `keys` and signature entries'
  `key` give only key octets. `signature` gives the 64 signature octets.
  Reconstruct `transcript_hex` and verify each signature. For heads
  also compare `body_hex` and the entire framed `head_hash`.
- `contextual`: same exact wire and field checks, but **not** a grant
  of authority. Apply the named trace to test such cases as a bad
  signature, an invalid policy point, a signed but incorrect counter
  or a valid commit with the wrong parents. `invalid_signatures` maps
  each deliberately bad signature to its record ID and zero-based
  index. Every other signature must verify over `transcript_hex`,
  even for an unauthorized signer. A different number, target
  or time in a body must change its hash and invalidate the old signature.
- `malformed`: compare the first `expected_error` (`step`, `code`,
  `fault` and any schema or link differences). The step names the
  requested standalone decoder. Use matching CIDs except for
  `wrong-cid-before-parse`; `wrong-genesis-before-parse` supplies the
  original collection ID against altered bytes. Neither may reach the
  damaged envelope. Over-limit lengths need no following contents.
  The 65,536-octet detached inputs reach trailing-data checks; at 65,537
  the outer bound wins. The current fixed-size keys and signatures
  cannot fill the frame. `future-largest-pair` fits the framing limits
  but does not grant support for its algorithm. The seven `retired-`
  examples reject all six former stand-ins and the test policy namespace.
  The retired genesis has a matching hash under the new ID version:
  it must still fail schema selection.

## Checking a trace

Start each `traces` row independently with the named genesis and its
expected collection ID. Check `expected_error` there, or process
`steps` left to right. Compare `expect` after **each** step. A null
input supplies no bytes. Do not look up missing records elsewhere.

- `epoch` requests that policy step under the accepted predecessor.
  Supply `certificate` and `policy` separately. `chain` errors cover
  missing evidence or chain limits, `pin` precedes either input,
  `endorsement` checks framing and binding, `policy` checks the pinned
  CID and object, `governance` checks authorization.
- `head` requests a live update unless `historical` is true. `minimum`
  is an optional minimum position; `now` defaults to zero in the test.
  `head` errors cover framing and authority binding; `publisher`
  covers authorization. `order` applies rollback and freeze rules.
  `continuity` checks sequence, predecessor, number and public parents.
  `target` checks the supplied `commit` bytes. A proven refresh needs
  no second copy. Do not fetch an archive or any intervening tree.
- `Advance` here includes a direct release; `Refresh` advances position
  only. `Replay` can complete a previously blocked proof. `Historical`
  fills in or audits evidence without moving the floor. `Stale` is a
  warning, not a bad signature. Compare `final.epoch`, the signed
  position `floor` and the last unconflicted, contiguous public **body**
  `proven`. This is proof progress, **not** permission to switch a
  reader. The tests make no readable-directory claim.
- For traces sharing `same_evidence`, compare the **complete** maps
  of candidate to signer and signature at epoch 1 for policies or
  position `(0,1)` for heads. Require the same set of overlapping keys
  and its indicated size `overlaps`, independent of arrival order.
  No separate conflict-proof serialization is needed.

`chain` describes a lossless expansion of the long boundary. Starting
from `genesis`, keep the same quorums, schedule, minimum and collection.
For each epoch 1 through 1,023 set just the sequence and successor
linkage, linking the immediately previous policy CID. Endorse each with
the synthetic daily signer. For reproducibility use the 32-octet
SHA-256 of ASCII `public-collection-v1/fixture/daily`
(no terminator) as RFC 8032 test input for that key. Compare the last
object and certificate with the named binaries. Attempt one more step:
the count including genesis must fail before reading any new bytes.

## Reproducing the synthetic signatures

Replace `daily` in that test derivation with `recovery` for the second
governor and `publisher` for the first publisher. For `rotate`, `multi`,
`max-keys` and `recover`, use `record/role/i`, with the literal record
ID, `governance` or `publishers`, and each decimal index from zero to
the key count minus one. `rival` and `second-rotation` reuse `rotate`'s
governors and use their own `record/publishers/0`. Sort by the resulting
public keys, not by index. These are public examples, never user keys.

Build policies in predecessor order from the recorded salts, quorums
and schedules. Recompute their CIDs and collection IDs, then the
endorsements and head bodies in predecessor order. Signatures never
enter a head hash. The `changed-` heads retain `h2`'s signature.
`wire-integer-signed` signs the wire epoch instead of the eight-byte
epoch. `bad-governance-signature` and the last signer of `invalid-extra`
flip bit zero of the first signature octet. The four scalar or point
negatives replace the indicated half of `h1`'s signature.

## Offline checks

From the repository root, run the independent reader with Node.js 24
alone. The Rust comparison needs cached workspace dependencies.

```sh
node --test spec/verifiers/collection.test.mjs
cargo test --locked --offline -p collective-object -p collective-parity \
  --test public_collection_v1
```

The [Node.js suite](../../verifiers/collection.test.mjs) checks all 191
binary examples, 47 traces and the expanded 1,024-policy chain. Its
[strict verifier](../../verifiers/ed25519.mjs) checks points, scalars
and the exact signature equation with `BigInt` and SHA-512.
[The conformance command](../../../tools/check-spec-conformance) includes
this suite alongside the frozen public examples.

The [object tests](../../../crates/collective-object/tests/public_collection_v1.rs)
check wire conformance and isolation. The [parity tests](../../../crates/collective-parity/tests/public_collection_v1.rs)
check signatures with AWS-LC and replay the traces through the Rust
library. See [qualification evidence](../../README.md#check-public-collection-v1).
