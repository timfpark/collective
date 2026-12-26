# Draft shard recovery format v0 (`draft-recovery-v0`)

> **Unstable, non-durable simulation draft.** Durable readers and writers
> must reject this format. No identifier in `0x80..=0xFE` will be promoted
> in place. This experiment selects no deployment code or default parameters.
> Full-copy replication remains the default.

An external recovery record lets a host reconstruct lost shard bytes from
surviving fragments. It references a bare
[`ShardId`](./draft-shard-v0.md#4-sharddescriptor-and-shardid); no edition
object, descriptor or manifest references it. Changing redundancy changes
the record, not the shard
([ADR 0014](../../docs/adrs/0014-shards-as-unit-of-replication.md)).

**Erasure coding provides durability only, not confidentiality or integrity.**
Source symbols contain original bytes and parity can reveal information.
Encryption, if any, happens before framing. Hosts never need keys or parse
application data. Integrity comes from verified content identifiers (CIDs)
and exact lengths, not from the code
([ADR 0010](../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md),
[ADR 0012](../../docs/adrs/0012-threat-model-and-privacy-goals.md)).

## 1. Immutable recovery record

`||` denotes concatenation. `u8` is one octet. Counts and lengths use
[draft-object-v0](./draft-object-v0.md) sections 3 and 4: minimal unsigned
LEB128 (`uvarint`, least-significant seven bits first, at most 10 octets
for a `u64`), and self-delimiting binary CIDs. Reject truncation, overflow,
overlong integers and trailing bytes. All calculations use checked or
sufficiently wide unsigned arithmetic before allocation or slicing.

```text
record := 00 43 4f 4c 52 45 43 4f 56    (00 || ASCII "COLRECOV")
       || record_version (u8 = 0x81)
       || coding_scheme (u8 = 0x81, systematic RS over GF(256))
       || framing_version (u8 = 0x81, length-prefixed manifest order)
       || shard_id (cid_bytes)
       || k (uvarint, source count)
       || m (uvarint, parity count)
       || frame_len (uvarint, unpadded octets)
       || fragment_cids[0] || ... || fragment_cids[k + m - 1]
```

The leading zero excludes edition envelopes; the magic differs from shard
and collection records. Each of the three tag fields has its own registry.
Only the indicated values are assigned. Identifier bytes `0x00` and `0xff`
are reserved. Unknown non-reserved identifiers are unsupported, not aliases.

The record ID is the CID over **all exact record octets**. Each fragment
CID hashes exactly one whole symbol, including any padding, without a
header. Record ID, `shard_id` and fragment CIDs all use draft CID v1 and
draft SHA-256: `81 81 20 || SHA-256(bytes)` (35 octets). Original object
CIDs retain their own hash algorithms. Fragment position is its zero-based
index in the record. Never sort or deduplicate these CIDs: equal symbols
can have equal CIDs. There is no separate count, location or key field.

| Draft bound | Required value |
| --- | --- |
| Record intake | At most 16,384 octets |
| Source and parity counts | `k >= 1`, `m >= 1`, `n = k + m <= 255` |
| `frame_len` | 2 through 8,388,608 octets |
| Symbol width `w` | `ceil(frame_len / k)` octets; intake cap 8,388,608 before hashing |
| Total coded bytes | `n * w <= 33,554,432` including padding and parity |

These bounds limit this in-memory codec, not shard validity. They permit
the [reference experimental cuts](../../docs/adrs/0015-shard-partitioning-and-edition-indexes.md)
with framing overhead while bounding expansion even for small `k`.

## 2. Canonical source frame

Verify the exact descriptor bytes against the expected `ShardId`, then
verify its complete canonical paged manifest under
[draft-shard-v0](./draft-shard-v0.md) sections 6–8. Use the resulting
strictly ascending, duplicate-free binary object CID order across **all**
leaves. A missing page is not an empty page.

For each `ManifestEntry`, fetch the exact opaque object bytes. Enforce the
4,194,304-octet intake cap, verify the original CID, then require the actual
length to equal `raw_byte_length`. Concatenate exactly one item per entry:

```text
item      := uvarint(raw_byte_length) || raw_object_bytes
frame     := item[0] || ... || item[total_objects - 1]
frame_len := sum(uvarint_len(raw_byte_length) + raw_byte_length)
```

No other bytes participate: no CIDs repeated from the manifest, page
breaks, descriptor, record, or external boundary objects. Append exactly
`k * w - frame_len` zero octets on the right. Split this padded sequence
into `k` consecutive `w`-octet source symbols. Items may span symbols and
padding may occupy whole symbols.

## 3. Systematic Reed-Solomon symbols

Use the systematic construction in
[RFC 5510 section 8](https://www.rfc-editor.org/rfc/rfc5510.html#section-8)
with eight-bit field elements. Here `m` means **parity count**, not field
degree. Bits `0..7` of an octet are coefficients of `x^0..x^7`. Addition
is XOR; multiplication reduces modulo `x^8 + x^4 + x^3 + x^2 + 1` (`0x11d`).
Use `alpha = x` (`0x02`) and evaluation points `p_i = alpha^i` for
`0 <= i < n`.

Independently at each byte offset, interpolate the unique polynomial of
degree less than `k` whose values at `p_0` through `p_(k-1)` are the
corresponding source bytes. Symbol `i` contains its values at `p_i`.
Equivalently the row-vector generator is `inverse(V(k,k)) * V(k,n)` where
`V[i,j] = alpha^(i*j)` with zero-based indices. The first `k` symbols are
unchanged sources; the final `m` are parity. Any `k` distinct positions
determine the same polynomial, including when no source survives.

For example, the [mixed 3+2 vector](../vectors/draft-recovery-v0/README.md)
has a 19-octet frame, two padding zeroes and these five symbols in order:

```text
08 81 00 81 81 00 00
de ad 09 81 00 81 81
00 00 00 ff 7f 00 00
00 b4 7e e6 1c 5d 5d
be 2a 2f 67 94 f2 f2
```

## 4. Ordered verification and fault attribution

1. Reject a disallowed draft or unsupported expected CID (`PolicyGap`).
   Enforce the record intake cap, then verify the exact received bytes
   against the expected record CID **before parsing**. Oversize input or
   a hash mismatch is a `Peer` fault.
2. Check the domain, tags, embedded CIDs, canonical integers, bounds and
   exactly `n` commitments. Unknown formats are `PolicyGap`; reserved tags
   and malformed or out-of-bounds claims are `Publisher` faults.
3. For object recovery, require the independently verified inventory from
   section 2 for the same shard and compare its computed `frame_len` to
   the record. Missing pages or objects, selecting a different shard,
   duplicate or out-of-range indices and fewer than `k` distinct survivors
   are input problems, not evidence against a peer.
4. Check **every** supplied symbol, including surplus ones. Enforce the
   intake cap and verify its raw CID against its indexed commitment (`Peer`
   on failure), then require width `w` and zero source padding (`Publisher`
   on failure). A single source at index `< k` may be read directly after
   these checks, without the other symbols or interpolation. A symbol alone
   is not a verified object.
5. Use the lowest `k` verified indices. Copy present sources unchanged;
   interpolate missing ones and verify their source commitments and zero
   padding. Discard only the prescribed padding. Never parse unverified
   fragments as objects.
6. For each verified manifest entry, decode one minimal length prefix in
   `1..=4,194,304`, bounded by the remaining frame. Hash exactly that many
   bytes against the **original object CID**, then independently require
   equality with the manifest `raw_byte_length`. Consume the entire frame.
   Release no objects unless every check passes, even on a source-only
   path. Unsupported object hashes remain `PolicyGap`.

Once fragment CIDs verify, a conflicting reconstruction, invalid frame,
object hash mismatch or wrong length is a `Publisher` inconsistency, not a
serving-peer failure. Reject the recovery result; a bad external record
alone does not invalidate the referenced shard. Recovery proves neither
visible-link completeness nor durable storage.
