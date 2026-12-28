# Candidate public history v1

**Offline conformance only.** A `Commit` identifies one edition, its
note and its ancestry. A separate, optional `HistoryIndex` lets a host
keep several editions by following visible links. It is not another
source of ancestry. Neither object selects a latest edition, authorizes
publication or changes a signed head.

This is the public subset in [ADR 0027](../../docs/adrs/0027-durable-public-object-profile.md#commits-and-history).
Use the [public object v1 candidate](./candidate-public-object-v1.md)
for all common framing, limits and checks. Select the
[test table](../vectors/candidate-public-history-v1/bindings.json) and
its referenced object table **before** reading any input. These are
stand-ins, not assignments, citations or a mode of the preview.

## Exact bytes

`||` concatenates octets. Hex pairs denote single octets. All limits
are inclusive. No padding, implied fields, alternate tags or trailing
bytes are permitted.

```text
raw        = ENVELOPE || u(link_count) || cid[link_count]
          || CODEC || NAMESPACED || 00 || 00
          || namespace_uuid || bytes(type) || u(schema_version) || fields
cid        = version || hash || digest_length || digest
public_cid = CID || SHA256 || 20 || SHA-256(raw)
public_ref = 00 || cid
```

- `u(n)` is minimal unsigned LEB128 for `0 <= n <= 2^64 - 1`: least significant
  seven-bit group first, high bit set only if another group follows.
  Use 1 to 10 octets, no final `00` in a multibyte value and only `01`
  as a tenth octet. `bytes(x) = u(octet_count(x)) || x`.
- `ENVELOPE`, `CODEC`, `NAMESPACED`, `CID` and `SHA256` are one-octet
  symbols from the public object table. The CID version, hash identifier
  and digest length each take one octet. Use all 32 digest octets in standard order
  over the **entire received raw object**, including the envelope and
  codec header. CID text is lowercase ASCII hex of the complete binary
  CID, 70 characters for this profile. No compression or encryption.
- Apply the [registry checks](./candidate-public-object-v1.md#profile-selection)
  in **every** CID including parents. Frame unfamiliar non-draft CIDs
  with 1 to 255 digest octets; `SHA256` always requires 32. Preserve
  framed unfamiliar CIDs without claiming to verify their targets.
- Limit `raw` to 4,194,304 octets, the envelope to 4,096 links and
  the entity to the raw budget left after the actual envelope and
  four codec octets. Links are bare CIDs in strictly increasing unsigned
  lexicographic order of their entire binary encodings.

The test namespace is the UUIDv4 `ddc03f6c4575411ba99f9e0804c2d27d`
(16 octets in network order, not hex text). Compare all three identity
fields. After the UUID require one of these exact suffixes:

| Role | Type length, type name and schema version |
| --- | --- |
| `Commit` | `06` then ASCII `commit` then `01` |
| `HistoryIndex` | `0d` then ASCII `history-index` then `01` |

### Commit

```text
fields = data_root || u(parent_count) || parent[parent_count]
      || 00 || bytes(message) || 00
data_root = public_ref
parent    = 00 || cid
```

1. `data_root` references the public data object, a directory for a
   folder edition. **The entire visible list is its one bare CID.**
2. Read 0 to 16 distinct parent commit CIDs in writer order. None may
   equal the data root. Each `00` here is a **bare parent** tag, not a
   required child. No parent adds a link. A first save writes zero;
   a correction writes one, the previous local tip. A reader or
   re-encoder preserves every parent, without sorting, inferring a
   merge or dropping any.
3. The time flag is mandatory and must be `00` (absent). No timestamp
   follows. Preserve the exact 0 to 4,096 valid UTF-8 **octets** of
   `message`, including any whitespace, without normalization.
4. The author tag is mandatory and must be `00` (absent). Reject any
   other value, including advisory labels and signed assertions. There
   is **no signing transcript**. Never try either draft transcript.

Changing a note or parent changes the commit bytes, not the directory.
No local edition number, pin, archive pointer or collection identifier
is encoded.

### HistoryIndex

```text
fields     = u(entry_count) || public_ref[entry_count] || prev_index
prev_index = 00 | (01 || public_ref)
```

Preserve 1 to 1,024 distinct public commit references in writer order.
Then require one presence flag: `00` ends this archive window (not
necessarily the history); `01` requires another **tagged** public
reference to a previous `HistoryIndex` page, distinct from every entry.
Entries may recur on different pages.

**Link exactly the entries and the previous page if present**, at most
1,025 CIDs. Sort only the envelope. Data roots and parent mentions do
not add links to a page. Neither a directory nor a commit links back to
the archive.

## Verification and faults

Stop at the first failure in the
[public read order](./candidate-public-object-v1.md#read-order-and-first-failure).
An invalid or unsupported expected CID is `Unverifiable`. Only an
oversized raw object or digest mismatch from a peer is a `Peer` fault.
Verify **before** parsing. After a matching hash all failures are
`PostCid`, never evidence against the serving peer.

A host checks the envelope and stops. A reader next checks the codec,
public access (`ReferenceCodecMismatch` for a supplied key) and output
limit, in that order. At step 6:

1. Require a valid UUIDv4, a 1 to 64 octet ASCII type matching
   `[a-z][a-z0-9-]*` and a positive `u` version. For an unknown triple
   return `UnsupportedSchema` with the CID and full triple **without
   interpreting the fields**. Neither draft serialization nor its
   schema identities are aliases.
2. Read fields left to right. Check integers for minimality and overflow,
   then upper limits (`BoundsExceeded` on `CommitParents`,
   `CommitMessageBytes` or `HistoryIndexEntries`), then remaining input
   before allocation, iteration or slicing. Require at least five
   remaining octets per counted reference (tag plus shortest CID).
   Reject `01` in **any reference or parent tag** as `KeyInPlaintext`
   immediately, without reading a key. Check UTF-8 before the author
   tag. Invalid tags or flags, zero entries, bad UTF-8, truncation and
   other malformed fields are `MalformedEncoding`.
3. Check distinctness and disjointness, then exact end of input
   (`MalformedEncoding`). Compare links without opening children.
   `LinkMismatch` reports both sorted differences, `missing = required
   - visible` and `extra = visible - required`. On write enforce the
   same constraints, derive the links from the fields and only then
   compute the CID.
4. When opening a target, verify and decode that object independently.
   A known, valid entity in the wrong role is `WrongEntityType`.
   Never inherit a schema from another object or retry a failed layout.

Keep each wanted commit independently. Follow parents locally with a
visited set and finite object and byte budgets. An unavailable parent
is a history **gap**, not a first commit. A stopped walk is incomplete.
Neither prevents opening the retained commit and its data root.

The [examples](../vectors/candidate-public-history-v1/README.md) are
not a durable release. Independent verification, rebuilding the graph
under fresh proposed bindings and a separate reviewed freeze remain
[publication gates](../../docs/adrs/0027-durable-public-object-profile.md#qualifying-a-candidate-without-reserving-identifiers).
Never promote a draft or test identifier in place.
