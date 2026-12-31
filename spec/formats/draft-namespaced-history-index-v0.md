# Namespaced draft history indexes (`draft-namespaced-history-index-v0`)

**Opt-in simulation draft, not durable.** This is `history-index` version
1 in the [core draft namespace](./draft-entity-v0.md#entity-bytes).
Use serialization `0x82`. A [commit](./draft-namespaced-commit-v0.md)
does not require an archive. Durable readers reject this draft.
See the [vectors](../vectors/draft-namespaced-history-index-v0/README.md).

## Entity bytes

An archive page is a separate plaintext object. A commit never links to
the archive. Concatenate these fields before optional compression:

```text
prefix   = d767acf7bf5c45e5885c6dc4fd70e5d7 || 0d || ASCII("history-index") || 01
index    = prefix || uvarint(entry_count) || entries || prev_index
entries  = entry_count consecutive public_ref values
prev_index = 00 | 01 || public_ref
public_ref = 00 || cid
```

Hex pairs denote octets. Integers use minimal unsigned LEB128 (at most
ten octets). `cid` is the complete [self-delimiting binary CID](./draft-object-v0.md#4-content-identifier-cid).
Every required field carries a [public reference tag](./draft-object-v0.md#9-tagged-object-reference-objectref),
including the reference **after** a present flag. The logical values are
bare CIDs without keys: a public commit or a public access envelope for
each edition and optionally a previous index page. No keys, parent lists
or author data are needed to keep these objects.

- Preserve the writer's order of 1 to 1,024 distinct entries.
  `max_history_index_entries` defaults to 1,024. A configured maximum
  below one is invalid (`MalformedEncoding`). An absent
  previous page ends a chain or defines a rolling window. A present previous
  page must not also appear among the entries.
- Project all entries and the optional previous page to their bare CIDs.
  Sort by unsigned lexicographic order of the full binary encodings. This
  is the entire visible link list. Do not sort the payload. Entries may
  recur across different pages; each page is checked independently.

## Reading and failures

Follow the [object pipeline](./draft-object-v0.md#11-six-step-verification-and-decoding-pipeline)
with the usual 4 MiB raw, 4,096 link and 16 MiB decompressed limits.
An unsupported CID or hash is `Unverifiable`. Verify the received bytes
against the requested CID before parsing; only oversize input or a
digest mismatch is a `Peer` fault. Require `0x82` for each page. Never
sniff the entity or retry another layout.

1. Immediately after validating the codec header, reject outer encryption
   as `MalformedEncoding`, before requesting any key.
2. Check the decompressed bound including the prefix, even for
   uncompressed input (`BoundsExceeded(DecompressedBytes)`). Check
   the [prefix](./draft-entity-v0.md#reading-one-object).
   Report `UnsupportedSchema` with the CID and complete triple on a
   well-formed nonmatch, before examining the body.
3. Check the entry count and remaining bytes before allocation. Reject
   counts above the entry bound as `BoundsExceeded(HistoryIndexEntries)`
   and `entry_count + (1 if prev_index present else 0)` above the link
   bound as `BoundsExceeded(LinkCount)`.
   Reject keyed references as `KeyInPlaintext`. Reject a zero count,
   duplicates, overlap, invalid tags or flags, malformed prefixes,
   non-minimal integers, truncation and trailing bytes as `MalformedEncoding`.
4. Compare both sets without fetching children. Report `LinkMismatch`
   with sorted `missing = required - visible` and `extra = visible - required`.

Every failure after the CID verifies has `PostCid` attribution. A host
without this decoder can still verify the envelope and retain the exact
bytes and linked objects.
