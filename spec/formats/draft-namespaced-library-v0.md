# Namespaced library fixtures (`draft-namespaced-library-v0`)

**Opt-in simulation only.** These three application schemas describe a
library catalog, its books and their pages. They are not core entities,
filesystem types or living collection records. The ordinary Stage 1
workload keeps its original bytes. See the
[vectors](../vectors/draft-namespaced-library-v0/README.md) and
[replay](../../crates/collective-sim-cli/docs/external/README.md#replay-the-library-fixtures).

## Identity and framing

Use [draft objects](./draft-object-v0.md) with the shared
[namespaced serialization](./draft-entity-v0.md) `0x82`. The library
fixture namespace is `ed9d3adb-e0e5-496f-a443-bbbeb834887c`. Encode the
UUID in network byte order. Before compression and encryption, concatenate
one exact prefix and its fields. Hex pairs below denote octets.

```text
library    = ed9d3adbe0e5496fa443bbbeb834887c
page       = library || 04 || ASCII("page")       || 01 || page_fields
book       = library || 04 || ASCII("book")       || 01 || book_fields
collection = library || 0a || ASCII("collection") || 01 || collection_fields
```

Lengths, counts, page numbers and schema versions use
[minimal unsigned LEB128](./draft-object-v0.md#3-primitive-canonical-encodings)
(`uvarint`, at most ten octets, maximum `2^64 - 1`). `bytes(x)` means
`uvarint(octet_length(x)) || x`. Use exact UTF-8 bytes for titles, with
no normalization or case folding. Empty titles, lists and content are
allowed. `cid` is one complete self-delimiting binary content identifier.
`ref` is one [tagged object reference](./draft-object-v0.md#9-tagged-object-reference-objectref):
`00 || cid` for plaintext or `01 || cid || bytes(key)` for encrypted
content, with 1 to 255 key octets.

## `page` version 1

```text
page_fields = bytes(content)
```

Content is arbitrary binary data. The page has no children or links.

## `book` version 1

```text
book_fields = bytes(title) || uvarint(page_count) || page_entry[page_count]
                           || uvarint(mention_count) || cid[mention_count]
page_entry  = uvarint(page_number) || ref
```

Page numbers must increase strictly. They may start at zero and have
gaps. Every entry requires a page. Several numbers may name the same
page. Mentions are strictly increasing by unsigned lexicographic order
of the complete binary CIDs. A mention, such as a reference to an atlas,
grants no key, requires no fetch and adds no link.

## `collection` version 1

```text
collection_fields = uvarint(entry_count) || catalog_entry[entry_count]
catalog_entry     = bytes(catalog_title) || ref
```

Catalog titles must increase strictly in unsigned UTF-8 byte order,
excluding their length prefixes. Each entry requires a book. Different
titles may name the same book and need not equal its internal title.

## Verification, compatibility and errors

1. Follow the [object pipeline](./draft-object-v0.md#11-six-step-verification-and-decoding-pipeline).
   Enforce the 4 MiB raw limit and verify the expected CID over the exact
   received bytes **before parsing**. Only oversize input and a hash
   mismatch blame the serving peer. Hosts stop after checking the
   envelope, including its 4,096 distinct link limit.
2. Check supported serializations before key agreement, authentication
   and bounded decompression (16 MiB including the prefix). The original
   reader accepts only `0x81` and reports `UnsupportedCodec` for `0x82`.
   The expanded reader accepts both. Durable readers and writers reject
   both drafts. Never promote either in place.
3. Select the layout independently for **each object**. In `0x81` only,
   the original two-octet headers `82 81`, `83 81` and `84 81` precede
   the page, book and collection fields respectively. Other pairs are
   `MalformedEncoding`. In `0x82` only, parse the namespaced prefix and
   match the full UUID, type and version. Report a well-formed unknown
   triple as `UnsupportedSchema` with the CID and triple **without**
   interpreting its fields. Never sniff a UUID, retry another layout or
   inherit a parent's schema.
4. Bound every length by the remaining bytes before slicing or allocating.
   Bound each count by the remaining octets divided by the minimum entry
   length: six for pages or catalog entries, four for mentions. Enforce
   the 4,096 limit on distinct required CIDs, not occurrences
   (`BoundsExceeded(LinkCount)`). Reject unsorted or duplicate mentions
   as `UnsortedOrDuplicateLinks`. Invalid UTF-8, non-increasing numbers
   or titles, non-minimal integers, invalid tags, truncation and trailing
   bytes are `MalformedEncoding`.
5. Reject keyed children in plaintext as `KeyInPlaintext`. References
   to one CID in a parent must agree on tag and key, otherwise
   `MalformedEncoding`. On write, project **all** required entries to bare
   CIDs, sort by unsigned binary order and deduplicate. On read, compare
   with the visible links without fetching any children. `LinkMismatch`
   reports both sorted differences: `missing = required - visible` and
   `extra = visible - required`. Never repair the input.
6. Follow only checked references. Require the correct kind at each
   position; a known wrong kind is `MalformedEncoding`. Check each
   child's own reference against its codec. A keyed reference to
   plaintext is `ReferenceCodecMismatch`, a missing key is
   `MissingPermission` and authentication failure is `DecryptionFailed`.
   Failures after successful CID verification are `PostCid`.
