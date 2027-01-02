# Experimental inline cutoffs (`draft-file-cutoffs-v0`)

**Simulation only.** Does storing the whole page in its file object save
a request? Compare two separate schemas with [`file` v1](./draft-file-v0.md).
Do not enable either in the preview or a durable reader. The
[vectors](../vectors/draft-file-cutoffs-v0/README.md) cover both versions.

## Bytes and limits

Use [draft namespaced serialization](./draft-entity-v0.md) (`0x82`) with
the same [draft object](./draft-object-v0.md) framing, bounds and codec
rules as v1. Before compression or encryption the exact entity is:

```text
e3 7c ce 6b 9a 64 4e 45 b7 90 f5 07 20 47 31 68 || 04 || "file"
|| uvarint(schema_version) || uvarint(file_length) || form || body
```

The UUID is in network order, `"file"` is ASCII, and `form` is one byte.
All integers, including counts and part lengths, use minimal unsigned
LEB128 (least significant seven bits first, at most ten octets, maximum
`2^64 - 1`). `file_length` counts decoded content bytes.

| Version | Form `00` required | Form `01` required |
| --- | --- | --- |
| 1 (unchanged control) | 0–4,096 | 4,097–268,435,456 |
| 2 | 0–1,024 | 1,025–268,435,456 |
| 3 | 0–16,384 | 16,385–268,435,456 |

Endpoints are inclusive. **Only** the version and its form boundary
change. Use [the v1 bodies](./draft-file-v0.md#file-version-1) exactly:

- `00`: exactly `file_length` content bytes and no links.
- `01`: `uvarint(part_count)` then 1 to 256 ordered occurrences of
  `uvarint(part_length) || object_ref`. Each length is 1 to 1,048,576.
  Require the checked unsigned 64-bit sum to equal `file_length`. Use
  `data` v1 for each whole part and the original tagged references,
  repeated-reference agreement and sorted distinct visible links.
  The cutoff applies to the file, not each part.

## Verification

Follow [the v1 verification order](./draft-file-v0.md#verification-and-errors).
Verify each raw object against its expected content identifier (CID)
before parsing. Select the exact schema at step 6. A different version
is `UnsupportedSchema` for a reader pinned to this trial. Never retry
using another version's limit. Reject the wrong form for the length,
invalid fields, overflow, nonminimal integers, truncation or trailing
bytes as `MalformedEncoding`. Check counts and remaining input before
allocation. Require `KeyInPlaintext` and `LinkMismatch` checks as in v1.
These are post-CID errors, not faults of the peer serving intact bytes.

For the public trials use draft SHA-256, no compression or encryption,
and `directory` v1. Use the selected version for **all** file objects in
one trial. Verify every intersecting data object in full, including its
declared length, before returning a slice. Neither the chunking algorithm
nor the threshold is an extra field in the stored bytes.
