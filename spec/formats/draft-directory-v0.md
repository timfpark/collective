# Draft directories v0 (`draft-directory-v0`)

**Unstable, non-durable.** This is the single-object directory from
[ADR 0018](../../docs/adrs/0018-read-only-filesystem.md). It uses
[namespaced serialization](./draft-entity-v0.md) (`0x82`) inside an
unchanged [draft object](./draft-object-v0.md). Durable readers and
writers reject drafts. This assigns no file layout or directory index.
See the [exact vectors](../vectors/draft-directory-v0/README.md).

## Entity bytes

Before compression and encryption, concatenate exactly:

```text
directory := namespace_uuid[16] || 09 || "directory" || 01
          || uvarint(entry_count) || entry[entry_count]
entry     := uvarint(name_len) || name[name_len] || kind || object_ref
```

- The prefix is the filesystem UUID `e37cce6b-9a64-4e45-b790-f50720473168`
  in network byte order, the nine ASCII bytes of `directory` prefixed by
  their length, and schema version 1. The literals `09` and `01` are hex.
- The type length, schema version, `entry_count` and `name_len` use
  [minimal unsigned LEB128](./draft-object-v0.md#3-primitive-canonical-encodings)
  (at most ten bytes, least significant group first, no overflow).
  `entry_count` is 0 through 256, counting repeated children separately.
  `name_len` is 1 through 255 **bytes**. No padding or trailing bytes.
- `kind` is one octet: `00` for a regular file, `01` for a directory.
  These are roles, not schema identifiers. No other value is valid.
- `object_ref` is one [tagged reference](./draft-object-v0.md#9-tagged-object-reference-objectref)
  including the complete binary content identifier (CID). Every entry
  requires its child. References to one CID must agree on kind, tag and
  key (if present). Keyed references require an encrypted directory.

An empty directory has `00` after the prefix and no links. Names and kinds
stay in the payload. No file bytes or lengths appear in the directory.
The [object limits](./draft-object-v0.md#12-normative-draft-object-v0-bounds-and-canonical-summary)
still apply: 4 MiB stored, 16 MiB decompressed and 4,096 visible links.

## Names and order

Apply the 1 to 255 byte limit and the same name rules to stored entries
and lookup requests:

1. Accept only ASCII `A` to `Z`, `a` to `z`, `0` to `9`, `.`, `_` and `-`.
   Reject a trailing dot, including `.` and `..` themselves. This excludes
   invalid UTF-8, separators, drive prefixes, controls, spaces and escapes.
2. Take the bytes before the first dot, or the entire name if there is
   no dot. Ignoring ASCII case, reject `con`, `prn`, `aux`, `nul`, `com0`
   through `com9` and `lpt0` through `lpt9`, even with extensions.
3. Within a directory reject any two names equal after mapping uppercase
   ASCII letters to lowercase. Use this comparison only to detect collisions.
   Match requests by exact bytes: `notes` does not find `Notes`.

Writers sort by the original name bytes in strictly increasing unsigned
lexicographic order, shorter prefix first. Do not compare length prefixes,
fold case for sorting, normalize names or interpret paths. With the same
codec inputs, any permutation yields the same stored bytes and CID.
Readers reject out-of-order or duplicate entries; never repair them.

## Verification and lookup

Follow the [namespaced read pipeline](./draft-entity-v0.md#reading-one-object).
Enforce the raw size limit and verify the exact stored bytes against the
expected CID before parsing. Check the envelope, codec, key agreement and
bounded decompression before selecting the exact schema. An unfamiliar
well-formed triple is `UnsupportedSchema`, not an empty directory.

At step 6, check counts and lengths against the limits and remaining input
before allocating. Each entry needs at least eight bytes: a length, a name
byte, a kind, a reference tag and a minimum four-byte CID. Reject malformed
fields, invalid names, collisions, conflicting children and noncanonical
encodings as `MalformedEncoding`. Preserve the object format's reference
errors and reject keys in plaintext as `KeyInPlaintext`.

Derive visible links from **all** references by sorting the complete bare
binary CIDs in unsigned byte order and removing duplicates. Compare exactly
with the envelope; report `LinkMismatch` with sorted `missing` and `extra`
differences. No failure after CID verification is a serving-peer fault.

Only after these checks may a reader list entries or report a lookup hit
or miss. An invalid request is an error, not a miss. Neither operation
fetches children. Opening a child separately must check its own schema
against the declared kind. An unavailable child does not erase its name.
