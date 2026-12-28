# Candidate public object v1

**Offline conformance only.** This is the common public object profile
from [ADR 0027](../../docs/adrs/0027-durable-public-object-profile.md).
It assigns **no** identifiers and is not a durable format, a simulation
format or a preview option. A content identifier (CID) names the exact
bytes of one object. Anyone can verify and relay the object without
knowing how to read the application's value (the *entity*).

## Profile selection

Select one table **before** reading any input. The only table today is
the [test binding](../vectors/candidate-public-object-v1/bindings.json)
for the [examples](../vectors/candidate-public-object-v1/README.md).
Each symbol stands for one octet, only in its own registry:

| Symbol | Registry | Meaning |
| --- | --- | --- |
| `CID` | CID version | Self-delimiting binary identifier below |
| `SHA256` | Hash algorithm | SHA-256, full 32-byte digest |
| `ENVELOPE` | Envelope version | Counted list of bare CIDs |
| `CODEC` | Payload codec version | Four-octet header including this version |
| `NAMESPACED` | Serialization | Namespace, type, version and schema-defined fields |

The table binds these symbols to unused draft-range **stand-ins**, not
registry entries. Only the explicitly selected offline test recognizes
them. Never infer a table from input. Never use these bytes as citations,
accept them for storage or sharing, or promote them in place.

Check each registry octet in its field, in this order:

1. Accept the exact symbol for that field, or `00` for compression or
   encryption (*none*).
2. Otherwise `00` and `ff` are reserved (`MalformedEncoding`).
3. Reject `80` through `fe` as `DraftNotAllowed`, including a stand-in
   in the wrong field. Neither draft serialization is an alias.
4. All other values (`01` through `7f`) are unfamiliar. Apply the
   field-specific rule below. No value in that range is assigned here.

This rule does not apply to lengths, reference tags, digest bytes, UUIDs,
type names, schema integers or application data.

## Octets and integers

`||` concatenates octets, with no separators, padding or implicit fields.
Hex pairs denote single unsigned octets. All limits are inclusive. Lengths
count octets, not characters. There are no indefinite lengths.

- `u(n)` is minimal unsigned LEB128 for `0 <= n <= 2^64 - 1`. Emit the
  low seven bits, then the next seven, least significant group first.
  Set bit 7 on every octet except the last. Emit at least one octet.
  A multibyte encoding must not end in `00`. If present, octet ten
  must be `01`. Reject truncation, overflow and non-minimal encodings.
  For example, 0, 127, 128 and 4096 are `00`, `7f`, `80 01` and `80 20`.
- `bytes(x) = u(length of x) || x`. Check arithmetic, field limits and
  remaining input before allocating, slicing or iterating. Never wrap,
  truncate, normalize or repair. Text fields specified as UTF-8 must
  contain valid UTF-8; preserve their exact octets.
- All counts, byte-string lengths and schema versions use `u` except
  the CID digest length, which is **one octet**.

## Content identifier

```text
binary_cid = cid_version || hash_algorithm || digest_length || digest
public_cid = CID         || SHA256         || 20            || SHA-256(raw)
```

Require the complete three-octet header. Check the two registry fields
left to right. Require `1..255` digest octets and exactly `32` for
`SHA256`, even with an unfamiliar CID version. Consume exactly the
declared length. A standalone CID must end there. This frames even an
unfamiliar CID in 4 to 258 octets; a public CID here takes 35.

Use SHA-256 as defined in FIPS 180-4, in standard digest order, once
over **all of `raw` as received**, from the envelope version through
the last payload octet. Include the link count, all child CIDs and
the entire codec header. Exclude the object's own CID, external length,
transport framing and local metadata. Never hash parsed or re-encoded
data in place of the input.

CID text is exactly two lowercase ASCII hex digits per binary CID
octet, high nibble first, including the header. Require an even length
of 8 to 516 characters (70 here) and only `0` through `9` and `a`
through `f`, then apply the standalone binary rules. No prefix, spaces,
line ending, case folding, escaping or padding.

## Object

The caller supplies the exact raw object extent. There is no outer
length or end marker.

```text
raw      = envelope || header || entity
envelope = ENVELOPE || u(link_count) || binary_cid[link_count]
header   = CODEC || NAMESPACED || 00 || 00
entity   = namespace_uuid || bytes(type) || u(schema_version) || fields
```

| Limit | Octets or count |
| --- | --- |
| Entire `raw`, including both headers | 4,194,304 octets (4 MiB) |
| Visible links | 0 to 4,096 distinct CIDs |
| Decoded entity, including its prefix | 4,194,304 minus actual envelope length minus 4; at most 4,194,298 octets |
| Type name | 1 to 64 octets |
| Schema version | 1 to `2^64 - 1` |

The envelope lists bare CIDs, without tags or extra lengths. Sort in
strictly increasing unsigned lexicographic order of **complete binary
CIDs**, comparing from the first octet, shorter first for a shared
prefix. The remaining octets are opaque to a host, even if empty.

The four header positions are codec version, serialization, compression
and encryption. Serialize first. Both transformations are the identity:
no compression, keys, nonce, authentication tag or other framing.

The entity prefix takes 19 to 91 octets:

- Encode the namespace's UUIDv4 as 16 octets in network order (most
  significant first). At zero-based index 6 the high nibble is `4`;
  at index 8 the high two bits are binary `10`. Compare all 16 octets.
  Generate the UUID once per namespace. No display name or UUID text.
- `type` matches `[a-z][a-z0-9-]*` in full, in ASCII.
- The exact triple `(namespace_uuid, type, schema_version)` selects
  the schema for **this** object. That schema defines every remaining
  field, its order, bounds and required children. There is no generic
  field count, optional-field convention or implicit default. No
  filesystem or history layout is defined here.

### References and links

Encode each required child in the fields as `00 || binary_cid`
(a tagged public reference, 36 octets for this profile). The tag is
not a registry identifier. There is no key length or key. Reject `01`
as `KeyInPlaintext` immediately, without reading key material; any
other tag is malformed. A standalone reference ends after the CID.
A non-required mention is **only** a bare `binary_cid`. Apply the
same CID framing and registry checks in links, references and mentions.

Preserve the order and repetition of references in the fields. On
write, project all required references, including nested occurrences,
to bare CIDs. Sort and remove duplicates. This is the entire visible
list; mentions add nothing. Apply all read constraints and the actual
space budget on write, then compute the CID. Writers mint only the
selected SHA-256 CIDs. Preserving a framed child CID does not establish
that the child can be verified.

## Read order and first failure

Stop at the first failure. A short field, bad length, invalid integer,
invalid prefix, invalid tag or trailing input is `MalformedEncoding`
unless specified otherwise. Never fall back to another profile.

1. **Verify.** Frame the expected CID. For an unfamiliar version report
   `UnsupportedCidVersion`, then for an unfamiliar hash report
   `UnsupportedHashAlgorithm`. Check the raw byte limit before hashing
   (`RawObjectTooLarge`). Compare the complete digest before parsing
   or storing anything. Discard mismatched bytes (`CidMismatch`).
2. **Envelope.** Check the version (`UnknownEnvelopeVersion` means
   intact bytes but unknown children, never a leaf). Decode the count;
   over 4,096 is `BoundsExceeded` on `LinkCount`. Require at least four
   remaining octets per link. Frame each CID left to right, then reject
   the first non-increasing adjacent pair as `UnsortedOrDuplicateLinks`
   at the second CID's zero-based index. Preserve well-framed unfamiliar
   children in order. Skip them on traversal, report an incomplete copy
   and continue with verifiable siblings. **Hosts stop here.** Relay
   the exact verified input without checking the header or entity.
3. **Codec.** Require four octets, then check the slots left to right.
   An unfamiliar value is `UnsupportedCodec` at that slot, including
   any unfamiliar transformation. Do not inspect fields or ask for keys.
4. **Access.** Only a public reference with no supplied or expected key
   agrees with this header. Otherwise report `ReferenceCodecMismatch`.
5. **Output.** Enforce the decoded entity limit even for the identity
   transform (`BoundsExceeded` on `DecompressedBytes`). A tighter local
   output budget is `ResourceLimit`, never a format error. With these
   transforms the raw limit already excludes oversized input at step 1.
6. **Entity.** Check the complete prefix. Use one exact built-in decoder;
   reject conflicting definitions. If unknown, report `UnsupportedSchema`
   with the CID and full triple **without inspecting the body**. Validate
   all fields and require exact end of input. Then, without fetching
   children, compare required and visible CIDs. Report `LinkMismatch`
   with both sorted differences: `missing = required - visible` and
   `extra = visible - required`. Check the child's own profile, schema
   and required role when opening it, not by inheritance.

An invalid or unsupported expected CID is `Unverifiable`, not evidence
against a peer. Only oversized or mismatched peer bytes at step 1 are
`Peer` faults. Missing local bytes are `UnavailableLocally`; a local
digest mismatch is `CorruptLocalData`. All failures after a matching
hash are `PostCid`, **never** a serving-peer fault. Malformed bytes
implicate the writer; unsupported formats, credentials and local limits
are not corruption.

## Publication boundary

These examples and the first conformance implementation do not satisfy
the [durable publication gates](../../docs/adrs/0004-implementation-language-and-stored-formats.md#when-a-specification-is-ready-for-durable-data).
An independent second-language reader must agree on the entire corpus.
Review of fresh proposed identifiers requires rebuilding all dependent
bytes, CIDs and link orders, rerunning both suites and rejecting these
stand-ins. Only a separate reviewed freeze can register release bytes.
