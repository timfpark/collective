---
title: Durable public objects and citation compatibility
description: How to keep a saved edition readable and qualify its exact bytes before anyone relies on them.
author: Collective contributors
ms.date: 2026-12-30
ms.topic: reference
keywords:
  - adr
  - stored formats
  - citations
  - compatibility
  - local editions
estimated_reading_time: 12
subsystems:
  - Storage
  - Versioning
  - Spec
  - Docs
---

## Decision summary

Status: Accepted; amends
[ADR 0023](./0023-working-folders-and-local-editions.md);
amended 2026-12-30 by
[ADR 0036](./0036-private-saves-and-adaptive-compression.md);
amended 2027-01-01 by [ADR 0049](./0049-public-direct-handoff.md)
(pending human approval)

**A citation must still open the same bytes after a software upgrade.**
For the first single-author public editions, use SHA-256, one canonical
binary encoding and no compression or object encryption. Cite the
directory for the files or the commit to include the note and ancestry.
Keep readers for both. Never convert a citation on read.

**Qualify the bytes before assigning identifiers.** Require a published
specification, exact examples and agreement between Rust and an independent
implementation in another language. Freeze only the reviewed versions.
Start durable editions from the original files, never the preview cache.

**Scope.** [#338](https://github.com/timfpark/collective/issues/338)
chooses a profile (the permitted combination of formats) and distinguishes
durable snapshot links from the disposable preview. It assigns no
identifiers, freezes no bytes and enables no storage, commands or network
service. Filesystem layout, private authoring and new encryption schemes
are outside this decision.

*ADR 0036 keeps frozen, uncompressed `public-object-v1` as the plaintext
public baseline and a permanent citation format, not the only profile
for the first general-purpose release. Qualify any compressed public
encoding separately. Never reinterpret v1 bytes.*

*ADR 0049 proposes a distinct collection link version for one approved
direct route. Both people must select the prototype mode independently
of the link. Neither snapshot grammar below changes. An exact citation
without a peer hint still opens locally only.*

## What does Sam cite?

Sam saves a blog, corrects a date and saves again. A **content identifier
(CID)** names an object's exact stored bytes. The first directory CID `R1`
and the path `index.html` still select the original page, even offline
with just the retained objects. The second directory `R2` can reuse every
unchanged file. The first **commit** `C1` records `R1` and a note. The
second, `C2`, records `R2`, its own note and the CID of `C1` as its parent.
Changing only a note changes the commit CID, not the directory CID.
Neither citation means "latest" or promises that someone kept a copy.

For the same final files and included metadata under one layout and
encoding policy, a fresh import and a sequence of edits must yield the
same directory and reachable bytes. Do not include edit order, local
edition numbers, paths on Sam's machine or storage protection in the
directory or its children. This keeps the
[file tree](./0002-immutable-content-addressed-merkle-dags.md) independent
of both local history and the software that wrote it.

## One encoding for public objects

These are requirements for the future
[byte specifications](../../spec/formats/README.md), not registry entries.
An object carries a visible **envelope** listing the children it needs
and a **payload** holding the application's value (the **entity**).
Format identifiers, tags and presence flags each occupy one byte.
`bytes(x)` is the byte count followed by exactly those bytes of `x`.

| Part | Canonical order and inclusive limits |
| --- | --- |
| Binary CID | CID version, hash algorithm, one-octet digest length, digest. Use the full 32-byte SHA-256 digest of the entire raw object, from envelope version through the last payload byte. No codec, type or key in the CID. |
| Text CID | Lowercase ASCII hexadecimal of the **whole** binary CID: 35 bytes become 70 characters. No prefix, padding, whitespace, case folding or alternate spelling. |
| Raw object | Envelope, payload codec header, serialized entity. At most 4,194,304 bytes (4 MiB) including both headers. |
| Envelope | Envelope version, link count, then 0 to 4,096 bare binary CIDs in strictly increasing unsigned lexicographic order of their complete encodings. |
| Payload codec header | Codec version, namespaced serialization, compression `none`, encryption `none`. This header describes how to unpack the payload, not which application wrote it. |
| Entity | Namespace UUID (16 bytes in network order), `bytes(type)`, schema version, then fields in the exact order specified by that schema. |

Use minimal unsigned LEB128 for every list count, schema version and
byte length except the one-byte digest length. Emit seven bits per byte,
least significant group first, with the high bit set only when more
follow. Use at most ten bytes for 64 bits. The tenth, if present, must
be `0x01`. A multi-byte encoding must not end in `0x00`.
Reject overlong encodings, overflow, truncation, indefinite lengths,
invalid tags and trailing bytes. Check arithmetic, limits and remaining
input **before** slicing, allocating or iterating. Apply the same limits
on write. Preserve exact valid UTF-8 where text is specified.

Use [ADR 0016](./0016-application-entity-schemas.md)'s universally unique
identifier (UUIDv4), generated once per namespace. Compare all 16 bytes.
The type is 1 to 64 ASCII bytes matching `[a-z][a-z0-9-]*` in full;
the schema version is `1..=2^64 - 1`. No normalization, optional field
omission by convention or language-specific defaults.

Keep the write order **serialize, compress, encrypt**. The last two
stages here copy bytes unchanged. The decoded entity must fit the raw
budget less the actual envelope and four codec bytes (at most 4,194,298
bytes for a leaf). Split larger structures into bounded objects.

SHA-256 has widely available implementations and halves the digest cost
of SHA-512 on every link and reference. Hex costs more space than base32
but needs only one simple spelling. Fixed field order and no compression
cost flexibility and sometimes space; they avoid library defaults and
compressor settings changing citations. The bounds keep verification
work predictable without choosing how to divide files or directories.

### Which children are required?

In the entity, encode each required child as a
[tagged reference](./0010-read-access-control-key-distribution-and-revocation.md):
`ObjectRef::Public` tag followed by its binary CID, **no key**. Preserve
order and repetitions in the fields. Collect the bare CIDs of all required
references, including nested ones, remove duplicates and sort as above.
That is the entire visible link list. A mere mention carries only a CID
and adds no link. [Hosts](./0003-storage-objects-and-application-entities.md)
work only with bare CIDs, links and opaque bytes. They need no names,
roles, keys or schemas. This separation is not secrecy: anyone with a
public object can read its payload.

### Commits and history

Use separate namespaced schemas for the two roles in
[ADR 0013](./0013-commit-history-edition-chaining-and-mutable-heads.md).
The names here describe roles, not durable assignments.

- **Commit:** public data-root reference, parent count and parents,
  time flag set to absent, `bytes(message)` (0 to 4,096 UTF-8 bytes),
  author tag set to absent. No clock, attribution or signatures.
  Each parent is a `Bare` tag and a commit CID, never a key. Preserve
  writer order. Readers accept 0 to 16 distinct parents, none equal to
  the data root. Single-author saves write zero for the first commit,
  then one for the previous local tip. Do not infer a merge or silently
  discard other parents. **The sole link is the data root.**
- **Optional history index:** entry count, 1 to 1,024 distinct public
  commit references in the writer's order, then a presence flag and,
  if present, a public reference to a previous page distinct from the
  entries. Link exactly the entries and that page. An absent reference
  ends the selected window, not necessarily the history. Neither a
  directory nor a commit links to this separate archive.

Putting parents in commit links would force everyone keeping `C2` to
keep `C1`. Instead protect each saved commit separately. Walk history
locally with a visited set and finite object and byte budgets. Report
an unavailable parent as a gap and a stopped walk as incomplete, never
as a first commit. Neither prevents opening `C2` and `R2`. Local edition
labels and pins are not an archive page or a second history.

## Read each object on its own terms

Follow [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)
in order. Stop at the first failure. These are distinct diagnostic
outcomes, not a requirement for one language's error representation.

1. **Verify.** Frame the expected CID. A digest length of 1 to 255 makes
   even an unfamiliar CID skippable (4 to 258 bytes, or an even number
   of hex digits from 8 to 516). A known algorithm fixes one length.
   Invalid framing is `MalformedEncoding`; `UnsupportedCidVersion` or
   `UnsupportedHashAlgorithm` means unverifiable, not corrupt. Check the
   raw limit (`RawObjectTooLarge`), then hash the **exact received bytes
   before parsing or storing**, never a re-encoding. Discard a mismatch
   (`CidMismatch` from a peer, `CorruptLocalData` on disk). Absent local
   bytes are `UnavailableLocally`.
2. **Check the envelope.** `UnknownEnvelopeVersion` means intact bytes
   but `UnknownChildren`, never a leaf or a complete copy. Reject
   `UnsortedOrDuplicateLinks`, malformed CIDs and exceeded bounds. Do
   not repair. Retain an unfamiliar well-framed child CID in the ordered
   list; skip it during traversal, report an incomplete copy and continue
   with verifiable siblings. **Hosts stop here.** Keep and relay exact
   verified bytes without interpreting the payload, even when public.
3. **Check the codec.** Use this object's declared version and stages.
   Report `UnsupportedCodec` for an unsupported version, serialization
   or transformation before asking for any key. Never sniff the body.
4. **Check access.** Require a public reference and plaintext. Reject
   a supplied or expected key as `ReferenceCodecMismatch`. No decryption
   or fallback to a private reader.
5. **Check the output bound** even with no decompression. Report a
   format limit as `BoundsExceeded` with the field. A tighter local
   limit is `ResourceLimit`, not a format error or a partial success.
6. **Decode and compare.** Reject malformed prefixes or fields. For a
   well-formed but unknown `(namespace_uuid, type, schema_version)`,
   return `UnsupportedSchema` with the CID and full triple without
   interpreting the body. Use one exact built-in decoder, rejecting
   conflicting definitions. Consume all fields and reject a keyed
   child or parent as `KeyInPlaintext`.
   Without fetching children, compare the derived links with the envelope.
   Report `LinkMismatch` with both sorted differences, `required - visible`
   and `visible - required`. Check each referenced object's role when
   opened: a known file where a directory is required is `WrongEntityType`.

After a matching hash, malformed data is a writer error. Unsupported
formats and local limits are not corruption. None of these warrants
penalizing or retrying the serving peer for those bytes.

### Old, mixed and draft inputs

For example, a later directory may reuse an old file alongside a new
file schema. The old reader can open the old file and report precisely
which schema it lacks at the new one. The upgraded reader uses both
decoders. The same rule applies to different hashes, envelopes, codecs,
commit parents and archive pages. Never inherit a decoder from the
root, guess a nearby version or fall back to a legacy layout.

Check registry fields as each layer encounters them, including in
embedded CIDs. Only frozen `0x01..=0x7F` assignments qualify for durable
use. Allow `0x00` only for optional stages set to `none`; otherwise it
and `0xFF` are malformed. Reject `0x80..=0xFE` as `DraftNotAllowed`,
even inside an otherwise durable object. Neither the legacy one-byte
entity tags in serialization `0x81` nor the namespaced draft `0x82`
are aliases for durable schemas. The split does not apply to UUID bytes
or schema integers. Keep existing draft vectors and decoders separate;
never promote draft identifiers.

An incompatible change to layout, bounds, meaning, validation or required
children needs a new version at the affected layer, even for an optional
field. Never reuse a retired identifier or schema triple. Qualify and ship
read support before changing writer defaults. Retain earlier durable
decoders, hash verification and fixtures for offline citations even after
retiring writers. Translate only a checked value in memory. An explicit
migration writes new objects and a new root, leaving old citations intact.

## Qualifying a candidate without reserving identifiers

Apply [ADR 0004's publication gates](./0004-implementation-language-and-stored-formats.md#when-a-specification-is-ready-for-durable-data)
to each version and its dependencies. No durable version exists today.

1. **Specify.** Publish a self-contained, language-neutral candidate
   under `spec/formats/`. Define every octet, tag, flag, order, bound,
   hash span, reference role, validation step and failure priority.
   No Rust source, draft implementation or library defaults required.
2. **Build isolated fixtures.** Use symbolic identifiers in the candidate
   and a versioned, test-only manifest binding them to concrete stand-in
   bytes and test schema identities. Use unused draft-range octets in
   this private table, not entries in any registry. Select the table
   explicitly in offline tests only, never from input. Encode synthetic
   leaves first, compute their CIDs, then build references, sorted links,
   parents and roots. No preview, production reader, account store or
   network path accepts the table. These are not citations.
3. **Lock the examples.** Commit separate candidate
   [vectors](../../spec/vectors/README.md) with logical inputs, raw binary
   and hex, exact binary and text CIDs, fields, links and expected results
   or first error, step and fault attribution. Include leaves, shared
   children, mixed versions, history gaps and pages, minima, maxima and
   one past each bound. Cover overlong and truncated fields, bad UTF-8,
   trailing bytes, unsorted or duplicate links, both link differences,
   unknown and draft identifiers, keyed input and bit flips. Supply
   **matching** CIDs for malformed objects intended to fail after hashing.
4. **Compare independently.** Rust must encode byte for byte, verify,
   decode, re-encode exactly and reject the negative cases. An independent
   reader in a second language under `spec/verifiers/`, written from
   the specification alone without importing or invoking Collective code,
   must recompute CIDs and agree on fields, links and failures across
   the same corpus. Exercise offline reads with old and new decoders and
   a host without schema knowledge. Run both suites on every change.
5. **Review the exact release bytes.** In an isolated review table propose
   fresh, unassigned durable values, not reservations. Rebuild the entire
   corpus from logical inputs, including all dependent CIDs and link
   ordering. Rerun both suites, including rejection of the stand-ins.
   Record reproducible commands, revisions, fixture digests and results.
   Only after human review and a final collision check may one change
   register and freeze the exact specification, mappings and passing
   vectors together. Any changed byte or mapping invalidates the evidence.

**Veto and rollback.** Reviewers must block release for missing evidence,
ambiguity, disagreement, an identifier collision or an unsafe acceptance.
Withdraw the proposed mapping and keep the last approved writer (none
initially). Preserve the failing case, correct the candidate and repeat
all checks. If already frozen, disable new writes and retire the affected
version rather than editing or reusing it. Keep its read contract. A core
freeze alone cannot authorize filesystem writes, durable saves or sharing.

## Two public links, no automatic upgrade

Keep the [current preview](../../crates/collective-cli/docs/external/README.md#join-a-draft-public-snapshot)
explicitly selected, marked `DRAFT PUBLIC`, in memory and on this machine
only. For durable snapshots use a separate, mandatory **link version**
independent of the CID and schema versions. These are shapes, not live
links or assignments. Brackets around fields mean optional.

```text
preview: collective://public/<cid>?draft=1&name=<label>&peer=<socket>
durable: collective://public/<cid>?v=<version>[&name=<label>][&peer=<socket>]
```

Use literal ASCII in that order, at most 256 bytes. Require canonical
CID text for the explicitly selected mode. A link cannot switch modes.
Use a supported positive decimal link version with no leading zeros.
A label is an untrusted local suggestion,
not a path: 1 to 32 ASCII letters, digits, hyphens or underscores,
starting with a letter or digit, excluding device names as in the preview.
The only socket hints are `127.0.0.1:port` and `[::1]:port`, with a
decimal port from 1 to 65535 without leading zeros. No hint means
local-only, never discovery. Only the CID identifies the snapshot.

Validate the whole input and both client and host policy **before lookup,
dial or connection reuse**. Reject missing, unknown, mixed or repeated
versions, cross-mode CIDs, extra fields, credentials, escapes, fragments,
private or living links and Tor-only requirements with zero dials. No
keys, name resolution, redirects, proxies, normalization or fallback.
Stripping `draft=1` cannot make a durable link. Rebuild from reviewed
original files; never translate a preview link, persist a draft cache
or carry over consent.

- **Read locally first.** A durable link must name a verified public
  [directory](./0018-read-only-filesystem.md) of a frozen schema, not a
  commit, history page, file or mutable head. Check the root and its links
  before issuing the link or binding a name. Verify each requested path
  and its data before output. A read neither serves nor donates.
- **Share only by confirmation** under
  [ADR 0019](./0019-cli-sessions-and-hosting-consent.md). Run standalone
  or attach to the explicitly started foreground host. For a saved edition
  verify the whole tree locally, display scope, size, audience and owner
  lifetime, then require consent before listening or emitting a link.
  Serve only that root and its verified tree, never notes, commit objects,
  other editions or later edits. Stop and cancel on withdrawal or owner
  exit. Do not restore permission on restart.
- **Loopback is not authentication.** For any future durable peer access,
  even on this machine, require a separately verified current
  [scoped contact](./0021-scoped-peer-identities.md) matching the hint.
  Apply [ADR 0022](./0022-peer-session-authentication.md): require fresh
  proof from the expected server and any named caller bound to this
  encrypted connection before content requests. An anonymous public
  reader needs explicit authorization, never a downgrade after failed
  proof. Recheck admission, consent, operation and exact resource on
  every request, stream and reuse. Cancel on expiry or revocation.
  Without these checks, refuse peer access; never borrow the preview's
  plaintext connection.

## Existing work

| Area | Existing issues, with no changes to prerequisites |
| --- | --- |
| Public core | [#342](https://github.com/timfpark/collective/issues/342) specifies the CID, envelope and payload, with vectors and a Rust candidate. [#343](https://github.com/timfpark/collective/issues/343) covers commits and history. [#344](https://github.com/timfpark/collective/issues/344) owns independent verification and the reviewed core freeze. |
| Drafts | [#214](https://github.com/timfpark/collective/issues/214) covers namespaced draft migration only, not durable approval. |
| Filesystem | [#218](https://github.com/timfpark/collective/issues/218) decides layout separately. [#350](https://github.com/timfpark/collective/issues/350) specifies it, [#351](https://github.com/timfpark/collective/issues/351) implements it and [#352](https://github.com/timfpark/collective/issues/352) checks interoperability and freezes qualified filesystem versions. |
| Snapshots | [#357](https://github.com/timfpark/collective/issues/357) covers the durable link and reader, [#361](https://github.com/timfpark/collective/issues/361) confirmed saved-edition sharing and [#363](https://github.com/timfpark/collective/issues/363) migration and preview retirement. |
| Local storage | [#334](https://github.com/timfpark/collective/issues/334) covers [crash-safe persistence](./0025-local-storage-and-crash-consistency.md) and [#335](https://github.com/timfpark/collective/issues/335) [mandatory account-store protection](./0026-local-store-protection.md), even for public bytes. Neither changes an object's CID. |
