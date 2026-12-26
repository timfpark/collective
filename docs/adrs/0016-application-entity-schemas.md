---
title: Namespaced entity types, versions, and reader compatibility
description: How applications define schemas independently and readers reopen cited editions without requiring storage hosts to understand them.
author: Collective contributors
ms.date: 2026-12-26
ms.topic: reference
keywords:
  - adr
  - entities
  - namespaces
  - schema-evolution
  - compatibility
estimated_reading_time: 8
subsystems:
  - Filesystem
  - Versioning
---

## Decision summary

**Read each object using its own `(namespace_uuid, entity_type, schema_version)`.**
An entity is the application's data in that object. Its schema defines the
fields, their meaning, and which children it requires. Anyone can create a
namespace, name types within it and version each type independently, without
registering with Collective. Collective's own entities follow the same rule.

Only the namespace's 16-byte universally unique identifier (UUID) travels
with the type name and version, not the namespace's human-readable name.
All three fields belong inside the serialized entity, never in the content
identifier (CID), object envelope, visible links or payload codec header.

Readers select an exact decoder built into the application, check the
required children against the visible links, and keep old decoders for
cited editions. Report an unfamiliar combination as **unsupported schema**,
not damaged bytes or an empty list of children. A storage volunteer can
still keep and relay the exact objects without installing the application.

**Scope.** This specifies the application part of
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)'s last
decoding step for immutable editions. It defines the namespace-qualified
type in [ADR 0003](./0003-storage-objects-and-application-entities.md),
not a filesystem model. It assigns no durable identifiers and changes no
existing draft bytes. Local working drafts, host records and detached
protocol messages are outside this contract.

Status: Accepted; amends [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)
and [ADR 0013](./0013-commit-history-edition-chaining-and-mutable-heads.md)

## Naming a type without a registry

A contacts application and a networking tool can both define `address`
version 1. With different namespace UUIDs `A` and `B`, `(A, address, 1)`
means a postal address and `(B, address, 1)` a network address. A reader
that knows only `A` must not interpret `B` as a postal address. Another
application can deliberately adopt `A` and its contract to exchange contacts,
or choose a fresh UUID to evolve its own incompatible fork.

Generate a random UUIDv4 **once per namespace**, not per installation,
release or object. Publish it with the schemas. Keep a display name such as
`Example Contacts` in the specification or application metadata. Names can
coincide or change without affecting stored bytes, CIDs or decoder selection.
No domain ownership, network lookup or namespace object is needed. A UUID
avoids accidental collisions in practice; it does not authenticate a writer.
Reject conflicting decoder definitions for the same triple.

### What goes in each object

Before compression and encryption, serialize the following in order:

```text
namespace_uuid[16] || uvarint(type_len) || entity_type[type_len]
                   || uvarint(schema_version) || entity_fields
```

- `namespace_uuid` is the binary UUID in network byte order, not UUID text.
- `entity_type` is a local name of 1 to 64 ASCII bytes matching
  `[a-z][a-z0-9-]*`, for example `address` or `book-chapter`. Compare the
  exact bytes. Reject invalid names rather than folding case or normalizing.
- `schema_version` is a positive integer scoped to `(namespace_uuid, entity_type)`.
  Both the byte length and version use
  [minimal unsigned LEB128 (`uvarint`)](../../spec/formats/draft-object-v0.md#3-primitive-canonical-encodings)
  up to `2^64 - 1`. Check lengths against the bound and remaining bytes
  before allocating.

The namespace's maintainers choose unused names and versions. Never reuse a
retired name for a different kind of entity or change a published triple's
meaning. Changing field layout, meaning, validation rules or required
references needs a new version, even for an added optional field. A
refactor that preserves the contract does not.

## Reopening a citation

A researcher cites a directory by its CID `D1`, which identifies its exact
stored bytes. Later the library adds a language field to its file schema.
In this example, a directory can refer to files of either version. Both
readers understand Directory v1 and have the bytes, keys and codecs
(the rules for unpacking the payload).

| Object opened | Reader with File v1 | Reader with File v1 and v2 |
| --- | --- | --- |
| Cited `D1` (Directory v1): scan `S` and notes `N1`, both File v1 | Opens both | Uses the v1 decoder for both |
| Later `D2` (Directory v1): same `S`, new `N2` (File v2) | Opens `S`; reports unsupported File v2 at `N2` | Uses v1 for `S` and v2 for `N2` |
| An Exhibit v1 root, a type neither knows | Reports unsupported type at the root | Same; neither guesses names or child roles from links |

The child inherits neither a namespace nor a version from its parent or
edition. Its schema is independent of the application release, CID version, hash
algorithm, envelope version, and payload codec version or stages.
Changing compression alone does not change the schema, and File v2
needs no new codec.

Ship the new decoder before making a new version the writer default.
Retain decode support for earlier durable schemas and their codecs even
when their encoders retire. A reader can translate a checked v1 value to
its current in-memory view. It must not rewrite `N1` on open or compute
its CID from that view. Only an explicit edit or migration writes `N2`
and the changed path to a new root `D2`, reusing `S` and leaving `D1`
verifiable offline ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)).
An editor that cannot interpret a child may preserve its reference
unchanged where allowed, but must refuse edits that require decoding it.

## Distinguishing drafts from durable data

The declared **serialization format** selects the layout. Use a new
serialization for namespaced entities, shared across applications. Adding
a namespace, type or schema version does not require a new codec ID.
Never guess the layout from the first byte of a UUID or retry a failed
decode as another format.

Keep the [identifier split](../../spec/formats/draft-object-v0.md#2-identifier-namespaces-and-draft-registry)
on serialization IDs: `0x80..=0xFE` for drafts, `0x01..=0x7F` for durable
formats, `0x00` and `0xFF` reserved. Draft schemas must use a draft format.
Durable readers reject draft IDs; never promote one in place. Only write
durable schemas after the publication checks below. The split does **not**
apply to UUID bytes, names or version integers: version 128 encodes as
`80 01` and does not imply a draft.

The existing simulation formats still start each entity with a one-byte
type and a one-byte version. Their draft assignments remain reserved for
those formats, not aliases for namespaced types:

| Type | Existing use |
| --- | --- |
| `0x81` | [`AccessEnvelope`](../../spec/formats/draft-object-v0.md) |
| `0x82`, `0x83`, `0x84` | [`Page`, `Book`, `Collection`](../../crates/collective-sim-cli/src/fixture.rs), respectively |
| `0x85` | [Generic `DagNode`](../../crates/collective-host/src/dag.rs) |
| `0x86` | [Retired host commit](../../spec/formats/draft-commit-v0.md#2-draft-identifier-registry), not an alias for `0x87` |
| `0x87`, `0x88` | [`Commit`, `HistoryIndex`](../../spec/formats/draft-commit-v0.md), respectively |
| `0x89` | [`PolicyRecord`](../../spec/formats/draft-collection-v0.md), whose version field is `policy_version` |

## Reading and checking one object

Use the [six checks in order](./0009-self-describing-cids-and-composable-codecs.md#4-distinguishing-unsupported-codecs-corruption-and-missing-permission).
Do not inspect the entity to decide whether to verify the bytes.

1. An unsupported CID version or hash algorithm means unverifiable bytes.
   Otherwise, enforce the size limit and hash the exact received bytes
   **before parsing**. Discard damaged or substituted bytes on mismatch.
2. Validate the envelope and its bounded, strictly ordered, duplicate-free
   list of child CIDs. Reject malformed lists rather than repairing them.
   An unknown envelope means unknown children. **Hosts stop here**: they
   store and relay exact verified bytes and follow known links without
   interpreting even a plaintext payload.
3. Check the payload codec header. An unsupported codec stops the read
   before asking for a key.
4. For an encrypted object, require a key (`MissingPermission` if absent),
   then authenticate and decrypt. A failed authentication check means a
   wrong key or faulty encrypted payload. Reject a keyed reference to
   plaintext rather than silently downgrading.
5. Decompress within the specified output bound.
6. Parse the schema identity using the declared serialization. Reject a
   malformed or truncated prefix. For a well-formed but unknown namespace,
   type or version, report **unsupported schema** with the CID, UUID, type
   and version. Stop that path: the envelope is valid but the reader cannot
   check the entity's required links. Never match on the name alone or try
   the nearest version. For an exact match, enforce the schema's bounds,
   canonical fields and exact end of input. A malformed body is a writer
   error. Check required links before converting to the current view.

These are application diagnostics. The draft library fixture currently
rejects unexpected tags as `MalformedEncoding`; this decision does not
change its error types. No failure after a successful CID check warrants
penalizing the peer that supplied those bytes.

### Which children count?

Each schema must identify every required child field, including repeated
and nested references. Use [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
`ObjectRef::Public` for a plaintext child or `ObjectRef::Keyed` for an
encrypted child. Keep keyed references inside encrypted payloads. A mere
mention carries a bare CID, grants no key and contributes no link.

On write, take the bare CID of each required reference, remove duplicates
and sort by **unsigned lexicographic order of the complete canonical
binary CID**. That is the entire visible `links` list. A leaf has none.
Names, roles, ordering, multiplicity and keys stay in the payload.

On read, derive the same list from the decoded fields, without fetching
children. Compare it exactly with the envelope. Report `LinkMismatch`
with both sorted differences: `missing = required - visible` and
`extra = visible - required`. A mismatch is a writer error even if all
the children are on disk. Never accept it as valid or patch the copy;
correction requires a new object. Independently verified siblings may open
([ADR 0003](./0003-storage-objects-and-application-entities.md)).

For example, a **book** uses pages `Q`, `P`, `Q` in reading order and
mentions an atlas `A`. Given `A < P < Q` in CID order, its links must be
`[P, Q]`. With `[A, P]`, report `missing = [Q]` and `extra = [A]`. With
`[P, Q]` but no local copy of `Q`, the link check **passes**. Opening
that page reports `UnavailableLocally`, not a schema error.

## Decoder ownership and alternatives

Put reusable application contracts in a separate `contract` crate **above**
[`collective-object`](../../crates/collective-object/README.md), as in
[ADR 0007](./0007-workspace-layout-and-dependency-rules.md). The application
owns the explicit selection of decoders, canonical field encoders, required
reference enumeration and conversions. It can use the object layer's
[`canonical_links_from_refs` and `verify_required_refs`](../../crates/collective-object/docs/external/README.md)
without that layer depending on application types. Keep schemas out of
`collective-host`, `collective-storage` and `collective-transport`. Their
storage and relay interfaces need only bare CIDs, links and opaque bytes.

**Why UUIDs and strings?** A global one-byte type registry offers only
127 durable slots and makes unrelated publishers wait for approval. One-byte
tags per namespace merely move that ceiling. Domain names can expire or
change hands. We accept more bytes per object (`address` v1 takes 25 bytes
before its fields, versus two draft bytes) for independent, readable type
names. This adds nothing to CIDs or visible links.

**Why explicit selection?** A runtime registry could add decoders without
a reader release, but would need rules for missing plugins, conflicting
registrations, and which code to trust. A fixed match on the triple works
offline and makes the supported versions clear for each reader build.
The cost is a reader release for new support and space and tests for old
decoders.

One version per edition would simplify dispatch but force unchanged
children to migrate too. Silently skipping new fields could hide required
references. Neither is an acceptable substitute for an exact match.

## Compatibility checks before durable use

For each triple, publish a language-neutral byte specification and
[test vectors](../../spec/vectors/README.md): logical fields, exact entity
and stored bytes, CIDs, required references, visible links and expected
results or failure step. Namespace maintainers can publish and run these
checks in their own repository without Collective approval.

Test both `address` schemas above, including a reader that knows only one.
Renaming the namespace must leave bytes and CIDs identical for fixed inputs.
Cover truncated UUIDs, 1- and 64-byte names, invalid characters and lengths,
versions 1, 127, 128 and `2^64 - 1`, and rejection of zero, overflow and
overlong integers. Include public and
encrypted cases with fixed test inputs, repeated references, truncation,
non-canonical fields, trailing bytes, exceeded bounds and both link
differences. Use CID-valid objects for failures after hashing.

Run old and new readers against the same cited and mixed trees above.
Check exact bytes and CIDs after offline reads, unknown types and versions,
draft rejection, missing keys, damaged bytes and absent children separately.
Round-trip canonical vectors with the matching encoder and show that a host
without either decoder can retain and relay the same bytes. Require passing
conformance tests against the Rust implementation and an independent verifier
written from the specification alone in another language before freezing
a durable schema
([ADR 0004](./0004-implementation-language-and-stored-formats.md)).

## Implementation follow-up

Specify and test the new serialization separately from the existing
[draft formats](../../spec/formats/README.md). Replace one-byte assumptions
in the following writers and readers when adding support:

- `collective-object`: [access envelopes](../../crates/collective-object/src/wire.rs),
  [commits, author signing transcripts and history indexes](../../crates/collective-object/src/commit/wire.rs),
  [policy records and format pins](../../crates/collective-object/src/collection/wire.rs),
  and [policy verification](../../crates/collective-object/src/collection/verify.rs).
- `collective-host`: [DAG nodes](../../crates/collective-host/src/dag.rs)
  and the [first-byte check for access envelopes](../../crates/collective-host/src/collection/conflict/inputs.rs).
- `collective-sim-cli`: [library fixture encoding and dispatch](../../crates/collective-sim-cli/src/fixture.rs).

Add separate vectors and conformance tests for the new bytes, CIDs and
signing transcripts. Keep the old draft vectors intact. Changing the
prefix changes an object's CID; it is not an in-place upgrade.
