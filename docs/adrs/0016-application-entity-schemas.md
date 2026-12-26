---
title: Application entity types, versions, and reader compatibility
description: How readers reopen cited editions and read mixed schemas without requiring storage hosts to understand them.
author: Collective contributors
ms.date: 2026-12-26
ms.topic: reference
keywords:
  - adr
  - entities
  - schema-evolution
  - compatibility
estimated_reading_time: 6
subsystems:
  - Filesystem
  - Versioning
---

## Decision summary

**Read each object using its own `(entity_type, schema_version)`.** An
entity is the application's data in that object. Its schema defines the
fields, their meaning, and which children the entity requires. Allocate
types across Collective, but version each type independently. Put both
tags inside the serialized entity, never in the content identifier (CID),
object envelope, visible links, or payload codec header.

Readers select an exact decoder built into the application, check the
required children against the visible links, and keep old decoders for
cited editions. Report an unfamiliar pair as **unsupported schema**,
not damaged bytes or an empty list of children. A storage volunteer can
still keep and relay the exact objects without installing the application.

**Scope.** This specifies the application part of
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)'s last
decoding step for immutable editions. It does not define a filesystem
model, change existing formats or assign durable identifiers. Local
working drafts and host records are outside this contract.

Status: Accepted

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

The child does not inherit a version from its parent or edition. Its
schema is independent of the application release, CID version, hash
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

## Allocating the two tags

The serialization must let a reader recover both tags before interpreting
the type-specific fields. In the current drafts these are the first two
bytes of the serialized entity, in order, **before** compression and
encryption on write. They are not a second, unencrypted header.

Treat the assignment tables under [spec/formats](../../spec/formats/README.md)
as one allocation record for stored entities, not a service readers query.

1. For a new kind of entity, record one unused `entity_type` across all
   applications, built-in entities and experiments. A collection, crate or
   serialization cannot give an occupied type another meaning.
2. For the same kind, allocate an unused `schema_version` **within that
   type**. A durable pair is immutable. Changing field layout, meaning,
   validation rules, or which references are required needs a new version,
   even for an added optional field. A refactor that preserves the
   contract does not.
3. Record the name, tags, status and defining specification together in
   the format review. Check for collisions against the merged assignments
   before accepting a proposal. If two proposals conflict, renumber the
   unmerged one. Never recycle retired tags or alias one pair to another.

Apply the [identifier split](../../spec/formats/draft-object-v0.md#2-identifier-namespaces-and-draft-registry)
to **both** tags. `0x00` and `0xFF` are reserved. `0x80..=0xFE` is for
unstable experiments. Durable readers reject a draft in either position.
Only `0x01..=0x7F` is available for frozen durable assignments after the
publication checks below. Never promote a draft ID in place.

These draft type slots are already taken:

| Type | Existing use |
| --- | --- |
| `0x81` | [`AccessEnvelope`](../../spec/formats/draft-object-v0.md) |
| `0x82`, `0x83`, `0x84` | [`Page`, `Book`, `Collection`](../../crates/collective-sim-cli/src/fixture.rs), respectively |
| `0x85` | [Generic `DagNode`](../../crates/collective-host/src/dag.rs) |
| `0x86` | [Retired host commit](../../spec/formats/draft-commit-v0.md#2-draft-identifier-registry), not an alias for `0x87` |
| `0x87`, `0x88` | [`Commit`, `HistoryIndex`](../../spec/formats/draft-commit-v0.md), respectively |
| `0x89` | [`PolicyRecord`](../../spec/formats/draft-collection-v0.md), whose version field is `policy_version` |

`Page` and `Book` can both use version `0x81` because their types differ.
Hash algorithms and detached protocol record kinds have separate tables;
their numbers do not reserve entity types.

## Reading and checking one object

Use the [six checks in order](./0009-self-describing-cids-and-composable-codecs.md#4-distinguishing-unsupported-codecs-corruption-and-missing-permission).
Do not inspect a type tag to decide whether to verify the bytes.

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
6. Read the pair using the declared serialization. Reject truncated or
   reserved tags and enforce draft policy. For a well-formed pair with an
   unknown type or version, report **unsupported schema** with the CID and
   both tags. Stop that path: the envelope is valid but the reader cannot
   check the entity's required links. Never try the nearest version.
   For a supported pair, enforce that schema's bounds, canonical fields,
   and exact end of input. A malformed body is a writer error, not a reason
   to try another decoder. Check required links before converting to the
   application's current view.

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

**Why explicit selection?** A runtime registry could add decoders without
a reader release, but would need rules for missing plugins, conflicting
registrations, and which code to trust. A fixed match on the pair works
offline and makes the supported versions clear for each reader build.
The cost is a reader release for new support, space and tests for old
decoders, and coordination over a finite ID range.

One version per edition would simplify dispatch but force unchanged
children to migrate too. Silently skipping new fields could hide required
references. Neither is an acceptable substitute for an exact match.

## Compatibility checks before durable use

For each pair, publish a language-neutral byte specification and
[test vectors](../../spec/vectors/README.md): logical fields, exact entity
and stored bytes, CIDs, required references, visible links and expected
results or failure step. Include minimal and maximum values, public and
encrypted cases with fixed test inputs, repeated references, truncation,
non-canonical fields, trailing bytes, exceeded bounds and both link
differences. Use CID-valid objects for failures after hashing.

Run old and new readers against the same cited and mixed trees above.
Check exact bytes and CIDs after offline reads, unknown types and versions,
draft rejection, missing keys, damaged bytes and absent children separately.
Round-trip canonical vectors with the matching encoder and show that a host
without either decoder can retain and relay the same bytes. Require passing
Rust tests and an independent verifier written from the specification alone
in another language before freezing a durable pair
([ADR 0004](./0004-implementation-language-and-stored-formats.md)).
