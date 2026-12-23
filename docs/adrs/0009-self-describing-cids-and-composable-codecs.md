---
title: Self-describing content identifiers and composable codecs
description: How readers select decoding rules years later without contacting the original host, while hosts verify and traverse objects they cannot decode.
author: Collective contributors
ms.date: 2026-12-22
ms.topic: reference
keywords:
  - adr
  - storage
  - cid
  - codec
  - serialization
  - compression
  - encryption
estimated_reading_time: 15
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - Networking
---

## Decision summary

Keep **verification identity** in the content identifier (CID) and **decoding
rules** inside the stored object, splitting responsibility across four layers
that preserve [ADR 0003](./0003-storage-objects-and-application-entities.md)'s
host-versus-reader boundary:

1. **Self-describing CIDs identify raw bytes and their hash algorithm, not
   payload codecs.** Every CID consists of a **CID version**, a **hash
   algorithm identifier** (fixing both the hash function and expected digest
   length), and the **cryptographic digest** computed over all raw stored bytes
   of the object. Put the hash algorithm in the CID so untrusted bytes cannot
   claim a weaker or alternate hash before verification, and so one edition can
   reference older and newer hashes together. Omit payload codec metadata from
   CIDs so references stay compact, visible links reveal nothing about child
   compression or encryption, and two codec labels can never share a CID for
   the same stored bytes.
2. **Self-describing stored objects separate a host-readable envelope from an
   opaque payload section prefixed by its codec.** Matching
   [ADR 0003](./0003-storage-objects-and-application-entities.md), every stored
   object's raw bytes contain two parts covered by its CID hash:
   - **Visible envelope (host-readable, rarely changing):** an **envelope
     version** followed by the sorted, duplicate-free list of required child
     CIDs (**links**). Hosts verify the CID hash over raw bytes and parse only
     the envelope version and links. An unfamiliar envelope version means
     intact bytes with unknown children, never empty links.
   - **Opaque payload section (host-ignored, reader-interpreted):** an
     unencrypted, canonically encoded **payload codec descriptor** followed by
     the encoded payload bytes. Hosts never inspect or validate the payload
     codec descriptor, so new serialization, compression, or encryption codecs
     require no host software updates.
3. **Compose payload codecs from three fixed-order, individually identified
   reader stages — never writer-only settings, schemas, or credentials.** A
   **codec** is the set of rules for turning an application entity into stored
   payload bytes and back. Every payload codec descriptor names three slots in
   one fixed canonical write order:
   - **Serialization** (required): one registered canonical wire format
     ([ADR 0004](./0004-implementation-language-and-stored-formats.md))
     encoding the entity together with its entity type and schema version.
   - **Compression** (optional: `none` or one registered lossless,
     self-describing compression algorithm).
   - **Encryption** (optional: `none` or one registered **authenticated
     encryption with associated data (AEAD)** scheme — encryption that both
     hides plaintext and detects tampering or a wrong key).

   Readers run the declared stages in exact reverse (**decrypt -> decompress ->
   deserialize**). Assign one canonical identifier per stage algorithm (no
   legacy aliases, no arbitrary stage reordering, no nested compression or
   encryption, and no unauthenticated encryption). Keep **writer-only choices**
   (key generation or derivation policy, compression level, encoder heuristics,
   and current writer defaults), **application entity types and schema
   versions** (carried inside the decoded entity per
   [ADR 0003](./0003-storage-objects-and-application-entities.md)), and
   **access credentials** (decryption keys supplied outside the CID and visible
   envelope) strictly separate from the codec descriptor.
4. **Enforce an ordered verification and decoding pipeline that stays
   deterministic and unambiguous.** Every host and reader verifies the CID hash
   over the **exact raw bytes received** first (never by re-serializing decoded
   data, per [ADR 0004](./0004-implementation-language-and-stored-formats.md)),
   then parses the envelope, then (readers only) validates payload codec stage
   support, checks key availability and runs AEAD decryption (binding the
   canonical unencrypted envelope and codec header as associated data),
   decompresses under a strict maximum-output byte cap, deserializes the
   entity, and cross-checks required child references against the envelope's
   links. Pure CID verification, envelope parsing, and codec decoding stay free
   of wall-clock time, ambient OS randomness, and I/O so they fit the
   `#![no_std]` format layer
   ([ADR 0007](./0007-workspace-layout-and-dependency-rules.md)); any writer
   randomness (such as random keys or nonces) is injected from outside.

**Scope and exceptions.** This governs all CIDs, object envelopes, and payload
codecs stored inside immutable editions across Collective's storage,
filesystem, versioning, and networking subsystems. Working drafts and local
host records outside immutable editions are excluded. Exact numeric
assignments, byte-level wire layouts, specific hash, serialization,
compression, and AEAD algorithms, key distribution and revocation, and
application schema migration are separate decisions. Draft stage identifiers
may be used during in-memory simulation milestones; durable identifiers freeze
only after passing
[ADR 0004](./0004-implementation-language-and-stored-formats.md)'s
specification, test-vector, and independent-implementation gates. No runtime
implementation is added by this record.

Status: Accepted

## The long-lived mixed-format problem

[ADR 0002](./0002-immutable-content-addressed-merkle-dags.md) identifies every
stored object by a cryptographic hash of its stored bytes, and
[ADR 0001](./0001-decentralized-local-first-storage.md) requires authorized
readers to open and verify retained editions offline years after the original
host has disappeared.

Now suppose a library in the [library collection](../../README.md#vision)
switches its default compression algorithm from `comp-1` to `comp-2` before a
volunteer corrects page 7 of the town history:

- The cited edition `R1` reaches book `B1`, which links to page 7 (`P1`:
  `"1890"`) and page 8 (`Q`), all written with `comp-1`.
- The volunteer edits page 7 offline to `"1891"`, writing `P2` with `comp-2`,
  and creates a corrected book `B2` (also with `comp-2`) that links to `P2`
  and reuses the existing page 8 (`Q`, still encoded with `comp-1`).
- The new collection root `R2` links to `B2` and reuses the existing atlas `A`
  (still encoded with `comp-1`).

One book (`B2`) now spans two compression formats (`comp-2` for `P2`, `comp-1`
for `Q`), while a researcher citing `R1` still needs `B1` and `P1` offline.
Meanwhile, an older branch host that has not been upgraded to understand
`comp-2` still needs to verify, replicate, and serve `R2`, `B2`, `P2`, and `Q`
without read keys
([ADR 0003](./0003-storage-objects-and-application-entities.md)).

Decoding therefore cannot depend on a host's current defaults, on contacting
the publisher, or on rewriting existing objects when formats evolve.

## Where codec identity lives

We compared three primary places to record an object's decoding rules, plus a
hybrid split:

| Criterion | Dataset-wide format | Full codec ID in the CID | Envelope ID in CID + payload codec in object | Hash algorithm in CID + two-part object header (chosen) |
| --- | --- | --- | --- | --- |
| Mixed formats in one book (`B2` -> `P2`, `Q`) | Fails without rewriting unchanged objects or external sidecars | Supported per object | Supported per object | Supported per object |
| Independent offline readers years later | Fails if collection config is lost | Supported from CID + bytes | Supported from CID + bytes | Supported from CID + bytes |
| Metadata cost per reference (stored twice per edge per [ADR 0003](./0003-storage-objects-and-application-entities.md)) | Minimal CID | Extra codec bytes on every link, payload reference, citation, and index | Small envelope tag on every reference | Minimal CID; payload codec paid once per stored object |
| Two codec labels describing the same stored bytes | N/A | Vulnerable unless codec ID is also hashed; creates aliasing and re-labeling hazards | Still vulnerable at the envelope layer unless envelope ID is hashed | Impossible by construction — every format byte is inside the hashed bytes |
| Older hosts verifying and traversing links for new payload codecs | N/A | Fails unless hosts parse codec IDs to separate envelope from payload | Works (envelope ID unchanged) | Works (`envelope_version` unchanged; hosts never inspect payload codec) |
| Composable payload stages without rigid bitfields or registry explosion | Hard | Hard (either opaque combo IDs or cramped bitfields on every CID) | Clean (canonical stage header paid once per object) | Clean (canonical stage header paid once per object) |
| Visible link metadata exposure | Dataset-wide | Leaks every child's compression and encryption inside parent links | Leaks envelope version only | Leaks nothing about child codecs inside parent links |
| Detecting unsupported codec before fetching object bytes | Only if dataset format is known | Yes | Envelope only, not payload codec | No — detected after fetching and hash-verifying the object |

### Why dataset-wide formats fail

Fixing one codec for an entire dataset breaks incremental evolution. Adopting
`comp-2` for page 7 would force rewriting every unchanged page and atlas across
a 50 TB archive, destroying cross-edition reuse and preventing an isolated
branch from staging edits offline when it holds only a shard. Putting format
metadata only on the collection root `R1` also prevents a reader handed a
standalone book `B1` or shard from decoding it without fetching the root.

### Why we did not put the payload codec in the CID

Embedding a codec identifier inside every CID works well for systems that store
headerless raw binary blobs, where no wrapper bytes exist to hold format
metadata. Collective does not store headerless blobs:
[ADR 0003](./0003-storage-objects-and-application-entities.md) already requires
every stored object to carry visible links (even an explicit declaration of
zero links) alongside an opaque payload. Because every object already has an
envelope, putting payload codec metadata inside the CID creates four avoidable
problems:

1. **Unauthenticated codec labels and aliasing.** If a CID is
   `(codec_id, hash(raw_bytes))` and `codec_id` is not part of the hashed
   bytes, two distinct CIDs `(codec_A, H(X))` and `(codec_B, H(X))` match the
   exact same raw bytes `X`. A host checking `H(X)` cannot tell whether
   `codec_id` is truthful, legacy aliases fragment deduplication unless every
   host carries an alias table, and a hostile peer can re-label an intact
   object's CID with a wrong codec. Hashing `codec_id` into the digest fixes
   aliasing, but still leaves raw stored bytes non-self-describing and still
   pays every cost below.
2. **Host coupling to payload evolution.** Packing envelope and payload choices
   into one opaque CID codec ID prevents an older host from telling a new
   payload compression algorithm (whose links it *can* still traverse) apart
   from a new link format (whose links it *cannot* traverse). Packing them into
   fixed bitfields freezes the number, width, and order of stages forever.
3. **Per-reference metadata tax.** Under
   [ADR 0003](./0003-storage-objects-and-application-entities.md), every
   parent-child edge stores the child's CID twice — once in visible links and
   once in the payload — and CIDs also populate shard indexes and citations.
   Placing composable stage metadata in the CID taxes every reference instead
   of paying a few header bytes once per stored object.
4. **Extra metadata visible in links.** Putting the payload codec in the CID
   reveals every child's compression and encryption choices inside its parent's
   visible links before anyone even fetches the child, working against
   [ADR 0003](./0003-storage-objects-and-application-entities.md)'s rule that
   links carry child identifiers and nothing else.

### Why hash algorithms stay in the CID while headers live in the object

The **hash algorithm** cannot move inside the stored object. If a CID were a
bare digest and the stored bytes declared which hash algorithm to run, an
untrusted peer could serve crafted bytes declaring a weaker or colliding hash
algorithm before verification even began, and hosts would have to parse
untrusted bytes before checking integrity. Keeping `(cid_version, hash_alg,
digest)` in the CID guarantees that integrity verification happens first using
only trusted reference data, while still letting a newer edition using `H2`
link directly to older objects identified with `H1`.

Conversely, placing `envelope_version` and `payload_codec` inside the hashed
object bytes binds them cryptographically to the CID at zero extra verification
cost. Because `envelope_version`, `links`, and `payload_codec` form one
contiguous canonical unencrypted prefix right before `payload_bytes`, hosts
stop after parsing `envelope_version` and `links` (treating everything after
them as opaque bytes), while readers pass that exact prefix slice directly as
AEAD associated data with no re-encoding:

```text
CID (in citations, links, and requests)
  ├── cid_version
  ├── hash_algorithm
  └── digest = hash_algorithm(raw_object_bytes)

raw_object_bytes (verified first against CID)
  ├── Visible envelope (read by hosts and readers; rarely changes)
  │     ├── envelope_version
  │     └── links: sorted, unique child CIDs (or empty)
  └── Opaque payload section (ignored by hosts; read by readers)
        ├── payload_codec: (serialization, compression, encryption)
        └── payload_bytes: encoded application entity
              └── [after decrypt -> decompress -> deserialize]
                  entity_type + schema_version + entity_fields
```

**Trade-off accepted:** A reader cannot tell from a CID alone whether it
supports an object's payload codec before fetching the object. In practice this
is a modest cost: hosts must fetch and verify the object regardless of payload
codec ([ADR 0003](./0003-storage-objects-and-application-entities.md)), objects
are bounded chunks rather than monolithic archives, and even an older reader
must fetch and hash the bytes to report
[ADR 0003](./0003-storage-objects-and-application-entities.md)'s distinction
between intact bytes in an unsupported format and missing or damaged data.

## Composable stages: reader-visible versus writer-only

A codec pipeline connects four concerns: **serialization**, **compression**,
**key generation**, and **encryption**. Only reversible byte transformations
belong in the stored codec descriptor.

| Concern | In stored `payload_codec`? | Reader needs it? | Notes |
| --- | --- | --- | --- |
| **Serialization** (e.g., canonical wire format) | Yes (required) | Yes | Must define one canonical byte encoding per logical value ([ADR 0004](./0004-implementation-language-and-stored-formats.md)). |
| **Compression algorithm** (e.g., `none`, lossless codec) | Yes (optional) | Yes | Must be lossless and self-describing on decode; decoder enforces an output byte cap. |
| **Encryption scheme** (e.g., `none`, AEAD cipher) | Yes (optional) | Yes | Must be authenticated (AEAD) and bind the canonical unencrypted envelope and codec header as associated data. |
| **Key generation / derivation policy** (random, convergent, hierarchical, epoch-rotated) | **No** | **No** | Write-side only. Readers receive decryption keys through access credentials, never by running key generation in reverse. |
| **Compression level & encoder settings** (e.g., fast vs. archival effort, library version) | **No** | **No** | Write-side only. Any conforming decoder reads frames written at any compression level. |
| **Writer defaults & adaptive selection** (e.g., skipping compression on JPEG scans) | **No** | **No** | Write-side only. Each object carries its own codec; changing writer defaults never affects reading older objects. |
| **Entity type & schema version** (e.g., `book` v1 vs. v2) | **No** | Yes (after codec) | Lives inside the serialized entity ([ADR 0003](./0003-storage-objects-and-application-entities.md)), independent of codec selection. |
| **Access credentials** (decryption keys, wrapped keys, or capability data) | **No** | Yes (if encrypted) | Never stored in CIDs or visible envelopes; supplied to the decryption stage by the access-control layer. |

### Separating key generation from reversible codecs

Treating key generation as a bidirectional codec stage creates a broken
abstraction because decryption never runs key generation in reverse. Whether a
writer generates a fresh random key per object, derives a key deterministically
from content and a shared secret for intra-community deduplication, or derives
a scoped subtree key, the reader performs the exact same decryption step with
whatever key its access-control layer provides. Keeping key supply outside the
codec descriptor also ensures this record coordinates cleanly with future key
distribution and revocation decisions without locking Collective into one
key-management model.

### Stage order and valid combinations

The pipeline order is fixed by the envelope specification and never varies per
object:

- **Write:** `serialize -> compress (optional) -> encrypt (optional)`
- **Read:** `decrypt (optional) -> decompress (optional) -> deserialize`

Fixing this order avoids invalid or hazardous pipelines:

- **Serialize before byte transforms:** Compression and encryption operate on
  canonical serialized bytes.
- **Compress before encrypt, never after:** Ciphertext is indistinguishable
  from random noise and does not compress; attempting compression after
  encryption wastes work and enlarges output.
- **No chained compression or chained encryption:** Allowing arbitrary filter
  lists invites nested decompression bombs, redundant equivalent pipelines, and
  unnecessary complexity in independent implementations
  ([ADR 0004](./0004-implementation-language-and-stored-formats.md)).
- **Authenticated encryption only:** Unauthenticated encryption modes let a
  wrong key decrypt into arbitrary garbage that looks like malformed compressed
  or serialized data. Requiring AEAD ensures that once the CID hash confirms
  the stored bytes are intact, a decryption authentication failure cleanly
  signals a key mismatch rather than network corruption. Binding the canonical
  unencrypted header (`envelope_version`, `links`, `payload_codec`) as
  **associated data** also prevents anyone without the key from transplanting
  an authentic ciphertext into a new object with altered links or a different
  codec label.
- **Writer-side validation:** Writers must reject invalid local configurations
  such as supplying key generation with `encryption = none`, or requesting a
  deterministic nonce with a cipher not designed to tolerate nonce reuse.

**Security trade-off (compression before encryption):** Compressing plaintext
before encrypting it makes ciphertext length depend on how well the plaintext
compresses. If an attacker can inject chosen text into an encrypted object and
observe its size, compressed length can leak information about secrets in that
same object. Because `compression` is an optional individual stage, writers
handling sensitive objects exposed to that threat can select
`compression = none` (or pad the entity) per object without defining a new
pipeline or changing readers.

### Complete pipeline IDs versus individual stage IDs

We compared identifying a **complete pipeline** with a single assigned integer
against identifying **individual stages** (`serialization`, `compression`,
`encryption`):

- **Complete pipeline IDs** use one compact tag and make it easy to allowlist
  only vetted combinations, but they suffer from combinatorial explosion: every
  new compressor or cipher multiplies the number of registered pipeline IDs
  across existing serializers and ciphers. Worse, an unfamiliar pipeline ID is
  opaque — an older reader cannot tell whether it lacks a compressor, lacks a
  cipher, or even whether the object is encrypted.
- **Individual stage IDs in three fixed slots** (chosen) scale linearly: adding
  one compression algorithm adds one compression ID that composes cleanly with
  any registered canonical serializer and any registered AEAD scheme (or
  `none`). Writers can switch compression off on incompressible pages while
  keeping the same serializer and cipher with zero extra registrations. Readers
  can report the exact unsupported stage before asking for a key. Because the
  three slots are fixed and role-typed (a compression ID can never appear in
  the encryption slot), composition stays strictly bounded rather than allowing
  arbitrary filter chains.

If Collective ever needs a fourth transformation slot (for example, structured
padding or forward error correction), it can introduce a new `envelope_version`
explicitly rather than overloading the three existing slots.

## Identity, re-encoding, and duplicate codec labels

Because a CID hashes the object's **stored bytes**
([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)), re-encoding
identical logical text changes its CID whenever any stored byte changes:

| Change when re-encoding page 7 (`"1890"`) | Stored bytes change? | CID changes? | Parent links (`B1`, `R1`) | Effect on reuse |
| --- | --- | --- | --- | --- |
| Reference existing `Q` in `B2` without re-encoding | No (reused as-is) | No | `B2` links directly to `Q` | **Full cross-edition structural sharing**, regardless of new writer defaults |
| Same canonical serializer, `compression = none`, `encryption = none` | No (strictly canonical) | **No** | Identical | **Guaranteed cross-writer deduplication**, even across independent implementations |
| Different codec stage (e.g., `comp-1` -> `comp-2`, or `none` -> `enc-1`) | Yes (header + payload) | **Yes** (`P1` -> `P1'`) | New `B1'` and `R1'` if linked | Separate stored object; no deduplication with `P1` |
| Same codec, different compression level or compressor library version | Usually yes | **Yes** | New parent CIDs if linked | Valid and decodable by any reader, but deduplication only occurs when compressed bytes match |
| Same codec, different encryption key, random nonce, or different convergence secret | Yes | **Yes** | New parent CIDs if linked | Valid and decodable with its key; no deduplication across differing keys/nonces |

### Canonical versus writer-chosen bytes

Following [ADR 0004](./0004-implementation-language-and-stored-formats.md),
specifications must distinguish **canonical** layers from **writer-chosen**
layers:

- **Strictly canonical:** CID encoding, envelope framing, sorted unique links,
  payload codec descriptor, and entity serialization have exactly one valid
  byte sequence per logical value. Two independent writers in different
  languages writing the same uncompressed, unencrypted entity always compute
  the exact same CID.
- **Decoder-canonical, writer-chosen:** General-purpose lossless compressors
  guarantee that every conforming decoder recovers the exact canonical
  serialized bytes, but do *not* guarantee identical compressed output across
  compression levels, library versions, or independent encoders. Similarly,
  randomized encryption produces different ciphertexts per write by design.

Collective therefore separates **cross-edition structural sharing** from
**independent-writer deduplication**:

- Preserving reuse across editions (`R1` -> `R2` sharing `Q` and `A`) never
  requires re-encoding unchanged objects — writers copy existing CIDs.
- Independent-writer deduplication is **guaranteed** for uncompressed,
  unencrypted canonical objects, and **best-effort** when compression or
  convergent encryption is enabled (succeeding when writers share pinned
  encoder settings and secrets, and degrading safely to distinct valid objects
  when they do not). Correctness and verification never assume that two writers
  compress identical text to identical bytes.

### What if two codec labels describe the same stored bytes?

Under a CID-only codec design where the codec identifier is not hashed into the
object bytes, two different codec labels — such as a legacy ID and a newer
structured ID — can point to the exact same stored bytes `X`. That creates two
distinct CIDs for one object, forces hosts to store duplicates or hardcode
alias tables, and lets an attacker attach a misleading codec label to verified
bytes.

Collective eliminates this failure mode with two rules:

1. **Structural binding:** Because `payload_codec` is part of the hashed stored
   bytes, changing any stage label changes the raw bytes and therefore produces
   a different CID. Two different codec labels can never describe the same
   stored bytes.
2. **One canonical ID per stage algorithm:** Stage registries must assign
   exactly one canonical identifier to each distinct decoding specification and
   never create alias IDs for the same stage behavior. Even if a writer emits
   redundant framing (for example, wrapping an uncompressed byte stream inside
   a compression algorithm's uncompressed block mode rather than selecting
   `compression = none`), its codec descriptor and stored bytes differ, yielding
   a distinct, unambiguous CID whose declared decoder always matches its bytes.

## Walkthrough: the mixed-format book

Using the
[town history](./0002-immutable-content-addressed-merkle-dags.md#one-correction-two-editions)
example, suppose edition `R1` was written with hash algorithm `H1`,
`envelope-v1`, and payload codec `(ser-1, comp-1, enc-1)` (for a public-domain
book that requires no read restriction, the exact same layout uses
`encryption = none`, skipping Step 4 with zero key overhead):

| Object | Edition | CID hash | Envelope | Payload codec | Links | Logical payload |
| --- | --- | --- | --- | --- | --- | --- |
| Page 7 (`P1`) | `R1` | `H1` | `envelope-v1` | `(ser-1, comp-1, enc-1)` | `[]` | Page v1: `"1890"` |
| Page 8 (`Q`) | `R1`, `R2` | `H1` | `envelope-v1` | `(ser-1, comp-1, enc-1)` | `[]` | Page v1: page 8 text |
| Town history (`B1`) | `R1` | `H1` | `envelope-v1` | `(ser-1, comp-1, enc-1)` | `[P1, Q]` | Book v1: p.7=`P1`, p.8=`Q`, related=`A` |
| Atlas (`A`) | `R1`, `R2` | `H1` | `envelope-v1` | `(ser-1, comp-1, enc-1)` | `[...]` | Atlas v1 |
| Collection (`R1`) | `R1` | `H1` | `envelope-v1` | `(ser-1, comp-1, enc-1)` | `[A, B1]` | Collection v1: town history=`B1`, atlas=`A` |
| Page 7 (`P2`) | `R2` | `H1` | `envelope-v1` | `(ser-1, comp-2, enc-1)` | `[]` | Page v1: `"1891"` |
| Town history (`B2`) | `R2` | `H1` | `envelope-v1` | `(ser-1, comp-2, enc-1)` | `[P2, Q]` | Book v1: p.7=`P2`, p.8=`Q`, related=`A` |
| Collection (`R2`) | `R2` | `H1` | `envelope-v1` | `(ser-1, comp-2, enc-1)` | `[A, B2]` | Collection v1: town history=`B2`, atlas=`A` |

### 1. Writing the mixed-format edition offline

The branch upgrades its writer default compression from `comp-1` to `comp-2`
(and could even switch its compression level from fast to archival without
affecting readers). A volunteer corrects page 7 while offline:

1. Serialize `"1891"` with `ser-1`, compress with `comp-2`, obtain an
   encryption key from the write-side key policy, and AEAD-encrypt with `enc-1`
   (binding `envelope-v1`, `links = []`, and `(ser-1, comp-2, enc-1)` as
   associated data). Hash the full raw object bytes with `H1` to get `P2`.
2. Build `B2` referencing `P2` for page 7 and copying the existing CID `Q` for
   page 8 without fetching or re-encoding `Q`. Sort links `[P2, Q]`, encode
   with `(ser-1, comp-2, enc-1)`, and hash the raw bytes with `H1` to get `B2`.
3. Build `R2` referencing `B2` and copying existing CID `A`, encoded with
   `(ser-1, comp-2, enc-1)`, giving `R2`.

(If the branch had also migrated its default hash algorithm from `H1` to `H2`,
`P2`, `B2`, and `R2` would carry `H2` CIDs while `B2` still linked cleanly to
`Q`'s `H1` CID and `R2` still linked to `A`'s `H1` CID.)

### 2. Reading `R2` and original citation `R1` offline

An updated authorized reader (supporting `comp-1` and `comp-2`) works offline
from retained objects:

- **Opening corrected book `R2`:** Verifies `R2` with `H1`, parses
  `envelope-v1` links `[A, B2]`, reads `payload_codec = (ser-1, comp-2,
  enc-1)`, decrypts with its key, decompresses with `comp-2`, deserializes with
  `ser-1`, confirms required refs match `[A, B2]`, and locates `B2`. Repeats
  for `B2` (`comp-2`) and `P2` (`comp-2` -> `"1891"`). When opening page 8,
  `Q`'s own payload codec header declares `(ser-1, comp-1, enc-1)`, so the
  reader selects `comp-1` automatically — reading two compression formats in
  one book with no external configuration.
- **Verifying original citation `R1` years later:** Walks `R1 -> B1 -> P1` and
  `Q`. Each object verifies under `H1` and declares `(ser-1, comp-1, enc-1)`,
  returning `"1890"` even though current software defaults to `comp-2` and the
  original publisher is gone.

### 3. What an older host can verify without decoding

Suppose an un-upgraded branch host knows `H1`, `envelope-v1`, and `comp-1`, has
no keys, and has never heard of `comp-2`. When asked to replicate book `B2`:

1. **Verify raw bytes:** Computes `H1(raw_bytes)` for `B2`, `P2`, and `Q` and
   matches each against its CID. Every byte — including the unfamiliar
   `payload_codec` and encrypted payload — is verified intact.
2. **Parse visible links:** Reads `envelope-v1` from `B2` to find links
   `[P2, Q]`, fetches `P2` and `Q`, confirms both declare zero links, and
   stores all exact raw bytes as received.
3. **Report and serve:** Truthfully reports a **complete copy of `B2`**, serves
   exact bytes to peers, and garbage-collects safely when old editions expire —
   all without ever inspecting `payload_codec` or decoding `comp-2`.

Only two changes require host upgrades: a new **envelope version** (which the
host still hash-verifies as intact bytes, while reporting unknown children and
never claiming completeness) or a new **hash algorithm** (which the host cannot
verify at all, and therefore refuses to claim as intact).

### 4. Distinguishing unsupported codecs, corruption, and missing permission

Every reader runs six checks in strict order:

1. **CID verification:** Check `cid_version` and `hash_algorithm`; recompute
   the hash over raw received bytes.
2. **Envelope parse:** Check `envelope_version`; validate canonical envelope
   syntax and sorted unique `links`.
3. **Payload codec check:** Parse `(serialization, compression, encryption)`
   from the start of the opaque payload section and verify every stage
   identifier is syntactically valid, supported, and allowed.
4. **Permission & decryption:** If `encryption == none`, pass the payload
   directly to Step 5 with zero key overhead. If `encryption != none`, verify a
   key was supplied and run AEAD decryption (binding the contiguous canonical
   prefix `envelope_version || links || payload_codec` as associated data).
5. **Bounded decompression:** If `compression != none`, decompress while
   enforcing a hard maximum decompressed byte cap.
6. **Entity decode & link check:** Deserialize with `serialization`, inspect
   `entity_type` and `schema_version`, and confirm required child references
   match `links`
   ([ADR 0003](./0003-storage-objects-and-application-entities.md)).

Because each step runs only after earlier steps succeed, failure causes never
collide:

| Situation | Host reports | Reader reports |
| --- | --- | --- |
| Hash algorithm in CID is unknown (`H2` on an `H1`-only node) | Unverifiable: unsupported hash algorithm (not retained as verified) | Unverifiable: unsupported hash algorithm |
| Bit flip or tampered byte in `P1` | Corrupt data: CID hash mismatch (rejected before parsing) | Corrupt data: CID hash mismatch |
| New envelope version (`envelope-v2`) on an older node | Intact bytes, unknown envelope/link format (not a complete copy) | Intact bytes, unknown envelope/link format |
| Malformed envelope syntax matching a valid CID (faulty writer) | Intact bytes, malformed envelope (not a complete copy) | Intact bytes, malformed envelope |
| Malformed `payload_codec` prefix matching a valid CID (faulty writer) | **Complete copy** (host ignores payload section, follows `envelope-v1` links) | **Intact bytes, malformed payload codec header**, links unchecked |
| New compression stage (`comp-2`) on an older node | **Complete copy** (host ignores `payload_codec`, follows `envelope-v1` links) | **Intact bytes, unsupported compression stage `comp-2`**, links unchecked |
| New encryption stage (`enc-2`) on an older node | **Complete copy** | **Intact bytes, unsupported encryption stage `enc-2`**, links unchecked |
| Supported encrypted object (`enc-1`), reader has no key | **Complete copy** | **Missing permission** (decryption key required) |
| Supported encrypted object (`enc-1`), reader supplies wrong key | **Complete copy** | **Wrong key / decryption failed** (AEAD tag failed on verified intact bytes) |
| Hostile decompression bomb or corrupt compressed stream | **Complete copy** | **Malformed or oversized compressed payload** (aborted at output cap) |
| Supported codec, unfamiliar `book` schema v2 inside entity | **Complete copy** | **Unsupported entity schema** (`book` v2), codec succeeded, links unchecked |
| Decoded entity references a page omitted from `links` | Complete copy (cannot inspect payload) | **Link mismatch** ([ADR 0003](./0003-storage-objects-and-application-entities.md)) |

## Costs, limitations, and compatibility obligations

**Costs and limitations accepted:**

- **Fetch before codec rejection:** A reader discovers an unsupported payload
  codec only after fetching and hash-verifying the object, rather than from its
  CID alone.
- **Visible payload codec metadata on stored objects:** Anyone holding the raw
  object bytes can read its unencrypted `payload_codec` descriptor (for
  example, seeing that an object uses compression or encryption). Visible links
  in parent objects do *not* reveal child codecs, and keeping the descriptor
  unencrypted allows accurate diagnostics and archive codec audits without read
  keys.
- **Compression does not guarantee cross-writer deduplication:** Because
  compression output can vary across levels and encoder versions, two writers
  independently encoding identical compressed text may produce different CIDs.
  Cross-edition sharing still works by CID reference, and uncompressed
  canonical objects still deduplicate deterministically.
- **Registry discipline:** Adding a new stage requires publishing a canonical
  byte-level specification and language-neutral test vectors under
  [ADR 0004](./0004-implementation-language-and-stored-formats.md) before
  durable use.

**Compatibility and migration obligations:**

- **Keep old decoders when rotating defaults:** Retiring a compression,
  serialization, or encryption algorithm for new writes means disabling its
  encoder while retaining a **decode-only** implementation for as long as
  archived citations using that algorithm must remain readable offline.
- **Never reassign or alias retired identifiers:** Once a CID version, hash
  algorithm ID, envelope version, or stage ID is frozen for durable data
  ([ADR 0004](./0004-implementation-language-and-stored-formats.md)), its byte
  meaning never changes and its numeric ID is never reused.
- **Rare envelope and hash migrations:** Introducing a new payload codec stage
  requires upgrading only writers and readers, never hosts. Introducing a new
  `envelope_version` requires upgrading hosts before they can claim complete
  copies of objects using it. Introducing a new `hash_algorithm` requires
  upgrading both hosts and readers before they can verify new CIDs, while
  retaining support for earlier hash algorithms so historical citations remain
  verifiable.
- **No silent re-encoding during replication:** Hosts always verify, store, and
  forward exact received bytes. Re-encoding an edition to a newer codec or hash
  is an explicit publication act that produces new CIDs and a new edition root,
  leaving original citations bound to the original objects.
