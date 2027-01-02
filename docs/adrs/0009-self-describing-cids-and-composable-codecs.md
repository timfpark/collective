---
title: Self-describing content identifiers and composable codecs
description: How readers select decoding rules years later without contacting the original host, while hosts verify and traverse objects they cannot decode.
author: Collective contributors
ms.date: 2026-12-26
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

Status: Accepted; amended 2026-12-26 by
[ADR 0016](./0016-application-entity-schemas.md); amended 2026-12-26 by
[ADR 0019](./0019-cli-sessions-and-hosting-consent.md);
amended 2027-01-01 by [ADR 0051](./0051-aegis-prefix-trial.md) (proposed)

Keep **verification identity** in the content identifier (CID) and **decoding
rules** inside the stored object, splitting responsibility across four layers
that preserve [ADR 0003](./0003-storage-objects-and-application-entities.md)'s
host-versus-reader boundary:

1. **Self-describing CIDs identify raw bytes and their hash algorithm, not
   payload codecs.** Every CID carries a **CID version**, a **hash algorithm
   identifier** (fixing both the hash function and one canonical digest
   length), and the **cryptographic digest** over all raw stored bytes of the
   object. Keeping the hash algorithm in the CID prevents untrusted bytes from
   claiming a weaker hash before verification and lets one edition reference
   older and newer hashes together. Omitting payload codec metadata from CIDs
   keeps references compact, prevents visible links from revealing child
   compression or encryption, and stops two codec labels from sharing a CID for
   the same stored bytes. CIDs encoded inside `links` must be
   **self-delimiting** (either via CID self-framing or length-delimited link
   entries in the wire specification) so an older host can parse, sort-check,
   and skip over a child CID with an unfamiliar hash algorithm or CID version.
2. **Self-describing stored objects separate a host-readable object envelope
   from an opaque payload section prefixed by its own versioned codec header.**
   Matching [ADR 0003](./0003-storage-objects-and-application-entities.md) and
   [ADR 0004](./0004-implementation-language-and-stored-formats.md), every
   stored object's raw bytes contain two parts covered by its CID hash:
   - **Object envelope (host-readable, rarely changing):** an **envelope
     version** followed by the sorted, duplicate-free list of required child
     CIDs (**links**). Hosts verify the CID hash over raw bytes and parse only
     the object envelope. An unfamiliar envelope version means intact bytes
     with unknown children, never empty links.
   - **Opaque payload section (host-ignored, reader-interpreted):** an
     unencrypted, canonically encoded **payload codec header**
     (`payload_codec`) starting with its own **payload codec version**
     (`payload_codec_version`) followed by the encoded `payload_bytes`. Hosts
     never inspect or validate `payload_codec`, so adding new stage algorithms
     or evolving the payload codec header requires no host software updates.
3. **Compose payload codecs from three fixed-order, individually identified
   reader stages — never writer-only settings, schemas, or credentials.** A
   **codec** is the set of rules for turning an application entity into stored
   payload bytes and back. In `payload_codec_version` v1, `payload_codec` names
   three slots in one fixed canonical write order:
   - **Serialization** (required): one registered canonical wire format
     ([ADR 0004](./0004-implementation-language-and-stored-formats.md))
     encoding the entity together with its namespace UUID, local type name
     and schema version ([ADR 0016](./0016-application-entity-schemas.md)).
   - **Compression** (optional: `none` or one registered lossless,
     self-describing compression algorithm).
   - **Encryption** (optional: `none` or one registered **key-committing
     authenticated encryption with associated data (AEAD)** scheme — encryption
     that hides plaintext, authenticates unencrypted context, detects tampering
     or a wrong key, and ensures one ciphertext cannot decrypt validly under
     two different keys). Any cipher-specific framing (nonce, authentication
     tag, and key-commitment tag) lives inside `payload_bytes` per that stage's
     specification.

   Readers run the declared stages in exact reverse (**decrypt -> decompress ->
   deserialize**). Assign one canonical identifier per stage algorithm (no
   legacy aliases, no arbitrary stage reordering, no nested compression or
   encryption, and no unauthenticated or non-key-committing encryption). Keep
   **writer-only choices** (key generation or derivation policy, compression
   level, encoder heuristics, and current writer defaults), **namespaced
   entity types and schema versions** (inside the decoded entity per
   [ADR 0003](./0003-storage-objects-and-application-entities.md)), and
   **access credentials** (decryption keys supplied outside the CID and object
   envelope per
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md))
   strictly separate from `payload_codec`.
4. **Enforce an ordered verification and decoding pipeline with normative
   bounds and clear fault attribution.** Every host and reader verifies the CID
   hash over the **exact raw bytes received** first (never by re-serializing
   decoded data, per
   [ADR 0004](./0004-implementation-language-and-stored-formats.md)), parses the
   object envelope, and then (readers only) validates `payload_codec` support,
   checks that key supply agrees with `encryption` (rejecting supplied keys
   when `encryption == none`, and requiring a key when `encryption != none`),
   runs key-committing AEAD decryption binding `envelope_version || links ||
   payload_codec` as associated data, decompresses within the format's
   normative maximum output bound, deserializes the entity, and cross-checks
   required child references against `links`. Maximum raw object size, link
   count, and decompressed payload size are normative versioned format bounds
   defined under `spec/formats/`
   ([ADR 0004](./0004-implementation-language-and-stored-formats.md),
   [ADR 0007](./0007-workspace-layout-and-dependency-rules.md)) so independent
   readers agree and peer transport caps
   ([ADR 0006](./0006-transport-independent-service-interfaces.md)) never
   penalize honest peers. Once CID verification passes, every subsequent parse,
   codec, decryption, decompression, or link failure implicates the object's
   **writer**, never the peer that served the bytes. Pure CID verification,
   object envelope parsing, and codec decoding stay free of wall-clock time,
   ambient OS randomness, and I/O so they fit the `#![no_std]` format layer
   ([ADR 0007](./0007-workspace-layout-and-dependency-rules.md)); any writer
   randomness (such as random keys or nonces) is injected from outside.

**Scope and exceptions.** This governs all CIDs, object envelopes, and payload
codecs stored inside immutable editions across Collective's storage,
filesystem, versioning, and networking subsystems. Working drafts and local
host records outside immutable editions are excluded. Exact numeric
assignments, byte-level wire layouts, concrete size ceilings, specific hash,
serialization, compression, and key-committing AEAD algorithms, and application
schema migration are separate decisions; read access control, key distribution,
and revocation are governed by
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md).
Registries for CID, envelope and codec identifiers live under `spec/formats/`
([ADR 0007](./0007-workspace-layout-and-dependency-rules.md)) and reserve a
distinct **unstable/draft identifier namespace** (rejected by durable readers
and never promoted in place) for in-memory simulation milestones; durable
identifiers freeze only after passing
[ADR 0004](./0004-implementation-language-and-stored-formats.md)'s
specification, test-vector, and independent-implementation gates. The
serialization identifies the layout, not the application. These registries
do not allocate namespaced entity types. Existing draft serializations
retain their original layouts. No runtime implementation is added by this
record.

*Under ADR 0019, the sole additional use of draft objects is the disposable
public CLI preview in memory on same-machine loopback. Durable readers
still reject draft identifiers; the publication gates and byte formats are
unchanged.*

*ADR 0051 proposes passing SHA-256 of the exact prefix instead of the
prefix itself as associated data for one synthetic AEGIS-256 trial.
Keep the direct-prefix rule for every other encrypted profile. The CID
still covers the entire raw object.*

## The long-lived mixed-format problem

[ADR 0002](./0002-immutable-content-addressed-merkle-dags.md) identifies every
stored object by a cryptographic hash of its stored bytes, and
[ADR 0001](./0001-decentralized-local-first-storage.md) requires authorized
readers to open and verify retained editions offline years after the original
host has disappeared.

Now suppose a branch in the
[library example](./0001-decentralized-local-first-storage.md#when-a-branch-goes-offline)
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

| Criterion | Dataset-wide format | Full codec ID in the CID | Envelope ID in CID + payload codec in object | Hash algorithm in CID + object envelope & payload codec header (chosen) |
| --- | --- | --- | --- | --- |
| Mixed formats in one book (`B2` -> `P2`, `Q`) | Fails without rewriting unchanged objects or external sidecars | Supported per object | Supported per object | Supported per object |
| Independent offline readers years later | Fails if collection config is lost | Supported from CID + bytes | Supported from CID + bytes | Supported from CID + bytes |
| Metadata cost per reference (stored twice per edge per [ADR 0003](./0003-storage-objects-and-application-entities.md)) | Minimal CID | Extra codec bytes (~3–4 B/CID, ~6–8 B/edge) on every link, payload reference, citation, and index | Small envelope tag (~1–2 B/CID) on every reference | Minimal CID; payload codec header paid once per stored object |
| Two codec labels describing the same stored bytes | N/A | Vulnerable unless codec ID is also hashed; creates aliasing and re-labeling hazards | Still vulnerable at the object envelope layer unless envelope ID is hashed | Impossible by construction — every format byte is inside the hashed bytes |
| Older hosts verifying and traversing links for new payload codecs | N/A | Fails unless hosts parse codec IDs to separate object envelope from payload | Works (envelope ID unchanged) | Works (`envelope_version` unchanged; hosts never inspect `payload_codec`) |
| Composable payload stages without rigid bitfields or registry explosion | Hard | Hard (either opaque combo IDs or cramped bitfields on every CID) | Clean (canonical payload codec header paid once per object) | Clean (canonical payload codec header paid once per object) |
| Visible link metadata exposure | Dataset-wide | Leaks every child's compression and encryption inside parent links | Leaks envelope version only | Leaks nothing about child codecs inside parent links |
| Detecting unsupported codec before fetching object bytes | Only if dataset format is known | Yes | Object envelope only, not payload codec | No — detected after fetching and hash-verifying the object |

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
object envelope, putting payload codec metadata inside the CID creates four
avoidable problems:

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
   Adding a ~3–4 byte payload codec header to a ~34-byte CID grows every CID by
   ~10% (~6–8 extra bytes per parent-child edge plus index entries) instead of
   paying those bytes once per stored object. That overhead is small compared
   to large file chunks, so compactness is a secondary bonus behind
   anti-aliasing, host decoupling, and link privacy, but paying it on every
   reference brings no advantage once objects carry their own framing.
4. **Extra metadata visible in links.** Putting the payload codec in the CID
   reveals every child's compression and encryption choices inside its parent's
   visible links before anyone even fetches the child, working against
   [ADR 0003](./0003-storage-objects-and-application-entities.md)'s rule that
   links carry child identifiers and nothing else.

### Why we did not put the envelope version in the CID either

The closest alternative — putting only `envelope_version` in the CID while
keeping `payload_codec` inside the object — avoids host coupling and child
payload leakage and lets an older host spot an unsupported `envelope_version`
before fetching bytes. We still rejected it for three reasons:

- **Aliasing returns at the object envelope layer:** Unless `envelope_version`
  is explicitly domain-separated into the digest input, two CIDs with different
  envelope tags can reference the same stored bytes.
- **Per-reference tax for a rarely changing field:** Adding an envelope tag to
  every CID pays bytes on every link, payload reference, citation, and index
  forever, even though `envelope_version` is designed to almost never change
  ([ADR 0003](./0003-storage-objects-and-application-entities.md)).
- **Negligible pre-fetch savings:** Even an older host that cannot traverse an
  unfamiliar `envelope_version` must still distinguish intact bytes from
  corrupt data when verifying a shard, and objects are spec-bounded chunks
  rather than multi-gigabyte blobs.

### Why hash algorithms stay in the CID while headers live in the object

The **hash algorithm** cannot move inside the stored object. If a CID were a
bare digest and the stored bytes declared which hash algorithm to run, an
untrusted peer could serve crafted bytes declaring a weaker or colliding hash
algorithm before verification even began, and hosts would have to parse
untrusted bytes before checking integrity. Keeping `(cid_version, hash_alg,
digest)` in the CID guarantees that integrity verification happens first using
only trusted reference data, while still letting a newer edition using `H2`
link directly to older objects identified with `H1`.

Because decentralized branches upgrade asynchronously, an `H1` parent can also
legitimately link to a child published with `H2` (or a future `cid_version`).
CIDs encoded inside `links` must therefore be **self-delimiting** — either via
self-framing CIDs or length-delimited link entries in the wire specification
under `spec/formats/` — so an older host can parse, sort-check, and skip over
an unfamiliar child CID without losing subsequent links in the same object
envelope, while each registered `hash_algorithm` still fixes exactly one
canonical digest length to prevent variable-length truncation or aliasing.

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
  ├── hash_algorithm (fixes hash function + exact canonical digest length)
  └── digest = hash_algorithm(raw_object_bytes)

raw_object_bytes (verified first against CID; bounded by spec max size)
  ├── Object envelope (read by hosts and readers; rarely changes)
  │     ├── envelope_version
  │     └── links: sorted, unique, self-delimiting child CIDs (or empty)
  └── Opaque payload section (ignored by hosts; read by readers)
        ├── payload_codec (canonical payload codec header)
        │     ├── payload_codec_version
        │     └── (serialization, compression, encryption)
        └── payload_bytes: encoded application entity
              │  [encryption stage owns cipher framing: nonce, auth tag,
              │   and key-commitment tag; none when encryption == none]
              └── [after decrypt -> decompress -> deserialize]
                  namespace_uuid + entity_type + schema_version + entity_fields
```

**Trade-off accepted:** A reader cannot tell from a CID alone whether it
supports an object's payload codec before fetching the object. In practice this
is a modest cost: hosts must fetch and verify the object regardless of payload
codec ([ADR 0003](./0003-storage-objects-and-application-entities.md)), raw
object sizes are capped by normative format bounds under `spec/formats/`
([ADR 0004](./0004-implementation-language-and-stored-formats.md)) rather than
allowing monolithic archives, and even an older reader must fetch and hash the
bytes to report
[ADR 0003](./0003-storage-objects-and-application-entities.md)'s distinction
between intact bytes in an unsupported format and missing or damaged data.

## Composable stages: reader-visible versus writer-only

A codec pipeline connects four concerns: **serialization**, **compression**,
**key generation**, and **encryption**. Only reversible byte transformations
belong in the stored payload codec header.

| Concern | In stored `payload_codec`? | Reader needs it? | Notes |
| --- | --- | --- | --- |
| **Serialization** (e.g., canonical wire format) | Yes (required) | Yes | Must define one canonical byte encoding per logical value ([ADR 0004](./0004-implementation-language-and-stored-formats.md)). |
| **Compression algorithm** (e.g., `none`, lossless codec) | Yes (optional) | Yes | Must be lossless and self-describing on decode; decoder enforces the spec's normative output byte bound. |
| **Encryption scheme** (e.g., `none`, key-committing AEAD) | Yes (optional) | Yes | Must be key-committing AEAD, bind `envelope_version \|\| links \|\| payload_codec` as associated data, and define its ciphertext framing (nonce, auth tag, commitment tag) inside `payload_bytes`. |
| **Key generation / derivation policy** (random, convergent, hierarchical, epoch-rotated) | **No** | **No** | Write-side only. Readers receive decryption keys through access credentials, never by running key generation in reverse. |
| **Compression level & encoder settings** (e.g., fast vs. archival effort, library version) | **No** | **No** | Write-side only. Any conforming decoder reads frames written at any compression level. |
| **Writer defaults & adaptive selection** (e.g., skipping compression on JPEG scans or key-bearing metadata nodes) | **No** | **No** | Write-side only. Each object carries its own `payload_codec`; changing writer defaults never affects reading older objects. |
| **Namespace UUID, type name & schema version** (e.g., `book` v1 vs. v2) | **No** | Yes (after codec) | Inside the serialized entity ([ADR 0016](./0016-application-entity-schemas.md)), independent of codec selection. |
| **Access credentials** (decryption keys, wrapped keys, or capability data) | **No** | Yes (if encrypted) | Never stored in CIDs or object envelopes; supplied to the decryption stage by the access-control layer ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)). |

### Separating key generation from reversible codecs

Treating key generation as a bidirectional codec stage creates a broken
abstraction because decryption never runs key generation in reverse. Whether a
writer generates a fresh random key per object, derives a key deterministically
from content and a shared secret for intra-community deduplication, or derives
a scoped subtree key, the reader performs the exact same decryption step with
whatever key its access-control layer provides. Keeping key supply outside
`payload_codec` also lets this record coordinate cleanly with
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)
without locking stored objects into one key-management model.

### Stage order and valid combinations

The pipeline order is fixed by `payload_codec_version` v1 and never varies per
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
- **Key-committing authenticated encryption only:** Unauthenticated encryption
  modes let a wrong key decrypt into arbitrary garbage that looks like
  malformed compressed or serialized data. Standard non-key-committing AEADs
  (such as bare AES-GCM or ChaCha20-Poly1305) carry a subtler hazard under
  content addressing and per-recipient access envelopes
  ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)):
  a malicious publisher can craft one ciphertext that passes AEAD verification
  under two different keys `K_1` and `K_2` to yield two different valid
  plaintexts for the exact same cited CID, breaking
  [ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)'s guarantee
  that one citation names one unambiguous edition. Requiring **key-committing
  AEAD** ensures one verified ciphertext binds cryptographically to a single
  decryption key and plaintext (concrete cipher selection is deferred to Step
  3, favoring simple standard committing constructions that stay easy to verify
  in independent languages per
  [ADR 0004](./0004-implementation-language-and-stored-formats.md)). Binding
  the canonical unencrypted prefix (`envelope_version || links ||
  payload_codec`) as **associated data** (unencrypted context authenticated by
  the encryption tag) also prevents anyone without the key from transplanting an
  authentic ciphertext into a new object with altered links or a different
  codec label. Once the CID hash confirms the raw bytes are intact, an AEAD
  authentication failure rules out network corruption and points strictly to a
  wrong decryption key or a writer-side header/ciphertext fault (such as a
  transplanted ciphertext).
- **Writer-side validation:** Writers must reject invalid local configurations
  such as supplying key generation with `encryption = none`, or requesting a
  deterministic nonce with a cipher not designed to tolerate nonce reuse.

**Security trade-off (compression before encryption):** Compressing plaintext
before encrypting it makes ciphertext length depend on how well the plaintext
compresses. If an attacker can inject chosen text into an encrypted object and
observe its size, compressed length can leak information about secrets in that
same object. Because `compression` is an optional individual stage, writers
handling sensitive objects exposed to that threat — including encrypted
metadata objects carrying child capabilities under
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md) — can
default to `compression = none` (or pad the entity) per object without defining
a new pipeline or changing readers.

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
  any registered canonical serializer and any registered key-committing AEAD
  scheme (or `none`). Writers can switch compression off on incompressible
  pages or key-bearing metadata nodes while keeping the same serializer and
  cipher with zero extra registrations. Readers can report the exact
  unsupported stage before asking for a key. Because the three slots are fixed
  and role-typed (a compression ID can never appear in the encryption slot),
  composition stays strictly bounded rather than allowing arbitrary filter
  chains.

If Collective ever needs a fourth reader-side transformation slot or per-stage
parameters (for example, structured padding), it can introduce a new
**`payload_codec_version`** inside the host-ignored payload section rather than
bumping `envelope_version` — keeping older hosts traversing links and reporting
complete copies without any host upgrade.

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

- **Strictly canonical:** CID encoding, object envelope framing, sorted unique
  links, `payload_codec` header, and entity serialization have exactly one
  valid byte sequence per logical value. Two independent writers in different
  languages using the same CID version, hash algorithm, envelope version, and
  canonical serializer always compute the exact same CID for the same
  uncompressed, unencrypted entity. (Hashing identical raw bytes under two
  different hash algorithms, such as `H1` and `H2` during a hash migration,
  yields two distinct CIDs rather than silently aliasing them in storage.)
- **Decoder-canonical, writer-chosen:** General-purpose lossless compressors
  guarantee that every conforming decoder recovers the exact canonical
  serialized bytes, but do *not* guarantee identical compressed output across
  compression levels, library versions, or independent encoders. Similarly,
  randomized encryption produces different ciphertexts per write by design.

Collective therefore separates **cross-edition structural sharing** from
**independent-writer deduplication**:

- Preserving reuse across editions (`R1` -> `R2` sharing `Q` and `A`) never
  requires re-encoding unchanged objects — writers copy existing child
  references (CIDs in `links`, plus payload capabilities for encrypted objects
  under
  [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
- Independent-writer deduplication is **guaranteed** for uncompressed,
  unencrypted canonical objects written under the same hash algorithm and
  canonical format versions, and **best-effort** when compression or
  **convergent encryption** (deriving keys deterministically from content and a
  shared epoch secret; see
  [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)) is
  enabled — succeeding when writers share pinned encoder settings and secrets,
  and degrading safely to distinct valid objects when they do not. Correctness
  and verification never assume that two writers compress identical text to
  identical bytes.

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
   `compression = none`), its `payload_codec` header and stored bytes differ,
   yielding a distinct, unambiguous CID whose declared decoder always matches
   its bytes.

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
   encryption key from the write-side key policy, and key-committing
   AEAD-encrypt with `enc-1` (binding `envelope-v1`, `links = []`, and
   `payload_codec = (v1, ser-1, comp-2, enc-1)` as associated data). Hash the
   full raw object bytes with `H1` to get `P2`.
2. Build `B2` referencing `P2` for page 7 and copying the existing child
   reference to `Q` (bare CID `Q` in visible `links`, plus `Q`'s payload
   reference and key per
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md))
   for page 8 without fetching or re-encoding `Q`. Sort links `[P2, Q]`, encode
   with `(ser-1, comp-2, enc-1)` (or `compression = none` per
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
   default for key-bearing interior nodes), and hash the raw bytes with `H1` to
   get `B2`.
3. Build `R2` referencing `B2` and copying the existing reference to `A` (bare
   CID `A` in `links` and its payload reference/key), giving `R2`.

(If the branch had also migrated its default hash algorithm from `H1` to `H2`,
`P2`, `B2`, and `R2` would carry `H2` CIDs while `B2` still linked cleanly to
`Q`'s `H1` CID and `R2` still linked to `A`'s `H1` CID. That preserves reuse
during proactive migrations while `H1` remains strong; note that the mixed-hash
edition still inherits `H1`'s collision resistance for `Q` and `A`.)

### 2. Reading `R2` and original citation `R1` offline

An updated authorized reader (supporting `comp-1` and `comp-2`) works offline
from retained objects:

- **Opening corrected book `R2`:** Verifies `R2` with `H1`, parses
  `envelope-v1` links `[A, B2]`, reads `payload_codec = (v1, ser-1, comp-2,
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
- **What an un-upgraded (`comp-1`-only) reader sees on `R2`:** The older reader
  still verifies and opens `R1` (and can open `A` or `Q` directly if it holds
  their references). When asked to open `R2`, it verifies `R2`'s `H1` CID hash,
  parses `envelope-v1`, reads `payload_codec`, and stops at Step 3 — reporting
  **intact bytes, unsupported compression stage `comp-2`** before ever asking
  for a key, rather than misreporting corruption or missing permission. That is
  why new stages follow a two-phase rollout (decoders ship before writer
  defaults switch).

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

Only two changes require host upgrades: a new **`envelope_version`** (which the
host still hash-verifies as intact bytes, while reporting unknown children and
never claiming completeness) or a new **`hash_algorithm`** / **`cid_version`**
(which the host cannot verify; if such a CID appears as a child link inside a
verifiable parent, self-delimiting link entries let the host skip it, keep a
shard of verifiable sibling links, and truthfully report an incomplete copy).

### 4. Distinguishing unsupported codecs, corruption, and missing permission

Every reader runs six checks in strict order:

1. **CID verification:** Check `cid_version` and `hash_algorithm`; verify the
   raw byte length is within the spec's normative raw object bound and
   recompute the hash over raw received bytes.
2. **Object envelope parse:** Check `envelope_version`; validate canonical
   object envelope syntax, normative link-count bounds, and sorted unique
   self-delimiting `links`.
3. **Payload codec check:** Parse `payload_codec` (`payload_codec_version` plus
   `(serialization, compression, encryption)`) from the start of the opaque
   payload section and verify every version and stage identifier is
   syntactically valid, supported, and allowed (durable readers reject unstable
   draft IDs).
4. **Permission & decryption:** Check agreement between caller key expectation
   and `encryption`:
   - If `encryption == none` and no decryption key was expected or supplied,
     pass `payload_bytes` directly to Step 5 with zero key overhead.
   - If `encryption == none` **but the caller supplied or expected a decryption
     key** (such as `ObjectRef::Keyed` under
     [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
     reject as a **confidentiality/codec mismatch** — never silently downgrade
     to unencrypted plaintext.
   - If `encryption != none`, verify a key was supplied and run key-committing
     AEAD decryption (binding the contiguous canonical prefix
     `envelope_version || links || payload_codec` as associated data).
5. **Bounded decompression:** If `compression != none`, decompress while
   enforcing the format specification's normative maximum decompressed byte
   bound (constrained devices may enforce a stricter local limit reported as a
   local resource cap, never as corrupt data).
6. **Entity decode & link check:** Use `serialization` to parse the entity.
   Match `(namespace_uuid, entity_type, schema_version)` exactly per
   [ADR 0016](./0016-application-entity-schemas.md), then confirm required
   child references match `links` with neither omitted nor extra links
   ([ADR 0003](./0003-storage-objects-and-application-entities.md)). Readers
   must report any link mismatch, and may still open verified reachable
   children per [ADR 0003](./0003-storage-objects-and-application-entities.md).

**Fault attribution rule:** Once Step 1 (CID verification) succeeds, the
serving peer delivered the exact raw bytes requested. Every subsequent failure
(Steps 2–6) implicates the **object's writer**, never the serving peer — so
hosts and readers must **not** trigger
[ADR 0006](./0006-transport-independent-service-interfaces.md) peer penalties
(`MalformedResponse` or `IntegrityMismatch`) or blindly retry other peers for
the same CID. Similarly,
[ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s
`corrupt_accepted_count == 0` invariant applies to what each layer can inspect:
hosts reject CID mismatches and malformed *known*-version object envelopes,
while readers reject malformed payload sections and never return malformed
decoded data as a valid read.

Because each step runs only after earlier steps succeed, failure causes never
collide:

| Situation | Host reports | Reader reports |
| --- | --- | --- |
| CID version or hash algorithm on target object is unknown (`cid-v2` or `H2` on an `H1`-only node) | Unverifiable: unsupported CID version or hash algorithm (not retained as verified) | Unverifiable: unsupported CID version or hash algorithm |
| Bit flip or tampered byte in `P1` | Corrupt data: CID hash mismatch (rejected before parsing; peer fault per [ADR 0006](./0006-transport-independent-service-interfaces.md)) | Corrupt data: CID hash mismatch |
| New object envelope version (`envelope-v2`) on an older node | Intact bytes, unknown object envelope/link format (not a complete copy) | Intact bytes, unknown object envelope/link format |
| Malformed known-version object envelope syntax matching a valid CID (faulty writer) | Intact bytes, malformed object envelope (rejected as invalid; writer fault, no peer penalty) | Intact bytes, malformed object envelope (writer fault) |
| Verifiable `H1` parent linking to an `H2` or `cid-v2` child on an `H1`-only node | Skips unfamiliar child via self-delimiting link entry; traverses siblings; **incomplete copy (unverifiable child CID)** | Can read verified sibling children; reports unverifiable child CID if that child is opened |
| Malformed `payload_codec` header matching a valid CID (faulty writer) | **Complete copy** (host ignores opaque payload section, follows `envelope-v1` links) | **Intact bytes, malformed payload codec header**, links unchecked (writer fault) |
| New `payload_codec_version` or compression stage (`comp-2`) on an older node | **Complete copy** (host ignores `payload_codec`, follows `envelope-v1` links) | **Intact bytes, unsupported payload codec version or compression stage `comp-2`**, links unchecked |
| New encryption stage (`enc-2`) on an older node | **Complete copy** | **Intact bytes, unsupported encryption stage `enc-2`**, links unchecked |
| Supported encrypted object (`enc-1`), reader has no key | **Complete copy** | **Missing permission** (decryption key required) |
| Reader expects encryption (key supplied), but object declares `encryption = none` | **Complete copy** | **Confidentiality/codec mismatch** (rejected; never silently downgrade to plaintext) |
| Supported encrypted object (`enc-1`), AEAD tag or key commitment fails on intact bytes | **Complete copy** | **Wrong key or writer-side header/ciphertext fault** (AEAD verification failed on verified intact bytes; no peer penalty) |
| Hostile decompression bomb or corrupt compressed stream | **Complete copy** | **Malformed or oversized compressed payload** (aborted at normative output bound; writer fault) |
| Supported codec, unfamiliar `book` schema v2 inside entity | **Complete copy** | **Unsupported entity schema** (`book` v2), codec succeeded, links unchecked |
| Decoded entity omits a link or includes an extra link | Complete copy (cannot inspect payload) | **Link mismatch** ([ADR 0003](./0003-storage-objects-and-application-entities.md); may still open verified reachable children) |

## Costs, limitations, and compatibility obligations

**Costs and limitations accepted:**

- **Fetch before codec rejection:** A reader discovers an unsupported payload
  codec only after fetching and hash-verifying the object, rather than from its
  CID alone.
- **Visible payload codec metadata on stored objects:** Anyone holding the raw
  object bytes can read its unencrypted `payload_codec` header (for example,
  seeing that an object uses compression or encryption). Visible links in
  parent objects do *not* reveal child codecs, and keeping the header
  unencrypted allows accurate diagnostics and archive codec audits without read
  keys.
- **Compression does not guarantee cross-writer deduplication:** Because
  compression output can vary across levels and encoder versions, two writers
  independently encoding identical compressed text may produce different CIDs.
  Cross-edition sharing still works by copying existing child references, and
  uncompressed canonical objects under the same hash and format versions still
  deduplicate deterministically.
- **Registry discipline:** Canonical registries under `spec/formats/`
  ([ADR 0007](./0007-workspace-layout-and-dependency-rules.md)) reserve a
  separate unstable/draft range (rejected by durable readers) for early
  simulation milestones; adding any durable stage requires publishing a
  canonical byte-level specification, normative size bounds, and
  language-neutral test vectors under
  [ADR 0004](./0004-implementation-language-and-stored-formats.md) before
  durable use.

**Compatibility and migration obligations:**

- **Two-phase rollout for new stages:** Ship decode support for a new
  serialization, compression, or encryption stage — or a new
  `payload_codec_version` — before switching writer defaults to emit it, so
  un-upgraded readers are not locked out of new edition roots.
- **Keep old decoders when rotating defaults:** Retiring a compression,
  serialization, or encryption algorithm for new writes means disabling its
  encoder while retaining a **decode-only** implementation for as long as
  archived citations using that algorithm must remain readable offline.
- **Never reassign or alias retired identifiers:** Once a CID version, hash
  algorithm ID, envelope version, payload codec version, or stage ID is frozen
  for durable data
  ([ADR 0004](./0004-implementation-language-and-stored-formats.md)), its byte
  meaning never changes and its numeric ID is never reused. Draft identifiers
  are never promoted in place to durable IDs.
- **Rare object envelope and hash migrations:** Introducing a new payload codec
  stage or `payload_codec_version` requires upgrading only writers and readers,
  never hosts. Introducing a new `envelope_version` requires upgrading hosts
  before they can claim complete copies of objects using it. Introducing a new
  `hash_algorithm` requires upgrading both hosts and readers before they can
  verify new CIDs, while retaining support for earlier hash algorithms so
  historical citations remain verifiable. Remember that a mixed-hash edition
  (`H2` root linking to `H1` children) has only the collision resistance of its
  **weakest hash**: proactive migrations can leave unchanged `H1` children in
  place, whereas migrating away from a broken `H1` requires explicitly
  re-hashing the reachable DAG under `H2` into a new `H2`-only edition root.
- **No silent re-encoding during replication:** Hosts always verify, store, and
  forward exact received bytes. Re-encoding an edition to a newer codec or hash
  is an explicit publication act that produces new CIDs and a new edition root,
  leaving original citations bound to the original objects.
