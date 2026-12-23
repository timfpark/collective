---
title: File splitting and bounded file Merkle trees
description: How Collective splits files into content-defined chunks and bounded Merkle trees for fast Tor reads, O(log N) seeks, low edit cost, and reproducible canonical CIDs across writers.
author: Collective contributors
ms.date: 2026-12-23
ms.topic: reference
keywords:
  - adr
  - storage
  - filesystem
  - chunking
  - fastcdc
  - merkle-tree
  - prolly-tree
estimated_reading_time: 18
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - Networking
---

## Decision summary

Split file bytes into bounded **content-addressed** objects using
**FastCDC** (a fast, deterministic content-defined chunking algorithm built on
a 64-bit Gear rolling hash) and organize multi-chunk files into a bounded,
uniform-height **content-defined (Prolly-style) Merkle tree**, separating pure
file content from filesystem attributes:

1. **Split file bytes with deterministic FastCDC (`16 KiB` min, `64 KiB`
   normal, `256 KiB` max, normalization level `NC = 2`), with zero wrapper for
   single-chunk files.**
   - Every file chunk is stored as a `FileChunk` leaf object (`height = 0`,
     `links = []`). With a 64-byte hash warm-up before `16 KiB` and normalized
     18-bit / 14-bit masks pivoted at `64 KiB`, chunks average `~73.0 KiB`
     (median `~72.1 KiB`), **82.9%** of chunks are `>= 64 KiB` (matching
     [ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s `64 KiB`
     first-page Opening Speed prefix in one leaf fetch), and hard-cap hits at
     `256 KiB` occur with probability `~5.1 × 10^-6` on non-degenerate data.
   - Any file producing one chunk — **100%** of files `<= 16 KiB` (including
     empty `0`-byte files) and `~83%` of files up to `64 KiB` — is represented
     directly by its single `FileChunk` object as the file content root, with
     no interior `FileNode` or wrapper object and no extra round trip.
2. **Organize multi-chunk files into a uniform-height, content-defined
   (Prolly-style) `FileNode` Merkle tree with per-child byte lengths.**
   - When a file produces two or more chunks, group entries bottom-up into
     `FileNode` interior objects (`height = 1, 2, ...`, capped at
     `MAX_TREE_HEIGHT = 8`) using a normalized boundary hash over
     `(level_u8 || child_cid_canonical_bytes)` with `min_fanout = 32`,
     `normal_fanout = 128`, `max_fanout = 512`, and `NC = 2` (empirical mean
     `~145` children per node; `~11.4 KiB` plaintext / `~15.9 KiB` encrypted,
     max `~40–58 KiB`). Every root-to-leaf path has identical length
     (`height + 1` objects): a 500 MB book typically has height `2` (3
     sequential hops along a path) and a 100 GiB file typically has height `3`
     (4 sequential hops), with all valid trees bounded structurally by
     `MAX_TREE_HEIGHT = 8`.
   - Each `FileNode` stores `height`, `total_byte_len`, and an ordered list of
     `ChildEntry { target: ObjectRef, byte_len: u64 }` entries. Readers
     validate `byte_len >= 1` and `checked_sum(byte_len) == total_byte_len`,
     compute prefix sums in memory, and perform **`O(log N)` random byte-range
     seeks** (`read(offset, len)`) without fetching sibling subtrees.
3. **Separate pure file content from filesystem attributes.**
   - `FileChunk` and `FileNode` carry file content bytes and tree geometry
     only — never filenames, permissions (`mode`), or timestamps (`mtime`).
   - Per-entry file attributes (`mode`, optional `mtime`, and cached
     `byte_len`) live on the referencing directory entry (governed by the
     companion directory-splitting ADR) alongside `content: ObjectRef`.
     Metadata-only updates (`chmod`, `touch`, rename) never rewrite a single
     file-content object; directory listings (`ls`, `stat`) require zero file
     fetches; differing names, modes, or timestamps do not affect content
     identity (so identical files built canonically under matching splitting
     profile, format/hash versions, and uncompressed plaintext prerequisites
     deduplicate to one content root CID); and readers cross-check
     `directory_entry.byte_len` against the opened content root's verified byte
     length.
4. **Enforce ADR 0003 deduplicated visible `links`, ADR 0009 codecs, and
   ADR 0010 `ObjectRef` invariants — including duplicate chunks.**
   - Inside a `FileNode`'s opaque payload, `entries` preserves logical file
     order and may reference the same child CID multiple times at distinct byte
     offsets (for example, repeated blank pages or zero-filled regions).
     Visible `links` in the object envelope
     ([ADR 0003](./0003-storage-objects-and-application-entities.md)) always
     lists each distinct bare child CID **exactly once**, sorted in
     unsigned-byte lexicographic order (`links.len() <= entries.len()`).
   - Readers check **set equality** between distinct CIDs in `entries` and
     visible `links` (never length equality) and verify that every duplicate
     occurrence of the same CID in `entries` uses the exact same `ObjectRef`
     variant and `ObjectKey`. Encrypted `FileNode`s default to
     `compression = none` per
     [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md),
     while `FileChunk` leaves compress normally (skipping compression
     adaptively on incompressible media per
     [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)).
5. **Keep splitting rules deterministic, language-independent, and write-side
   only so parameters evolve without breaking historical citations.**
   - All FastCDC and Prolly boundary rules use exact unsigned 64-bit integer
     arithmetic (zero floating-point math, zero platform word-size dependence,
     published `GEAR_TABLE` and strict bit-subset masks under `spec/formats/`)
     and must pass committed `spec/vectors/` test vectors plus an independent
     second-language verifier before durable use
     ([ADR 0004](./0004-implementation-language-and-stored-formats.md)).
   - Readers never re-run FastCDC or Prolly boundary predicates; they validate
     structural safety bounds only (`raw_object_size`, `entries.len() <= 512`,
     `height <= 8`, `byte_len >= 1`, `sum == total_byte_len`, child height and
     length agreement). Splitting constants live in versioned writer profiles
     (`file-chunking-v1`, `file-chunking-v2`, ...), so future parameter tuning
     or opt-in privacy-hardened writer profiles never invalidate historical
     citations or require upgrading older hosts or readers.

**Scope and exceptions.** This record governs how files inside immutable
editions are split into `FileChunk` leaves and bounded `FileNode` Merkle trees
across Collective's storage, filesystem, versioning, and networking subsystems.
Working drafts and mutable local host records outside immutable editions are
excluded. Exact wire-byte encodings and canonical hex constant tables under
`spec/formats/`
([ADR 0004](./0004-implementation-language-and-stored-formats.md)), directory
splitting and entry attribute schemas (companion ADR), shard partitioning and
prefix trees (Step 2), mutable staging/commit pipelines (Step 3), and concrete
hash, compression, and key-committing AEAD algorithms are separate decisions.
No runtime implementation is added by this record.

Status: Accepted

## Problem and constraints

In Collective's [library collection](../../README.md#vision), files span nine
orders of magnitude: 200-byte catalog notes, 20 KiB single-page transcriptions,
50 MB edited manuscripts, 500 MB scanned books, and 100 GiB archival map
datasets. Every file must honor six architectural constraints set by earlier
records:

- **Bounded, content-addressed Merkle DAG objects
  ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md),
  [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)):** Every
  stored object is identified by a cryptographic hash (**content identifier
  (CID)**) over its raw bytes, identical inputs written independently should
  share CIDs for deduplication, and structures that grow with file size must
  split across bounded objects obeying normative raw-size and link-count caps.
- **Blind host traversal and sorted unique visible links
  ([ADR 0003](./0003-storage-objects-and-application-entities.md)):** Visible
  `links` list sorted, duplicate-free bare child CIDs only so hosts verify,
  replicate, and shard files without decryption keys.
- **Fast opening over Tor and low edit cost
  ([ADR 0006](./0006-transport-independent-service-interfaces.md),
  [ADR 0008](./0008-scorecard-for-evaluating-changes.md)):** Opening Speed
  measures time to verify the first `64 KiB` prefix (or page) under both
  `direct` and `tor` profiles, while Edit Cost measures wire bytes sent
  (`bytes_sent_per_edit`) and shards changed (`shards_changed_per_edit`) after
  a single-page correction.
- **Offline local-first edits on partial shards
  ([ADR 0001](./0001-decentralized-local-first-storage.md)):** A branch holding
  a subset of a large collection must stage localized edits offline without
  fetching unrelated parts of an edition.
- **Language-independent byte specifications and `#![no_std]` purity
  ([ADR 0004](./0004-implementation-language-and-stored-formats.md),
  [ADR 0007](./0007-workspace-layout-and-dependency-rules.md)):** Chunk
  boundaries and tree shapes must be defined by exact integer rules verified by
  committed test vectors and an independent second-language implementation,
  with zero floating-point math, wall clocks, or OS randomness.
- **Capability links and codec coordination
  ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md),
  [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)):**
  Interior file-tree nodes store tagged `ObjectRef` (`Public` or `Keyed`) child
  references inside opaque payloads (defaulting to `compression = none` when
  encrypted), while leaf data chunks compress normally.

### Why a flat, fixed-1-MiB block list fails

A conventional design cuts every file at fixed `1 MiB` offsets (`0`, `1 MiB`,
`2 MiB`, ...) and lists every block inside one flat `File { attributes, blocks
}` object. That design breaks Collective on three separate fronts:

1. **Boundary shift on edits:** Inserting or deleting even 200 bytes near the
   start of a 50 MB transcription shifts every subsequent `1 MiB` offset by
   200 bytes. All 48 blocks change bytes and CIDs, forcing a 100% file-object
   rewrite (`~50 MB` of rewritten leaf bytes) and destroying cross-edition
   reuse.
2. **Unbounded single-object block lists:** A 100 GiB archival map packs
   `102,400` block entries into one `File` object (`~8.0 MiB` plaintext /
   `~11.2 MiB` encrypted), violating
   [ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)'s
   bounded-object rule and
   [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)'s normative
   raw-size and link-count limits. Checking one page requires fetching and
   hashing the entire manifest.
3. **First-page over-fetching on slow links:** Downloading an entire `1 MiB`
   leaf (plus a large flat manifest) just to preview a `64 KiB` first page or
   seek to a small section wastes `16x` leaf bandwidth over Tor and mobile
   links.

## Choosing a chunking algorithm and chunk size bounds

### Fixed-size blocks versus content-defined chunking (CDC)

**Content-defined chunking (CDC)** chooses chunk boundaries from the file bytes
themselves using a **rolling hash** (a fast integer fingerprint updated one
byte at a time over a fixed sliding window) rather than fixed byte offsets.
On typical non-degenerate inputs, when bytes are inserted or deleted the
rolling hash usually falls back into lockstep on unchanged bytes within one to
two chunks, leaving almost all remaining chunks untouched (though pathological
or hard-cap-dominated runs can propagate boundary shifts further, up to EOF).

We compared fixed-size chunking against three established CDC algorithms:

| Criterion | Fixed-size blocks (`64 KiB` or `1 MiB`) | Rabin fingerprinting (GF(2) polynomial) | Buzhash (cyclic polynomial) | FastCDC (64-bit Gear rolling hash + normalization, chosen) |
| --- | --- | --- | --- | --- |
| Reuse after insertion/deletion near start of file | **0%** (boundary shift rewrites 100% of subsequent chunks) | High typically (usually resynchronizes in ~1–2 chunks) | High typically (usually resynchronizes in ~1–2 chunks) | **High typically** (usually resynchronizes in ~1–2 chunks; propagation remains possible on suppressed or hard-cap runs) |
| Operations per byte & window buffer | Zero hashing | Sliding window buffer + outgoing-byte removal + GF(2) table shifts | Sliding window buffer + outgoing-byte removal + XOR/rotate | **3 wrapping `u64` ops/byte, zero sliding-window buffer** (64-bit left shift drops old bytes automatically) |
| Throughput on ordinary CPUs | Fastest | Moderate (~200–400 MB/s) | Fast (~500–900 MB/s) | **Very fast (~1.5–4 GB/s)**; skips hashing below `min_chunk_size` |
| Chunk-size variance & hard-cap rate | Zero variance | High variance (exponential tail; ~2.4% hit `4x` max cap) | High variance (exponential tail; ~2.4% hit `4x` max cap) | **Tight variance via `NC = 2` normalization** (`~5.1 × 10^-6` hit `4x` max cap) |
| Cross-language spec complexity ([ADR 0004](./0004-implementation-language-and-stored-formats.md)) | Trivial | Medium (irreducible polynomial + mod/out-table derivation) | Low-medium (window ring buffer + rotation rules) | **Very low (~30 lines of integer code + published 256-entry `u64` table)** |
| Host-visible size patterns ([ADR 0003](./0003-storage-objects-and-application-entities.md)) | Uniform leaf sizes *only* when `compression = none` | Variable chunk sizes visible to hosts | Variable chunk sizes visible to hosts | Variable chunk sizes visible to hosts (see privacy mitigations below) |

**Why FastCDC wins.** Fixed-size blocks fail Collective's core living-archive
use case: correcting one line on page 1 of a 50 MB transcription rewrites the
entire file. Among CDC algorithms, **FastCDC** (Gear rolling hash with
normalized chunking) eliminates the sliding-window byte-removal buffer required
by Rabin and Buzhash, runs several times faster on ordinary branch hardware,
uses strictly unsigned 64-bit wrapping arithmetic (`h = (h << 1) +
GEAR_TABLE[byte]`), and tightens chunk-size distribution via two-stage
normalized masks so almost no non-degenerate chunks hit the maximum-size hard
cap. Its complete core loop takes roughly 30 lines of code in Rust, Python, Go,
or C, making [ADR 0004](./0004-implementation-language-and-stored-formats.md)'s
independent-verifier requirement easy to meet.

### Chunk size targets across `direct` and `tor` links

Chunk size trades off four competing scorecard dimensions from
[ADR 0008](./0008-scorecard-for-evaluating-changes.md): **Opening Speed**
(first `64 KiB` prefix over `direct` and `tor`), **Edit Cost**
(`bytes_sent_per_edit`), **Hosting Cost** (metadata overhead and local object
index RAM), and sequential bulk throughput.

Under [ADR 0003](./0003-storage-objects-and-application-entities.md) and
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md), each
unique child edge inside an interior node stores the child's ~34-byte CID twice
(once in visible `links`, once in the payload `ObjectRef`) plus a 32-byte
`ObjectKey` when encrypted and a variable-length `byte_len` (~`80 B` per child
plaintext, ~`112 B` per child encrypted), alongside ~`80 B` of envelope, codec,
and AEAD framing per stored object.

| Metric | Small (`4 / 16 / 64 KiB`, `NC=2`) | Medium (`16 / 64 / 256 KiB`, `NC=2`, chosen) | Large (`64 / 256 / 1024 KiB`, `NC=2`) | Fixed `1 MiB` (flat list) |
| --- | --- | --- | --- | --- |
| Empirical mean / median chunk size | `~18.3 KiB` / `~18.0 KiB` | **`~73.0 KiB` / `~72.1 KiB`** | `~292 KiB` / `~288 KiB` | `1,024 KiB` (except final chunk) |
| Leaf fetches for `64 KiB` Opening Speed prefix | ~4 leaves typical (up to 16 worst-case) | **1 leaf in 82.9% of files** (typically 2 when shorter; up to 4 under v1's `16 KiB` min, fetched concurrently) | 1 leaf, but `~292 KiB` average (up to `1 MiB`) over-fetched over Tor | 1 leaf, always `1 MiB` (`16x` over-fetch) |
| Typical leaf bytes rewritten on 200 B insert (50 MB file) | `~18–36 KiB` | **`~73–146 KiB`** (illustrative; rare propagation possible) | `~292–584 KiB` (4x higher rewrite volume) | **`50.0 MB`** (100% rewrite) |
| Leaves in 500 MB scanned book | `~26,740` | **`~6,686`** | `~1,672` | `477` |
| Leaves per 500 GB branch disk | `~26.7M` (heavy local index) | **`~6.7M`** (manageable index) | `~1.7M` | `~477K` |
| Total structural + framing overhead (plaintext / encrypted) | `~0.95%` / `~1.15%` | **`~0.25%` / `~0.30%`** | `~0.06%` / `~0.08%` | `~0.01%` |

**Chosen leaf bounds (`file-chunking-v1`):**

- `MIN_CHUNK_SIZE = 16 KiB` (`16,384` bytes)
- `NORMAL_CHUNK_SIZE = 64 KiB` (`65,536` bytes; base `k = 16`)
- `MAX_CHUNK_SIZE = 256 KiB` (`262,144` bytes)
- Normalization level `NC = 2`: `MASK_S` tests **18 bits** (`p = 2^-18`) over
  lengths `[16 KiB, 64 KiB)`, and `MASK_L` tests **14 bits** (`p = 2^-14`) over
  lengths `[64 KiB, 256 KiB)`.

On high-entropy byte streams, this distribution clusters tightly around its
target: `p10 = 43.0 KiB`, `p25 = 65.6 KiB`, `p50 = 72.1 KiB`, `mean =
73.0 KiB`, `p75 = 83.2 KiB`, `p90 = 97.8 KiB`, `p95 = 108.9 KiB`, and `p99 =
134.7 KiB`. Crucially, **82.9% of chunks are at least `64 KiB`**, meaning the
very first leaf satisfies [ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s
`64 KiB` Opening Speed prefix in one leaf fetch four-fifths of the time without
downloading a 256 KiB–1 MiB blob. Meanwhile, total metadata and framing
overhead stays at roughly **0.30%** even when every object is encrypted, and
every raw leaf object stays strictly bounded well below a normative raw-object
cap (even after envelope, codec header, and AEAD framing). Sequential reads of
large files stream multiple verified chunks cleanly over
[ADR 0006](./0006-transport-independent-service-interfaces.md)'s backpressured
chunked streams so `~73 KiB` chunks never force one-chunk-per-RTT stalls.

### Small-file handling: zero-wrapper single `FileChunk` roots

We evaluated four ways to store small files (for example, a 0-byte marker, a
500-byte catalog note, or a 10 KiB single-page transcription):

1. **Direct single `FileChunk` content root (chosen):** Whenever FastCDC emits
   exactly one chunk — which holds for **100%** of files `<= 16 KiB` (including
   0-byte empty files) and **~83%** of files `<= 64 KiB` — that single
   `FileChunk` object *is* the file content root (`height = 0`, `links = []`).
   Reading a small file after opening its parent directory takes **1 fetch**,
   with zero wrapper object, zero interior node, normal leaf compression, and
   a standalone content CID usable in direct citations. Empty files built
   canonically under matching format/hash versions with `compression = none`
   and `encryption = none` deduplicate to one canonical ~50-byte `FileChunk`.
2. **Inlining small files (e.g., `<= 4 KiB`) inside directory entries
   (rejected):** Saves one fetch when reading a tiny file right after its
   directory, *but* bloats directory nodes — which hold `ObjectRef::Keyed`
   capabilities and default to `compression = none` when encrypted
   ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md))
   — multiplies directory split churn when one small file is edited, prevents
   standalone file citations, and couples file payload handling into directory
   schemas. Over Tor, pipelined or batched prefetching over
   [ADR 0006](./0006-transport-independent-service-interfaces.md) chunked
   streams achieves the same round-trip savings without embedding file bytes in
   directories.
3. **Wrapping every file in a `File { attributes, body }` object with inline
   small payloads (rejected):** Still takes 1 fetch after directory lookup for
   small files (no faster than option 1), while adding a permanent extra hop
   (`Directory -> File -> FileNode root -> ...`, +1 Tor RTT) to every large
   file — unless `File` embeds the root's child table, which then forces
   rewriting the root node on `chmod`/`touch` and breaks cross-file content
   deduplication across differing timestamps.
4. **Always wrapping 1-chunk files in a 1-child `FileNode` (rejected):** Pays
   an extra object, extra metadata, and an extra Tor round trip on every small
   file for no benefit.

## Bounded multi-level file Merkle trees and attribute separation

### Comparing tree structures for large files

Once a file spans two or more `FileChunk` leaves, those leaves must be
organized into bounded interior nodes (`FileNode`). We compared four designs:

| Criterion | Flat block list | Fixed-fanout balanced Merkle tree (arity `128`) | Mutable / unbalanced rope or B-tree | Content-defined Prolly-style file tree (chosen) |
| --- | --- | --- | --- | --- |
| Bounded object size & link count ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md), [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)) | **Fails** (`100 GiB` -> `102K` entries in 1 object) | Yes | Yes | **Yes** (hard cap `<= 512` children/node) |
| `O(log N)` random byte-range seeks | Fetches entire list first | Yes | Yes (if depth stays balanced) | **Yes** (uniform height `<= 8`) |
| History-independent tree shape (canonical builds) | Yes (for same chunks) | Yes (for same chunks) | **No** (tree shape depends on edit history, breaking deduplication) | **Yes** (tree shape depends strictly on child sequence under canonical builds) |
| Interior nodes rewritten when 1 chunk splits into 2 near start of 500 MB file | 1 giant object | **All ~53 Level-1 nodes** (index shift cascades across the entire level!) | 1 node per level | **~1 node per level typical** (content-defined boundaries usually resynchronize locally; rare cascades remain possible) |
| Offline partial-shard edits ([ADR 0001](./0001-decentralized-local-first-storage.md)) | Requires entire list | Rewriting shifted nodes requires reading every Level-1 node in the file | Local, but breaks history independence | **Typically local** (usually resynchronizes within 1–2 interior nodes so untouched subtrees stay un-fetched; completing a canonical rebuild requires neighboring nodes if shifts propagate past retained objects) |

**Why a content-defined Prolly-style tree wins.** A fixed-fanout tree groups
leaves strictly by position (`[0..127]`, `[128..255]`, ...). Even with FastCDC
leaves, if an insertion near the start of a 500 MB book turns one leaf into two
leaves, every subsequent leaf index shifts by `+1` — rewriting **every single
Level-1 interior node** across the entire 500 MB file (~500–750 KiB of
unnecessary rewrites, and tens of megabytes on a 50 GiB archive!). A
**Prolly-style tree** (a probabilistic B-tree whose interior node boundaries
are determined by hashing each child entry rather than counting fixed slots)
applies the exact same content-defined resynchronization idea to interior
levels: two independent writers performing a full canonical build under
matching splitting profile, format/hash versions, and uncompressed plaintext
prerequisites produce the exact same tree and root CID, while inserting or
deleting chunks near the front of a huge file typically rewrites only `~1`
interior node per level (though rare boundary cascades remain possible when a
new cut lands within `min_fanout` entries of an existing boundary, shifts a
prior `NODE_MASK_L`-only boundary below `normal_fanout` into `NODE_MASK_S`, or
hits `max_fanout`).

### Tree geometry, fan-out bounds, and height scaling

`file-chunking-v1` builds `FileNode` levels bottom-up from Level 0 (`FileChunk`
leaves) until a level contains exactly one node:

- `MIN_FANOUT = 32` children (non-trailing nodes at any level)
- `NORMAL_FANOUT = 128` children (base `k = 7`)
- `MAX_FANOUT = 512` children (hard structural ceiling)
- Normalization level `NC = 2`: `NODE_MASK_S` tests **9 bits** (`p = 2^-9`) for
  entry counts `[32, 128)`, and `NODE_MASK_L` tests **5 bits** (`p = 2^-5`) for
  entry counts `[128, 512)`, with `(NODE_MASK_S & NODE_MASK_L) == NODE_MASK_L`.
- Empirical mean fan-out: **`~145.1` children** per interior node, with hard-cap
  probability `~4.2 × 10^-6` (over `5,500x` lower than an unnormalized 7-bit
  mask's `2.3%` hard-cap rate).
- `MAX_TREE_HEIGHT = 8` (hard reader ceiling; even at worst-case `min_fanout =
  32` and `min_chunk_size = 16 KiB`, height 8 exceeds `16 PiB`).

Like FastCDC's final trailing chunk, the final right-edge `FileNode` of a
multi-node level may hold `1 ..= 512` children so building streams in one pass
with `O(height)` memory and appending to a file reuses every earlier finalized
node unchanged. The **root** `FileNode` always holds `2 ..= 512` children
(because a level with 1 node terminates the build immediately), preventing
redundant unary root wrappers. Every root-to-leaf path has identical length
(`height + 1` objects):

| File size | Typical leaves (`~73 KiB` mean) | Typical Level-1 `FileNode`s (`~145` mean) | Typical Level-2 `FileNode`s | Typical Level-3 `FileNode`s | Typical tree height `H` | Typical path depth (`H + 1`) |
| --- | --- | --- | --- | --- | --- | --- |
| `0 B` – `16 KiB` (100% of files; ~83% up to `64 KiB`) | `1` | `0` | `0` | `0` | `0` | **`1`** |
| `5 MB` | `~69` | `1` | `0` | `0` | `1` | **`2`** |
| `50 MB` transcription | `~669` | `~5` | `1` (root, ~5 entries) | `0` | `2` | **`3`** |
| `500 MB` scanned book | `~6,686` | `~47` | `1` (root, ~47 entries) | `0` | `2` | **`3`** |
| `10 GiB` dataset | `~143,582` | `~990` | `~7` | `1` (root, ~7 entries) | `3` | **`4`** |
| `100 GiB` archive | `~1,435,815` | `~9,896` | `~69` | `1` (root, ~69 entries) | `3` | **`4`** |

*(The heights above reflect typical mean chunk sizes and fan-out; under
`file-chunking-v1`'s minimum bounds of `16 KiB` leaves and `32` children per
non-trailing node, structural height can be higher — for example, up to `H = 5`
on a `100 GiB` file — always capped by `MAX_TREE_HEIGHT = 8`.)*

At mean fan-out `~145`, an interior `FileNode` is **`~11.4 KiB`** plaintext or
**`~15.9 KiB`** encrypted (`~40 KiB` plaintext / `~58 KiB` encrypted even at
the 512-child hard cap) — compact enough to fetch in one packet burst while
half the rewrite size of a `256`-fan-out node, with the exact same typical
height (`H = 2`) for a 500 MB book and (`H = 3`) for a 100 GiB file.

```text
DirectoryEntry (in parent directory object; companion ADR)
  ├── name: "town-history-scans.pdf"
  ├── attributes: mode, optional mtime, cached byte_len = 500,000,000
  └── content: ObjectRef
        └──► FileNode (height = 2, total_byte_len = 500,000,000)
               ├── links: [sorted unique bare CIDs of ~47 L1 nodes]
               └── entries (~47 × { ObjectRef, byte_len }):
                     ├── [0]  ──► FileNode (height = 1, ~10.6 MiB)
                     │              ├── links: [unique CIDs of ~145 leaves]
                     │              └── entries: [Leaf 0, ..., Leaf 144]
                     │                    └── Leaf 0: FileChunk (height = 0,
                     │                                links = [], ~73 KiB)
                     ├── ...
                     └── [23] ──► FileNode (height = 1, covers byte 250 MB)
                                    └── entries: [..., Leaf 3343, ...]
```

### Per-child `byte_len` versus cumulative offsets

Each `ChildEntry` in a `FileNode` stores the child's own **`byte_len: u64`**
(exact uncompressed logical byte span of that child subtree) rather than a
cumulative end offset from byte `0` of the node:

- **Direct verification:** Descending into a child immediately checks
  `child.actual_byte_len == entry.byte_len` with zero subtraction.
- **Compact canonical integers:** Leaf `byte_len` values (~`64–256 KiB`) encode
  in 3 varint bytes instead of 5–8 bytes for multi-gigabyte cumulative offsets.
- **Eliminates ordering faults:** A writer cannot construct non-monotonic
  cumulative offsets inside one `FileNode`.
- **Instant in-memory lookup:** Because a `FileNode` has at most `512` entries,
  the reader validates `byte_len >= 1`, accumulates checked prefix sums during
  decode (confirming `sum == total_byte_len`), and binary-searches the prefix
  table in nanoseconds — delivering **`O(log N)` remote object fetches** across
  the tree.

### Separating pure file content from filesystem attributes

Keeping `FileChunk` and `FileNode` strictly free of filenames, POSIX `mode`
bits, and `mtime` timestamps while placing per-entry attributes plus a cached
`byte_len` on the referencing directory entry solves four problems at once:

1. **Zero extra indirection hop:** Opening a file moves directly from the
   directory entry to the `FileContent` root (`1` fetch for single-chunk small
   files; `3` sequential hops — `3` objects in the common single-leaf case, up
   to `6` objects for a `64 KiB` prefix — on a typical height-`2` 500 MB book,
   or `4` sequential hops and up to `7` prefix / `10` boundary-crossing seek
   objects at `file-chunking-v1`'s height-`3` structural ceiling for 500 MB),
   avoiding a `+1` Tor RTT wrapper on every open.
2. **Metadata touches never rewrite content trees:** Running `chmod`, `touch`,
   or renaming a 500 MB book updates only the parent directory entry — reusing
   the entire `FileContent` tree CID unchanged.
3. **Zero file fetches for `ls -l` / `stat()`:** Mounting a 50 TB library via
   `collective mount`
   ([ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md)) serves
   directory listings and file sizes straight from directory nodes without
   fetching any file objects. When a reader later opens the file, it verifies
   `directory_entry.byte_len == content_root.byte_len` (flagging any writer
   discrepancy).
4. **Cross-file content deduplication and standalone citations:** Differing
   filenames, POSIX modes, or scan timestamps do not themselves affect content
   identity. Two branches archiving identical books therefore produce the exact
   same `FileContent` root CID whenever both satisfy the canonical-build
   prerequisites defined in
   [How splitting parameters evolve without invalidating historical citations](#how-splitting-parameters-evolve-without-invalidating-historical-citations)
   (a full canonical build under the same splitting profile, CID version, hash
   algorithm, envelope/payload-codec/entity format versions, canonical
   serializer, and `compression = none`, `encryption = none`), and a researcher
   can cite a standalone file by its pure `FileContent` CID without dragging
   along OS metadata.

### Reader structural validation invariants and fault attribution

After passing [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)'s
six-step verification and decoding pipeline (CID hash -> envelope -> payload
codec -> key/AEAD -> bounded decompression -> entity decode), every reader
enforces five structural invariants on file objects:

1. **Bounded height:** `FileNode.height` satisfies `1 <= height <=
   MAX_TREE_HEIGHT` (`8`).
2. **Bounded arity:** `FileNode.entries.len()` satisfies `1 <= len <=
   MAX_FANOUT` (`512`), and a root `FileNode` satisfies `len >= 2`.
3. **Strictly positive child spans and exact total:** Every `ChildEntry` in a
   `FileNode` has `byte_len >= 1`, and checked `u64` summation of all
   `entry.byte_len` values equals `FileNode.total_byte_len` without overflow.
   (Only a standalone height-0 `FileChunk` may carry `0` bytes to represent an
   empty file.)
4. **Uniform child height and length agreement:** When descending into a child
   of a `FileNode` at height `h`, if `h == 1` the child must decode as a
   `FileChunk` whose byte length equals `entry.byte_len`; if `h > 1` the child
   must decode as a `FileNode` with `child.height == h - 1` and
   `child.total_byte_len == entry.byte_len`.
5. **Link set equality and duplicate-reference consistency:** Visible `links`
   equals the sorted unique set of bare CIDs in `entries`, and any CID
   appearing multiple times in `entries` carries the exact same `ObjectRef`
   variant and `ObjectKey`.

Per [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md), because
Step 1 already verified the raw bytes against the requested CID, violating any
of these invariants implicates the **object's writer** — never the peer that
served the bytes — and must never trigger
[ADR 0006](./0006-transport-independent-service-interfaces.md) peer penalties.

## Interaction with ADR 0003 links, duplicate chunks, and ADR 0009/0010 codecs

### The duplicate-chunk edge case under ADR 0003

Real library files routinely contain repeated identical regions: blank
separator pages in a scanned book, repeated boilerplate headers, or megabytes
of `0x00` padding in uncompressed TIFF scans and archival disk images. Under
[ADR 0003](./0003-storage-objects-and-application-entities.md), visible `links`
in an object envelope **must be sorted in unsigned-byte lexicographic order and
strictly duplicate-free**, so a faulty envelope listing the same CID twice is
rejected by hosts at Step 2.

Suppose a plaintext public scanned book contains two identical blank separator
pages at logical indices `4` (byte offset `280 KiB`) and `91` (byte offset
`6.2 MiB`). Both chunk identically and, when encoded with matching codec
settings (for example, `compression = none`, `encryption = none`, or
deterministic single-writer compression), serialize to the exact same stored
bytes and CID `C_blank`:

```text
FileNode (height = 1, 145 logical child entries, 144 unique child CIDs)
  ├── Visible envelope (ADR 0003: sorted, strictly duplicate-free)
  │     └── links = [..., C_blank, ...]     <-- 144 CIDs (C_blank listed ONCE)
  └── Opaque payload (logical file byte order)
        └── entries = [
              [0]  { Public(C_0),     byte_len = 74,102 },
              ...
              [4]  { Public(C_blank), byte_len = 65,536 },  <-- offset 280 KiB
              ...
              [91] { Public(C_blank), byte_len = 65,536 },  <-- offset 6.2 MiB
              ...
            ]                               <-- 145 entries (listed TWICE)
```

This creates four concrete rules for writers, hosts, and readers:

1. **Writer deduplication:** Build `links` by collecting the unique bare CIDs
   from `entries` into an ordered set (`BTreeSet<Cid>`, sorted in unsigned-byte
   lexicographic order of canonical binary CID encodings). `links.len() <
   entries.len()` is normal and expected whenever chunks repeat.
2. **Host behavior:** Hosts store, verify, replicate, and flush `C_blank`
   **once**, accurately report a complete copy once `C_blank` is durable, and
   retain `C_blank` while any parent `FileNode` links to it.
3. **Reader set-equality and key-consistency validation:** At Step 6, readers
   verify `unique_cids(entries) == links` (set equality, **never**
   `entries.len() == links.len()`). When a `Cid` repeats inside `entries`, the
   reader also verifies that every occurrence uses the **exact same `ObjectRef`
   variant and identical `ObjectKey`** — immediately catching a faulty writer
   that pairs one CID with conflicting keys or mixes `Public` and `Keyed`
   references.
4. **Encrypted files and duplicate interior nodes:**
   - Under [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
     default fresh random per-object keys, two freshly written identical blank
     pages receive distinct random keys and nonces, producing distinct
     ciphertexts and distinct CIDs (`C_blank_1 != C_blank_2`), which also
     avoids exposing intra-file repetition to hosts. Even in encrypted files,
     duplicate CIDs legitimately arise when a writer copies an existing
     `ObjectRef::Keyed` or when a collection opts into epoch-scoped convergent
     encryption ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
   - The exact same deduplication applies to **interior `FileNode`s**: if a
     sparse 10 GiB file contains gigabytes of `0x00` bytes, repeated identical
     `256 KiB` zero leaves collapse to one leaf CID `C_zero`, and repeated
     identical Level-1 `FileNode`s pointing to `[C_zero, ...]` collapse to one
     Level-1 CID `N_zero`, storing the entire sparse region in a few kilobytes
     while preserving exact `O(log N)` byte-offset seeks across all 10 GiB.

### Codec and capability defaults (`FileChunk` versus `FileNode`)

Following [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md),
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md), and
[ADR 0012](./0012-threat-model-and-privacy-goals.md):

- **`FileNode` (interior tree nodes):** Selects each child's `ObjectRef`
  variant strictly according to whether that referenced child object is
  encrypted — keeping network admission and publication posture separate from
  content encryption:
  - Use **`ObjectRef::Public`** when the child object is unencrypted
    (`encryption = none`, such as plaintext public datasets on Public Commons).
  - Use **`ObjectRef::Keyed`** whenever the child object is encrypted
    (`encryption != none`), which covers **both**
    [ADR 0012](./0012-threat-model-and-privacy-goals.md)'s
    **capability-encrypted public datasets** on Public Commons and **encrypted
    private datasets** in Private Communities.
  - When encrypted, writers default to **`compression = none`** on `FileNode`
    objects to prevent compression-length side channels over key-bearing
    metadata nodes (and because random `Cid` + `ObjectKey` pairs are mostly
    incompressible anyway). AEAD binds `envelope_version || links ||
    payload_codec` as associated data.
- **`FileChunk` (leaf data chunks):** Declares `links = []` and carries raw
  file bytes. Writers compress leaf chunks normally — and may adaptively set
  `compression = none` per chunk on pre-compressed media (such as JPEG page
  scans or compressed PDF streams) without changing readers.
- **Mixed codecs and hashes in one file:** Because each object carries its own
  `payload_codec` and each `ChildEntry` carries a self-describing `Cid`, an
  edited book can mix older `comp-1` or `H1` chunks with newly written `comp-2`
  or `H2` chunks inside the exact same `FileNode` without rewriting unchanged
  leaves ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)).

## Three library walkthroughs

All three walkthroughs assume `file-chunking-v1` (`16 / 64 / 256 KiB` FastCDC
`NC = 2`, mean `~73.0 KiB`; `32 / 128 / 512` Prolly tree `NC = 2`, mean `~145`
children; ~`80 B`/entry plaintext, ~`112 B`/entry encrypted). Decimal file
sizes are given alongside binary equivalents (`500 MB = 500,000,000 B ≈
476.8 MiB`; `50 MB = 50,000,000 B ≈ 47.7 MiB`). For any byte-range read
`[offset, offset + len)`, readers compute child byte spans from each decoded
`FileNode`'s `byte_len` entries, select **every** child whose span intersects
the requested range, and fetch all intersecting children at that level
concurrently (or in one batched stream) where possible.

### 1. Reading page 1 (first `64 KiB`) of a 500 MB scanned book over Tor

A branch librarian opens a 500 MB scanned book (typically `~6,686` `FileChunk`
leaves, `~47` Level-1 `FileNode`s, and `1` Level-2 root `FileNode` with `~47`
entries; illustrated typical tree height `H = 2`) over a high-latency Tor-like
link:

1. **Directory lookup (already fetched when browsing the catalog):** The
   directory entry supplies `content = ObjectRef(Root_L2)` and cached
   `byte_len = 500,000,000`.
2. **Hop 1 — Fetch root `FileNode` (`Root_L2`):** `~3.8 KiB` plaintext /
   `~5.2 KiB` encrypted. Verify CID, decode ~47 entries, confirm
   `total_byte_len == 500,000,000`, and select every child whose byte span
   intersects `[0, 65_536)`. Under `file-chunking-v1`, every non-trailing
   Level-1 node spans at least `32 × 16 KiB = 512 KiB`, so entry `0` (`L1_0`,
   typically covering `[0 .. ~10.6 MiB)`) covers the entire `64 KiB` prefix.
   *(If a chunker-agnostic reader opens a non-v1 tree whose `L1_0` spans fewer
   than `64 KiB`, it selects and fetches every intersecting Level-1 node
   concurrently at Hop 2.)*
3. **Hop 2 — Fetch intersecting Level-1 `FileNode` (`L1_0`):** `~11.4 KiB`
   plaintext / `~15.9 KiB` encrypted. Verify CID, confirm `height == 1` and
   `total_byte_len == entry[0].byte_len`, compute leaf byte spans from
   `L1_0.entries`, and select every leaf whose span intersects `[0, 65_536)`.
4. **Hop 3 — Fetch intersecting leaf chunks concurrently (conditional on
   `H = 2`):**
   - **Common case (82.9% of high-entropy files, conditional on `H = 2`):**
     `Leaf_0.byte_len >= 65,536` (`~73 KiB` average). One leaf fetch delivers
     the entire verified `64 KiB` prefix. Total transferred: **3 objects**,
     **`~88 KiB` plaintext / `~94 KiB` encrypted**, in **3 sequential hops**.
   - **Short first-chunk case (17.1% of files, conditional on `H = 2`):**
     `Leaf_0.byte_len` is between `16 KiB` and `63.9 KiB`. Because `L1_0`
     already lists every child's `byte_len`, the reader selects every leaf
     intersecting `[0, 65_536)` upfront and fetches them concurrently (or in
     one batched stream): **typically 2 leaves** (**4 objects**,
     `~105–145 KiB`), and up to **4 leaves** (**6 objects**) in the
     height-`2` worst case of four consecutive `16 KiB` chunks — still in **3
     sequential hops** (`H + 1`), never serializing leaf fetches.
   - **`file-chunking-v1` 500 MB structural worst case (`H = 3`):** Because
     `500,000,000 B` exceeds `H = 3`'s minimum (`32^2 × 16 KiB + 1 B =
     16 MiB + 1 B`) but is strictly below `H = 4`'s minimum (`32^3 × 16 KiB +
     1 B = 512 MiB + 1 B`), a `file-chunking-v1` 500 MB tree has a structural
     height ceiling of **`H = 3`** (for example, `64` Level-1 nodes grouped
     into two `32`-child Level-2 nodes beneath a Level-3 root). Because every
     non-trailing Level-2 node spans at least `32 × 512 KiB = 16 MiB` and every
     non-trailing Level-1 node spans at least `512 KiB`, `[0, 65_536)` still
     stays inside entry `0` at every interior level (`Root_L3 -> L2_0 -> L1_0
     -> leaf(ves)`): **4 sequential hops** (`H + 1 = 4`), fetching **4
     objects** in the common single-leaf case and up to **7 objects**
     (`Root_L3` + `L2_0` + `L1_0` + `4` consecutive `16 KiB` leaves) in the
     `file-chunking-v1` 500 MB structural worst case.

**Comparison with a flat `1 MiB` block list:** A flat `1 MiB` file object for
500 MB takes 2 sequential hops (`File` manifest `~37–52 KiB` + `1 MiB` leaf =
`~1,060–1,076 KiB`), paying **`~7–12x` more wire bytes** compared to typical
`file-chunking-v1` prefix fetches (`~88–145 KiB`) over bandwidth-constrained
Tor circuits just to verify `64 KiB` — and fails outright at 100 GiB where the
flat manifest grows to `8–11 MiB`. On cold unbatched Tor fetches,
`file-chunking-v1` trades one extra sequential RTT (typically 3 hops instead of
2; 4 hops at `H = 3`) for bounded objects and much smaller transfer; warm
keep-alive connections and batched prefix streams over
[ADR 0006](./0006-transport-independent-service-interfaces.md) mitigate extra
hops when a peer already holds the file prefix.

### 2. Seeking to an interior page at byte offset `250 MB` (`O(log N)` fetches)

The librarian jumps straight to an interior page at byte offset `250,000,000`
(`read(offset = 250_000_000, len = 65_536)`) inside the same 500 MB book
(illustrated typical height `H = 2`):

1. **Hop 1 — Root `FileNode` (`Root_L2`, `~3.8–5.2 KiB`; 0 fetches if already
   cached from page 1):** Prefix-sum lookup over the `~47` entries selects
   every Level-1 child whose span intersects `[250_000_000, 250_065_536)`.
   Typically this is a single node `L1_23` (say covering `[243,900,000 ..
   254,500,000)` -> relative offset `6,100,000`), leaving the other 46 Level-1
   subtrees untouched; if the `64 KiB` window straddles a Level-1 boundary, the
   reader selects **both adjacent Level-1 nodes** (`L1_23` and `L1_24`) and
   fetches them concurrently in Hop 2.
2. **Hop 2 — Intersecting Level-1 `FileNode`(s) (`~11.4–15.9 KiB` each):**
   Verify each node's CID, `height == 1`, and `total_byte_len`. Prefix-sum
   lookup over each node's `byte_len` table selects every leaf whose byte span
   intersects `[250_000_000, 250_065_536)` — typically **1 leaf** (`Leaf_3343`)
   or **2 leaves** (`Leaf_3343` and `Leaf_3344` if straddling one chunk
   boundary), and up to **5 leaves** in the `file-chunking-v1` worst case for
   an unaligned `64 KiB` read (for example, trailing bytes of one leaf, three
   consecutive `16 KiB` leaves, and leading bytes of a fifth leaf). All
   selected leaves fetch concurrently in Hop 3, leaving the other `~6,681–6,685`
   leaves untouched.
3. **Hop 3 — Intersecting leaf `FileChunk`(s):** Verify each CID,
   decrypt/decompress, check `actual_byte_len == entry.byte_len`, and
   concatenate the exact `65,536` requested bytes.

Total work for the 500 MB example:

- **Conditional on the illustrated height-2 (`H = 2`) tree:** **`H + 1 = 3`
  sequential hops (`O(log_{145} N)` typical)** cold — or **2 hops** when
  `Root_L2` is cached — typically fetching **3–4 objects** (`~90–160 KiB`) in
  the single-subtree case, and up to **8 objects** cold in the `H = 2` worst
  case (root + `2` adjacent Level-1 nodes + `5` leaves when an unaligned
  `64 KiB` window crosses a Level-1 boundary across three consecutive `16 KiB`
  chunks), instead of scanning `250 MB`.
- **`file-chunking-v1` 500 MB structural worst case (`H = 3`, including
  higher-level crossings):** Because every non-trailing interior node at level
  `L >= 1` spans at least `32^L × 16 KiB >= 512 KiB > 64 KiB`, an unaligned
  `64 KiB` seek can cross at most one boundary (touching at most `2` adjacent
  nodes) at each lower interior level `H - 1` down to `1` and at most `5`
  leaves at Level 0, giving a `file-chunking-v1` structural upper bound of
  **`1 + 2(H - 1) + 5` objects in `H + 1` sequential hops** for any `H >= 1`.
  For a 500 MB book reaching `file-chunking-v1`'s structural height ceiling of
  `H = 3` (for example, `64` Level-1 nodes grouped into two `32`-child Level-2
  nodes beneath a Level-3 root), a `64 KiB` read crossing that Level-2 boundary
  fetches **`1` root (`Root_L3`) + `2` adjacent Level-2 nodes + `2` adjacent
  Level-1 nodes + up to `5` leaves = up to `10` objects in `4` sequential
  hops** (or `3` hops when `Root_L3` is cached).
- **Scaling to 100 GiB:** On a 100 GiB file (`~1.44M` leaves typical), a random
  `64 KiB` seek **typically** takes **4 sequential hops** (`H = 3`; up to `10`
  objects on a Level-2 boundary crossing); under `file-chunking-v1`'s
  structural minimums (`16 KiB` leaves, `32` children per non-trailing node),
  height can reach `H = 5` (`6` sequential hops, up to `1 + 2(4) + 5 = 14`
  objects on a Level-4 boundary crossing), and all valid trees are structurally
  bounded at `MAX_TREE_HEIGHT = 8` (`9` hops; up to `20` objects under
  `file-chunking-v1` minimums).

### 3. Inserting a 200-byte correction near the start of a 50 MB transcription

A volunteer inserts a 200-byte historical footnote at byte offset `10,000` near
the start of a 50 MB (`50,000,000 B`) transcription (typically `~669` leaves,
`~5` Level-1 `FileNode`s, `1` Level-2 root `FileNode` with `~5` entries):

- **Illustrative leaf resynchronization (typical cases and exact assumptions):**
  FastCDC re-chunks from the start of `Leaf_0` through the inserted 200 bytes.
  Because `(MASK_S & MASK_L) == MASK_L`, a **forward-pivot** shift (an original
  `MASK_S` cut pushed across `64 KiB` into `MASK_L`) still matches — but a
  **reverse-pivot** shift (an original `MASK_L`-only cut moved below `64 KiB`
  into the stricter 18-bit `MASK_S`) generally **fails** to match. Suppose
  `Leaf_0` originally ended at a `MASK_L` cut at byte `72,000` (`~70.3 KiB`)
  and `Leaf_1` originally ended at a `MASK_L` cut at byte `145,000`
  (`73,000 B`, `~71.3 KiB`):
  - *1-leaf rewrite (no earlier match):* The shifted boundary at `72,200` stays
    in `[65,536, 262,144)` (tested under `MASK_L`). Provided no new `MASK_S` or
    `MASK_L` match triggers earlier in `[16,384 .. 72,200)`, FastCDC
    resynchronizes at byte `72,200`, rewriting **1 leaf chunk** (`Leaf_0'`,
    `72,200 B ≈ 70.5 KiB`), leaving leaves `1..668` (`~99.85%` of the file)
    unchanged with **`+0` entry-count change** in `L1_0`.
  - *2-leaf split within `Leaf_0` (`+1` entry in `L1_0`):* If a new earlier cut
    triggers at offset `c` (for example, `c = 16,400`), FastCDC resynchronizes
    at `72,200` **only if** (a) `72,200 - c >= 16,384`, (b) no intervening cut
    occurs in `(c, 72,200)`, **and** (c) the 64-byte window at `72,200`
    satisfies the mask applicable to the post-cut length `72,200 - c` (here
    `55,800 < 65,536`, requiring the stricter 18-bit `MASK_S`, not merely
    `MASK_L`). When all three conditions hold, `Leaf_0` splits into **2 leaves
    totaling `72,200 B` (`~70.5 KiB`)**, leaving leaves `1..668` (`~99.85%`)
    unchanged and growing `L1_0` by **`+1` entry**.
  - *2-leaf reverse-pivot resynchronization at `Leaf_1`'s boundary (`+0` net
    entries in `L1_0`):* More commonly after an earlier cut at `c = 16,400`,
    `72,200` matches `MASK_L` only and fails `MASK_S` at length `55,800`, so
    FastCDC scans past `72,200`. Provided no intervening cut occurs before
    `Leaf_1`'s shifted boundary at `145,200`, the candidate length
    `145,200 - 16,400 = 128,800` is back in `[65,536, 262,144)`, so `145,200`
    is tested under `MASK_L` and matches — replacing `Leaf_0` and `Leaf_1` with
    **2 new leaves totaling `145,200 B` (`~141.8 KiB`)**, leaving leaves
    `2..668` (`~99.7%` of the file) unchanged with **`+0` net entry-count
    change** in `L1_0`.
- **Illustrative interior Prolly resynchronization (and equivalent mask
  conditions):** Updating the initial entries in `L1_0` changes `L1_0`
  (`~11.4–15.9 KiB`) and `Root_L2` (`~0.5–0.6 KiB`).
  - In the `+0`-net-entry cases (the 1-leaf rewrite and the 2-for-2
    reverse-pivot replacement), all modified entries sit at indices `1..=2`
    (below `MIN_FANOUT = 32`, where no split predicate runs), so every
    subsequent entry keeps its exact original CID and index and `L1_0`
    resynchronizes at its original right boundary, leaving the other **4
    Level-1 nodes untouched**.
  - In the `+1`-entry split case (`L1_0` grows from `c_0` to `c_0 + 1`
    entries), `L1_0` resynchronizes at its original right boundary `X` as a
    single rewritten Level-1 node provided (a) `c_0 + 1 <= MAX_FANOUT` (`512`)
    and (b) no shifted entry triggers a new earlier cut (such as an entry
    shifting from index `31` to `32` matching `NODE_MASK_S`, or from `127` to
    `128` matching `NODE_MASK_L`). If an earlier cut does occur at `c_new`,
    regrouping still resynchronizes at `X` (splitting `L1_0` into `2` Level-1
    nodes while leaving the other **4 Level-1 nodes untouched**) only if no
    further intervening cut occurs before `X`, `(c_0 + 1) - c_new >=
    MIN_FANOUT`, and `X`'s `split_hash` satisfies the mask applicable at its
    post-cut index `(c_0 + 1) - c_new` (requiring the stricter 9-bit
    `NODE_MASK_S` if `(c_0 + 1) - c_new < 128`, or `NODE_MASK_L` if `>= 128`).
- **Why resynchronization is typical rather than guaranteed:** Neither FastCDC
  nor Prolly grouping guarantees resynchronization within two chunks or one
  interior node. The bit-subset masks do **not** prevent (a) an earlier cut
  whose `MIN_CHUNK_SIZE` / `MIN_FANOUT` skip steps past the shifted original
  boundary (for example, a new cut near byte `65,536` leaving fewer than
  `16,384` bytes before `72,200`), (b) **reverse-pivot mask tightening** (a new
  earlier cut or deletion moving a `MASK_L`-only leaf boundary below `65,536`
  into `MASK_S`, or a `NODE_MASK_L`-only interior boundary below `128` entries
  into `NODE_MASK_S`), or (c) forced hard-cap cuts (`256 KiB` / `MAX_FANOUT =
  512`). On low-entropy or zero-filled runs, or under successive suppressions
  and reverse-pivot misses, boundary displacement can propagate through EOF and
  across all remaining interior `FileNode`s.
- **Offline staging versus completing a canonical rebuild
  ([ADR 0001](./0001-decentralized-local-first-storage.md)):** A branch holding
  only the root, `L1_0`, and the first few leaves can always **stage** this
  local edit offline (recording the user's change in a working draft without
  peers). Completing a **canonical `file-chunking-v1` rebuild** offline also
  succeeds without fetching the remaining `~49.8 MB` whenever leaf re-chunking
  and Prolly re-grouping resynchronize within the locally retained prefix (the
  typical cases above). If boundary shifts propagate past locally retained
  leaves or `FileNode`s, the branch cannot compute the canonical post-edit
  boundaries offline and must fetch the required neighboring objects when peers
  are reachable before finishing a canonical rebuild.

| Metric for 200-byte insert at offset `10,000` in 50 MB file | Fixed `1 MiB` offsets + flat block list | Fixed `64 KiB` offsets + balanced tree (`arity = 128`) | FastCDC + fixed-fanout tree (`arity = 128`, illustrative `+1`-entry split within `Leaf_0`) | FastCDC + Prolly tree (`file-chunking-v1`, chosen; illustrative typical cases*) |
| --- | --- | --- | --- | --- |
| Leaf chunks rewritten | **48 / 48 (100%)** | **763 / 763 (100%)** | 2 / ~670 (`~70.5 KiB`; leaves `1..668` reused) | **1 leaf** (`~70.5 KiB`, `~99.85%` reused) no-earlier-match; **2 leaves** (`~70.5 KiB`, `+1` entry, `~99.85%` reused) split within `Leaf_0`; or **2 leaves** (`~141.8 KiB`, `+0` net entries, `~99.7%` reused) reverse-pivot resync at `Leaf_1` |
| Interior / file metadata objects rewritten | 1 flat object (`~4–5 KiB`) | 7 nodes (`~62–87 KiB`) | **All 6 L1 nodes + root** (`~53–74 KiB`; on 500 MB: all ~53 L1 nodes) | **1 L1 node + root** (`~12–16.5 KiB`; typically ~1 L1 node even on 500 MB) |
| Total objects rewritten | **49 objects** | **770 objects** | 9 objects | **3 objects** (1-leaf) / **4 objects** (either 2-leaf case) |
| Estimated uncompressed file-object rewrite volume | **`~50.0 MB`** | **`~50.1 MB`** | `~124–145 KiB` | **`~82–87 KiB`** (1-leaf or 2-leaf split within `Leaf_0`, `>550x` less file-object volume) / **`~154–159 KiB`** (2-leaf reverse-pivot resync at `Leaf_1`, `~300x` less) |

*\*Illustrative typical counts assume local resynchronization; pathological
inputs or repeated hard-cap runs can propagate rewrites up to the remainder of
the file and tree. The bottom row estimates **local uncompressed file-object
rewrite volume** only — it is **not**
[ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s `bytes_sent_per_edit`,
which measures total honest-host `PeerTransport` `tx` wire bytes from commit
until `k_target` durable copies exist (including control chatter, framing,
compression/encryption, directory/root updates, and multi-replica propagation).
Actual wire-traffic savings are established only by running the ADR 0008 edit
propagation benchmark.*

## Determinism, language-independent specification, and parameter evolution

### Exact integer rules for `file-chunking-v1`

To guarantee bit-for-bit identical chunk boundaries, tree shapes, and root CIDs
across Rust and independent second-language implementations
([ADR 0004](./0004-implementation-language-and-stored-formats.md)) and inside
Collective's `#![no_std]` + `alloc` format layer
([ADR 0007](./0007-workspace-layout-and-dependency-rules.md)),
`file-chunking-v1` uses **zero floating-point arithmetic, zero platform word
size (`usize`) dependence, zero `HashMap`, zero wall clocks, and zero ambient
randomness**. Every offset, length, and rolling hash is an unsigned 64-bit
integer (`u64`) using wrapping two's-complement arithmetic (`mod 2^64`), and
every byte is an unsigned 8-bit integer (`u8`):

1. **Published constant table and strict bit-subset masks (`spec/formats/`):**
   - `GEAR_TABLE: [u64; 256]`: derived once from a published nothing-up-my-sleeve
     cryptographic counter seed and committed verbatim as 256 64-bit hex
     literals so implementations never re-derive it.
   - Leaf masks `MASK_S` (18 set bits) and `MASK_L` (14 set bits) and interior
     node masks `NODE_MASK_S` (9 set bits) and `NODE_MASK_L` (5 set bits),
     published verbatim in hex and satisfying `(MASK_S & MASK_L) == MASK_L` and
     `(NODE_MASK_S & NODE_MASK_L) == NODE_MASK_L`.
2. **Exact FastCDC leaf-boundary rule on byte sequence `data[0..N]`:**
   - **Empty file (checked once before looping):** If `N == 0`, emit one empty
     `FileChunk` (`b""`) and **terminate** (never enter the loop below).
   - **Non-empty file outer loop:** Set `start: u64 = 0`. Repeat **while
     `start < N`** (and **terminate** immediately as soon as `start == N`, so
     a non-empty file never emits an empty trailing `FileChunk`):
     - Let `remaining = N - start` (always `>= 1`). If `remaining <= 16_384`
       (`MIN_CHUNK_SIZE`), emit `data[start..N]` as the final `FileChunk`, set
       `start = N`, and **terminate**.
     - Otherwise (`remaining > 16_384`), compute fresh bounds for this chunk:
       `limit = min(remaining, 262_144)` (`MAX_CHUNK_SIZE`) and
       `normal_limit = min(remaining, 65_536)` (`NORMAL_CHUNK_SIZE`).
     - **63-byte window warm-up:** Initialize a fresh `h: u64 = 0`. For `i`
       from `16_320` (`MIN_CHUNK_SIZE - 64`) to `16_382` (`MIN_CHUNK_SIZE - 2`)
       inclusive: `h = (h << 1).wrapping_add(GEAR_TABLE[data[start + i]])`.
       *(After absorbing the first tested byte at `i = 16_383`, `h` reflects
       exactly the trailing 64-byte window `[16_320 ..= 16_383]`.)*
     - **Phase 1 (candidate chunk lengths `16_384 ..= normal_limit - 1`):**
       For `i` from `16_383` (`MIN_CHUNK_SIZE - 1`) to `normal_limit - 2`
       inclusive (always at least one iteration since `remaining > 16_384`):
       update `h = (h << 1).wrapping_add(GEAR_TABLE[data[start + i]])`; if
       `(h & MASK_S) == 0`, emit **one** `FileChunk`
       `data[start .. start + i + 1]` (length `i + 1`), set `start += i + 1`,
       **exit both Phase 1 and Phase 2 (skipping the fallback)**, and restart
       the outer `while start < N` loop with a fresh `h = 0` and recomputed
       limits.
     - **Phase 2 (candidate chunk lengths `normal_limit ..= limit - 1`):**
       Executed **only if Phase 1 did not match** (carrying `h` forward from
       Phase 1 without resetting). For `i` from `normal_limit - 1` to
       `limit - 2` inclusive (skip if `limit - 2 < normal_limit - 1`, i.e.,
       `remaining <= 65_536`): update
       `h = (h << 1).wrapping_add(GEAR_TABLE[data[start + i]])`; if
       `(h & MASK_L) == 0`, emit **one** `FileChunk`
       `data[start .. start + i + 1]` (length `i + 1`), set `start += i + 1`,
       **exit Phase 2 (skipping the fallback)**, and restart the outer
       `while start < N` loop with a fresh `h = 0` and recomputed limits.
     - **Hard cap / EOF fallback:** Executed **only if neither Phase 1 nor
       Phase 2 matched**. Emit **one** `FileChunk` `data[start .. start + limit]`
       (length `limit`) and set `start += limit`. If `start == N` (EOF reached
       by fallback), the outer `while start < N` loop **terminates**; otherwise
       (`start < N`, after a `262_144`-byte hard-cap cut), restart the outer
       loop with a fresh `h = 0` and recomputed limits.
3. **Exact Prolly interior-boundary rule at level `L >= 1`:**
   - Repeat while the current entry list has length `>= 2` (starting from Level
     0's `FileChunk` list):
   - Accumulate entries into a `FileNode` (`height = L`, 1-based entry count
     `c`). For each appended `(target, byte_len)`:
     - Compute `h = split_hash(L, target.cid_canonical_bytes)`: initialize
       `h = L as u64`, fold every byte `b` of `target.cid`'s canonical binary
       encoding via `h = (h << 1).wrapping_add(GEAR_TABLE[b])`, and apply the
       published 64-bit SplitMix64 finalizer (`h ^= h >> 30; h =
       h.wrapping_mul(0xbf58_476d_1ce4_e5b9); h ^= h >> 27; h =
       h.wrapping_mul(0x94d0_49bb_1331_11eb); h ^= h >> 31`).
     - Finalize the current `FileNode` right after this entry if: (a) it is the
       last entry at level `L - 1`, or (b) `c == 512` (`MAX_FANOUT`), or (c)
       `32 <= c < 128` and `(h & NODE_MASK_S) == 0`, or (d) `128 <= c < 512`
       and `(h & NODE_MASK_L) == 0`.
   - Build each finalized `FileNode`'s sorted unique `links`, serialize and
     encode it, and feed `(node_ref, total_byte_len)` to level `L + 1`. Stop as
     soon as a level yields 1 node (the `FileContent` root).

Following [ADR 0003](./0003-storage-objects-and-application-entities.md) and
[ADR 0007](./0007-workspace-layout-and-dependency-rules.md), `FileChunk`,
`FileNode`, FastCDC, and Prolly tree building belong in a **separate `no_std`
`contract` crate above `collective-object`** (alongside directory and edition
entity schemas, never inside `collective-object` or `collective-host`), keeping
storage hosts mechanically isolated from application entity schemas while
making pure file-splitting logic directly reusable by CLI tools, mounts, and
simulator workloads.

### Required test vectors and ADR 0004 durability gate

Before `file-chunking-v1` and the `FileChunk`/`FileNode` entity formats freeze
for durable editions, `spec/formats/` and `spec/vectors/` must publish
byte-level specifications and committed test vectors verified by an independent
second-language implementation covering seven families:

1. **Small-file, boundary, and EOF-termination cases:** `0 B`, `1 B`,
   `16,383 B`, `16,384 B`, `16,385 B`, `65,536 B`, `262,144 B`, and
   `262,145 B`, explicitly including **EOF reached by the fallback** (both with
   `remaining < 262,144` and exact `remaining == 262,144`, asserting
   termination with zero trailing empty leaves) and **a Phase 1 or Phase 2
   match followed by a short final chunk** (`remaining <= 16,384`, including a
   `1`-byte tail).
2. **FastCDC and Prolly resynchronization (typical and pathological):** a
   fixed-seed deterministic byte stream before and after a 200-byte insertion
   near offset `10,000`, a 500-byte mid-file deletion, and an in-place 16-byte
   edit — asserting exact chunk boundary offsets, chunk counts, and reused
   chunk CIDs — plus **pathological and reverse-pivot regression vectors**
   covering (a) an insertion triggering a new cut within `16,384` bytes of an
   original boundary so `MIN_CHUNK_SIZE` skips the prior cut, (b) a front
   insertion into a `> 1 MiB` hard-cap-dominated stream displacing `256 KiB`
   cuts through EOF, (c) a Prolly interior shift propagating past `MIN_FANOUT`
   / `MAX_FANOUT`, (d) a **FastCDC leaf reverse-pivot regression vector** where
   an earlier cut or deletion moves an original `MASK_L`-only boundary below
   `65,536` bytes into `MASK_S` so the boundary fails `MASK_S` and scans
   forward to a subsequent cut, and (e) a **Prolly interior reverse-pivot
   regression vector** where an earlier cut or entry shrink moves an original
   `NODE_MASK_L`-only boundary below `128` entries into `NODE_MASK_S` so the
   interior boundary shifts forward.
3. **Degenerate and duplicate chunks:** a `1 MiB` all-zero stream (`0x00`) and
   a stream repeating identical `64 KiB` blocks, verifying duplicate CIDs in
   `FileNode.entries` alongside deduplicated sorted `links`
   (`links.len() < entries.len()`).
4. **Multi-level Prolly trees and byte-range seeks:** trees spanning heights
   `0`, `1`, `2`, and `3`, asserting exact `FileNode` boundaries, exact root
   CIDs, and exact `read(offset, len)` slices including unaligned `64 KiB`
   reads intersecting up to five `16 KiB`-minimum leaves while straddling
   adjacent Level-1 `FileNode` boundaries in a height-`2` tree (up to `8`
   objects in `3` sequential hops) and straddling a Level-2 `FileNode` boundary
   in a height-`3` tree (`1` root + `2` Level-2 nodes + `2` Level-1 nodes + up
   to `5` leaves = up to `10` objects in `4` sequential hops).
5. **Plaintext versus encrypted codec coordination:** both `ObjectRef::Public`
   (`encryption = none`) and `ObjectRef::Keyed` (`encryption != none`, covering
   both capability-encrypted public datasets and encrypted private datasets per
   [ADR 0012](./0012-threat-model-and-privacy-goals.md), with
   `compression = none` on encrypted `FileNode`s and compressed `FileChunk`s)
   trees.
6. **Profile-transition behavior:** identical final file bytes encoded both as
   (a) a valid, readable history-dependent mixed-profile incremental splice
   combining retained `file-chunking-v1` leaves with newly written
   alternative-profile chunks (asserting exact decoded bytes and a distinct
   root CID from a clean build) and (b) a full canonical rebuild under the
   target profile (asserting the history-independent canonical root CID).
7. **Negative / malformed writer-fault vectors:** `height = 0` or `height > 8`,
   `0` or `> 512` entries, 1-entry root `FileNode`, `byte_len = 0` entry,
   `total_byte_len` mismatch or `u64` overflow, child height or length
   mismatch, duplicate CID in visible `links`, missing/extra CID in `links`,
   conflicting `ObjectRef` variant or `ObjectKey` on duplicate CIDs, and
   `ObjectRef::Keyed` pointing to `encryption = none`.

### How splitting parameters evolve without invalidating historical citations

Splitting parameters are **strictly write-side choices** — matching
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)'s rule against
baking writer settings into stored object headers:

- **Readers are chunker-agnostic:** A reader verifies, seeks, and reads any
  file solely from `FileNode` and `FileChunk` entity fields and structural
  safety bounds. Readers **never** re-run FastCDC or Prolly boundary predicates
  and **never** reject a valid `FileChunk` for being smaller than `16 KiB` or
  having boundaries that do not match `file-chunking-v1` (so long as every
  object obeys the format specification's normative raw-size and link-count
  caps).
- **Versioned writer profiles and explicit reproducibility scope:**
  `file-chunking-v1` is frozen once its `spec/formats/` specification and
  `spec/vectors/` test vectors pass the
  [ADR 0004](./0004-implementation-language-and-stored-formats.md) gate; its
  constants never silently change. If future
  [ADR 0008](./0008-scorecard-for-evaluating-changes.md) scorecard experiments
  justify a different chunk target or fan-out (for example, `file-chunking-v2`),
  writers adopt `v2` for new writes while honoring three distinct rules:
  - **Historical citations remain permanently readable:** Every citation (`R1`)
    written under `v1` stays 100% readable and verifiable forever with zero
    host or reader upgrades.
  - **Full canonical writes (history-independent CIDs):** Two independent
    writers produce bit-for-bit identical chunks, `FileNode` trees, and root
    CIDs **only** when both perform a full canonical build over the same file
    bytes using the **same splitting profile** (`v1` or `v2`), the **same CID
    version, hash algorithm, object envelope version, payload codec version,
    canonical serializer, and entity schema versions**
    ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)), and
    `compression = none`, `encryption = none`.
  - **Incremental cross-profile splices (valid, readable, history-dependent):**
    When a `v2` writer performs an incremental edit on an existing `v1` file
    without rebuilding the entire file from scratch, it may splice newly
    written `v2` chunks beside reused unchanged `v1` leaves and subtrees to
    avoid rewriting untouched bytes during a profile transition. Because every
    `ChildEntry` records its own `byte_len` explicitly, that mixed tree is
    100% valid, verifiable, and seekable — **but it is history-dependent** and
    will generally produce a different leaf sequence and root CID than a full
    canonical `v2` write of the identical final bytes. Workflows that require
    history-independent canonical `v2` root CIDs must perform a **full
    canonical rebuild** under `v2` rather than retaining prior-profile
    boundaries.

## Costs, privacy visibility, limitations, and deferred decisions

### Chunk-size visibility and privacy mitigations (ADR 0003 & ADR 0008)

Under [ADR 0003](./0003-storage-objects-and-application-entities.md), hosts and
passive observers see every stored object's raw byte length and parent-child
`links` graph even when payloads are encrypted:

- **What FastCDC reveals:** Because FastCDC boundaries depend on plaintext
  bytes before compression and encryption, an encrypted file emits a distinct
  set of chunk sizes. Although sorting visible `links` lexicographically by CID
  scrambles intra-node chunk order (so a host does not see sequential chunk
  order within one `FileNode`), a host still observes the **multiset of leaf
  object sizes** under each `FileNode` and the file's subtree shape. Against a
  catalog of known public files (a confirmation attack), matching that size
  multiset can identify a known encrypted file.
- **Why fixed blocks alone do not eliminate size leakage:** Fixed `64 KiB`
  blocks hide cut positions *only* if leaf compression is also disabled
  (`compression = none`) — compressing fixed blocks immediately reintroduces
  variable ciphertext lengths — and disabling both CDC and compression trades
  away CDC's typical localized file-object rewrite savings on byte-shifting
  edits and compression space savings for every ordinary library collection.
- **Clean writer-side opt-in for high-sensitivity collections:** Because
  readers are chunker-agnostic and `payload_codec` is per-object
  ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)), Collective
  keeps FastCDC (`16 / 64 / 256 KiB`) + leaf compression as the default for
  general public and standard private libraries, while supporting two opt-in
  writer policies for sensitive collections that must resist size-multiset
  fingerprinting:
  1. **Bucket-padded encryption (preferred once a padded
     `payload_codec_version` is specified per
     [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)):** Keep
     FastCDC's low edit cost while disabling leaf compression and padding each
     encrypted leaf ciphertext to uniform size buckets (for example, `256 KiB`),
     explicitly accepting `~2.5–3.5x` storage and bandwidth overhead on those
     sensitive collections only.
  2. **Fixed-size uncompressed writer policy (`64 KiB` fixed chunks,
     `compression = none`, plus optional final-chunk padding once supported):**
     Zero reader or format changes required today, trading byte-shifting edit
     efficiency for uniform leaf sizes on collections where files are mostly
     append-only or static.

### Other accepted costs and limitations

- **Structural metadata overhead (~0.25%–0.30%):** Storing each child CID in
  both visible `links` and payload `entries`
  ([ADR 0003](./0003-storage-objects-and-application-entities.md)), plus a
  per-edge `ObjectKey` when encrypted
  ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
  adds ~0.25% plaintext / ~0.30% encrypted overhead at `~73 KiB` average leaves.
- **Local object-index scale:** A 500 GB donated branch stores roughly `~6.7M`
  file objects (versus `~477K` at `1 MiB` chunks), which local storage engines
  and shard indexes must size for explicitly and track via
  [ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s real-machine
  RAM-per-million-objects benchmark.
- **Extra cold unbatched RTT for multi-level files:** A 500 MB file typically
  has height `2` (3 sequential hops when cold and unbatched versus 2 for a flat
  manifest), mitigated by root caching and
  [ADR 0006](./0006-transport-independent-service-interfaces.md) chunked
  streaming.
- **Best-effort cross-writer deduplication under compression, random keys, or
  cross-profile splices:** As established in
  [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md) and
  [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md),
  bit-for-bit cross-writer CID equality is guaranteed only for full canonical
  builds under the same splitting profile, CID version, hash algorithm,
  envelope/codec/entity format versions, and `compression = none`,
  `encryption = none`, while cross-edition reuse works unconditionally across
  codecs, profiles (via history-dependent incremental splices), and random
  per-object encryption keys by copying existing `ObjectRef` entries.

### Deferred decisions

- Concrete canonical wire-byte schemas for `FileChunk` and `FileNode`, exact
  normative raw-object size ceilings, and the verbatim `GEAR_TABLE` / mask hex
  tables and test vectors under `spec/formats/` and `spec/vectors/`
  ([ADR 0004](./0004-implementation-language-and-stored-formats.md)).
- Directory splitting, bounded directory trees, and exact directory-entry
  attribute schemas (companion ADR).
- Shard partitioning, prefix-tree boundaries, and replication placement
  (Step 2).
- Mutable working-draft overlays, incremental editor staging, and commit
  pipelines (Step 3).
- Concrete hash, compression, key-committing AEAD, and optional bucket-padded
  `payload_codec_version` specifications.
