---
title: History-independent Prolly trees for directories and catalogs
description: How Collective represents directories and large catalogs as deterministic, content-addressed Prolly trees with language-independent boundaries, inline small-directory fast paths, and logarithmic updates and diffs.
author: Collective contributors
ms.date: 2026-12-23
ms.topic: reference
keywords:
  - adr
  - storage
  - filesystem
  - versioning
  - prolly-tree
  - directories
  - catalogs
  - merkle-dag
estimated_reading_time: 20
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - Networking
---

## Decision summary

Represent Collective's directories and large collection catalogs using a
**history-independent Prolly tree** (a probabilistic, content-defined B-tree
stored as immutable content-addressed Merkle DAG objects) paired with a
canonical **hybrid `Directory` entity** that inlines small directories and
stores core child summary metadata inside leaf entries:

1. **Use history-independent Prolly trees rather than flat lists, conventional
   B-trees, or hash array mapped tries (HAMTs).** Every directory larger than
   the inline threshold stores its entries sorted strictly by canonical UTF-8
   filename bytes inside a balanced multi-way search tree whose node boundaries
   depend solely on the sorted keys and their logical weights — never on
   insertion, update, or deletion history. Two branches that reach the same
   directory entries through opposite edit orders always compute the **exact
   same tree topology** (and, for uncompressed unencrypted canonical editions
   or same-epoch convergent editions, the **exact same root content identifier
   (CID)**), while supporting `O(log n)` point lookups, stateless paginated
   alphabetical `readdir`, `O(log n)` incremental updates, and `O(d log n)`
   structural diffs.
2. **Define a strictly integer, serializer-free, encryption-invariant boundary
   rule.** Compute chunk boundaries at tree level `L` (`u16`, `0` = leaf,
   `L >= 1` = internal) using exact unsigned 64-bit integer arithmetic and a
   domain-separated, level-salted SHA-256 hash — with **zero floating-point
   math** and **zero dependence on serialization library overhead or
   encryption key length**
   ([ADR 0004](./0004-implementation-language-and-stored-formats.md)):
   - Each item's **logical weight** is
     `w(key) = ENTRY_BASE_WEIGHT + byte_len(key)` with
     `ENTRY_BASE_WEIGHT = 128`, independent of whether its target uses
     `ObjectRef::Public` (0 key bytes) or `ObjectRef::Keyed` (32 key bytes)
     ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)),
     keeping public and encrypted copies of a directory structurally identical.
   - Each item's **boundary hash** is the first 8 bytes (as `u64_le`) of
     `SHA-256("collective:prolly:v1\0" || u16_le(L) || u16_le(len) || key)`.
   - Accumulating `entry_count` and `logical_weight` from `0` across sorted
     keys at level `L`, emit a node boundary immediately **after** item `i`
     when any of these hold: `i` is the last item at level `L`;
     `entry_count >= MAX_ENTRIES` (`512`);
     `logical_weight >= MAX_WEIGHT` (`65,536`); or
     `logical_weight >= MIN_WEIGHT` (`8,192`) **and** `(h & 63) == 0`
     (lowest 6 bits zero, split probability `1 / 64`).
   - Internal nodes store `(max_key, child: ObjectRef, subtree_entries: u64)`
     per child and enforce a hard height ceiling `MAX_TREE_HEIGHT = 16`.
     Readers mechanically verify canonical split compliance locally on every
     fetched node with zero extra object fetches.
3. **Use a canonical hybrid `Directory` wrapper with inline small-directory
   fast paths and inline core child summary metadata.**
   - Every directory is a `Directory` entity carrying optional directory-level
     `attributes` (`mtime_ns`, `mode`, optional extended-attributes reference)
     plus a tagged canonical `content`:
     - `DirectoryContent::Inline(entries)` **if and only if**
       `entry_count <= INLINE_MAX_ENTRIES` (`32`) **and**
       `total_logical_weight <= INLINE_MAX_WEIGHT` (`4,096`), including empty
       directories (`0` entries). Small directories resolve `stat`, lookup, and
       `readdir` in **1 single object fetch** instead of paying a 2-hop wrapper
       penalty on every nested folder over Tor.
     - `DirectoryContent::Tree { root, height, total_entries }`
       (`root: ObjectRef`, `height: u8`, `total_entries: u64`)
       whenever entries exceed the inline threshold. Because
       `INLINE_MAX_WEIGHT (4,096) < MIN_WEIGHT (8,192)`, every multi-leaf tree
       is guaranteed to exceed the inline ceiling, every Prolly node is
       guaranteed non-empty, `stat()` on a 1,000,000-entry directory fetches
       one ~150-byte wrapper, attribute-only `touch`/`chmod` rewrites only that
       wrapper without touching the tree, and Prolly trees remain pure,
       attribute-free sorted maps reusable for catalogs.
   - Each leaf entry stores `name`, `target: ObjectRef`, `kind` (`File`,
     `Directory`, `Symlink`), `size: Option<u64>` (file/symlink byte length;
     absent for `Directory` — never recursive subtree totals), and optional
     `mtime_ns: Option<i64>` and `mode: Option<u32>`. Listing (`ls -l`,
     Finder/Explorer, and Filesystem in Userspace (FUSE) `readdirplus`, which
     returns names together with file attributes) serves an entire page from
     leaf nodes alone with **zero child object fetches**, even offline when
     child files are not retained locally. `mtime_ns` and `mode` remain
     optional so archival catalogs can omit timestamps for cross-writer CID
     convergence, and unbounded extended attributes stay out of leaf entries.
     Readers cross-check `kind` and `size` against the child entity on open and
     report any discrepancy as a writer metadata mismatch.
4. **Enforce strict canonical keys, logarithmic operations, and ADR 0003 / 0009
   / 0010 boundaries.**
   - Entry keys must be valid UTF-8 of `1..=255` bytes, sorted strictly in
     ascending unsigned bytewise order with no duplicates, rejecting `.`, `..`,
     `/`, and NUL (`0x00`), with no automatic Unicode normalization.
   - Implementations must provide `O(log n)` point lookup, stateless key-cursor
     paginated `readdir` (plus `O(log n)` numeric-offset seeking via
     `subtree_entries`), **incremental `O(log n)` insert/update/delete** via
     left-boundary invariance and right cursor resynchronization (never full
     `O(n)` rebuilds), and **`O(d log n)` structural diffing** pruning
     identical child CIDs.
   - Every `Directory`, `ProllyLeaf`, and `ProllyInternal` object populates its
     [ADR 0003](./0003-storage-objects-and-application-entities.md) visible
     `links` with the sorted, **deduplicated** bare CIDs from `ObjectRef::cid()`
     and keeps decryption keys strictly inside opaque payloads
     ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
     Encrypted directory nodes default to `compression = none`
     ([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md),
     [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)).
   - Before storing durable data, `directory-v1` must pass
     [ADR 0004](./0004-implementation-language-and-stored-formats.md)'s
     five-gate publication process with committed valid, permutation-invariance,
     and malformed test vectors verified by an independent second-language
     implementation.

**Scope and exceptions.** This governs the immutable stored representation,
boundary rules, validation invariants, and algorithmic complexity contracts of
directories and large sorted catalogs inside Collective's immutable editions
across storage, filesystem, versioning, and networking subsystems. Working
drafts, mutable staging overlays, and local host indexes outside immutable
editions are excluded. File content chunking (companion ADR), shard
partitioning and placement (Step 2), mutable commit/merge overlays (Step 3),
concrete canonical wire-tag assignments under `spec/formats/`, and OS-specific
mount adapters (`collective-mount`, Step 4) are separate decisions. No runtime
implementation is added by this record.

Status: Accepted

## Problem and constraints

[ADR 0002](./0002-immutable-content-addressed-merkle-dags.md) requires
splitting structures that can grow without bound — such as a community
library's catalog of 1,000,000 titles or a directory holding hundreds of
thousands of files — across multiple bounded immutable objects so no single
object holds them all. Meanwhile,
[ADR 0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md) makes files
and directories Collective's primary user-facing abstraction across the CLI,
native OS mounts (Linux FUSE, macOS FSKit, Windows WinFsp/ProjFS), and the
built-in loopback browser.

Storing every directory as one flat sorted list inside a single object breaks
down immediately at library scale:

- **Prohibitive single-lookup and browse cost:** Opening one title
  (`town-history`) or listing the first 100 titles of a 1,000,000-entry catalog
  would require fetching, hash-verifying, decrypting, and decoding a
  ~120–150 MB object into memory before answering a single `stat` or `readdir`.
- **Catastrophic edit blast radius:** Correcting page 7 of one book
  (`B1 -> B2`) or adding one new title would rewrite the entire ~120–150 MB
  directory object, destroying cross-edition reuse and violating
  [ADR 0008](./0008-scorecard-for-evaluating-changes.md)'s Edit Cost and
  Opening Speed goals — especially over constrained home uplinks and Tor-like
  links.
- **Violating bounded-object safety:** Unbounded single-object directories
  cannot satisfy [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)'s
  normative per-object raw size and link-count caps against untrusted peers.

Early decentralized-storage implementations that later retrofitted tree-based
directories also exposed four recurring pitfalls that Collective must settle
cleanly before entity schemas and filesystem layers solidify:

1. **Serializer-coupled and floating-point chunk weights:** Computing chunk
   boundaries from hardcoded serialization-overhead heuristics (such as
   estimating a library's CBOR framing bytes) or floating-point probability
   curves (such as Weibull `exp`/`pow` calculations) violates
   [ADR 0004](./0004-implementation-language-and-stored-formats.md). Different
   serialization libraries, minor refactors, or floating-point rounding
   differences across languages silently shift split boundaries and break root
   CID agreement.
2. **Full-rebuild mutations and missing structural diffs:** Rebuilding a
   directory tree from all `n` entries on every commit turns a single-file
   edit into `O(n)` work, and omitting CID-pruned tree diffing forces `O(n)`
   full scans just to summarize what changed between two editions.
3. **Wrapper-hop versus metadata-fetch tension:** Always wrapping every
   directory in a separate attribute-only parent object doubles network round
   trips on every ordinary small folder over Tor, while leaving child type and
   size out of leaf entries turns `ls -l` or FUSE `readdirplus` over 100 files
   into 101 separate fetches (failing offline whenever child files are not
   retained). Conversely, putting unbounded child metadata or recursive subtree
   sizes into leaf entries bloats nodes and breaks deduplication.
4. **Encryption-dependent tree shapes:** Under
   [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md),
   encrypted directory entries carry `ObjectRef::Keyed` (adding a 32-byte
   symmetric key per entry) and default to `compression = none`, whereas public
   entries carry `ObjectRef::Public` (0 key bytes). If chunk boundaries depend
   on raw encoded entry bytes rather than a logical weight, public and
   encrypted editions of the exact same directory split at different keys and
   produce different tree shapes and heights.

## Comparing directory tree data structures

We compared five candidate representations against Collective's goals:
`O(log n)` point lookup, paginated alphabetical listing, history independence
across concurrent offline branches, `O(log n)` incremental edits, `O(d log n)`
diffs, bounded node sizes, and `#![no_std]` cross-language determinism.

| Criterion | Flat sorted list | Conventional B-tree / B+-tree | HAMT (Hash Array Mapped Trie) | Pure memoryless Prolly / MST (no min weight) | Shifted-geometric logical-weight Prolly tree (chosen) |
| --- | --- | --- | --- | --- | --- |
| Point lookup (`stat` / `open`) | `O(n)` transfer (~120 MB at 1M) | `O(log n)` fetches | `O(log n)` fetches | `O(log n)` fetches | `O(log n)` fetches (3–4 tree nodes at 1M) |
| Sorted alphabetical listing (`readdir` pagination) | Full download + slice | `O(log n + k/B)` in order | **Unordered:** requires fetching & sorting all `n` entries | `O(log n + k/B)` in order | `O(log n + k/B)` in order (plus `O(log n)` numeric-offset seek) |
| Range & prefix queries (`"town-*"`) | Full download | Native | Impossible without full scan | Native | Native |
| History independence (opposite insertion orders yield same tree) | Yes | **No** (splits/merges depend on edit history) | Yes | Yes | Yes |
| Single-entry edit complexity | `O(n)` full rewrite | `O(log n)` | `O(log n)` (localized batches still scatter) | `O(log n)` (~1–2 leaves) | `O(log n)` (~1 leaf for update; ~1.05–1.58 avg leaves for insert/delete) |
| Structural diff (`d` changes) | `O(n)` | Breaks across independent writers | `O(d log n)` | `O(d log n)` | `O(d log n)` skipping identical child CIDs |
| Node size variance & tiny-node waste | Unbounded single object | Tight `[B/2, B]` | Good | **High variance** (many 1–15 entry nodes; heavy right tail) | **Tight:** zero tiny interior nodes (`>= MIN_WEIGHT`); rare cap hits (~0.2%) |
| Long-filename (255 B) byte-size control | Unbounded | Needs byte-weighted splits | Needs byte caps | Entry-count-only blows up 4x on 255 B names | Bounded automatically via `128 + byte_len(key)` |
| Cross-language spec simplicity ([ADR 0004](./0004-implementation-language-and-stored-formats.md)) | Trivial | Complex rebalance rules | Moderate (bitmaps + collision buckets) | Very simple | Very simple (SHA-256 + 4 integer constants, zero floats) |

### Why conventional B-trees fail decentralized collaboration

A conventional B-tree preserves sorted order and tight node fill factors, but
its split and merge points depend on the **sequence of past operations**. If
Branch 1 bulk-imports 500 new titles alphabetically while Branch 2 adds the
same 500 titles in reverse order or interspersed with temporary deletions, the
two branches end up with different internal node boundaries and therefore
**different node CIDs and different root CIDs** for the exact same logical
directory. That breaks cross-writer deduplication, creates spurious structural
diffs between identical editions, and complicates offline merging (Step 3).

### Why HAMTs fail filesystem and catalog workloads

A **Hash Array Mapped Trie (HAMT)** hashes each filename to index into fixed
fanout buckets, giving deterministic, history-independent `O(log n)` lookups.
However, hashing destroys lexicographical key order:

- Browsing a 1,000,000-title catalog alphabetically one page at a time
  (`collective ls`, Finder, Explorer, web catalog paging) requires fetching
  every single bucket in the HAMT, decoding all 1,000,000 entries into RAM, and
  sorting them — recreating the flat-list failure mode on `readdir`.
- Alphabetically localized batch edits (such as adding `chapter-001.txt`
  through `chapter-100.txt`) scatter uniformly across ~100 different HAMT
  leaves instead of coalescing into 1–2 adjacent Prolly leaves, multiplying
  edit amplification.

### Why shifted-geometric logical weights beat pure geometric and Weibull rules

A **Prolly tree** (probabilistic B-tree) keeps entries sorted by canonical key
and chooses node boundaries deterministically from a hash of the keys, giving
**both** B-tree ordering and HAMT history independence. Within the Prolly tree
family, we evaluated three boundary rules:

1. **Pure memoryless geometric splitting (`(h & 127) == 0` with no minimum
   weight):** Maximally local on edits, but suffers from high variance
   (coefficient of variation `1.0`). At mean fanout `128`, ~10% of leaves have
   16 or fewer entries (wasting object framing and Tor round trips during
   sequential scans) while the 95th percentile reaches ~390 entries and
   frequently collides with hard size caps. Counting entries alone also ignores
   filename length, allowing 255-byte names to quadruple raw node sizes.
2. **Serializer-weighted floating-point Weibull chunking (Dolt-style):** Tight
   node size distributions, but computing a continuous Weibull cumulative
   distribution function (`1 - exp(-(w/s)^k)`) introduces floating-point
   rounding and lookup-table complexity, while weighting chunks by estimated
   serialized wire size couples tree topology to serializer framing and
   encryption key overhead. Even an integer-table two-zone approximation
   (`p_low` then `p_high`) introduces a phase-shift cliff that widens
   boundary-deletion resynchronization (up to 6–10 leaves versus 2–3).
3. **Shifted-geometric integer rule over logical weight (chosen):** Suppressing
   splits until `logical_weight >= MIN_WEIGHT` (`8,192`) eliminates tiny
   under-filled nodes completely, while applying one constant power-of-two mask
   (`(h & 63) == 0`, `p = 1/64`) above `MIN_WEIGHT` preserves a memoryless
   hazard rate that resynchronizes immediately after edits (~1.05 leaves for
   random inserts, ~1.06 for random deletes, ~1.58 even when deleting an exact
   chunk boundary key, max <= 3 in 100k-entry tests). Hard caps
   (`MAX_WEIGHT = 65,536`, `MAX_ENTRIES = 512`) trigger on only ~0.2% of leaves
   yet strictly bound worst-case node bytes and visible link counts even under
   adversarial filenames. The entire predicate uses zero floating-point
   arithmetic and four integer constants.

## Exact language-independent specification rules

To satisfy [ADR 0004](./0004-implementation-language-and-stored-formats.md),
every conforming implementation — whether Rust, Python, Go, or another
language — computes identical boundaries and structures from the following
normative rules (exact wire tags and framing will be published in
`spec/formats/directory-v1.md`).

### Canonical key encoding and ordering

Every directory entry key is a filename represented as raw UTF-8 bytes subject
to five strict rules:

1. **Length:** `1 <= byte_len(key) <= 255` (reject empty keys and keys longer
   than 255 UTF-8 bytes, matching POSIX, APFS, and NTFS component limits).
2. **Valid UTF-8:** Reject any non-UTF-8 byte sequence.
3. **Path safety:** Reject exact `"."`, exact `".."`, any byte `0x00` (NUL),
   and any byte `0x2F` (`/`). OS-specific display or reserved-name handling
   (such as Windows `:` or `CON`, or macOS case-insensitivity) lives strictly
   in platform mount adapters (`collective-mount`), never inside stored keys.
4. **No automatic Unicode normalization:** Compare and store exact UTF-8 byte
   sequences without rewriting Unicode normalization forms (such as NFC or
   NFD), avoiding OS-version and Unicode-version drift.
5. **Strict unsigned bytewise order:** Sort entries in strictly ascending
   unsigned bytewise lexicographical order (`0x00 < ... < 0xFF`, matching Rust
   `[u8]::cmp`, Go `bytes.Compare`, and Python `bytes` comparison) with zero
   duplicate keys.

### Deterministic boundary function and normative constants

All arithmetic below uses exact unsigned 64-bit integers (`u64`) with overflow
checks (impossible within normative caps).

| Constant | Value | Purpose |
| --- | --- | --- |
| `DOMAIN_TAG` | `b"collective:prolly:v1\x00"` (21 bytes) | Versioned domain separator for `directory-v1` boundary hashes |
| `ENTRY_BASE_WEIGHT` | `128` | Fixed logical weight per leaf or internal entry, independent of serializer or `ObjectRef` key bytes |
| `INLINE_MAX_ENTRIES` | `32` | Maximum entries permitted in `DirectoryContent::Inline` |
| `INLINE_MAX_WEIGHT` | `4,096` | Maximum cumulative logical weight permitted in `DirectoryContent::Inline` |
| `MIN_WEIGHT` | `8,192` | Minimum cumulative logical weight before probabilistic splits are enabled (`> INLINE_MAX_WEIGHT`) |
| `SPLIT_MASK` | `63` (`0x3F`, low 6 bits) | Split probability `1 / 64` once `logical_weight >= MIN_WEIGHT` |
| `MAX_WEIGHT` | `65,536` | Hard logical weight threshold forcing an immediate boundary after the crossing item |
| `MAX_ENTRIES` | `512` | Hard entry-count (and visible link-count) ceiling per Prolly node |
| `MAX_TREE_HEIGHT` | `16` | Maximum allowed tree level (`0 <= level <= 16`) against hostile deep chains |

For each item `i` with canonical key `k_i` at tree level `L: u16` (`L = 0` for
leaves, `L >= 1` for internal nodes where `k_i` is the child's exact
`max_key`):

```text
logical_weight(k_i) = 128 + byte_len(k_i)            // range: 129..=383

digest = SHA-256(
    b"collective:prolly:v1\x00"                      // 21 bytes
    || u16_le(L)                                     // 2 bytes, little-endian
    || u16_le(byte_len(k_i))                         // 2 bytes, little-endian
    || k_i                                           // 1..=255 UTF-8 bytes
)
h = u64_le(digest[0..8])                             // first 8 bytes as u64_le
```

**Why SHA-256 and why level-salted?** Standard FIPS 180-4 SHA-256 is built into
the standard libraries of Python, Go, and virtually every language (simplifying
[ADR 0004](./0004-implementation-language-and-stored-formats.md) independent
verifiers with zero third-party packages), resists structured-filename
clustering bias, decouples directory tree shape from future CID hash migrations
([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)), and fits
every filename up to 30 bytes inside a single 64-byte SHA-256 compression
block. Salting with `u16_le(L)` is mandatory: because every separator key
promoted to `L = 1` was chosen specifically because `(h(0, k) & 63) == 0`,
reusing an unsalted hash at `L >= 1` would cause every internal node to split
immediately upon reaching `MIN_WEIGHT`.

**Chunking algorithm at level `L`:**

1. Initialize `entry_count = 0`, `logical_weight = 0`.
2. For each item `i` in strictly ascending key order:
   - Append item `i` to the current node.
   - `entry_count += 1`
   - `logical_weight += 128 + byte_len(k_i)`
   - Emit the current node immediately **after** item `i` if and only if:
     - `i` is the final item at level `L`; **or**
     - `entry_count >= MAX_ENTRIES` (`512`); **or**
     - `logical_weight >= MAX_WEIGHT` (`65,536`); **or**
     - `logical_weight >= MIN_WEIGHT` (`8,192`) **and** `(h & SPLIT_MASK) == 0`.
   - When emitting a node, record its `max_key = k_i` and `subtree_entries`
     (`entry_count` at `L = 0`, or checked sum of child `subtree_entries` at
     `L >= 1`), and reset `entry_count = 0`, `logical_weight = 0`.
3. If level `L` emits more than `1` node, promote the emitted nodes'
   `(max_key, child_ref, subtree_entries)` entries to level `L + 1` and repeat.
   Stop when a level emits exactly `1` node (the root, with `height = L`).

**Resulting size bounds and public/encrypted shape identity:**

- Every non-final node holds `>= 22` items (even with all 255-byte keys) and
  typically `~118–120` items (`~17 KiB` logical weight).
- Every node holds at most `512` items (`<= 512` visible `links`) and at most
  `65,536 + 383 - 1 = 65,918` logical weight.
- Because `128 + byte_len(key)` tracks encrypted raw entry plus visible link
  bytes within ~5–10% across 1-byte to 255-byte filenames, even a worst-case
  encrypted node (`ObjectRef::Keyed`, 32-byte keys, 255-byte names, `compression
  = none`) stays under **~85 KiB** raw stored bytes — well within
  [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md) object size
  and link-count ceilings and friendly to single-burst Tor transfers.
- Because `logical_weight` excludes `ObjectRef` key length and optional
  metadata fields, **public (`ObjectRef::Public`) and encrypted
  (`ObjectRef::Keyed`) copies of the same directory build the exact same tree
  topology**.

### Local canonical tree validation (zero extra fetches)

To prevent faulty or malicious writers from crafting bloated, unbalanced, or
non-canonical trees (such as depth-16 chains of 1-entry nodes), readers track
one boolean during top-down traversal — `is_rightmost = parent_is_rightmost &&
(child_index == parent.entries.len() - 1)` (starting `true` at the root) — and
validate every fetched node locally with zero extra network calls:

1. `1 <= entries.len() <= MAX_ENTRIES` (`512`) and
   `logical_weight <= MAX_WEIGHT + 382` (`65,918`).
2. All keys pass canonical UTF-8 validation and are strictly ascending.
3. For every interior entry `j < entries.len() - 1`, the split predicate MUST
   evaluate to **false** (no missed split inside the node).
4. If `!is_rightmost`, the final entry `entries.len() - 1` MUST satisfy the
   split predicate (no premature split before a natural boundary or hard cap).
5. When descending from an internal entry `(m_i, child_ref, count_i)` at level
   `L`: `child.level == L - 1`, `child.last_key() == m_i`, if `i > 0` then
   `child.first_key() > m_{i-1}`, and `child.total_entries() == count_i`.
6. When opening a `Directory`: `height <= MAX_TREE_HEIGHT` (`16`); if `Inline`,
   `entry_count <= 32` and `total_logical_weight <= 4,096`; if `Tree` with
   `height == 0`, the single leaf MUST exceed the inline threshold
   (`entry_count > 32` or `logical_weight > 4,096`), and `total_entries` MUST
   equal the root's leaf count.

Any violation after CID hash verification implicates the object's **writer**,
never the peer that served the verified bytes
([ADR 0009](./0009-self-describing-cids-and-composable-codecs.md)).

## Directory wrapper, attribute separation, and inline child metadata

We resolved two tightly coupled filesystem design tensions together:

### 1. Hybrid `Directory` entity: inline small directories vs. separate tree root

| Design | Cold path walk over 4 nested small folders (Tor) | `stat()` / `chmod` on 1M-title catalog | Prolly tree reuse across differently-`chmod`ded dirs | Canonical complexity |
| --- | --- | --- | --- | --- |
| Always separate wrapper (`Directory -> Tree`) | **8 sequential fetches** (2 per folder — 2x latency) | 1 tiny fetch (~150 B); rewrites 1 tiny object | Full | Simple |
| Always inline root inside `Directory` (no wrapper) | 4 fetches | Fetches/rewrites ~17–64 KiB root node | Broken (directory attributes pollute root) | Conflates directory & tree schemas |
| **Hybrid `Directory` with canonical inline threshold (`<= 32` entries & `<= 4,096` weight) (chosen)** | **4 fetches** (1 per small folder — zero wrapper hop) | **1 tiny fetch (~150 B); rewrites 1 tiny object** | **Full** (for all tree-backed directories & catalogs) | Simple & deterministic (`4,096 < MIN_WEIGHT`) |

```text
Entity schemas (directory-v1, logical structure)

Directory {
    attributes: Option<DirAttributes>,  // mtime_ns, mode, xattrs: Option<Ref>
    content: DirectoryContent,
}

DirectoryContent =
    | Inline { entries: [DirEntry] }    // iff count <= 32 && weight <= 4096
    | Tree {
          root: ObjectRef,              // ProllyLeaf (h=0) or Internal (h>0)
          height: u8,                   // 0..=16
          total_entries: u64,           // >= 1; exact entry count in O(1)
      }

ProllyInternal {
    level: u16,                         // 1..=16
    entries: [InternalEntry],           // 1..=512, strictly ascending max_key
}
InternalEntry {
    max_key: Utf8Name,                  // exact last key of child (1..=255 B)
    child: ObjectRef,                   // ProllyLeaf (L=1) or Internal (L>1)
    subtree_entries: u64,               // >= 1; exact leaf entries in subtree
}

ProllyLeaf {
    level: u16,                         // 0
    entries: [DirEntry],                // 1..=512, strictly ascending name
}
DirEntry {
    name: Utf8Name,                     // 1..=255 B UTF-8; no '.', '..', '/', NUL
    target: ObjectRef,                  // Public { cid } or Keyed { cid, key }
    kind: EntryKind,                    // File | Directory | Symlink
    size: Option<u64>,                  // required File/Symlink; None for Dir
    mtime_ns: Option<i64>,              // optional Unix nanoseconds
    mode: Option<u32>,                  // optional POSIX permission bits
}
```

Because `INLINE_MAX_WEIGHT (4,096) < MIN_WEIGHT (8,192)`, the transition
between `Inline` and `Tree` is seamless and unambiguous:

- Empty directories use `Inline { entries: [] }`, eliminating empty Prolly
  nodes entirely (`ProllyLeaf` and `ProllyInternal` are always non-empty).
- Small directories (`<= 32` entries and `<= 4,096` weight — the vast majority
  of folders in nested hierarchies) pay **1 single object fetch** for `stat`,
  lookup, and `readdir`, cutting cold Tor path-traversal latency in half.
- Growing past `32` entries or `4,096` weight transitions deterministically to
  `Tree`, and shrinking back below both limits transitions deterministically
  back to `Inline` — preserving strict history independence across growth and
  shrinkage.
- Large directories and catalogs keep `Directory` (~150 bytes) separate from
  the attribute-free Prolly tree, so `stat(catalog)` and `chmod`/`touch` on a
  1,000,000-entry directory stay `O(1)` (~150 bytes) and reuse 100% of the
  Prolly tree.

### 2. Inline core child metadata inside leaf entries

Placing `kind`, `size`, and optional `mtime_ns`/`mode` inside `DirEntry` avoids
the worst performance trap in remote and local-first filesystems:

- **Why pointer-only leaves fail `ls -l` and OS mounts:** Under pointer-only
  leaves (`name -> ObjectRef`), running `ls -l` or opening a folder in Finder,
  Explorer, or Linux FUSE (`readdirplus`) over 100 entries forces **1 leaf
  fetch + 100 child object fetches = 101 fetches**. On a 50 TB archive where a
  branch holds only the catalog shard
  ([ADR 0001](./0001-decentralized-local-first-storage.md)), browsing a folder
  offline would fail with `UnavailableLocally` just to show file icons and
  sizes, and browsing online over Tor would trigger 100 remote fetches.
- **Why inline summary metadata does *not* worsen edit blast radius on
  immutable DAGs:** In an immutable Merkle DAG
  ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)), modifying a
  child object already changes the child's CID and therefore already requires
  rewriting the parent leaf's `target` reference. Moreover, placing optional
  `mtime_ns` and `mode` on `DirEntry` lets immutable `File` content objects
  remain **timestamp-free and mode-free** (like Git blobs), so two copies of a
  100 MB book scan with different timestamps deduplicate to the **exact same
  `File` CID**, while `touch` or `chmod +x` on a file rewrites only the `O(log
  n)` path of small directory nodes without touching the 100 MB file object!
- **Guardrails against drift and bloat:**
  1. **Never store recursive directory sizes:** `size` is absent (`None`) for
     `EntryKind::Directory` so editing a deep file never invalidates ancestor
     metadata for size propagation.
  2. **Keep `mtime_ns` and `mode` optional:** Archival public-domain catalogs
     can omit timestamps and permissions (`None`) so independent branches
     produce identical bytes and identical root CIDs without clock skew.
  3. **Authoritative cross-check on open:** When a reader opens `entry.target`,
     it checks that the decoded entity matches `entry.kind` and (for files and
     symlinks) `entry.size`. Any mismatch is reported as a **writer metadata
     mismatch** (never a peer fault). For child subdirectories, the child
     `Directory.attributes` is authoritative if opened directly; writers keep
     any mirrored `mtime_ns`/`mode` consistent.
  4. **No unbounded extended attributes in leaves:** Extended attributes
     (`xattrs`) or large custom metadata never live in `DirEntry`, keeping
     every leaf entry strictly bounded to `O(1) + byte_len(name)`.

## Core operations and complexity guarantees

### 1. Point lookup — `O(log n)` object fetches

Given `(dir_ref, name)`:

1. Fetch and verify `Directory`. If `Inline`, binary-search `entries` by exact
   UTF-8 bytes (1 fetch total).
2. If `Tree { root, height, .. }`, fetch `root` and descend `height` internal
   levels: at each `ProllyInternal`, binary-search for the smallest index `i`
   such that `name <= entries[i].max_key`. If none exists (`name >
   entries.last().max_key`), return `NotFound` immediately without fetching a
   leaf.
3. At `ProllyLeaf`, binary-search `entries` for exact `name`.

### 2. Cursor-based paginated `readdir` — `O(log n + k/B)` fetches

Stateless pagination avoids holding remote iterator state or loading all `n`
entries into memory:

- **Key-cursor paging (`after_key: Option<&[u8]>`, `limit: usize`):** Seek
  `O(log n)` to the smallest entry strictly greater than `after_key` (or the
  leftmost leaf when `after_key` is `None`), then walk rightward across
  adjacent leaves using the in-memory ancestor stack (`O(height)` nodes) until
  `limit` entries are returned or the directory ends. The caller passes the
  last returned `name` as `after_key` for the next page.
- **Numeric-offset seeking for OS mounts (`offset: u64`):** POSIX and FUSE
  `readdir` pass numeric directory offsets rather than filenames. Using
  `InternalEntry.subtree_entries`, `collective-mount` descends straight to
  entry `#offset` in `O(log n)` fetches without scanning preceding leaves, and
  reports exact total entry counts in `O(1)` via `Directory.total_entries`.

### 3. Incremental insert, update, and delete — `O(log n)` per edit

Collective **forbids** rebuilding a Prolly tree from all `n` entries on small
mutations. Instead, `apply_edits(dir_ref, sorted_edits)` applies a sorted batch
of `Put(key, entry)` / `Delete(key)` mutations bottom-up in `O(k log n)` time
(and `O(log n + k/B)` when `k` edits are alphabetically adjacent):

- **Value-only updates rewrite zero boundaries:** Updating an existing key's
  `target`, `size`, `mtime_ns`, or `mode` leaves `key`, `byte_len(key)`,
  `logical_weight`, and `boundary_hash` completely unchanged. The writer
  rewrites **exactly 1 node per level** along the single path from that leaf to
  the root plus the `Directory` wrapper, fetching zero sibling leaves.
- **Insertions and deletions resynchronize locally:** For each modified key `k`
  falling in leaf `C_i` (smallest `i` with `k <= C_i.max_key`, or the last leaf
  if `k` exceeds all keys):
  1. **Left-boundary invariance:** Every key in `C_0 .. C_{i-1}` is strictly
     less than `k`. Because boundaries scan strictly left-to-right, `C_0 ..
     C_{i-1}` are mathematically guaranteed unchanged.
  2. **Right cursor resynchronization:** Start a chunker at the first entry of
     `C_i` (`entry_count = 0, logical_weight = 0`), streaming merged original
     entries and sorted edits through the exact boundary predicate. Continue
     into `C_{i+1}, ...` only until a newly emitted chunk boundary lands on the
     exact same `max_key` as an original leaf `C_j` (with no further edits in
     that window). Because `(entry_count, logical_weight)` resets to `(0, 0)`
     at `C_j.max_key`, every leaf `C_{j+1}, ...` to the right is bit-for-bit
     identical and reused verbatim.
  3. **Upward propagation:** Replace the small modified range `C_i..=C_j` with
     the newly emitted leaf descriptors at level `L = 1` and run the exact same
     cursor-resynchronization step upward until a level produces 1 root node
     (growing height by 1 if the root splits, shrinking height if top levels
     collapse, or collapsing cleanly back to `DirectoryContent::Inline` if
     `total_entries <= 32` and `total_logical_weight <= 4,096`).

By induction on the left-to-right chunker state, incremental mutation produces
the **exact same node boundaries and bytes** as building the entire tree from
scratch from the final sorted entry set.

### 4. Structural tree diff — `O(d log n)` fetches

Given `(dir_a, dir_b)` differing in `d` entries:

1. If `dir_a.cid() == dir_b.cid()`, return empty diff in **0 fetches**.
2. Fetch both `Directory` wrappers. If both are `Tree` and
   `root_a.cid() == root_b.cid()`, report only directory-attribute changes in
   **0 tree fetches**.
3. Otherwise walk both trees in parallel with a synchronized two-cursor merge
   ordered by `max_key` (stepping the taller cursor down whenever heights
   differ). Whenever both cursors encounter an identical child `Cid`
   (`child_a.cid() == child_b.cid()`), **prune that entire subtree without
   fetching it**. Only the `O(d log n)` nodes along paths covering differing
   keys are fetched and compared.

*Note on encrypted editions ([ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)):*
Across an edition lineage (`R1 -> R2`), unchanged subtrees copy their existing
`ObjectRef::Keyed` verbatim, so their CIDs match and `diff(R1, R2)` prunes them
in `O(d log n)`. Two independent writers encrypting the same directory under
fresh random per-object keys intentionally produce distinct ciphertexts and
CIDs (preventing ciphertext-guessing attacks per ADR 0010); in that case, the
two-cursor merge falls back cleanly to key-ordered comparison without losing
correctness, while public uncompressed editions and same-epoch convergent
editions achieve full CID pruning across independent writers.

## Coordination with ADRs 0003, 0007, 0009, 0010, and 0012

| Related ADR | Coordination rule enforced by `directory-v1` |
| --- | --- |
| [ADR 0003](./0003-storage-objects-and-application-entities.md) (visible links & host/reader boundary) | Every `Directory`, `ProllyLeaf`, and `ProllyInternal` derives its visible `links` strictly from `ObjectRef::cid()` of its required child references (`entries[*].target`, `root`, `entries[*].child`, and optional `attributes.xattrs`), sorted in unsigned-byte CID order and **deduplicated** (if two filenames reference the exact same file CID, that CID appears once in `links`). Hosts replicate, verify, shard, and GC directory trees using only visible `links`; readers cross-check exact link equality on decode. |
| [ADR 0007](./0007-workspace-layout-and-dependency-rules.md) (workspace & `#![no_std]`) | Directory entity types, canonical key validation, SHA-256 boundary predicate, local canonical verifier, and pure state-machine lookup/edit/diff logic use zero wall clocks, ambient OS randomness, `HashMap`, or I/O — keeping them clean for `#![no_std]` + `alloc` / `deterministic` crates and bit-identical simulation ([ADR 0005](./0005-deterministic-simulated-network.md)). |
| [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md) (CIDs, codecs, fault attribution) | Every directory object runs the full six-step pipeline (verify raw CID -> parse envelope -> check `payload_codec` -> check key/encryption agreement & AEAD decrypt -> bounded decompress -> deserialize + verify canonical Prolly invariants and visible links). Hard node bounds (`MAX_ENTRIES = 512`, `MAX_WEIGHT = 65,536`, `MAX_TREE_HEIGHT = 16`) keep every object well within normative caps. Post-CID structural, boundary, link, or metadata mismatches implicate the **writer**, never honest serving peers. |
| [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md) (`ObjectRef` & encryption) | `DirEntry.target`, `DirectoryContent::Tree.root`, and `InternalEntry.child` use tagged `ObjectRef` (`Public` or `Keyed`) strictly inside opaque payloads — never in visible `links`. Encrypted directory nodes (`encryption != none`) follow ADR 0010's writer default of `compression = none` to avoid compression-length leakage on key-bearing metadata nodes. Public collections use `ObjectRef::Public` with zero key bytes; mixed private directories may link public-domain items via `ObjectRef::Public` without re-encryption. Readers reject confidentiality downgrades (`ObjectRef::Keyed` -> `encryption = none`). |
| [ADR 0012](./0012-threat-model-and-privacy-goals.md) (threat model & structural metadata) | As accepted in ADR 0012, raw-object holders see node link counts, tree depth, ciphertext sizes, and shared unchanged child CIDs across editions (revealing coarse edit locality unless a community opts into writer-side padding or eager re-encryption). Meanwhile, `MIN_WEIGHT`, `MAX_WEIGHT`, `MAX_ENTRIES`, `MAX_TREE_HEIGHT`, local boundary verification, and SHA-256 hashing defeat malicious filename-grinding and deep-tree DoS attacks. |

## Walkthrough: three scenarios on a 1,000,000-title library catalog

Consider a county library preserving a **1,000,000-title catalog directory**
containing `999,999` catalog titles (`catalog-0000000` .. `catalog-0999998`)
plus `town-history` (referencing book `B1`). Under the exact `directory-v1`
rules above (`ENTRY_BASE_WEIGHT = 128`, `MIN_WEIGHT = 8,192`, `SPLIT_MASK =
63`, `MAX_WEIGHT = 65,536`, `MAX_ENTRIES = 512`), verified directly against a
1,000,000-entry simulation:

- **Tree shape:** **3 Prolly levels** (`L2` root -> `L1` internal -> `L0`
  leaves; some 1,000,000-entry key sets split once at `L1` into 2–3 `L2` nodes,
  giving **3–4 tree levels** — and still only 4 levels up to ~190,000,000
  titles).
- **Object counts:** `8,302` `L0` leaves (mean `120.5` entries/leaf, ~17 KiB
  logical weight), `70` `L1` internal nodes (mean `118.6` children/node), `1`
  `L2` root (`70` children), plus `1` `Directory` wrapper (~150 B) = **`8,374`
  objects total**.

### Scenario 1: Looking up `town-history` (direct and over a Tor-like link)

A researcher on a freshly installed branch machine wants `town-history`
without downloading the 1,000,000-title catalog:

1. Fetch and verify `Directory` wrapper (~150 B) -> sees `Tree { root: L2,
   height: 2, total_entries: 1_000_000 }`.
2. Fetch `L2` root (`70` entries, ~10 KiB weight) -> binary-searches `max_key`
   and selects the 1 matching `L1` child.
3. Fetch that `L1` internal node (`105` entries, ~15 KiB weight) ->
   binary-searches `max_key` and selects the 1 matching `L0` leaf.
4. Fetch that `L0` leaf (`52` entries, ~7.4 KiB weight — the rightmost leaf,
   ending at end of catalog) -> finds `town-history -> B1` (with inline
   `kind = Directory`, or `kind = File` plus exact byte `size` for single-file
   holdings).

- **Cold total:** **4 small object fetches** (~35–55 KiB total wire payload,
  versus ~120–150 MB for a flat directory — a **~3,000x transfer reduction**).
- **Over a Tor-like link** (400–600 ms RTT per sequential hop per
  [ADR 0008](./0008-scorecard-for-evaluating-changes.md)): cold lookup finishes
  in **~1.6–2.4 s** (or ~2.0–3.0 s if height is 4).
- **Warm cache:** Caching just the top two layers (`Directory` + `L2` + all 70
  `L1` nodes = **72 small objects, ~1.2 MB**) makes every subsequent lookup
  across all 1,000,000 titles cost **1 single leaf fetch (~17 KiB, 1 RTT)**.

### Scenario 2: Listing titles alphabetically one page at a time (`readdir` pagination)

A patron browses the catalog 100 titles at a time (`collective ls --limit 100`,
native OS mount `readdirplus`, or loopback browser):

- **Page 1 (`after_key = None, limit = 100`):** Descends the leftmost spine
  (`Directory` -> `L2` -> `L1[0]` -> `L0[0]`: 4 cold fetches). In our verified
  catalog, `L0[0]` holds `99` titles, so the cursor steps right to `L0[1]`
  (`154` titles) for the 100th entry — **5 small fetches cold (~60 KiB)** and
  `O(height + 100)` RAM. Because `DirEntry` carries inline `kind`, `size`, and
  optional `mtime_ns`/`mode`, `ls -l` and FUSE `readdirplus` render all 100
  rows with **zero fetches of any of the 100 book objects**, even completely
  offline when none of those books are retained locally.
- **Page 2 (`after_key = last_key_of_page_1, limit = 100`):** With ancestors
  and `L0[1]` already cached locally, entries 101–200 come straight from the
  remaining `153` entries of `L0[1]` — **0 new remote fetches**!
- **Subsequent pages:** Stepping across all 1,000,000 titles averages **< 1
  leaf fetch (~17 KiB) per 100-title page**, never materializing the catalog
  and never re-fetching shared internal ancestors.

### Scenario 3: Correcting a title (`B1 -> B2`) and opposite-order additions

1. **Correcting `town-history` (`B1 -> B2`):** A volunteer edits page 7 offline
   and commits the updated catalog. Because `town-history` keeps the same key
   and logical weight, **zero chunk boundaries move** at any level:
   - Rewritten objects: **4 small objects total** (`1` `L0` leaf, `1` `L1`
     node, `1` `L2` root, and `1` `Directory` wrapper — ~40 KiB total).
   - Preserved objects: **`8,370` of `8,373` tree nodes (99.96%) keep their
     exact CIDs** and require zero re-storage or re-transfer.
   - Structural diff `diff(catalog_1, catalog_2)`: prunes all `69` unchanged
     `L1` subtrees and `104` unchanged `L0` siblings by CID equality, reading
     only **6 tree nodes** (3 per edition) to report `Updated("town-history",
     B1 -> B2)`.
2. **Two branches adding the same titles in opposite orders:** Offline, Branch
   A adds `almanac-1892` (`M1`, at the very start of the catalog) and then
   `west-valley-map` (`W1`, at the very end) using two sequential incremental
   `O(log n)` commits, while Branch B adds `west-valley-map` (`W1`) first and
   then `almanac-1892` (`M1`) using two sequential incremental commits (for the
   same public uncompressed edition with matching directory attributes):
   - Because incremental cursor resynchronization produces the exact same chunk
     boundaries as a fresh canonical scan over the sorted entries, **both
     branches compute the exact same Prolly tree topology, exact same internal
     and leaf node bytes, and the exact same root CID** (`100%` convergence
     with zero coordination).
   - Even inserting `almanac-1892` ahead of all `1,000,000` existing titles
     resynchronizes within 1 leaf: compared to the original catalog, **8,300 of
     8,302 `L0` leaves** and **68 of 70 `L1` nodes** (**8,368 of 8,373 tree
     nodes, 99.94%**) retain their exact original CIDs.
   - For a private collection using [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
     default fresh random per-object keys, both branches still produce the
     **exact same tree topology and split boundaries** (while newly written
     nodes intentionally have distinct random-keyed ciphertexts, and within any
     single lineage `R1 -> R2` all unaffected subtrees reuse their exact
     `ObjectRef::Keyed` and CIDs).

## Conformance and test-vector requirements (ADR 0004)

Before `directory-v1` stores durable editions people expect to preserve and
cite, it must pass all five [ADR 0004](./0004-implementation-language-and-stored-formats.md)
gates: a self-contained byte specification in `spec/formats/directory-v1.md`
(referencing no Rust source code), committed binary/JSON fixtures in
`spec/vectors/directory-v1/`, passing Rust conformance tests, an independent
**second-language verifier** (Python or Go, using only the spec and standard
library) passing every vector, and a permanent version freeze for `v1`.

The committed `spec/vectors/directory-v1/` suite must include four mandatory
vector groups:

1. **Boundary-hash and weight unit vectors:** Exact `(level, key_bytes) ->
   (logical_weight, sha256_digest, h_u64_le, split_triggered)` vectors covering
   ASCII names, multi-byte UTF-8 names (e.g., accented Latin, CJK, emoji),
   1-byte and 255-byte boundary lengths, levels `0`, `1`, `2`, and `16`,
   exact mask hits (`(h & 63) == 0`) and misses, and exact threshold edges
   (`logical_weight = 8191` vs. `8192`, `65535` vs. `65536`, `entry_count =
   511` vs. `512`, and inline edges `32 / 4096` vs. `33 / 4097`).
2. **Valid structural and round-trip vectors:**
   - Empty directory (`Inline([])`), small inline directory, exact
     inline-to-tree transitions (`32 -> 33` short names, and `< 32` long names
     crossing `logical_weight = 4,097`), and multi-level trees (`L0..L2`).
   - Duplicate-target directories (two distinct filenames referencing the exact
     same target CID, verifying deduplicated sorted visible `links`).
   - Parallel **public (`ObjectRef::Public`)** and **fixed-key encrypted
     (`ObjectRef::Keyed`)** vectors for the exact same logical directory,
     verifying identical chunk boundaries, identical `max_key` separators, and
     identical tree height across public and encrypted copies.
3. **Permutation-invariance and incremental-equivalence vectors:** Fixed entry
   sets (spanning inline-to-tree growth, multi-level splits, boundary-key
   deletions, and tree-to-inline shrinkage) applied in:
   - forward sorted bulk build,
   - reverse insertion order (one incremental edit at a time),
   - multiple seeded pseudo-random insertion permutations, and
   - mixed insert + update + delete sequences converging on the same final
     entry set.
   Every path MUST yield **bit-for-bit identical node bytes and the exact same
   root CID** in both Rust and the independent second-language implementation.
4. **Malformed and adversarial negative vectors (every conforming reader must
   reject):**
   - Invalid keys: empty name, 256-byte name, invalid UTF-8, `.`, `..`, names
     containing `/` or `\0`, unsorted keys, and duplicate keys.
   - Bound violations: `Inline` exceeding `32` entries or `4,096` weight; empty
     `ProllyLeaf` or `ProllyInternal`; `entries.len() > 512`;
     `logical_weight > 65,918`; `height > 16`; `Tree` at `height == 0` whose
     entries fit within the `Inline` ceiling.
   - Canonical split violations: any interior entry (`j < len - 1`) that
     satisfies the split predicate, or any non-rightmost node whose final entry
     fails the split predicate.
   - Parent-child consistency violations: wrong child `level`,
     `child.last_key() != parent.max_key`,
     `child.first_key() <= prev_parent.max_key`, `subtree_entries` mismatch or
     arithmetic overflow, `Directory.total_entries` mismatch.
   - Envelope/access/metadata mismatches: missing, extra, unsorted, or
     duplicate visible `links`; `ObjectRef::Keyed` pointing to `encryption =
     none`; `DirEntry.kind` or `DirEntry.size` disagreeing with the decoded
     child entity.

## Costs, limitations, and deferred decisions

**Costs and limitations we accept:**

- **Probabilistic node-size spread:** Unlike a classic B-tree's strict
  `[B/2, B]` fill guarantee, shifted-geometric nodes range from `MIN_WEIGHT`
  (`~55` typical entries) up to `MAX_WEIGHT` / `MAX_ENTRIES` (p95 `~240`
  entries, max `512`). We accept this modest spread in exchange for 100%
  history independence, ~1-leaf edit resynchronization, and a 4-constant
  integer specification.
- **One extra hop on cold lookups of large directories:** Separating the
  ~150-byte `Directory` wrapper from the Prolly tree root adds 1 cold round
  trip on directories larger than `32` entries / `4,096` weight, in exchange
  for `O(1)` `stat()`/`chmod`/`touch`, zero-cost directory copies, and
  attribute-free Prolly trees — while keeping small directories at 1 hop via
  `DirectoryContent::Inline`.
- **Parent-leaf rewrite on file `touch`/`chmod`:** Storing optional `mtime_ns`
  and `mode` in `DirEntry` means `touch` or `chmod` on a file rewrites `O(log
  n)` small directory nodes (~4 objects at 1M entries). On immutable Merkle
  DAGs, updating a child object's attributes would rewrite those exact same
  parent nodes anyway, and keeping `mtime_ns`/`mode` out of `File` preserves
  full content deduplication across identical files with different timestamps.
- **Visible tree shape and edit locality:** Raw-object holders observe node
  link counts, tree height, and unchanged child CIDs across editions, as
  explicitly accepted in
  [ADR 0012](./0012-threat-model-and-privacy-goals.md).
- **No cross-branch root CID equality under fresh random per-object keys:**
  Two independent writers encrypting the same private directory with fresh
  random keys share identical tree topology, not identical ciphertexts, unless
  they opt into [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md)'s
  epoch-scoped convergent encryption.

**Deferred to separate decisions:**

- File content chunking and large-file Merkle trees (companion ADR).
- Shard partitioning across Prolly-tree and file DAGs (Step 2).
- Mutable working-draft overlays, staging state, and three-way directory
  merges (Step 3).
- Exact byte-level wire encoding and entity type/version tags in
  `spec/formats/directory-v1.md` and `spec/vectors/directory-v1/`.
- OS-specific mount drivers and platform filename-mapping shims in
  `collective-mount` (Step 4).
