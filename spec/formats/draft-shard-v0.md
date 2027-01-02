# Draft Shard and Merkle Manifest Format v0 (`draft-shard-v0`)

> **Status: Unstable / Non-durable draft.**
> This specification defines Collective's Stage 2 in-memory simulation
> host-layer wire format for shard descriptors and canonical paged Merkle
> manifests. Every assigned identifier lives in the unstable draft namespace
> (`0x80..=0xFE`), **must be rejected by durable readers**
> (`FormatPolicy::DurableOnly`), is **never** promised for long-term retention,
> and will **never** be promoted in place to a durable identifier
> ([ADR 0004](../../docs/adrs/0004-implementation-language-and-stored-formats.md),
> [ADR 0009](../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md),
> [ADR 0014](../../docs/adrs/0014-shards-as-unit-of-replication.md)).
> Experimental page capacities and traversal caps in this draft are fixed
> deterministically for `draft-shard-v1`; measured policy choices belong to
> follow-up ADR `#79`.

## 1. Purpose and scope

This document is the sole byte-level source of truth for `draft-shard-v0`
host-layer replication records:

- **`ShardDescriptor` and `ShardId`:** Compact, immutable, bare-CID shard
  metadata (`descriptor_version`, `manifest_root`, `entry_roots`,
  `stop_boundaries`, `total_objects`, `total_bytes`) identified by the
  cryptographic **content identifier (CID)** over its exact canonical raw
  bytes.
- **Canonical paged Merkle manifest (`ManifestPage`):** Bounded leaf and
  internal pages committing sorted, duplicate-free `ManifestEntry { object_cid,
  raw_byte_length }` inventories with a direct single-leaf fast path and
  deterministic balanced tree layout.

Governing architecture decisions:

- Immutable content-addressed Merkle DAGs
  ([ADR 0002](../../docs/adrs/0002-immutable-content-addressed-merkle-dags.md)).
- Blind-host, schema-agnostic storage objects
  ([ADR 0003](../../docs/adrs/0003-storage-objects-and-application-entities.md)).
- Language-independent stored formats and test vectors
  ([ADR 0004](../../docs/adrs/0004-implementation-language-and-stored-formats.md)).
- Self-describing CIDs and identifier namespaces
  ([ADR 0009](../../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)).
- Bare-CID read access boundary
  ([ADR 0010](../../docs/adrs/0010-read-access-control-key-distribution-and-revocation.md)).
- Shards as the unit of replication over generic Merkle DAGs
  ([ADR 0014](../../docs/adrs/0014-shards-as-unit-of-replication.md)).

### Strict exclusions

`ShardDescriptor` and `ManifestPage` records are blind host-layer records kept
strictly outside immutable edition content objects. They **must never** carry:

- `edition_root_cid`, collection identifiers, or revision numbers;
- host locations, peer addresses, or placement tables;
- replication factors (`k_target`), erasure-coding parameters `(k, m)`, or
  recovery metadata;
- probabilistic membership filters (such as Bloom filters);
- decryption keys (`ObjectKey`) or keyed references (`ObjectRef::Keyed`); or
- application entity schemas (files, directories, or books).

Language-neutral binary fixtures and structured metadata locking every rule in
this document live in
[`spec/vectors/draft-shard-v0/`](../vectors/draft-shard-v0/README.md).

## 2. Shared primitives and draft identifier registry

This specification reuses canonical minimal unsigned LEB128 (`uvarint`) and
self-delimiting binary/text `Cid` encodings verbatim from
[`draft-object-v0.md`](./draft-object-v0.md) (Sections 3–4). All single-byte
version and record-kind identifiers follow the same namespace partition:

| Range | Meaning | Durable reader behavior |
| --- | --- | --- |
| `0x00` | Reserved sentinel | Malformed (`Publisher` fault) |
| `0x01..=0x7F` | Frozen durable namespace | Accepted when supported |
| `0x80..=0xFE` | Unstable/draft simulation namespace | **Must reject** (`PolicyGap`) under `DurableOnly` |
| `0xFF` | Reserved upper sentinel | Malformed (`Publisher` fault) |

### Assigned `draft-shard-v0` identifiers

| Registry | Name | Byte | Status |
| --- | --- | --- | --- |
| Descriptor version (`descriptor_version`) | `draft-shard-v1` | `0x81` | Unstable draft |
| Record kind (`record_kind`) | `draft-shard-descriptor` | `0x81` | Unstable draft |
| Record kind (`record_kind`) | `draft-manifest-leaf-page` | `0x82` | Unstable draft |
| Record kind (`record_kind`) | `draft-manifest-internal-page` | `0x83` | Unstable draft |

## 3. Host-layer domain separation

Every `draft-shard-v0` record begins with a fixed 11-byte header:

```text
shard_record_header := SHARD_DOMAIN_MAGIC (9 octets)
                    || descriptor_version (u8)
                    || record_kind (u8)
```

`SHARD_DOMAIN_MAGIC` is the exact 9-byte sequence:

```text
00 43 4f 4c 53 48 41 52 44   (0x00 || ASCII "COLSHARD")
```

Normative domain-separation rules:

1. Byte `0` is `0x00` (`RESERVED_ZERO`), which is permanently disallowed as an
   edition `ObjectEnvelope` `envelope_version` across all durable
   (`0x01..=0x7F`) and draft (`0x80..=0xFE`) versions. Any edition
   `ObjectEnvelope` parser receiving a `ShardDescriptor` or `ManifestPage`
   **must** reject it with `UnknownEnvelopeVersion(0x00)`, and any shard parser
   receiving an edition `ObjectEnvelope` **must** reject it as
   `MalformedEncoding` (`Publisher` fault).
2. `descriptor_version` is validated before `record_kind`:
   - `0x00` or `0xFF` -> `MalformedEncoding` (`Publisher` fault).
   - During **standalone** record decoding (`decode_shard_descriptor`,
     `decode_manifest_page`, `verify_and_decode_*`):
     - Unstable draft ID (`0x80..=0xFE`) under `FormatPolicy::DurableOnly` ->
       `UnsupportedDescriptorVersion(DraftNotAllowed)` (`PolicyGap`).
     - Unrecognized version ID -> `UnsupportedDescriptorVersion(Unknown)`
       (`PolicyGap`).
   - During **manifest tree verification** beneath an already-validated
     `ShardDescriptor`: after raw-byte CID verification passes and before
     interpreting `record_kind` or the page body, any non-sentinel
     `page.descriptor_version != descriptor.descriptor_version` ->
     `NonCanonicalLayout(DescriptorVersionMismatch)` (`Publisher` fault, with
     zero child descent).
3. `record_kind` separates `ShardDescriptor` (`0x81`), `ManifestPage::Leaf`
   (`0x82`), and `ManifestPage::Internal` (`0x83`) so a descriptor can never be
   parsed as a manifest page or vice versa (`UnexpectedRecordKind`,
   `Publisher` fault). Any other byte yields `MalformedEncoding` (`Publisher`
   fault).

## 4. `ShardDescriptor` and `ShardId`

### 4.1 Binary encoding (`record_kind = 0x81`)

```text
shard_descriptor_bytes := SHARD_DOMAIN_MAGIC (9 octets)
                       || descriptor_version (u8 = 0x81)
                       || record_kind (u8 = 0x81)
                       || manifest_root (cid_bytes)
                       || entry_root_count (uvarint, 1..=max_entry_roots)
                       || entry_roots[0] (cid_bytes)
                       || ...
                       || entry_roots[entry_root_count - 1] (cid_bytes)
                       || stop_boundary_count (uvarint, 0..=max_stop_boundaries)
                       || stop_boundaries[0] (cid_bytes)
                       || ...
                       || stop_boundaries[stop_boundary_count - 1] (cid_bytes)
                       || total_objects (uvarint)
                       || total_bytes (uvarint)
```

### 4.2 `ShardId`

`ShardId` is a standard self-describing `Cid` computed over the exact received
or canonically encoded `shard_descriptor_bytes` (never by decoding and
re-encoding). Under `draft-shard-v0`, `ShardId` uses `draft-cid-v1` (`0x81`)
and `draft-sha256` (`0x81`, 32-byte SHA-256 digest).

### 4.3 Normative invariants

1. `len(shard_descriptor_bytes) <= max_descriptor_bytes`. When verifying
   unverified peer bytes against a `ShardId`, this cap is checked **before**
   hashing (`RawRecordTooLarge`, `Peer` fault).
2. `entry_root_count` must satisfy `1 <= entry_root_count <= max_entry_roots`.
   `entry_roots` must be strictly ascending and duplicate-free in unsigned-byte
   lexicographic order of `cid_bytes`.
3. `stop_boundary_count` must satisfy
   `0 <= stop_boundary_count <= max_stop_boundaries`. `stop_boundaries` must be
   strictly ascending and duplicate-free in canonical `cid_bytes` order and
   strictly disjoint from `entry_roots` (`BoundaryOverlap`, `Publisher` fault).
4. `manifest_root` and every CID in `entry_roots` must use a `cid_version` and
   `hash_algorithm` supported and allowed under active `FormatPolicy`
   (otherwise immediate rejection with `PolicyGap`). `stop_boundaries` may
   carry valid self-delimiting foreign CIDs because boundary objects belong to
   other shards.
5. `total_objects` and `total_bytes` must satisfy:
   - `total_objects >= entry_root_count` (hence `total_objects >= 1`);
   - `total_bytes > 0`;
   - `total_bytes >= total_objects` (every object has `raw_byte_length >= 1`);
   - `total_bytes <= total_objects * max_raw_object_bytes` (checked in wide
     unsigned arithmetic without overflow).
6. Derived canonical manifest tree bounds for `(descriptor_version,
   total_objects)` (Section 6) must satisfy:
   - `canonical_depth <= max_manifest_depth`;
   - `canonical_page_count <= max_manifest_pages`;
   - `min_total_metadata_bytes <= max_manifest_metadata_bytes`.
   These caps are enforced on descriptor admission **before** fetching any
   manifest page.
7. Zero trailing bytes are permitted after `total_bytes`.

## 5. Paged Merkle manifest pages (`ManifestPage`)

### 5.1 Leaf page (`record_kind = 0x82`)

```text
manifest_leaf_page_bytes := SHARD_DOMAIN_MAGIC (9 octets)
                         || descriptor_version (u8 = 0x81)
                         || record_kind (u8 = 0x82)
                         || entry_count (uvarint, 1..=leaf_capacity)
                         || entries[0] (manifest_entry_bytes)
                         || ...
                         || entries[entry_count - 1] (manifest_entry_bytes)

manifest_entry_bytes := object_cid (cid_bytes)
                     || raw_byte_length (uvarint, 1..=max_raw_object_bytes)
```

Normative rules:

1. `len(manifest_leaf_page_bytes) <= max_manifest_page_bytes`.
2. `1 <= entry_count <= leaf_capacity` (`32` for `draft-shard-v1`).
3. Each `object_cid` is a valid self-delimiting `cid_bytes` (non-entry foreign
   CIDs parse and sort normally; verifying their raw bytes yields `PolicyGap`).
4. Each `raw_byte_length` must satisfy `1 <= raw_byte_length <=
   max_raw_object_bytes` (`0` -> `ZeroEntryByteLength`; over bound ->
   `BoundsExceeded(RawObjectBytes)`).
5. `entries` must be strictly ascending and duplicate-free in unsigned-byte
   lexicographic order of `object_cid` (`UnsortedOrDuplicateCids`).
6. Checked `u64` sum of `raw_byte_length` must not overflow
   (`ArithmeticOverflow(LeafTotalBytes)`).
7. Zero trailing bytes are permitted.

### 5.2 Internal page (`record_kind = 0x83`)

```text
manifest_internal_page_bytes := SHARD_DOMAIN_MAGIC (9 octets)
                             || descriptor_version (u8 = 0x81)
                             || record_kind (u8 = 0x83)
                             || tree_level (u8, 1..=max_manifest_depth)
                             || child_count (uvarint, 2..=internal_fanout)
                             || children[0] (manifest_child_bytes)
                             || ...
                             || children[child_count - 1] (manifest_child_bytes)

manifest_child_bytes := child_page_cid (cid_bytes)
                     || min_object_cid (cid_bytes)
                     || max_object_cid (cid_bytes)
                     || subtree_object_count (uvarint, >= 1)
                     || subtree_total_bytes (uvarint, >= subtree_object_count)
```

Normative rules:

1. `len(manifest_internal_page_bytes) <= max_manifest_page_bytes`.
2. `tree_level` is the page's height above leaves (`1` = parent of leaves,
   `depth` = root). `tree_level == 0` is rejected (`UnexpectedTreeLevel`);
   `tree_level > max_manifest_depth` is rejected (`BoundsExceeded(ManifestDepth)`)
   before descending into any child.
3. `2 <= child_count <= internal_fanout` (`8` for `draft-shard-v1`). Zero
   children yields `EmptyPage`; `1` child yields `UnaryInternalPage` (or
   `WrappedSingleLeaf` when encountered as a depth-0 root); `> internal_fanout`
   yields `FanoutExceedsCapacity`.
4. Each child commitment must satisfy:
   - `subtree_object_count >= 1`;
   - `subtree_total_bytes >= subtree_object_count`;
   - `subtree_total_bytes <= subtree_object_count * max_raw_object_bytes`;
   - exact key-range consistency: `min_object_cid == max_object_cid` when
     `subtree_object_count == 1`, and `min_object_cid < max_object_cid` when
     `subtree_object_count > 1` (`InvalidKeyRange`).
5. Adjacent children `children[i - 1]` and `children[i]` must have strictly
   ascending, non-overlapping key ranges:
   `children[i - 1].max_object_cid < children[i].min_object_cid`
   (`OverlappingOrUnsortedChildRanges`). All `child_page_cid` values in a page
   must be distinct (`DuplicateChildPageCid`).
6. Checked `u64` sums of `subtree_object_count` and `subtree_total_bytes`
   across all children must not overflow (`ArithmeticOverflow`).
7. Every `child_page_cid` must be verifiable under active `FormatPolicy`
   (after structural publisher checks pass; unsupported CID/hash ->
   `PolicyGap`).
8. Zero trailing bytes are permitted.

## 6. Canonical tree layout (`draft-shard-v1`)

For `descriptor_version = 0x81` (`draft-shard-v1`), canonical layout parameters
are fixed at:

- `leaf_capacity` (`L`) = `32`
- `internal_fanout` (`F`) = `8`

Given `N = total_objects >= 1` sorted unique `ManifestEntry` items, the exact
manifest tree is uniquely determined as follows:

1. **Level page counts:**
   - `P_0 = ceil(N / L)` (leaf page count).
   - While `P_h > 1`, set `P_{h + 1} = ceil(P_h / F)`.
   - Let `d` be the smallest index with `P_d == 1`. Then `d` is the exact
     canonical tree depth, and `total_pages = P_0 + P_1 + ... + P_d`.
2. **Single-leaf fast path (`1 <= N <= L`):**
   - `P_0 = 1`, `d = 0`, `total_pages = 1`.
   - `manifest_root` names the single `ManifestPage::Leaf` directly. Wrapping
     `N <= L` entries in any `ManifestPage::Internal` (whether 1-child or
     multi-child) is rejected as `NonCanonicalLayout(WrappedSingleLeaf)`
     before descending into any child page.
3. **Deterministic front-loaded balanced split (`split(total, groups, idx)`):**
   For `1 <= groups <= total` and `0 <= idx < groups`:

   ```text
   base = floor(total / groups)
   rem  = total mod groups
   bound(pos) = pos * base + min(pos, rem)
   split(total, groups, idx) = [bound(idx), bound(idx + 1))
   ```

   - Leaf page `i` (`0 <= i < P_0`) contains entries `split(N, P_0, i)`.
   - Internal page `j` at level `h` (`1 <= h <= d`, `0 <= j < P_h`) contains
     child references to level-`(h - 1)` pages `split(P_{h - 1}, P_h, j)`.
   - Because `F = 8 >= 3`, every internal page in every multi-page tree has at
     least `2` children (zero unary internal nodes), and every leaf lies at
     exact depth `d` (uniform tree shape).
4. **Running lower bound on manifest metadata bytes:**
   Because every encoded leaf has an 11-byte header, a `uvarint` count, and
   `>= 5` bytes per entry (`MIN_CID_WIRE_LEN + 1`), and every encoded internal
   page has a 12-byte header (`11 + tree_level`), a `uvarint` child count, and
   `>= 14` bytes per child (`3 * MIN_CID_WIRE_LEN + 2`), each canonical page
   `(level, idx)` has an exact minimum possible encoded length:

   ```text
   min_page_bytes(0, idx) = 11 + uvarint_len(entries(idx)) + entries(idx) * 5
   min_page_bytes(h, idx) = 12 + uvarint_len(fanout(h, idx))
                          + fanout(h, idx) * 14
   ```

   Summing `min_page_bytes` across levels `0..=m` yields:

   ```text
   min_bytes(0) = rem * (11 + uvarint_len(base + 1))
                + (P_0 - rem) * (11 + uvarint_len(base))
                + N * 5
   min_bytes(m) = min_bytes(0)
                + sum_{h = 1..=m} (sum_{idx = 0..P_h} min_page_bytes(h, idx))
   ```

   where `base = floor(N / P_0)` and `rem = N mod P_0`. Verifiers initialize
   `remaining_min_metadata_bytes = min_bytes(d)` at descriptor admission and,
   after each CID-verified page `(level, idx)` is fetched, add its actual
   `len(raw_bytes)` to `cumulative_metadata_bytes`, subtract
   `min_page_bytes(level, idx)` from `remaining_min_metadata_bytes`, and
   immediately reject if
   `cumulative_metadata_bytes + remaining_min_metadata_bytes >
   max_manifest_metadata_bytes` **before** requesting any subsequent sibling
   or child page (missing siblings keep their `min_page_bytes` in
   `remaining_min_metadata_bytes`).

## 7. Ordered verification pipeline and fault attribution

Every conforming verifier classifies failures into three disjoint fault classes
([ADR 0014](../../docs/adrs/0014-shards-as-unit-of-replication.md)). Raw-byte
CID verifiability, intake byte caps, and constant-time digest verification
**strictly precede** parsing and semantic validation for every untrusted record
(`ShardDescriptor`, `ManifestPage`, and edition object bytes):

| Step | Check performed | Error class | Fault attribution |
| --- | --- | --- | --- |
| 1a | Check `ShardId` CID version and hash support under `FormatPolicy` before hashing or parsing raw descriptor bytes | `UnsupportedCidVersion`, `UnsupportedHashAlgorithm` | `PolicyGap` |
| 1b | Enforce raw descriptor byte cap (`len(raw_bytes) <= max_descriptor_bytes`) before hashing or parsing | `RawRecordTooLarge` | `Peer` |
| 1c | Recompute cryptographic digest over exact received raw descriptor bytes and compare against `ShardId` in constant time before any descriptor parsing | `IntegrityMismatch` | `Peer` |
| 2 | Parse and admit CID-verified `ShardDescriptor`: domain header, `descriptor_version` under `FormatPolicy`, `record_kind == 0x81`, canonical fields, `entry_roots`/`stop_boundaries` ordering and disjointness, CID verifiability of `manifest_root`/`entry_roots`, totals, and derived `depth`/`total_pages`/`min_total_metadata_bytes` caps | `UnsupportedDescriptorVersion`, `UnsupportedCidVersion`, `UnsupportedHashAlgorithm` (`PolicyGap`); `BoundsExceeded`, `MalformedEncoding`, `UnexpectedRecordKind`, `EmptyEntryRoots`, `UnsortedOrDuplicateCids`, `BoundaryOverlap`, `InvalidTotals` (`Publisher`) | `PolicyGap` or `Publisher` (0 manifest pages fetched) |
| 3 | For each fetched manifest page (before parsing): check page CID verifiability under `FormatPolicy` (`PolicyGap`), enforce `len(raw_bytes) <= max_manifest_page_bytes` before hashing (`RawRecordTooLarge`, `Peer`), and verify constant-time digest against expected page CID (`IntegrityMismatch`, `Peer`) | `UnsupportedCidVersion`, `UnsupportedHashAlgorithm` (`PolicyGap`); `RawRecordTooLarge`, `IntegrityMismatch` (`Peer`) | `PolicyGap` or `Peer` |
| 4 | Charge page count (`<= max_manifest_pages`), update `cumulative_metadata_bytes` and `remaining_min_metadata_bytes`, and reject immediately if `cumulative + remaining_min > max_manifest_metadata_bytes` before any further sibling or child lookup; verify domain header magic and non-sentinel version, enforce `page.descriptor_version == descriptor.descriptor_version` (`DescriptorVersionMismatch`) before interpreting `record_kind` or body, then verify expected `record_kind`, canonical decoding, `tree_level`, exact `(object_count, total_bytes)`, exact `(min_object_cid, max_object_cid)`, canonical fanout, and exact child `subtree_object_count` | `BoundsExceeded`, `MalformedEncoding`, `UnexpectedRecordKind`, `NonCanonicalLayout`, `InvalidKeyRange`, `OverlappingOrUnsortedChildRanges`, `ChildKeyRangeMismatch`, `SubtotalMismatch`, `ArithmeticOverflow`, `UnsortedOrDuplicateCids`, `ZeroEntryByteLength` | `Publisher` (before further lookups or child descent) |
| 5 | On each verified leaf, enforce `stop_boundaries ∩ M(S) == ∅` immediately and `entry_roots ⊆ M(S)` once all leaves are verified | `BoundaryOverlap`, `MissingEntryRoot` | `Publisher` |
| 6 | When verifying raw edition object bytes against a `ManifestEntry`, check `object_cid` verifiability (`PolicyGap`), enforce `len(raw_bytes) <= max_raw_object_bytes` before hashing (never truncating to untrusted `raw_byte_length`; `RawRecordTooLarge`, `Peer`), verify constant-time digest against `object_cid` (`IntegrityMismatch`, `Peer`), then confirm `len(raw_bytes) == entry.raw_byte_length` | `UnsupportedCidVersion`, `UnsupportedHashAlgorithm` (`PolicyGap`); `RawRecordTooLarge`, `IntegrityMismatch` (`Peer`); `EntryByteLengthMismatch` (`Publisher`) | `PolicyGap`, `Peer`, or `Publisher` (never blame honest peer for length mismatch) |

Missing local manifest pages are reported as `Incomplete { missing_pages }`
(local availability gap) rather than a fault, unless an already-fetched page
proves the manifest cannot fit within `max_manifest_metadata_bytes` (Step 4).

## 8. Experimental `draft-shard-v0` normative bounds

These deterministic bounds govern `draft-shard-v1` (`0x81`) simulation and
conformance tests. Follow-up ADR `#79` selects measured long-term values via
paired simulation runs.

| Parameter / bound | `draft-shard-v1` default | Enforced at |
| --- | --- | --- |
| `leaf_capacity` (`L`) | `32` entries | Canonical layout (fixed by `0x81`) |
| `internal_fanout` (`F`) | `8` children | Canonical layout (fixed by `0x81`) |
| `max_descriptor_bytes` | `65,536` (64 KiB) | Step 1b (`Peer`) & Step 2 / encode (`Publisher`) |
| `max_entry_roots` | `256` | Step 2 (`ShardDescriptor` decode/validate) |
| `max_stop_boundaries` | `1,024` | Step 2 (`ShardDescriptor` decode/validate) |
| `max_raw_object_bytes` | `4,194,304` (4 MiB) | Step 6 (`Peer`) & Steps 2/4 / encode (`Publisher`) |
| `max_manifest_page_bytes` | `65,536` (64 KiB) | Step 3 (`Peer`) & Step 4 / encode (`Publisher`) |
| `max_manifest_depth` | `4` (up to `131,072` objects) | Step 2 & Step 4 / encode before descent |
| `max_manifest_pages` | `4,681` | Step 2 & Step 4 before descent |
| `max_manifest_metadata_bytes` | `8,388,608` (8 MiB) | Step 2 & Step 4 per-page before further lookups |

## 9. Stage 2 draft bare-`ShardId` peer wire transport (informative)

`collective-host` (`shard_wire`) transports `draft-shard-v0` records and
missing edition objects over bounded draft peer wire operations
(`wire_version = 0x81`, rejected under `FormatPolicy::DurableOnly`, carrying
strictly bare `ShardId` and bare `Cid` identifiers):

| Operation ID | Transport primitive | ADR 0008 plane | Purpose |
| --- | --- | --- | --- |
| `v1.shard.has` | Request-response | Control | Reports `0x01` only when structurally complete and durably flushed (`0x00` otherwise) |
| `v1.shards.list` | Request-response | Control | Returns sorted, duplicate-free `ShardId` list (`<= 256`) of durable complete replicas |
| `v1.shards.announce` | Request-response | Control | Advisory in-memory bare-`ShardId` hint (never mutates `LocalStore`) |
| `v1.shard.descriptor.get` | Request-response | Control | Serves exact raw canonical `ShardDescriptor` bytes (zero outer framing) |
| `v1.shard.manifest_page.get` | Request-response | Control | Serves exact raw canonical `ManifestPage` bytes (zero outer framing) |
| `v1.shard.objects.get` | Chunked stream | Payload | Streams requested missing `M(S)` objects as `0x81 \|\| cid \|\| uvarint(len) \|\| raw_bytes` chunks |

Peer receivers enforce Section 7's fault-attribution order: unsolicited objects
absent from `M(S)`, duplicate objects, malformed frames, oversized payloads,
and raw-byte CID mismatches implicate the serving peer (`MalformedResponse` /
`IntegrityMismatch`), while post-CID `raw_byte_length`, manifest layout, and
structural-link violations quarantine `ShardId` without penalizing honest
serving peers. See
[`crates/collective-host/README.md`](../../crates/collective-host/README.md) for
the Rust API boundary.
