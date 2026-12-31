//! Pure bare-CID shard descriptor, Merkle manifest page types, canonical tree
//! layout math, and normative draft bounds (ADR 0014).
//!
//! Strictly excludes edition roots, collection/revision fields, host locations,
//! replication or erasure-coding parameters, Bloom filters, `ObjectKey` /
//! `ObjectRef::Keyed`, and application entity schemas.

use alloc::string::String;
use alloc::vec::Vec;
use core::cmp::Ordering;
use core::fmt;
use core::str::FromStr;

use crate::cid::{Cid, CidVersion, HashAlgorithm, MIN_CID_WIRE_LEN};
use crate::error::{LinkOrderViolation, ObjectBounds, ObjectError};
use crate::id::{FormatPolicy, RESERVED_MAX, RESERVED_ZERO, is_draft_id, is_durable_id};
use crate::shard::error::{
    ShardBoundKind, ShardCidListField, ShardError, ShardLayoutViolation, ShardOverflowField,
    UnsupportedVersionReason,
};
use crate::shard::wire::{
    DRAFT_MANIFEST_INTERNAL_PAGE_KIND, DRAFT_MANIFEST_LEAF_PAGE_KIND, DRAFT_SHARD_DESCRIPTOR_KIND,
    SHARD_RECORD_HEADER_LEN, descriptor_encoded_len,
};
use crate::wire::uvarint_encoded_len;

/// Canonical maximum leaf entries per manifest leaf page for
/// [`ShardDescriptorVersion::DRAFT_V1`] (experimental draft layout; `#79`
/// chooses measured durable policy).
pub const DRAFT_V1_LEAF_CAPACITY: usize = 32;

/// Canonical maximum child references per manifest internal page for
/// [`ShardDescriptorVersion::DRAFT_V1`] (experimental draft layout; `#79`
/// chooses measured durable policy).
///
/// Must be `>= 3` so balanced even splitting guarantees every internal page
/// holds at least 2 children (zero unary internal pages anywhere in the tree).
pub const DRAFT_V1_INTERNAL_FANOUT: usize = 8;

/// Experimental default normative bounds for `draft-shard-v0`
/// ([`ShardDescriptorVersion::DRAFT_V1`]).
pub const DRAFT_V1_MAX_DESCRIPTOR_BYTES: usize = 65_536;
pub const DRAFT_V1_MAX_ENTRY_ROOTS: usize = 256;
pub const DRAFT_V1_MAX_STOP_BOUNDARIES: usize = 1_024;
pub const DRAFT_V1_MAX_MANIFEST_PAGE_BYTES: usize = 65_536;
pub const DRAFT_V1_MAX_MANIFEST_DEPTH: u8 = 4;
pub const DRAFT_V1_MAX_MANIFEST_PAGES: usize = 4_681;
pub const DRAFT_V1_MAX_MANIFEST_METADATA_BYTES: usize = 8 * 1024 * 1024;

/// Content identifier naming a shard via the cryptographic hash over its exact
/// canonical [`ShardDescriptor`] raw bytes (ADR 0014).
///
/// Wraps strictly a bare [`Cid`] with zero key bytes or host location metadata.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ShardId(Cid);

impl ShardId {
    /// Wraps an existing bare [`Cid`] as a [`ShardId`].
    #[must_use]
    pub const fn from_cid(cid: Cid) -> Self {
        Self(cid)
    }

    /// Computes a [`ShardId`] over exact canonical `ShardDescriptor` raw bytes.
    ///
    /// Under `draft-shard-v0` (§4.2), `ShardId` is fixed to
    /// [`CidVersion::DRAFT_V1`] and [`HashAlgorithm::DRAFT_SHA256`].
    ///
    /// # Errors
    ///
    /// Returns [`ShardError::UnsupportedCidVersion`] or
    /// [`ShardError::UnsupportedHashAlgorithm`] if the version or hash
    /// algorithm is outside the `draft-shard-v0` `ShardId` format or
    /// disallowed under `policy`.
    pub fn from_descriptor_bytes(
        version: CidVersion,
        hash_algorithm: HashAlgorithm,
        raw_bytes: &[u8],
        policy: FormatPolicy,
    ) -> Result<Self, ShardError> {
        check_shard_id_cid_params(version, hash_algorithm, policy)?;
        let cid = Cid::from_raw_bytes(version, hash_algorithm, raw_bytes).map_err(map_cid_err)?;
        Ok(Self(cid))
    }

    /// Computes a Stage 2 draft SHA-256 [`ShardId`] over `raw_bytes`.
    #[must_use]
    pub fn from_draft_sha256(raw_bytes: &[u8]) -> Self {
        Self(Cid::from_draft_sha256(raw_bytes))
    }

    /// Parses a [`ShardId`] from its self-delimiting canonical binary CID bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ShardError::MalformedEncoding`] on invalid binary CID bytes.
    pub fn from_canonical_bytes(bytes: &[u8]) -> Result<Self, ShardError> {
        Cid::from_canonical_bytes(bytes)
            .map(Self)
            .map_err(map_cid_err)
    }

    /// Parses a [`ShardId`] from canonical lowercase hexadecimal CID text.
    ///
    /// # Errors
    ///
    /// Returns [`ShardError::MalformedEncoding`] on invalid hex or CID syntax.
    pub fn from_text(text: &str) -> Result<Self, ShardError> {
        Cid::from_text(text).map(Self).map_err(map_cid_err)
    }

    /// Formats this [`ShardId`] as canonical lowercase hexadecimal text.
    #[must_use]
    pub fn to_text(&self) -> String {
        self.0.to_text()
    }

    /// Returns the underlying bare [`Cid`].
    #[must_use]
    pub const fn as_cid(&self) -> &Cid {
        &self.0
    }

    /// Consumes this [`ShardId`] and returns the underlying bare [`Cid`].
    #[must_use]
    pub fn into_cid(self) -> Cid {
        self.0
    }

    /// Returns the self-delimiting canonical binary bytes of this [`ShardId`].
    #[must_use]
    pub fn as_canonical_bytes(&self) -> &[u8] {
        self.0.as_canonical_bytes()
    }

    /// Verifies exact raw `ShardDescriptor` bytes against this [`ShardId`]
    /// within `bounds.max_descriptor_bytes` under `policy`.
    ///
    /// Enforces `draft-shard-v0` §4.2 (`CidVersion::DRAFT_V1` +
    /// `HashAlgorithm::DRAFT_SHA256`) before checking size or hashing.
    ///
    /// # Errors
    ///
    /// - [`ShardError::UnsupportedCidVersion`] /
    ///   [`ShardError::UnsupportedHashAlgorithm`] (`PolicyGap`).
    /// - [`ShardError::RawRecordTooLarge`] (`Peer`).
    /// - [`ShardError::IntegrityMismatch`] (`Peer`).
    pub fn verify_raw_bytes_within_bounds(
        &self,
        raw_bytes: &[u8],
        bounds: &ShardBounds,
        policy: FormatPolicy,
    ) -> Result<(), ShardError> {
        check_shard_id_cid_params(self.0.version(), self.0.hash_algorithm(), policy)?;
        verify_cid_raw_bytes_within_limit(
            &self.0,
            raw_bytes,
            bounds.max_descriptor_bytes,
            ShardBoundKind::DescriptorBytes,
            policy,
        )
    }
}

impl From<Cid> for ShardId {
    fn from(cid: Cid) -> Self {
        Self(cid)
    }
}

impl From<ShardId> for Cid {
    fn from(id: ShardId) -> Self {
        id.0
    }
}

impl AsRef<Cid> for ShardId {
    fn as_ref(&self) -> &Cid {
        &self.0
    }
}

impl fmt::Display for ShardId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl fmt::Debug for ShardId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ShardId").field(&self.0).finish()
    }
}

impl FromStr for ShardId {
    type Err = ShardError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_text(s)
    }
}

/// Host-layer shard descriptor and manifest format version identifier (ADR 0014).
///
/// Each supported version fixes deterministic canonical wire framing and paged
/// Merkle manifest layout rules (leaf capacity, internal fanout, balanced split
/// rule, uniform shape, and single-leaf fast path).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ShardDescriptorVersion(u8);

impl ShardDescriptorVersion {
    /// Unstable Stage 2 simulation shard descriptor/manifest version
    /// (`0x81`, draft namespace `0x80..=0xFE`).
    ///
    /// Rejected under [`FormatPolicy::DurableOnly`] and never promoted in place
    /// to a durable identifier.
    pub const DRAFT_V1: Self = Self(0x81);

    /// Wraps a raw numeric `descriptor_version` identifier.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Self {
        Self(raw)
    }

    /// Returns the raw numeric `descriptor_version` identifier.
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self.0
    }

    /// Returns `true` if this identifier lies in the unstable/draft namespace.
    #[must_use]
    pub const fn is_draft(self) -> bool {
        is_draft_id(self.0)
    }

    /// Returns `true` if this identifier lies in the frozen durable namespace.
    #[must_use]
    pub const fn is_durable(self) -> bool {
        is_durable_id(self.0)
    }

    /// Returns `true` if this build implements encoding and verification for
    /// this descriptor version.
    #[must_use]
    pub const fn is_supported(self) -> bool {
        matches!(self, Self::DRAFT_V1)
    }

    /// Returns the canonical Merkle manifest layout parameters fixed by this
    /// descriptor version, or `None` if unsupported.
    #[must_use]
    pub const fn canonical_layout(self) -> Option<ShardLayout> {
        match self {
            Self::DRAFT_V1 => Some(ShardLayout::DRAFT_V1),
            _ => None,
        }
    }

    /// Validates that this descriptor version is well-formed, supported, and
    /// permitted under `policy`.
    ///
    /// # Errors
    ///
    /// - [`ShardError::MalformedEncoding`] (`Publisher`) for reserved sentinel
    ///   bytes `0x00` and `0xFF`.
    /// - [`ShardError::UnsupportedDescriptorVersion`] (`PolicyGap`) if unknown
    ///   or a draft ID disallowed under [`FormatPolicy::DurableOnly`].
    pub const fn validate(self, policy: FormatPolicy) -> Result<ShardLayout, ShardError> {
        if self.0 == RESERVED_ZERO || self.0 == RESERVED_MAX {
            return Err(ShardError::MalformedEncoding {
                detail: "shard descriptor_version uses reserved sentinel byte",
            });
        }
        if self.is_draft() && !policy.allows_draft() {
            return Err(ShardError::UnsupportedDescriptorVersion {
                version: self,
                reason: UnsupportedVersionReason::DraftNotAllowed,
            });
        }
        match self.canonical_layout() {
            Some(layout) => Ok(layout),
            None => Err(ShardError::UnsupportedDescriptorVersion {
                version: self,
                reason: UnsupportedVersionReason::Unknown,
            }),
        }
    }
}

impl fmt::Debug for ShardDescriptorVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::DRAFT_V1 => f.write_str("ShardDescriptorVersion::DRAFT_V1"),
            Self(raw) => write!(f, "ShardDescriptorVersion(0x{raw:02x})"),
        }
    }
}

/// Domain-separated host-layer shard record kind tag (draft namespace
/// `0x80..=0xFE`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ShardRecordKind {
    /// `ShardDescriptor` record (`0x81`).
    ShardDescriptor,
    /// `ManifestPage::Leaf` record (`0x82`).
    ManifestLeafPage,
    /// `ManifestPage::Internal` record (`0x83`).
    ManifestInternalPage,
}

impl ShardRecordKind {
    /// Returns the `draft-shard-v0` wire byte for this record kind.
    #[must_use]
    pub const fn as_draft_u8(self) -> u8 {
        match self {
            Self::ShardDescriptor => DRAFT_SHARD_DESCRIPTOR_KIND,
            Self::ManifestLeafPage => DRAFT_MANIFEST_LEAF_PAGE_KIND,
            Self::ManifestInternalPage => DRAFT_MANIFEST_INTERNAL_PAGE_KIND,
        }
    }

    /// Parses a `draft-shard-v0` record kind byte.
    #[must_use]
    pub const fn from_draft_u8(raw: u8) -> Option<Self> {
        match raw {
            DRAFT_SHARD_DESCRIPTOR_KIND => Some(Self::ShardDescriptor),
            DRAFT_MANIFEST_LEAF_PAGE_KIND => Some(Self::ManifestLeafPage),
            DRAFT_MANIFEST_INTERNAL_PAGE_KIND => Some(Self::ManifestInternalPage),
            _ => None,
        }
    }
}

/// Distribution of sorted entries or child pages across one manifest level.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ShardSplitRule {
    /// Give the first groups one extra item each until the remainder is spent.
    Balanced,
    /// Fill left to right, reserving one entry or two children per later page.
    GreedyLeftPacked,
}

/// Canonical paged Merkle manifest layout rules (ADR 0014).
///
/// Only [`Self::DRAFT_V1`] is the `0x81` wire layout. Other choices are local
/// simulator inputs to `*_with_layout` functions, never negotiated or encoded.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ShardLayout {
    /// Maximum entries per leaf page.
    pub leaf_capacity: usize,
    /// Maximum children per internal page (`>= 3`).
    pub internal_fanout: usize,
    /// Use a direct leaf exactly through this count (`1..=leaf_capacity`).
    pub single_leaf_max_entries: usize,
    /// Split rule at every level, including the leaves.
    pub split_rule: ShardSplitRule,
}

impl ShardLayout {
    /// Canonical layout fixed for [`ShardDescriptorVersion::DRAFT_V1`].
    pub const DRAFT_V1: Self = Self {
        leaf_capacity: DRAFT_V1_LEAF_CAPACITY,
        internal_fanout: DRAFT_V1_INTERNAL_FANOUT,
        single_leaf_max_entries: DRAFT_V1_LEAF_CAPACITY,
        split_rule: ShardSplitRule::Balanced,
    };

    /// Rejects impossible thresholds and fanouts before computing page counts.
    pub fn validate(self) -> Result<(), ShardError> {
        let detail = if !(1..=self.leaf_capacity).contains(&self.single_leaf_max_entries) {
            "single_leaf_max_entries must be in 1..=leaf_capacity"
        } else if self.internal_fanout < 3 {
            "internal_fanout must be at least 3 to avoid unary internal pages"
        } else {
            return Ok(());
        };
        Err(ShardError::NonCanonicalLayout {
            violation: ShardLayoutViolation::InvalidParameters { detail },
        })
    }

    /// Computes the exact deterministic canonical tree plan for `total_objects`
    /// (`>= 1`).
    ///
    /// # Errors
    ///
    /// Rejects invalid layout parameters, zero objects, or page count overflow.
    pub fn plan_for(self, total_objects: u64) -> Result<CanonicalTreePlan, ShardError> {
        self.validate()?;
        if total_objects == 0 {
            return Err(ShardError::InvalidTotals {
                detail: "total_objects must be at least 1",
            });
        }
        let mut levels = Vec::new();
        let mut total_pages: u64 = 0;
        let mut items = total_objects;
        loop {
            let (capacity, minimum) = if levels.is_empty() {
                (self.leaf_capacity as u64, 1)
            } else {
                (self.internal_fanout as u64, 2)
            };
            let mut count = items.div_ceil(capacity);
            if levels.is_empty() && items > self.single_leaf_max_entries as u64 {
                count = count.max(2);
            }
            levels.push(match self.split_rule {
                ShardSplitRule::Balanced => PageSplit::balanced(items, count),
                ShardSplitRule::GreedyLeftPacked => PageSplit {
                    items,
                    count,
                    base: minimum,
                    extra_per_page: capacity - minimum,
                },
            });
            total_pages = total_pages
                .checked_add(count)
                .ok_or(ShardError::ArithmeticOverflow {
                    field: ShardOverflowField::SubtreeObjectCount,
                })?;
            if count == 1 {
                break;
            }
            items = count;
        }
        Ok(CanonicalTreePlan {
            levels,
            total_pages,
        })
    }
}

/// Each page gets `base` items, then the surplus fills pages from the left.
/// Keep the plan logarithmic even for an untrusted `u64` object count.
#[derive(Clone, Debug, PartialEq, Eq)]
struct PageSplit {
    items: u64,
    count: u64,
    base: u64,
    extra_per_page: u64,
}

impl PageSplit {
    const fn balanced(items: u64, count: u64) -> Self {
        Self {
            items,
            count,
            base: items / count,
            extra_per_page: 1,
        }
    }

    const fn surplus(&self) -> u64 {
        self.items - self.count * self.base
    }

    const fn bound(&self, pos: u64) -> u64 {
        let extra = pos.saturating_mul(self.extra_per_page);
        let surplus = self.surplus();
        pos * self.base + if extra < surplus { extra } else { surplus }
    }

    // Count fields can cross a uvarint width boundary. At most one page
    // receives a partial surplus; the others are full or have only the base.
    fn count_field_bytes(&self) -> u128 {
        let width = |n| uvarint_encoded_len(n) as u128;
        let base_bytes = width(self.base);
        let mut total = u128::from(self.count) * base_bytes;
        let surplus = self.surplus();
        if surplus != 0 {
            let full = surplus / self.extra_per_page;
            let tail = surplus % self.extra_per_page;
            total += u128::from(full) * (width(self.base + self.extra_per_page) - base_bytes);
            total += width(self.base + tail) - base_bytes;
        }
        total
    }
}

/// Exact deterministic canonical tree shape derived purely from
/// the layout and `total_objects` before fetching any manifest page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CanonicalTreePlan {
    levels: Vec<PageSplit>,
    total_pages: u64,
}

impl CanonicalTreePlan {
    /// Canonical tree depth (`0` for the single-leaf fast path; `>= 1` for
    /// multi-page internal-rooted trees).
    #[must_use]
    pub fn depth(&self) -> u8 {
        // `levels.len() <= 42` for any u64 total_objects when fanout >= 3.
        (self.levels.len() - 1) as u8
    }

    /// Exact canonical total page count across all levels (`>= 1`).
    #[must_use]
    pub const fn total_pages(&self) -> u64 {
        self.total_pages
    }

    /// Exact page count at tree level `level` (`0` = leaves, `depth()` = root).
    #[must_use]
    pub fn level_count(&self, level: u8) -> u64 {
        self.levels[usize::from(level)].count
    }

    /// Exact half-open child index range `[start, end)` at `level - 1` owned by
    /// internal node `node_idx` at `level` (`1 <= level <= depth()`).
    #[must_use]
    pub fn child_range(&self, level: u8, node_idx: u64) -> (u64, u64) {
        let split = &self.levels[usize::from(level)];
        (split.bound(node_idx), split.bound(node_idx + 1))
    }

    /// Exact half-open sorted entry index range `[start, end)` covered by node
    /// `node_idx` at `level` (`0 <= level <= depth()`).
    #[must_use]
    pub fn object_range(&self, level: u8, node_idx: u64) -> (u64, u64) {
        let mut start = node_idx;
        let mut end = node_idx + 1;
        for split in self.levels[..=usize::from(level)].iter().rev() {
            start = split.bound(start);
            end = split.bound(end);
        }
        (start, end)
    }

    /// Exact canonical `subtree_object_count` for node `node_idx` at `level`.
    #[must_use]
    pub fn subtree_object_count(&self, level: u8, node_idx: u64) -> u64 {
        let (start, end) = self.object_range(level, node_idx);
        end - start
    }

    /// Mathematical lower bound on the encoded byte length of canonical page
    /// `node_idx` at `level` (`0` = leaf, `1..=depth()` = internal).
    #[must_use]
    pub fn min_page_bytes(&self, level: u8, node_idx: u64) -> u128 {
        if level == 0 {
            let entries = self.subtree_object_count(0, node_idx);
            let header = (SHARD_RECORD_HEADER_LEN + uvarint_encoded_len(entries)) as u128;
            let min_entry_bytes = (MIN_CID_WIRE_LEN + 1) as u128;
            header + u128::from(entries) * min_entry_bytes
        } else {
            let (child_start, child_end) = self.child_range(level, node_idx);
            let fanout = child_end - child_start;
            let header = (SHARD_RECORD_HEADER_LEN + 1 + uvarint_encoded_len(fanout)) as u128;
            let min_child_bytes = (3 * MIN_CID_WIRE_LEN + 2) as u128;
            header + u128::from(fanout) * min_child_bytes
        }
    }

    /// Mathematical lower bound on encoded bytes for levels `0..=max_level`
    /// (assuming minimum 4-byte CIDs and 1-byte `uvarint` lengths), used to
    /// reject impossible `max_manifest_metadata_bytes` budgets before
    /// descending into child pages.
    #[must_use]
    pub fn min_metadata_bytes_up_to_level(&self, max_level: u8) -> u128 {
        self.levels[..=usize::from(max_level)]
            .iter()
            .enumerate()
            .map(|(level, split)| {
                let (header, item) = if level == 0 {
                    (SHARD_RECORD_HEADER_LEN, MIN_CID_WIRE_LEN + 1)
                } else {
                    (SHARD_RECORD_HEADER_LEN + 1, 3 * MIN_CID_WIRE_LEN + 2)
                };
                u128::from(split.count) * header as u128
                    + split.count_field_bytes()
                    + u128::from(split.items) * item as u128
            })
            .sum()
    }

    /// Mathematical lower bound on total manifest metadata bytes across the
    /// entire canonical tree.
    #[must_use]
    pub fn min_total_metadata_bytes(&self) -> u128 {
        self.min_metadata_bytes_up_to_level(self.depth())
    }
}

/// Deterministic front-loaded balanced split boundary for dividing `total`
/// items across `groups` (`1 <= groups <= total`, `0 <= pos <= groups`).
#[must_use]
pub const fn split_bound(total: u64, groups: u64, pos: u64) -> u64 {
    PageSplit::balanced(total, groups).bound(pos)
}

/// Deterministic front-loaded balanced half-open slice `[start, end)` for
/// group `idx` (`0 <= idx < groups <= total`).
#[must_use]
pub const fn split_range(total: u64, groups: u64, idx: u64) -> (u64, u64) {
    (
        split_bound(total, groups, idx),
        split_bound(total, groups, idx + 1),
    )
}

/// Normative size, count, and manifest-traversal bounds enforced against
/// untrusted shard descriptors and manifest pages (ADR 0014).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ShardBounds {
    /// Maximum raw encoded `ShardDescriptor` length in bytes.
    pub max_descriptor_bytes: usize,
    /// Maximum number of `entry_roots` in a `ShardDescriptor`.
    pub max_entry_roots: usize,
    /// Maximum number of `stop_boundaries` in a `ShardDescriptor`.
    pub max_stop_boundaries: usize,
    /// Maximum raw stored byte length of any single edition object
    /// (`0 < raw_byte_length <= max_raw_object_bytes`).
    pub max_raw_object_bytes: usize,
    /// Maximum raw encoded length of any single manifest page in bytes.
    pub max_manifest_page_bytes: usize,
    /// Maximum canonical Merkle manifest tree depth (`0` = single leaf).
    pub max_manifest_depth: u8,
    /// Maximum total manifest pages across the manifest tree.
    pub max_manifest_pages: usize,
    /// Maximum cumulative raw byte length across all manifest pages.
    pub max_manifest_metadata_bytes: usize,
}

impl ShardBounds {
    /// Deterministic experimental draft bounds for
    /// [`ShardDescriptorVersion::DRAFT_V1`] (`#79` chooses measured policy).
    pub const DRAFT_DEFAULT: Self = Self {
        max_descriptor_bytes: DRAFT_V1_MAX_DESCRIPTOR_BYTES,
        max_entry_roots: DRAFT_V1_MAX_ENTRY_ROOTS,
        max_stop_boundaries: DRAFT_V1_MAX_STOP_BOUNDARIES,
        max_raw_object_bytes: ObjectBounds::DRAFT_DEFAULT.max_raw_object_bytes,
        max_manifest_page_bytes: DRAFT_V1_MAX_MANIFEST_PAGE_BYTES,
        max_manifest_depth: DRAFT_V1_MAX_MANIFEST_DEPTH,
        max_manifest_pages: DRAFT_V1_MAX_MANIFEST_PAGES,
        max_manifest_metadata_bytes: DRAFT_V1_MAX_MANIFEST_METADATA_BYTES,
    };
}

/// Format parameters fixing the deterministic canonical bytes and CIDs produced
/// by shard and Merkle manifest builders (ADR 0014).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ShardFormat {
    /// Shard descriptor and manifest layout version.
    pub descriptor_version: ShardDescriptorVersion,
    /// CID format version for manifest pages and `ShardId`.
    pub cid_version: CidVersion,
    /// Hash algorithm for manifest pages and `ShardId`.
    pub hash_algorithm: HashAlgorithm,
}

impl ShardFormat {
    /// Unstable Stage 2 draft shard format (`DRAFT_V1` + `DRAFT_SHA256`).
    pub const DRAFT_V1: Self = Self {
        descriptor_version: ShardDescriptorVersion::DRAFT_V1,
        cid_version: CidVersion::DRAFT_V1,
        hash_algorithm: HashAlgorithm::DRAFT_SHA256,
    };
}

/// Aggregate object and raw-byte inventory totals committed by a shard
/// descriptor or manifest subtree.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ShardTotals {
    /// Exact count of distinct owned edition objects (`>= 1`).
    pub total_objects: u64,
    /// Exact sum of `raw_byte_length` across owned edition objects (`> 0`).
    pub total_bytes: u64,
}

/// Compact, immutable, bare-CID host-layer descriptor defining a shard
/// (ADR 0014).
///
/// Strictly contains only the six normative ADR 0014 fields:
/// `descriptor_version`, `manifest_root`, `entry_roots`, `stop_boundaries`,
/// `total_objects`, and `total_bytes`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardDescriptor {
    descriptor_version: ShardDescriptorVersion,
    manifest_root: Cid,
    entry_roots: Vec<Cid>,
    stop_boundaries: Vec<Cid>,
    total_objects: u64,
    total_bytes: u64,
}

impl ShardDescriptor {
    /// Constructs and validates a [`ShardDescriptor`] under
    /// [`ShardBounds::DRAFT_DEFAULT`] and [`FormatPolicy::AllowDraft`].
    ///
    /// # Errors
    ///
    /// Returns [`ShardError`] with `PolicyGap` on unsupported version or
    /// unverifiable `manifest_root`/`entry_roots`, or `Publisher` on any
    /// ordering, disjointness, total, or bound violation.
    pub fn new(
        descriptor_version: ShardDescriptorVersion,
        manifest_root: Cid,
        entry_roots: Vec<Cid>,
        stop_boundaries: Vec<Cid>,
        total_objects: u64,
        total_bytes: u64,
    ) -> Result<Self, ShardError> {
        Self::new_with_policy(
            descriptor_version,
            manifest_root,
            entry_roots,
            stop_boundaries,
            ShardTotals {
                total_objects,
                total_bytes,
            },
            &ShardBounds::DRAFT_DEFAULT,
            FormatPolicy::AllowDraft,
        )
    }

    /// Constructs and validates a [`ShardDescriptor`] under explicit `bounds`
    /// and `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`ShardError`] with `PolicyGap` on unsupported version or
    /// unverifiable `manifest_root`/`entry_roots`, or `Publisher` on any
    /// ordering, disjointness, total, or bound violation.
    pub fn new_with_policy(
        descriptor_version: ShardDescriptorVersion,
        manifest_root: Cid,
        entry_roots: Vec<Cid>,
        stop_boundaries: Vec<Cid>,
        totals: ShardTotals,
        bounds: &ShardBounds,
        policy: FormatPolicy,
    ) -> Result<Self, ShardError> {
        Self::new_with_layout(
            descriptor_version,
            manifest_root,
            entry_roots,
            stop_boundaries,
            totals,
            bounds,
            policy,
            ShardLayout::DRAFT_V1,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_with_layout(
        descriptor_version: ShardDescriptorVersion,
        manifest_root: Cid,
        entry_roots: Vec<Cid>,
        stop_boundaries: Vec<Cid>,
        totals: ShardTotals,
        bounds: &ShardBounds,
        policy: FormatPolicy,
        layout: ShardLayout,
    ) -> Result<Self, ShardError> {
        let descriptor = Self {
            descriptor_version,
            manifest_root,
            entry_roots,
            stop_boundaries,
            total_objects: totals.total_objects,
            total_bytes: totals.total_bytes,
        };
        descriptor.validate_with_layout(bounds, policy, layout)?;
        Ok(descriptor)
    }

    /// Re-verifies every descriptor invariant and canonical manifest traversal
    /// cap against `bounds` and `policy` (before fetching any manifest page).
    ///
    /// # Errors
    ///
    /// Returns [`ShardError`] classifying policy gaps vs publisher violations.
    pub fn validate_with_policy(
        &self,
        bounds: &ShardBounds,
        policy: FormatPolicy,
    ) -> Result<CanonicalTreePlan, ShardError> {
        self.validate_with_layout(bounds, policy, ShardLayout::DRAFT_V1)
    }

    /// Simulator-only descriptor validation. Derives all traversal caps from
    /// the caller's layout, without changing the descriptor's version or policy.
    pub fn validate_with_layout(
        &self,
        bounds: &ShardBounds,
        policy: FormatPolicy,
        layout: ShardLayout,
    ) -> Result<CanonicalTreePlan, ShardError> {
        self.descriptor_version.validate(policy)?;

        if self.entry_roots.is_empty() {
            return Err(ShardError::EmptyEntryRoots);
        }
        if self.entry_roots.len() > bounds.max_entry_roots {
            return Err(ShardError::BoundsExceeded {
                kind: ShardBoundKind::EntryRootCount,
                actual: self.entry_roots.len() as u64,
                limit: bounds.max_entry_roots as u64,
            });
        }
        validate_strictly_sorted_cids(&self.entry_roots, ShardCidListField::EntryRoots)?;

        if self.stop_boundaries.len() > bounds.max_stop_boundaries {
            return Err(ShardError::BoundsExceeded {
                kind: ShardBoundKind::StopBoundaryCount,
                actual: self.stop_boundaries.len() as u64,
                limit: bounds.max_stop_boundaries as u64,
            });
        }
        validate_strictly_sorted_cids(&self.stop_boundaries, ShardCidListField::StopBoundaries)?;
        validate_disjoint_sorted_cids(&self.entry_roots, &self.stop_boundaries)?;

        // Per ADR 0014: manifest_root and every entry_root must be verifiable
        // under active FormatPolicy (unsupported hash/version -> PolicyGap).
        check_cid_verifiable(&self.manifest_root, policy)?;
        for cid in &self.entry_roots {
            check_cid_verifiable(cid, policy)?;
        }

        validate_totals(
            self.total_objects,
            self.total_bytes,
            self.entry_roots.len() as u64,
            bounds.max_raw_object_bytes,
        )?;

        let encoded_len = descriptor_encoded_len(self).ok_or(ShardError::BoundsExceeded {
            kind: ShardBoundKind::DescriptorBytes,
            actual: u64::MAX,
            limit: bounds.max_descriptor_bytes as u64,
        })?;
        if encoded_len > bounds.max_descriptor_bytes {
            return Err(ShardError::BoundsExceeded {
                kind: ShardBoundKind::DescriptorBytes,
                actual: encoded_len as u64,
                limit: bounds.max_descriptor_bytes as u64,
            });
        }

        let plan = layout.plan_for(self.total_objects)?;
        if plan.depth() > bounds.max_manifest_depth {
            return Err(ShardError::BoundsExceeded {
                kind: ShardBoundKind::ManifestDepth,
                actual: u64::from(plan.depth()),
                limit: u64::from(bounds.max_manifest_depth),
            });
        }
        if plan.total_pages() > bounds.max_manifest_pages as u64 {
            return Err(ShardError::BoundsExceeded {
                kind: ShardBoundKind::ManifestPageCount,
                actual: plan.total_pages(),
                limit: bounds.max_manifest_pages as u64,
            });
        }
        let min_meta = plan.min_total_metadata_bytes();
        if min_meta > bounds.max_manifest_metadata_bytes as u128 {
            return Err(ShardError::BoundsExceeded {
                kind: ShardBoundKind::ManifestMetadataBytes,
                actual: u64::try_from(min_meta).unwrap_or(u64::MAX),
                limit: bounds.max_manifest_metadata_bytes as u64,
            });
        }

        Ok(plan)
    }

    /// Returns the shard descriptor format version.
    #[must_use]
    pub const fn descriptor_version(&self) -> ShardDescriptorVersion {
        self.descriptor_version
    }

    /// Returns the bare [`Cid`] of the canonical paged Merkle manifest root.
    #[must_use]
    pub const fn manifest_root(&self) -> &Cid {
        &self.manifest_root
    }

    /// Returns the canonically sorted, duplicate-free bare `entry_roots`.
    #[must_use]
    pub fn entry_roots(&self) -> &[Cid] {
        &self.entry_roots
    }

    /// Returns the canonically sorted, duplicate-free bare `stop_boundaries`.
    #[must_use]
    pub fn stop_boundaries(&self) -> &[Cid] {
        &self.stop_boundaries
    }

    /// Returns the exact count of distinct owned edition objects committed by
    /// `manifest_root`.
    #[must_use]
    pub const fn total_objects(&self) -> u64 {
        self.total_objects
    }

    /// Returns the exact sum of `raw_byte_length` across all owned edition
    /// objects committed by `manifest_root`.
    #[must_use]
    pub const fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    /// Returns `(total_objects, total_bytes)` bundled as [`ShardTotals`].
    #[must_use]
    pub const fn totals(&self) -> ShardTotals {
        ShardTotals {
            total_objects: self.total_objects,
            total_bytes: self.total_bytes,
        }
    }
}

pub(crate) fn validate_strictly_sorted_cids(
    cids: &[Cid],
    field: ShardCidListField,
) -> Result<(), ShardError> {
    for (idx, pair) in cids.windows(2).enumerate() {
        let pos = idx + 1;
        match pair[0].cmp(&pair[1]) {
            Ordering::Less => {}
            Ordering::Equal => {
                return Err(ShardError::UnsortedOrDuplicateCids {
                    field,
                    index: pos,
                    kind: LinkOrderViolation::Duplicate,
                });
            }
            Ordering::Greater => {
                return Err(ShardError::UnsortedOrDuplicateCids {
                    field,
                    index: pos,
                    kind: LinkOrderViolation::Unsorted,
                });
            }
        }
    }
    Ok(())
}

pub(crate) fn validate_disjoint_sorted_cids(a: &[Cid], b: &[Cid]) -> Result<(), ShardError> {
    let mut i = 0;
    let mut j = 0;
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
            Ordering::Equal => {
                return Err(ShardError::BoundaryOverlap { cid: a[i].clone() });
            }
        }
    }
    Ok(())
}

pub(crate) fn validate_totals(
    total_objects: u64,
    total_bytes: u64,
    min_objects: u64,
    max_raw_object_bytes: usize,
) -> Result<(), ShardError> {
    if total_objects < min_objects {
        return Err(ShardError::InvalidTotals {
            detail: "total_objects must be at least entry_roots.len()",
        });
    }
    if total_bytes == 0 {
        return Err(ShardError::InvalidTotals {
            detail: "total_bytes must be greater than zero",
        });
    }
    if total_bytes < total_objects {
        return Err(ShardError::InvalidTotals {
            detail: "total_bytes cannot be smaller than total_objects",
        });
    }
    let max_possible_bytes = u128::from(total_objects) * u128::from(max_raw_object_bytes as u64);
    if u128::from(total_bytes) > max_possible_bytes {
        return Err(ShardError::InvalidTotals {
            detail: "total_bytes exceeds total_objects * max_raw_object_bytes",
        });
    }
    Ok(())
}

/// Enforces `spec/formats/draft-shard-v0.md` §4.2: under `draft-shard-v0`,
/// `ShardId` is fixed to `draft-cid-v1` (`0x81`) and `draft-sha256` (`0x81`).
pub(crate) fn check_shard_id_cid_params(
    version: CidVersion,
    hash_algorithm: HashAlgorithm,
    policy: FormatPolicy,
) -> Result<(), ShardError> {
    if version != CidVersion::DRAFT_V1 || (!policy.allows_draft() && version.is_draft()) {
        return Err(ShardError::UnsupportedCidVersion { version });
    }
    if hash_algorithm != HashAlgorithm::DRAFT_SHA256
        || (!policy.allows_draft() && hash_algorithm.is_draft())
    {
        return Err(ShardError::UnsupportedHashAlgorithm {
            algorithm: hash_algorithm,
        });
    }
    Ok(())
}

pub(crate) fn check_cid_params_verifiable(
    version: CidVersion,
    hash_algorithm: HashAlgorithm,
    policy: FormatPolicy,
) -> Result<(), ShardError> {
    if !version.is_supported_with_policy(policy) {
        return Err(ShardError::UnsupportedCidVersion { version });
    }
    if !hash_algorithm.is_supported_with_policy(policy) {
        return Err(ShardError::UnsupportedHashAlgorithm {
            algorithm: hash_algorithm,
        });
    }
    Ok(())
}

pub(crate) fn check_cid_verifiable(cid: &Cid, policy: FormatPolicy) -> Result<(), ShardError> {
    check_cid_params_verifiable(cid.version(), cid.hash_algorithm(), policy)
}

pub(crate) fn verify_cid_raw_bytes_within_limit(
    expected_cid: &Cid,
    raw_bytes: &[u8],
    limit: usize,
    bound_kind: ShardBoundKind,
    policy: FormatPolicy,
) -> Result<(), ShardError> {
    check_cid_verifiable(expected_cid, policy)?;
    if raw_bytes.len() > limit {
        return Err(ShardError::RawRecordTooLarge {
            kind: bound_kind,
            actual: raw_bytes.len(),
            limit,
        });
    }
    expected_cid
        .verify_raw_bytes_with_policy(raw_bytes, policy)
        .map_err(map_cid_err)
}

pub(crate) fn map_cid_err(err: ObjectError) -> ShardError {
    match err {
        ObjectError::CidMismatch { expected, actual } => {
            ShardError::IntegrityMismatch { expected, actual }
        }
        ObjectError::UnsupportedCidVersion { version } => {
            ShardError::UnsupportedCidVersion { version }
        }
        ObjectError::UnsupportedHashAlgorithm { algorithm } => {
            ShardError::UnsupportedHashAlgorithm { algorithm }
        }
        ObjectError::RawObjectTooLarge { actual, limit } => ShardError::RawRecordTooLarge {
            kind: ShardBoundKind::RawObjectBytes,
            actual,
            limit,
        },
        ObjectError::MalformedEncoding { detail } => ShardError::MalformedEncoding { detail },
        ObjectError::BoundsExceeded { .. }
        | ObjectError::ResourceLimit { .. }
        | ObjectError::DraftNotAllowed { .. }
        | ObjectError::WrongEntityType
        | ObjectError::UnknownEnvelopeVersion { .. }
        | ObjectError::UnsortedOrDuplicateLinks { .. }
        | ObjectError::UnsupportedCodec { .. }
        | ObjectError::UnsupportedSchema(_)
        | ObjectError::MissingPermission
        | ObjectError::ReferenceCodecMismatch
        | ObjectError::DecryptionFailed
        | ObjectError::DecompressionFailed
        | ObjectError::LinkMismatch { .. }
        | ObjectError::KeyInPlaintext
        | ObjectError::InvalidSignature => ShardError::MalformedEncoding {
            detail: "malformed CID encoding inside shard record",
        },
    }
}
