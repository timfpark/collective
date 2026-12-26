//! Validated leaf and internal page types for canonical paged Merkle manifests
//! (ADR 0014).
//!
//! Strictly carries bare [`Cid`] values and raw byte lengths — never
//! `ObjectKey`, `ObjectRef`, or application entity schemas.

use alloc::vec::Vec;
use core::cmp::Ordering;

use crate::cid::Cid;
use crate::error::LinkOrderViolation;
use crate::id::FormatPolicy;
use crate::shard::error::{
    ShardBoundKind, ShardCidListField, ShardError, ShardLayoutViolation, ShardOverflowField,
};
use crate::shard::types::{
    ShardBounds, ShardDescriptorVersion, ShardLayout, ShardRecordKind, check_cid_verifiable,
};
use crate::shard::wire::{internal_children_encoded_len, leaf_entries_encoded_len};

/// One leaf entry in a shard's canonical paged Merkle manifest (ADR 0014).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManifestEntry {
    object_cid: Cid,
    raw_byte_length: u64,
}

impl ManifestEntry {
    /// Constructs a [`ManifestEntry`], rejecting `raw_byte_length == 0`.
    ///
    /// # Errors
    ///
    /// Returns [`ShardError::ZeroEntryByteLength`] if `raw_byte_length == 0`.
    pub fn new(object_cid: Cid, raw_byte_length: u64) -> Result<Self, ShardError> {
        if raw_byte_length == 0 {
            return Err(ShardError::ZeroEntryByteLength { object_cid });
        }
        Ok(Self {
            object_cid,
            raw_byte_length,
        })
    }

    /// Constructs a [`ManifestEntry`] from a bare [`Cid`] and raw stored object
    /// byte slice length (without copying the bytes).
    ///
    /// # Errors
    ///
    /// Returns [`ShardError::ZeroEntryByteLength`] if `raw_bytes` is empty.
    pub fn from_raw_slice(object_cid: Cid, raw_bytes: &[u8]) -> Result<Self, ShardError> {
        Self::new(object_cid, raw_bytes.len() as u64)
    }

    /// Returns the bare [`Cid`] of the owned edition object.
    #[must_use]
    pub const fn object_cid(&self) -> &Cid {
        &self.object_cid
    }

    /// Returns the committed exact raw stored byte length (`> 0`).
    #[must_use]
    pub const fn raw_byte_length(&self) -> u64 {
        self.raw_byte_length
    }
}

impl PartialOrd for ManifestEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ManifestEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.object_cid
            .cmp(&other.object_cid)
            .then_with(|| self.raw_byte_length.cmp(&other.raw_byte_length))
    }
}

/// Child page commitment stored inside a [`ManifestInternalPage`] (ADR 0014).
///
/// Commits the child page's bare CID, exact inclusive key range
/// `[min_object_cid, max_object_cid]`, and rolled-up `(subtree_object_count,
/// subtree_total_bytes)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManifestChildRef {
    child_page_cid: Cid,
    min_object_cid: Cid,
    max_object_cid: Cid,
    subtree_object_count: u64,
    subtree_total_bytes: u64,
}

impl ManifestChildRef {
    /// Constructs a [`ManifestChildRef`], validating per-child count, byte,
    /// and key-range invariants.
    ///
    /// # Errors
    ///
    /// Returns [`ShardError::InvalidTotals`] or [`ShardError::InvalidKeyRange`]
    /// if the child commitment is internally inconsistent.
    pub fn new(
        child_page_cid: Cid,
        min_object_cid: Cid,
        max_object_cid: Cid,
        subtree_object_count: u64,
        subtree_total_bytes: u64,
        max_raw_object_bytes: usize,
    ) -> Result<Self, ShardError> {
        Self::new_at_index(
            child_page_cid,
            min_object_cid,
            max_object_cid,
            subtree_object_count,
            subtree_total_bytes,
            max_raw_object_bytes,
            0,
        )
    }

    pub(crate) fn new_at_index(
        child_page_cid: Cid,
        min_object_cid: Cid,
        max_object_cid: Cid,
        subtree_object_count: u64,
        subtree_total_bytes: u64,
        max_raw_object_bytes: usize,
        child_index: usize,
    ) -> Result<Self, ShardError> {
        validate_child_ref_parts(
            &min_object_cid,
            &max_object_cid,
            subtree_object_count,
            subtree_total_bytes,
            max_raw_object_bytes,
            child_index,
        )?;
        Ok(Self {
            child_page_cid,
            min_object_cid,
            max_object_cid,
            subtree_object_count,
            subtree_total_bytes,
        })
    }

    /// Returns the bare [`Cid`] of the child manifest page.
    #[must_use]
    pub const fn child_page_cid(&self) -> &Cid {
        &self.child_page_cid
    }

    /// Returns the exact smallest `object_cid` in the child's subtree.
    #[must_use]
    pub const fn min_object_cid(&self) -> &Cid {
        &self.min_object_cid
    }

    /// Returns the exact largest `object_cid` in the child's subtree.
    #[must_use]
    pub const fn max_object_cid(&self) -> &Cid {
        &self.max_object_cid
    }

    /// Returns the exact count of `ManifestEntry` leaves in the child's subtree.
    #[must_use]
    pub const fn subtree_object_count(&self) -> u64 {
        self.subtree_object_count
    }

    /// Returns the exact sum of `raw_byte_length` across the child's subtree.
    #[must_use]
    pub const fn subtree_total_bytes(&self) -> u64 {
        self.subtree_total_bytes
    }
}

/// Validated leaf page of a canonical paged Merkle manifest (ADR 0014).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManifestLeafPage {
    descriptor_version: ShardDescriptorVersion,
    entries: Vec<ManifestEntry>,
    total_bytes: u64,
}

impl ManifestLeafPage {
    /// Constructs and validates a [`ManifestLeafPage`] under `bounds` and
    /// `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`ShardError`] on unsupported version, empty/oversized leaf,
    /// unsorted/duplicate entries, out-of-bound `raw_byte_length`, or
    /// arithmetic overflow.
    pub fn new(
        descriptor_version: ShardDescriptorVersion,
        entries: Vec<ManifestEntry>,
        bounds: &ShardBounds,
        policy: FormatPolicy,
    ) -> Result<Self, ShardError> {
        Self::new_with_layout(
            descriptor_version,
            entries,
            bounds,
            policy,
            ShardLayout::DRAFT_V1,
        )
    }

    pub(crate) fn new_with_layout(
        descriptor_version: ShardDescriptorVersion,
        entries: Vec<ManifestEntry>,
        bounds: &ShardBounds,
        policy: FormatPolicy,
        layout: ShardLayout,
    ) -> Result<Self, ShardError> {
        descriptor_version.validate(policy)?;
        let total_bytes = validate_leaf_page_parts(layout, &entries, bounds)?;
        Ok(Self {
            descriptor_version,
            entries,
            total_bytes,
        })
    }

    /// Re-verifies every leaf-page invariant and bound against `bounds` and
    /// `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`ShardError`] if version policy, entry byte limits, ordering,
    /// overflow, or `max_manifest_page_bytes` fails under `bounds`/`policy`.
    pub fn validate_with_policy(
        &self,
        bounds: &ShardBounds,
        policy: FormatPolicy,
    ) -> Result<(), ShardError> {
        let layout = self.descriptor_version.validate(policy)?;
        validate_leaf_page_parts(layout, &self.entries, bounds)?;
        Ok(())
    }

    /// Returns the shard descriptor format version committed by this leaf page.
    #[must_use]
    pub const fn descriptor_version(&self) -> ShardDescriptorVersion {
        self.descriptor_version
    }

    /// Returns the canonically sorted, duplicate-free manifest entries.
    #[must_use]
    pub fn entries(&self) -> &[ManifestEntry] {
        &self.entries
    }

    /// Returns the first (smallest) `object_cid` in this non-empty leaf.
    #[must_use]
    pub fn min_object_cid(&self) -> &Cid {
        &self.entries[0].object_cid
    }

    /// Returns the last (largest) `object_cid` in this non-empty leaf.
    #[must_use]
    pub fn max_object_cid(&self) -> &Cid {
        &self.entries[self.entries.len() - 1].object_cid
    }

    /// Returns the exact count of entries in this leaf (`>= 1`).
    #[must_use]
    pub fn object_count(&self) -> u64 {
        self.entries.len() as u64
    }

    /// Returns the exact checked sum of `raw_byte_length` across this leaf.
    #[must_use]
    pub const fn total_bytes(&self) -> u64 {
        self.total_bytes
    }
}

/// Validated internal page of a canonical paged Merkle manifest (ADR 0014).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManifestInternalPage {
    descriptor_version: ShardDescriptorVersion,
    tree_level: u8,
    children: Vec<ManifestChildRef>,
    total_objects: u64,
    total_bytes: u64,
}

impl ManifestInternalPage {
    /// Constructs and validates a [`ManifestInternalPage`] under `bounds` and
    /// `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`ShardError`] on unsupported version, invalid `tree_level`,
    /// empty/unary/over-fanout child list, invalid or overlapping key ranges,
    /// duplicate `child_page_cid`, checked subtotal overflow, or unverifiable
    /// `child_page_cid`.
    pub fn new(
        descriptor_version: ShardDescriptorVersion,
        tree_level: u8,
        children: Vec<ManifestChildRef>,
        bounds: &ShardBounds,
        policy: FormatPolicy,
    ) -> Result<Self, ShardError> {
        Self::new_with_layout(
            descriptor_version,
            tree_level,
            children,
            bounds,
            policy,
            ShardLayout::DRAFT_V1,
        )
    }

    pub(crate) fn new_with_layout(
        descriptor_version: ShardDescriptorVersion,
        tree_level: u8,
        children: Vec<ManifestChildRef>,
        bounds: &ShardBounds,
        policy: FormatPolicy,
        layout: ShardLayout,
    ) -> Result<Self, ShardError> {
        descriptor_version.validate(policy)?;
        let (total_objects, total_bytes) =
            validate_internal_page_parts(layout, tree_level, &children, bounds, policy)?;
        Ok(Self {
            descriptor_version,
            tree_level,
            children,
            total_objects,
            total_bytes,
        })
    }

    /// Re-verifies every internal-page invariant and bound against `bounds` and
    /// `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`ShardError`] if version policy, `max_manifest_depth`,
    /// child subtree byte/range invariants, CID verifiability, or
    /// `max_manifest_page_bytes` fails under `bounds`/`policy`.
    pub fn validate_with_policy(
        &self,
        bounds: &ShardBounds,
        policy: FormatPolicy,
    ) -> Result<(), ShardError> {
        validate_internal_page_parts(
            self.descriptor_version.validate(policy)?,
            self.tree_level,
            &self.children,
            bounds,
            policy,
        )?;
        Ok(())
    }

    /// Returns the shard descriptor format version committed by this page.
    #[must_use]
    pub const fn descriptor_version(&self) -> ShardDescriptorVersion {
        self.descriptor_version
    }

    /// Returns the canonical height above leaves (`>= 1`).
    #[must_use]
    pub const fn tree_level(&self) -> u8 {
        self.tree_level
    }

    /// Returns the canonically ordered child commitments (`2..=internal_fanout`).
    #[must_use]
    pub fn children(&self) -> &[ManifestChildRef] {
        &self.children
    }

    /// Returns the exact smallest `object_cid` across all children.
    #[must_use]
    pub fn min_object_cid(&self) -> &Cid {
        &self.children[0].min_object_cid
    }

    /// Returns the exact largest `object_cid` across all children.
    #[must_use]
    pub fn max_object_cid(&self) -> &Cid {
        &self.children[self.children.len() - 1].max_object_cid
    }

    /// Returns the checked sum of `subtree_object_count` across all children.
    #[must_use]
    pub const fn total_objects(&self) -> u64 {
        self.total_objects
    }

    /// Returns the checked sum of `subtree_total_bytes` across all children.
    #[must_use]
    pub const fn total_bytes(&self) -> u64 {
        self.total_bytes
    }
}

/// Either a leaf or an internal page of a canonical paged Merkle manifest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ManifestPage {
    /// Leaf page directly listing sorted unique [`ManifestEntry`] records.
    Leaf(ManifestLeafPage),
    /// Internal page committing child pages, key ranges, and subtotals.
    Internal(ManifestInternalPage),
}

impl ManifestPage {
    /// Returns the shard descriptor format version of this page.
    #[must_use]
    pub const fn descriptor_version(&self) -> ShardDescriptorVersion {
        match self {
            Self::Leaf(page) => page.descriptor_version(),
            Self::Internal(page) => page.descriptor_version(),
        }
    }

    /// Returns the [`ShardRecordKind`] of this page.
    #[must_use]
    pub const fn record_kind(&self) -> ShardRecordKind {
        match self {
            Self::Leaf(_) => ShardRecordKind::ManifestLeafPage,
            Self::Internal(_) => ShardRecordKind::ManifestInternalPage,
        }
    }

    /// Returns the smallest `object_cid` committed by this page.
    #[must_use]
    pub fn min_object_cid(&self) -> &Cid {
        match self {
            Self::Leaf(page) => page.min_object_cid(),
            Self::Internal(page) => page.min_object_cid(),
        }
    }

    /// Returns the largest `object_cid` committed by this page.
    #[must_use]
    pub fn max_object_cid(&self) -> &Cid {
        match self {
            Self::Leaf(page) => page.max_object_cid(),
            Self::Internal(page) => page.max_object_cid(),
        }
    }

    /// Returns the total object count committed by this page.
    #[must_use]
    pub fn total_objects(&self) -> u64 {
        match self {
            Self::Leaf(page) => page.object_count(),
            Self::Internal(page) => page.total_objects(),
        }
    }

    /// Re-verifies every bound- and policy-dependent invariant of this page
    /// against `bounds` and `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`ShardError`] if version policy, encoded page length,
    /// `max_raw_object_bytes`, `max_manifest_depth`, or child CID verifiability
    /// fails under `bounds`/`policy`.
    pub fn validate_with_policy(
        &self,
        bounds: &ShardBounds,
        policy: FormatPolicy,
    ) -> Result<(), ShardError> {
        self.validate_with_layout(bounds, policy, ShardLayout::DRAFT_V1)
    }

    /// Recheck page-local invariants for a simulator candidate. Only a
    /// complete manifest traversal can verify the page's position and split.
    pub fn validate_with_layout(
        &self,
        bounds: &ShardBounds,
        policy: FormatPolicy,
        layout: ShardLayout,
    ) -> Result<(), ShardError> {
        self.descriptor_version().validate(policy)?;
        match self {
            Self::Leaf(page) => {
                validate_leaf_page_parts(layout, page.entries(), bounds)?;
            }
            Self::Internal(page) => {
                validate_internal_page_parts(
                    layout,
                    page.tree_level(),
                    page.children(),
                    bounds,
                    policy,
                )?;
            }
        }
        Ok(())
    }

    /// Returns the total byte sum committed by this page.
    #[must_use]
    pub const fn total_bytes(&self) -> u64 {
        match self {
            Self::Leaf(page) => page.total_bytes(),
            Self::Internal(page) => page.total_bytes(),
        }
    }
}

fn validate_leaf_page_parts(
    layout: ShardLayout,
    entries: &[ManifestEntry],
    bounds: &ShardBounds,
) -> Result<u64, ShardError> {
    layout.validate()?;
    if entries.is_empty() {
        return Err(ShardError::NonCanonicalLayout {
            violation: ShardLayoutViolation::EmptyPage,
        });
    }
    if entries.len() > layout.leaf_capacity {
        return Err(ShardError::NonCanonicalLayout {
            violation: ShardLayoutViolation::LeafExceedsCapacity {
                actual: entries.len(),
                limit: layout.leaf_capacity,
            },
        });
    }

    let mut total_bytes: u64 = 0;
    for (idx, entry) in entries.iter().enumerate() {
        if entry.raw_byte_length == 0 {
            return Err(ShardError::ZeroEntryByteLength {
                object_cid: entry.object_cid.clone(),
            });
        }
        if entry.raw_byte_length > bounds.max_raw_object_bytes as u64 {
            return Err(ShardError::BoundsExceeded {
                kind: ShardBoundKind::RawObjectBytes,
                actual: entry.raw_byte_length,
                limit: bounds.max_raw_object_bytes as u64,
            });
        }
        if idx > 0 {
            match entries[idx - 1].object_cid.cmp(&entry.object_cid) {
                Ordering::Less => {}
                Ordering::Equal => {
                    return Err(ShardError::UnsortedOrDuplicateCids {
                        field: ShardCidListField::ManifestEntries,
                        index: idx,
                        kind: LinkOrderViolation::Duplicate,
                    });
                }
                Ordering::Greater => {
                    return Err(ShardError::UnsortedOrDuplicateCids {
                        field: ShardCidListField::ManifestEntries,
                        index: idx,
                        kind: LinkOrderViolation::Unsorted,
                    });
                }
            }
        }
        total_bytes = total_bytes.checked_add(entry.raw_byte_length).ok_or(
            ShardError::ArithmeticOverflow {
                field: ShardOverflowField::LeafTotalBytes,
            },
        )?;
    }

    let encoded_len = leaf_entries_encoded_len(entries).ok_or(ShardError::BoundsExceeded {
        kind: ShardBoundKind::ManifestPageBytes,
        actual: u64::MAX,
        limit: bounds.max_manifest_page_bytes as u64,
    })?;
    if encoded_len > bounds.max_manifest_page_bytes {
        return Err(ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestPageBytes,
            actual: encoded_len as u64,
            limit: bounds.max_manifest_page_bytes as u64,
        });
    }

    Ok(total_bytes)
}

fn validate_internal_page_parts(
    layout: ShardLayout,
    tree_level: u8,
    children: &[ManifestChildRef],
    bounds: &ShardBounds,
    policy: FormatPolicy,
) -> Result<(u64, u64), ShardError> {
    layout.validate()?;
    if tree_level == 0 {
        return Err(ShardError::NonCanonicalLayout {
            violation: ShardLayoutViolation::UnexpectedTreeLevel {
                expected: 1,
                actual: 0,
            },
        });
    }
    if tree_level > bounds.max_manifest_depth {
        return Err(ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestDepth,
            actual: u64::from(tree_level),
            limit: u64::from(bounds.max_manifest_depth),
        });
    }
    if children.is_empty() {
        return Err(ShardError::NonCanonicalLayout {
            violation: ShardLayoutViolation::EmptyPage,
        });
    }
    if children.len() == 1 {
        return Err(ShardError::NonCanonicalLayout {
            violation: ShardLayoutViolation::UnaryInternalPage,
        });
    }
    if children.len() > layout.internal_fanout {
        return Err(ShardError::NonCanonicalLayout {
            violation: ShardLayoutViolation::FanoutExceedsCapacity {
                actual: children.len(),
                limit: layout.internal_fanout,
            },
        });
    }

    let mut total_objects: u64 = 0;
    let mut total_bytes: u64 = 0;
    for (idx, child) in children.iter().enumerate() {
        validate_child_ref_parts(
            &child.min_object_cid,
            &child.max_object_cid,
            child.subtree_object_count,
            child.subtree_total_bytes,
            bounds.max_raw_object_bytes,
            idx,
        )?;
        if idx > 0 && children[idx - 1].max_object_cid >= child.min_object_cid {
            return Err(ShardError::OverlappingOrUnsortedChildRanges { child_index: idx });
        }
        for prev in &children[..idx] {
            if prev.child_page_cid == child.child_page_cid {
                return Err(ShardError::NonCanonicalLayout {
                    violation: ShardLayoutViolation::DuplicateChildPageCid { child_index: idx },
                });
            }
        }
        total_objects = total_objects
            .checked_add(child.subtree_object_count)
            .ok_or(ShardError::ArithmeticOverflow {
                field: ShardOverflowField::SubtreeObjectCount,
            })?;
        total_bytes = total_bytes.checked_add(child.subtree_total_bytes).ok_or(
            ShardError::ArithmeticOverflow {
                field: ShardOverflowField::SubtreeTotalBytes,
            },
        )?;
    }

    // After structural/publisher checks pass, confirm every child_page_cid
    // is verifiable under active policy (unfamiliar hash -> PolicyGap).
    for child in children {
        check_cid_verifiable(&child.child_page_cid, policy)?;
    }

    let encoded_len =
        internal_children_encoded_len(children).ok_or(ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestPageBytes,
            actual: u64::MAX,
            limit: bounds.max_manifest_page_bytes as u64,
        })?;
    if encoded_len > bounds.max_manifest_page_bytes {
        return Err(ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestPageBytes,
            actual: encoded_len as u64,
            limit: bounds.max_manifest_page_bytes as u64,
        });
    }

    Ok((total_objects, total_bytes))
}

pub(crate) fn validate_child_ref_parts(
    min_object_cid: &Cid,
    max_object_cid: &Cid,
    subtree_object_count: u64,
    subtree_total_bytes: u64,
    max_raw_object_bytes: usize,
    child_index: usize,
) -> Result<(), ShardError> {
    if subtree_object_count == 0 {
        return Err(ShardError::InvalidTotals {
            detail: "child subtree_object_count must be at least 1",
        });
    }
    if subtree_total_bytes < subtree_object_count {
        return Err(ShardError::InvalidTotals {
            detail: "child subtree_total_bytes cannot be smaller than subtree_object_count",
        });
    }
    let max_possible = u128::from(subtree_object_count) * u128::from(max_raw_object_bytes as u64);
    if u128::from(subtree_total_bytes) > max_possible {
        return Err(ShardError::InvalidTotals {
            detail: "child subtree_total_bytes exceeds subtree_object_count * max_raw_object_bytes",
        });
    }
    match min_object_cid.cmp(max_object_cid) {
        Ordering::Greater => {
            return Err(ShardError::InvalidKeyRange { child_index });
        }
        Ordering::Equal if subtree_object_count > 1 => {
            return Err(ShardError::InvalidKeyRange { child_index });
        }
        Ordering::Less if subtree_object_count == 1 => {
            return Err(ShardError::InvalidKeyRange { child_index });
        }
        Ordering::Equal | Ordering::Less => {}
    }
    Ok(())
}
