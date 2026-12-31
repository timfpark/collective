//! Deterministic canonical paged Merkle manifest builder and pure verifier
//! (ADR 0014).
//!
//! Operates strictly over bare [`Cid`] values and raw bytes with zero I/O,
//! clocks, ambient randomness, or decryption keys.

use alloc::borrow::Cow;
use alloc::collections::BTreeMap;
use alloc::vec;
use alloc::vec::Vec;
use core::cmp::Ordering;

use crate::cid::Cid;
use crate::id::FormatPolicy;
use crate::shard::error::{ShardBoundKind, ShardError, ShardLayoutViolation, ShardOverflowField};
use crate::shard::page::{
    ManifestChildRef, ManifestEntry, ManifestInternalPage, ManifestLeafPage, ManifestPage,
};
use crate::shard::types::{
    CanonicalTreePlan, ShardBounds, ShardDescriptor, ShardDescriptorVersion, ShardFormat, ShardId,
    ShardLayout, ShardRecordKind, ShardTotals, check_cid_params_verifiable, map_cid_err,
    verify_cid_raw_bytes_within_limit,
};
use crate::shard::wire::{
    decode_manifest_page_with_layout, decode_record_header_for_version,
    encode_manifest_page_with_layout, encode_shard_descriptor_with_layout,
};

/// A single encoded canonical manifest page pairing its bare [`Cid`], parsed
/// [`ManifestPage`], and exact canonical raw wire bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedManifestPage {
    cid: Cid,
    page: ManifestPage,
    raw_bytes: Vec<u8>,
}

impl EncodedManifestPage {
    /// Returns the content identifier computed over [`Self::raw_bytes`].
    #[must_use]
    pub const fn cid(&self) -> &Cid {
        &self.cid
    }

    /// Returns the validated [`ManifestPage`].
    #[must_use]
    pub const fn page(&self) -> &ManifestPage {
        &self.page
    }

    /// Returns the exact canonical raw encoded bytes of this page.
    #[must_use]
    pub fn raw_bytes(&self) -> &[u8] {
        &self.raw_bytes
    }
}

/// Output of deterministic canonical paged Merkle manifest construction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BuiltManifest {
    descriptor_version: ShardDescriptorVersion,
    manifest_root: Cid,
    total_objects: u64,
    total_bytes: u64,
    depth: u8,
    manifest_metadata_bytes: usize,
    pages: BTreeMap<Cid, Vec<u8>>,
    ordered_pages: Vec<EncodedManifestPage>,
}

impl BuiltManifest {
    /// Returns the shard descriptor format version used to build this manifest.
    #[must_use]
    pub const fn descriptor_version(&self) -> ShardDescriptorVersion {
        self.descriptor_version
    }

    /// Returns the bare [`Cid`] of the manifest root page.
    #[must_use]
    pub const fn manifest_root(&self) -> &Cid {
        &self.manifest_root
    }

    /// Returns the exact count of distinct owned objects committed.
    #[must_use]
    pub const fn total_objects(&self) -> u64 {
        self.total_objects
    }

    /// Returns the exact sum of `raw_byte_length` across all owned objects.
    #[must_use]
    pub const fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    /// Returns the canonical tree depth (`0` = single-leaf fast path).
    #[must_use]
    pub const fn depth(&self) -> u8 {
        self.depth
    }

    /// Returns the cumulative raw byte length across all manifest pages.
    #[must_use]
    pub const fn manifest_metadata_bytes(&self) -> usize {
        self.manifest_metadata_bytes
    }

    /// Returns all encoded manifest pages indexed by their bare [`Cid`].
    ///
    /// Implements [`ManifestPageLookup`] directly for immediate verification.
    #[must_use]
    pub const fn pages(&self) -> &BTreeMap<Cid, Vec<u8>> {
        &self.pages
    }

    /// Returns all encoded manifest pages in deterministic build order
    /// (leaves left-to-right, then internal levels bottom-up ending with
    /// `manifest_root`).
    #[must_use]
    pub fn ordered_pages(&self) -> &[EncodedManifestPage] {
        &self.ordered_pages
    }
}

/// Complete built shard pairing its [`ShardId`], canonical [`ShardDescriptor`],
/// raw descriptor bytes, and canonical [`BuiltManifest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BuiltShard {
    shard_id: ShardId,
    descriptor: ShardDescriptor,
    descriptor_bytes: Vec<u8>,
    manifest: BuiltManifest,
}

impl BuiltShard {
    /// Returns the bare [`ShardId`] over [`Self::descriptor_bytes`].
    #[must_use]
    pub const fn shard_id(&self) -> &ShardId {
        &self.shard_id
    }

    /// Returns the validated [`ShardDescriptor`].
    #[must_use]
    pub const fn descriptor(&self) -> &ShardDescriptor {
        &self.descriptor
    }

    /// Returns the exact canonical raw bytes of [`Self::descriptor`].
    #[must_use]
    pub fn descriptor_bytes(&self) -> &[u8] {
        &self.descriptor_bytes
    }

    /// Returns the built canonical paged Merkle manifest.
    #[must_use]
    pub const fn manifest(&self) -> &BuiltManifest {
        &self.manifest
    }
}

/// Canonicalizes an arbitrary-order sequence of [`ManifestEntry`] values into
/// strictly ascending, duplicate-free canonical `object_cid` order.
///
/// Exact duplicate `(object_cid, raw_byte_length)` entries (for example from a
/// DAG-diamond traversal) are deduplicated; conflicting `raw_byte_length`
/// values for the same `object_cid` are rejected immediately.
///
/// # Errors
///
/// - [`ShardError::InvalidTotals`] if the input sequence is empty.
/// - [`ShardError::ZeroEntryByteLength`] if any entry has `raw_byte_length == 0`.
/// - [`ShardError::BoundsExceeded`] if any `raw_byte_length > bounds.max_raw_object_bytes`.
/// - [`ShardError::EntryByteLengthMismatch`] if the same `object_cid` appears
///   with two different `raw_byte_length` values.
pub fn canonicalize_manifest_entries(
    entries: impl IntoIterator<Item = ManifestEntry>,
    bounds: &ShardBounds,
) -> Result<Vec<ManifestEntry>, ShardError> {
    let mut sorted: Vec<ManifestEntry> = entries.into_iter().collect();
    if sorted.is_empty() {
        return Err(ShardError::InvalidTotals {
            detail: "manifest must contain at least one entry",
        });
    }
    for entry in &sorted {
        if entry.raw_byte_length() == 0 {
            return Err(ShardError::ZeroEntryByteLength {
                object_cid: entry.object_cid().clone(),
            });
        }
        if entry.raw_byte_length() > bounds.max_raw_object_bytes as u64 {
            return Err(ShardError::BoundsExceeded {
                kind: ShardBoundKind::RawObjectBytes,
                actual: entry.raw_byte_length(),
                limit: bounds.max_raw_object_bytes as u64,
            });
        }
    }
    sorted.sort();

    let mut deduped: Vec<ManifestEntry> = Vec::with_capacity(sorted.len());
    for entry in sorted {
        if let Some(prev) = deduped.last()
            && prev.object_cid() == entry.object_cid()
        {
            if prev.raw_byte_length() != entry.raw_byte_length() {
                return Err(ShardError::EntryByteLengthMismatch {
                    object_cid: entry.object_cid().clone(),
                    expected: prev.raw_byte_length(),
                    actual: entry.raw_byte_length(),
                });
            }
            continue;
        }
        deduped.push(entry);
    }
    Ok(deduped)
}

/// Builds a deterministic canonical paged Merkle manifest over an arbitrary-order
/// collection of [`ManifestEntry`] values (ADR 0014).
///
/// Identical object sets under any input order produce bit-for-bit identical
/// manifest pages and `manifest_root`. When `total_objects <= leaf_capacity`,
/// emits the direct single-leaf fast path (`depth == 0`, `manifest_root` names
/// the leaf directly).
///
/// # Errors
///
/// Returns [`ShardError`] on policy violation, empty/invalid entries,
/// conflicting duplicate lengths, arithmetic overflow, or exceeded bounds.
pub fn build_manifest(
    format: ShardFormat,
    entries: impl IntoIterator<Item = ManifestEntry>,
    bounds: &ShardBounds,
    policy: FormatPolicy,
) -> Result<BuiltManifest, ShardError> {
    build_manifest_with_layout(format, entries, bounds, policy, ShardLayout::DRAFT_V1)
}

/// Builds a simulator manifest under an explicit layout. The layout is
/// out-of-band: pass it unchanged to [`verify_manifest_with_layout`].
pub fn build_manifest_with_layout(
    format: ShardFormat,
    entries: impl IntoIterator<Item = ManifestEntry>,
    bounds: &ShardBounds,
    policy: FormatPolicy,
    layout: ShardLayout,
) -> Result<BuiltManifest, ShardError> {
    let descriptor_version = format.descriptor_version;
    let cid_version = format.cid_version;
    let hash_algorithm = format.hash_algorithm;
    descriptor_version.validate(policy)?;
    check_cid_params_verifiable(cid_version, hash_algorithm, policy)?;

    let canonical = canonicalize_manifest_entries(entries, bounds)?;
    let total_objects = canonical.len() as u64;
    let plan = layout.plan_for(total_objects)?;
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

    let mut pages = BTreeMap::new();
    let mut ordered_pages = Vec::with_capacity(plan.total_pages() as usize);
    let mut manifest_metadata_bytes: usize = 0;

    // Level 0: build leaf pages in canonical key order.
    let p0 = plan.level_count(0);
    let mut current_level_refs = Vec::with_capacity(p0 as usize);
    let mut total_bytes: u64 = 0;

    for leaf_idx in 0..p0 {
        let (start, end) = plan.object_range(0, leaf_idx);
        let slice = canonical[start as usize..end as usize].to_vec();
        let leaf =
            ManifestLeafPage::new_with_layout(descriptor_version, slice, bounds, policy, layout)?;
        total_bytes =
            total_bytes
                .checked_add(leaf.total_bytes())
                .ok_or(ShardError::ArithmeticOverflow {
                    field: ShardOverflowField::LeafTotalBytes,
                })?;

        let page = ManifestPage::Leaf(leaf);
        let raw_bytes = encode_manifest_page_with_layout(&page, bounds, policy, layout)?;
        manifest_metadata_bytes = manifest_metadata_bytes.checked_add(raw_bytes.len()).ok_or(
            ShardError::ArithmeticOverflow {
                field: ShardOverflowField::ManifestMetadataBytes,
            },
        )?;
        if manifest_metadata_bytes > bounds.max_manifest_metadata_bytes {
            return Err(ShardError::BoundsExceeded {
                kind: ShardBoundKind::ManifestMetadataBytes,
                actual: manifest_metadata_bytes as u64,
                limit: bounds.max_manifest_metadata_bytes as u64,
            });
        }

        let cid =
            Cid::from_raw_bytes(cid_version, hash_algorithm, &raw_bytes).map_err(map_cid_err)?;
        let child_ref = ManifestChildRef::new(
            cid.clone(),
            page.min_object_cid().clone(),
            page.max_object_cid().clone(),
            page.total_objects(),
            page.total_bytes(),
            bounds.max_raw_object_bytes,
        )?;
        pages.insert(cid.clone(), raw_bytes.clone());
        ordered_pages.push(EncodedManifestPage {
            cid,
            page,
            raw_bytes,
        });
        current_level_refs.push(child_ref);
    }

    // Levels 1..=depth: build internal pages bottom-up.
    for level in 1..=plan.depth() {
        let ph = plan.level_count(level);
        let mut next_level_refs = Vec::with_capacity(ph as usize);

        for node_idx in 0..ph {
            let (start, end) = plan.child_range(level, node_idx);
            let children = current_level_refs[start as usize..end as usize].to_vec();
            let internal = ManifestInternalPage::new_with_layout(
                descriptor_version,
                level,
                children,
                bounds,
                policy,
                layout,
            )?;
            let page = ManifestPage::Internal(internal);
            let raw_bytes = encode_manifest_page_with_layout(&page, bounds, policy, layout)?;
            manifest_metadata_bytes = manifest_metadata_bytes.checked_add(raw_bytes.len()).ok_or(
                ShardError::ArithmeticOverflow {
                    field: ShardOverflowField::ManifestMetadataBytes,
                },
            )?;
            if manifest_metadata_bytes > bounds.max_manifest_metadata_bytes {
                return Err(ShardError::BoundsExceeded {
                    kind: ShardBoundKind::ManifestMetadataBytes,
                    actual: manifest_metadata_bytes as u64,
                    limit: bounds.max_manifest_metadata_bytes as u64,
                });
            }

            let cid = Cid::from_raw_bytes(cid_version, hash_algorithm, &raw_bytes)
                .map_err(map_cid_err)?;
            let child_ref = ManifestChildRef::new(
                cid.clone(),
                page.min_object_cid().clone(),
                page.max_object_cid().clone(),
                page.total_objects(),
                page.total_bytes(),
                bounds.max_raw_object_bytes,
            )?;
            pages.insert(cid.clone(), raw_bytes.clone());
            ordered_pages.push(EncodedManifestPage {
                cid,
                page,
                raw_bytes,
            });
            next_level_refs.push(child_ref);
        }

        current_level_refs = next_level_refs;
    }

    let manifest_root = current_level_refs[0].child_page_cid().clone();

    Ok(BuiltManifest {
        descriptor_version,
        manifest_root,
        total_objects,
        total_bytes,
        depth: plan.depth(),
        manifest_metadata_bytes,
        pages,
        ordered_pages,
    })
}

/// Builds a complete deterministic [`BuiltShard`] (canonical paged Merkle
/// manifest, canonical [`ShardDescriptor`], raw descriptor bytes, and
/// [`ShardId`]) from arbitrary-order `entries`, `entry_roots`, and
/// `stop_boundaries` (ADR 0014).
///
/// Validates that every `entry_root` appears in the canonical manifest and that
/// no `stop_boundary` overlaps the manifest.
///
/// # Errors
///
/// Returns [`ShardError`] on any policy, bound, ordering, membership, or
/// boundary-overlap failure.
pub fn build_shard(
    format: ShardFormat,
    entries: impl IntoIterator<Item = ManifestEntry>,
    entry_roots: impl IntoIterator<Item = Cid>,
    stop_boundaries: impl IntoIterator<Item = Cid>,
    bounds: &ShardBounds,
    policy: FormatPolicy,
) -> Result<BuiltShard, ShardError> {
    build_shard_with_layout(
        format,
        entries,
        entry_roots,
        stop_boundaries,
        bounds,
        policy,
        ShardLayout::DRAFT_V1,
    )
}

/// Builds a local comparison candidate without assigning a new version ID.
/// Nonstandard layouts are not valid alternatives to the `0x81` wire format.
pub fn build_shard_with_layout(
    format: ShardFormat,
    entries: impl IntoIterator<Item = ManifestEntry>,
    entry_roots: impl IntoIterator<Item = Cid>,
    stop_boundaries: impl IntoIterator<Item = Cid>,
    bounds: &ShardBounds,
    policy: FormatPolicy,
    layout: ShardLayout,
) -> Result<BuiltShard, ShardError> {
    let canonical_entries = canonicalize_manifest_entries(entries, bounds)?;

    let mut canonical_roots: Vec<Cid> = entry_roots.into_iter().collect();
    canonical_roots.sort();
    canonical_roots.dedup();

    let mut canonical_stops: Vec<Cid> = stop_boundaries.into_iter().collect();
    canonical_stops.sort();
    canonical_stops.dedup();

    // Verify membership and disjointness against M(S) before encoding pages.
    check_entries_disjoint_from_boundaries(&canonical_entries, &canonical_stops)?;
    check_entry_roots_present(&canonical_entries, &canonical_roots)?;

    let manifest = build_manifest_with_layout(format, canonical_entries, bounds, policy, layout)?;

    let descriptor = ShardDescriptor::new_with_layout(
        format.descriptor_version,
        manifest.manifest_root().clone(),
        canonical_roots,
        canonical_stops,
        ShardTotals {
            total_objects: manifest.total_objects(),
            total_bytes: manifest.total_bytes(),
        },
        bounds,
        policy,
        layout,
    )?;
    let descriptor_bytes =
        encode_shard_descriptor_with_layout(&descriptor, bounds, policy, layout)?;
    let shard_id = ShardId::from_descriptor_bytes(
        format.cid_version,
        format.hash_algorithm,
        &descriptor_bytes,
        policy,
    )?;

    Ok(BuiltShard {
        shard_id,
        descriptor,
        descriptor_bytes,
        manifest,
    })
}

/// Zero-I/O synchronous lookup supplying unverified raw manifest page bytes
/// keyed by bare [`Cid`] for pure Merkle manifest verification (ADR 0014).
pub trait ManifestPageLookup {
    /// Returns raw unverified bytes for `page_cid`, or `None` if not yet held.
    fn lookup_manifest_page(&self, page_cid: &Cid) -> Option<Cow<'_, [u8]>>;
}

impl<T: ManifestPageLookup + ?Sized> ManifestPageLookup for &T {
    fn lookup_manifest_page(&self, page_cid: &Cid) -> Option<Cow<'_, [u8]>> {
        (**self).lookup_manifest_page(page_cid)
    }
}

impl ManifestPageLookup for BTreeMap<Cid, Vec<u8>> {
    fn lookup_manifest_page(&self, page_cid: &Cid) -> Option<Cow<'_, [u8]>> {
        self.get(page_cid).map(|b| Cow::Borrowed(b.as_slice()))
    }
}

impl ManifestPageLookup for BTreeMap<Cid, &[u8]> {
    fn lookup_manifest_page(&self, page_cid: &Cid) -> Option<Cow<'_, [u8]>> {
        self.get(page_cid).map(|b| Cow::Borrowed(*b))
    }
}

/// Closure adapter implementing [`ManifestPageLookup`].
pub struct FnManifestPageLookup<F>(pub F);

impl<F> ManifestPageLookup for FnManifestPageLookup<F>
where
    F: Fn(&Cid) -> Option<Vec<u8>>,
{
    fn lookup_manifest_page(&self, page_cid: &Cid) -> Option<Cow<'_, [u8]>> {
        (self.0)(page_cid).map(Cow::Owned)
    }
}

/// Verified complete manifest inventory returned by [`verify_manifest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedManifest {
    entries: Vec<ManifestEntry>,
    total_objects: u64,
    total_bytes: u64,
    depth: u8,
    page_count: usize,
    manifest_metadata_bytes: usize,
}

impl VerifiedManifest {
    /// Returns all verified owned object entries in strict canonical ascending
    /// `object_cid` order.
    #[must_use]
    pub fn entries(&self) -> &[ManifestEntry] {
        &self.entries
    }

    /// Consumes this verified manifest and returns the sorted entries.
    #[must_use]
    pub fn into_entries(self) -> Vec<ManifestEntry> {
        self.entries
    }

    /// Returns the verified `total_objects` matching `ShardDescriptor`.
    #[must_use]
    pub const fn total_objects(&self) -> u64 {
        self.total_objects
    }

    /// Returns the verified `total_bytes` matching `ShardDescriptor`.
    #[must_use]
    pub const fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    /// Returns the verified canonical tree depth (`0` = single-leaf fast path).
    #[must_use]
    pub const fn depth(&self) -> u8 {
        self.depth
    }

    /// Returns the exact count of verified manifest pages.
    #[must_use]
    pub const fn page_count(&self) -> usize {
        self.page_count
    }

    /// Returns the exact cumulative raw byte length across all verified
    /// manifest pages.
    #[must_use]
    pub const fn manifest_metadata_bytes(&self) -> usize {
        self.manifest_metadata_bytes
    }

    /// Binary-searches for a [`ManifestEntry`] by bare `object_cid`.
    #[must_use]
    pub fn get_entry(&self, object_cid: &Cid) -> Option<&ManifestEntry> {
        self.entries
            .binary_search_by(|e| e.object_cid().cmp(object_cid))
            .ok()
            .map(|idx| &self.entries[idx])
    }
}

/// Outcome of pure bounded canonical Merkle manifest verification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ManifestVerification {
    /// Every manifest page passed CID verification, canonical layout, traversal
    /// bounds, ordering, key-range, membership, and subtotal checks.
    Complete(VerifiedManifest),
    /// All present pages up to the current frontier passed every check, and
    /// these child page CIDs were absent from [`ManifestPageLookup`] (local
    /// availability gap; neither peer nor publisher fault).
    Incomplete { missing_pages: Vec<Cid> },
}

impl ManifestVerification {
    /// Returns the [`VerifiedManifest`] if [`Self::Complete`], or `None`.
    #[must_use]
    pub const fn as_complete(&self) -> Option<&VerifiedManifest> {
        match self {
            Self::Complete(v) => Some(v),
            Self::Incomplete { .. } => None,
        }
    }

    /// Returns missing page CIDs if [`Self::Incomplete`], or an empty slice.
    #[must_use]
    pub fn missing_pages(&self) -> &[Cid] {
        match self {
            Self::Complete(_) => &[],
            Self::Incomplete { missing_pages } => missing_pages,
        }
    }
}

struct ExpectedNode {
    page_cid: Cid,
    node_idx: u64,
    expected_objects: u64,
    expected_bytes: u64,
    /// `Some((min, max))` for non-root nodes committed by a parent internal ref.
    expected_key_range: Option<(Cid, Cid)>,
}

/// Pure, bounded, level-by-level canonical Merkle manifest verifier (ADR 0014).
///
/// [`ManifestVerification::Complete`] verifies the inventory claim, not the
/// objects it names. Check each object's bytes with [`verify_manifest_entry_bytes`].
/// Deriving the exact entry roots and stop boundaries from the objects' visible
/// links is a separate structural check.
///
/// Enforces:
/// 1. Descriptor invariants and derived traversal caps (`max_manifest_depth`,
///    `max_manifest_pages`, and minimum `max_manifest_metadata_bytes`) **before**
///    fetching even `manifest_root`.
/// 2. Raw-byte CID verification within `bounds.max_manifest_page_bytes` before
///    parsing any page (`Peer` fault on mismatch/oversize, `PolicyGap` on
///    unsupported CID/hash).
/// 3. `descriptor_version`-specific canonical tree layout: single-leaf fast
///    path (`depth == 0`), uniform shape, exact `tree_level`, exact balanced
///    fanout, and exact child `subtree_object_count` checked **before**
///    descending into child pages (`Publisher` fault).
/// 4. Cumulative `max_manifest_metadata_bytes` (including exact lower bound for
///    unfetched lower levels) checked **before** descending into child pages.
/// 5. Checked arithmetic subtotal summation, strict key-range disjointness and
///    parent-child range matching, `entry_roots ⊆ M(S)`, and
///    `stop_boundaries ∩ M(S) == ∅`.
///
/// # Errors
///
/// Returns [`ShardError`] classifying `Peer`, `PolicyGap`, or `Publisher`
/// faults.
pub fn verify_manifest<L: ManifestPageLookup + ?Sized>(
    descriptor: &ShardDescriptor,
    lookup: &L,
    bounds: &ShardBounds,
    policy: FormatPolicy,
) -> Result<ManifestVerification, ShardError> {
    verify_manifest_with_layout(descriptor, lookup, bounds, policy, ShardLayout::DRAFT_V1)
}

/// Simulator-only counterpart of [`verify_manifest`]. Uses one layout for
/// descriptor admission, per-page caps, split checks and remaining-byte bounds.
pub fn verify_manifest_with_layout<L: ManifestPageLookup + ?Sized>(
    descriptor: &ShardDescriptor,
    lookup: &L,
    bounds: &ShardBounds,
    policy: FormatPolicy,
    layout: ShardLayout,
) -> Result<ManifestVerification, ShardError> {
    let plan = descriptor.validate_with_layout(bounds, policy, layout)?;
    let depth = plan.depth();
    let expected_version = descriptor.descriptor_version();

    let mut cumulative_metadata_bytes: usize = 0;
    let mut remaining_min_metadata_bytes: u128 = plan.min_total_metadata_bytes();
    let mut visited_pages: usize = 0;

    let mut current_level = vec![ExpectedNode {
        page_cid: descriptor.manifest_root().clone(),
        node_idx: 0,
        expected_objects: descriptor.total_objects(),
        expected_bytes: descriptor.total_bytes(),
        expected_key_range: None,
    }];

    // Traverse internal levels top-down (`depth` down to `1`), updating the
    // running metadata lower bound on every fetched page so impossible budgets
    // are rejected before requesting any subsequent sibling or child page.
    for level in (1..=depth).rev() {
        let mut next_level = Vec::with_capacity(plan.level_count(level - 1) as usize);
        let mut missing_pages = Vec::new();

        for node in &current_level {
            let Some(raw_bytes) = lookup.lookup_manifest_page(&node.page_cid) else {
                missing_pages.push(node.page_cid.clone());
                continue;
            };

            let raw = raw_bytes.as_ref();
            verify_cid_raw_bytes_within_limit(
                &node.page_cid,
                raw,
                bounds.max_manifest_page_bytes,
                ShardBoundKind::ManifestPageBytes,
                policy,
            )?;

            visited_pages += 1;
            if visited_pages > bounds.max_manifest_pages {
                return Err(ShardError::BoundsExceeded {
                    kind: ShardBoundKind::ManifestPageCount,
                    actual: visited_pages as u64,
                    limit: bounds.max_manifest_pages as u64,
                });
            }
            cumulative_metadata_bytes = cumulative_metadata_bytes.checked_add(raw.len()).ok_or(
                ShardError::ArithmeticOverflow {
                    field: ShardOverflowField::ManifestMetadataBytes,
                },
            )?;
            let page_min = plan.min_page_bytes(level, node.node_idx);
            debug_assert!(remaining_min_metadata_bytes >= page_min);
            remaining_min_metadata_bytes = remaining_min_metadata_bytes.saturating_sub(page_min);
            let projected_min_total =
                (cumulative_metadata_bytes as u128) + remaining_min_metadata_bytes;
            if projected_min_total > bounds.max_manifest_metadata_bytes as u128 {
                return Err(ShardError::BoundsExceeded {
                    kind: ShardBoundKind::ManifestMetadataBytes,
                    actual: u64::try_from(projected_min_total).unwrap_or(u64::MAX),
                    limit: bounds.max_manifest_metadata_bytes as u64,
                });
            }

            let (kind, _) = decode_record_header_for_version(raw, expected_version, policy)?;
            match kind {
                ShardRecordKind::ShardDescriptor => {
                    return Err(ShardError::UnexpectedRecordKind {
                        expected: "ManifestPage",
                        actual: kind,
                    });
                }
                ShardRecordKind::ManifestLeafPage => {
                    let violation = if level == depth {
                        ShardLayoutViolation::ExpectedInternalRoot {
                            expected_depth: depth,
                        }
                    } else {
                        ShardLayoutViolation::UnexpectedPageKind {
                            expected_level: level,
                            actual_kind: kind,
                        }
                    };
                    return Err(ShardError::NonCanonicalLayout { violation });
                }
                ShardRecordKind::ManifestInternalPage => {}
            }

            let page = decode_manifest_page_with_layout(raw, bounds, policy, layout)?;
            let ManifestPage::Internal(internal) = page else {
                unreachable!("record kind verified as ManifestInternalPage");
            };

            if internal.tree_level() != level {
                return Err(ShardError::NonCanonicalLayout {
                    violation: ShardLayoutViolation::UnexpectedTreeLevel {
                        expected: level,
                        actual: internal.tree_level(),
                    },
                });
            }

            if internal.total_objects() != node.expected_objects
                || internal.total_bytes() != node.expected_bytes
            {
                return Err(ShardError::SubtotalMismatch {
                    expected_objects: node.expected_objects,
                    actual_objects: internal.total_objects(),
                    expected_bytes: node.expected_bytes,
                    actual_bytes: internal.total_bytes(),
                });
            }

            if let Some((ref exp_min, ref exp_max)) = node.expected_key_range
                && (internal.min_object_cid() != exp_min || internal.max_object_cid() != exp_max)
            {
                return Err(ShardError::ChildKeyRangeMismatch {
                    child_page_cid: node.page_cid.clone(),
                });
            }

            let (child_start, child_end) = plan.child_range(level, node.node_idx);
            let expected_fanout = (child_end - child_start) as usize;
            if internal.children().len() != expected_fanout {
                return Err(ShardError::NonCanonicalLayout {
                    violation: ShardLayoutViolation::NonCanonicalFanout {
                        level,
                        expected: expected_fanout,
                        actual: internal.children().len(),
                    },
                });
            }

            for (offset, child) in internal.children().iter().enumerate() {
                let child_idx = child_start + offset as u64;
                let expected_child_objs = plan.subtree_object_count(level - 1, child_idx);
                if child.subtree_object_count() != expected_child_objs {
                    return Err(ShardError::NonCanonicalLayout {
                        violation: ShardLayoutViolation::NonCanonicalChildSubtreeCount {
                            level,
                            child_index: offset,
                            expected: expected_child_objs,
                            actual: child.subtree_object_count(),
                        },
                    });
                }
                next_level.push(ExpectedNode {
                    page_cid: child.child_page_cid().clone(),
                    node_idx: child_idx,
                    expected_objects: child.subtree_object_count(),
                    expected_bytes: child.subtree_total_bytes(),
                    expected_key_range: Some((
                        child.min_object_cid().clone(),
                        child.max_object_cid().clone(),
                    )),
                });
            }
        }

        if !missing_pages.is_empty() {
            return Ok(ManifestVerification::Incomplete { missing_pages });
        }

        current_level = next_level;
    }

    // Level 0: verify leaf pages in strict left-to-right canonical order.
    let initial_entry_cap = usize::try_from(descriptor.total_objects())
        .unwrap_or(1024)
        .min(1024);
    let mut entries = Vec::with_capacity(initial_entry_cap);
    let mut missing_pages = Vec::new();
    let mut last_cid: Option<Cid> = None;

    for node in &current_level {
        let Some(raw_bytes) = lookup.lookup_manifest_page(&node.page_cid) else {
            missing_pages.push(node.page_cid.clone());
            continue;
        };

        let raw = raw_bytes.as_ref();
        verify_cid_raw_bytes_within_limit(
            &node.page_cid,
            raw,
            bounds.max_manifest_page_bytes,
            ShardBoundKind::ManifestPageBytes,
            policy,
        )?;

        visited_pages += 1;
        if visited_pages > bounds.max_manifest_pages {
            return Err(ShardError::BoundsExceeded {
                kind: ShardBoundKind::ManifestPageCount,
                actual: visited_pages as u64,
                limit: bounds.max_manifest_pages as u64,
            });
        }
        cumulative_metadata_bytes = cumulative_metadata_bytes.checked_add(raw.len()).ok_or(
            ShardError::ArithmeticOverflow {
                field: ShardOverflowField::ManifestMetadataBytes,
            },
        )?;
        let page_min = plan.min_page_bytes(0, node.node_idx);
        debug_assert!(remaining_min_metadata_bytes >= page_min);
        remaining_min_metadata_bytes = remaining_min_metadata_bytes.saturating_sub(page_min);
        let projected_min_total =
            (cumulative_metadata_bytes as u128) + remaining_min_metadata_bytes;
        if projected_min_total > bounds.max_manifest_metadata_bytes as u128 {
            return Err(ShardError::BoundsExceeded {
                kind: ShardBoundKind::ManifestMetadataBytes,
                actual: u64::try_from(projected_min_total).unwrap_or(u64::MAX),
                limit: bounds.max_manifest_metadata_bytes as u64,
            });
        }

        let (kind, _) = decode_record_header_for_version(raw, expected_version, policy)?;
        match kind {
            ShardRecordKind::ShardDescriptor => {
                return Err(ShardError::UnexpectedRecordKind {
                    expected: "ManifestPage",
                    actual: kind,
                });
            }
            ShardRecordKind::ManifestInternalPage => {
                let violation = if depth == 0 {
                    ShardLayoutViolation::WrappedSingleLeaf
                } else {
                    ShardLayoutViolation::UnexpectedPageKind {
                        expected_level: 0,
                        actual_kind: kind,
                    }
                };
                return Err(ShardError::NonCanonicalLayout { violation });
            }
            ShardRecordKind::ManifestLeafPage => {}
        }

        let page = decode_manifest_page_with_layout(raw, bounds, policy, layout)?;
        let ManifestPage::Leaf(leaf) = page else {
            unreachable!("record kind verified as ManifestLeafPage");
        };

        if leaf.object_count() != node.expected_objects || leaf.total_bytes() != node.expected_bytes
        {
            return Err(ShardError::SubtotalMismatch {
                expected_objects: node.expected_objects,
                actual_objects: leaf.object_count(),
                expected_bytes: node.expected_bytes,
                actual_bytes: leaf.total_bytes(),
            });
        }

        if let Some((ref exp_min, ref exp_max)) = node.expected_key_range
            && (leaf.min_object_cid() != exp_min || leaf.max_object_cid() != exp_max)
        {
            return Err(ShardError::ChildKeyRangeMismatch {
                child_page_cid: node.page_cid.clone(),
            });
        }

        // Check stop_boundaries disjointness on every verified leaf immediately.
        check_entries_disjoint_from_boundaries(leaf.entries(), descriptor.stop_boundaries())?;

        if missing_pages.is_empty() {
            if let Some(ref prev) = last_cid
                && prev >= leaf.min_object_cid()
            {
                return Err(ShardError::OverlappingOrUnsortedChildRanges {
                    child_index: node.node_idx as usize,
                });
            }
            last_cid = Some(leaf.max_object_cid().clone());
            entries.extend(leaf.entries().iter().cloned());
        }
    }

    if !missing_pages.is_empty() {
        return Ok(ManifestVerification::Incomplete { missing_pages });
    }

    check_entry_roots_present(&entries, descriptor.entry_roots())?;

    Ok(ManifestVerification::Complete(VerifiedManifest {
        entries,
        total_objects: descriptor.total_objects(),
        total_bytes: descriptor.total_bytes(),
        depth,
        page_count: visited_pages,
        manifest_metadata_bytes: cumulative_metadata_bytes,
    }))
}

/// Verifies raw stored edition object bytes against a [`ManifestEntry`] in
/// strict ADR 0014 fault-attribution order:
///
/// 1. Check `entry.object_cid()` verifiability under `policy` -> `PolicyGap`.
/// 2. Check `raw_bytes.len() <= bounds.max_raw_object_bytes` before hashing ->
///    `RawRecordTooLarge` (`Peer` fault).
/// 3. Verify raw bytes against `entry.object_cid()` -> `IntegrityMismatch`
///    (`Peer` fault).
/// 4. Verify `raw_bytes.len() as u64 == entry.raw_byte_length()` ->
///    `EntryByteLengthMismatch` (`Publisher` fault; honest peer is not blamed).
///
/// # Errors
///
/// Returns [`ShardError`] attributing `PolicyGap`, `Peer`, or `Publisher`.
pub fn verify_manifest_entry_bytes(
    entry: &ManifestEntry,
    raw_bytes: &[u8],
    bounds: &ShardBounds,
    policy: FormatPolicy,
) -> Result<(), ShardError> {
    verify_cid_raw_bytes_within_limit(
        entry.object_cid(),
        raw_bytes,
        bounds.max_raw_object_bytes,
        ShardBoundKind::RawObjectBytes,
        policy,
    )?;
    let actual_len = raw_bytes.len() as u64;
    if actual_len != entry.raw_byte_length() {
        return Err(ShardError::EntryByteLengthMismatch {
            object_cid: entry.object_cid().clone(),
            expected: entry.raw_byte_length(),
            actual: actual_len,
        });
    }
    Ok(())
}

/// Verifies that every `entry_root` appears in the sorted `entries` slice
/// (linear merge scan, zero allocations).
fn check_entry_roots_present(
    entries: &[ManifestEntry],
    entry_roots: &[Cid],
) -> Result<(), ShardError> {
    let mut e_idx = 0;
    let mut r_idx = 0;
    while r_idx < entry_roots.len() {
        while e_idx < entries.len() && entries[e_idx].object_cid() < &entry_roots[r_idx] {
            e_idx += 1;
        }
        if e_idx >= entries.len() || entries[e_idx].object_cid() != &entry_roots[r_idx] {
            return Err(ShardError::MissingEntryRoot {
                cid: entry_roots[r_idx].clone(),
            });
        }
        r_idx += 1;
        e_idx += 1;
    }
    Ok(())
}

/// Verifies that no CID in sorted `stop_boundaries` appears in sorted `entries`
/// (linear merge scan, zero allocations).
fn check_entries_disjoint_from_boundaries(
    entries: &[ManifestEntry],
    stop_boundaries: &[Cid],
) -> Result<(), ShardError> {
    let mut e_idx = 0;
    let mut b_idx = 0;
    while e_idx < entries.len() && b_idx < stop_boundaries.len() {
        match entries[e_idx].object_cid().cmp(&stop_boundaries[b_idx]) {
            Ordering::Less => e_idx += 1,
            Ordering::Greater => b_idx += 1,
            Ordering::Equal => {
                return Err(ShardError::BoundaryOverlap {
                    cid: stop_boundaries[b_idx].clone(),
                });
            }
        }
    }
    Ok(())
}

/// Convenience helper returning the canonical layout plan for `(version, total_objects)`
/// under `policy`.
///
/// # Errors
///
/// Returns [`ShardError`] if `version` is unsupported/disallowed or `total_objects == 0`.
pub fn canonical_tree_plan(
    version: ShardDescriptorVersion,
    total_objects: u64,
    policy: FormatPolicy,
) -> Result<CanonicalTreePlan, ShardError> {
    version.validate(policy)?.plan_for(total_objects)
}
