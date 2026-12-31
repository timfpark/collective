//! Blind shard inventory completeness verification (ADR 0014 claim 1).
//!
//! Verifies every canonical manifest page from `descriptor.manifest_root()`
//! against ADR 0014's bounded canonical tree-layout rules and confirms every
//! `ManifestEntry { object_cid, raw_byte_length }` in `M(S)` exists locally
//! with raw bytes passing both its bare `object_cid` hash check and exact
//! `raw_byte_length`.
//!
//! Inventory completeness authenticates the publisher's listed inventory only:
//! it does **not** verify visible `ObjectEnvelope::links` (claim 2,
//! [`crate::shard::structural`]) and does **not** claim durable retention
//! across [`LocalStore::flush`] (claim 4).

use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_object::{
    Cid, FormatPolicy, ManifestPageLookup, ManifestVerification, ObjectError, ShardBounds,
    ShardDescriptor, ShardError, ShardLayout, ShardOverflowField, VerifiedManifest,
    verify_manifest, verify_manifest_entry_bytes, verify_manifest_with_layout,
};

use crate::contract::LocalStore;
use crate::error::LocalStoreError;
use crate::shard::error::{ShardVerificationError, ShardVerificationFault, check_cid_verifiable};

/// Zero-I/O synchronous lookup supplying raw stored edition object bytes keyed
/// by bare [`Cid`] for pure shard inventory and structural verification
/// (ADR 0003, ADR 0014).
///
/// Implementations never require decryption keys or application entity schemas:
/// - `Ok(Some(bytes))`: raw bytes held for `cid` (subject to CID hash, raw
///   byte cap, and `ManifestEntry.raw_byte_length` verification under active
///   [`FormatPolicy`]).
/// - `Ok(None)` or `Err(LocalStoreError::UnavailableLocally)`: object is
///   absent locally (local availability gap).
/// - `Err(LocalStoreError::CorruptLocalData(_))`: locally retained bytes
///   failed storage integrity checks (local corruption — eligible for in-place
///   repair, never blamed on serving peers or the publisher).
/// - `Err(other)`: local storage I/O or unexpected contract failure.
pub trait RawObjectLookup {
    /// Look up raw stored bytes for bare `cid`.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError::UnavailableLocally`] when absent,
    /// [`LocalStoreError::CorruptLocalData`] on local on-disk corruption, or
    /// [`LocalStoreError::Io`] on local storage I/O failure.
    fn lookup_raw_object(&self, cid: &Cid) -> Result<Option<Cow<'_, [u8]>>, LocalStoreError>;
}

impl<T: RawObjectLookup + ?Sized> RawObjectLookup for &T {
    fn lookup_raw_object(&self, cid: &Cid) -> Result<Option<Cow<'_, [u8]>>, LocalStoreError> {
        (**self).lookup_raw_object(cid)
    }
}

impl RawObjectLookup for BTreeMap<Cid, Vec<u8>> {
    fn lookup_raw_object(&self, cid: &Cid) -> Result<Option<Cow<'_, [u8]>>, LocalStoreError> {
        Ok(self.get(cid).map(|bytes| Cow::Borrowed(bytes.as_slice())))
    }
}

impl RawObjectLookup for BTreeMap<Cid, Arc<[u8]>> {
    fn lookup_raw_object(&self, cid: &Cid) -> Result<Option<Cow<'_, [u8]>>, LocalStoreError> {
        Ok(self.get(cid).map(|bytes| Cow::Borrowed(bytes.as_ref())))
    }
}

impl RawObjectLookup for BTreeMap<Cid, &[u8]> {
    fn lookup_raw_object(&self, cid: &Cid) -> Result<Option<Cow<'_, [u8]>>, LocalStoreError> {
        Ok(self.get(cid).map(|bytes| Cow::Borrowed(*bytes)))
    }
}

impl RawObjectLookup for BTreeMap<Cid, Result<Vec<u8>, LocalStoreError>> {
    fn lookup_raw_object(&self, cid: &Cid) -> Result<Option<Cow<'_, [u8]>>, LocalStoreError> {
        match self.get(cid) {
            None => Ok(None),
            Some(Ok(bytes)) => Ok(Some(Cow::Borrowed(bytes.as_slice()))),
            Some(Err(err)) => Err(err.clone()),
        }
    }
}

impl RawObjectLookup for BTreeMap<Cid, Result<Arc<[u8]>, LocalStoreError>> {
    fn lookup_raw_object(&self, cid: &Cid) -> Result<Option<Cow<'_, [u8]>>, LocalStoreError> {
        match self.get(cid) {
            None => Ok(None),
            Some(Ok(bytes)) => Ok(Some(Cow::Borrowed(bytes.as_ref()))),
            Some(Err(err)) => Err(err.clone()),
        }
    }
}

/// Closure adapter implementing [`RawObjectLookup`].
pub struct FnRawObjectLookup<F>(pub F);

impl<F> RawObjectLookup for FnRawObjectLookup<F>
where
    F: Fn(&Cid) -> Result<Option<Vec<u8>>, LocalStoreError>,
{
    fn lookup_raw_object(&self, cid: &Cid) -> Result<Option<Cow<'_, [u8]>>, LocalStoreError> {
        (self.0)(cid).map(|opt| opt.map(Cow::Owned))
    }
}

/// Outcome of ADR 0014 claim 1 (inventory completeness) over a verified
/// [`ShardDescriptor`].
///
/// [`Self::Complete`] certifies that every canonical manifest page and every
/// `ManifestEntry` in `M(S)` passed bare-CID and `raw_byte_length` checks. It
/// never certifies structural link-graph completeness (claim 2) or durable
/// retention across `LocalStore::flush()` (claim 4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardInventoryStatus {
    /// All canonical manifest pages and every `ManifestEntry` in `M(S)` are
    /// present locally and pass bare-CID hash and exact `raw_byte_length`
    /// verification. Missing `stop_boundaries` are expected and excluded from
    /// `M(S)`.
    Complete,
    /// One or more manifest pages are absent locally, or one or more owned
    /// entries in `M(S)` are absent locally, locally corrupted
    /// (`LocalStoreError::CorruptLocalData`), or carry an unsupported
    /// non-entry CID under active [`FormatPolicy`].
    Incomplete {
        /// Canonically sorted missing manifest page CIDs.
        missing_manifest_pages: Vec<Cid>,
        /// Canonically sorted absent owned object CIDs (`UnavailableLocally`).
        missing_objects: Vec<Cid>,
        /// Canonically sorted locally corrupted owned object CIDs
        /// (`CorruptLocalData`, eligible for in-place repair; never a
        /// publisher fault).
        corrupt_local_objects: Vec<Cid>,
        /// Canonically sorted non-entry owned object CIDs whose CID version or
        /// hash algorithm is unsupported under active [`FormatPolicy`].
        unverifiable_objects: Vec<Cid>,
    },
}

impl ShardInventoryStatus {
    /// Returns `true` if inventory verification reached [`Self::Complete`].
    ///
    /// Note: Inventory completeness alone does **not** certify structural
    /// completeness or durable retention across `LocalStore::flush()`.
    #[must_use]
    pub const fn is_complete(&self) -> bool {
        matches!(self, Self::Complete)
    }

    /// Returns `true` if inventory verification is [`Self::Incomplete`].
    #[must_use]
    pub const fn is_incomplete(&self) -> bool {
        matches!(self, Self::Incomplete { .. })
    }

    /// Returns `true` if one or more owned objects suffered local storage
    /// corruption (`CorruptLocalData`).
    #[must_use]
    pub fn has_local_corruption(&self) -> bool {
        !self.corrupt_local_objects().is_empty()
    }

    /// Returns `true` if one or more non-entry owned objects carry an
    /// unverifiable CID under active [`FormatPolicy`].
    #[must_use]
    pub fn has_unverifiable(&self) -> bool {
        !self.unverifiable_objects().is_empty()
    }

    /// Returns missing manifest page CIDs (empty if complete or manifest was
    /// fully present).
    #[must_use]
    pub fn missing_manifest_pages(&self) -> &[Cid] {
        match self {
            Self::Complete => &[],
            Self::Incomplete {
                missing_manifest_pages,
                ..
            } => missing_manifest_pages,
        }
    }

    /// Returns absent owned object CIDs (`UnavailableLocally`).
    #[must_use]
    pub fn missing_objects(&self) -> &[Cid] {
        match self {
            Self::Complete => &[],
            Self::Incomplete {
                missing_objects, ..
            } => missing_objects,
        }
    }

    /// Returns locally corrupted owned object CIDs (`CorruptLocalData`).
    #[must_use]
    pub fn corrupt_local_objects(&self) -> &[Cid] {
        match self {
            Self::Complete => &[],
            Self::Incomplete {
                corrupt_local_objects,
                ..
            } => corrupt_local_objects,
        }
    }

    /// Returns unverifiable non-entry owned object CIDs (`PolicyGap`).
    #[must_use]
    pub fn unverifiable_objects(&self) -> &[Cid] {
        match self {
            Self::Complete => &[],
            Self::Incomplete {
                unverifiable_objects,
                ..
            } => unverifiable_objects,
        }
    }

    /// Returns the canonically sorted union of `missing_objects` and
    /// `corrupt_local_objects` eligible for targeted fetch / in-place repair.
    #[must_use]
    pub fn repair_object_cids(&self) -> Vec<Cid> {
        match self {
            Self::Complete => Vec::new(),
            Self::Incomplete {
                missing_objects,
                corrupt_local_objects,
                ..
            } => {
                let set: BTreeSet<Cid> = missing_objects
                    .iter()
                    .chain(corrupt_local_objects.iter())
                    .cloned()
                    .collect();
                set.into_iter().collect()
            }
        }
    }

    /// Classifies the primary non-hard fault for an incomplete inventory
    /// (`None` when [`Self::Complete`], `Some(Local)` if any manifest page or
    /// owned object is missing or locally corrupt, else `Some(PolicyGap)` when
    /// only unverifiable non-entry CIDs remain).
    #[must_use]
    pub fn fault_attribution(&self) -> Option<ShardVerificationFault> {
        match self {
            Self::Complete => None,
            Self::Incomplete {
                missing_manifest_pages,
                missing_objects,
                corrupt_local_objects,
                unverifiable_objects,
            } => {
                if !missing_manifest_pages.is_empty()
                    || !missing_objects.is_empty()
                    || !corrupt_local_objects.is_empty()
                {
                    Some(ShardVerificationFault::Local)
                } else if !unverifiable_objects.is_empty() {
                    Some(ShardVerificationFault::PolicyGap)
                } else {
                    None
                }
            }
        }
    }
}

/// Detailed deterministic witness returned by shard inventory verification
/// (ADR 0014 claim 1).
///
/// Immutable and bound to the exact [`ShardDescriptor`] (including
/// `manifest_root`, `entry_roots`, `stop_boundaries`, and totals) that was
/// audited, so downstream structural audits cannot forge an inventory report,
/// mutate unverified objects into verified status, or substitute a manifest
/// from a different descriptor with matching totals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardInventoryReport {
    descriptor: ShardDescriptor,
    layout: ShardLayout,
    pub(crate) status: ShardInventoryStatus,
    pub(crate) manifest: Option<VerifiedManifest>,
    pub(crate) max_manifest_page_bytes: usize,
    pub(crate) observed_manifest_metadata_bytes: usize,
    pub(crate) first_draft_manifest_page_cid: Option<Cid>,
    pub(crate) verified_objects: BTreeSet<Cid>,
    pub(crate) verified_bytes: u64,
    pub(crate) missing_manifest_pages: BTreeSet<Cid>,
    pub(crate) missing_objects: BTreeSet<Cid>,
    pub(crate) corrupt_local_objects: BTreeSet<Cid>,
    pub(crate) unverifiable_objects: BTreeSet<Cid>,
}

impl ShardInventoryReport {
    /// Returns the exact [`ShardDescriptor`] this inventory report was
    /// verified against.
    #[must_use]
    pub const fn descriptor(&self) -> &ShardDescriptor {
        &self.descriptor
    }

    /// Layout used to verify this inventory, including any partial traversal.
    #[must_use]
    pub const fn layout(&self) -> ShardLayout {
        self.layout
    }

    /// Returns the overall inventory completeness status.
    #[must_use]
    pub const fn status(&self) -> &ShardInventoryStatus {
        &self.status
    }

    /// Returns the verified canonical Merkle manifest (`Some` once all
    /// manifest pages passed verification; `None` while manifest pages are
    /// still missing).
    #[must_use]
    pub const fn manifest(&self) -> Option<&VerifiedManifest> {
        self.manifest.as_ref()
    }

    /// Returns the largest raw encoded manifest page length in bytes observed
    /// across verified manifest pages (`0` if no manifest pages were present).
    #[must_use]
    pub const fn max_manifest_page_bytes(&self) -> usize {
        self.max_manifest_page_bytes
    }

    /// Returns owned CIDs in `M(S)` that passed both bare-CID hash
    /// verification and exact `raw_byte_length` verification locally.
    #[must_use]
    pub const fn verified_objects(&self) -> &BTreeSet<Cid> {
        &self.verified_objects
    }

    /// Returns the exact sum of verified `raw_byte_length` across
    /// [`Self::verified_objects`].
    #[must_use]
    pub const fn verified_bytes(&self) -> u64 {
        self.verified_bytes
    }

    /// Returns missing manifest page CIDs.
    #[must_use]
    pub const fn missing_manifest_pages(&self) -> &BTreeSet<Cid> {
        &self.missing_manifest_pages
    }

    /// Returns owned CIDs absent locally (`UnavailableLocally`).
    #[must_use]
    pub const fn missing_objects(&self) -> &BTreeSet<Cid> {
        &self.missing_objects
    }

    /// Returns owned CIDs locally corrupted (`CorruptLocalData`; eligible for
    /// in-place repair and never blamed on the publisher).
    #[must_use]
    pub const fn corrupt_local_objects(&self) -> &BTreeSet<Cid> {
        &self.corrupt_local_objects
    }

    /// Returns non-entry owned CIDs whose CID version or hash algorithm is
    /// unsupported under active [`FormatPolicy`].
    #[must_use]
    pub const fn unverifiable_objects(&self) -> &BTreeSet<Cid> {
        &self.unverifiable_objects
    }

    /// Returns `true` if [`Self::status`] is [`ShardInventoryStatus::Complete`].
    ///
    /// Does **not** assert structural completeness or durable retention.
    #[must_use]
    pub const fn is_complete(&self) -> bool {
        self.status.is_complete()
    }

    /// Returns the canonically sorted set of owned CIDs requiring fetch or
    /// in-place local repair (`missing_objects ∪ corrupt_local_objects`).
    #[must_use]
    pub fn repair_object_cids(&self) -> BTreeSet<Cid> {
        self.missing_objects
            .union(&self.corrupt_local_objects)
            .cloned()
            .collect()
    }

    /// Classifies the primary non-hard fault (`None` when complete).
    #[must_use]
    pub fn fault_attribution(&self) -> Option<ShardVerificationFault> {
        self.status.fault_attribution()
    }

    pub(crate) fn recompute_status(&mut self) {
        if self.manifest.is_none() || !self.missing_manifest_pages.is_empty() {
            self.status = ShardInventoryStatus::Incomplete {
                missing_manifest_pages: self.missing_manifest_pages.iter().cloned().collect(),
                missing_objects: self.missing_objects.iter().cloned().collect(),
                corrupt_local_objects: self.corrupt_local_objects.iter().cloned().collect(),
                unverifiable_objects: self.unverifiable_objects.iter().cloned().collect(),
            };
        } else if self.missing_objects.is_empty()
            && self.corrupt_local_objects.is_empty()
            && self.unverifiable_objects.is_empty()
        {
            self.status = ShardInventoryStatus::Complete;
        } else {
            self.status = ShardInventoryStatus::Incomplete {
                missing_manifest_pages: Vec::new(),
                missing_objects: self.missing_objects.iter().cloned().collect(),
                corrupt_local_objects: self.corrupt_local_objects.iter().cloned().collect(),
                unverifiable_objects: self.unverifiable_objects.iter().cloned().collect(),
            };
        }
    }
}

/// Evaluates pure zero-I/O shard inventory completeness (ADR 0014 claim 1)
/// under [`ShardBounds::DRAFT_DEFAULT`] and [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`ShardVerificationError`] classifying `Peer`, `PolicyGap`,
/// `Publisher`, or `Local` I/O rejections.
pub fn verify_shard_inventory<M, O>(
    descriptor: &ShardDescriptor,
    manifest_pages: &M,
    objects: &O,
) -> Result<ShardInventoryReport, ShardVerificationError>
where
    M: ManifestPageLookup + ?Sized,
    O: RawObjectLookup + ?Sized,
{
    verify_shard_inventory_with_policy(
        descriptor,
        manifest_pages,
        objects,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
}

/// Evaluates pure zero-I/O shard inventory completeness (ADR 0014 claim 1)
/// under explicit [`ShardBounds`] and [`FormatPolicy`].
///
/// Verifies every manifest page from `descriptor.manifest_root()` first; when
/// the manifest is complete, inspects every `ManifestEntry` in `M(S)` in
/// strict canonical order without ever reading `stop_boundaries`.
///
/// # Errors
///
/// Returns [`ShardVerificationError`] classifying:
/// - `PolicyGap`: unsupported `descriptor_version`, `manifest_root`, or
///   `entry_root` CID under `policy` (no quarantine).
/// - `Peer`: unverified manifest page or object bytes exceeding byte caps or
///   failing CID hash verification (no quarantine).
/// - `Publisher`: noncanonical manifest layout/totals/ordering/membership or
///   post-CID `raw_byte_length` mismatch (quarantine `ShardId`).
/// - `Local`: underlying local storage I/O error.
pub fn verify_shard_inventory_with_policy<M, O>(
    descriptor: &ShardDescriptor,
    manifest_pages: &M,
    objects: &O,
    bounds: &ShardBounds,
    policy: FormatPolicy,
) -> Result<ShardInventoryReport, ShardVerificationError>
where
    M: ManifestPageLookup + ?Sized,
    O: RawObjectLookup + ?Sized,
{
    verify_shard_inventory_with_layout(
        descriptor,
        manifest_pages,
        objects,
        bounds,
        policy,
        ShardLayout::DRAFT_V1,
    )
}

/// Local simulator inventory audit bound to an explicit manifest layout.
pub fn verify_shard_inventory_with_layout<M, O>(
    descriptor: &ShardDescriptor,
    manifest_pages: &M,
    objects: &O,
    bounds: &ShardBounds,
    policy: FormatPolicy,
    layout: ShardLayout,
) -> Result<ShardInventoryReport, ShardVerificationError>
where
    M: ManifestPageLookup + ?Sized,
    O: RawObjectLookup + ?Sized,
{
    collect_shard_inventory_pure(
        descriptor,
        manifest_pages,
        objects,
        bounds,
        policy,
        layout,
        |_, _| {},
    )
}

/// Evaluates shard inventory completeness (ADR 0014 claim 1) against a live
/// [`LocalStore`] under [`ShardBounds::DRAFT_DEFAULT`] and
/// [`FormatPolicy::AllowDraft`].
///
/// Reads objects strictly by bare `Cid` via [`LocalStore::get_object`] without
/// decryption keys and never claims durable retention across
/// [`LocalStore::flush`].
///
/// # Errors
///
/// Returns [`ShardVerificationError`] classifying `Peer` (on unverified
/// manifest pages), `PolicyGap`, `Publisher`, or `Local` I/O rejections.
pub async fn verify_shard_inventory_in_store<M, S>(
    descriptor: &ShardDescriptor,
    manifest_pages: &M,
    store: &S,
) -> Result<ShardInventoryReport, ShardVerificationError>
where
    M: ManifestPageLookup + ?Sized,
    S: LocalStore + ?Sized,
{
    verify_shard_inventory_in_store_with_policy(
        descriptor,
        manifest_pages,
        store,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .await
}

/// Evaluates shard inventory completeness (ADR 0014 claim 1) against a live
/// [`LocalStore`] under explicit [`ShardBounds`] and [`FormatPolicy`].
///
/// Local storage bit-rot (`LocalStoreError::CorruptLocalData` or corrupted
/// locally stored bytes) is classified strictly as local corruption inside
/// `ShardInventoryStatus::Incomplete` (never blaming peers or the publisher).
/// CID-verified local bytes whose length disagrees with
/// `ManifestEntry.raw_byte_length` prove a publisher length contradiction and
/// fail with [`ShardError::EntryByteLengthMismatch`] (`Publisher`).
///
/// # Errors
///
/// Returns [`ShardVerificationError`] on policy gap, manifest peer/publisher
/// fault, local-length publisher contradiction, or local store I/O error.
pub async fn verify_shard_inventory_in_store_with_policy<M, S>(
    descriptor: &ShardDescriptor,
    manifest_pages: &M,
    store: &S,
    bounds: &ShardBounds,
    policy: FormatPolicy,
) -> Result<ShardInventoryReport, ShardVerificationError>
where
    M: ManifestPageLookup + ?Sized,
    S: LocalStore + ?Sized,
{
    collect_shard_inventory_in_store(descriptor, manifest_pages, store, bounds, policy, |_, _| {})
        .await
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ObservedManifestStats {
    layout: ShardLayout,
    pub(crate) max_page_bytes: usize,
    pub(crate) observed_metadata_bytes: usize,
    pub(crate) first_draft_page_cid: Option<Cid>,
}

struct TrackingManifestPageLookup<'a, M: ManifestPageLookup + ?Sized> {
    inner: &'a M,
    max_page_bytes: Cell<usize>,
    observed_metadata_bytes: Cell<usize>,
    first_draft_page_cid: RefCell<Option<Cid>>,
}

impl<'a, M: ManifestPageLookup + ?Sized> TrackingManifestPageLookup<'a, M> {
    const fn new(inner: &'a M) -> Self {
        Self {
            inner,
            max_page_bytes: Cell::new(0),
            observed_metadata_bytes: Cell::new(0),
            first_draft_page_cid: RefCell::new(None),
        }
    }

    fn finish(self, layout: ShardLayout) -> ObservedManifestStats {
        ObservedManifestStats {
            layout,
            max_page_bytes: self.max_page_bytes.get(),
            observed_metadata_bytes: self.observed_metadata_bytes.get(),
            first_draft_page_cid: self.first_draft_page_cid.into_inner(),
        }
    }
}

impl<M: ManifestPageLookup + ?Sized> ManifestPageLookup for TrackingManifestPageLookup<'_, M> {
    fn lookup_manifest_page(&self, page_cid: &Cid) -> Option<Cow<'_, [u8]>> {
        let bytes = self.inner.lookup_manifest_page(page_cid)?;
        let len = bytes.len();
        if len > self.max_page_bytes.get() {
            self.max_page_bytes.set(len);
        }
        self.observed_metadata_bytes
            .set(self.observed_metadata_bytes.get().saturating_add(len));
        if self.first_draft_page_cid.borrow().is_none()
            && check_cid_verifiable(page_cid, FormatPolicy::DurableOnly).is_err()
        {
            *self.first_draft_page_cid.borrow_mut() = Some(page_cid.clone());
        }
        Some(bytes)
    }
}

pub(crate) fn collect_shard_inventory_pure<M, O, F>(
    descriptor: &ShardDescriptor,
    manifest_pages: &M,
    objects: &O,
    bounds: &ShardBounds,
    policy: FormatPolicy,
    layout: ShardLayout,
    mut on_verified: F,
) -> Result<ShardInventoryReport, ShardVerificationError>
where
    M: ManifestPageLookup + ?Sized,
    O: RawObjectLookup + ?Sized,
    F: FnMut(&Cid, &[u8]),
{
    let tracker = TrackingManifestPageLookup::new(manifest_pages);
    let verification = verify_manifest_with_layout(descriptor, &tracker, bounds, policy, layout)?;
    let manifest_stats = tracker.finish(layout);
    let verified_manifest = match verification {
        ManifestVerification::Complete(manifest) => manifest,
        ManifestVerification::Incomplete { missing_pages } => {
            return Ok(incomplete_manifest_report(
                descriptor,
                missing_pages,
                manifest_stats,
            ));
        }
    };

    let mut verified_objects = BTreeSet::new();
    let mut verified_bytes: u64 = 0;
    let mut missing_objects = BTreeSet::new();
    let mut corrupt_local_objects = BTreeSet::new();
    let mut unverifiable_objects = BTreeSet::new();

    for entry in verified_manifest.entries() {
        let cid = entry.object_cid();
        if let Err(err) = check_cid_verifiable(cid, policy) {
            if descriptor.entry_roots().binary_search(cid).is_ok() {
                return Err(ShardVerificationError::Shard(err));
            }
            unverifiable_objects.insert(cid.clone());
            continue;
        }

        match objects.lookup_raw_object(cid) {
            Ok(Some(raw_bytes)) => {
                let raw = raw_bytes.as_ref();
                verify_manifest_entry_bytes(entry, raw, bounds, policy)?;
                verified_objects.insert(cid.clone());
                verified_bytes = verified_bytes.checked_add(entry.raw_byte_length()).ok_or(
                    ShardError::ArithmeticOverflow {
                        field: ShardOverflowField::LeafTotalBytes,
                    },
                )?;
                on_verified(cid, raw);
            }
            Ok(None) | Err(LocalStoreError::UnavailableLocally) => {
                missing_objects.insert(cid.clone());
            }
            Err(LocalStoreError::CorruptLocalData(_)) => {
                corrupt_local_objects.insert(cid.clone());
            }
            Err(err) => return Err(ShardVerificationError::LocalStore(err)),
        }
    }

    Ok(finish_inventory_report(
        descriptor,
        verified_manifest,
        manifest_stats,
        verified_objects,
        verified_bytes,
        missing_objects,
        corrupt_local_objects,
        unverifiable_objects,
    ))
}

pub(crate) async fn collect_shard_inventory_in_store<M, S, F>(
    descriptor: &ShardDescriptor,
    manifest_pages: &M,
    store: &S,
    bounds: &ShardBounds,
    policy: FormatPolicy,
    mut on_verified: F,
) -> Result<ShardInventoryReport, ShardVerificationError>
where
    M: ManifestPageLookup + ?Sized,
    S: LocalStore + ?Sized,
    F: FnMut(&Cid, &[u8]),
{
    let tracker = TrackingManifestPageLookup::new(manifest_pages);
    let verification = verify_manifest(descriptor, &tracker, bounds, policy)?;
    let manifest_stats = tracker.finish(ShardLayout::DRAFT_V1);
    let verified_manifest = match verification {
        ManifestVerification::Complete(manifest) => manifest,
        ManifestVerification::Incomplete { missing_pages } => {
            return Ok(incomplete_manifest_report(
                descriptor,
                missing_pages,
                manifest_stats,
            ));
        }
    };

    let mut verified_objects = BTreeSet::new();
    let mut verified_bytes: u64 = 0;
    let mut missing_objects = BTreeSet::new();
    let mut corrupt_local_objects = BTreeSet::new();
    let mut unverifiable_objects = BTreeSet::new();

    for entry in verified_manifest.entries() {
        let cid = entry.object_cid();
        if let Err(err) = check_cid_verifiable(cid, policy) {
            if descriptor.entry_roots().binary_search(cid).is_ok() {
                return Err(ShardVerificationError::Shard(err));
            }
            unverifiable_objects.insert(cid.clone());
            continue;
        }

        match store.get_object(cid).await {
            Ok(raw_bytes) => {
                let raw = raw_bytes.as_ref();
                // Re-verify under explicit FormatPolicy; any hash mismatch in
                // bytes returned by LocalStore is local storage corruption,
                // never a remote peer or publisher fault.
                match cid.verify_raw_bytes_with_policy(raw, policy) {
                    Ok(()) => {}
                    Err(
                        ObjectError::UnsupportedCidVersion { .. }
                        | ObjectError::UnsupportedHashAlgorithm { .. },
                    ) => {
                        unverifiable_objects.insert(cid.clone());
                        continue;
                    }
                    Err(_) => {
                        corrupt_local_objects.insert(cid.clone());
                        continue;
                    }
                }

                let actual_len = raw.len() as u64;
                if actual_len != entry.raw_byte_length() {
                    return Err(ShardVerificationError::Shard(
                        ShardError::EntryByteLengthMismatch {
                            object_cid: cid.clone(),
                            expected: entry.raw_byte_length(),
                            actual: actual_len,
                        },
                    ));
                }

                verified_objects.insert(cid.clone());
                verified_bytes = verified_bytes.checked_add(entry.raw_byte_length()).ok_or(
                    ShardError::ArithmeticOverflow {
                        field: ShardOverflowField::LeafTotalBytes,
                    },
                )?;
                on_verified(cid, raw);
            }
            Err(LocalStoreError::UnavailableLocally) => {
                missing_objects.insert(cid.clone());
            }
            Err(LocalStoreError::CorruptLocalData(_)) => {
                corrupt_local_objects.insert(cid.clone());
            }
            Err(err) => return Err(ShardVerificationError::LocalStore(err)),
        }
    }

    Ok(finish_inventory_report(
        descriptor,
        verified_manifest,
        manifest_stats,
        verified_objects,
        verified_bytes,
        missing_objects,
        corrupt_local_objects,
        unverifiable_objects,
    ))
}

fn incomplete_manifest_report(
    descriptor: &ShardDescriptor,
    missing_pages: Vec<Cid>,
    manifest_stats: ObservedManifestStats,
) -> ShardInventoryReport {
    let missing_manifest_pages: BTreeSet<Cid> = missing_pages.into_iter().collect();
    ShardInventoryReport {
        descriptor: descriptor.clone(),
        layout: manifest_stats.layout,
        status: ShardInventoryStatus::Incomplete {
            missing_manifest_pages: missing_manifest_pages.iter().cloned().collect(),
            missing_objects: Vec::new(),
            corrupt_local_objects: Vec::new(),
            unverifiable_objects: Vec::new(),
        },
        manifest: None,
        max_manifest_page_bytes: manifest_stats.max_page_bytes,
        observed_manifest_metadata_bytes: manifest_stats.observed_metadata_bytes,
        first_draft_manifest_page_cid: manifest_stats.first_draft_page_cid,
        verified_objects: BTreeSet::new(),
        verified_bytes: 0,
        missing_manifest_pages,
        missing_objects: BTreeSet::new(),
        corrupt_local_objects: BTreeSet::new(),
        unverifiable_objects: BTreeSet::new(),
    }
}

#[allow(clippy::too_many_arguments)]
fn finish_inventory_report(
    descriptor: &ShardDescriptor,
    verified_manifest: VerifiedManifest,
    manifest_stats: ObservedManifestStats,
    verified_objects: BTreeSet<Cid>,
    verified_bytes: u64,
    missing_objects: BTreeSet<Cid>,
    corrupt_local_objects: BTreeSet<Cid>,
    unverifiable_objects: BTreeSet<Cid>,
) -> ShardInventoryReport {
    debug_assert_eq!(
        manifest_stats.observed_metadata_bytes,
        verified_manifest.manifest_metadata_bytes()
    );
    let status = if missing_objects.is_empty()
        && corrupt_local_objects.is_empty()
        && unverifiable_objects.is_empty()
    {
        debug_assert_eq!(
            verified_objects.len() as u64,
            verified_manifest.total_objects()
        );
        debug_assert_eq!(verified_bytes, verified_manifest.total_bytes());
        ShardInventoryStatus::Complete
    } else {
        ShardInventoryStatus::Incomplete {
            missing_manifest_pages: Vec::new(),
            missing_objects: missing_objects.iter().cloned().collect(),
            corrupt_local_objects: corrupt_local_objects.iter().cloned().collect(),
            unverifiable_objects: unverifiable_objects.iter().cloned().collect(),
        }
    };

    ShardInventoryReport {
        descriptor: descriptor.clone(),
        layout: manifest_stats.layout,
        status,
        manifest: Some(verified_manifest),
        max_manifest_page_bytes: manifest_stats.max_page_bytes,
        observed_manifest_metadata_bytes: manifest_stats.observed_metadata_bytes,
        first_draft_manifest_page_cid: manifest_stats.first_draft_page_cid,
        verified_objects,
        verified_bytes,
        missing_manifest_pages: BTreeSet::new(),
        missing_objects,
        corrupt_local_objects,
        unverifiable_objects,
    }
}
