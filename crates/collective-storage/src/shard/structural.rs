//! Blind shard structural completeness verification (ADR 0014 claim 2).
//!
//! Proves exact equivalence between a shard's canonical manifest inventory
//! `M(S)` and its derived, link-verified graph cut `(entry_roots,
//! stop_boundaries)` strictly from host-visible [`collective_object::ObjectEnvelope`]
//! `links` without decryption keys or application entity schemas:
//!
//! 1. Inventory-complete under active [`FormatPolicy`].
//! 2. Zero `UnknownChildren` and zero unverifiable non-entry owned CIDs.
//! 3. The induced visible-link subgraph on `M(S)` is acyclic.
//! 4. `entry_roots` equals the exact zero-internal-in-degree antichain of `M(S)`.
//! 5. Iterative BFS from `entry_roots` stopping at `stop_boundaries` visits
//!    every member of `M(S)` and only members of `M(S)` (`Owned(S) == M(S)`).
//! 6. External outgoing links leaving `M(S)` equal `stop_boundaries` exactly
//!    (no omitted non-boundary children and no dead boundaries).
//!
//! Single-root [`crate::inspect_link_graph_with_policy`] remains the exact
//! degenerate case with one entry root and no external manifest.
//!
//! Structural completeness does **not** by itself claim durable retention
//! across [`LocalStore::flush`] (ADR 0014 claim 4).

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use collective_object::{
    BoundKind, Cid, FormatPolicy, ManifestPageLookup, ObjectBounds, ObjectError, ShardBoundKind,
    ShardBounds, ShardDescriptor, ShardError, ShardLayout, decode_envelope,
};

use crate::completeness::{CompletenessStatus, EnvelopeLookup};
use crate::contract::LocalStore;
use crate::shard::error::{ShardVerificationError, ShardVerificationFault, check_cid_verifiable};
use crate::shard::inventory::{
    RawObjectLookup, ShardInventoryReport, collect_shard_inventory_in_store,
    collect_shard_inventory_pure,
};

/// Outcome of ADR 0014 claim 2 (structural completeness) over a verified
/// [`ShardDescriptor`].
///
/// [`Self::CompleteCopy`] and [`Self::WholeShard`] certify claims 1 and 2
/// (inventory + structural completeness) only; durable retention across
/// `LocalStore::flush()` is a separate fourth claim checked by the host layer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardStructuralStatus {
    /// Every manifest page and owned object is inventory-verified and
    /// structurally verified with zero `stop_boundaries`.
    CompleteCopy,
    /// Every manifest page and owned object is inventory-verified and
    /// structurally verified up to the exact declared `stop_boundaries`
    /// (canonically sorted, duplicate-free). Missing boundary objects are
    /// expected because they belong to other shards.
    WholeShard {
        /// Verified `stop_boundaries` encountered during traversal and left to
        /// other shards.
        boundaries: Vec<Cid>,
    },
    /// One or more manifest pages are absent locally, or one or more owned
    /// objects in `M(S)` are absent locally, locally corrupted
    /// (`LocalStoreError::CorruptLocalData`), or carry an unverifiable
    /// non-entry CID under active [`FormatPolicy`].
    Incomplete {
        /// Canonically sorted missing manifest page CIDs.
        missing_manifest_pages: Vec<Cid>,
        /// Canonically sorted absent owned object CIDs (`UnavailableLocally`).
        missing_objects: Vec<Cid>,
        /// Canonically sorted locally corrupted owned object CIDs
        /// (`CorruptLocalData`; eligible for in-place repair, never a
        /// publisher fault).
        corrupt_local_objects: Vec<Cid>,
        /// Canonically sorted non-entry owned object CIDs whose CID version or
        /// hash algorithm is unsupported under active [`FormatPolicy`].
        unverifiable_objects: Vec<Cid>,
    },
    /// Traversal from `entry_roots` encountered an inventory-verified owned
    /// object whose `envelope_version` is unfamiliar under active
    /// [`FormatPolicy`], so its required child links cannot be determined
    /// (never assumed empty and never quarantined).
    UnknownChildren {
        /// First encountered CID (in deterministic BFS canonical-link order
        /// from `entry_roots`) with an unfamiliar `envelope_version`.
        at: Cid,
    },
}

impl ShardStructuralStatus {
    /// Returns `true` if this status is [`Self::CompleteCopy`].
    #[must_use]
    pub const fn is_complete_copy(&self) -> bool {
        matches!(self, Self::CompleteCopy)
    }

    /// Returns `true` if this status is [`Self::WholeShard`].
    #[must_use]
    pub const fn is_whole_shard(&self) -> bool {
        matches!(self, Self::WholeShard { .. })
    }

    /// Returns `true` if the shard is both inventory-complete and structurally
    /// complete ([`Self::CompleteCopy`] or [`Self::WholeShard`]).
    ///
    /// Note: Does **not** by itself certify durable retention across
    /// `LocalStore::flush()` (ADR 0014 claim 4).
    #[must_use]
    pub const fn is_structurally_complete(&self) -> bool {
        matches!(self, Self::CompleteCopy | Self::WholeShard { .. })
    }

    /// Returns verified shard boundaries for [`Self::WholeShard`], or an empty
    /// slice otherwise.
    #[must_use]
    pub fn boundaries(&self) -> &[Cid] {
        match self {
            Self::WholeShard { boundaries } => boundaries,
            _ => &[],
        }
    }

    /// Returns the offending CID for [`Self::UnknownChildren`], or `None`.
    #[must_use]
    pub const fn unknown_at(&self) -> Option<&Cid> {
        match self {
            Self::UnknownChildren { at } => Some(at),
            _ => None,
        }
    }

    /// Returns missing manifest page CIDs for [`Self::Incomplete`], or an
    /// empty slice otherwise.
    #[must_use]
    pub fn missing_manifest_pages(&self) -> &[Cid] {
        match self {
            Self::Incomplete {
                missing_manifest_pages,
                ..
            } => missing_manifest_pages,
            _ => &[],
        }
    }

    /// Returns absent owned object CIDs for [`Self::Incomplete`], or an empty
    /// slice otherwise.
    #[must_use]
    pub fn missing_objects(&self) -> &[Cid] {
        match self {
            Self::Incomplete {
                missing_objects, ..
            } => missing_objects,
            _ => &[],
        }
    }

    /// Returns locally corrupted owned object CIDs for [`Self::Incomplete`],
    /// or an empty slice otherwise.
    #[must_use]
    pub fn corrupt_local_objects(&self) -> &[Cid] {
        match self {
            Self::Incomplete {
                corrupt_local_objects,
                ..
            } => corrupt_local_objects,
            _ => &[],
        }
    }

    /// Returns unverifiable non-entry owned CIDs for [`Self::Incomplete`], or
    /// an empty slice otherwise.
    #[must_use]
    pub fn unverifiable_objects(&self) -> &[Cid] {
        match self {
            Self::Incomplete {
                unverifiable_objects,
                ..
            } => unverifiable_objects,
            _ => &[],
        }
    }

    /// Returns the canonically sorted union of `missing_objects` and
    /// `corrupt_local_objects` eligible for targeted repair fetches.
    #[must_use]
    pub fn repair_object_cids(&self) -> Vec<Cid> {
        match self {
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
            _ => Vec::new(),
        }
    }

    /// Classifies the primary non-hard fault (`None` when structurally
    /// complete, `Some(PolicyGap)` for `UnknownChildren` or unverifiable-only
    /// incompleteness, `Some(Local)` when manifest pages or owned objects are
    /// missing or locally corrupted).
    #[must_use]
    pub fn fault_attribution(&self) -> Option<ShardVerificationFault> {
        match self {
            Self::CompleteCopy | Self::WholeShard { .. } => None,
            Self::UnknownChildren { .. } => Some(ShardVerificationFault::PolicyGap),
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

    /// Projects this shard structural status onto ADR 0003's four-state
    /// [`CompletenessStatus`] for direct comparison with single-root
    /// [`crate::inspect_link_graph_with_policy`].
    #[must_use]
    pub fn to_completeness_status(&self) -> CompletenessStatus {
        match self {
            Self::CompleteCopy => CompletenessStatus::CompleteCopy,
            Self::WholeShard { boundaries } => CompletenessStatus::WholeShard {
                boundaries: boundaries.clone(),
            },
            Self::Incomplete {
                missing_manifest_pages,
                missing_objects,
                corrupt_local_objects,
                unverifiable_objects,
            } => {
                let combined: BTreeSet<Cid> = missing_manifest_pages
                    .iter()
                    .chain(missing_objects.iter())
                    .chain(corrupt_local_objects.iter())
                    .chain(unverifiable_objects.iter())
                    .cloned()
                    .collect();
                CompletenessStatus::Incomplete {
                    missing: combined.into_iter().collect(),
                }
            }
            Self::UnknownChildren { at } => CompletenessStatus::UnknownChildren { at: at.clone() },
        }
    }
}

/// Detailed deterministic report returned by shard structural verification
/// (ADR 0014 claim 2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardStructuralReport {
    /// Overall structural completeness classification.
    pub status: ShardStructuralStatus,
    /// Underlying inventory completeness report (ADR 0014 claim 1).
    pub inventory: ShardInventoryReport,
    /// Owned CIDs in `M(S)` reached via BFS from `entry_roots` with valid,
    /// supported envelopes.
    pub reachable_present: BTreeSet<Cid>,
    /// Declared `stop_boundaries` encountered during BFS from `entry_roots`.
    pub boundaries: BTreeSet<Cid>,
    /// Owned CIDs in `M(S)` actually reached via BFS from `entry_roots` that
    /// carried an unfamiliar `envelope_version`.
    pub reachable_unknown_children: BTreeSet<Cid>,
    /// All inventory-verified owned CIDs in `M(S)` that carried an unfamiliar
    /// `envelope_version`, including any sitting behind missing, corrupt, or
    /// unverifiable nodes.
    pub unknown_children: BTreeSet<Cid>,
}

impl ShardStructuralReport {
    /// Returns `true` if [`Self::status`] is structurally complete
    /// (`CompleteCopy` or `WholeShard`).
    ///
    /// Does **not** assert durable retention across `LocalStore::flush()`.
    #[must_use]
    pub const fn is_structurally_complete(&self) -> bool {
        self.status.is_structurally_complete()
    }

    /// Classifies the primary non-hard fault (`None` when structurally
    /// complete).
    #[must_use]
    pub fn fault_attribution(&self) -> Option<ShardVerificationFault> {
        self.status.fault_attribution()
    }

    /// Projects [`Self::status`] onto [`CompletenessStatus`].
    #[must_use]
    pub fn to_completeness_status(&self) -> CompletenessStatus {
        self.status.to_completeness_status()
    }
}

/// Evaluates pure zero-I/O shard structural completeness (ADR 0014 claim 2)
/// under [`ShardBounds::DRAFT_DEFAULT`], [`ObjectBounds::DRAFT_DEFAULT`], and
/// [`FormatPolicy::AllowDraft`].
///
/// # Errors
///
/// Returns [`ShardVerificationError`] classifying `Peer`, `PolicyGap`,
/// `Publisher`, or `Local` I/O rejections.
pub fn verify_shard_structural<M, O>(
    descriptor: &ShardDescriptor,
    manifest_pages: &M,
    objects: &O,
) -> Result<ShardStructuralReport, ShardVerificationError>
where
    M: ManifestPageLookup + ?Sized,
    O: RawObjectLookup + ?Sized,
{
    verify_shard_structural_with_policy(
        descriptor,
        manifest_pages,
        objects,
        &ShardBounds::DRAFT_DEFAULT,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
}

/// Evaluates pure zero-I/O shard structural completeness (ADR 0014 claim 2)
/// under explicit [`ShardBounds`], [`ObjectBounds`], and [`FormatPolicy`].
///
/// Performs inventory verification and host-visible envelope parsing in a
/// single pass (releasing opaque payload sections immediately while keeping
/// inventory error precedence strictly ahead of structural rejections), then
/// proves acyclicity, zero-in-degree antichain `entry_roots`, exact BFS
/// reachability of `M(S)`, and exact equality with `stop_boundaries`. Never
/// looks up `stop_boundaries` and never interprets `payload_section`.
///
/// # Errors
///
/// Returns [`ShardVerificationError`] on policy gap, peer fault, local I/O
/// error, or any publisher fault (manifest/length violation, malformed
/// envelope, internal cycle, redundant entry root, omitted non-boundary child,
/// unreachable manifest member, or dead stop boundary).
pub fn verify_shard_structural_with_policy<M, O>(
    descriptor: &ShardDescriptor,
    manifest_pages: &M,
    objects: &O,
    shard_bounds: &ShardBounds,
    object_bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<ShardStructuralReport, ShardVerificationError>
where
    M: ManifestPageLookup + ?Sized,
    O: RawObjectLookup + ?Sized,
{
    verify_shard_structural_with_layout(
        descriptor,
        manifest_pages,
        objects,
        shard_bounds,
        object_bounds,
        policy,
        ShardLayout::DRAFT_V1,
    )
}

/// Simulator-only structural audit, retaining the same inventory, graph and
/// fault checks as [`verify_shard_structural_with_policy`].
pub fn verify_shard_structural_with_layout<M, O>(
    descriptor: &ShardDescriptor,
    manifest_pages: &M,
    objects: &O,
    shard_bounds: &ShardBounds,
    object_bounds: &ObjectBounds,
    policy: FormatPolicy,
    layout: ShardLayout,
) -> Result<ShardStructuralReport, ShardVerificationError>
where
    M: ManifestPageLookup + ?Sized,
    O: RawObjectLookup + ?Sized,
{
    let mut acc = StructuralAccumulator::default();
    let inventory = collect_shard_inventory_pure(
        descriptor,
        manifest_pages,
        objects,
        shard_bounds,
        policy,
        layout,
        |cid, raw| acc.parse_verified_object(cid, raw, object_bounds, policy),
    )?;
    acc.finalize(descriptor, inventory)
}

/// Evaluates shard structural completeness (ADR 0014 claim 2) against a live
/// [`LocalStore`] under [`ShardBounds::DRAFT_DEFAULT`],
/// [`ObjectBounds::DRAFT_DEFAULT`], and [`FormatPolicy::AllowDraft`].
///
/// Does **not** claim durable retention across [`LocalStore::flush`].
///
/// # Errors
///
/// Returns [`ShardVerificationError`] classifying `Peer` (on unverified
/// manifest pages), `PolicyGap`, `Publisher`, or `Local` I/O rejections.
pub async fn verify_shard_structural_in_store<M, S>(
    descriptor: &ShardDescriptor,
    manifest_pages: &M,
    store: &S,
) -> Result<ShardStructuralReport, ShardVerificationError>
where
    M: ManifestPageLookup + ?Sized,
    S: LocalStore + ?Sized,
{
    verify_shard_structural_in_store_with_policy(
        descriptor,
        manifest_pages,
        store,
        &ShardBounds::DRAFT_DEFAULT,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .await
}

/// Evaluates shard structural completeness (ADR 0014 claim 2) against a live
/// [`LocalStore`] under explicit [`ShardBounds`], [`ObjectBounds`], and
/// [`FormatPolicy`].
///
/// Does **not** claim durable retention across [`LocalStore::flush`].
///
/// # Errors
///
/// Returns [`ShardVerificationError`] classifying `Peer` (on unverified
/// manifest pages), `PolicyGap`, `Publisher`, or `Local` I/O rejections.
pub async fn verify_shard_structural_in_store_with_policy<M, S>(
    descriptor: &ShardDescriptor,
    manifest_pages: &M,
    store: &S,
    shard_bounds: &ShardBounds,
    object_bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<ShardStructuralReport, ShardVerificationError>
where
    M: ManifestPageLookup + ?Sized,
    S: LocalStore + ?Sized,
{
    let mut acc = StructuralAccumulator::default();
    let inventory = collect_shard_inventory_in_store(
        descriptor,
        manifest_pages,
        store,
        shard_bounds,
        policy,
        |cid, raw| acc.parse_verified_object(cid, raw, object_bounds, policy),
    )
    .await?;
    acc.finalize(descriptor, inventory)
}

/// Evaluates pure zero-I/O shard structural link-graph completeness (ADR 0014
/// claim 2) over a descriptor-bound [`ShardInventoryReport`] produced by
/// [`crate::verify_shard_inventory`] / [`crate::verify_shard_inventory_in_store`]
/// and an [`EnvelopeLookup`] view under [`ShardBounds::DRAFT_DEFAULT`],
/// [`ObjectBounds::DRAFT_DEFAULT`], and [`FormatPolicy::AllowDraft`].
///
/// Requires a verified [`ShardInventoryReport`] bound to `descriptor` so
/// structural completeness always implies verified manifest pages, exact
/// `raw_byte_length` checks, and verified raw CIDs — never upgrading
/// unverified objects into `CompleteCopy` or `WholeShard`. Useful when callers
/// reuse an existing inventory pass or audit synthetic link graphs (including
/// acyclicity defense in depth) through [`EnvelopeLookup`]. Does **not**
/// assert durable retention.
///
/// # Errors
///
/// Returns [`ShardVerificationError`] classifying `Local` (mismatched
/// inventory descriptor), `Peer`, `PolicyGap`, or `Publisher` rejections.
pub fn verify_shard_link_graph<L>(
    descriptor: &ShardDescriptor,
    inventory: &ShardInventoryReport,
    envelopes: &L,
) -> Result<ShardStructuralReport, ShardVerificationError>
where
    L: EnvelopeLookup + ?Sized,
{
    verify_shard_link_graph_with_policy(
        descriptor,
        inventory,
        envelopes,
        &ShardBounds::DRAFT_DEFAULT,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
}

/// Evaluates pure zero-I/O shard structural link-graph completeness (ADR 0014
/// claim 2) over a descriptor-bound [`ShardInventoryReport`] and an
/// [`EnvelopeLookup`] view under explicit [`ShardBounds`], [`ObjectBounds`],
/// and [`FormatPolicy`].
///
/// Enforces exact descriptor binding (`inventory.descriptor() == descriptor`),
/// re-checks descriptor and manifest bounds (including per-page
/// `max_manifest_page_bytes`) under `shard_bounds`/`policy`, validates each
/// decoded envelope against its exact inventory-verified `raw_byte_length`
/// under `object_bounds`/`policy`, and only queries `envelopes` for CIDs
/// already present in `inventory.verified_objects` (never fabricating
/// inventory completeness or querying `stop_boundaries`).
///
/// # Errors
///
/// Returns [`ShardVerificationError`] classifying `Local` (mismatched
/// inventory descriptor), `Peer`, `PolicyGap`, or `Publisher` rejections.
pub fn verify_shard_link_graph_with_policy<L>(
    descriptor: &ShardDescriptor,
    inventory: &ShardInventoryReport,
    envelopes: &L,
    shard_bounds: &ShardBounds,
    object_bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<ShardStructuralReport, ShardVerificationError>
where
    L: EnvelopeLookup + ?Sized,
{
    verify_shard_link_graph_with_layout(
        descriptor,
        inventory,
        envelopes,
        shard_bounds,
        object_bounds,
        policy,
        ShardLayout::DRAFT_V1,
    )
}

/// Audits a cached inventory only under its original simulator layout. A
/// nonstandard inventory cannot stand in for ordinary `0x81` verification.
pub fn verify_shard_link_graph_with_layout<L>(
    descriptor: &ShardDescriptor,
    inventory: &ShardInventoryReport,
    envelopes: &L,
    shard_bounds: &ShardBounds,
    object_bounds: &ObjectBounds,
    policy: FormatPolicy,
    layout: ShardLayout,
) -> Result<ShardStructuralReport, ShardVerificationError>
where
    L: EnvelopeLookup + ?Sized,
{
    if inventory.descriptor() != descriptor || inventory.layout() != layout {
        return Err(ShardVerificationError::InventoryDescriptorMismatch {
            expected: Box::new(descriptor.clone()),
            actual: Box::new(inventory.descriptor().clone()),
        });
    }

    descriptor.validate_with_layout(shard_bounds, policy, layout)?;

    let mut working_inventory = inventory.clone();
    if let Some(ref draft_page_cid) = working_inventory.first_draft_manifest_page_cid {
        check_cid_verifiable(draft_page_cid, policy)?;
    }
    if working_inventory.max_manifest_page_bytes > shard_bounds.max_manifest_page_bytes {
        return Err(ShardVerificationError::Shard(ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestPageBytes,
            actual: working_inventory.max_manifest_page_bytes as u64,
            limit: shard_bounds.max_manifest_page_bytes as u64,
        }));
    }
    if working_inventory.observed_manifest_metadata_bytes > shard_bounds.max_manifest_metadata_bytes
    {
        return Err(ShardVerificationError::Shard(ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestMetadataBytes,
            actual: working_inventory.observed_manifest_metadata_bytes as u64,
            limit: shard_bounds.max_manifest_metadata_bytes as u64,
        }));
    }

    let Some(verified_manifest) = working_inventory.manifest.clone() else {
        return StructuralAccumulator::default().finalize(descriptor, working_inventory);
    };

    if verified_manifest.depth() > shard_bounds.max_manifest_depth {
        return Err(ShardVerificationError::Shard(ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestDepth,
            actual: u64::from(verified_manifest.depth()),
            limit: u64::from(shard_bounds.max_manifest_depth),
        }));
    }
    if verified_manifest.page_count() > shard_bounds.max_manifest_pages {
        return Err(ShardVerificationError::Shard(ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestPageCount,
            actual: verified_manifest.page_count() as u64,
            limit: shard_bounds.max_manifest_pages as u64,
        }));
    }
    if verified_manifest.manifest_metadata_bytes() > shard_bounds.max_manifest_metadata_bytes {
        return Err(ShardVerificationError::Shard(ShardError::BoundsExceeded {
            kind: ShardBoundKind::ManifestMetadataBytes,
            actual: verified_manifest.manifest_metadata_bytes() as u64,
            limit: shard_bounds.max_manifest_metadata_bytes as u64,
        }));
    }

    let mut acc = StructuralAccumulator::default();

    for entry in verified_manifest.entries() {
        if entry.raw_byte_length() > shard_bounds.max_raw_object_bytes as u64 {
            return Err(ShardVerificationError::Shard(ShardError::BoundsExceeded {
                kind: ShardBoundKind::RawObjectBytes,
                actual: entry.raw_byte_length(),
                limit: shard_bounds.max_raw_object_bytes as u64,
            }));
        }
        let cid = entry.object_cid();
        if let Err(err) = check_cid_verifiable(cid, policy) {
            if descriptor.entry_roots().binary_search(cid).is_ok() {
                return Err(ShardVerificationError::Shard(err));
            }
            if working_inventory.verified_objects.remove(cid) {
                working_inventory.verified_bytes = working_inventory
                    .verified_bytes
                    .saturating_sub(entry.raw_byte_length());
            }
            working_inventory.unverifiable_objects.insert(cid.clone());
            continue;
        }

        // Only audit envelopes for CIDs whose raw bytes and exact
        // raw_byte_length already passed inventory verification.
        if !working_inventory.verified_objects.contains(cid) {
            continue;
        }

        match envelopes.lookup_envelope(cid) {
            Ok(Some(envelope)) => {
                let validation = usize::try_from(entry.raw_byte_length())
                    .map_err(|_| ObjectError::BoundsExceeded {
                        kind: BoundKind::RawObjectBytes,
                        actual: usize::MAX,
                        limit: object_bounds.max_raw_object_bytes,
                    })
                    .and_then(|encoded_len| {
                        envelope.validate_with_encoded_len(encoded_len, object_bounds, policy)
                    });
                match validation {
                    Ok(()) => {
                        acc.parsed_links
                            .insert(cid.clone(), envelope.links().to_vec());
                    }
                    Err(ObjectError::UnknownEnvelopeVersion { .. }) => {
                        acc.unknown_children.insert(cid.clone());
                    }
                    Err(error) => {
                        if acc.first_malformed_envelope.is_none() {
                            acc.first_malformed_envelope = Some((cid.clone(), error));
                        }
                    }
                }
            }
            Ok(None) => {
                working_inventory.verified_objects.remove(cid);
                working_inventory.verified_bytes = working_inventory
                    .verified_bytes
                    .saturating_sub(entry.raw_byte_length());
                working_inventory.missing_objects.insert(cid.clone());
            }
            Err(ObjectError::UnknownEnvelopeVersion { .. }) => {
                acc.unknown_children.insert(cid.clone());
            }
            Err(ObjectError::UnsupportedCidVersion { version }) => {
                if descriptor.entry_roots().binary_search(cid).is_ok() {
                    return Err(ShardVerificationError::Shard(
                        ShardError::UnsupportedCidVersion { version },
                    ));
                }
                working_inventory.verified_objects.remove(cid);
                working_inventory.verified_bytes = working_inventory
                    .verified_bytes
                    .saturating_sub(entry.raw_byte_length());
                working_inventory.unverifiable_objects.insert(cid.clone());
            }
            Err(ObjectError::UnsupportedHashAlgorithm { algorithm }) => {
                if descriptor.entry_roots().binary_search(cid).is_ok() {
                    return Err(ShardVerificationError::Shard(
                        ShardError::UnsupportedHashAlgorithm { algorithm },
                    ));
                }
                working_inventory.verified_objects.remove(cid);
                working_inventory.verified_bytes = working_inventory
                    .verified_bytes
                    .saturating_sub(entry.raw_byte_length());
                working_inventory.unverifiable_objects.insert(cid.clone());
            }
            Err(ObjectError::CidMismatch { expected, actual }) => {
                return Err(ShardVerificationError::Shard(
                    ShardError::IntegrityMismatch { expected, actual },
                ));
            }
            Err(ObjectError::RawObjectTooLarge { actual, limit }) => {
                return Err(ShardVerificationError::Shard(
                    ShardError::RawRecordTooLarge {
                        kind: ShardBoundKind::RawObjectBytes,
                        actual,
                        limit,
                    },
                ));
            }
            Err(error) => {
                if acc.first_malformed_envelope.is_none() {
                    acc.first_malformed_envelope = Some((cid.clone(), error));
                }
            }
        }
    }

    working_inventory.recompute_status();
    acc.finalize(descriptor, working_inventory)
}

#[derive(Default)]
struct StructuralAccumulator {
    parsed_links: BTreeMap<Cid, Vec<Cid>>,
    unknown_children: BTreeSet<Cid>,
    first_malformed_envelope: Option<(Cid, ObjectError)>,
}

impl StructuralAccumulator {
    fn parse_verified_object(
        &mut self,
        cid: &Cid,
        raw_bytes: &[u8],
        object_bounds: &ObjectBounds,
        policy: FormatPolicy,
    ) {
        match decode_envelope(raw_bytes, object_bounds, policy) {
            Ok(envelope) => {
                // Keep only visible links; discard opaque payload_section immediately.
                let (_, links, _) = envelope.into_parts();
                self.parsed_links.insert(cid.clone(), links);
            }
            Err(ObjectError::UnknownEnvelopeVersion { .. }) => {
                self.unknown_children.insert(cid.clone());
            }
            Err(error) => {
                // Defer returning until inventory verification completes so any
                // Peer/Publisher inventory failure retains strict Step 1 precedence.
                if self.first_malformed_envelope.is_none() {
                    self.first_malformed_envelope = Some((cid.clone(), error));
                }
            }
        }
    }

    fn finalize(
        self,
        descriptor: &ShardDescriptor,
        inventory: ShardInventoryReport,
    ) -> Result<ShardStructuralReport, ShardVerificationError> {
        let Some(verified_manifest) = inventory.manifest.as_ref() else {
            let status = ShardStructuralStatus::Incomplete {
                missing_manifest_pages: inventory.missing_manifest_pages.iter().cloned().collect(),
                missing_objects: Vec::new(),
                corrupt_local_objects: Vec::new(),
                unverifiable_objects: Vec::new(),
            };
            return Ok(ShardStructuralReport {
                status,
                inventory,
                reachable_present: BTreeSet::new(),
                boundaries: BTreeSet::new(),
                reachable_unknown_children: BTreeSet::new(),
                unknown_children: BTreeSet::new(),
            });
        };

        if let Some((object_cid, error)) = self.first_malformed_envelope {
            return Err(ShardVerificationError::MalformedObjectEnvelope { object_cid, error });
        }

        let stop_set: BTreeSet<&Cid> = descriptor.stop_boundaries().iter().collect();
        let entry_root_set: BTreeSet<&Cid> = descriptor.entry_roots().iter().collect();

        // 1. Any external child link absent from both M(S) and stop_boundaries
        //    is an immediately proven publisher omission.
        for (parent, links) in &self.parsed_links {
            for child in links {
                if !stop_set.contains(child) && verified_manifest.get_entry(child).is_none() {
                    return Err(ShardVerificationError::OmittedChild {
                        parent: parent.clone(),
                        child: child.clone(),
                    });
                }
            }
        }

        // 2. Verify acyclicity of the induced subgraph over all parsed owned
        //    objects via iterative Kahn's topological pruning (checked before
        //    antichain checks so cycles through entry_roots report InternalCycle).
        check_parsed_subgraph_acyclic(&self.parsed_links)?;

        // 3. Verify antichain rule: no entry_root may have an incoming link
        //    from another member of M(S).
        for (parent, links) in &self.parsed_links {
            for child in links {
                if entry_root_set.contains(child) {
                    return Err(ShardVerificationError::RedundantEntryRoot {
                        cid: child.clone(),
                        incoming_from: parent.clone(),
                    });
                }
            }
        }

        // 4. Deterministic iterative BFS from entry_roots stopping at
        //    stop_boundaries (never reading or descending past stop_boundaries).
        let mut queue = VecDeque::new();
        let mut visited = BTreeSet::new();
        let mut reachable_present = BTreeSet::new();
        let mut boundaries = BTreeSet::new();
        let mut reachable_unknown_children = BTreeSet::new();
        let mut first_unknown: Option<Cid> = None;

        for root in descriptor.entry_roots() {
            if visited.insert(root.clone()) {
                queue.push_back(root.clone());
            }
        }

        while let Some(cid) = queue.pop_front() {
            if stop_set.contains(&cid) {
                boundaries.insert(cid);
                continue;
            }
            if self.unknown_children.contains(&cid) {
                if first_unknown.is_none() {
                    first_unknown = Some(cid.clone());
                }
                reachable_unknown_children.insert(cid);
                continue;
            }
            if let Some(links) = self.parsed_links.get(&cid) {
                for child in links {
                    if stop_set.contains(child) {
                        boundaries.insert(child.clone());
                    } else if visited.insert(child.clone()) {
                        queue.push_back(child.clone());
                    }
                }
                reachable_present.insert(cid);
            }
        }

        // 5. If BFS from entry_roots actually encountered an intact owned
        //    object with an unfamiliar envelope_version, report UnknownChildren
        //    (PolicyGap) without accusing the publisher of unreachable members
        //    or dead stop_boundaries behind it.
        if let Some(at) = first_unknown {
            return Ok(ShardStructuralReport {
                status: ShardStructuralStatus::UnknownChildren { at },
                inventory,
                reachable_present,
                boundaries,
                reachable_unknown_children,
                unknown_children: self.unknown_children,
            });
        }

        // 6. If inventory is incomplete (missing manifest pages, missing or
        //    locally corrupted owned objects, or unverifiable non-entry CIDs),
        //    preserve Incomplete and its repair CIDs even if an unreached
        //    descendant behind a missing/unverifiable node has an unfamiliar
        //    envelope_version.
        if !inventory.is_complete() {
            let status = ShardStructuralStatus::Incomplete {
                missing_manifest_pages: inventory.missing_manifest_pages.iter().cloned().collect(),
                missing_objects: inventory.missing_objects.iter().cloned().collect(),
                corrupt_local_objects: inventory.corrupt_local_objects.iter().cloned().collect(),
                unverifiable_objects: inventory.unverifiable_objects.iter().cloned().collect(),
            };
            return Ok(ShardStructuralReport {
                status,
                inventory,
                reachable_present,
                boundaries,
                reachable_unknown_children,
                unknown_children: self.unknown_children,
            });
        }

        // 7. All of M(S) is inventory-verified and BFS reached no unknown
        //    envelopes: enforce exact reachability (Owned(S) == M(S), which
        //    also catches any unreached unknown-version manifest member as
        //    UnreachableManifestMembers) and exact boundary equality
        //    (derived_stop_boundaries(M(S)) == stop_boundaries).
        let unreachable: Vec<Cid> = verified_manifest
            .entries()
            .iter()
            .map(|entry| entry.object_cid())
            .filter(|cid| !reachable_present.contains(*cid))
            .cloned()
            .collect();
        if !unreachable.is_empty() {
            return Err(ShardVerificationError::UnreachableManifestMembers { unreachable });
        }

        let dead: Vec<Cid> = descriptor
            .stop_boundaries()
            .iter()
            .filter(|cid| !boundaries.contains(*cid))
            .cloned()
            .collect();
        if !dead.is_empty() {
            return Err(ShardVerificationError::DeadStopBoundaries { dead });
        }

        let status = if boundaries.is_empty() {
            ShardStructuralStatus::CompleteCopy
        } else {
            ShardStructuralStatus::WholeShard {
                boundaries: boundaries.iter().cloned().collect(),
            }
        };

        Ok(ShardStructuralReport {
            status,
            inventory,
            reachable_present,
            boundaries,
            reachable_unknown_children,
            unknown_children: self.unknown_children,
        })
    }
}

fn check_parsed_subgraph_acyclic(
    parsed_links: &BTreeMap<Cid, Vec<Cid>>,
) -> Result<(), ShardVerificationError> {
    let mut in_degree: BTreeMap<&Cid, usize> = parsed_links.keys().map(|cid| (cid, 0)).collect();

    for links in parsed_links.values() {
        for child in links {
            if let Some(deg) = in_degree.get_mut(child) {
                *deg += 1;
            }
        }
    }

    let mut queue: VecDeque<&Cid> = in_degree
        .iter()
        .filter_map(|(cid, &deg)| (deg == 0).then_some(*cid))
        .collect();
    let mut visited_count: usize = 0;

    while let Some(node) = queue.pop_front() {
        visited_count += 1;
        if let Some(links) = parsed_links.get(node) {
            for child in links {
                if let Some(deg) = in_degree.get_mut(child) {
                    *deg -= 1;
                    if *deg == 0 {
                        queue.push_back(child);
                    }
                }
            }
        }
    }

    if visited_count < parsed_links.len() {
        let cycle_members: Vec<Cid> = in_degree
            .into_iter()
            .filter(|&(_, deg)| deg > 0)
            .map(|(cid, _)| cid.clone())
            .collect();
        return Err(ShardVerificationError::InternalCycle { cycle_members });
    }

    Ok(())
}
