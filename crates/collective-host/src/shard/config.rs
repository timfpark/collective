//! Configuration, host per-shard acceptance caps, separate bounded wire-intake
//! and retry ceilings, telemetry, and typed outcomes for ADR 0014 local shard
//! admission, inspection, and release.

use std::collections::BTreeSet;
use std::fmt;

use collective_object::{Cid, ShardBounds, ShardDescriptor, ShardId};
use collective_storage::ShardStructuralReport;
use collective_transport::PeerId;

use crate::shard::metadata::ShardQuarantineRecord;

/// Default cumulative wire-intake byte ceiling across one shard admission
/// (128 MiB), strictly separate from incremental storage reservation
/// `delta_bytes` (ADR 0014).
pub const DEFAULT_SHARD_MAX_TOTAL_WIRE_BYTES: u64 = 128 * 1024 * 1024;

/// Default maximum retries per individual descriptor, manifest page, or owned
/// object fetch before failing the admission without quarantining `ShardId`.
pub const DEFAULT_SHARD_MAX_RETRIES_PER_ITEM: u32 = 3;

/// Default cumulative retry ceiling across all descriptor, manifest page, and
/// owned object fetches within a single shard admission.
pub const DEFAULT_SHARD_MAX_TOTAL_RETRIES: u32 = 16;

/// Default maximum number of pending owned object CIDs requested in a single
/// [`crate::shard::ShardFetchSource::fetch_objects`] call.
pub const DEFAULT_SHARD_MAX_BATCH_ITEMS: usize = 256;

/// Which host-local per-shard acceptance cap declined a valid shard.
///
/// Exceeding a host acceptance cap is a local decline — it never penalizes
/// honest serving peers and never quarantines `ShardId`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ShardAcceptanceCapKind {
    /// Raw encoded `ShardDescriptor` length exceeded local host preference.
    DescriptorBytes,
    /// `ShardDescriptor.entry_roots.len()` exceeded local host preference.
    EntryRoots,
    /// `ShardDescriptor.stop_boundaries.len()` exceeded local host preference.
    StopBoundaries,
    /// `ShardDescriptor.total_objects` exceeded local host preference.
    TotalObjects,
    /// `ShardDescriptor.total_bytes` exceeded local host preference.
    TotalBytes,
    /// Verified manifest page count exceeded local host preference.
    ManifestPages,
    /// Verified manifest cumulative metadata bytes exceeded local host
    /// preference.
    ManifestMetadataBytes,
}

impl fmt::Display for ShardAcceptanceCapKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DescriptorBytes => f.write_str("descriptor bytes"),
            Self::EntryRoots => f.write_str("entry_roots count"),
            Self::StopBoundaries => f.write_str("stop_boundaries count"),
            Self::TotalObjects => f.write_str("total_objects"),
            Self::TotalBytes => f.write_str("total_bytes"),
            Self::ManifestPages => f.write_str("manifest page count"),
            Self::ManifestMetadataBytes => f.write_str("manifest metadata bytes"),
        }
    }
}

/// Optional host-local per-shard acceptance caps enforced during Stage 1 and
/// Stage 2 (ADR 0014).
///
/// Distinct from normative [`ShardBounds`]: violating normative `ShardBounds`
/// post-CID is a **publisher** fault that quarantines `ShardId`, whereas
/// exceeding a host's local [`ShardAcceptanceCaps`] simply declines the shard
/// locally without quarantining `ShardId` or penalizing serving peers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShardAcceptanceCaps {
    /// Optional local ceiling on raw descriptor bytes.
    pub max_descriptor_bytes: Option<usize>,
    /// Optional local ceiling on `entry_roots.len()`.
    pub max_entry_roots: Option<usize>,
    /// Optional local ceiling on `stop_boundaries.len()`.
    pub max_stop_boundaries: Option<usize>,
    /// Optional local ceiling on `total_objects`.
    pub max_total_objects: Option<u64>,
    /// Optional local ceiling on `total_bytes`.
    pub max_total_bytes: Option<u64>,
    /// Optional local ceiling on verified manifest page count.
    pub max_manifest_pages: Option<usize>,
    /// Optional local ceiling on verified manifest metadata bytes.
    pub max_manifest_metadata_bytes: Option<usize>,
}

impl ShardAcceptanceCaps {
    /// Construct unrestricted local acceptance caps (deferring strictly to
    /// normative [`ShardBounds`] and [`collective_storage::LocalStore`] budget).
    #[must_use]
    pub const fn unlimited() -> Self {
        Self {
            max_descriptor_bytes: None,
            max_entry_roots: None,
            max_stop_boundaries: None,
            max_total_objects: None,
            max_total_bytes: None,
            max_manifest_pages: None,
            max_manifest_metadata_bytes: None,
        }
    }

    /// Set a local ceiling on raw descriptor bytes.
    #[must_use]
    pub const fn with_max_descriptor_bytes(mut self, max: usize) -> Self {
        self.max_descriptor_bytes = Some(max);
        self
    }

    /// Set a local ceiling on `entry_roots.len()`.
    #[must_use]
    pub const fn with_max_entry_roots(mut self, max: usize) -> Self {
        self.max_entry_roots = Some(max);
        self
    }

    /// Set a local ceiling on `stop_boundaries.len()`.
    #[must_use]
    pub const fn with_max_stop_boundaries(mut self, max: usize) -> Self {
        self.max_stop_boundaries = Some(max);
        self
    }

    /// Set a local ceiling on `total_objects`.
    #[must_use]
    pub const fn with_max_total_objects(mut self, max: u64) -> Self {
        self.max_total_objects = Some(max);
        self
    }

    /// Set a local ceiling on `total_bytes`.
    #[must_use]
    pub const fn with_max_total_bytes(mut self, max: u64) -> Self {
        self.max_total_bytes = Some(max);
        self
    }

    /// Set a local ceiling on verified manifest page count.
    #[must_use]
    pub const fn with_max_manifest_pages(mut self, max: usize) -> Self {
        self.max_manifest_pages = Some(max);
        self
    }

    /// Set a local ceiling on verified cumulative manifest metadata bytes.
    #[must_use]
    pub const fn with_max_manifest_metadata_bytes(mut self, max: usize) -> Self {
        self.max_manifest_metadata_bytes = Some(max);
        self
    }
}

/// Dedicated bounded wire-intake and retry ceilings for one shard admission,
/// kept strictly separate from incremental storage reservation `delta_bytes`
/// (ADR 0014 Stage 3).
///
/// Failed transfers and discarded corrupt peer responses consume wire and
/// retry caps without ever exhausting the storage reservation `delta_bytes`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardIntakeCaps {
    /// Cumulative raw wire byte ceiling across descriptor, manifest pages, and
    /// object fetches (including rejected corrupt/unsolicited peer responses).
    pub max_total_wire_bytes: u64,
    /// Maximum retries for any single descriptor, manifest page, or object CID.
    pub max_retries_per_item: u32,
    /// Maximum cumulative retries across the entire shard admission.
    pub max_total_retries: u32,
    /// Maximum number of pending object CIDs in a fetch window (clamped to
    /// `>= 1`). The optional pipeline splits this limit across providers.
    pub max_batch_items: usize,
}

impl Default for ShardIntakeCaps {
    fn default() -> Self {
        Self::new()
    }
}

impl ShardIntakeCaps {
    /// Construct default [`ShardIntakeCaps`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_total_wire_bytes: DEFAULT_SHARD_MAX_TOTAL_WIRE_BYTES,
            max_retries_per_item: DEFAULT_SHARD_MAX_RETRIES_PER_ITEM,
            max_total_retries: DEFAULT_SHARD_MAX_TOTAL_RETRIES,
            max_batch_items: DEFAULT_SHARD_MAX_BATCH_ITEMS,
        }
    }

    /// Override the cumulative raw wire byte ceiling.
    #[must_use]
    pub const fn with_max_total_wire_bytes(mut self, max: u64) -> Self {
        self.max_total_wire_bytes = max;
        self
    }

    /// Override the per-item retry ceiling.
    #[must_use]
    pub const fn with_max_retries_per_item(mut self, max: u32) -> Self {
        self.max_retries_per_item = max;
        self
    }

    /// Override the cumulative retry ceiling across the admission.
    #[must_use]
    pub const fn with_max_total_retries(mut self, max: u32) -> Self {
        self.max_total_retries = max;
        self
    }

    /// Override the maximum number of CIDs requested per `fetch_objects` call.
    #[must_use]
    pub const fn with_max_batch_items(mut self, max: usize) -> Self {
        self.max_batch_items = max;
        self
    }

    pub(crate) const fn effective_batch_items(self) -> usize {
        if self.max_batch_items == 0 {
            1
        } else {
            self.max_batch_items
        }
    }
}

/// Options governing [`crate::Host::admit_shard`],
/// [`crate::Host::admit_shard_with_cancel`], and [`crate::Host::repair_shard`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShardAdmissionOptions {
    /// Optional normative [`ShardBounds`] override. When `None`, derives
    /// [`ShardBounds::DRAFT_DEFAULT`] aligned with the host's configured
    /// `ObjectBounds::max_raw_object_bytes`.
    pub shard_bounds: Option<ShardBounds>,
    /// Optional host-local per-shard acceptance caps (local decline only;
    /// never quarantines `ShardId`).
    pub acceptance_caps: ShardAcceptanceCaps,
    /// Dedicated cumulative wire-intake and retry ceilings separate from
    /// incremental storage reservation `delta_bytes`.
    pub intake_caps: ShardIntakeCaps,
}

impl ShardAdmissionOptions {
    /// Construct default [`ShardAdmissionOptions`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            shard_bounds: None,
            acceptance_caps: ShardAcceptanceCaps::unlimited(),
            intake_caps: ShardIntakeCaps::new(),
        }
    }

    /// Override the normative [`ShardBounds`] enforced during admission.
    #[must_use]
    pub const fn with_shard_bounds(mut self, bounds: ShardBounds) -> Self {
        self.shard_bounds = Some(bounds);
        self
    }

    /// Configure host-local per-shard acceptance caps.
    #[must_use]
    pub const fn with_acceptance_caps(mut self, caps: ShardAcceptanceCaps) -> Self {
        self.acceptance_caps = caps;
        self
    }

    /// Configure bounded wire-intake and retry ceilings.
    #[must_use]
    pub const fn with_intake_caps(mut self, caps: ShardIntakeCaps) -> Self {
        self.intake_caps = caps;
        self
    }

    /// Resolve effective normative [`ShardBounds`] aligned with
    /// `host_max_raw_object_bytes`.
    #[must_use]
    pub const fn effective_shard_bounds(&self, host_max_raw_object_bytes: usize) -> ShardBounds {
        match self.shard_bounds {
            Some(bounds) => bounds,
            None => ShardBounds {
                max_raw_object_bytes: host_max_raw_object_bytes,
                ..ShardBounds::DRAFT_DEFAULT
            },
        }
    }
}

/// Wire-intake, retry, and peer-fault telemetry collected across one shard
/// admission (strictly separate from incremental storage reservation
/// `delta_bytes`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShardAdmissionTelemetry {
    /// Raw bytes returned by descriptor, manifest page and object fetches,
    /// including rejected batches, plus any measured intake from failed calls.
    pub wire_bytes_received: u64,
    /// Cumulative raw wire bytes received for descriptor fetch attempts.
    pub descriptor_wire_bytes: u64,
    /// Cumulative raw wire bytes received for manifest page fetch attempts.
    pub manifest_wire_bytes: u64,
    /// Cumulative raw wire bytes received for edition object fetch attempts.
    pub object_wire_bytes: u64,
    /// External recovery metadata and symbols never count as edition objects.
    pub recovery_record_wire_bytes: u64,
    pub fragment_wire_bytes: u64,
    /// Retry slots charged across all providers. A pipeline can lose its
    /// remaining provider before a charged retry starts.
    pub total_retries: u32,
    /// Total provable peer faults observed across this admission.
    pub peer_faults: u32,
    /// Raw-byte CID hash mismatches attributed to serving peers.
    pub cid_integrity_failures: u32,
    /// Pre-CID oversized raw records attributed to serving peers.
    pub raw_record_too_large_failures: u32,
    /// Unsolicited objects outside `M(S)` rejected as peer `MalformedResponse`.
    pub unsolicited_objects_rejected: u32,
    /// Unsolicited duplicate objects (already intact locally or already
    /// accepted in this admission) rejected as peer `MalformedResponse`.
    pub duplicate_objects_rejected: u32,
    /// Logical peers penalized strictly for provable peer faults
    /// (`IntegrityMismatch`, `RawRecordTooLarge`, `MalformedResponse`).
    ///
    /// Honest peers that served CID-verified bytes exposing a publisher fault
    /// (such as a `raw_byte_length` lie or omitted child) are **never**
    /// included in this set.
    pub penalized_peers: BTreeSet<PeerId>,
}

impl ShardAdmissionTelemetry {
    pub(crate) fn record_peer_penalty(&mut self, peer: Option<PeerId>) {
        self.peer_faults = self.peer_faults.saturating_add(1);
        if let Some(peer_id) = peer {
            self.penalized_peers.insert(peer_id);
        }
    }
}

/// Durable outcome returned by [`crate::Host::admit_shard`],
/// [`crate::Host::admit_shard_with_cancel`], and [`crate::Host::repair_shard`]
/// strictly after inventory completeness, structural link-graph completeness,
/// retention metadata persistence, and [`collective_storage::LocalStore::flush`]
/// have all succeeded (ADR 0014 claims 1, 2, and 4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardAdmissionOutcome {
    /// Admitted bare [`ShardId`].
    pub shard_id: ShardId,
    /// Verified canonical [`ShardDescriptor`].
    pub descriptor: ShardDescriptor,
    /// Structural completeness witness (`CompleteCopy` or `WholeShard`).
    pub structural_report: ShardStructuralReport,
    /// Exact Stage 2 incremental storage reservation (`delta_bytes`).
    pub reserved_delta_bytes: u64,
    /// Missing-object portion of `reserved_delta_bytes`.
    pub reserved_missing_object_bytes: u64,
    /// Net in-place repair portion of `reserved_delta_bytes`
    /// (`sum(raw_byte_length.saturating_sub(corrupt_local_bytes))`).
    pub reserved_repair_object_bytes: u64,
    /// Exact net `LocalStore::put_metadata` growth portion of
    /// `reserved_delta_bytes` (descriptor + manifest pages + retention record).
    pub reserved_metadata_bytes: u64,
    /// Actual net storage bytes accepted into `LocalStore`
    /// (guaranteed `<= reserved_delta_bytes`).
    pub accepted_storage_delta_bytes: u64,
    /// Actual net edition-object bytes added to `LocalStore`.
    pub accepted_object_delta_bytes: u64,
    /// Actual net namespaced metadata bytes added to `LocalStore`.
    pub accepted_metadata_delta_bytes: u64,
    /// Owned CIDs in `M(S)` already verified intact locally (excluded from
    /// fetching at `0` incremental object bytes).
    pub deduplicated_objects: BTreeSet<Cid>,
    /// Owned CIDs in `M(S)` fetched as absent locally and stored via
    /// `LocalStore::put_object`.
    pub fetched_missing_objects: BTreeSet<Cid>,
    /// Owned CIDs in `M(S)` detected as `CorruptLocalData` and repaired in
    /// place via `LocalStore::put_object`.
    pub repaired_corrupt_objects: BTreeSet<Cid>,
    /// Always `true` on `Ok`: confirms `LocalStore::flush()` succeeded.
    pub flushed: bool,
    /// Wire-intake, retry, and peer-fault telemetry for this admission.
    pub telemetry: ShardAdmissionTelemetry,
}

/// Inspection status of a shard on this host separating ADR 0014's durable
/// retention claim from unflushed volatile writes, quarantine, and local
/// structural status.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardRetentionStatus {
    /// Shard is not retained on this host (and not quarantined).
    NotRetained,
    /// Shard is permanently quarantined due to a prior publisher fault.
    Quarantined(ShardQuarantineRecord),
    /// Shard has volatile (unflushed) retention writes in progress or pending
    /// `LocalStore::flush()` — must **never** be advertised as a durable
    /// replica.
    Unflushed,
    /// Shard has a persisted retention entry in `LocalStore`, audited against
    /// descriptor, canonical manifest, live `LocalStore` objects, and
    /// per-object `LocalStore::is_object_durable` status.
    Retained {
        /// Verified canonical descriptor.
        descriptor: Box<ShardDescriptor>,
        /// Structural completeness report over live `LocalStore`.
        structural_report: Box<ShardStructuralReport>,
        /// `true` iff every owned object in `M(S)` currently reports
        /// `LocalStore::is_object_durable == true`.
        all_objects_durable: bool,
    },
}

impl ShardRetentionStatus {
    /// Returns `true` iff this shard satisfies **both** structural
    /// completeness (ADR 0014 claim 2) **and** crash-durable retention across
    /// `LocalStore::flush()` (ADR 0014 claim 4), making it eligible to be
    /// advertised as a complete shard replica.
    #[must_use]
    pub const fn is_durable_complete_replica(&self) -> bool {
        match self {
            Self::Retained {
                structural_report,
                all_objects_durable,
                ..
            } => *all_objects_durable && structural_report.is_structurally_complete(),
            Self::NotRetained | Self::Quarantined(_) | Self::Unflushed => false,
        }
    }
}

/// Options governing [`crate::Host::release_shard_with_options`] and
/// [`crate::Host::release_shards`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardReleaseOptions {
    /// Additional unpinned root CIDs whose locally reachable subgraphs must be
    /// preserved during shard release (sharing [`crate::RetireOptions`]'s GC
    /// contract).
    pub retained_roots: Vec<Cid>,
    /// Optional normative [`ShardBounds`] override used when inspecting
    /// retained shard descriptors and manifests.
    pub shard_bounds: Option<ShardBounds>,
    /// When `true` (default), successful deliberate release also untracks the
    /// released shard(s) and records local re-admission suppression against
    /// `OP_LIST_SHARDS` and `OP_ANNOUNCE_SHARD` until explicit local opt-in.
    pub untrack_shards: bool,
}

impl Default for ShardReleaseOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl ShardReleaseOptions {
    /// Construct default [`ShardReleaseOptions`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            retained_roots: Vec::new(),
            shard_bounds: None,
            untrack_shards: true,
        }
    }

    /// Add extra unpinned root CIDs whose locally reachable objects must be
    /// preserved.
    #[must_use]
    pub fn with_retained_roots(mut self, roots: impl IntoIterator<Item = Cid>) -> Self {
        self.retained_roots.extend(roots);
        self
    }

    /// Override the [`ShardBounds`] used while decoding retained descriptors
    /// and manifests.
    #[must_use]
    pub const fn with_shard_bounds(mut self, bounds: ShardBounds) -> Self {
        self.shard_bounds = Some(bounds);
        self
    }

    /// Configure whether releasing shards also untracks them and suppresses
    /// automatic re-admission (`true`, default) or preserves existing shard
    /// tracking state (`false`).
    #[must_use]
    pub const fn with_untrack_shards(mut self, untrack: bool) -> Self {
        self.untrack_shards = untrack;
        self
    }

    pub(crate) const fn effective_shard_bounds(
        &self,
        host_max_raw_object_bytes: usize,
    ) -> ShardBounds {
        match self.shard_bounds {
            Some(bounds) => bounds,
            None => ShardBounds {
                max_raw_object_bytes: host_max_raw_object_bytes,
                ..ShardBounds::DRAFT_DEFAULT
            },
        }
    }
}

/// Durable outcome returned by [`crate::Host::release_shard`],
/// [`crate::Host::release_shard_with_options`], and
/// [`crate::Host::release_shards`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShardReleaseOutcome {
    /// Deduplicated `ShardId`s processed by this release call that were
    /// actually retained before release.
    pub released_shards: Vec<ShardId>,
    /// Canonically sorted `ShardId`s removed from `tracked_shards` when
    /// `ShardReleaseOptions::untrack_shards` is `true`.
    pub untracked_shards: Vec<ShardId>,
    /// `ShardId`s whose descriptor metadata entry was deleted.
    pub deleted_descriptor_shards: Vec<ShardId>,
    /// Manifest page CIDs deleted from `SHARD_MANIFEST_PAGES_NAMESPACE`
    /// because no surviving retained shard or active admission references them.
    pub deleted_manifest_pages: Vec<Cid>,
    /// Manifest page CIDs owned by released shard(s) that were preserved
    /// because another surviving retained shard or active admission still
    /// references them.
    pub preserved_manifest_pages: Vec<Cid>,
    /// Owned edition object CIDs deleted because no retention described by
    /// [`crate::Host::release_shards`] still references them.
    pub deleted_objects: Vec<Cid>,
    /// Owned edition object CIDs preserved due to surviving references.
    pub preserved_objects: Vec<Cid>,
    /// Exact total raw edition object bytes reclaimed by `deleted_objects`.
    pub reclaimed_object_bytes: u64,
    /// Exact total namespaced metadata bytes reclaimed across deleted
    /// retention, descriptor, and manifest-page entries.
    pub reclaimed_metadata_bytes: u64,
    /// `true` if `LocalStore::flush()` ran and committed mutations durably.
    pub flushed: bool,
}
