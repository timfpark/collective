//! Typed error hierarchy and ADR 0014 four-way fault classification for local
//! shard admission, repair, quarantine, and shared-object-safe release.

use std::fmt;

use collective_object::{Cid, EnvelopeVersion, ObjectError, ShardError, ShardId};
use collective_storage::{
    LocalStoreError, MetadataNamespace, ShardStructuralReport, ShardVerificationError,
    ShardVerificationFault,
};
use collective_transport::{PeerId, TransportError};

use crate::shard::config::{ShardAcceptanceCapKind, ShardAdmissionTelemetry};
use crate::shard::metadata::ShardQuarantineRecord;

/// Error returned by a [`crate::shard::ShardFetchSource`] call, optionally
/// identifying the serving [`PeerId`] for accurate per-admission failover and
/// fault attribution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardFetchError {
    /// Logical peer that produced this transport failure, if known.
    pub peer: Option<PeerId>,
    /// Transport-neutral failure classification.
    pub error: TransportError,
    /// Measured intake discarded before a record or batch could be returned
    /// (for example, an interrupted frame). Never includes a successful batch.
    pub received_bytes: u64,
}

impl ShardFetchError {
    /// Construct a [`ShardFetchError`] with an optional serving [`PeerId`].
    #[must_use]
    pub const fn new(peer: Option<PeerId>, error: TransportError) -> Self {
        Self {
            peer,
            error,
            received_bytes: 0,
        }
    }

    /// Construct a [`ShardFetchError`] attributed to `peer`.
    #[must_use]
    pub const fn from_peer(peer: PeerId, error: TransportError) -> Self {
        Self::new(Some(peer), error)
    }

    /// Construct a [`ShardFetchError`] with no associated [`PeerId`].
    #[must_use]
    pub const fn transport(error: TransportError) -> Self {
        Self::new(None, error)
    }

    /// Charge a failed call's known intake to the shared wire ceiling.
    #[must_use]
    pub const fn with_received_bytes(mut self, bytes: u64) -> Self {
        self.received_bytes = bytes;
        self
    }
}

impl From<TransportError> for ShardFetchError {
    fn from(error: TransportError) -> Self {
        Self::transport(error)
    }
}

impl fmt::Display for ShardFetchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.peer {
            Some(peer) => write!(f, "shard fetch error from peer {peer}: {}", self.error),
            None => write!(f, "shard fetch error: {}", self.error),
        }
    }
}

impl std::error::Error for ShardFetchError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// Compensating storage operation attempted while rolling back a failed shard
/// admission or release transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardRollbackOperation {
    /// Deleting a newly written volatile edition object.
    DeleteObject,
    /// Restoring a deleted edition object during release rollback.
    RestoreObject,
    /// Deleting a newly written volatile metadata entry.
    DeleteMetadata {
        /// Target metadata namespace.
        namespace: MetadataNamespace,
    },
    /// Restoring an overwritten or deleted metadata entry.
    RestoreMetadata {
        /// Target metadata namespace.
        namespace: MetadataNamespace,
    },
    /// Inspecting host-wide retention to determine which newly written objects
    /// or manifest pages can be safely deleted during rollback.
    InspectProtectedReferences,
}

impl fmt::Display for ShardRollbackOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DeleteObject => f.write_str("delete object"),
            Self::RestoreObject => f.write_str("restore object"),
            Self::DeleteMetadata { namespace } => {
                write!(f, "delete metadata in `{namespace}`")
            }
            Self::RestoreMetadata { namespace } => {
                write!(f, "restore metadata in `{namespace}`")
            }
            Self::InspectProtectedReferences => f.write_str("inspect protected references"),
        }
    }
}

/// Single cleanup failure encountered while rolling back uncommitted shard
/// mutations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardRollbackFailure {
    /// Human-readable identifier of the affected CID or key.
    pub target: String,
    /// Rollback operation that failed.
    pub operation: ShardRollbackOperation,
    /// Underlying [`LocalStoreError`].
    pub error: LocalStoreError,
}

impl fmt::Display for ShardRollbackFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}: {}", self.operation, self.target, self.error)
    }
}

/// Typed error returned by [`crate::Host::admit_shard`],
/// [`crate::Host::admit_shard_with_cancel`], and [`crate::Host::repair_shard`]
/// (ADR 0014).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardAdmissionError {
    /// The host has been shut down and no longer accepts shard admissions.
    ShutDown,
    /// Admission was cancelled via caller cancellation token or host shutdown.
    Cancelled {
        /// Telemetry accumulated prior to cancellation.
        telemetry: Box<ShardAdmissionTelemetry>,
    },
    /// Another concurrent admission or release transaction for `shard_id` is
    /// already in progress on this host.
    AdmissionInProgress {
        /// Conflicting `ShardId`.
        shard_id: ShardId,
    },
    /// `shard_id` was previously permanently quarantined due to a provable
    /// publisher fault (`0` peer bytes fetched, `0` storage writes).
    Quarantined {
        /// Quarantined `ShardId`.
        shard_id: ShardId,
        /// Recorded publisher fault reason.
        record: ShardQuarantineRecord,
    },
    /// A valid shard exceeded this host's local [`crate::shard::ShardAcceptanceCaps`]
    /// (local decline only — never quarantines `ShardId` and never penalizes
    /// serving peers).
    AcceptanceCapExceeded {
        /// Declined `ShardId`.
        shard_id: ShardId,
        /// Specific local acceptance cap exceeded.
        kind: ShardAcceptanceCapKind,
        /// Observed shard value.
        actual: u64,
        /// Configured host acceptance ceiling.
        limit: u64,
        /// Telemetry accumulated before declining.
        telemetry: Box<ShardAdmissionTelemetry>,
    },
    /// Manifest contained one or more non-entry owned CIDs whose CID version or
    /// hash algorithm is unsupported under active `FormatPolicy` (`PolicyGap`;
    /// never quarantines `ShardId`, never penalizes peers, never claims durable
    /// retention).
    UnverifiableOwnedObjects {
        /// Target `ShardId`.
        shard_id: ShardId,
        /// Canonically sorted unverifiable non-entry owned CIDs.
        cids: Vec<Cid>,
        /// Telemetry accumulated before stopping.
        telemetry: Box<ShardAdmissionTelemetry>,
    },
    /// Stage 4 structural audit encountered an inventory-verified owned object
    /// with an unfamiliar `envelope_version` (`UnknownChildren`; `PolicyGap` —
    /// never quarantines `ShardId`, never claims structural completeness or
    /// durable retention, and never penalizes serving peers).
    UnknownChildren {
        /// Target `ShardId`.
        shard_id: ShardId,
        /// First encountered owned CID with an unfamiliar `envelope_version`.
        at: Cid,
        /// Full structural report confirming inventory completeness alongside
        /// `UnknownChildren`.
        report: Box<ShardStructuralReport>,
        /// Telemetry accumulated during admission.
        telemetry: Box<ShardAdmissionTelemetry>,
    },
    /// Stage 4 structural audit observed missing or locally corrupted objects
    /// after Stage 3 completed (e.g. concurrent local storage bit-rot; `Local`
    /// fault — never quarantines `ShardId`).
    IncompleteAfterFetch {
        /// Target `ShardId`.
        shard_id: ShardId,
        /// Structural report detailing the local gap.
        report: Box<ShardStructuralReport>,
        /// Telemetry accumulated during admission.
        telemetry: Box<ShardAdmissionTelemetry>,
    },
    /// Descriptor, manifest, `raw_byte_length`, or Stage 4 structural
    /// verification failed.
    ///
    /// When `source.should_quarantine_shard()` is `true` (`Publisher` fault),
    /// `quarantined` is `true` and `ShardId` has been permanently quarantined
    /// without penalizing honest serving peers.
    Verification {
        /// Target `ShardId`.
        shard_id: ShardId,
        /// Underlying [`ShardVerificationError`] carrying ADR 0014 fault
        /// classification.
        source: Box<ShardVerificationError>,
        /// `true` iff `ShardId` was permanently quarantined as a publisher
        /// fault.
        quarantined: bool,
        /// `true` iff the quarantine record was also durably flushed to
        /// `LocalStore` (when `false` on `quarantined == true`, in-memory
        /// quarantine still protects this host and `quarantine_persist_error`
        /// records why persistence failed, e.g. `CapacityExceeded` at 100%).
        quarantine_persisted: bool,
        /// Optional `LocalStoreError` if durable quarantine persistence failed.
        quarantine_persist_error: Option<Box<LocalStoreError>>,
        /// Telemetry accumulated prior to failure (honest peers serving
        /// CID-verified publisher-fault bytes are excluded from
        /// `penalized_peers`).
        telemetry: Box<ShardAdmissionTelemetry>,
    },
    /// Dedicated cumulative wire-intake ceiling (`max_total_wire_bytes`) was
    /// exceeded across fetch attempts (strictly separate from `delta_bytes`;
    /// never quarantines `ShardId`).
    WireIntakeBudgetExceeded {
        /// Target `ShardId`.
        shard_id: ShardId,
        /// Cumulative raw wire bytes received including the offending frame.
        received_bytes: u64,
        /// Configured `max_total_wire_bytes` ceiling.
        limit_bytes: u64,
        /// Telemetry including any penalized corrupt peers.
        telemetry: Box<ShardAdmissionTelemetry>,
    },
    /// Bounded retry ceiling was exhausted while fetching descriptor, manifest
    /// pages, or owned objects after transport errors, peer CID mismatches,
    /// oversized frames, or unsolicited/duplicate object responses (never
    /// quarantines `ShardId`).
    PeerFetchExhausted {
        /// Target `ShardId`.
        shard_id: ShardId,
        /// Last transport-level fetch error observed, if any.
        last_fetch_error: Option<Box<ShardFetchError>>,
        /// Last peer-attributed [`ShardError`] observed, if any.
        last_shard_error: Option<Box<ShardError>>,
        /// Telemetry including all penalized peers and retry counts.
        telemetry: Box<ShardAdmissionTelemetry>,
    },
    /// A `LocalStore` operation (including incremental `delta_bytes`
    /// `CapacityExceeded`, I/O error, or failed `flush()`) aborted admission and
    /// all uncommitted volatile writes were rolled back cleanly (never
    /// quarantines `ShardId`).
    LocalStore {
        /// Target `ShardId`.
        shard_id: ShardId,
        /// Underlying [`LocalStoreError`].
        source: LocalStoreError,
        /// Telemetry accumulated prior to failure.
        telemetry: Box<ShardAdmissionTelemetry>,
    },
    /// Admission failed and one or more compensating rollback steps also
    /// failed.
    IncompleteRollback {
        /// Target `ShardId`.
        shard_id: ShardId,
        /// Primary admission failure that triggered rollback.
        source: Box<Self>,
        /// Rollback cleanup failures encountered.
        cleanup_errors: Vec<ShardRollbackFailure>,
    },
}

impl ShardAdmissionError {
    /// Classify this admission failure into ADR 0014's four-way fault model.
    #[must_use]
    pub fn fault_attribution(&self) -> ShardVerificationFault {
        match self {
            Self::ShutDown
            | Self::Cancelled { .. }
            | Self::AdmissionInProgress { .. }
            | Self::AcceptanceCapExceeded { .. }
            | Self::IncompleteAfterFetch { .. }
            | Self::LocalStore { .. } => ShardVerificationFault::Local,
            Self::Quarantined { .. } => ShardVerificationFault::Publisher,
            Self::UnverifiableOwnedObjects { .. } | Self::UnknownChildren { .. } => {
                ShardVerificationFault::PolicyGap
            }
            Self::Verification { source, .. } => source.fault_attribution(),
            Self::WireIntakeBudgetExceeded { .. } | Self::PeerFetchExhausted { .. } => {
                ShardVerificationFault::Peer
            }
            Self::IncompleteRollback { source, .. } => source.fault_attribution(),
        }
    }

    /// Return `true` iff this failure resulted from (or encountered) permanent
    /// publisher-fault quarantine of `ShardId`.
    #[must_use]
    pub fn is_quarantined(&self) -> bool {
        match self {
            Self::Quarantined { .. } => true,
            Self::Verification { quarantined, .. } => *quarantined,
            Self::IncompleteRollback { source, .. } => source.is_quarantined(),
            _ => false,
        }
    }

    /// Borrow accumulated admission telemetry when available.
    #[must_use]
    pub fn telemetry(&self) -> Option<&ShardAdmissionTelemetry> {
        match self {
            Self::ShutDown | Self::AdmissionInProgress { .. } | Self::Quarantined { .. } => None,
            Self::Cancelled { telemetry }
            | Self::AcceptanceCapExceeded { telemetry, .. }
            | Self::UnverifiableOwnedObjects { telemetry, .. }
            | Self::UnknownChildren { telemetry, .. }
            | Self::IncompleteAfterFetch { telemetry, .. }
            | Self::Verification { telemetry, .. }
            | Self::WireIntakeBudgetExceeded { telemetry, .. }
            | Self::PeerFetchExhausted { telemetry, .. }
            | Self::LocalStore { telemetry, .. } => Some(telemetry.as_ref()),
            Self::IncompleteRollback { source, .. } => source.telemetry(),
        }
    }

    pub(crate) fn cancelled(telemetry: ShardAdmissionTelemetry) -> Self {
        Self::Cancelled {
            telemetry: Box::new(telemetry),
        }
    }

    pub(crate) fn local_store(
        shard_id: &ShardId,
        source: LocalStoreError,
        telemetry: ShardAdmissionTelemetry,
    ) -> Self {
        Self::LocalStore {
            shard_id: shard_id.clone(),
            source,
            telemetry: Box::new(telemetry),
        }
    }

    pub(crate) fn acceptance_cap_exceeded(
        shard_id: &ShardId,
        kind: ShardAcceptanceCapKind,
        actual: u64,
        limit: u64,
        telemetry: ShardAdmissionTelemetry,
    ) -> Self {
        Self::AcceptanceCapExceeded {
            shard_id: shard_id.clone(),
            kind,
            actual,
            limit,
            telemetry: Box::new(telemetry),
        }
    }

    pub(crate) fn unquarantined_verification(
        shard_id: &ShardId,
        source: ShardVerificationError,
        telemetry: ShardAdmissionTelemetry,
    ) -> Self {
        Self::Verification {
            shard_id: shard_id.clone(),
            source: Box::new(source),
            quarantined: false,
            quarantine_persisted: false,
            quarantine_persist_error: None,
            telemetry: Box::new(telemetry),
        }
    }

    pub(crate) fn peer_fetch_exhausted(
        shard_id: &ShardId,
        last_fetch_error: Option<ShardFetchError>,
        last_shard_error: Option<ShardError>,
        telemetry: ShardAdmissionTelemetry,
    ) -> Self {
        Self::PeerFetchExhausted {
            shard_id: shard_id.clone(),
            last_fetch_error: last_fetch_error.map(Box::new),
            last_shard_error: last_shard_error.map(Box::new),
            telemetry: Box::new(telemetry),
        }
    }
}

impl fmt::Display for ShardAdmissionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShutDown => f.write_str("cannot admit shard: host is shut down"),
            Self::Cancelled { .. } => f.write_str("shard admission cancelled"),
            Self::AdmissionInProgress { shard_id } => {
                write!(f, "shard {shard_id} admission is already in progress")
            }
            Self::Quarantined { shard_id, record } => write!(
                f,
                "shard {shard_id} is permanently quarantined (reason: {:?})",
                record.reason
            ),
            Self::AcceptanceCapExceeded {
                shard_id,
                kind,
                actual,
                limit,
                ..
            } => write!(
                f,
                "shard {shard_id} declined by local host acceptance cap on {kind}: {actual} > {limit}"
            ),
            Self::UnverifiableOwnedObjects { shard_id, cids, .. } => write!(
                f,
                "shard {shard_id} contains {} unverifiable non-entry owned CID(s) under active policy",
                cids.len()
            ),
            Self::UnknownChildren { shard_id, at, .. } => write!(
                f,
                "shard {shard_id} has unfamiliar envelope version at owned object {at} (UnknownChildren; not quarantined)"
            ),
            Self::IncompleteAfterFetch { shard_id, .. } => write!(
                f,
                "shard {shard_id} remained incomplete during structural audit after fetch"
            ),
            Self::Verification {
                shard_id,
                source,
                quarantined,
                ..
            } => {
                if *quarantined {
                    write!(
                        f,
                        "shard {shard_id} failed verification and was permanently quarantined: {source}"
                    )
                } else {
                    write!(f, "shard {shard_id} failed verification: {source}")
                }
            }
            Self::WireIntakeBudgetExceeded {
                shard_id,
                received_bytes,
                limit_bytes,
                ..
            } => write!(
                f,
                "shard {shard_id} exceeded wire intake budget: {received_bytes} > {limit_bytes} bytes"
            ),
            Self::PeerFetchExhausted {
                shard_id,
                last_fetch_error,
                last_shard_error,
                ..
            } => match (last_shard_error, last_fetch_error) {
                (Some(se), _) => {
                    write!(f, "shard {shard_id} peer fetch retries exhausted: {se}")
                }
                (None, Some(fe)) => {
                    write!(f, "shard {shard_id} peer fetch retries exhausted: {fe}")
                }
                (None, None) => write!(f, "shard {shard_id} peer fetch retries exhausted"),
            },
            Self::LocalStore {
                shard_id, source, ..
            } => write!(
                f,
                "local store error while admitting shard {shard_id}: {source}"
            ),
            Self::IncompleteRollback {
                shard_id,
                source,
                cleanup_errors,
            } => write!(
                f,
                "shard {shard_id} admission failed ({source}); rollback incomplete with {} cleanup failure(s)",
                cleanup_errors.len()
            ),
        }
    }
}

impl std::error::Error for ShardAdmissionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Verification { source, .. } => Some(source.as_ref()),
            Self::LocalStore { source, .. } => Some(source),
            Self::PeerFetchExhausted {
                last_fetch_error,
                last_shard_error,
                ..
            } => {
                if let Some(se) = last_shard_error {
                    Some(se.as_ref())
                } else if let Some(fe) = last_fetch_error {
                    Some(fe.as_ref())
                } else {
                    None
                }
            }
            Self::IncompleteRollback { source, .. } => Some(source.as_ref()),
            _ => None,
        }
    }
}

/// Typed error returned by [`crate::Host::release_shard`],
/// [`crate::Host::release_shard_with_options`], and
/// [`crate::Host::release_shards`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardReleaseError {
    /// Host is shut down.
    ShutDown,
    /// Target shard currently has an active concurrent admission in flight.
    AdmissionInProgress {
        /// Active `ShardId`.
        shard_id: ShardId,
    },
    /// Retained shard metadata (descriptor, manifest page, or retention entry)
    /// is corrupt or invalid; failing closed to prevent deleting shared
    /// objects.
    CorruptShardMetadata {
        /// Affected `ShardId`.
        shard_id: ShardId,
        /// Human-readable diagnostic.
        detail: String,
    },
    /// Surviving retained shard is missing its descriptor or a manifest page
    /// locally; failing closed rather than risking deleting its owned objects.
    UnavailableRetainedShardMetadata {
        /// Surviving retained `ShardId`.
        shard_id: ShardId,
        /// Missing descriptor `ShardId` (as `Cid`) or manifest page `Cid`.
        missing_cid: Cid,
    },
    /// A surviving pinned or explicitly retained root (or reachable descendant)
    /// has an unfamiliar `envelope_version`; failing closed per ADR 0003/0009.
    UnknownRetainedChildren {
        /// Offending retained object CID.
        at: Cid,
        /// Unfamiliar envelope version.
        version: EnvelopeVersion,
    },
    /// A surviving pinned or explicitly retained root (or reachable descendant)
    /// is unavailable locally; failing closed rather than risking deleting
    /// shared descendants.
    UnavailableRetainedObject {
        /// Missing retained object CID.
        at: Cid,
    },
    /// A surviving pinned or explicitly retained root (or reachable child CID)
    /// is unverifiable under active `FormatPolicy`; failing closed.
    UnverifiableRetainedCid {
        /// Unverifiable retained CID.
        at: Cid,
        /// Underlying [`ObjectError`].
        source: ObjectError,
    },
    /// A locally held object reachable from a surviving retained root failed
    /// canonical envelope validation.
    RetainedObjectInvalid {
        /// Invalid object CID.
        cid: Cid,
        /// Underlying [`ObjectError`].
        source: ObjectError,
    },
    /// Underlying `LocalStore` failure with clean rollback.
    LocalStore(LocalStoreError),
    /// Underlying `LocalStore` failure and one or more rollback steps failed.
    IncompleteRollback {
        /// Original `LocalStoreError`.
        source: LocalStoreError,
        /// Rollback failures encountered.
        cleanup_errors: Vec<ShardRollbackFailure>,
    },
}

impl ShardReleaseError {
    /// Return `true` if rollback left partial deletions behind.
    #[must_use]
    pub const fn is_incomplete_rollback(&self) -> bool {
        matches!(self, Self::IncompleteRollback { .. })
    }
}

impl From<LocalStoreError> for ShardReleaseError {
    fn from(err: LocalStoreError) -> Self {
        Self::LocalStore(err)
    }
}

impl fmt::Display for ShardReleaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShutDown => f.write_str("cannot release shard: host is shut down"),
            Self::AdmissionInProgress { shard_id } => {
                write!(
                    f,
                    "cannot release shard {shard_id}: admission is currently in progress"
                )
            }
            Self::CorruptShardMetadata { shard_id, detail } => write!(
                f,
                "cannot safely release shard: retained shard {shard_id} metadata is corrupt ({detail})"
            ),
            Self::UnavailableRetainedShardMetadata {
                shard_id,
                missing_cid,
            } => write!(
                f,
                "cannot safely release shard: surviving retained shard {shard_id} is missing metadata {missing_cid}"
            ),
            Self::UnknownRetainedChildren { at, version } => write!(
                f,
                "cannot safely release shard: retained object {at} has unfamiliar envelope version 0x{:02x}",
                version.as_u8()
            ),
            Self::UnavailableRetainedObject { at } => write!(
                f,
                "cannot safely release shard: retained object {at} is unavailable locally"
            ),
            Self::UnverifiableRetainedCid { at, source } => write!(
                f,
                "cannot safely release shard: retained CID {at} is unverifiable: {source}"
            ),
            Self::RetainedObjectInvalid { cid, source } => write!(
                f,
                "cannot safely release shard: retained object {cid} is invalid: {source}"
            ),
            Self::LocalStore(err) => write!(f, "local store error while releasing shard: {err}"),
            Self::IncompleteRollback {
                source,
                cleanup_errors,
            } => write!(
                f,
                "local store error while releasing shard ({source}); rollback incomplete with {} cleanup failure(s)",
                cleanup_errors.len()
            ),
        }
    }
}

impl std::error::Error for ShardReleaseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::UnverifiableRetainedCid { source, .. }
            | Self::RetainedObjectInvalid { source, .. } => Some(source),
            Self::LocalStore(err) | Self::IncompleteRollback { source: err, .. } => Some(err),
            _ => None,
        }
    }
}
