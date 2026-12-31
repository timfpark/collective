//! Host-local namespaced metadata layout, canonical local shard retention and
//! quarantine records, and exact net `LocalStore::put_metadata` byte delta
//! calculations (ADR 0004, ADR 0005, ADR 0008, ADR 0014).
//!
//! All shard descriptors, manifest pages, retention records, and durable
//! quarantine entries live strictly in explicitly namespaced mutable host-local
//! metadata inside [`LocalStore`] — never inside immutable edition objects.

use std::sync::Arc;

use collective_object::{ShardError, ShardId};
use collective_storage::{
    LocalStore, LocalStoreError, MetadataNamespace, ShardVerificationError, metadata_entry_bytes,
};

/// `LocalStore` metadata namespace holding raw canonical `ShardDescriptor`
/// bytes keyed by canonical `ShardId` bytes.
pub const SHARD_DESCRIPTORS_NAMESPACE: MetadataNamespace =
    MetadataNamespace::from_static("shard.descriptors");

/// `LocalStore` metadata namespace holding raw canonical `ManifestPage` bytes
/// keyed by canonical page `Cid` bytes.
pub const SHARD_MANIFEST_PAGES_NAMESPACE: MetadataNamespace =
    MetadataNamespace::from_static("shard.manifest_pages");

/// `LocalStore` metadata namespace holding durable local shard-retention
/// records keyed by canonical `ShardId` bytes (written only after Stage 4
/// structural verification succeeds and durable only after `LocalStore::flush`).
pub const SHARD_RETENTION_NAMESPACE: MetadataNamespace =
    MetadataNamespace::from_static("shard.retained");

/// `LocalStore` metadata namespace holding permanent host-local publisher-fault
/// `ShardId` quarantine records keyed by canonical `ShardId` bytes.
pub const SHARD_QUARANTINE_NAMESPACE: MetadataNamespace =
    MetadataNamespace::from_static("shard.quarantine");

/// Draft host-local version byte for [`RetainedShardRecord`] (`0x80..=0xFE`).
pub const RETAINED_SHARD_RECORD_VERSION_DRAFT_V1: u8 = 0x81;

/// Fixed canonical encoded length in bytes of [`RetainedShardRecord`].
///
/// Constant size guarantees exact pre-reservation metadata byte accounting in
/// Stage 2 before Stage 4 writes the retention entry.
pub const RETAINED_SHARD_RECORD_LEN: usize = 2;

/// Draft host-local version byte for [`ShardQuarantineRecord`] (`0x80..=0xFE`).
pub const QUARANTINE_RECORD_VERSION_DRAFT_V1: u8 = 0x81;

/// Fixed canonical encoded length in bytes of [`ShardQuarantineRecord`].
pub const QUARANTINE_RECORD_LEN: usize = 2;

/// Structural completeness classification recorded in a durable
/// [`RetainedShardRecord`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum RetainedShardKind {
    /// Structurally complete shard with zero `stop_boundaries`.
    CompleteCopy = 0x01,
    /// Structurally complete shard with one or more verified `stop_boundaries`.
    WholeShard = 0x02,
}

impl RetainedShardKind {
    /// Encode as a canonical wire byte.
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    /// Decode from a canonical wire byte.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            0x01 => Some(Self::CompleteCopy),
            0x02 => Some(Self::WholeShard),
            _ => None,
        }
    }
}

/// Compact canonical host-local shard retention record persisted under
/// [`SHARD_RETENTION_NAMESPACE`] only after structural verification passes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RetainedShardRecord {
    /// Host-local retention record format version.
    pub record_version: u8,
    /// Verified structural cut kind (`CompleteCopy` vs `WholeShard`).
    pub kind: RetainedShardKind,
}

impl RetainedShardRecord {
    /// Construct a draft v1 [`RetainedShardRecord`].
    #[must_use]
    pub const fn new(kind: RetainedShardKind) -> Self {
        Self {
            record_version: RETAINED_SHARD_RECORD_VERSION_DRAFT_V1,
            kind,
        }
    }

    /// Encode this record into its exact fixed-length canonical byte form.
    #[must_use]
    pub const fn encode(self) -> [u8; RETAINED_SHARD_RECORD_LEN] {
        [self.record_version, self.kind.as_u8()]
    }

    /// Decode a canonical [`RetainedShardRecord`] from local metadata bytes.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError::CorruptLocalData`] on wrong length, unknown
    /// version, or unknown kind byte.
    pub fn decode(bytes: &[u8]) -> Result<Self, LocalStoreError> {
        if bytes.len() != RETAINED_SHARD_RECORD_LEN {
            return Err(LocalStoreError::CorruptLocalData(format!(
                "invalid retained shard record length: expected {RETAINED_SHARD_RECORD_LEN}, found {}",
                bytes.len()
            )));
        }
        let version = bytes[0];
        if version != RETAINED_SHARD_RECORD_VERSION_DRAFT_V1 {
            return Err(LocalStoreError::CorruptLocalData(format!(
                "unsupported retained shard record version 0x{version:02x}"
            )));
        }
        let kind = RetainedShardKind::from_u8(bytes[1]).ok_or_else(|| {
            LocalStoreError::CorruptLocalData(format!(
                "invalid retained shard kind byte 0x{:02x}",
                bytes[1]
            ))
        })?;
        Ok(Self {
            record_version: version,
            kind,
        })
    }
}

/// Specific post-CID publisher fault reason recorded when permanently
/// quarantining a [`ShardId`] (ADR 0014).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum ShardQuarantineReason {
    /// Post-CID descriptor framing or record-kind violation.
    MalformedDescriptor = 0x01,
    /// Post-CID descriptor invariants, ordering, overlap, or normative bounds
    /// violation.
    DescriptorInvariants = 0x02,
    /// Post-CID manifest page framing, canonical tree layout, or traversal
    /// bounds violation.
    InvalidManifestLayoutOrBounds = 0x03,
    /// Post-CID manifest entry ordering, key-range, membership, subtotal, or
    /// arithmetic overflow violation.
    ManifestTotalsOrOrderMismatch = 0x04,
    /// Post-CID `raw_byte_length` contradiction between manifest entry and
    /// CID-verified edition object bytes (detected locally or pre-storage).
    EntryByteLengthMismatch = 0x05,
    /// Post-CID owned object failed canonical `ObjectEnvelope` decoding or
    /// `ObjectBounds` validation.
    MalformedObjectEnvelope = 0x06,
    /// Induced visible-link subgraph on `M(S)` contains a directed cycle.
    InternalCycle = 0x07,
    /// Declared `entry_root` received an internal link from another member of
    /// `M(S)`.
    RedundantEntryRoot = 0x08,
    /// Owned object linked to a required child absent from both `M(S)` and
    /// `stop_boundaries`.
    OmittedChild = 0x09,
    /// One or more members of `M(S)` were unreachable from `entry_roots`.
    UnreachableManifestMembers = 0x0A,
    /// One or more declared `stop_boundaries` were never referenced by `M(S)`.
    DeadStopBoundaries = 0x0B,
}

impl ShardQuarantineReason {
    /// Encode as a canonical wire byte.
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    /// Decode from a canonical wire byte.
    #[must_use]
    pub const fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            0x01 => Some(Self::MalformedDescriptor),
            0x02 => Some(Self::DescriptorInvariants),
            0x03 => Some(Self::InvalidManifestLayoutOrBounds),
            0x04 => Some(Self::ManifestTotalsOrOrderMismatch),
            0x05 => Some(Self::EntryByteLengthMismatch),
            0x06 => Some(Self::MalformedObjectEnvelope),
            0x07 => Some(Self::InternalCycle),
            0x08 => Some(Self::RedundantEntryRoot),
            0x09 => Some(Self::OmittedChild),
            0x0A => Some(Self::UnreachableManifestMembers),
            0x0B => Some(Self::DeadStopBoundaries),
            _ => None,
        }
    }

    /// Map a [`ShardError`] to a quarantine reason iff it is a `Publisher`
    /// fault (`None` for `Peer` and `PolicyGap` faults).
    #[must_use]
    pub const fn from_shard_error(err: &ShardError, is_descriptor_stage: bool) -> Option<Self> {
        if !err.is_publisher_fault() {
            return None;
        }
        Some(match err {
            ShardError::MalformedEncoding { .. } | ShardError::UnexpectedRecordKind { .. } => {
                if is_descriptor_stage {
                    Self::MalformedDescriptor
                } else {
                    Self::InvalidManifestLayoutOrBounds
                }
            }
            ShardError::EmptyEntryRoots | ShardError::BoundaryOverlap { .. } => {
                if is_descriptor_stage {
                    Self::DescriptorInvariants
                } else {
                    Self::ManifestTotalsOrOrderMismatch
                }
            }
            ShardError::BoundsExceeded { .. } | ShardError::NonCanonicalLayout { .. } => {
                if is_descriptor_stage {
                    Self::DescriptorInvariants
                } else {
                    Self::InvalidManifestLayoutOrBounds
                }
            }
            ShardError::EntryByteLengthMismatch { .. } => Self::EntryByteLengthMismatch,
            ShardError::UnsortedOrDuplicateCids { .. }
            | ShardError::MissingEntryRoot { .. }
            | ShardError::ZeroEntryByteLength { .. }
            | ShardError::InvalidKeyRange { .. }
            | ShardError::OverlappingOrUnsortedChildRanges { .. }
            | ShardError::ChildKeyRangeMismatch { .. }
            | ShardError::SubtotalMismatch { .. }
            | ShardError::InvalidTotals { .. }
            | ShardError::ArithmeticOverflow { .. } => {
                if is_descriptor_stage {
                    Self::DescriptorInvariants
                } else {
                    Self::ManifestTotalsOrOrderMismatch
                }
            }
            // Non-publisher faults already returned None above.
            ShardError::IntegrityMismatch { .. }
            | ShardError::RawRecordTooLarge { .. }
            | ShardError::UnsupportedCidVersion { .. }
            | ShardError::UnsupportedHashAlgorithm { .. }
            | ShardError::UnsupportedDescriptorVersion { .. } => return None,
        })
    }

    /// Map a [`ShardVerificationError`] to a quarantine reason iff it is a
    /// `Publisher` fault (`None` for `Local`, `Peer`, and `PolicyGap` faults).
    #[must_use]
    pub const fn from_verification_error(err: &ShardVerificationError) -> Option<Self> {
        match err {
            ShardVerificationError::Shard(shard_err) => Self::from_shard_error(shard_err, false),
            ShardVerificationError::LocalStore(_)
            | ShardVerificationError::InventoryDescriptorMismatch { .. } => None,
            ShardVerificationError::MalformedObjectEnvelope { .. } => {
                Some(Self::MalformedObjectEnvelope)
            }
            ShardVerificationError::InternalCycle { .. } => Some(Self::InternalCycle),
            ShardVerificationError::RedundantEntryRoot { .. } => Some(Self::RedundantEntryRoot),
            ShardVerificationError::OmittedChild { .. } => Some(Self::OmittedChild),
            ShardVerificationError::UnreachableManifestMembers { .. } => {
                Some(Self::UnreachableManifestMembers)
            }
            ShardVerificationError::DeadStopBoundaries { .. } => Some(Self::DeadStopBoundaries),
        }
    }
}

/// Compact canonical host-local quarantine record persisted under
/// [`SHARD_QUARANTINE_NAMESPACE`] when a [`ShardId`] is permanently rejected
/// due to a provable publisher fault (ADR 0014).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ShardQuarantineRecord {
    /// Host-local quarantine record format version.
    pub record_version: u8,
    /// Specific post-CID publisher fault that triggered permanent quarantine.
    pub reason: ShardQuarantineReason,
}

impl ShardQuarantineRecord {
    /// Construct a draft v1 [`ShardQuarantineRecord`].
    #[must_use]
    pub const fn new(reason: ShardQuarantineReason) -> Self {
        Self {
            record_version: QUARANTINE_RECORD_VERSION_DRAFT_V1,
            reason,
        }
    }

    /// Encode this quarantine record into its fixed-length canonical bytes.
    #[must_use]
    pub const fn encode(self) -> [u8; QUARANTINE_RECORD_LEN] {
        [self.record_version, self.reason.as_u8()]
    }

    /// Decode a canonical [`ShardQuarantineRecord`] from local metadata bytes.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError::CorruptLocalData`] on wrong length, unknown
    /// version, or unknown reason byte.
    pub fn decode(bytes: &[u8]) -> Result<Self, LocalStoreError> {
        if bytes.len() != QUARANTINE_RECORD_LEN {
            return Err(LocalStoreError::CorruptLocalData(format!(
                "invalid shard quarantine record length: expected {QUARANTINE_RECORD_LEN}, found {}",
                bytes.len()
            )));
        }
        let version = bytes[0];
        if version != QUARANTINE_RECORD_VERSION_DRAFT_V1 {
            return Err(LocalStoreError::CorruptLocalData(format!(
                "unsupported shard quarantine record version 0x{version:02x}"
            )));
        }
        let reason = ShardQuarantineReason::from_u8(bytes[1]).ok_or_else(|| {
            LocalStoreError::CorruptLocalData(format!(
                "invalid shard quarantine reason byte 0x{:02x}",
                bytes[1]
            ))
        })?;
        Ok(Self {
            record_version: version,
            reason,
        })
    }
}

/// Precomputed exact metadata write plan for a single `(namespace, key, value)`
/// entry, capturing whether an identical entry already exists and the exact
/// incremental byte growth charged by [`LocalStore::put_metadata`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MetadataWritePlan {
    /// `true` when the store already holds an intact byte-identical value
    /// under `(namespace, key)` so no write and `0` net bytes are needed.
    pub(crate) already_identical: bool,
    /// Exact incremental byte growth (`0` when identical, shrinking, or
    /// replacing a corrupt entry of equal or greater charged size;
    /// `new_bytes - old_bytes` when growing; `new_bytes` when absent or when a
    /// corrupt entry has no readable charged size).
    pub(crate) net_growth_bytes: u64,
    /// Previous intact value for rollback restoration if overwritten.
    pub(crate) existing_value: Option<Arc<[u8]>>,
    /// `true` when `get_metadata` surfaced `CorruptLocalData` for this key.
    pub(crate) existed_corrupt: bool,
}

/// Compute the exact net `LocalStore::put_metadata` byte growth for writing
/// `new_value` under `(namespace, key)` (ADR 0008, ADR 0014).
pub(crate) async fn plan_metadata_write(
    store: &dyn LocalStore,
    namespace: &MetadataNamespace,
    key: &[u8],
    new_value: &[u8],
) -> Result<MetadataWritePlan, LocalStoreError> {
    let new_bytes = metadata_entry_bytes(namespace, key, new_value)?;
    match store.get_metadata(namespace, key).await {
        Ok(Some(existing)) => {
            if existing.as_ref() == new_value {
                Ok(MetadataWritePlan {
                    already_identical: true,
                    net_growth_bytes: 0,
                    existing_value: Some(existing),
                    existed_corrupt: false,
                })
            } else {
                let old_bytes = metadata_entry_bytes(namespace, key, &existing)?;
                Ok(MetadataWritePlan {
                    already_identical: false,
                    net_growth_bytes: new_bytes.saturating_sub(old_bytes),
                    existing_value: Some(existing),
                    existed_corrupt: false,
                })
            }
        }
        Ok(None) => Ok(MetadataWritePlan {
            already_identical: false,
            net_growth_bytes: new_bytes,
            existing_value: None,
            existed_corrupt: false,
        }),
        Err(LocalStoreError::CorruptLocalData(_)) => {
            let old_bytes = match store.metadata_size(namespace, key).await {
                Ok(Some(sz)) => sz,
                Ok(None) | Err(LocalStoreError::CorruptLocalData(_)) => 0,
                Err(err) => return Err(err),
            };
            Ok(MetadataWritePlan {
                already_identical: false,
                net_growth_bytes: new_bytes.saturating_sub(old_bytes),
                existing_value: None,
                existed_corrupt: true,
            })
        }
        Err(err) => Err(err),
    }
}

/// Decode a canonical `ShardId` metadata key stored under a shard namespace.
pub(crate) fn decode_shard_id_key(key: &[u8]) -> Result<ShardId, LocalStoreError> {
    ShardId::from_canonical_bytes(key).map_err(|err| {
        LocalStoreError::CorruptLocalData(format!("corrupt shard metadata key: {err}"))
    })
}
