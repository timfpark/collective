//! Typed error hierarchy and peer-vs-publisher-vs-policy fault classification
//! for shard descriptors and canonical paged Merkle manifests (ADR 0014).

use core::fmt;

use crate::cid::{Cid, CidVersion, HashAlgorithm};
use crate::error::LinkOrderViolation;
use crate::shard::types::{ShardDescriptorVersion, ShardRecordKind};

/// Three-way fault classification for shard descriptor and Merkle manifest
/// verification (ADR 0009, ADR 0012, ADR 0014).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ShardFaultAttribution {
    /// Step 1 failure on unverified raw bytes: either the raw record exceeded
    /// its normative size cap before hashing ([`ShardError::RawRecordTooLarge`])
    /// or its cryptographic digest disagreed with the requested CID
    /// ([`ShardError::IntegrityMismatch`]). Blames the serving **peer** —
    /// discard bytes and retry another peer without quarantining `ShardId`.
    Peer,
    /// This host or active [`crate::FormatPolicy`] does not support a required
    /// CID version, hash algorithm, or `descriptor_version`. Neither the
    /// serving peer nor the publisher is at fault; do not penalize peers and
    /// do not quarantine `ShardId`.
    PolicyGap,
    /// Raw bytes passed CID verification, so the serving peer delivered the
    /// exact requested bytes; failure violates canonical wire encoding,
    /// `descriptor_version` layout, traversal bounds, ordering, membership,
    /// key ranges, subtotals, or arithmetic bounds. Blames the shard
    /// **publisher** — permanently quarantine `ShardId` without penalizing
    /// honest serving peers.
    Publisher,
}

impl fmt::Display for ShardFaultAttribution {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Peer => f.write_str("peer"),
            Self::PolicyGap => f.write_str("policy_gap"),
            Self::Publisher => f.write_str("publisher"),
        }
    }
}

/// Reason a `descriptor_version` identifier was rejected under policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum UnsupportedVersionReason {
    /// This build does not recognize or implement the descriptor version.
    Unknown,
    /// The version is in the unstable/draft namespace (`0x80..=0xFE`) and
    /// rejected under [`crate::FormatPolicy::DurableOnly`].
    DraftNotAllowed,
}

/// Specific normative shard or manifest bound that was exceeded.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ShardBoundKind {
    /// Raw encoded `ShardDescriptor` byte length.
    DescriptorBytes,
    /// Number of `entry_roots` in a `ShardDescriptor`.
    EntryRootCount,
    /// Number of `stop_boundaries` in a `ShardDescriptor`.
    StopBoundaryCount,
    /// Raw stored byte length of a single edition object.
    RawObjectBytes,
    /// Raw encoded byte length of a single manifest page.
    ManifestPageBytes,
    /// Merkle manifest tree depth (0 = single-leaf fast path).
    ManifestDepth,
    /// Total number of manifest pages across the manifest tree.
    ManifestPageCount,
    /// Cumulative raw byte length across all manifest pages.
    ManifestMetadataBytes,
}

impl fmt::Display for ShardBoundKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DescriptorBytes => f.write_str("shard descriptor bytes"),
            Self::EntryRootCount => f.write_str("shard entry_roots count"),
            Self::StopBoundaryCount => f.write_str("shard stop_boundaries count"),
            Self::RawObjectBytes => f.write_str("raw object bytes"),
            Self::ManifestPageBytes => f.write_str("manifest page bytes"),
            Self::ManifestDepth => f.write_str("manifest tree depth"),
            Self::ManifestPageCount => f.write_str("manifest page count"),
            Self::ManifestMetadataBytes => f.write_str("manifest metadata bytes"),
        }
    }
}

/// Which sorted bare-CID list violated strict canonical ascending order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ShardCidListField {
    /// `ShardDescriptor.entry_roots`.
    EntryRoots,
    /// `ShardDescriptor.stop_boundaries`.
    StopBoundaries,
    /// `ManifestLeafPage.entries` (`object_cid` ordering).
    ManifestEntries,
}

impl fmt::Display for ShardCidListField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EntryRoots => f.write_str("entry_roots"),
            Self::StopBoundaries => f.write_str("stop_boundaries"),
            Self::ManifestEntries => f.write_str("manifest entries"),
        }
    }
}

/// Which checked arithmetic accumulation overflowed `u64`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ShardOverflowField {
    /// Summing `subtree_object_count` across internal page children.
    SubtreeObjectCount,
    /// Summing `subtree_total_bytes` across internal page children.
    SubtreeTotalBytes,
    /// Summing `raw_byte_length` across leaf entries.
    LeafTotalBytes,
    /// Summing cumulative manifest metadata bytes across pages.
    ManifestMetadataBytes,
}

impl fmt::Display for ShardOverflowField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SubtreeObjectCount => f.write_str("subtree_object_count"),
            Self::SubtreeTotalBytes => f.write_str("subtree_total_bytes"),
            Self::LeafTotalBytes => f.write_str("leaf raw_byte_length sum"),
            Self::ManifestMetadataBytes => f.write_str("manifest metadata bytes"),
        }
    }
}

/// Specific `descriptor_version` canonical Merkle manifest layout violation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ShardLayoutViolation {
    /// A simulator layout cannot form nonempty leaves and non-unary levels.
    InvalidParameters { detail: &'static str },
    /// `total_objects` fits in one leaf page (single-leaf fast path), yet
    /// `manifest_root` points to an internal page instead of a direct leaf.
    WrappedSingleLeaf,
    /// `total_objects` requires a multi-page tree, yet `manifest_root` points
    /// to a leaf page.
    ExpectedInternalRoot { expected_depth: u8 },
    /// A child page had the wrong record kind for its canonical tree level
    /// (non-uniform tree shape).
    UnexpectedPageKind {
        expected_level: u8,
        actual_kind: ShardRecordKind,
    },
    /// An internal page declared a `tree_level` that disagrees with its
    /// canonical height above leaves (including `tree_level == 0`).
    UnexpectedTreeLevel { expected: u8, actual: u8 },
    /// A manifest page contained zero entries or zero children.
    EmptyPage,
    /// An internal manifest page contained only one child (canonical balanced
    /// layout forbids unary internal pages).
    UnaryInternalPage,
    /// A leaf page exceeded the `descriptor_version` canonical leaf capacity.
    LeafExceedsCapacity { actual: usize, limit: usize },
    /// An internal page exceeded the `descriptor_version` canonical fanout.
    FanoutExceedsCapacity { actual: usize, limit: usize },
    /// An internal page child count disagreed with the deterministic canonical
    /// split for its level and index.
    NonCanonicalFanout {
        level: u8,
        expected: usize,
        actual: usize,
    },
    /// A child ref declared a `subtree_object_count` disagreeing with the
    /// deterministic canonical split for its position (caught before descent).
    NonCanonicalChildSubtreeCount {
        level: u8,
        child_index: usize,
        expected: u64,
        actual: u64,
    },
    /// A manifest page declared a `descriptor_version` different from the
    /// owning `ShardDescriptor.descriptor_version`.
    DescriptorVersionMismatch {
        expected: ShardDescriptorVersion,
        actual: ShardDescriptorVersion,
    },
    /// Two children in the same internal page referenced the same
    /// `child_page_cid`.
    DuplicateChildPageCid { child_index: usize },
}

impl fmt::Display for ShardLayoutViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidParameters { detail } => write!(f, "invalid manifest layout: {detail}"),
            Self::WrappedSingleLeaf => f.write_str(
                "wrapped single-leaf manifest: total_objects fits in one leaf page so manifest_root must be a leaf directly",
            ),
            Self::ExpectedInternalRoot { expected_depth } => write!(
                f,
                "expected internal manifest root at depth {expected_depth}, found leaf page"
            ),
            Self::UnexpectedPageKind {
                expected_level,
                actual_kind,
            } => write!(
                f,
                "non-uniform manifest shape: unexpected {actual_kind:?} at level {expected_level}"
            ),
            Self::UnexpectedTreeLevel { expected, actual } => write!(
                f,
                "unexpected internal manifest tree_level: expected {expected}, found {actual}"
            ),
            Self::EmptyPage => f.write_str("manifest page must not be empty"),
            Self::UnaryInternalPage => {
                f.write_str("internal manifest page must have at least 2 children")
            }
            Self::LeafExceedsCapacity { actual, limit } => {
                write!(f, "manifest leaf entry count {actual} exceeds capacity {limit}")
            }
            Self::FanoutExceedsCapacity { actual, limit } => write!(
                f,
                "manifest internal fanout {actual} exceeds capacity {limit}"
            ),
            Self::NonCanonicalFanout {
                level,
                expected,
                actual,
            } => write!(
                f,
                "non-canonical internal fanout at level {level}: expected {expected}, found {actual}"
            ),
            Self::NonCanonicalChildSubtreeCount {
                level,
                child_index,
                expected,
                actual,
            } => write!(
                f,
                "non-canonical child subtree_object_count at level {level} child {child_index}: expected {expected}, found {actual}"
            ),
            Self::DescriptorVersionMismatch { expected, actual } => write!(
                f,
                "manifest page descriptor_version {actual:?} does not match descriptor {expected:?}"
            ),
            Self::DuplicateChildPageCid { child_index } => {
                write!(f, "duplicate child_page_cid at index {child_index}")
            }
        }
    }
}

/// Typed error hierarchy for shard descriptors and canonical paged Merkle
/// manifests (ADR 0014).
///
/// Every variant maps unambiguously via [`Self::fault_attribution`] to one of
/// three fault classes: [`ShardFaultAttribution::Peer`],
/// [`ShardFaultAttribution::PolicyGap`], or [`ShardFaultAttribution::Publisher`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardError {
    /// Serving-peer fault: recomputed digest of raw bytes disagreed with the
    /// requested `ShardId`, manifest page CID, or manifest object CID.
    IntegrityMismatch { expected: Cid, actual: Cid },

    /// Serving-peer fault: unverified raw bytes exceeded the normative record
    /// byte cap before CID hashing could run.
    RawRecordTooLarge {
        kind: ShardBoundKind,
        actual: usize,
        limit: usize,
    },

    /// Policy gap: required CID version is unsupported or disallowed under the
    /// active [`crate::FormatPolicy`].
    UnsupportedCidVersion { version: CidVersion },

    /// Policy gap: required hash algorithm is unsupported or disallowed under
    /// the active [`crate::FormatPolicy`].
    UnsupportedHashAlgorithm { algorithm: HashAlgorithm },

    /// Policy gap: `descriptor_version` is unrecognized or is a draft version
    /// rejected under [`crate::FormatPolicy::DurableOnly`].
    UnsupportedDescriptorVersion {
        version: ShardDescriptorVersion,
        reason: UnsupportedVersionReason,
    },

    /// Publisher fault: canonical wire framing violation (bad domain prefix,
    /// truncated input, non-canonical `uvarint`, reserved version/kind byte,
    /// malformed CID bytes, or trailing bytes).
    MalformedEncoding { detail: &'static str },

    /// Publisher fault: valid domain-separated shard header, but wrong record
    /// kind for the expected context (e.g. manifest page supplied as descriptor).
    UnexpectedRecordKind {
        expected: &'static str,
        actual: ShardRecordKind,
    },

    /// Publisher fault: `ShardDescriptor.entry_roots` was empty.
    EmptyEntryRoots,

    /// Publisher fault: a bare-CID list was not strictly ascending and
    /// duplicate-free in canonical unsigned-byte lexicographic CID order.
    UnsortedOrDuplicateCids {
        field: ShardCidListField,
        index: usize,
        kind: LinkOrderViolation,
    },

    /// Publisher fault: a `stop_boundary` CID appeared in `entry_roots` or in
    /// the manifest's owned object set `M(S)`.
    BoundaryOverlap { cid: Cid },

    /// Publisher fault: an `entry_root` declared in `ShardDescriptor` was
    /// absent from the verified manifest `M(S)`.
    MissingEntryRoot { cid: Cid },

    /// Publisher fault: a `ManifestEntry` declared `raw_byte_length == 0`.
    ZeroEntryByteLength { object_cid: Cid },

    /// Publisher fault: CID-verified raw object bytes had a length disagreeing
    /// with `ManifestEntry.raw_byte_length` (or conflicting lengths were given
    /// for the same `object_cid` during construction).
    EntryByteLengthMismatch {
        object_cid: Cid,
        expected: u64,
        actual: u64,
    },

    /// Publisher fault: a post-CID normative count, size, depth, page-count,
    /// or metadata-byte ceiling was exceeded.
    BoundsExceeded {
        kind: ShardBoundKind,
        actual: u64,
        limit: u64,
    },

    /// Publisher fault: CID-valid manifest violated `descriptor_version`
    /// canonical tree layout (single-leaf fast path, fanout, split, shape,
    /// or tree level).
    NonCanonicalLayout { violation: ShardLayoutViolation },

    /// Publisher fault: an internal child entry declared an invalid
    /// `(min_object_cid, max_object_cid)` key range relative to its
    /// `subtree_object_count`.
    InvalidKeyRange { child_index: usize },

    /// Publisher fault: adjacent sibling child entries in an internal page had
    /// overlapping or unsorted key ranges (`prev.max_object_cid >= next.min_object_cid`).
    OverlappingOrUnsortedChildRanges { child_index: usize },

    /// Publisher fault: a child page's actual first/last `object_cid` disagreed
    /// with its parent internal entry's committed `(min_object_cid, max_object_cid)`.
    ChildKeyRangeMismatch { child_page_cid: Cid },

    /// Publisher fault: rolled-up `(object_count, total_bytes)` disagreed with
    /// the parent child reference or `ShardDescriptor.(total_objects, total_bytes)`.
    SubtotalMismatch {
        expected_objects: u64,
        actual_objects: u64,
        expected_bytes: u64,
        actual_bytes: u64,
    },

    /// Publisher fault: numerically impossible `(total_objects, total_bytes)` or
    /// `(subtree_object_count, subtree_total_bytes)` claim.
    InvalidTotals { detail: &'static str },

    /// Publisher fault: checked `u64` arithmetic overflowed while summing
    /// manifest counts or byte totals.
    ArithmeticOverflow { field: ShardOverflowField },
}

impl ShardError {
    /// Classifies fault attribution per ADR 0014:
    /// - [`ShardFaultAttribution::Peer`]: raw-byte CID mismatch or pre-hash
    ///   oversized wire record.
    /// - [`ShardFaultAttribution::PolicyGap`]: unsupported CID version, hash
    ///   algorithm, or descriptor version (including draft IDs under
    ///   `FormatPolicy::DurableOnly`).
    /// - [`ShardFaultAttribution::Publisher`]: any CID-valid encoding, layout,
    ///   traversal-bound, ordering, membership, key-range, length, subtotal,
    ///   or overflow violation.
    #[must_use]
    pub const fn fault_attribution(&self) -> ShardFaultAttribution {
        match self {
            Self::IntegrityMismatch { .. } | Self::RawRecordTooLarge { .. } => {
                ShardFaultAttribution::Peer
            }
            Self::UnsupportedCidVersion { .. }
            | Self::UnsupportedHashAlgorithm { .. }
            | Self::UnsupportedDescriptorVersion { .. } => ShardFaultAttribution::PolicyGap,
            Self::MalformedEncoding { .. }
            | Self::UnexpectedRecordKind { .. }
            | Self::EmptyEntryRoots
            | Self::UnsortedOrDuplicateCids { .. }
            | Self::BoundaryOverlap { .. }
            | Self::MissingEntryRoot { .. }
            | Self::ZeroEntryByteLength { .. }
            | Self::EntryByteLengthMismatch { .. }
            | Self::BoundsExceeded { .. }
            | Self::NonCanonicalLayout { .. }
            | Self::InvalidKeyRange { .. }
            | Self::OverlappingOrUnsortedChildRanges { .. }
            | Self::ChildKeyRangeMismatch { .. }
            | Self::SubtotalMismatch { .. }
            | Self::InvalidTotals { .. }
            | Self::ArithmeticOverflow { .. } => ShardFaultAttribution::Publisher,
        }
    }

    /// Returns `true` if this error implicates the serving peer.
    #[must_use]
    pub const fn is_peer_fault(&self) -> bool {
        matches!(self.fault_attribution(), ShardFaultAttribution::Peer)
    }

    /// Returns `true` if this error reflects a local host software/policy gap.
    #[must_use]
    pub const fn is_policy_gap(&self) -> bool {
        matches!(self.fault_attribution(), ShardFaultAttribution::PolicyGap)
    }

    /// Returns `true` if this error implicates the shard publisher and warrants
    /// quarantining `ShardId` without penalizing honest serving peers.
    #[must_use]
    pub const fn is_publisher_fault(&self) -> bool {
        matches!(self.fault_attribution(), ShardFaultAttribution::Publisher)
    }
}

impl fmt::Display for ShardError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IntegrityMismatch { expected, actual } => {
                write!(
                    f,
                    "integrity mismatch: expected {expected}, computed {actual}"
                )
            }
            Self::RawRecordTooLarge {
                kind,
                actual,
                limit,
            } => write!(
                f,
                "unverified {kind} exceed normative bound before CID verification: {actual} > {limit}"
            ),
            Self::UnsupportedCidVersion { version } => {
                write!(f, "unsupported CID version 0x{:02x}", version.as_u8())
            }
            Self::UnsupportedHashAlgorithm { algorithm } => {
                write!(f, "unsupported hash algorithm 0x{:02x}", algorithm.as_u8())
            }
            Self::UnsupportedDescriptorVersion { version, reason } => match reason {
                UnsupportedVersionReason::Unknown => write!(
                    f,
                    "unsupported shard descriptor version 0x{:02x}",
                    version.as_u8()
                ),
                UnsupportedVersionReason::DraftNotAllowed => write!(
                    f,
                    "draft shard descriptor version 0x{:02x} rejected under durable format policy",
                    version.as_u8()
                ),
            },
            Self::MalformedEncoding { detail } => write!(f, "malformed shard encoding: {detail}"),
            Self::UnexpectedRecordKind { expected, actual } => {
                write!(
                    f,
                    "unexpected shard record kind: expected {expected}, found {actual:?}"
                )
            }
            Self::EmptyEntryRoots => {
                f.write_str("shard descriptor must declare at least one entry_root")
            }
            Self::UnsortedOrDuplicateCids { field, index, kind } => {
                write!(f, "non-canonical {field} ({kind} CID at index {index})")
            }
            Self::BoundaryOverlap { cid } => {
                write!(
                    f,
                    "stop_boundary CID {cid} overlaps entry_roots or manifest entries"
                )
            }
            Self::MissingEntryRoot { cid } => {
                write!(f, "entry_root CID {cid} is absent from shard manifest")
            }
            Self::ZeroEntryByteLength { object_cid } => {
                write!(f, "manifest entry {object_cid} has zero raw_byte_length")
            }
            Self::EntryByteLengthMismatch {
                object_cid,
                expected,
                actual,
            } => write!(
                f,
                "manifest raw_byte_length mismatch for {object_cid}: manifest declared {expected}, actual {actual}"
            ),
            Self::BoundsExceeded {
                kind,
                actual,
                limit,
            } => write!(f, "{kind} bound exceeded: {actual} > {limit}"),
            Self::NonCanonicalLayout { violation } => {
                write!(f, "non-canonical manifest layout: {violation}")
            }
            Self::InvalidKeyRange { child_index } => {
                write!(f, "invalid child key range at index {child_index}")
            }
            Self::OverlappingOrUnsortedChildRanges { child_index } => write!(
                f,
                "overlapping or unsorted internal manifest child key ranges at index {child_index}"
            ),
            Self::ChildKeyRangeMismatch { child_page_cid } => write!(
                f,
                "child manifest page {child_page_cid} key range disagrees with parent commitment"
            ),
            Self::SubtotalMismatch {
                expected_objects,
                actual_objects,
                expected_bytes,
                actual_bytes,
            } => write!(
                f,
                "manifest subtotal mismatch: expected ({expected_objects} objects, {expected_bytes} bytes), got ({actual_objects} objects, {actual_bytes} bytes)"
            ),
            Self::InvalidTotals { detail } => write!(f, "invalid shard totals: {detail}"),
            Self::ArithmeticOverflow { field } => {
                write!(f, "checked arithmetic overflow while summing {field}")
            }
        }
    }
}

impl core::error::Error for ShardError {}
