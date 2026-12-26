//! Typed fault classification and error types for blind shard inventory,
//! structural completeness, and header-only edition coverage (ADR 0014).

use std::fmt;

use collective_object::{
    Cid, FormatPolicy, ObjectError, ShardDescriptor, ShardError, ShardFaultAttribution,
};

use crate::error::LocalStoreError;

/// Four-way fault classification for storage-layer shard verification
/// (ADR 0009, ADR 0012, ADR 0014).
///
/// Extends [`ShardFaultAttribution`] (`Peer`, `PolicyGap`, `Publisher`) with
/// [`Self::Local`] for local availability gaps, local storage bit-rot
/// ([`LocalStoreError::CorruptLocalData`]), and local storage I/O failures so
/// hosts never falsely blame serving peers or quarantine `ShardId` for local
/// storage faults.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ShardVerificationFault {
    /// Local storage availability gap (missing manifest page or owned object),
    /// local storage corruption (`LocalStoreError::CorruptLocalData`, eligible
    /// for in-place repair), or local storage I/O error. Never blames serving
    /// peers or the shard publisher, and never quarantines `ShardId`.
    Local,
    /// Serving-peer fault: unverified raw bytes exceeded a normative byte cap
    /// before hashing (`RawRecordTooLarge`) or failed cryptographic CID
    /// verification (`IntegrityMismatch`). Discard bytes and retry another peer
    /// without quarantining `ShardId`.
    Peer,
    /// Host software or [`FormatPolicy`] gap: unsupported `descriptor_version`,
    /// unsupported `manifest_root` or `entry_root` CID, unsupported non-entry
    /// owned CID, or intact owned object with an unfamiliar `envelope_version`
    /// (`UnknownChildren`). Never blames peers or the publisher, and never
    /// quarantines `ShardId`.
    PolicyGap,
    /// Shard publisher / writer fault: CID-verified descriptor, manifest page,
    /// `raw_byte_length`, `ObjectEnvelope`, graph boundary, or acyclicity
    /// invariant was violated. Permanently quarantine `ShardId` without
    /// penalizing honest serving peers.
    Publisher,
}

impl ShardVerificationFault {
    /// Returns `true` if this fault originates in local storage (availability
    /// gap, local corruption, or local I/O error).
    #[must_use]
    pub const fn is_local(self) -> bool {
        matches!(self, Self::Local)
    }

    /// Returns `true` if this fault implicates the serving peer.
    #[must_use]
    pub const fn is_peer(self) -> bool {
        matches!(self, Self::Peer)
    }

    /// Returns `true` if this fault reflects a host software or format-policy
    /// gap rather than corruption or dishonesty.
    #[must_use]
    pub const fn is_policy_gap(self) -> bool {
        matches!(self, Self::PolicyGap)
    }

    /// Returns `true` if this fault implicates the shard publisher / writer.
    #[must_use]
    pub const fn is_publisher(self) -> bool {
        matches!(self, Self::Publisher)
    }

    /// Returns `true` if ADR 0014 requires permanently quarantining `ShardId`
    /// without penalizing honest serving peers (strictly [`Self::Publisher`]).
    #[must_use]
    pub const fn should_quarantine_shard(self) -> bool {
        matches!(self, Self::Publisher)
    }
}

impl From<ShardFaultAttribution> for ShardVerificationFault {
    fn from(value: ShardFaultAttribution) -> Self {
        match value {
            ShardFaultAttribution::Peer => Self::Peer,
            ShardFaultAttribution::PolicyGap => Self::PolicyGap,
            ShardFaultAttribution::Publisher => Self::Publisher,
        }
    }
}

impl fmt::Display for ShardVerificationFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local => f.write_str("local"),
            Self::Peer => f.write_str("peer"),
            Self::PolicyGap => f.write_str("policy_gap"),
            Self::Publisher => f.write_str("publisher"),
        }
    }
}

/// Hard verification rejection returned by shard inventory and structural
/// completeness evaluators (ADR 0014).
///
/// Soft local availability gaps, local object corruption
/// (`LocalStoreError::CorruptLocalData`), unverifiable non-entry owned CIDs,
/// and intact objects with unfamiliar `envelope_version` (`UnknownChildren`)
/// are reported as `Ok` status outcomes rather than hard rejections so callers
/// can schedule targeted repair or wait for a host upgrade without
/// quarantining `ShardId`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardVerificationError {
    /// Descriptor, canonical Merkle manifest, or raw-entry verification error
    /// from `collective-object` (`Peer`, `PolicyGap`, or `Publisher`).
    Shard(ShardError),
    /// Local storage I/O (or unexpected store-contract) error (`Local`).
    LocalStore(LocalStoreError),
    /// Local caller/state mismatch: the supplied [`crate::ShardInventoryReport`]
    /// was verified against a different [`ShardDescriptor`] or simulator layout
    /// (`Local`; never blames serving peers or quarantines `ShardId`).
    InventoryDescriptorMismatch {
        /// Audited descriptor passed to link-graph verification.
        expected: Box<ShardDescriptor>,
        /// Descriptor bound to the supplied inventory report.
        actual: Box<ShardDescriptor>,
    },
    /// Publisher fault: CID-verified owned object bytes failed canonical
    /// host-visible [`collective_object::ObjectEnvelope`] parsing (malformed
    /// framing, unsorted/duplicate links, or exceeded `ObjectBounds`).
    MalformedObjectEnvelope {
        /// Owned CID whose CID-verified bytes had an invalid envelope.
        object_cid: Cid,
        /// Underlying [`ObjectError`] from `decode_envelope`.
        error: ObjectError,
    },
    /// Publisher fault: the induced visible-link subgraph on `M(S)` contains a
    /// directed cycle (including self-loops, reachable cycles, and detached
    /// cycles).
    InternalCycle {
        /// Canonically sorted CIDs remaining with positive internal in-degree
        /// after Kahn's topological pruning.
        cycle_members: Vec<Cid>,
    },
    /// Publisher fault: a declared `entry_root` received an internal link from
    /// another member of `M(S)`, violating the zero-in-degree antichain rule.
    RedundantEntryRoot {
        /// Declared `entry_root` with non-zero internal in-degree.
        cid: Cid,
        /// Member of `M(S)` linking to `cid`.
        incoming_from: Cid,
    },
    /// Publisher fault: an owned object in `M(S)` linked to a required child
    /// CID absent from both `M(S)` and `stop_boundaries`.
    OmittedChild {
        /// Owned object in `M(S)` declaring the link.
        parent: Cid,
        /// Linked child CID omitted from both `M(S)` and `stop_boundaries`.
        child: Cid,
    },
    /// Publisher fault: one or more manifest members in `M(S)` are unreachable
    /// from `entry_roots` when stopping at `stop_boundaries` (for example, an
    /// omitted entry root or unreachable manifest junk).
    UnreachableManifestMembers {
        /// Canonically sorted unreachable CIDs in `M(S)`.
        unreachable: Vec<Cid>,
    },
    /// Publisher fault: one or more declared `stop_boundaries` were never
    /// referenced by any owned object in `M(S)`.
    DeadStopBoundaries {
        /// Canonically sorted unreached boundary CIDs.
        dead: Vec<Cid>,
    },
}

impl ShardVerificationError {
    /// Classifies this rejection into ADR 0014's four-way fault model.
    #[must_use]
    pub const fn fault_attribution(&self) -> ShardVerificationFault {
        match self {
            Self::Shard(err) => match err.fault_attribution() {
                ShardFaultAttribution::Peer => ShardVerificationFault::Peer,
                ShardFaultAttribution::PolicyGap => ShardVerificationFault::PolicyGap,
                ShardFaultAttribution::Publisher => ShardVerificationFault::Publisher,
            },
            Self::LocalStore(_) | Self::InventoryDescriptorMismatch { .. } => {
                ShardVerificationFault::Local
            }
            Self::MalformedObjectEnvelope { .. }
            | Self::InternalCycle { .. }
            | Self::RedundantEntryRoot { .. }
            | Self::OmittedChild { .. }
            | Self::UnreachableManifestMembers { .. }
            | Self::DeadStopBoundaries { .. } => ShardVerificationFault::Publisher,
        }
    }

    /// Returns `true` if this error is a local storage fault.
    #[must_use]
    pub const fn is_local_fault(&self) -> bool {
        self.fault_attribution().is_local()
    }

    /// Returns `true` if this error implicates the serving peer.
    #[must_use]
    pub const fn is_peer_fault(&self) -> bool {
        self.fault_attribution().is_peer()
    }

    /// Returns `true` if this error reflects a host software or policy gap.
    #[must_use]
    pub const fn is_policy_gap(&self) -> bool {
        self.fault_attribution().is_policy_gap()
    }

    /// Returns `true` if this error implicates the shard publisher.
    #[must_use]
    pub const fn is_publisher_fault(&self) -> bool {
        self.fault_attribution().is_publisher()
    }

    /// Returns `true` if `ShardId` should be permanently quarantined without
    /// penalizing honest serving peers.
    #[must_use]
    pub const fn should_quarantine_shard(&self) -> bool {
        self.fault_attribution().should_quarantine_shard()
    }
}

impl From<ShardError> for ShardVerificationError {
    fn from(err: ShardError) -> Self {
        Self::Shard(err)
    }
}

impl From<LocalStoreError> for ShardVerificationError {
    fn from(err: LocalStoreError) -> Self {
        Self::LocalStore(err)
    }
}

impl fmt::Display for ShardVerificationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Shard(err) => write!(f, "shard verification error: {err}"),
            Self::LocalStore(err) => write!(f, "local storage error during shard check: {err}"),
            Self::InventoryDescriptorMismatch { expected, actual } => {
                if expected == actual {
                    f.write_str("inventory report was verified under a different manifest layout")
                } else if expected.manifest_root() != actual.manifest_root() {
                    write!(
                        f,
                        "inventory report manifest_root {} does not match audited descriptor manifest_root {}",
                        actual.manifest_root(),
                        expected.manifest_root()
                    )
                } else {
                    write!(
                        f,
                        "inventory report descriptor does not match audited descriptor (same manifest_root {})",
                        expected.manifest_root()
                    )
                }
            }
            Self::MalformedObjectEnvelope { object_cid, error } => {
                write!(f, "malformed object envelope at {object_cid}: {error}")
            }
            Self::InternalCycle { cycle_members } => write!(
                f,
                "shard link graph contains an internal cycle across {} object(s)",
                cycle_members.len()
            ),
            Self::RedundantEntryRoot { cid, incoming_from } => write!(
                f,
                "redundant entry_root {cid} has internal incoming link from {incoming_from}"
            ),
            Self::OmittedChild { parent, child } => write!(
                f,
                "owned object {parent} links to child {child} absent from both manifest and stop_boundaries"
            ),
            Self::UnreachableManifestMembers { unreachable } => write!(
                f,
                "manifest contains {} object(s) unreachable from entry_roots",
                unreachable.len()
            ),
            Self::DeadStopBoundaries { dead } => write!(
                f,
                "descriptor declares {} dead stop_boundary CID(s) unreferenced by owned objects",
                dead.len()
            ),
        }
    }
}

impl std::error::Error for ShardVerificationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Shard(err) => Some(err),
            Self::LocalStore(err) => Some(err),
            Self::MalformedObjectEnvelope { error, .. } => Some(error),
            Self::InventoryDescriptorMismatch { .. }
            | Self::InternalCycle { .. }
            | Self::RedundantEntryRoot { .. }
            | Self::OmittedChild { .. }
            | Self::UnreachableManifestMembers { .. }
            | Self::DeadStopBoundaries { .. } => None,
        }
    }
}

/// Three-way fault classification for header-only edition coverage
/// verification (ADR 0014 claim 3).
///
/// Explicitly separates **covering-level** rejections (an incomplete,
/// extraneous, unreachable, or cyclic combination of otherwise valid shards)
/// from **individual shard** publisher faults (an invalid [`ShardDescriptor`])
/// and host [`FormatPolicy`] gaps so covering-only errors can never directly
/// or indirectly recommend quarantining a valid `ShardId`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum EditionCoverageFault {
    /// Host software or [`FormatPolicy`] gap: `edition_root` or a constituent
    /// descriptor uses an unsupported version or hash algorithm under active
    /// policy. Never quarantines any shard.
    PolicyGap,
    /// Covering-set rejection: all constituent descriptors validated
    /// individually, yet the proposed covering set `C` fails edition coverage
    /// for `edition_root` (missing root, missing boundary handoff, extraneous
    /// entry root, unreachable shard, or cyclic shard-handoff graph). Reject
    /// the covering **without** quarantining any constituent `ShardId` — valid
    /// constituent shards remain eligible for reuse.
    CoveringRejected,
    /// Individual shard publisher fault: a constituent [`ShardDescriptor`]
    /// itself failed validation under active bounds/policy. Only that invalid
    /// shard warrants quarantine; other valid constituent shards remain
    /// unaffected.
    InvalidShard,
}

impl EditionCoverageFault {
    /// Returns `true` if this rejection reflects a host software or policy gap.
    #[must_use]
    pub const fn is_policy_gap(self) -> bool {
        matches!(self, Self::PolicyGap)
    }

    /// Returns `true` if the proposed covering set is invalid while all
    /// constituent descriptors individually passed validation.
    #[must_use]
    pub const fn is_covering_rejected(self) -> bool {
        matches!(self, Self::CoveringRejected)
    }

    /// Returns `true` if an individual constituent [`ShardDescriptor`] failed
    /// validation with a publisher fault.
    #[must_use]
    pub const fn is_invalid_shard(self) -> bool {
        matches!(self, Self::InvalidShard)
    }

    /// Returns `true` if an independently established individual shard fault
    /// warrants quarantining that shard (strictly [`Self::InvalidShard`],
    /// never [`Self::CoveringRejected`] or [`Self::PolicyGap`]).
    #[must_use]
    pub const fn should_quarantine_shard(self) -> bool {
        matches!(self, Self::InvalidShard)
    }
}

impl fmt::Display for EditionCoverageFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PolicyGap => f.write_str("policy_gap"),
            Self::CoveringRejected => f.write_str("covering_rejected"),
            Self::InvalidShard => f.write_str("invalid_shard"),
        }
    }
}

/// Hard rejection returned by header-only edition coverage verification
/// (ADR 0014).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EditionCoverageError {
    /// `edition_root` is unverifiable under active [`FormatPolicy`]
    /// (`PolicyGap`).
    UnverifiableEditionRoot {
        /// Edition root CID rejected by policy.
        edition_root: Cid,
        /// Underlying [`ShardError`] describing the policy gap.
        error: ShardError,
    },
    /// Constituent descriptor at `index` in the input sequence failed
    /// `validate_with_policy` (`PolicyGap` or `InvalidShard`).
    InvalidDescriptor {
        /// Zero-based position of the rejected descriptor in the input
        /// sequence.
        index: usize,
        /// `manifest_root` declared by the rejected descriptor.
        manifest_root: Cid,
        /// Underlying [`ShardError`] from `validate_with_policy`.
        error: ShardError,
    },
    /// Covering-level rejection (`CoveringRejected`): `edition_root` does not
    /// appear in any descriptor's `entry_roots` (including an empty covering
    /// set). Does **not** implicate or quarantine any valid constituent shard.
    MissingEditionRoot {
        /// Edition root CID that no shard in the covering entered.
        edition_root: Cid,
    },
    /// Covering-level rejection (`CoveringRejected`): one or more
    /// `stop_boundaries` across the covering had no receiving shard declaring
    /// them in `entry_roots`. Does **not** implicate or quarantine any valid
    /// constituent shard.
    MissingBoundaryHandoffs {
        /// Canonically sorted unhanded-off boundary CIDs.
        missing: Vec<Cid>,
    },
    /// Covering-level rejection (`CoveringRejected`): one or more `entry_roots`
    /// across the covering belonged to neither `{edition_root}` nor any shard's
    /// `stop_boundaries`. Does **not** implicate or quarantine any valid
    /// constituent shard.
    ExtraneousEntryRoots {
        /// Canonically sorted extraneous entry-root CIDs.
        extra: Vec<Cid>,
    },
    /// Covering-level rejection (`CoveringRejected`): one or more shards in
    /// the covering are unreachable from the shard(s) containing `edition_root`
    /// in the directed shard-handoff graph (for example, a detached component).
    /// Does **not** implicate or quarantine any valid constituent shard.
    UnreachableShards {
        /// Sorted unreachable `manifest_root` CIDs (empty for implicit cuts).
        manifest_roots: Vec<Cid>,
    },
    /// Covering-level rejection (`CoveringRejected`): the directed
    /// shard-handoff graph contains a cycle (multi-root shards can induce
    /// handoff cycles even over an acyclic object DAG). Does **not** implicate
    /// or quarantine any valid constituent shard.
    CyclicHandoff {
        /// Sorted `manifest_root` CIDs remaining after Kahn's topological
        /// pruning (empty for implicit cuts).
        manifest_roots: Vec<Cid>,
    },
}

impl EditionCoverageError {
    /// Classifies this coverage rejection into [`EditionCoverageFault`],
    /// keeping covering-level rejections strictly separate from individual
    /// shard quarantine.
    #[must_use]
    pub const fn fault_attribution(&self) -> EditionCoverageFault {
        match self {
            Self::UnverifiableEditionRoot { .. } => EditionCoverageFault::PolicyGap,
            Self::InvalidDescriptor { error, .. } => match error.fault_attribution() {
                ShardFaultAttribution::Publisher => EditionCoverageFault::InvalidShard,
                ShardFaultAttribution::PolicyGap | ShardFaultAttribution::Peer => {
                    EditionCoverageFault::PolicyGap
                }
            },
            Self::MissingEditionRoot { .. }
            | Self::MissingBoundaryHandoffs { .. }
            | Self::ExtraneousEntryRoots { .. }
            | Self::UnreachableShards { .. }
            | Self::CyclicHandoff { .. } => EditionCoverageFault::CoveringRejected,
        }
    }

    /// Returns `true` if this rejection reflects a host software or policy gap.
    #[must_use]
    pub const fn is_policy_gap(&self) -> bool {
        self.fault_attribution().is_policy_gap()
    }

    /// Returns `true` if the covering set itself was rejected while all
    /// constituent descriptors individually passed validation.
    #[must_use]
    pub const fn is_covering_rejected(&self) -> bool {
        self.fault_attribution().is_covering_rejected()
    }

    /// Returns `true` if an individual constituent descriptor failed
    /// validation with a publisher fault.
    #[must_use]
    pub const fn is_invalid_shard(&self) -> bool {
        self.fault_attribution().is_invalid_shard()
    }

    /// Returns `true` only when an independently established individual shard
    /// descriptor violation warrants quarantining that shard (never for
    /// covering-level rejections or policy gaps).
    #[must_use]
    pub const fn should_quarantine_shard(&self) -> bool {
        self.fault_attribution().should_quarantine_shard()
    }
}

impl fmt::Display for EditionCoverageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnverifiableEditionRoot {
                edition_root,
                error,
            } => write!(f, "unverifiable edition root {edition_root}: {error}"),
            Self::InvalidDescriptor {
                index,
                manifest_root,
                error,
            } => write!(
                f,
                "invalid descriptor #{index} (manifest_root {manifest_root}) in edition covering: {error}"
            ),
            Self::MissingEditionRoot { edition_root } => write!(
                f,
                "edition root {edition_root} does not appear in any covering shard's entry_roots"
            ),
            Self::MissingBoundaryHandoffs { missing } => write!(
                f,
                "edition covering is missing boundary handoffs for {} stop_boundary CID(s)",
                missing.len()
            ),
            Self::ExtraneousEntryRoots { extra } => write!(
                f,
                "edition covering contains {} extraneous entry_root CID(s) outside {{R}} union stop_boundaries",
                extra.len()
            ),
            Self::UnreachableShards { manifest_roots } if manifest_roots.is_empty() => {
                f.write_str("implicit covering contains unreachable cuts")
            }
            Self::CyclicHandoff { manifest_roots } if manifest_roots.is_empty() => {
                f.write_str("implicit covering contains a handoff cycle")
            }
            Self::UnreachableShards { manifest_roots } => write!(
                f,
                "edition covering contains {} shard(s) unreachable from edition_root",
                manifest_roots.len()
            ),
            Self::CyclicHandoff { manifest_roots } => write!(
                f,
                "edition covering shard-handoff graph contains a cycle involving {} shard(s)",
                manifest_roots.len()
            ),
        }
    }
}

impl std::error::Error for EditionCoverageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::UnverifiableEditionRoot { error, .. } | Self::InvalidDescriptor { error, .. } => {
                Some(error)
            }
            Self::MissingEditionRoot { .. }
            | Self::MissingBoundaryHandoffs { .. }
            | Self::ExtraneousEntryRoots { .. }
            | Self::UnreachableShards { .. }
            | Self::CyclicHandoff { .. } => None,
        }
    }
}

pub(crate) fn check_cid_verifiable(cid: &Cid, policy: FormatPolicy) -> Result<(), ShardError> {
    let version = cid.version();
    if !version.is_supported() || (!policy.allows_draft() && version.is_draft()) {
        return Err(ShardError::UnsupportedCidVersion { version });
    }
    let algorithm = cid.hash_algorithm();
    if !algorithm.is_supported() || (!policy.allows_draft() && algorithm.is_draft()) {
        return Err(ShardError::UnsupportedHashAlgorithm { algorithm });
    }
    Ok(())
}
