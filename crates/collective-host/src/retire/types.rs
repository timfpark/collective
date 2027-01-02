//! Retirement options, sweep outcomes, and errors shared by the local walks and collector.

use std::fmt;

use collective_object::{Cid, EnvelopeVersion, ObjectError, ShardDescriptor};
use collective_storage::{
    GcReachabilityBlocker, GcRetention, LocalStoreError, ShardInventoryReport,
    ShardStructuralReport,
};

#[cfg(doc)]
use crate::host::Host;

/// Candidate scope evaluated during retirement or garbage collection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SweepScope {
    /// Enumerate all stored objects via
    /// [`collective_storage::LocalStore::list_object_cids`] so full-store
    /// sweeps reclaim orphaned objects even outside a single retired-root
    /// walk (default for [`RetireMode::CollectUnreferenced`] and
    /// [`Host::collect_garbage`]).
    FullStore,
    /// Evaluate only locally stored objects reachable from `retired_roots`
    /// (plus coordinated in-flight writes for those retired roots; default for
    /// [`RetireMode::UnpinOnly`]).
    RetiredSubgraph,
}

/// Garbage-collection strategy used by [`Host::retire_root`],
/// [`Host::retire_roots`], and [`Host::collect_garbage`] (ADR 0003, ADR 0008,
/// ADR 0010, ADR 0013, ADR 0014).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RetireMode {
    /// Unpin the retired root(s) and flush while leaving newly orphaned local
    /// objects stored so unreclaimed byte overhead remains directly visible in
    /// [`collective_storage::StorageUsage`] (ADR 0008 Stage 2 Hosting Cost).
    UnpinOnly,
    /// Unpin the retired root(s), delete every unreferenced locally stored
    /// object not protected by any surviving pin, pending local tip, opt-in
    /// history pin, active cache reservation, or caller-supplied retention,
    /// and flush (default).
    #[default]
    CollectUnreferenced,
}

/// Options controlling [`Host::retire_root`], [`Host::retire_roots`], and
/// [`Host::collect_garbage`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetireOptions {
    /// Whether to keep orphaned objects (`UnpinOnly`) or reclaim unreferenced
    /// local objects (`CollectUnreferenced`).
    pub mode: RetireMode,
    /// Additional root CIDs whose locally reachable subgraphs must be
    /// preserved even if they are not currently pinned in `LocalStore` (for
    /// example, unpinned editions, policy chain heads, archived history/index
    /// roots, or retained subtrees).
    pub retained_roots: Vec<Cid>,
    /// Additional blind [`GcRetention`] specs protecting full subgraphs,
    /// partial replicas with per-retention stop boundaries, or exact verified
    /// retained CID sets (for example, ADR 0014 shard cuts or `M(S)` sets).
    pub retentions: Vec<GcRetention>,
    /// Optional explicit override for candidate sweep scope. When `None`
    /// (default), resolves to [`SweepScope::FullStore`] under
    /// [`RetireMode::CollectUnreferenced`] and [`SweepScope::RetiredSubgraph`]
    /// under [`RetireMode::UnpinOnly`].
    pub sweep_scope: Option<SweepScope>,
    /// When `true` (default for deliberate local retirement), clearing storage
    /// and flushing also removes the retired root(s) from `tracked_roots` and
    /// `volunteered_roots`, releases their tracked-root slots, aborts stale
    /// in-flight reconciliation work for them, and records them in the host's
    /// bounded local retirement-suppression table to block automatic
    /// re-admission from peer lists and inbound announcements until an explicit
    /// local opt-in.
    ///
    /// Set to `false` (as used by [`Host::unpin_root`]) to perform mere
    /// unpinning or an explicit keep-tracking retirement without mutating
    /// tracking, volunteering, or local suppression state.
    pub untrack_roots: bool,
}

impl Default for RetireOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl RetireOptions {
    /// Construct default [`RetireOptions`] ([`RetireMode::CollectUnreferenced`],
    /// `untrack_roots = true`, full-store sweep protecting all remaining
    /// pins, pending local tips, opt-in history pins, and active cache
    /// reservations).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            mode: RetireMode::CollectUnreferenced,
            retained_roots: Vec::new(),
            retentions: Vec::new(),
            sweep_scope: None,
            untrack_roots: true,
        }
    }

    /// Construct [`RetireOptions`] configured for [`RetireMode::UnpinOnly`]
    /// with deliberate retirement untracking/suppression enabled
    /// (`untrack_roots = true`).
    #[must_use]
    pub const fn unpin_only() -> Self {
        Self {
            mode: RetireMode::UnpinOnly,
            retained_roots: Vec::new(),
            retentions: Vec::new(),
            sweep_scope: None,
            untrack_roots: true,
        }
    }

    /// Construct [`RetireOptions`] configured for
    /// [`RetireMode::CollectUnreferenced`] with deliberate retirement
    /// untracking/suppression enabled (`untrack_roots = true`).
    #[must_use]
    pub const fn collect_unreferenced() -> Self {
        Self::new()
    }

    /// Return the effective [`SweepScope`] for this option set.
    #[must_use]
    pub const fn effective_sweep_scope(&self) -> SweepScope {
        match self.sweep_scope {
            Some(scope) => scope,
            None => match self.mode {
                RetireMode::CollectUnreferenced => SweepScope::FullStore,
                RetireMode::UnpinOnly => SweepScope::RetiredSubgraph,
            },
        }
    }

    /// Set the retirement garbage-collection mode.
    #[must_use]
    pub const fn with_mode(mut self, mode: RetireMode) -> Self {
        self.mode = mode;
        self
    }

    /// Override the candidate [`SweepScope`] (`FullStore` vs.
    /// `RetiredSubgraph`).
    #[must_use]
    pub const fn with_sweep_scope(mut self, scope: SweepScope) -> Self {
        self.sweep_scope = Some(scope);
        self
    }

    /// Configure whether successful retirement clears tracking/volunteering
    /// and suppresses automatic re-admission (`true`, default) or preserves
    /// existing tracking/volunteering state (`false`).
    #[must_use]
    pub const fn with_untrack_roots(mut self, untrack: bool) -> Self {
        self.untrack_roots = untrack;
        self
    }

    /// Add extra unpinned root CIDs whose locally reachable objects must be
    /// preserved during garbage collection.
    #[must_use]
    pub fn with_retained_roots(mut self, roots: impl IntoIterator<Item = Cid>) -> Self {
        self.retained_roots.extend(roots);
        self
    }

    /// Add blind [`GcRetention`] entries (full roots, bounded partial-replica
    /// cuts with per-retention stop boundaries, or exact verified CID sets).
    #[must_use]
    pub fn with_retentions(mut self, retentions: impl IntoIterator<Item = GcRetention>) -> Self {
        self.retentions.extend(retentions);
        self
    }

    /// Protect the visible-link subgraph rooted at `root` stopping at
    /// per-retention `stop_boundaries` without requiring external stop targets
    /// to exist locally (ADR 0003, ADR 0014).
    #[must_use]
    pub fn with_bounded_retained_root(
        mut self,
        root: Cid,
        stop_boundaries: impl IntoIterator<Item = Cid>,
    ) -> Self {
        self.retentions
            .push(GcRetention::bounded_root(root, stop_boundaries));
        self
    }

    /// Protect the visible-link subgraph rooted at `entry_roots` stopping at
    /// per-retention `stop_boundaries` without requiring external stop targets
    /// to exist locally (ADR 0014 multi-root shard cut).
    #[must_use]
    pub fn with_bounded_retained_graph(
        mut self,
        entry_roots: impl IntoIterator<Item = Cid>,
        stop_boundaries: impl IntoIterator<Item = Cid>,
    ) -> Self {
        self.retentions
            .push(GcRetention::bounded_graph(entry_roots, stop_boundaries));
        self
    }

    /// Protect an exact set of verified bare [`Cid`]s without traversing their
    /// outgoing links (for example, shard `M(S)` owned objects, manifest
    /// pages, or external cache reservations).
    #[must_use]
    pub fn with_retained_cids(mut self, cids: impl IntoIterator<Item = Cid>) -> Self {
        self.retentions.push(GcRetention::exact_cids(cids));
        self
    }

    /// Protect the graph cut declared by an ADR 0014 [`ShardDescriptor`]
    /// (`entry_roots` stopping at `stop_boundaries`).
    #[must_use]
    pub fn with_retained_shard_descriptor(mut self, descriptor: &ShardDescriptor) -> Self {
        self.retentions
            .push(GcRetention::from_shard_descriptor(descriptor));
        self
    }

    /// Protect all locally verified owned objects in an ADR 0014
    /// [`ShardInventoryReport`].
    #[must_use]
    pub fn with_retained_shard_inventory(mut self, report: &ShardInventoryReport) -> Self {
        self.retentions
            .push(GcRetention::from_shard_inventory(report));
        self
    }

    /// Protect all verified owned objects in an ADR 0014
    /// [`ShardStructuralReport`].
    #[must_use]
    pub fn with_retained_shard_structural(mut self, report: &ShardStructuralReport) -> Self {
        self.retentions
            .push(GcRetention::from_shard_structural(report));
        self
    }
}

/// Durable outcome returned by [`Host::unpin_root`], [`Host::retire_root`],
/// [`Host::retire_roots`], and [`Host::collect_garbage`] after
/// [`collective_storage::LocalStore::flush`] succeeds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetiredEdition {
    /// Deduplicated retired root CIDs processed by this call.
    pub retired_roots: Vec<Cid>,
    /// Subset of `retired_roots` whose active pin was removed by this call.
    pub unpinned_roots: Vec<Cid>,
    /// Canonically sorted subset of `retired_roots` that were actively tracked
    /// and cleared from `tracked_roots` (and `volunteered_roots`) by this call
    /// (always empty when [`RetireOptions::untrack_roots`] is `false`, such as
    /// on [`Host::unpin_root`]).
    pub untracked_roots: Vec<Cid>,
    /// Canonically sorted locally held object CIDs reachable from
    /// `retired_roots` that remain referenced by surviving pins, pending local
    /// commit tips, opt-in history pins, active cache reservations, or
    /// caller-supplied retentions and were preserved untouched.
    pub shared_retained_cids: Vec<Cid>,
    /// Canonically sorted unreferenced local object CIDs deleted during this
    /// call (always empty under [`RetireMode::UnpinOnly`]).
    pub deleted_cids: Vec<Cid>,
    /// Exact total raw stored object bytes deleted by `deleted_cids` (`0`
    /// under [`RetireMode::UnpinOnly`]).
    pub reclaimed_bytes: u64,
    /// Canonically sorted unreferenced local object CIDs in the active
    /// [`SweepScope`] that remain in `LocalStore` after this call (populated
    /// under [`RetireMode::UnpinOnly`] only when surviving retained-root
    /// reachability was completely established; empty under
    /// [`RetireMode::CollectUnreferenced`] or when retained reachability was
    /// incomplete).
    pub remaining_orphaned_cids: Vec<Cid>,
    /// Exact total raw stored object bytes of `remaining_orphaned_cids` still
    /// held in `LocalStore` after this call (`0` under
    /// [`RetireMode::CollectUnreferenced`] or when retained reachability was
    /// incomplete).
    pub remaining_orphaned_bytes: u64,
    /// Canonically sorted locally held object CIDs in the active
    /// [`SweepScope`] whose orphan status could not be proven because a
    /// surviving retained traversal was incomplete (unavailable object,
    /// unverifiable CID, or unfamiliar envelope version; populated only under
    /// [`RetireMode::UnpinOnly`]; [`RetireMode::CollectUnreferenced`] fails
    /// closed instead).
    pub uncertain_cids: Vec<Cid>,
    /// Exact total raw stored object bytes of `uncertain_cids` still held in
    /// `LocalStore` after this call.
    pub uncertain_bytes: u64,
}

/// Compensating cleanup operation attempted while rolling back a failed
/// retirement transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetireRollbackOperation {
    /// Re-applying a removed pin via `LocalStore::pin_object`.
    Pin,
    /// Re-inserting a deleted volatile object via `LocalStore::put_object`.
    RestoreObject,
    /// Re-inserting a deleted volatile metadata entry via
    /// `LocalStore::put_metadata`.
    RestoreMetadata,
}

impl fmt::Display for RetireRollbackOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pin => f.write_str("re-pin"),
            Self::RestoreObject => f.write_str("restore object"),
            Self::RestoreMetadata => f.write_str("restore metadata"),
        }
    }
}

/// Single cleanup failure recorded during rollback of a failed retirement
/// transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetireRollbackFailure {
    /// Bare [`Cid`] whose cleanup step failed.
    pub cid: Cid,
    /// Rollback operation that failed.
    pub operation: RetireRollbackOperation,
    /// Underlying [`LocalStoreError`] returned during cleanup.
    pub error: LocalStoreError,
}

impl fmt::Display for RetireRollbackFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}: {}", self.operation, self.cid, self.error)
    }
}

/// Typed error returned by [`Host::unpin_root`], [`Host::retire_root`], and
/// [`Host::retire_roots`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RetireError {
    /// The host has been shut down and no longer accepts local retirement
    /// operations.
    ShutDown,
    /// Deliberate local retirement ([`RetireOptions::untrack_roots`] = `true`)
    /// cannot record re-admission suppression for all verifiable roots in this
    /// deduplicated batch without exceeding the host's configured
    /// `max_retired_roots` ceiling. Existing suppression entries, storage,
    /// pins, tracking, and volunteering state are left untouched.
    RetiredRootsFull {
        /// Additional suppression entries required by this deduplicated batch
        /// (excluding roots already present in the suppression table).
        required_additional: usize,
        /// Number of suppression entries already occupied before this call.
        current: usize,
        /// Configured `max_retired_roots` capacity ceiling.
        limit: usize,
    },
    /// A surviving retained root (or an object reachable from it) carries an
    /// unfamiliar envelope version (`UnknownEnvelopeVersion`), so its child
    /// links cannot be determined safely; refusing garbage collection rather
    /// than risking deletion of a referenced object (ADR 0003, ADR 0009).
    UnknownRetainedChildren {
        /// First encountered retained object CID with an unfamiliar envelope
        /// version.
        at: Cid,
        /// Unfamiliar envelope version observed.
        version: EnvelopeVersion,
    },
    /// A surviving retained root (or an object reachable from it) is not held
    /// locally (`UnavailableLocally`), so its descendants cannot be
    /// determined safely; refusing garbage collection rather than risking
    /// deletion of a locally stored shared descendant (ADR 0003, ADR 0011).
    UnavailableRetainedObject {
        /// First encountered unavailable retained object CID.
        at: Cid,
    },
    /// A surviving retained root (or a child CID reachable from it) uses an
    /// unsupported CID version or hash algorithm under the active
    /// [`collective_object::FormatPolicy`], so its envelope cannot be verified
    /// to establish safe reachability (ADR 0009).
    UnverifiableRetainedCid {
        /// First encountered unverifiable retained CID.
        at: Cid,
        /// Underlying [`ObjectError`] explaining why the CID is unverifiable.
        source: ObjectError,
    },
    /// A locally held object encountered during reachability analysis failed
    /// canonical envelope, bounds, or policy validation.
    Object {
        /// Bare [`Cid`] of the invalid object.
        cid: Cid,
        /// Underlying [`ObjectError`].
        source: ObjectError,
    },
    /// A `LocalStore` operation failed and all volatile changes were cleanly
    /// rolled back.
    LocalStore(LocalStoreError),
    /// A `LocalStore` operation failed and one or more rollback cleanup steps
    /// also failed.
    IncompleteRollback {
        /// Original [`LocalStoreError`] that caused retirement to fail.
        source: LocalStoreError,
        /// Cleanup failures encountered during rollback.
        cleanup_errors: Vec<RetireRollbackFailure>,
    },
}

impl RetireError {
    /// Return `true` if rollback left partial unpins or deletions behind.
    #[must_use]
    pub const fn is_incomplete_rollback(&self) -> bool {
        matches!(self, Self::IncompleteRollback { .. })
    }
}

impl From<LocalStoreError> for RetireError {
    fn from(err: LocalStoreError) -> Self {
        Self::LocalStore(err)
    }
}

impl fmt::Display for RetireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShutDown => f.write_str("cannot retire edition: host is shut down"),
            Self::RetiredRootsFull {
                required_additional,
                current,
                limit,
            } => write!(
                f,
                "cannot retire edition: local retirement suppression table cannot accommodate {required_additional} additional root(s) ({current}/{limit} occupied)"
            ),
            Self::UnknownRetainedChildren { at, version } => write!(
                f,
                "cannot safely garbage-collect: retained object {at} has unfamiliar envelope version 0x{:02x}",
                version.as_u8()
            ),
            Self::UnavailableRetainedObject { at } => write!(
                f,
                "cannot safely garbage-collect: retained object {at} is unavailable locally"
            ),
            Self::UnverifiableRetainedCid { at, source } => write!(
                f,
                "cannot safely garbage-collect: retained CID {at} is unverifiable: {source}"
            ),
            Self::Object { cid, source } => {
                write!(f, "invalid local object {cid} during retirement: {source}")
            }
            Self::LocalStore(err) => write!(f, "local store error while retiring edition: {err}"),
            Self::IncompleteRollback {
                source,
                cleanup_errors,
            } => write!(
                f,
                "local store error while retiring edition ({source}); rollback incomplete with {} cleanup failure(s)",
                cleanup_errors.len()
            ),
        }
    }
}

impl std::error::Error for RetireError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ShutDown
            | Self::RetiredRootsFull { .. }
            | Self::UnknownRetainedChildren { .. }
            | Self::UnavailableRetainedObject { .. } => None,
            Self::UnverifiableRetainedCid { source, .. } | Self::Object { source, .. } => {
                Some(source)
            }
            Self::LocalStore(err) | Self::IncompleteRollback { source: err, .. } => Some(err),
        }
    }
}

pub(super) fn retire_error_from_blocker(blocker: GcReachabilityBlocker) -> RetireError {
    match blocker {
        GcReachabilityBlocker::UnavailableObject { at } => {
            RetireError::UnavailableRetainedObject { at }
        }
        GcReachabilityBlocker::UnknownChildren { at, version } => {
            RetireError::UnknownRetainedChildren { at, version }
        }
        GcReachabilityBlocker::UnverifiableCid { at, source } => {
            RetireError::UnverifiableRetainedCid { at, source }
        }
    }
}
