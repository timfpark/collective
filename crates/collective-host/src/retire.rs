//! Edition retirement, root unpinning, opt-in history pins, active read-cache
//! reservations, and deterministic blind mark-and-sweep garbage collection over
//! [`collective_storage::LocalStore`] (ADRs 0001, 0002, 0003, 0008, 0009, 0010,
//! 0013, and 0014).
//!
//! Retirement and garbage collection operate strictly on bare [`Cid`] values
//! and host-visible [`collective_object::ObjectEnvelope::links`] — zero
//! decryption keys, zero payload-only commit parent traversal, and zero
//! application entity schemas.
//!
//! Two explicit garbage-collection modes support ADR 0008 Stage 2 Hosting Cost
//! measurement while sharing a single unified [`collective_storage::GcSweepPlanner`]:
//! - [`RetireMode::UnpinOnly`]: removes the root pin, flushes, and leaves
//!   orphaned objects intact while reporting exact `remaining_orphaned_cids`
//!   and `remaining_orphaned_bytes` (or `uncertain_cids` / `uncertain_bytes`
//!   when retained reachability is incomplete).
//! - [`RetireMode::CollectUnreferenced`]: unpins the retired root(s), marks
//!   every surviving pin, pending local commit tip (`collection.local_commits`),
//!   opt-in history pin (`collection.history_pins`), and caller-supplied
//!   [`GcRetention`] (full root, bounded cut, or exact CID set). It fails
//!   closed on incomplete required traversals, sweeps unreferenced objects
//!   (full-store via [`collective_storage::LocalStore::list_object_cids`] by
//!   default), and flushes with rollback on failure.
//!
//! Both modes protect retained shard inventories, active admissions,
//! [`CacheReservation`] and [`crate::CacheReservationGuard`] CIDs, and
//! surviving replication writes. For surviving unpinned tracked roots, GC
//! protects local holdings without requiring a complete copy. This includes
//! detached subtrees recorded in `replication.partial_holdings` across restarts.
//! Unknown children still block deletion; missing objects behind a required
//! pin are not treated as optional replication targets.
//!
//! Deliberate local retirement ([`Host::retire_root`] / [`Host::retire_roots`]
//! with default [`RetireOptions::untrack_roots`] = `true`) is distinct from
//! mere unpinning ([`Host::unpin_root`] or `with_untrack_roots(false)`): after
//! durable `LocalStore::flush()`, deliberate retirement also clears tracking
//! and volunteering for the retired roots, releases their tracked-root slots,
//! aborts stale in-flight reconciliation work for them, and records them in the
//! host's bounded local retirement-suppression table so peer `OP_LIST_ROOTS`
//! polls and inbound `OP_ANNOUNCE_ROOT` hints cannot automatically re-admit or
//! resurrect them until an explicit local opt-in (`Host::track_root`,
//! `Host::volunteer_root`, `Host::announce_root`, or auto-tracked publication).

mod retention;

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::pin::pin;
use std::sync::Arc;

use collective_object::{
    Cid, EnvelopeVersion, ObjectError, ShardDescriptor, verify_and_decode_envelope,
};
use collective_runtime::{Either, select_biased};
use collective_storage::{
    GcPlanError, GcReachabilityBlocker, GcSweepPlanner, LocalStoreError, ShardInventoryReport,
    ShardStructuralReport,
};

pub use collective_storage::GcRetention;
pub use retention::{CacheReservation, HISTORY_PINS_NAMESPACE};
pub(crate) use retention::{
    PARTIAL_HOLDINGS_NAMESPACE, PartialHoldingEntry, decode_partial_holdings,
    encode_partial_holdings,
};

use crate::host::{Host, dedup_cids};
use crate::peer::validate_cid_verifiable;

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

fn retire_error_from_blocker(blocker: GcReachabilityBlocker) -> RetireError {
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

impl Host {
    /// Local-first mere unpinning: removes pin protection from `root_cid` and
    /// flushes `LocalStore` while leaving newly orphaned objects intact and
    /// reporting exact `remaining_orphaned_cids` and
    /// `remaining_orphaned_bytes` (ADR 0008 Stage 2 Hosting Cost).
    ///
    /// Distinct from deliberate retirement ([`Self::retire_root`] /
    /// [`Self::retire_roots`]): mere unpinning does **not** untrack,
    /// unvolunteer, or locally suppress `root_cid` from peer discovery or
    /// announcements.
    ///
    /// Equivalent to calling [`Self::retire_root`] with
    /// `RetireOptions::unpin_only().with_untrack_roots(false)`.
    ///
    /// # Errors
    ///
    /// Returns [`RetireError`] on shutdown, local storage failure, or corrupt
    /// local envelope data.
    pub async fn unpin_root(&self, root_cid: &Cid) -> Result<RetiredEdition, RetireError> {
        self.retire_root(
            root_cid,
            &RetireOptions::unpin_only().with_untrack_roots(false),
        )
        .await
    }

    /// Run a deterministic full-store mark-and-sweep garbage-collection pass
    /// without unpinning any additional roots, delegating directly to
    /// [`Self::retire_roots`] so all retirement and GC operations share a
    /// single unified collector (ADRs 0003, 0008, 0013, 0014).
    ///
    /// Enumerates stored CIDs via [`collective_storage::LocalStore::list_object_cids`],
    /// marks every remaining pin, pending local commit tip, opt-in history
    /// pin, active [`CacheReservation`], surviving in-flight replication
    /// write, and caller-supplied retention, fails closed under
    /// [`RetireMode::CollectUnreferenced`] if any retained traversal cannot be
    /// established, and flushes atomically with rollback on failure.
    ///
    /// Under [`RetireMode::UnpinOnly`], performs a zero-mutation full-store
    /// dry-run inspection reporting `remaining_orphaned_cids` /
    /// `remaining_orphaned_bytes` (or `uncertain_cids` / `uncertain_bytes`
    /// when retained reachability is incomplete).
    ///
    /// # Errors
    ///
    /// Returns the same [`RetireError`] variants as [`Self::retire_roots`].
    pub async fn collect_garbage(
        &self,
        options: &RetireOptions,
    ) -> Result<RetiredEdition, RetireError> {
        let mut sweep_opts = options.clone();
        if sweep_opts.sweep_scope.is_none() {
            sweep_opts.sweep_scope = Some(SweepScope::FullStore);
        }
        self.retire_roots(&[], &sweep_opts).await
    }

    /// Local-first deliberate edition retirement for one obsolete root
    /// `root_cid` (ADR 0002, ADR 0003, ADR 0008, ADR 0010, ADR 0013,
    /// ADR 0014).
    ///
    /// Serializes with concurrent local publishes, edits, commits, replication
    /// writes/flushes, and cache writes via the host's storage write gate,
    /// operates strictly offline on bare [`Cid`] visible links without
    /// decryption keys or payload-only commit parent walks, protects all
    /// surviving pins, pending local tips, opt-in history pins, active cache
    /// reservations, surviving in-flight replication writes, and
    /// caller-supplied retentions (including per-retention stop boundaries and
    /// exact verified CID sets), rolls back volatile mutations if `LocalStore`
    /// fails (preserving prior tracking, volunteering, suppression, and
    /// publication state on any failure), and — when `options.untrack_roots`
    /// is `true` (the default) — clears tracking and volunteering, releases
    /// the tracked-root slot, aborts stale in-flight reconciliation work, and
    /// locally suppresses automatic re-admission from peer lists and inbound
    /// announcements until an explicit local opt-in.
    ///
    /// # Errors
    ///
    /// Returns [`RetireError`] on shutdown, incomplete retained reachability
    /// (unavailable object, unverifiable CID, or unknown envelope version
    /// under [`RetireMode::CollectUnreferenced`]), corrupt local objects, or
    /// storage failure.
    pub async fn retire_root(
        &self,
        root_cid: &Cid,
        options: &RetireOptions,
    ) -> Result<RetiredEdition, RetireError> {
        self.retire_roots(std::slice::from_ref(root_cid), options)
            .await
    }

    /// Atomically retire one or more related obsolete root CIDs (for example,
    /// an edition root `R1` together with its `AccessEnvelope` `E1` and/or
    /// `Commit` `C1`) — or sweep unreferenced objects when `root_cids` is
    /// empty under [`SweepScope::FullStore`] — in a single serialized
    /// `LocalStore` transaction and flush.
    ///
    /// Retiring `[E1, C1, R1]` together ensures `E1`/`C1` no longer keep `R1`
    /// pinned during reachability evaluation while preserving every object
    /// still reachable from surviving pins, pending local commit tips, opt-in
    /// history pins, active cache reservations, surviving in-flight
    /// replication writes, `options.retained_roots`, or `options.retentions`.
    /// When `options.untrack_roots` is `true`, tracking/volunteering clearance
    /// and bounded local re-admission suppression are applied strictly after
    /// `LocalStore::flush()` succeeds (and never on rollback or validation
    /// failure).
    ///
    /// # Errors
    ///
    /// Returns the same [`RetireError`] variants as [`Self::retire_root`].
    pub async fn retire_roots(
        &self,
        root_cids: &[Cid],
        options: &RetireOptions,
    ) -> Result<RetiredEdition, RetireError> {
        if self.is_shut_down() {
            return Err(RetireError::ShutDown);
        }

        let retired_roots = dedup_cids(root_cids.iter().cloned());
        let sweep_scope = options.effective_sweep_scope();
        if retired_roots.is_empty() && sweep_scope == SweepScope::RetiredSubgraph {
            return Ok(RetiredEdition {
                retired_roots: Vec::new(),
                unpinned_roots: Vec::new(),
                untracked_roots: Vec::new(),
                shared_retained_cids: Vec::new(),
                deleted_cids: Vec::new(),
                reclaimed_bytes: 0,
                remaining_orphaned_cids: Vec::new(),
                remaining_orphaned_bytes: 0,
                uncertain_cids: Vec::new(),
                uncertain_bytes: 0,
            });
        }

        let _write_permit = self
            .acquire_storage_write_permit()
            .await
            .map_err(|_| RetireError::ShutDown)?;
        let host_cancel = self.tasks.cancellation_token();
        if host_cancel.is_cancelled() {
            return Err(RetireError::ShutDown);
        }

        // 0. Preflight local retirement-suppression capacity before reading or
        //    mutating LocalStore so an insufficient budget fails atomically
        //    without losing existing suppression guarantees or altering storage.
        if options.untrack_roots && !retired_roots.is_empty() {
            self.control_state.preflight_retire_roots(&retired_roots)?;
        }

        let current_pins = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.store.pinned_cids()),
        )
        .await
        {
            Either::First(()) => return Err(RetireError::ShutDown),
            Either::Second(res) => res?,
        };

        let retired_set: BTreeSet<Cid> = retired_roots.iter().cloned().collect();
        let roots_to_unpin: Vec<Cid> = retired_roots
            .iter()
            .filter(|cid| current_pins.contains(*cid))
            .cloned()
            .collect();

        let surviving_pins: BTreeSet<Cid> = current_pins
            .iter()
            .filter(|cid| !retired_set.contains(*cid))
            .cloned()
            .collect();

        // 1. Gather every automatic and caller-supplied retention source:
        //    - pending offline local commit tips (`collection.local_commits`)
        //    - opt-in archived history / HistoryIndex pins (`collection.history_pins`)
        //    - active in-memory read-cache reservations (`CacheReservation`)
        //    - active in-flight replication pass writes for surviving roots
        //    - caller-supplied `options.retained_roots` and `options.retentions`
        //      (including per-retention stop boundaries and exact verified sets).
        let pending_tips = self
            .load_pending_local_commit_tips_locked(&host_cancel)
            .await?;
        let history_pins = self.load_history_pins_locked(&host_cancel).await?;

        let mut retentions = Vec::with_capacity(
            pending_tips.len().saturating_mul(2)
                + history_pins.len()
                + options.retained_roots.len()
                + options.retentions.len()
                + 2,
        );
        for tip in pending_tips {
            retentions.push(GcRetention::root(tip.commit_cid));
            if let Some(env_cid) = tip.envelope_cid {
                retentions.push(GcRetention::root(env_cid));
            }
        }
        for (_, hist_cid) in history_pins {
            retentions.push(GcRetention::root(hist_cid));
        }

        let fail_closed = options.mode == RetireMode::CollectUnreferenced;
        let shard_protected = self
            .collect_retained_shard_protected_refs(
                &BTreeSet::new(),
                None,
                fail_closed,
                &host_cancel,
            )
            .await?;
        if !shard_protected.object_cids.is_empty() {
            retentions.push(GcRetention::ExactCids(shard_protected.object_cids));
        }

        let excluded_in_flight: &[Cid] = if options.untrack_roots {
            &retired_roots
        } else {
            &[]
        };
        let surviving_in_flight = self
            .control_state
            .in_flight_pass_writes_outside_roots(excluded_in_flight);
        if !surviving_in_flight.is_empty() {
            retentions.push(GcRetention::ExactCids(surviving_in_flight));
        }

        // Protect locally present objects belonging to surviving (non-retired)
        // actively tracked replication roots — including verified partial
        // holdings stored when an ancestor was absent (`InspectLinksOnly` or
        // tight-budget replication), both in-memory and durably persisted in
        // `replication.partial_holdings` so partial replicas survive host
        // reconstruction and offline GC before reconciliation runs.
        // Unlike pins or explicit retained roots, a tracked root not yet pulled
        // from peers does not block GC; however, an unfamiliar envelope version
        // or corrupt local object/metadata on a surviving tracked root or
        // holding still fails closed under CollectUnreferenced.
        let all_tracked_roots: BTreeSet<Cid> = self.tracked_roots().into_iter().collect();
        let surviving_tracked_roots: Vec<Cid> = all_tracked_roots
            .iter()
            .filter(|cid| !retired_set.contains(*cid))
            .cloned()
            .collect();
        let surviving_tracked_set: BTreeSet<Cid> =
            surviving_tracked_roots.iter().cloned().collect();
        let mut surviving_tracked_holdings = self
            .control_state
            .tracked_root_holdings_for_roots(&surviving_tracked_roots);
        let mut retired_persisted_holdings: BTreeSet<Cid> = BTreeSet::new();
        let mut partial_holdings_to_delete: Vec<PartialHoldingEntry> = Vec::new();
        let persisted_partial_entries = self.load_partial_holdings_locked(&host_cancel).await?;
        for entry in persisted_partial_entries {
            if surviving_tracked_set.contains(&entry.root_cid) {
                let decoded = decode_partial_holdings(&entry.raw_value)?;
                surviving_tracked_holdings.extend(decoded);
            } else if retired_set.contains(&entry.root_cid) {
                let decoded = decode_partial_holdings(&entry.raw_value)?;
                retired_persisted_holdings.extend(decoded);
                if options.untrack_roots || options.mode == RetireMode::CollectUnreferenced {
                    partial_holdings_to_delete.push(entry);
                }
            } else if options.mode == RetireMode::CollectUnreferenced {
                // Stale partial-holdings entry whose root was previously
                // released via untrack_root or omitted from ReplicationConfig
                // after restart: reclaim alongside its orphaned objects.
                partial_holdings_to_delete.push(entry);
            }
        }
        let unpinned_surviving_tracked_roots: Vec<Cid> = surviving_tracked_roots
            .into_iter()
            .filter(|cid| !surviving_pins.contains(cid))
            .collect();
        let mut tracked_reachability_blocker: Option<GcReachabilityBlocker> = None;
        if !unpinned_surviving_tracked_roots.is_empty() || !surviving_tracked_holdings.is_empty() {
            let (tracked_present, tracked_blocker) = self
                .collect_local_surviving_tracked_cids(
                    &unpinned_surviving_tracked_roots,
                    &surviving_tracked_holdings,
                    options.mode == RetireMode::CollectUnreferenced,
                    &host_cancel,
                )
                .await?;
            if !tracked_present.is_empty() {
                retentions.push(GcRetention::ExactCids(tracked_present));
            }
            tracked_reachability_blocker = tracked_blocker;
        }

        for extra in &options.retained_roots {
            retentions.push(GcRetention::root(extra.clone()));
        }
        retentions.extend(options.retentions.iter().cloned());

        // 2. Execute the pure deterministic mark phase via `GcSweepPlanner`
        //    strictly over bare CIDs and host-visible `ObjectEnvelope::links`
        //    (zero keys, zero peer I/O, zero payload-only commit parent walks).
        //    Fail closed under CollectUnreferenced on any blocker (unavailable
        //    retained object, unverifiable CID, or UnknownChildren).
        let mut planner = GcSweepPlanner::new(
            &surviving_pins,
            &retentions,
            self.config.bounds,
            self.config.policy,
        );

        while let Some(cid) = planner.next_lookup() {
            if fail_closed && let Some(blocker) = planner.first_blocker() {
                return Err(retire_error_from_blocker(blocker.clone()));
            }
            let outcome = match select_biased(
                pin!(host_cancel.cancelled()),
                pin!(self.store.get_object(&cid)),
            )
            .await
            {
                Either::First(()) => return Err(RetireError::ShutDown),
                Either::Second(Ok(raw_bytes)) => match verify_and_decode_envelope(
                    &cid,
                    &raw_bytes,
                    &self.config.bounds,
                    self.config.policy,
                ) {
                    Ok(envelope) => Ok(Some(Cow::Owned(envelope))),
                    Err(ObjectError::CidMismatch { expected, actual }) => {
                        return Err(RetireError::LocalStore(LocalStoreError::CorruptLocalData(
                            format!(
                                "local object CID mismatch: expected {expected}, actual {actual}"
                            ),
                        )));
                    }
                    Err(err) => Err(err),
                },
                Either::Second(Err(LocalStoreError::UnavailableLocally)) => Ok(None),
                Either::Second(Err(err)) => return Err(RetireError::LocalStore(err)),
            };

            planner
                .record_envelope(&cid, outcome)
                .map_err(|GcPlanError { at, error }| RetireError::Object {
                    cid: at,
                    source: error,
                })?;

            if fail_closed && let Some(blocker) = planner.first_blocker() {
                return Err(retire_error_from_blocker(blocker.clone()));
            }
        }
        if fail_closed && let Some(blocker) = planner.first_blocker() {
            return Err(retire_error_from_blocker(blocker.clone()));
        }

        // 3. Collect locally stored objects reachable from `retired_roots`
        //    (plus verified partial holdings and coordinated in-flight writes
        //    for those retired roots) to report `shared_retained_cids` and
        //    (under RetiredSubgraph) define the candidate set. Any locally
        //    corrupted retired entry fails safely before destructive mutation.
        let retirement_walk_roots = if retired_roots.is_empty() {
            Vec::new()
        } else {
            let retired_holdings = self
                .control_state
                .tracked_root_holdings_for_roots(&retired_roots);
            let in_flight_writes = if options.untrack_roots {
                self.control_state
                    .in_flight_pass_writes_for_roots(&retired_roots)
            } else {
                Vec::new()
            };
            if retired_holdings.is_empty()
                && retired_persisted_holdings.is_empty()
                && in_flight_writes.is_empty()
            {
                retired_roots.clone()
            } else {
                dedup_cids(
                    retired_roots
                        .iter()
                        .cloned()
                        .chain(retired_holdings)
                        .chain(retired_persisted_holdings)
                        .chain(in_flight_writes),
                )
            }
        };

        let retired_local_objects = if retirement_walk_roots.is_empty() {
            BTreeMap::new()
        } else {
            self.collect_local_retired_objects(&retirement_walk_roots, &host_cancel)
                .await?
        };

        // 4. Finalize the deterministic sweep plan against either all stored
        //    CIDs (`LocalStore::list_object_cids`) or the retired subgraph.
        let candidate_cids: Vec<Cid> = match sweep_scope {
            SweepScope::FullStore => match select_biased(
                pin!(host_cancel.cancelled()),
                pin!(self.store.list_object_cids()),
            )
            .await
            {
                Either::First(()) => return Err(RetireError::ShutDown),
                Either::Second(res) => res?,
            },
            SweepScope::RetiredSubgraph => retired_local_objects.keys().cloned().collect(),
        };

        let plan = planner.finish(&candidate_cids);
        if let Some(GcPlanError { at, error }) = plan.hard_error {
            return Err(RetireError::Object {
                cid: at,
                source: error,
            });
        }
        let plan_can_sweep = plan.can_sweep();
        let effective_blocker = plan.first_blocker.or(tracked_reachability_blocker);
        if fail_closed && let Some(blocker) = effective_blocker {
            return Err(retire_error_from_blocker(blocker));
        }
        let reachability_complete =
            plan_can_sweep && effective_blocker.is_none() && shard_protected.complete;

        // 4.5 Under CollectUnreferenced, pre-read and verify restorable raw
        //     backups for every planned deletion before unpinning or deleting
        //     any object. Any locally corrupted or unrestorable entry fails
        //     safely before destructive mutation so a subsequent storage or
        //     flush failure can always roll back cleanly.
        let planned_deletes: Vec<(Cid, Arc<[u8]>)> = if options.mode
            == RetireMode::CollectUnreferenced
        {
            debug_assert!(
                plan_can_sweep && reachability_complete,
                "CollectUnreferenced must fail closed when retained reachability is incomplete"
            );
            let mut prepared = Vec::with_capacity(plan.sweep_cids.len());
            for cid in &plan.sweep_cids {
                debug_assert!(
                    !surviving_pins.contains(cid),
                    "GC sweep plan must never select a surviving pinned CID"
                );
                let raw = if let Some(cached) = retired_local_objects.get(cid) {
                    Arc::clone(cached)
                } else {
                    match select_biased(
                        pin!(host_cancel.cancelled()),
                        pin!(self.store.get_object(cid)),
                    )
                    .await
                    {
                        Either::First(()) => return Err(RetireError::ShutDown),
                        Either::Second(Ok(bytes)) => bytes,
                        Either::Second(Err(LocalStoreError::UnavailableLocally)) => continue,
                        Either::Second(Err(err)) => return Err(RetireError::LocalStore(err)),
                    }
                };
                if let Err(err) = cid.verify_raw_bytes(&raw) {
                    return Err(RetireError::LocalStore(LocalStoreError::CorruptLocalData(
                        format!(
                            "cannot safely back up local object {cid} for atomic rollback: {err}"
                        ),
                    )));
                }
                prepared.push((cid.clone(), raw));
            }
            prepared
        } else {
            Vec::new()
        };

        if self.is_shut_down() {
            return Err(RetireError::ShutDown);
        }

        // 4.6 Atomically re-check live cache reservations and active shard
        //     admissions right before entering the mutation phase. Under
        //     CollectUnreferenced, commit the final deletion set under
        //     `_deletion_guard` so concurrent `reserve_cached_object(s)` calls
        //     cannot acquire a guard for a CID committed to deletion while
        //     deletes/flush/rollback execute.
        let (planned_deletes, mut newly_preserved, _deletion_guard) = match options.mode {
            RetireMode::CollectUnreferenced => {
                let (committed, preserved, guard) =
                    self.shard_state
                        .begin_object_deletions(planned_deletes, |(cid, _)| cid, None);
                (committed, preserved, Some(guard))
            }
            RetireMode::UnpinOnly => (planned_deletes, Vec::new(), None),
        };

        // 5. Execute transactional unpin (+ optional delete + partial-holdings
        //    metadata cleanup) + flush with atomic rollback. Every mutated pin,
        //    deleted object, and deleted metadata entry is recorded immediately
        //    in its rollback set so any single storage or flush failure restores
        //    the complete pre-transaction state cleanly.
        let mut newly_unpinned: Vec<Cid> = Vec::new();
        let mut deleted_backups: Vec<(Cid, Arc<[u8]>)> = Vec::new();
        let mut deleted_partial_holdings: Vec<PartialHoldingEntry> = Vec::new();

        for cid in &roots_to_unpin {
            if let Err(err) = self.store.unpin_object(cid).await {
                return Err(self
                    .fail_retire_with_rollback(
                        err,
                        &newly_unpinned,
                        &deleted_backups,
                        &deleted_partial_holdings,
                        Vec::new(),
                    )
                    .await);
            }
            newly_unpinned.push(cid.clone());
        }

        let mut any_store_mutation = !newly_unpinned.is_empty();
        let (
            deleted_cids,
            reclaimed_bytes,
            remaining_orphaned_cids,
            remaining_orphaned_bytes,
            uncertain_cids,
            uncertain_bytes,
        ) = match options.mode {
            RetireMode::UnpinOnly => {
                let fresh_protected = self.shard_state.protected_object_cids(None);
                let raw_candidates = if plan_can_sweep {
                    plan.sweep_cids
                } else {
                    plan.uncertain_cids
                };
                let mut candidate_orphans = Vec::with_capacity(raw_candidates.len());
                for cid in raw_candidates {
                    if fresh_protected.contains(&cid) {
                        newly_preserved.push(cid);
                    } else {
                        candidate_orphans.push(cid);
                    }
                }
                let mut bytes: u64 = 0;
                for cid in &candidate_orphans {
                    let size = match self
                        .lookup_candidate_size(cid, &retired_local_objects)
                        .await
                    {
                        Ok(sz) => sz,
                        Err(err) => {
                            return Err(self
                                .fail_retire_with_rollback(
                                    err,
                                    &newly_unpinned,
                                    &deleted_backups,
                                    &deleted_partial_holdings,
                                    Vec::new(),
                                )
                                .await);
                        }
                    };
                    bytes = bytes.saturating_add(size);
                }
                if reachability_complete {
                    (Vec::new(), 0, candidate_orphans, bytes, Vec::new(), 0)
                } else {
                    (Vec::new(), 0, Vec::new(), 0, candidate_orphans, bytes)
                }
            }
            RetireMode::CollectUnreferenced => {
                let mut del_cids = Vec::with_capacity(planned_deletes.len());
                let mut del_bytes: u64 = 0;
                for (cid, raw) in planned_deletes {
                    debug_assert!(
                        !self.is_cache_reserved(&cid),
                        "storage_write_gate serializes cache reservation acquisition against GC sweeps"
                    );
                    if let Err(err) = self.store.delete_object(&cid).await {
                        return Err(self
                            .fail_retire_with_rollback(
                                err,
                                &newly_unpinned,
                                &deleted_backups,
                                &deleted_partial_holdings,
                                Vec::new(),
                            )
                            .await);
                    }
                    any_store_mutation = true;
                    del_bytes = del_bytes.saturating_add(raw.len() as u64);
                    del_cids.push(cid.clone());
                    deleted_backups.push((cid, raw));
                }
                (del_cids, del_bytes, Vec::new(), 0, Vec::new(), 0)
            }
        };

        for entry in partial_holdings_to_delete {
            match self
                .store
                .delete_metadata(&PARTIAL_HOLDINGS_NAMESPACE, &entry.key)
                .await
            {
                Ok(()) => {
                    any_store_mutation = true;
                    deleted_partial_holdings.push(entry);
                }
                Err(LocalStoreError::UnavailableLocally) => {}
                Err(err) => {
                    return Err(self
                        .fail_retire_with_rollback(
                            err,
                            &newly_unpinned,
                            &deleted_backups,
                            &deleted_partial_holdings,
                            Vec::new(),
                        )
                        .await);
                }
            }
        }

        if any_store_mutation {
            if let Err(err) = self.store.flush().await {
                return Err(self
                    .fail_retire_with_rollback(
                        err,
                        &newly_unpinned,
                        &deleted_backups,
                        &deleted_partial_holdings,
                        Vec::new(),
                    )
                    .await);
            }
            self.control_state.clear_unflushed();
            self.shard_state.clear_unflushed();
        }

        if !deleted_cids.is_empty() {
            self.remove_reachability_cids(&deleted_cids);
            self.control_state
                .prune_tracked_root_holdings(&deleted_cids);
        }

        let untracked_roots = if options.untrack_roots && !retired_roots.is_empty() {
            self.control_state.retire_roots(&retired_roots)
        } else {
            Vec::new()
        };

        let newly_preserved_set: BTreeSet<Cid> = newly_preserved.into_iter().collect();
        let shared_retained_cids: Vec<Cid> = retired_local_objects
            .keys()
            .filter(|cid| plan.live_cids.contains(*cid) || newly_preserved_set.contains(*cid))
            .cloned()
            .collect();

        Ok(RetiredEdition {
            retired_roots,
            unpinned_roots: newly_unpinned,
            untracked_roots,
            shared_retained_cids,
            deleted_cids,
            reclaimed_bytes,
            remaining_orphaned_cids,
            remaining_orphaned_bytes,
            uncertain_cids,
            uncertain_bytes,
        })
    }

    pub(crate) async fn collect_local_retained_cids(
        &self,
        roots: &BTreeSet<Cid>,
        fail_closed_on_incomplete: bool,
        host_cancel: &collective_runtime::CancellationToken,
    ) -> Result<(BTreeSet<Cid>, bool), RetireError> {
        collect_local_retained_cids_in_store(
            self.store.as_ref(),
            &self.config.bounds,
            self.config.policy,
            roots,
            fail_closed_on_incomplete,
            host_cancel,
        )
        .await
    }

    async fn lookup_candidate_size(
        &self,
        cid: &Cid,
        cached_objects: &BTreeMap<Cid, Arc<[u8]>>,
    ) -> Result<u64, LocalStoreError> {
        if let Some(raw) = cached_objects.get(cid) {
            return Ok(raw.len() as u64);
        }
        match self.store.object_size(cid).await {
            Ok(size) => Ok(size),
            Err(LocalStoreError::UnavailableLocally) => Ok(0),
            Err(err) => Err(err),
        }
    }

    async fn collect_local_surviving_tracked_cids(
        &self,
        roots: &[Cid],
        holdings: &BTreeSet<Cid>,
        fail_closed_on_unknown: bool,
        host_cancel: &collective_runtime::CancellationToken,
    ) -> Result<(BTreeSet<Cid>, Option<GcReachabilityBlocker>), RetireError> {
        let mut visited: BTreeSet<Cid> = BTreeSet::new();
        let mut queue: VecDeque<Cid> = VecDeque::new();
        let mut present: BTreeSet<Cid> = BTreeSet::new();
        let mut first_blocker: Option<GcReachabilityBlocker> = None;

        for cid in roots.iter().chain(holdings.iter()) {
            if visited.insert(cid.clone()) {
                queue.push_back(cid.clone());
            }
        }

        while let Some(cid) = queue.pop_front() {
            if let Err(source) = validate_cid_verifiable(&cid, self.config.policy) {
                present.insert(cid.clone());
                let blocker = GcReachabilityBlocker::UnverifiableCid { at: cid, source };
                if fail_closed_on_unknown {
                    return Err(retire_error_from_blocker(blocker));
                }
                if first_blocker.is_none() {
                    first_blocker = Some(blocker);
                }
                continue;
            }
            let raw_bytes = match select_biased(
                pin!(host_cancel.cancelled()),
                pin!(self.store.get_object(&cid)),
            )
            .await
            {
                Either::First(()) => return Err(RetireError::ShutDown),
                Either::Second(Ok(bytes)) => bytes,
                // An unpinned background-tracked root (or its child) may not
                // yet have been pulled from peers; never block GC on absent
                // unpinned replication targets.
                Either::Second(Err(LocalStoreError::UnavailableLocally)) => continue,
                Either::Second(Err(err)) => return Err(RetireError::LocalStore(err)),
            };

            match verify_and_decode_envelope(
                &cid,
                &raw_bytes,
                &self.config.bounds,
                self.config.policy,
            ) {
                Ok(envelope) => {
                    for link in envelope.links() {
                        if visited.insert(link.clone()) {
                            queue.push_back(link.clone());
                        }
                    }
                    present.insert(cid);
                }
                Err(ObjectError::UnknownEnvelopeVersion { version }) => {
                    present.insert(cid.clone());
                    let blocker = GcReachabilityBlocker::UnknownChildren { at: cid, version };
                    if fail_closed_on_unknown {
                        return Err(retire_error_from_blocker(blocker));
                    }
                    if first_blocker.is_none() {
                        first_blocker = Some(blocker);
                    }
                }
                Err(ObjectError::CidMismatch { expected, actual }) => {
                    return Err(RetireError::LocalStore(LocalStoreError::CorruptLocalData(
                        format!("local object CID mismatch: expected {expected}, actual {actual}"),
                    )));
                }
                Err(source) => return Err(RetireError::Object { cid, source }),
            }
        }

        Ok((present, first_blocker))
    }

    async fn collect_local_retired_objects(
        &self,
        roots: &[Cid],
        host_cancel: &collective_runtime::CancellationToken,
    ) -> Result<BTreeMap<Cid, Arc<[u8]>>, RetireError> {
        let mut visited: BTreeSet<Cid> = BTreeSet::new();
        let mut queue: VecDeque<Cid> = VecDeque::new();
        let mut local_objects: BTreeMap<Cid, Arc<[u8]>> = BTreeMap::new();

        for root in roots {
            if visited.insert(root.clone()) {
                queue.push_back(root.clone());
            }
        }

        while let Some(cid) = queue.pop_front() {
            if validate_cid_verifiable(&cid, self.config.policy).is_err() {
                continue;
            }
            let raw_bytes = match select_biased(
                pin!(host_cancel.cancelled()),
                pin!(self.store.get_object(&cid)),
            )
            .await
            {
                Either::First(()) => return Err(RetireError::ShutDown),
                Either::Second(Ok(bytes)) => bytes,
                Either::Second(Err(LocalStoreError::UnavailableLocally)) => continue,
                Either::Second(Err(err)) => return Err(RetireError::LocalStore(err)),
            };

            match verify_and_decode_envelope(
                &cid,
                &raw_bytes,
                &self.config.bounds,
                self.config.policy,
            ) {
                Ok(envelope) => {
                    for link in envelope.links() {
                        if visited.insert(link.clone()) {
                            queue.push_back(link.clone());
                        }
                    }
                    local_objects.insert(cid, raw_bytes);
                }
                Err(ObjectError::UnknownEnvelopeVersion { .. }) => {
                    // Intact object with unfamiliar envelope: record the object
                    // itself without assuming anything about its children.
                    local_objects.insert(cid, raw_bytes);
                }
                Err(ObjectError::CidMismatch { expected, actual }) => {
                    return Err(RetireError::LocalStore(LocalStoreError::CorruptLocalData(
                        format!("local object CID mismatch: expected {expected}, actual {actual}"),
                    )));
                }
                Err(source) => return Err(RetireError::Object { cid, source }),
            }
        }

        Ok(local_objects)
    }

    async fn fail_retire_with_rollback(
        &self,
        source: LocalStoreError,
        newly_unpinned: &[Cid],
        deleted_backups: &[(Cid, Arc<[u8]>)],
        deleted_partial_holdings: &[PartialHoldingEntry],
        mut cleanup_errors: Vec<RetireRollbackFailure>,
    ) -> RetireError {
        for entry in deleted_partial_holdings.iter().rev() {
            if let Err(error) = self
                .store
                .put_metadata(
                    &PARTIAL_HOLDINGS_NAMESPACE,
                    &entry.key,
                    Arc::clone(&entry.raw_value),
                )
                .await
            {
                cleanup_errors.push(RetireRollbackFailure {
                    cid: entry.root_cid.clone(),
                    operation: RetireRollbackOperation::RestoreMetadata,
                    error,
                });
            }
        }
        for (cid, raw_bytes) in deleted_backups.iter().rev() {
            if let Err(error) = self.store.put_object(cid, Arc::clone(raw_bytes)).await {
                cleanup_errors.push(RetireRollbackFailure {
                    cid: cid.clone(),
                    operation: RetireRollbackOperation::RestoreObject,
                    error,
                });
            }
        }
        for cid in newly_unpinned.iter().rev() {
            if let Err(error) = self.store.pin_object(cid).await {
                cleanup_errors.push(RetireRollbackFailure {
                    cid: cid.clone(),
                    operation: RetireRollbackOperation::Pin,
                    error,
                });
            }
        }
        if cleanup_errors.is_empty() {
            RetireError::LocalStore(source)
        } else {
            RetireError::IncompleteRollback {
                source,
                cleanup_errors,
            }
        }
    }
}

pub(crate) async fn collect_local_retained_cids_in_store(
    store: &dyn collective_storage::LocalStore,
    bounds: &collective_object::ObjectBounds,
    policy: collective_object::FormatPolicy,
    roots: &BTreeSet<Cid>,
    fail_closed_on_incomplete: bool,
    host_cancel: &collective_runtime::CancellationToken,
) -> Result<(BTreeSet<Cid>, bool), RetireError> {
    let mut retained: BTreeSet<Cid> = BTreeSet::new();
    let mut queue: VecDeque<Cid> = VecDeque::new();
    let mut complete = true;
    for root in roots {
        if retained.insert(root.clone()) {
            queue.push_back(root.clone());
        }
    }

    while let Some(cid) = queue.pop_front() {
        if let Err(source) = validate_cid_verifiable(&cid, policy) {
            if fail_closed_on_incomplete {
                return Err(RetireError::UnverifiableRetainedCid { at: cid, source });
            }
            complete = false;
            continue;
        }
        let raw_bytes = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(store.get_object(&cid)),
        )
        .await
        {
            Either::First(()) => return Err(RetireError::ShutDown),
            Either::Second(Ok(bytes)) => bytes,
            Either::Second(Err(LocalStoreError::UnavailableLocally)) => {
                if fail_closed_on_incomplete {
                    return Err(RetireError::UnavailableRetainedObject { at: cid.clone() });
                }
                complete = false;
                continue;
            }
            Either::Second(Err(err)) => return Err(RetireError::LocalStore(err)),
        };

        match verify_and_decode_envelope(&cid, &raw_bytes, bounds, policy) {
            Ok(envelope) => {
                for link in envelope.links() {
                    if retained.insert(link.clone()) {
                        queue.push_back(link.clone());
                    }
                }
            }
            Err(ObjectError::UnknownEnvelopeVersion { version }) => {
                if fail_closed_on_incomplete {
                    return Err(RetireError::UnknownRetainedChildren { at: cid, version });
                }
                complete = false;
            }
            Err(ObjectError::CidMismatch { expected, actual }) => {
                return Err(RetireError::LocalStore(LocalStoreError::CorruptLocalData(
                    format!("local object CID mismatch: expected {expected}, actual {actual}"),
                )));
            }
            Err(source) => return Err(RetireError::Object { cid, source }),
        }
    }

    Ok((retained, complete))
}
