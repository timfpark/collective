//! Edition retirement, root unpinning, and safe blind visible-link garbage
//! collection over [`collective_storage::LocalStore`] (ADRs 0001, 0002, 0003,
//! 0008, 0009, 0010, and 0013).
//!
//! Retirement operates strictly on bare [`Cid`] values and host-visible
//! [`collective_object::ObjectEnvelope::links`] — zero decryption keys and
//! zero application entity schemas.
//!
//! Two explicit garbage-collection modes support ADR 0008 Stage 2 Hosting Cost
//! measurement:
//! - [`RetireMode::UnpinOnly`]: removes the root pin, flushes, and leaves newly
//!   orphaned objects intact while reporting exact `remaining_orphaned_cids`
//!   and `remaining_orphaned_bytes`.
//! - [`RetireMode::CollectUnreferenced`]: unpins the retired root(s), deletes
//!   every locally held object reachable from them that is not reachable from
//!   any surviving pinned CID or explicit `retained_roots`, and flushes
//!   atomically with rollback on failure.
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

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::pin::pin;
use std::sync::Arc;

use collective_object::{Cid, EnvelopeVersion, ObjectError, verify_and_decode_envelope};
use collective_runtime::{Either, select_biased};
use collective_storage::LocalStoreError;

use crate::host::{Host, dedup_cids};
use crate::peer::validate_cid_verifiable;

/// Garbage-collection strategy used by [`Host::retire_root`] and
/// [`Host::retire_roots`] (ADR 0003, ADR 0008, ADR 0010).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RetireMode {
    /// Unpin the retired root(s) and flush while leaving newly orphaned local
    /// objects stored so unreclaimed byte overhead remains directly visible in
    /// [`collective_storage::StorageUsage`] (ADR 0008 Stage 2 Hosting Cost).
    UnpinOnly,
    /// Unpin the retired root(s), delete every locally stored object reachable
    /// from them that is not reachable from any surviving pinned CID or
    /// caller-supplied `retained_roots`, and flush (default).
    #[default]
    CollectUnreferenced,
}

/// Options controlling [`Host::retire_root`] and [`Host::retire_roots`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetireOptions {
    /// Whether to keep orphaned objects (`UnpinOnly`) or reclaim unreferenced
    /// local objects (`CollectUnreferenced`).
    pub mode: RetireMode,
    /// Additional root CIDs whose locally reachable subgraphs must be
    /// preserved even if they are not currently pinned in `LocalStore` (for
    /// example, when [`crate::HostConfig::pin_published_roots`] is `false`).
    pub retained_roots: Vec<Cid>,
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
    /// `untrack_roots = true`, protecting all remaining pinned roots).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            mode: RetireMode::CollectUnreferenced,
            retained_roots: Vec::new(),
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

    /// Set the retirement garbage-collection mode.
    #[must_use]
    pub const fn with_mode(mut self, mode: RetireMode) -> Self {
        self.mode = mode;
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
}

/// Durable outcome returned by [`Host::unpin_root`], [`Host::retire_root`],
/// and [`Host::retire_roots`] after [`collective_storage::LocalStore::flush`]
/// succeeds.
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
    /// `retired_roots` that remain referenced by surviving pinned roots or
    /// `retained_roots` and were preserved untouched.
    pub shared_retained_cids: Vec<Cid>,
    /// Canonically sorted unreferenced local object CIDs deleted during this
    /// call (always empty under [`RetireMode::UnpinOnly`]).
    pub deleted_cids: Vec<Cid>,
    /// Exact total raw stored object bytes deleted by `deleted_cids` (`0`
    /// under [`RetireMode::UnpinOnly`]).
    pub reclaimed_bytes: u64,
    /// Canonically sorted unreferenced local object CIDs reachable from
    /// `retired_roots` that remain in `LocalStore` after this call (populated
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
    /// Canonically sorted locally held object CIDs reachable from
    /// `retired_roots` whose orphan status could not be proven because a
    /// surviving retained root (or one of its reachable descendants) was
    /// unavailable locally, carried an unverifiable CID, or used an unfamiliar
    /// envelope version (populated only under [`RetireMode::UnpinOnly`];
    /// [`RetireMode::CollectUnreferenced`] fails closed instead).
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
}

impl fmt::Display for RetireRollbackOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pin => f.write_str("re-pin"),
            Self::RestoreObject => f.write_str("restore object"),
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

    /// Local-first deliberate edition retirement for one obsolete root
    /// `root_cid` (ADR 0002, ADR 0003, ADR 0008, ADR 0010, ADR 0013).
    ///
    /// Serializes with concurrent local publishes, edits, commits, replication
    /// writes/flushes, and cache writes via the host's storage write gate,
    /// operates strictly offline on bare [`Cid`] visible links without
    /// decryption keys, never disturbs objects still reachable from remaining
    /// pinned roots or `options.retained_roots`, rolls back volatile mutations
    /// if `LocalStore` fails (preserving prior tracking, volunteering,
    /// suppression, and publication state on any failure), and — when
    /// `options.untrack_roots` is `true` (the default) — clears tracking and
    /// volunteering, releases the tracked-root slot, aborts stale in-flight
    /// reconciliation work, and locally suppresses automatic re-admission from
    /// peer lists and inbound announcements until an explicit local opt-in.
    ///
    /// # Errors
    ///
    /// Returns [`RetireError`] on shutdown, unknown envelope version on a
    /// surviving retained root (under [`RetireMode::CollectUnreferenced`]),
    /// corrupt local objects, or storage failure.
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
    /// `Commit` `C1`) in a single serialized `LocalStore` transaction and
    /// flush.
    ///
    /// Retiring `[E1, C1, R1]` together ensures `E1`/`C1` no longer keep `R1`
    /// pinned during reachability evaluation while preserving every object
    /// still reachable from surviving pinned roots (such as `E2`, `C2`, `R2`)
    /// or `options.retained_roots`. When `options.untrack_roots` is `true`,
    /// tracking/volunteering clearance and bounded local re-admission
    /// suppression are applied strictly after `LocalStore::flush()` succeeds
    /// (and never on rollback or validation failure).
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
        if retired_roots.is_empty() {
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
        if options.untrack_roots {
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

        let mut surviving_retained_roots: BTreeSet<Cid> = current_pins
            .iter()
            .filter(|cid| !retired_set.contains(*cid))
            .cloned()
            .collect();
        for extra in &options.retained_roots {
            surviving_retained_roots.insert(extra.clone());
        }

        // 1. Collect all CIDs reachable from surviving pinned / retained roots
        //    strictly via local host-visible links (zero keys, zero peer I/O),
        //    plus all objects owned by retained shards, active concurrent shard
        //    admissions, and active cache reservations (ADR 0014).
        //    Fail closed under CollectUnreferenced if retained reachability is
        //    incomplete (unavailable object, unverifiable CID, or unfamiliar
        //    envelope version) so shared descendants can never be deleted.
        let (mut retained_cids, mut retained_reachability_complete) = self
            .collect_local_retained_cids(
                &surviving_retained_roots,
                options.mode == RetireMode::CollectUnreferenced,
                &host_cancel,
            )
            .await?;
        let shard_protected = self
            .collect_retained_shard_protected_refs(
                &BTreeSet::new(),
                None,
                options.mode == RetireMode::CollectUnreferenced,
                &host_cancel,
            )
            .await?;
        retained_cids.extend(shard_protected.object_cids);
        retained_reachability_complete &= shard_protected.complete;

        // 2. Collect all locally stored objects reachable from the retired roots
        //    plus any uncommitted volatile objects written by in-flight
        //    reconciliation passes for those roots (for example under
        //    InspectLinksOnly where the retired root itself is absent locally).
        //    Coordinating their disposition here ensures both retained
        //    reachability (surviving pinned roots + explicit retained_roots)
        //    and the selected RetireMode (UnpinOnly vs CollectUnreferenced) are
        //    honored atomically under the same storage write permit and flush.
        let retirement_walk_roots = if options.untrack_roots {
            let in_flight_writes = self
                .control_state
                .in_flight_pass_writes_for_roots(&retired_roots);
            if in_flight_writes.is_empty() {
                retired_roots.clone()
            } else {
                dedup_cids(retired_roots.iter().cloned().chain(in_flight_writes))
            }
        } else {
            retired_roots.clone()
        };
        let retired_local_objects = self
            .collect_local_retired_objects(&retirement_walk_roots, &host_cancel)
            .await?;

        // 3. Partition retired local objects into shared-retained vs unreferenced
        //    in deterministic canonical CID order.
        let mut shared_retained_cids = Vec::new();
        let mut unreferenced_objects: Vec<(Cid, Arc<[u8]>)> = Vec::new();
        for (cid, raw_bytes) in retired_local_objects {
            if retained_cids.contains(&cid) {
                shared_retained_cids.push(cid);
            } else {
                unreferenced_objects.push((cid, raw_bytes));
            }
        }

        if self.is_shut_down() {
            return Err(RetireError::ShutDown);
        }

        // Atomically re-check live cache reservations and active shard
        // admissions right before entering the mutation phase. Under
        // CollectUnreferenced, commit the final deletion set under
        // `_deletion_guard` so concurrent `reserve_cached_object(s)` calls
        // cannot acquire a guard for a CID committed to deletion while
        // deletes/flush/rollback execute.
        let (unreferenced_objects, _deletion_guard) =
            match options.mode {
                RetireMode::CollectUnreferenced => {
                    let (committed, newly_preserved, guard) = self
                        .shard_state
                        .begin_object_deletions(unreferenced_objects, |(cid, _)| cid, None);
                    if !newly_preserved.is_empty() {
                        shared_retained_cids.extend(newly_preserved);
                        shared_retained_cids.sort();
                        shared_retained_cids.dedup();
                    }
                    (committed, Some(guard))
                }
                RetireMode::UnpinOnly => {
                    let fresh_protected = self.shard_state.protected_object_cids(None);
                    let mut still_unreferenced = Vec::with_capacity(unreferenced_objects.len());
                    let mut added_shared = false;
                    for (cid, raw_bytes) in unreferenced_objects {
                        if fresh_protected.contains(&cid) {
                            shared_retained_cids.push(cid);
                            added_shared = true;
                        } else {
                            still_unreferenced.push((cid, raw_bytes));
                        }
                    }
                    if added_shared {
                        shared_retained_cids.sort();
                        shared_retained_cids.dedup();
                    }
                    (still_unreferenced, None)
                }
            };

        // 4. Execute transactional unpin (+ optional delete) + flush with rollback.
        let mut newly_unpinned: Vec<Cid> = Vec::new();
        let mut deleted_backups: Vec<(Cid, Arc<[u8]>)> = Vec::new();

        for cid in &roots_to_unpin {
            if let Err(err) = self.store.unpin_object(cid).await {
                return Err(self
                    .fail_retire_with_rollback(err, &newly_unpinned, &deleted_backups)
                    .await);
            }
            newly_unpinned.push(cid.clone());
        }

        let (
            deleted_cids,
            reclaimed_bytes,
            remaining_orphaned_cids,
            remaining_orphaned_bytes,
            uncertain_cids,
            uncertain_bytes,
        ) = match options.mode {
            RetireMode::UnpinOnly => {
                let mut cids = Vec::with_capacity(unreferenced_objects.len());
                let mut bytes: u64 = 0;
                for (cid, raw) in unreferenced_objects {
                    bytes = bytes.saturating_add(raw.len() as u64);
                    cids.push(cid);
                }
                if retained_reachability_complete {
                    (Vec::new(), 0, cids, bytes, Vec::new(), 0)
                } else {
                    (Vec::new(), 0, Vec::new(), 0, cids, bytes)
                }
            }
            RetireMode::CollectUnreferenced => {
                debug_assert!(
                    retained_reachability_complete,
                    "CollectUnreferenced must fail closed when retained reachability is incomplete"
                );
                let mut del_cids = Vec::with_capacity(unreferenced_objects.len());
                let mut del_bytes: u64 = 0;
                for (cid, raw) in unreferenced_objects {
                    if let Err(err) = self.store.delete_object(&cid).await {
                        return Err(self
                            .fail_retire_with_rollback(err, &newly_unpinned, &deleted_backups)
                            .await);
                    }
                    del_bytes = del_bytes.saturating_add(raw.len() as u64);
                    del_cids.push(cid.clone());
                    deleted_backups.push((cid, raw));
                }
                (del_cids, del_bytes, Vec::new(), 0, Vec::new(), 0)
            }
        };

        if !newly_unpinned.is_empty() || !deleted_backups.is_empty() {
            if let Err(err) = self.store.flush().await {
                return Err(self
                    .fail_retire_with_rollback(err, &newly_unpinned, &deleted_backups)
                    .await);
            }
            self.control_state.clear_unflushed();
        }

        if !deleted_cids.is_empty() {
            self.remove_reachability_cids(&deleted_cids);
        }

        let untracked_roots = if options.untrack_roots {
            self.control_state.retire_roots(&retired_roots)
        } else {
            Vec::new()
        };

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
    ) -> RetireError {
        let mut cleanup_errors = Vec::new();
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
