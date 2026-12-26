//! Unpinning, mark-and-sweep collection, and rollback under one storage write permit.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::sync::Arc;

use collective_object::{Cid, ObjectError, verify_and_decode_envelope};
use collective_runtime::{Either, select_biased};
use collective_storage::{
    GcPlanError, GcReachabilityBlocker, GcRetention, GcSweepPlanner, LocalStoreError,
};

use crate::host::{Host, dedup_cids};

#[cfg(doc)]
use super::CacheReservation;
use super::types::{
    RetireError, RetireMode, RetireOptions, RetireRollbackFailure, RetireRollbackOperation,
    RetiredEdition, SweepScope, retire_error_from_blocker,
};
use super::{PARTIAL_HOLDINGS_NAMESPACE, PartialHoldingEntry, decode_partial_holdings};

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
