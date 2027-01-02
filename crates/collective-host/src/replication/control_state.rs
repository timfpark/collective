//! Root tracking, publication reservations, and pass accounting shared by the
//! host, peer handler, and replication engine.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Mutex;

use collective_object::{Cid, FormatPolicy};
use collective_runtime::{CancellationToken, Sender};
use collective_transport::PeerId;

use crate::peer::validate_cid_verifiable;
use crate::retire::RetireError;
use crate::wire::MAX_LIST_ROOTS_ENTRIES;

#[cfg(doc)]
use super::ReplicationEngine;
use super::{
    DEFAULT_MAX_RETIRED_ROOTS, DEFAULT_MAX_TRACKED_ROOTS, HostProtocolStateDiagnostics,
    ReplicationConfig, ReplicationError, ReplicationStats,
};

/// Fixed per-root bookkeeping bytes charged in
/// [`HostProtocolStateDiagnostics::state_bytes`] for the 1-byte volunteer flag.
const TRACKED_ROOT_FLAG_BYTES: u64 = 1;

/// Fixed per-root bookkeeping bytes charged in
/// [`HostProtocolStateDiagnostics::state_bytes`] for the `u64` monotonic
/// tracking generation stored alongside each tracked root.
const TRACKED_ROOT_GENERATION_BYTES: u64 = 8;

#[derive(Debug)]
struct TrackedRootEntry {
    track_gen: u64,
    cancel: CancellationToken,
    /// Verified locally held object CIDs observed or stored while reconciling
    /// this tracked root (including descendants retained when an ancestor is
    /// absent under `InspectLinksOnly` or tight-budget partial replication).
    /// Persisted across `LocalStore::flush()` in memory until this root is
    /// untracked or retired so full-store GC protects durable partial replicas
    /// with zero peer I/O.
    local_holdings: BTreeSet<Cid>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StaleWriteDisposition {
    /// A concurrent `Host::retire_roots` transaction already coordinated the
    /// disposition of all uncommitted volatile writes recorded for this
    /// `(root_cid, track_gen)` against surviving retained reachability and the
    /// selected `RetireMode`.
    HandledByRetire,
}

#[derive(Debug, Default)]
struct ControlStateInner {
    /// Active tracked bare root CIDs mapped to their monotonic insertion
    /// generation (`track_gen`) and root-scoped cancellation token so stale
    /// in-flight reconciliation passes and outbound broadcasts abort
    /// immediately if a root is untracked, retired, or re-tracked concurrently.
    tracked_roots: BTreeMap<Cid, TrackedRootEntry>,
    /// Per-CID active publication reservations so untracking a root mid-publish
    /// cannot release its reserved capacity prematurely before commit/rollback.
    ///
    /// Invariant: `|tracked_roots.keys() ∪ reserved_roots.keys()| <= max_tracked_roots`.
    reserved_roots: BTreeMap<Cid, usize>,
    volunteered_roots: BTreeSet<Cid>,
    /// Bounded local retirement-suppression set holding deliberately retired
    /// bare root [`Cid`]s until an explicit local opt-in (`track_root`,
    /// `volunteer_root`, `announce_root`, or auto-tracked publication).
    /// Existing entries are never silently evicted.
    ///
    /// Invariants:
    /// - Strictly disjoint from `tracked_roots`.
    /// - `retired_roots.len() <= max_retired_roots`.
    retired_roots: BTreeSet<Cid>,
    /// Transient map of uncommitted volatile object CIDs newly written by an
    /// active reconciliation pass for `(root_cid, track_gen)` so a concurrent
    /// `Host::retire_roots` transaction can coordinate their exact disposition
    /// under `storage_write_gate`.
    in_flight_pass_writes: BTreeMap<(Cid, u64), Vec<Cid>>,
    /// Transient disposition recorded by `Host::retire_roots` for invalidated
    /// active reconciliation passes so resuming passes do not delete objects
    /// retained by surviving roots or preserved under `RetireMode::UnpinOnly`.
    stale_write_dispositions: BTreeMap<(Cid, u64), StaleWriteDisposition>,
    next_seq: u64,
    unflushed_objects: BTreeSet<Cid>,
    stats: ReplicationStats,
    last_error: Option<ReplicationError>,
}

impl ControlStateInner {
    fn next_monotonic_seq(&mut self) -> u64 {
        self.next_seq = self.next_seq.saturating_add(1);
        self.next_seq
    }

    fn occupied_root_slots(&self) -> usize {
        let untracked_reserved = self
            .reserved_roots
            .keys()
            .filter(|cid| !self.tracked_roots.contains_key(*cid))
            .count();
        self.tracked_roots.len().saturating_add(untracked_reserved)
    }

    fn can_accommodate_root(&self, cid: &Cid, max_tracked_roots: usize) -> bool {
        self.tracked_roots.contains_key(cid)
            || self.reserved_roots.contains_key(cid)
            || self.occupied_root_slots() < max_tracked_roots
    }

    fn release_root_reservation(&mut self, cid: &Cid) {
        if let Some(count) = self.reserved_roots.get_mut(cid) {
            if *count <= 1 {
                self.reserved_roots.remove(cid);
            } else {
                *count -= 1;
            }
        }
    }

    fn clear_retired_root(&mut self, cid: &Cid) -> bool {
        self.retired_roots.remove(cid)
    }

    /// Insert `cid` into `tracked_roots` (preserving existing generation and
    /// cancellation token if already tracked) and clear any prior local
    /// retirement suppression. Returns `(newly_inserted, track_gen, cancel)`.
    fn insert_tracked_root(&mut self, cid: Cid) -> (bool, u64, CancellationToken) {
        self.clear_retired_root(&cid);
        if let Some(existing) = self.tracked_roots.get(&cid) {
            (false, existing.track_gen, existing.cancel.clone())
        } else {
            let track_gen = self.next_monotonic_seq();
            let cancel = CancellationToken::new();
            self.tracked_roots.insert(
                cid,
                TrackedRootEntry {
                    track_gen,
                    cancel: cancel.clone(),
                    local_holdings: BTreeSet::new(),
                },
            );
            (true, track_gen, cancel)
        }
    }

    fn remove_tracked_root(&mut self, cid: &Cid) -> bool {
        if let Some(entry) = self.tracked_roots.remove(cid) {
            entry.cancel.cancel();
            true
        } else {
            false
        }
    }

    /// Remove `cid` from `tracked_roots` and `volunteered_roots`, cancel its
    /// root-scoped token, coordinate any active in-flight pass writes, and
    /// record `cid` in the bounded local `retired_roots` suppression set.
    /// Caller must have preflighted capacity under `storage_write_gate`.
    /// Returns `true` if `cid` was previously tracked.
    fn record_retired_root(
        &mut self,
        cid: Cid,
        verifiable: bool,
        max_retired_roots: usize,
    ) -> bool {
        self.volunteered_roots.remove(&cid);
        let was_tracked = self.remove_tracked_root(&cid);

        let matching_passes: Vec<(Cid, u64)> = self
            .in_flight_pass_writes
            .keys()
            .filter(|(pass_cid, _)| pass_cid == &cid)
            .cloned()
            .collect();
        for key in matching_passes {
            self.in_flight_pass_writes.remove(&key);
            self.stale_write_dispositions
                .insert(key, StaleWriteDisposition::HandledByRetire);
        }

        if verifiable {
            self.retired_roots.insert(cid);
            debug_assert!(self.retired_roots.len() <= max_retired_roots);
        }
        was_tracked
    }
}

/// RAII registration cleaning up transient in-flight pass write tracking and
/// stale-write disposition entries when `reconcile_single_root` exits via
/// normal return, error, cancellation, or drop.
pub(super) struct RootPassRegistration<'a> {
    control_state: &'a HostControlState,
    root_cid: Cid,
    track_gen: u64,
}

impl<'a> RootPassRegistration<'a> {
    pub(super) fn new(control_state: &'a HostControlState, root_cid: Cid, track_gen: u64) -> Self {
        Self {
            control_state,
            root_cid,
            track_gen,
        }
    }
}

impl Drop for RootPassRegistration<'_> {
    fn drop(&mut self) {
        self.control_state
            .unregister_in_flight_pass(&self.root_cid, self.track_gen);
    }
}

/// Completed replication work accumulated incrementally during a single
/// reconciliation pass so partial work preceding a storage error,
/// cancellation, or synchronous future drop is never lost from cumulative
/// diagnostics.
#[derive(Debug, Default)]
pub(crate) struct PassWork {
    pub(crate) roots_discovered: u64,
    pub(crate) objects_pulled: u64,
    pub(crate) bytes_pulled: u64,
    pub(crate) corrupt_rejections: u64,
    pub(crate) flushes_completed: u64,
    pub(crate) budget_exhausted: bool,
    pub(crate) unknown_envelope_encounters: u64,
}

/// RAII guard committing accumulated [`PassWork`] to [`HostControlState`] on
/// normal pass completion, error return, or synchronous future destruction
/// (such as [`collective_runtime::TaskGroup::shutdown`] or dropping a pending
/// manual reconciliation future).
pub(super) struct PassWorkGuard<'a> {
    control_state: &'a HostControlState,
    work: PassWork,
    committed: bool,
}

impl<'a> PassWorkGuard<'a> {
    pub(super) fn new(control_state: &'a HostControlState) -> Self {
        Self {
            control_state,
            work: PassWork::default(),
            committed: false,
        }
    }

    pub(super) fn work_mut(&mut self) -> &mut PassWork {
        &mut self.work
    }

    pub(super) fn finish_success(mut self) {
        self.committed = true;
        self.control_state.record_pass_success(&self.work);
    }

    pub(super) fn finish_failure(mut self, error: &ReplicationError) {
        self.committed = true;
        self.control_state.record_pass_failure(&self.work, error);
    }
}

impl Drop for PassWorkGuard<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.committed = true;
            self.control_state.record_pass_aborted(&self.work);
        }
    }
}

/// RAII reservation guaranteeing a tracked-root slot for a specific CID during
/// an in-flight local publish (`Host::publish_dag` /
/// `Host::publish_access_envelope`) so automatic tracking never fails or
/// exceeds `max_tracked_roots` after `LocalStore::flush` succeeds and never
/// leaks capacity on rollback.
pub(crate) struct TrackedRootReservation<'a> {
    state: &'a HostControlState,
    root_cid: Cid,
    active: bool,
}

impl TrackedRootReservation<'_> {
    pub(crate) fn commit(mut self, notify: bool) {
        let newly_inserted = {
            let mut inner = self
                .state
                .inner
                .lock()
                .expect("host control state lock poisoned");
            if self.active {
                inner.release_root_reservation(&self.root_cid);
                self.active = false;
            }
            let (inserted, _, _) = inner.insert_tracked_root(self.root_cid.clone());
            debug_assert!(inner.tracked_roots.len() <= self.state.max_tracked_roots);
            inserted
        };
        if notify && newly_inserted {
            self.state.wake_replication();
        }
    }
}

impl Drop for TrackedRootReservation<'_> {
    fn drop(&mut self) {
        if self.active {
            let mut inner = self
                .state
                .inner
                .lock()
                .expect("host control state lock poisoned");
            inner.release_root_reservation(&self.root_cid);
            self.active = false;
        }
    }
}

/// Thread-safe protocol control state shared between [`crate::Host`],
/// [`crate::HostPeerHandler`], and [`ReplicationEngine`].
///
/// Lock discipline: never held across `.await` points.
pub(crate) struct HostControlState {
    inner: Mutex<ControlStateInner>,
    max_tracked_roots: usize,
    max_retired_roots: usize,
    accept_announced_roots: bool,
    policy: FormatPolicy,
    wake_tx: Option<Sender<()>>,
}

impl fmt::Debug for HostControlState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        f.debug_struct("HostControlState")
            .field("tracked_roots", &inner.tracked_roots.len())
            .field("volunteered_roots", &inner.volunteered_roots.len())
            .field("retired_roots", &inner.retired_roots.len())
            .field("unflushed_objects", &inner.unflushed_objects.len())
            .field("max_tracked_roots", &self.max_tracked_roots)
            .field("max_retired_roots", &self.max_retired_roots)
            .field("accept_announced_roots", &self.accept_announced_roots)
            .finish()
    }
}

impl HostControlState {
    pub(crate) fn new(
        policy: FormatPolicy,
        replication: Option<&ReplicationConfig>,
        wake_tx: Option<Sender<()>>,
    ) -> Self {
        let mut inner = ControlStateInner::default();
        let (max_tracked_roots, max_retired_roots, accept_announced_roots) = match replication {
            Some(cfg) => {
                let cap = cfg.effective_max_tracked_roots();
                for root in &cfg.tracked_roots {
                    if inner.tracked_roots.len() < cap
                        && validate_cid_verifiable(root, policy).is_ok()
                    {
                        inner.insert_tracked_root(root.clone());
                    }
                }
                for root in &cfg.volunteered_roots {
                    if validate_cid_verifiable(root, policy).is_ok()
                        && (inner.tracked_roots.contains_key(root)
                            || inner.tracked_roots.len() < cap)
                    {
                        inner.insert_tracked_root(root.clone());
                        inner.volunteered_roots.insert(root.clone());
                    }
                }
                (cap, cfg.max_retired_roots, cfg.accept_announced_roots)
            }
            None => (DEFAULT_MAX_TRACKED_ROOTS, DEFAULT_MAX_RETIRED_ROOTS, false),
        };

        Self {
            inner: Mutex::new(inner),
            max_tracked_roots,
            max_retired_roots,
            accept_announced_roots,
            policy,
            wake_tx,
        }
    }

    pub(crate) const fn max_tracked_roots(&self) -> usize {
        self.max_tracked_roots
    }

    pub(crate) const fn max_retired_roots(&self) -> usize {
        self.max_retired_roots
    }

    pub(crate) fn accepts_announced_roots(&self) -> bool {
        self.accept_announced_roots
    }

    pub(crate) fn mark_unflushed(&self, cid: Cid) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner.unflushed_objects.insert(cid);
    }

    pub(crate) fn unmark_unflushed(&self, cid: &Cid) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner.unflushed_objects.remove(cid);
    }

    pub(crate) fn clear_unflushed(&self) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner.unflushed_objects.clear();
    }

    pub(crate) fn is_unflushed(&self, cid: &Cid) -> bool {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        inner.unflushed_objects.contains(cid)
    }

    pub(crate) fn has_unflushed_objects(&self) -> bool {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        !inner.unflushed_objects.is_empty()
    }

    pub(crate) fn reserve_tracked_root(
        &self,
        root_cid: &Cid,
    ) -> Result<super::TrackedRootReservation<'_>, usize> {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        if inner.can_accommodate_root(root_cid, self.max_tracked_roots) {
            *inner.reserved_roots.entry(root_cid.clone()).or_insert(0) += 1;
            debug_assert!(inner.occupied_root_slots() <= self.max_tracked_roots);
            Ok(TrackedRootReservation {
                state: self,
                root_cid: root_cid.clone(),
                active: true,
            })
        } else {
            Err(self.max_tracked_roots)
        }
    }

    /// Explicit local opt-in to track `root_cid` (clears any prior local
    /// retirement suppression for `root_cid` only when accepted), returning
    /// its active `(track_gen, root_cancel)` pair on success.
    pub(crate) fn track_root_with_gen(
        &self,
        root_cid: Cid,
        notify: bool,
    ) -> Option<(u64, CancellationToken)> {
        if validate_cid_verifiable(&root_cid, self.policy).is_err() {
            return None;
        }
        let (result, newly_inserted) = {
            let mut inner = self.inner.lock().expect("host control state lock poisoned");
            if let Some(existing) = inner.tracked_roots.get(&root_cid) {
                (Some((existing.track_gen, existing.cancel.clone())), false)
            } else if inner.can_accommodate_root(&root_cid, self.max_tracked_roots) {
                let (inserted, track_gen, cancel) = inner.insert_tracked_root(root_cid);
                debug_assert!(inner.occupied_root_slots() <= self.max_tracked_roots);
                (Some((track_gen, cancel)), inserted)
            } else {
                (None, false)
            }
        };
        if notify && newly_inserted {
            self.wake_replication();
        }
        result
    }

    /// Explicit local opt-in to track `root_cid` (clears any prior local
    /// retirement suppression for `root_cid` only when accepted).
    pub(crate) fn track_root(&self, root_cid: Cid, notify: bool) -> bool {
        self.track_root_with_gen(root_cid, notify).is_some()
    }

    /// Plain one-time untrack without recording local retirement suppression.
    pub(crate) fn untrack_root(&self, root_cid: &Cid) -> bool {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner.volunteered_roots.remove(root_cid);
        inner.remove_tracked_root(root_cid)
    }

    /// Preflight local retirement-suppression capacity for a complete
    /// deduplicated retirement batch before mutating `LocalStore`.
    pub(crate) fn preflight_retire_roots(&self, root_cids: &[Cid]) -> Result<(), RetireError> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        let current = inner.retired_roots.len();
        let required_additional = root_cids
            .iter()
            .filter(|cid| {
                validate_cid_verifiable(cid, self.policy).is_ok()
                    && !inner.retired_roots.contains(*cid)
            })
            .count();
        if current.saturating_add(required_additional) > self.max_retired_roots {
            return Err(RetireError::RetiredRootsFull {
                required_additional,
                current,
                limit: self.max_retired_roots,
            });
        }
        Ok(())
    }

    pub(crate) fn record_in_flight_pass_write(&self, root_cid: &Cid, track_gen: u64, cid: Cid) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner
            .in_flight_pass_writes
            .entry((root_cid.clone(), track_gen))
            .or_default()
            .push(cid);
    }

    pub(crate) fn in_flight_pass_writes_for_roots(&self, root_cids: &[Cid]) -> Vec<Cid> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        let mut cids = Vec::new();
        for ((pass_root, _), writes) in &inner.in_flight_pass_writes {
            if root_cids.contains(pass_root) {
                cids.extend(writes.iter().cloned());
            }
        }
        cids
    }

    /// Return all uncommitted volatile writes belonging to active in-flight
    /// reconciliation passes whose root is **not** in `excluded_roots`, so a
    /// full-store GC sweep never deletes objects mid-pull for a surviving
    /// root.
    pub(crate) fn in_flight_pass_writes_outside_roots(
        &self,
        excluded_roots: &[Cid],
    ) -> BTreeSet<Cid> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        let mut cids = BTreeSet::new();
        for ((pass_root, _), writes) in &inner.in_flight_pass_writes {
            if !excluded_roots.contains(pass_root) {
                cids.extend(writes.iter().cloned());
            }
        }
        cids
    }

    pub(crate) fn clear_in_flight_pass_writes(&self, root_cid: &Cid, track_gen: u64) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner
            .in_flight_pass_writes
            .remove(&(root_cid.clone(), track_gen));
    }

    pub(crate) fn record_tracked_root_holding(&self, root_cid: &Cid, track_gen: u64, cid: Cid) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        if let Some(entry) = inner.tracked_roots.get_mut(root_cid)
            && entry.track_gen == track_gen
        {
            entry.local_holdings.insert(cid);
        }
    }

    pub(crate) fn tracked_root_holdings_for_roots(&self, root_cids: &[Cid]) -> BTreeSet<Cid> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        let mut holdings = BTreeSet::new();
        for root in root_cids {
            if let Some(entry) = inner.tracked_roots.get(root) {
                holdings.extend(entry.local_holdings.iter().cloned());
            }
        }
        holdings
    }

    pub(crate) fn prune_tracked_root_holdings(&self, deleted_cids: &[Cid]) {
        if deleted_cids.is_empty() {
            return;
        }
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        for entry in inner.tracked_roots.values_mut() {
            for cid in deleted_cids {
                entry.local_holdings.remove(cid);
            }
        }
    }

    pub(super) fn take_stale_write_disposition(
        &self,
        root_cid: &Cid,
        track_gen: u64,
    ) -> Option<StaleWriteDisposition> {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner
            .stale_write_dispositions
            .remove(&(root_cid.clone(), track_gen))
    }

    fn unregister_in_flight_pass(&self, root_cid: &Cid, track_gen: u64) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        let key = (root_cid.clone(), track_gen);
        inner.in_flight_pass_writes.remove(&key);
        inner.stale_write_dispositions.remove(&key);
    }

    /// Commit deliberate local retirement for canonically sorted `root_cids`:
    /// clears tracking and volunteering, releases tracked-root slots,
    /// invalidates and cancels any in-flight reconciliation passes or outbound
    /// broadcasts for those roots, marks coordinated in-flight pass writes as
    /// handled by this retirement transaction, and records each verifiable CID
    /// in the bounded local suppression set.
    ///
    /// Caller must hold `storage_write_gate` and have succeeded
    /// [`Self::preflight_retire_roots`].
    ///
    /// Returns the canonically sorted subset of `root_cids` that were actively
    /// tracked prior to this call.
    pub(crate) fn retire_roots(&self, root_cids: &[Cid]) -> Vec<Cid> {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        let mut untracked = Vec::new();
        for cid in root_cids {
            let verifiable = validate_cid_verifiable(cid, self.policy).is_ok();
            let was_tracked =
                inner.record_retired_root(cid.clone(), verifiable, self.max_retired_roots);
            if was_tracked {
                untracked.push(cid.clone());
            }
        }
        untracked
    }

    /// Explicit local opt-in to volunteer spare capacity for `root_cid`
    /// (clears any prior local retirement suppression only when accepted).
    pub(crate) fn volunteer_root(&self, root_cid: Cid, notify: bool) -> bool {
        if validate_cid_verifiable(&root_cid, self.policy).is_err() {
            return false;
        }
        let (accepted, changed) = {
            let mut inner = self.inner.lock().expect("host control state lock poisoned");
            if !inner.can_accommodate_root(&root_cid, self.max_tracked_roots) {
                (false, false)
            } else {
                let (t, _, _) = inner.insert_tracked_root(root_cid.clone());
                let v = inner.volunteered_roots.insert(root_cid);
                debug_assert!(inner.occupied_root_slots() <= self.max_tracked_roots);
                (true, t || v)
            }
        };
        if notify && changed {
            self.wake_replication();
        }
        accepted
    }

    pub(crate) fn unvolunteer_root(&self, root_cid: &Cid) -> bool {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner.volunteered_roots.remove(root_cid)
    }

    pub(crate) fn tracked_roots_snapshot(&self) -> Vec<Cid> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        inner.tracked_roots.keys().cloned().collect()
    }

    pub(crate) fn tracked_roots_with_gen_snapshot(&self) -> Vec<(Cid, u64, CancellationToken)> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        inner
            .tracked_roots
            .iter()
            .map(|(cid, entry)| (cid.clone(), entry.track_gen, entry.cancel.clone()))
            .collect()
    }

    pub(crate) fn is_tracked_at_gen(&self, root_cid: &Cid, expected_gen: u64) -> bool {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        inner
            .tracked_roots
            .get(root_cid)
            .is_some_and(|entry| entry.track_gen == expected_gen)
    }

    pub(crate) fn retired_roots_snapshot(&self) -> Vec<Cid> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        inner.retired_roots.iter().cloned().collect()
    }

    pub(crate) fn advertised_roots_for_wire(&self) -> Vec<Cid> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        debug_assert!(inner.tracked_roots.len() <= MAX_LIST_ROOTS_ENTRIES);
        inner.tracked_roots.keys().cloned().collect()
    }

    pub(crate) fn volunteered_roots_snapshot(&self) -> Vec<Cid> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        inner.volunteered_roots.iter().cloned().collect()
    }

    pub(crate) fn is_volunteered(&self, root_cid: &Cid) -> bool {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        inner.volunteered_roots.contains(root_cid)
    }

    /// Admit a root learned from a peer's `OP_LIST_ROOTS` response.
    ///
    /// Rejects unverifiable CIDs, deliberately retired (locally suppressed)
    /// roots, roots currently reserved for an unflushed local publish, already
    /// tracked roots, and overflows beyond `max_tracked_roots`. Returns `true`
    /// only when newly inserted into `tracked_roots`.
    pub(crate) fn admit_discovered_root(&self, root_cid: Cid) -> bool {
        if validate_cid_verifiable(&root_cid, self.policy).is_err() {
            return false;
        }
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        if inner.retired_roots.contains(&root_cid)
            || inner.tracked_roots.contains_key(&root_cid)
            || inner.reserved_roots.contains_key(&root_cid)
        {
            return false;
        }
        if inner.occupied_root_slots() >= self.max_tracked_roots {
            return false;
        }
        let (inserted, _, _) = inner.insert_tracked_root(root_cid);
        debug_assert!(inner.occupied_root_slots() <= self.max_tracked_roots);
        inserted
    }

    /// Process an inbound `OP_ANNOUNCE_ROOT` hint from a remote peer.
    ///
    /// Rejects deliberately retired (locally suppressed) roots and roots
    /// reserved for an unflushed local publish without waking replication or
    /// re-admitting them.
    pub(crate) fn receive_remote_announcement(&self, root_cid: Cid) -> bool {
        if !self.accept_announced_roots {
            return false;
        }
        if validate_cid_verifiable(&root_cid, self.policy).is_err() {
            return false;
        }
        let (accepted, newly_inserted) = {
            let mut inner = self.inner.lock().expect("host control state lock poisoned");
            if inner.retired_roots.contains(&root_cid) {
                (false, false)
            } else if inner.tracked_roots.contains_key(&root_cid) {
                (true, false)
            } else if inner.reserved_roots.contains_key(&root_cid)
                || inner.occupied_root_slots() >= self.max_tracked_roots
            {
                (false, false)
            } else {
                let (inserted, _, _) = inner.insert_tracked_root(root_cid);
                debug_assert!(inner.occupied_root_slots() <= self.max_tracked_roots);
                (true, inserted)
            }
        };
        if newly_inserted {
            self.wake_replication();
        }
        accepted
    }

    fn accumulate_work_locked(stats: &mut ReplicationStats, work: &PassWork) {
        stats.roots_discovered = stats.roots_discovered.saturating_add(work.roots_discovered);
        stats.objects_pulled = stats.objects_pulled.saturating_add(work.objects_pulled);
        stats.bytes_pulled = stats.bytes_pulled.saturating_add(work.bytes_pulled);
        stats.corrupt_rejections = stats
            .corrupt_rejections
            .saturating_add(work.corrupt_rejections);
        stats.flushes_completed = stats
            .flushes_completed
            .saturating_add(work.flushes_completed);
        if work.budget_exhausted {
            stats.budget_exhaustions = stats.budget_exhaustions.saturating_add(1);
        }
        stats.unknown_envelope_encounters = stats
            .unknown_envelope_encounters
            .saturating_add(work.unknown_envelope_encounters);
    }

    pub(crate) fn record_pass_success(&self, work: &PassWork) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner.stats.passes_completed = inner.stats.passes_completed.saturating_add(1);
        Self::accumulate_work_locked(&mut inner.stats, work);
        inner.last_error = None;
    }

    pub(crate) fn record_pass_failure(&self, work: &PassWork, error: &ReplicationError) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        Self::accumulate_work_locked(&mut inner.stats, work);
        if matches!(
            error,
            ReplicationError::Cancelled | ReplicationError::ShutDown
        ) {
            return;
        }
        inner.stats.passes_failed = inner.stats.passes_failed.saturating_add(1);
        if matches!(error, ReplicationError::LocalStore(_)) {
            inner.stats.local_store_errors = inner.stats.local_store_errors.saturating_add(1);
        }
        inner.last_error = Some(error.clone());
    }

    pub(crate) fn record_pass_aborted(&self, work: &PassWork) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        Self::accumulate_work_locked(&mut inner.stats, work);
    }

    pub(crate) fn stats_snapshot(&self) -> ReplicationStats {
        self.inner
            .lock()
            .expect("host control state lock poisoned")
            .stats
    }

    pub(crate) fn last_error_snapshot(&self) -> Option<ReplicationError> {
        self.inner
            .lock()
            .expect("host control state lock poisoned")
            .last_error
            .clone()
    }

    pub(crate) fn diagnostics(&self, known_peers: &[PeerId]) -> HostProtocolStateDiagnostics {
        let inner = self.inner.lock().expect("host control state lock poisoned");

        let known_peers_count = known_peers.len() as u64;
        let peer_bytes: u64 = known_peers.iter().fold(0u64, |acc, peer| {
            acc.saturating_add(peer.as_bytes().len() as u64)
        });

        let tracked_roots_count = inner.tracked_roots.len() as u64;
        let volunteered_roots_count = inner.volunteered_roots.len() as u64;
        let root_bytes: u64 = inner.tracked_roots.keys().fold(0u64, |acc, cid| {
            acc.saturating_add(cid.as_canonical_bytes().len() as u64)
                .saturating_add(TRACKED_ROOT_FLAG_BYTES)
                .saturating_add(TRACKED_ROOT_GENERATION_BYTES)
        });

        let retired_roots_count = inner.retired_roots.len() as u64;
        let retired_bytes: u64 = inner.retired_roots.iter().fold(0u64, |acc, cid| {
            acc.saturating_add(cid.as_canonical_bytes().len() as u64)
        });

        let unflushed_objects_count = inner.unflushed_objects.len() as u64;
        let unflushed_bytes: u64 = inner.unflushed_objects.iter().fold(0u64, |acc, cid| {
            acc.saturating_add(cid.as_canonical_bytes().len() as u64)
        });

        let state_bytes = peer_bytes
            .saturating_add(root_bytes)
            .saturating_add(retired_bytes)
            .saturating_add(unflushed_bytes);

        let index_entries = known_peers_count
            .saturating_add(tracked_roots_count)
            .saturating_add(retired_roots_count)
            .saturating_add(unflushed_objects_count);

        HostProtocolStateDiagnostics {
            state_bytes,
            index_entries,
            known_peers_count,
            tracked_roots_count,
            volunteered_roots_count,
            retired_roots_count,
            unflushed_objects_count,
        }
    }

    pub(crate) fn wake_replication(&self) {
        if let Some(tx) = &self.wake_tx {
            let _ = tx.try_send(());
        }
    }
}
