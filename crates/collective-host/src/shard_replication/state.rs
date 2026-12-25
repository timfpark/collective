//! Thread-safe in-memory shard tracking, volunteering, release-suppression,
//! and statistics state shared between [`crate::Host`],
//! [`crate::HostPeerHandler`], and [`crate::shard_replication::ShardReplicationEngine`]
//! (ADR 0005, ADR 0008, ADR 0014).
//!
//! Lock discipline: never held across `.await` points.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Mutex;

use collective_object::{FormatPolicy, ShardId};
use collective_runtime::{CancellationToken, Sender};

use crate::peer::validate_cid_verifiable;
use crate::shard_replication::config::{
    DEFAULT_MAX_RELEASED_SHARDS, DEFAULT_MAX_TRACKED_SHARDS, ShardProtocolStateDiagnostics,
    ShardReplicationConfig, ShardReplicationError, ShardReplicationStats,
};

const TRACKED_SHARD_FLAG_BYTES: u64 = 1;
const TRACKED_SHARD_GENERATION_BYTES: u64 = 8;

struct TrackedShardEntry {
    track_gen: u64,
    cancel: CancellationToken,
}

#[derive(Default)]
struct ShardControlStateInner {
    tracked_shards: BTreeMap<ShardId, TrackedShardEntry>,
    volunteered_shards: BTreeSet<ShardId>,
    /// Deliberately released bare `ShardId`s suppressed from automatic
    /// re-admission via `OP_LIST_SHARDS` and `OP_ANNOUNCE_SHARD` until an
    /// explicit local opt-in (`track_shard`, `volunteer_shard`,
    /// `announce_shard`, or `admit_shard`).
    released_shards: BTreeSet<ShardId>,
    next_seq: u64,
    stats: ShardReplicationStats,
    last_error: Option<ShardReplicationError>,
}

impl ShardControlStateInner {
    fn next_monotonic_seq(&mut self) -> u64 {
        self.next_seq = self.next_seq.saturating_add(1);
        self.next_seq
    }

    fn insert_tracked_shard(&mut self, shard_id: ShardId) -> (bool, u64, CancellationToken) {
        self.released_shards.remove(&shard_id);
        if let Some(existing) = self.tracked_shards.get(&shard_id) {
            (false, existing.track_gen, existing.cancel.clone())
        } else {
            let track_gen = self.next_monotonic_seq();
            let cancel = CancellationToken::new();
            self.tracked_shards.insert(
                shard_id,
                TrackedShardEntry {
                    track_gen,
                    cancel: cancel.clone(),
                },
            );
            (true, track_gen, cancel)
        }
    }

    fn remove_tracked_shard(&mut self, shard_id: &ShardId) -> bool {
        if let Some(entry) = self.tracked_shards.remove(shard_id) {
            entry.cancel.cancel();
            true
        } else {
            false
        }
    }
}

/// Completed shard reconciliation work accumulated during a single pass so
/// partial work preceding an error, cancellation, or future drop is preserved.
#[derive(Debug, Default)]
pub(crate) struct ShardPassWork {
    pub(crate) shards_discovered: u64,
    pub(crate) shards_admitted: u64,
    pub(crate) shards_repaired: u64,
    pub(crate) shards_quarantined: u64,
    pub(crate) objects_pulled: u64,
    pub(crate) objects_deduplicated: u64,
    pub(crate) bytes_accepted: u64,
    pub(crate) wire_bytes_received: u64,
    pub(crate) peer_faults: u64,
    pub(crate) budget_exhausted: bool,
    pub(crate) unknown_children_encounters: u64,
}

/// Shared host-local shard-replication protocol control state.
pub(crate) struct ShardControlState {
    inner: Mutex<ShardControlStateInner>,
    max_tracked_shards: usize,
    max_released_shards: usize,
    accept_announced_shards: bool,
    auto_track_admitted_shards: bool,
    enabled: bool,
    policy: FormatPolicy,
    wake_tx: Option<Sender<()>>,
}

impl fmt::Debug for ShardControlState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self
            .inner
            .lock()
            .expect("shard control state lock poisoned");
        f.debug_struct("ShardControlState")
            .field("enabled", &self.enabled)
            .field("tracked_shards", &inner.tracked_shards.len())
            .field("volunteered_shards", &inner.volunteered_shards.len())
            .field("released_shards", &inner.released_shards.len())
            .field("max_tracked_shards", &self.max_tracked_shards)
            .field("accept_announced_shards", &self.accept_announced_shards)
            .finish()
    }
}

impl ShardControlState {
    pub(crate) fn new(
        policy: FormatPolicy,
        config: Option<&ShardReplicationConfig>,
        wake_tx: Option<Sender<()>>,
    ) -> Self {
        let mut inner = ShardControlStateInner::default();
        let (max_tracked, max_released, accept_announced, auto_track, enabled) = match config {
            Some(cfg) => {
                let cap = cfg.effective_max_tracked_shards();
                for id in &cfg.tracked_shards {
                    if inner.tracked_shards.len() < cap
                        && validate_cid_verifiable(id.as_cid(), policy).is_ok()
                    {
                        inner.insert_tracked_shard(id.clone());
                    }
                }
                for id in &cfg.volunteered_shards {
                    if validate_cid_verifiable(id.as_cid(), policy).is_ok()
                        && (inner.tracked_shards.contains_key(id)
                            || inner.tracked_shards.len() < cap)
                    {
                        inner.insert_tracked_shard(id.clone());
                        inner.volunteered_shards.insert(id.clone());
                    }
                }
                (
                    cap,
                    cfg.max_released_shards,
                    cfg.accept_announced_shards,
                    cfg.auto_track_admitted_shards,
                    true,
                )
            }
            None => (
                DEFAULT_MAX_TRACKED_SHARDS,
                DEFAULT_MAX_RELEASED_SHARDS,
                false,
                false,
                false,
            ),
        };

        Self {
            inner: Mutex::new(inner),
            max_tracked_shards: max_tracked,
            max_released_shards: max_released,
            accept_announced_shards: accept_announced,
            auto_track_admitted_shards: auto_track,
            enabled,
            policy,
            wake_tx,
        }
    }

    pub(crate) const fn max_tracked_shards(&self) -> usize {
        self.max_tracked_shards
    }

    pub(crate) const fn max_released_shards(&self) -> usize {
        self.max_released_shards
    }

    pub(crate) const fn accepts_announced_shards(&self) -> bool {
        self.accept_announced_shards
    }

    pub(crate) fn wake(&self) {
        if let Some(tx) = &self.wake_tx {
            let _ = tx.try_send(());
        }
    }

    pub(crate) fn track_shard_with_gen(
        &self,
        shard_id: ShardId,
        notify: bool,
    ) -> Option<(u64, CancellationToken)> {
        if validate_cid_verifiable(shard_id.as_cid(), self.policy).is_err() {
            return None;
        }
        let (inserted, result) = {
            let mut inner = self
                .inner
                .lock()
                .expect("shard control state lock poisoned");
            if !inner.tracked_shards.contains_key(&shard_id)
                && inner.tracked_shards.len() >= self.max_tracked_shards
            {
                return None;
            }
            let (inserted, track_gen, cancel) = inner.insert_tracked_shard(shard_id);
            (inserted, (track_gen, cancel))
        };
        if notify && inserted {
            self.wake();
        }
        Some(result)
    }

    pub(crate) fn track_shard(&self, shard_id: ShardId, notify: bool) -> bool {
        self.track_shard_with_gen(shard_id, notify).is_some()
    }

    pub(crate) fn untrack_shard(&self, shard_id: &ShardId) -> bool {
        let mut inner = self
            .inner
            .lock()
            .expect("shard control state lock poisoned");
        inner.volunteered_shards.remove(shard_id);
        inner.remove_tracked_shard(shard_id)
    }

    pub(crate) fn volunteer_shard(&self, shard_id: ShardId, notify: bool) -> bool {
        if validate_cid_verifiable(shard_id.as_cid(), self.policy).is_err() {
            return false;
        }
        let (accepted, changed) = {
            let mut inner = self
                .inner
                .lock()
                .expect("shard control state lock poisoned");
            if !inner.tracked_shards.contains_key(&shard_id)
                && inner.tracked_shards.len() >= self.max_tracked_shards
            {
                (false, false)
            } else {
                let (t, _, _) = inner.insert_tracked_shard(shard_id.clone());
                let v = inner.volunteered_shards.insert(shard_id);
                (true, t || v)
            }
        };
        if notify && changed {
            self.wake();
        }
        accepted
    }

    pub(crate) fn unvolunteer_shard(&self, shard_id: &ShardId) -> bool {
        let mut inner = self
            .inner
            .lock()
            .expect("shard control state lock poisoned");
        inner.volunteered_shards.remove(shard_id)
    }

    /// Record a successfully admitted/seeded shard: always clears any prior
    /// local release suppression and, when `auto_track_admitted_shards` is
    /// enabled and capacity permits, adds `shard_id` to `tracked_shards`.
    pub(crate) fn record_admitted_shard(&self, shard_id: ShardId) {
        if validate_cid_verifiable(shard_id.as_cid(), self.policy).is_err() {
            return;
        }
        let mut inner = self
            .inner
            .lock()
            .expect("shard control state lock poisoned");
        inner.released_shards.remove(&shard_id);
        if self.auto_track_admitted_shards
            && (inner.tracked_shards.contains_key(&shard_id)
                || inner.tracked_shards.len() < self.max_tracked_shards)
        {
            inner.insert_tracked_shard(shard_id);
        }
    }

    /// Record a reconciliation-driven shard admission only if `shard_id` is
    /// still tracked at `expected_gen`. Never resurrects an untracked or
    /// released shard into `tracked_shards` or clears `released_shards`.
    pub(crate) fn record_admitted_shard_at_gen(
        &self,
        shard_id: &ShardId,
        expected_gen: u64,
    ) -> bool {
        if validate_cid_verifiable(shard_id.as_cid(), self.policy).is_err() {
            return false;
        }
        let mut inner = self
            .inner
            .lock()
            .expect("shard control state lock poisoned");
        if !inner
            .tracked_shards
            .get(shard_id)
            .is_some_and(|entry| entry.track_gen == expected_gen)
        {
            return false;
        }
        inner.released_shards.remove(shard_id);
        true
    }

    /// Remove deliberately released shards from `tracked_shards` and
    /// `volunteered_shards`, cancel their tracking tokens, and record them in
    /// the bounded local `released_shards` suppression table (when shard
    /// replication is active or room permits) so automatic peer discovery or
    /// announcements do not silently re-admit them.
    ///
    /// Returns the canonically sorted subset of `shard_ids` that were tracked
    /// prior to release.
    pub(crate) fn record_released_shards(&self, shard_ids: &[ShardId]) -> Vec<ShardId> {
        let mut inner = self
            .inner
            .lock()
            .expect("shard control state lock poisoned");
        let mut untracked = Vec::new();
        for shard_id in shard_ids {
            inner.volunteered_shards.remove(shard_id);
            if inner.remove_tracked_shard(shard_id) {
                untracked.push(shard_id.clone());
            }
            if self.enabled
                && validate_cid_verifiable(shard_id.as_cid(), self.policy).is_ok()
                && inner.released_shards.len() < self.max_released_shards
            {
                inner.released_shards.insert(shard_id.clone());
            }
        }
        untracked.sort();
        untracked
    }

    pub(crate) fn admit_discovered_shard(&self, shard_id: ShardId) -> bool {
        if validate_cid_verifiable(shard_id.as_cid(), self.policy).is_err() {
            return false;
        }
        let mut inner = self
            .inner
            .lock()
            .expect("shard control state lock poisoned");
        if inner.released_shards.contains(&shard_id)
            || inner.tracked_shards.contains_key(&shard_id)
            || inner.tracked_shards.len() >= self.max_tracked_shards
        {
            return false;
        }
        let (inserted, _, _) = inner.insert_tracked_shard(shard_id);
        inserted
    }

    pub(crate) fn receive_remote_announcement(&self, shard_id: ShardId) -> bool {
        if !self.accept_announced_shards {
            return false;
        }
        if validate_cid_verifiable(shard_id.as_cid(), self.policy).is_err() {
            return false;
        }
        let (accepted, newly_inserted) = {
            let mut inner = self
                .inner
                .lock()
                .expect("shard control state lock poisoned");
            if inner.released_shards.contains(&shard_id) {
                (false, false)
            } else if inner.tracked_shards.contains_key(&shard_id) {
                (true, false)
            } else if inner.tracked_shards.len() >= self.max_tracked_shards {
                (false, false)
            } else {
                let (inserted, _, _) = inner.insert_tracked_shard(shard_id);
                (true, inserted)
            }
        };
        if newly_inserted {
            self.wake();
        }
        accepted
    }

    pub(crate) fn tracked_shards_snapshot(&self) -> Vec<ShardId> {
        self.inner
            .lock()
            .expect("shard control state lock poisoned")
            .tracked_shards
            .keys()
            .cloned()
            .collect()
    }

    pub(crate) fn tracked_shards_with_gen_snapshot(
        &self,
    ) -> Vec<(ShardId, u64, CancellationToken)> {
        self.inner
            .lock()
            .expect("shard control state lock poisoned")
            .tracked_shards
            .iter()
            .map(|(id, entry)| (id.clone(), entry.track_gen, entry.cancel.clone()))
            .collect()
    }

    pub(crate) fn is_tracked_at_gen(&self, shard_id: &ShardId, expected_gen: u64) -> bool {
        self.inner
            .lock()
            .expect("shard control state lock poisoned")
            .tracked_shards
            .get(shard_id)
            .is_some_and(|entry| entry.track_gen == expected_gen)
    }

    pub(crate) fn volunteered_shards_snapshot(&self) -> Vec<ShardId> {
        self.inner
            .lock()
            .expect("shard control state lock poisoned")
            .volunteered_shards
            .iter()
            .cloned()
            .collect()
    }

    pub(crate) fn released_shards_snapshot(&self) -> Vec<ShardId> {
        self.inner
            .lock()
            .expect("shard control state lock poisoned")
            .released_shards
            .iter()
            .cloned()
            .collect()
    }

    pub(crate) fn is_volunteered(&self, shard_id: &ShardId) -> bool {
        self.inner
            .lock()
            .expect("shard control state lock poisoned")
            .volunteered_shards
            .contains(shard_id)
    }

    fn accumulate_work_locked(stats: &mut ShardReplicationStats, work: &ShardPassWork) {
        stats.shards_discovered = stats
            .shards_discovered
            .saturating_add(work.shards_discovered);
        stats.shards_admitted = stats.shards_admitted.saturating_add(work.shards_admitted);
        stats.shards_repaired = stats.shards_repaired.saturating_add(work.shards_repaired);
        stats.shards_quarantined = stats
            .shards_quarantined
            .saturating_add(work.shards_quarantined);
        stats.objects_pulled = stats.objects_pulled.saturating_add(work.objects_pulled);
        stats.objects_deduplicated = stats
            .objects_deduplicated
            .saturating_add(work.objects_deduplicated);
        stats.bytes_accepted = stats.bytes_accepted.saturating_add(work.bytes_accepted);
        stats.wire_bytes_received = stats
            .wire_bytes_received
            .saturating_add(work.wire_bytes_received);
        stats.peer_faults = stats.peer_faults.saturating_add(work.peer_faults);
        if work.budget_exhausted {
            stats.budget_exhaustions = stats.budget_exhaustions.saturating_add(1);
        }
        stats.unknown_children_encounters = stats
            .unknown_children_encounters
            .saturating_add(work.unknown_children_encounters);
    }

    pub(crate) fn record_pass_success(&self, work: &ShardPassWork) {
        let mut inner = self
            .inner
            .lock()
            .expect("shard control state lock poisoned");
        inner.stats.passes_completed = inner.stats.passes_completed.saturating_add(1);
        Self::accumulate_work_locked(&mut inner.stats, work);
        inner.last_error = None;
    }

    pub(crate) fn record_pass_failure(&self, work: &ShardPassWork, error: &ShardReplicationError) {
        let mut inner = self
            .inner
            .lock()
            .expect("shard control state lock poisoned");
        Self::accumulate_work_locked(&mut inner.stats, work);
        if matches!(
            error,
            ShardReplicationError::Cancelled | ShardReplicationError::ShutDown
        ) {
            return;
        }
        inner.stats.passes_failed = inner.stats.passes_failed.saturating_add(1);
        if matches!(error, ShardReplicationError::LocalStore(_)) {
            inner.stats.local_store_errors = inner.stats.local_store_errors.saturating_add(1);
        }
        inner.last_error = Some(error.clone());
    }

    pub(crate) fn record_pass_aborted(&self, work: &ShardPassWork) {
        let mut inner = self
            .inner
            .lock()
            .expect("shard control state lock poisoned");
        Self::accumulate_work_locked(&mut inner.stats, work);
    }

    pub(crate) fn stats_snapshot(&self) -> ShardReplicationStats {
        self.inner
            .lock()
            .expect("shard control state lock poisoned")
            .stats
    }

    pub(crate) fn last_error_snapshot(&self) -> Option<ShardReplicationError> {
        self.inner
            .lock()
            .expect("shard control state lock poisoned")
            .last_error
            .clone()
    }

    pub(crate) fn diagnostics(&self) -> ShardProtocolStateDiagnostics {
        let inner = self
            .inner
            .lock()
            .expect("shard control state lock poisoned");
        let tracked_shards_count = inner.tracked_shards.len() as u64;
        let volunteered_shards_count = inner.volunteered_shards.len() as u64;
        let released_shards_count = inner.released_shards.len() as u64;

        let tracked_bytes: u64 = inner.tracked_shards.keys().fold(0u64, |acc, id| {
            acc.saturating_add(id.as_canonical_bytes().len() as u64)
                .saturating_add(TRACKED_SHARD_FLAG_BYTES)
                .saturating_add(TRACKED_SHARD_GENERATION_BYTES)
        });
        let released_bytes: u64 = inner.released_shards.iter().fold(0u64, |acc, id| {
            acc.saturating_add(id.as_canonical_bytes().len() as u64)
        });

        ShardProtocolStateDiagnostics {
            state_bytes: tracked_bytes.saturating_add(released_bytes),
            index_entries: tracked_shards_count.saturating_add(released_shards_count),
            tracked_shards_count,
            volunteered_shards_count,
            released_shards_count,
        }
    }
}
