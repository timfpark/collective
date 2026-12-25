//! Host-local concurrent shard reservation pool, active cache-reservation
//! guards, unflushed shard durability tracking, and in-memory quarantine
//! mirror (ADR 0005, ADR 0008, ADR 0014).
//!
//! Lock discipline: `ShardHostState`'s internal `Mutex` is strictly
//! synchronous and is **never** held across `.await` points.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use collective_object::{Cid, ShardId};
use collective_storage::{LocalStoreError, StorageUsage};

use crate::shard::metadata::ShardQuarantineRecord;

#[derive(Clone, Debug)]
struct ActiveShardReservation {
    remaining_reserved_bytes: u64,
    owned_cids: BTreeSet<Cid>,
    manifest_page_cids: BTreeSet<Cid>,
}

#[derive(Default)]
struct ShardHostStateInner {
    /// Active concurrent shard admissions, tracking both their remaining
    /// unspent `delta_bytes` reservation and the owned object / manifest page
    /// CIDs protected from concurrent release or rollback deletion.
    active_admissions: BTreeMap<ShardId, ActiveShardReservation>,
    /// Explicit cache-reservation reference counts protecting cached CIDs from
    /// deletion during shard release, edition retirement, or rollback cleanup.
    cache_reservations: BTreeMap<Cid, usize>,
    /// Shards whose `SHARD_RETENTION_NAMESPACE` write has started in volatile
    /// memory and has not yet completed `LocalStore::flush()`.
    unflushed_shards: BTreeSet<ShardId>,
    /// In-memory mirror of permanently quarantined `ShardId`s (kept in sync
    /// with durable `SHARD_QUARANTINE_NAMESPACE` and still active even if
    /// `LocalStore` hits 100% capacity when persisting a quarantine entry).
    quarantined: BTreeMap<ShardId, ShardQuarantineRecord>,
}

/// Shared host-local coordination state for concurrent shard admissions,
/// cache reservations, crash-durability barriers, and permanent quarantine.
pub(crate) struct ShardHostState {
    inner: Mutex<ShardHostStateInner>,
}

impl fmt::Debug for ShardHostState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self.inner.lock().expect("shard host state lock poisoned");
        let total_reserved: u64 = inner.active_admissions.values().fold(0u64, |acc, r| {
            acc.saturating_add(r.remaining_reserved_bytes)
        });
        f.debug_struct("ShardHostState")
            .field("active_admissions", &inner.active_admissions.len())
            .field("total_reserved_bytes", &total_reserved)
            .field("cache_reservations", &inner.cache_reservations.len())
            .field("unflushed_shards", &inner.unflushed_shards.len())
            .field("quarantined_shards", &inner.quarantined.len())
            .finish()
    }
}

impl Default for ShardHostState {
    fn default() -> Self {
        Self::new()
    }
}

impl ShardHostState {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(ShardHostStateInner::default()),
        }
    }

    /// Return exact sum of remaining unspent `delta_bytes` reserved across all
    /// concurrent in-flight shard admissions.
    pub(crate) fn total_reserved_bytes(&self) -> u64 {
        let inner = self.inner.lock().expect("shard host state lock poisoned");
        inner.active_admissions.values().fold(0u64, |acc, r| {
            acc.saturating_add(r.remaining_reserved_bytes)
        })
    }

    /// Return `true` if `shard_id` currently has an active in-flight
    /// admission.
    pub(crate) fn is_admission_in_progress(&self, shard_id: &ShardId) -> bool {
        let inner = self.inner.lock().expect("shard host state lock poisoned");
        inner.active_admissions.contains_key(shard_id)
    }

    /// Check in-memory quarantine mirror for `shard_id`.
    pub(crate) fn get_quarantined(&self, shard_id: &ShardId) -> Option<ShardQuarantineRecord> {
        let inner = self.inner.lock().expect("shard host state lock poisoned");
        inner.quarantined.get(shard_id).copied()
    }

    /// Record `shard_id` as permanently quarantined in memory.
    pub(crate) fn record_quarantined(&self, shard_id: ShardId, record: ShardQuarantineRecord) {
        let mut inner = self.inner.lock().expect("shard host state lock poisoned");
        inner.quarantined.entry(shard_id).or_insert(record);
    }

    /// Snapshot all in-memory quarantined shards.
    pub(crate) fn quarantined_snapshot(&self) -> BTreeMap<ShardId, ShardQuarantineRecord> {
        let inner = self.inner.lock().expect("shard host state lock poisoned");
        inner.quarantined.clone()
    }

    /// Mark `shard_id` as having unflushed volatile retention metadata.
    pub(crate) fn mark_unflushed(&self, shard_id: ShardId) {
        let mut inner = self.inner.lock().expect("shard host state lock poisoned");
        inner.unflushed_shards.insert(shard_id);
    }

    /// Clear `shard_id` from the unflushed volatile retention set (for example
    /// on rollback).
    pub(crate) fn unmark_unflushed(&self, shard_id: &ShardId) {
        let mut inner = self.inner.lock().expect("shard host state lock poisoned");
        inner.unflushed_shards.remove(shard_id);
    }

    /// Clear all unflushed shard markers after `LocalStore::flush()` succeeds.
    pub(crate) fn clear_unflushed(&self) {
        let mut inner = self.inner.lock().expect("shard host state lock poisoned");
        inner.unflushed_shards.clear();
    }

    /// Return `true` if `shard_id` currently has unflushed volatile retention
    /// writes.
    pub(crate) fn is_unflushed(&self, shard_id: &ShardId) -> bool {
        let inner = self.inner.lock().expect("shard host state lock poisoned");
        inner.unflushed_shards.contains(shard_id)
    }

    /// Return a snapshot of all currently unflushed shard IDs.
    pub(crate) fn unflushed_snapshot(&self) -> BTreeSet<ShardId> {
        let inner = self.inner.lock().expect("shard host state lock poisoned");
        inner.unflushed_shards.clone()
    }

    /// Register a pre-reservation active-admission slot so duplicate concurrent
    /// admissions for the same `ShardId` are rejected early (before fetching)
    /// while holding `0` reserved bytes until Stage 2c commits exact
    /// `delta_bytes`.
    pub(crate) fn try_begin_admission(
        self: &Arc<Self>,
        shard_id: ShardId,
    ) -> Result<ShardReservationGuard, ReservationConflict> {
        let mut inner = self.inner.lock().expect("shard host state lock poisoned");
        if let Some(&record) = inner.quarantined.get(&shard_id) {
            return Err(ReservationConflict::Quarantined(record));
        }
        if inner.active_admissions.contains_key(&shard_id) {
            return Err(ReservationConflict::AlreadyInProgress);
        }
        inner.active_admissions.insert(
            shard_id.clone(),
            ActiveShardReservation {
                remaining_reserved_bytes: 0,
                owned_cids: BTreeSet::new(),
                manifest_page_cids: BTreeSet::new(),
            },
        );
        Ok(ShardReservationGuard {
            state: Arc::clone(self),
            shard_id,
            active: AtomicBool::new(true),
        })
    }

    /// Upgrade an in-flight admission slot from Stage 1/2a (`0` bytes) to its
    /// exact Stage 2c `delta_bytes` reservation and protected CID sets while
    /// holding `Host::storage_write_gate`.
    pub(crate) fn commit_stage2_reservation(
        &self,
        shard_id: &ShardId,
        delta_bytes: u64,
        usage: StorageUsage,
        owned_cids: BTreeSet<Cid>,
        manifest_page_cids: BTreeSet<Cid>,
    ) -> Result<(), ReservationConflict> {
        let mut inner = self.inner.lock().expect("shard host state lock poisoned");
        if let Some(&record) = inner.quarantined.get(shard_id) {
            return Err(ReservationConflict::Quarantined(record));
        }
        let other_reserved = inner
            .active_admissions
            .iter()
            .filter(|(id, _)| *id != shard_id)
            .fold(0u64, |acc, (_, r)| {
                acc.saturating_add(r.remaining_reserved_bytes)
            });
        let unreserved_available = usage.available_bytes().saturating_sub(other_reserved);
        if delta_bytes > unreserved_available {
            return Err(ReservationConflict::CapacityExceeded(
                LocalStoreError::CapacityExceeded {
                    requested_bytes: delta_bytes,
                    available_bytes: unreserved_available,
                    budget_bytes: usage.budget_bytes,
                },
            ));
        }
        if let Some(slot) = inner.active_admissions.get_mut(shard_id) {
            slot.remaining_reserved_bytes = delta_bytes;
            slot.owned_cids = owned_cids;
            slot.manifest_page_cids = manifest_page_cids;
        }
        Ok(())
    }

    /// Release `reserved_for_item` bytes from `shard_id`'s remaining unspent
    /// reservation after writing/satisfying an object or metadata entry in
    /// `LocalStore`.
    pub(crate) fn consume_reserved_bytes(&self, shard_id: &ShardId, reserved_for_item: u64) {
        let mut inner = self.inner.lock().expect("shard host state lock poisoned");
        if let Some(slot) = inner.active_admissions.get_mut(shard_id) {
            slot.remaining_reserved_bytes = slot
                .remaining_reserved_bytes
                .saturating_sub(reserved_for_item);
        }
    }

    /// Collect all object CIDs currently protected by active cache
    /// reservations and any active shard admissions (optionally excluding
    /// `exclude_shard`).
    pub(crate) fn protected_object_cids(&self, exclude_shard: Option<&ShardId>) -> BTreeSet<Cid> {
        let inner = self.inner.lock().expect("shard host state lock poisoned");
        let mut protected: BTreeSet<Cid> = inner.cache_reservations.keys().cloned().collect();
        for (id, slot) in &inner.active_admissions {
            if exclude_shard != Some(id) {
                protected.extend(slot.owned_cids.iter().cloned());
            }
        }
        protected
    }

    /// Collect all manifest page CIDs currently protected by active shard
    /// admissions (optionally excluding `exclude_shard`).
    pub(crate) fn protected_manifest_page_cids(
        &self,
        exclude_shard: Option<&ShardId>,
    ) -> BTreeSet<Cid> {
        let inner = self.inner.lock().expect("shard host state lock poisoned");
        let mut protected = BTreeSet::new();
        for (id, slot) in &inner.active_admissions {
            if exclude_shard != Some(id) {
                protected.extend(slot.manifest_page_cids.iter().cloned());
            }
        }
        protected
    }

    /// Create an RAII [`CacheReservationGuard`] protecting every CID in `cids`
    /// from deletion during shard release, edition retirement, or rollback
    /// cleanup until the guard is dropped.
    pub(crate) fn reserve_cached_objects(
        self: &Arc<Self>,
        cids: impl IntoIterator<Item = Cid>,
    ) -> CacheReservationGuard {
        let deduped: BTreeSet<Cid> = cids.into_iter().collect();
        if !deduped.is_empty() {
            let mut inner = self.inner.lock().expect("shard host state lock poisoned");
            for cid in &deduped {
                *inner.cache_reservations.entry(cid.clone()).or_insert(0) += 1;
            }
        }
        CacheReservationGuard {
            state: Arc::clone(self),
            cids: deduped.into_iter().collect(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ReservationConflict {
    AlreadyInProgress,
    Quarantined(ShardQuarantineRecord),
    CapacityExceeded(LocalStoreError),
}

/// RAII guard holding an active shard admission slot and its remaining
/// `delta_bytes` reservation, automatically releasing both on drop (including
/// early error returns and task cancellation).
pub(crate) struct ShardReservationGuard {
    state: Arc<ShardHostState>,
    shard_id: ShardId,
    active: AtomicBool,
}

impl ShardReservationGuard {
    pub(crate) fn consume(&self, reserved_for_item: u64) {
        if self.active.load(Ordering::Acquire) {
            self.state
                .consume_reserved_bytes(&self.shard_id, reserved_for_item);
        }
    }

    pub(crate) fn release(&self) {
        if self.active.swap(false, Ordering::AcqRel) {
            let mut inner = self
                .state
                .inner
                .lock()
                .expect("shard host state lock poisoned");
            inner.active_admissions.remove(&self.shard_id);
        }
    }
}

impl Drop for ShardReservationGuard {
    fn drop(&mut self) {
        if self.active.swap(false, Ordering::AcqRel)
            && let Ok(mut inner) = self.state.inner.lock()
        {
            inner.active_admissions.remove(&self.shard_id);
        }
    }
}

/// RAII guard protecting one or more cached bare [`Cid`]s from reclamation by
/// [`crate::Host::release_shard`], [`crate::Host::release_shards`],
/// [`crate::Host::retire_root`], [`crate::Host::retire_roots`], or admission
/// rollback cleanup for as long as the guard remains alive (ADR 0014).
pub struct CacheReservationGuard {
    state: Arc<ShardHostState>,
    cids: Vec<Cid>,
}

impl CacheReservationGuard {
    /// Return the canonically sorted bare [`Cid`]s protected by this guard.
    #[must_use]
    pub fn reserved_cids(&self) -> &[Cid] {
        &self.cids
    }
}

impl fmt::Debug for CacheReservationGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CacheReservationGuard")
            .field("reserved_count", &self.cids.len())
            .finish()
    }
}

impl Drop for CacheReservationGuard {
    fn drop(&mut self) {
        if self.cids.is_empty() {
            return;
        }
        if let Ok(mut inner) = self.state.inner.lock() {
            for cid in &self.cids {
                if let Some(count) = inner.cache_reservations.get_mut(cid) {
                    if *count <= 1 {
                        inner.cache_reservations.remove(cid);
                    } else {
                        *count -= 1;
                    }
                }
            }
        }
    }
}
