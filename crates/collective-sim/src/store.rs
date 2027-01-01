//! Crash-consistent simulated [`SimLocalStore`] implementing
//! [`collective_storage::LocalStore`] (ADRs 0001, 0003, 0005, 0006, and 0008).
//!
//! Each simulated host owns one [`SimLocalStore`] maintaining separate
//! volatile (`live`) and crash-durable (`durable`) snapshots backed strictly
//! by `BTreeMap` and `BTreeSet`:
//! - **Graceful restart / stop:** commits volatile writes to durable storage
//!   via `flush` before restarting on durable state.
//! - **Abrupt crash:** discards all unflushed object puts/deletes, metadata
//!   mutations, and pin updates, recovering strictly from the last flushed
//!   durable snapshot.
//! - **Permanent departure:** erases all durable and volatile state forever
//!   and rejects subsequent operations on lingering handles.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex};

use collective_object::{Cid, FormatPolicy};
use collective_runtime::BoxFuture;
use collective_storage::{
    CapacityBudget, EvictionCandidate, EvictionPlan, LocalStore, LocalStoreError,
    MetadataNamespace, StorageUsage, len_to_u64, metadata_entry_bytes, pin_record_bytes,
    validate_delete_allowed,
};
use sha2::{Digest, Sha256};

use crate::activity::UsagePeaks;
use crate::executor::SimCore;
use crate::host::HostId;
use crate::trace::TraceEventKind;

type NamespaceEntries = BTreeMap<Box<[u8]>, Arc<[u8]>>;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct StoreSnapshot {
    objects: BTreeMap<Cid, Arc<[u8]>>,
    metadata: BTreeMap<MetadataNamespace, NamespaceEntries>,
    pins: BTreeSet<Cid>,
    corrupt_objects: BTreeSet<Cid>,
    corrupt_metadata: BTreeSet<(MetadataNamespace, Box<[u8]>)>,
    object_bytes: u64,
    metadata_bytes: u64,
}

impl StoreSnapshot {
    fn total_bytes(&self) -> Result<u64, LocalStoreError> {
        self.object_bytes
            .checked_add(self.metadata_bytes)
            .ok_or_else(|| {
                LocalStoreError::CorruptLocalData("total byte accounting overflowed u64".into())
            })
    }

    fn pinned_object_bytes(&self) -> u64 {
        let mut total: u64 = 0;
        for cid in &self.pins {
            if let Some(bytes) = self.objects.get(cid) {
                total = total.saturating_add(bytes.len() as u64);
            }
        }
        total
    }

    fn metadata_entry_count(&self) -> usize {
        self.metadata.values().map(BTreeMap::len).sum()
    }

    #[cfg(debug_assertions)]
    fn debug_assert_accounting(&self) {
        let computed_objects: u64 = self.objects.values().map(|b| b.len() as u64).sum();
        debug_assert_eq!(self.object_bytes, computed_objects);
        let mut computed_metadata: u64 = 0;
        for (ns, entries) in &self.metadata {
            for (k, v) in entries {
                let entry_bytes =
                    metadata_entry_bytes(ns, k, v).expect("stored metadata entry fits u64");
                computed_metadata = computed_metadata
                    .checked_add(entry_bytes)
                    .expect("stored metadata total fits u64");
            }
        }
        for cid in &self.pins {
            computed_metadata = computed_metadata
                .checked_add(pin_record_bytes(cid))
                .expect("stored pin metadata total fits u64");
        }
        debug_assert_eq!(self.metadata_bytes, computed_metadata);
        debug_assert!(self.object_bytes.checked_add(self.metadata_bytes).is_some());
    }
}

struct SimStoreState {
    host_id: HostId,
    budget: CapacityBudget,
    durable: StoreSnapshot,
    live: StoreSnapshot,
    peaks: Option<UsagePeaks>,
    destroyed: bool,
    injected_io_errors: VecDeque<String>,
}

impl SimStoreState {
    fn record_live(&mut self, bytes: u64) {
        if let Some(peaks) = &mut self.peaks {
            peaks.live = peaks.live.max(bytes);
        }
    }

    fn check_not_destroyed(&self) -> Result<(), LocalStoreError> {
        if self.destroyed {
            Err(LocalStoreError::Io(format!(
                "simulated host {} permanently departed and its local store was destroyed",
                self.host_id
            )))
        } else {
            Ok(())
        }
    }

    fn take_injected_io_error(&mut self) -> Result<(), LocalStoreError> {
        self.check_not_destroyed()?;
        if let Some(msg) = self.injected_io_errors.pop_front() {
            Err(LocalStoreError::Io(msg))
        } else {
            Ok(())
        }
    }

    fn usage(&self) -> StorageUsage {
        let mut volatile_object_bytes: u64 = 0;
        for (cid, bytes) in &self.live.objects {
            let matches_durable = self
                .durable
                .objects
                .get(cid)
                .is_some_and(|durable_bytes| durable_bytes.as_ref() == bytes.as_ref());
            if !matches_durable {
                volatile_object_bytes = volatile_object_bytes.saturating_add(bytes.len() as u64);
            }
        }

        let mut volatile_metadata_bytes: u64 = 0;
        for (ns, entries) in &self.live.metadata {
            let durable_ns = self.durable.metadata.get(ns);
            for (key, value) in entries {
                let matches_durable = durable_ns
                    .and_then(|m| m.get(key))
                    .is_some_and(|durable_val| durable_val.as_ref() == value.as_ref());
                if !matches_durable {
                    let entry_bytes = metadata_entry_bytes(ns, key, value).unwrap_or(u64::MAX);
                    volatile_metadata_bytes = volatile_metadata_bytes.saturating_add(entry_bytes);
                }
            }
        }
        for cid in &self.live.pins {
            if !self.durable.pins.contains(cid) {
                volatile_metadata_bytes =
                    volatile_metadata_bytes.saturating_add(pin_record_bytes(cid));
            }
        }

        StorageUsage {
            budget_bytes: self.budget.budget_bytes(),
            durable_object_bytes: self.durable.object_bytes,
            durable_metadata_bytes: self.durable.metadata_bytes,
            live_object_bytes: self.live.object_bytes,
            live_metadata_bytes: self.live.metadata_bytes,
            volatile_object_bytes,
            volatile_metadata_bytes,
            pinned_object_bytes: self.live.pinned_object_bytes(),
            durable_pinned_object_bytes: self.durable.pinned_object_bytes(),
            pinned_count: self.live.pins.len() as u64,
            has_unflushed_changes: self.live != self.durable,
        }
    }
}

fn flip_bytes_for_corruption(
    cid: &Cid,
    existing: &Arc<[u8]>,
    policy: FormatPolicy,
) -> Option<Arc<[u8]>> {
    if existing.is_empty() {
        return None;
    }
    if cid.verify_raw_bytes_with_policy(existing, policy).is_err() {
        return Some(Arc::clone(existing));
    }
    let mut corrupted = existing.to_vec();
    corrupted[0] ^= 0x01;
    Some(Arc::from(corrupted))
}

fn short_sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(16);
    for byte in &digest[..8] {
        use fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Summary returned by crash recovery indicating discarded volatile state and
/// surviving durable state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CrashRecoverySummary {
    pub discarded_volatile_bytes: u64,
    pub surviving_durable_bytes: u64,
    pub had_unflushed_changes: bool,
}

/// Crash-consistent simulated [`LocalStore`] owned by one host inside a
/// [`crate::Simulator`] (ADR 0005).
///
/// [`LocalStore::list_object_cids`] lists the live snapshot in canonical
/// [`Cid`] order, including corrupt entries. [`LocalStore::get_object`] and
/// [`LocalStore::put_object`] verify the raw bytes against the supplied CID.
///
/// The [`CapacityBudget`] counts object bytes, namespaced metadata, and pin
/// records in each snapshot. [`Self::plan_eviction`] excludes live pins.
#[derive(Clone)]
pub struct SimLocalStore {
    host_id: HostId,
    policy: FormatPolicy,
    core: Arc<SimCore>,
    state: Arc<Mutex<SimStoreState>>,
}

impl fmt::Debug for SimLocalStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.lock().expect("sim local store lock poisoned");
        let usage = state.usage();
        f.debug_struct("SimLocalStore")
            .field("host_id", &self.host_id)
            .field("destroyed", &state.destroyed)
            .field("budget_bytes", &usage.budget_bytes)
            .field("durable_objects", &state.durable.objects.len())
            .field("live_objects", &state.live.objects.len())
            .field(
                "durable_metadata_entries",
                &state.durable.metadata_entry_count(),
            )
            .field("live_metadata_entries", &state.live.metadata_entry_count())
            .field("pinned_count", &usage.pinned_count)
            .field("durable_bytes", &usage.durable_bytes())
            .field("live_bytes", &usage.live_bytes())
            .field("volatile_bytes", &usage.volatile_bytes())
            .field("has_unflushed_changes", &usage.has_unflushed_changes)
            .finish()
    }
}

impl SimLocalStore {
    pub(crate) fn new(
        host_id: HostId,
        budget_bytes: u64,
        policy: FormatPolicy,
        core: Arc<SimCore>,
    ) -> Self {
        Self {
            host_id,
            policy,
            core,
            state: Arc::new(Mutex::new(SimStoreState {
                host_id,
                budget: CapacityBudget::new(budget_bytes),
                durable: StoreSnapshot::default(),
                live: StoreSnapshot::default(),
                peaks: None,
                destroyed: false,
                injected_io_errors: VecDeque::new(),
            })),
        }
    }

    /// Return the owning host's [`HostId`].
    #[must_use]
    pub const fn host_id(&self) -> HostId {
        self.host_id
    }

    /// Return `true` if the owning host permanently departed and this store
    /// was erased forever.
    #[must_use]
    pub fn is_destroyed(&self) -> bool {
        self.state
            .lock()
            .expect("sim local store lock poisoned")
            .destroyed
    }

    /// Return the configured capacity budget ceiling in bytes.
    #[must_use]
    pub fn budget_bytes(&self) -> u64 {
        self.state
            .lock()
            .expect("sim local store lock poisoned")
            .budget
            .budget_bytes()
    }

    /// Update the configured capacity budget ceiling to `new_budget_bytes`.
    ///
    /// Enforces both `durable_bytes <= new_budget_bytes` and
    /// `live_bytes <= new_budget_bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError::CapacityExceeded`] if current durable or
    /// live usage exceeds `new_budget_bytes`, or [`LocalStoreError::Io`] if
    /// the host has permanently departed.
    pub fn set_budget(&self, new_budget_bytes: u64) -> Result<(), LocalStoreError> {
        let mut state = self.state.lock().expect("sim local store lock poisoned");
        state.check_not_destroyed()?;
        let durable_total = state.durable.total_bytes()?;
        let live_total = state.live.total_bytes()?;
        let resized = state
            .budget
            .check_resize(durable_total, live_total, new_budget_bytes)?;
        state.budget = resized;
        Ok(())
    }

    /// Return a synchronous [`StorageUsage`] snapshot.
    #[must_use]
    pub fn usage_snapshot(&self) -> StorageUsage {
        self.state
            .lock()
            .expect("sim local store lock poisoned")
            .usage()
    }

    /// Return `true` if `cid` is present in the crash-durable (flushed)
    /// snapshot.
    #[must_use]
    pub fn contains_durable_object(&self, cid: &Cid) -> bool {
        self.state
            .lock()
            .expect("sim local store lock poisoned")
            .durable
            .objects
            .contains_key(cid)
    }

    /// Return raw bytes for `cid` from the crash-durable (flushed) snapshot,
    /// or `None` if absent.
    #[must_use]
    pub fn get_durable_object(&self, cid: &Cid) -> Option<Arc<[u8]>> {
        self.state
            .lock()
            .expect("sim local store lock poisoned")
            .durable
            .objects
            .get(cid)
            .cloned()
    }

    /// Return a metadata value from the crash-durable (flushed) snapshot, or
    /// `None` if absent.
    #[must_use]
    pub fn get_durable_metadata(
        &self,
        namespace: &MetadataNamespace,
        key: &[u8],
    ) -> Option<Arc<[u8]>> {
        self.state
            .lock()
            .expect("sim local store lock poisoned")
            .durable
            .metadata
            .get(namespace)
            .and_then(|entries| entries.get(key))
            .cloned()
    }

    /// Return all CIDs in the crash-durable (flushed) snapshot in canonical
    /// sorted order.
    #[must_use]
    pub fn durable_object_cids(&self) -> BTreeSet<Cid> {
        self.state
            .lock()
            .expect("sim local store lock poisoned")
            .durable
            .objects
            .keys()
            .cloned()
            .collect()
    }

    /// Return all CIDs in the current live view in canonical sorted order.
    #[must_use]
    pub fn live_object_cids(&self) -> BTreeSet<Cid> {
        self.state
            .lock()
            .expect("sim local store lock poisoned")
            .live
            .objects
            .keys()
            .cloned()
            .collect()
    }

    /// Return all CIDs pinned in the crash-durable (flushed) snapshot in
    /// canonical sorted order.
    #[must_use]
    pub fn durable_pinned_cids(&self) -> BTreeSet<Cid> {
        self.state
            .lock()
            .expect("sim local store lock poisoned")
            .durable
            .pins
            .clone()
    }

    /// Plan deterministic eviction of unpinned live objects in caller-supplied
    /// priority order to reclaim at least `bytes_to_free` bytes, guaranteeing
    /// zero pinned objects are ever selected (ADR 0008).
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError::CapacityExceeded`] if unpinned candidates
    /// cannot free `bytes_to_free` bytes, or [`LocalStoreError::Io`] if the
    /// host has permanently departed.
    pub fn plan_eviction(
        &self,
        candidates: impl IntoIterator<Item = EvictionCandidate>,
        bytes_to_free: u64,
    ) -> Result<EvictionPlan, LocalStoreError> {
        let (budget, live_pins) = {
            let state = self.state.lock().expect("sim local store lock poisoned");
            state.check_not_destroyed()?;
            (state.budget, state.live.pins.clone())
        };
        budget.plan_eviction(candidates, &live_pins, bytes_to_free)
    }

    /// Simulate local on-disk bit-rot for `cid` so subsequent
    /// [`LocalStore::get_object`] calls fail with
    /// [`LocalStoreError::CorruptLocalData`] until repaired via `put_object`.
    pub fn corrupt_stored_object(&self, cid: &Cid) -> bool {
        let mut state = self.state.lock().expect("sim local store lock poisoned");
        if state.destroyed {
            return false;
        }
        let mut found = false;

        if let Some(live_bytes) = state.live.objects.get(cid).cloned() {
            found = true;
            if let Some(flipped) = flip_bytes_for_corruption(cid, &live_bytes, self.policy) {
                state.live.objects.insert(cid.clone(), flipped);
            } else {
                state.live.corrupt_objects.insert(cid.clone());
            }
        }

        if let Some(durable_bytes) = state.durable.objects.get(cid).cloned() {
            found = true;
            if let Some(flipped) = flip_bytes_for_corruption(cid, &durable_bytes, self.policy) {
                state.durable.objects.insert(cid.clone(), flipped);
            } else {
                state.durable.corrupt_objects.insert(cid.clone());
            }
        }

        found
    }

    /// Simulate corruption of an existing local metadata entry under
    /// `(namespace, key)`.
    pub fn corrupt_metadata(&self, namespace: &MetadataNamespace, key: &[u8]) -> bool {
        let mut state = self.state.lock().expect("sim local store lock poisoned");
        if state.destroyed {
            return false;
        }
        let mut found = false;
        let marker = (namespace.clone(), Box::<[u8]>::from(key));

        if state
            .live
            .metadata
            .get(namespace)
            .is_some_and(|m| m.contains_key(key))
        {
            found = true;
            state.live.corrupt_metadata.insert(marker.clone());
        }

        if state
            .durable
            .metadata
            .get(namespace)
            .is_some_and(|m| m.contains_key(key))
        {
            found = true;
            state.durable.corrupt_metadata.insert(marker);
        }

        found
    }

    /// Queue a one-shot [`LocalStoreError::Io`] fault returned by the next
    /// polled [`LocalStore`] operation (or graceful shutdown `flush`).
    pub fn inject_next_io_error(&self, message: impl Into<String>) {
        let mut state = self.state.lock().expect("sim local store lock poisoned");
        state.injected_io_errors.push_back(message.into());
    }

    /// Clear all queued injected [`LocalStoreError::Io`] faults.
    pub fn clear_injected_io_errors(&self) {
        let mut state = self.state.lock().expect("sim local store lock poisoned");
        state.injected_io_errors.clear();
    }

    pub(crate) fn begin_usage_capture(&self) -> Result<(), LocalStoreError> {
        let mut state = self.state.lock().expect("sim local store lock poisoned");
        state.peaks = Some(UsagePeaks {
            live: state.live.total_bytes()?,
            durable: state.durable.total_bytes()?,
        });
        Ok(())
    }

    pub(crate) fn take_usage_capture(&self) -> Option<UsagePeaks> {
        self.state
            .lock()
            .expect("sim local store lock poisoned")
            .peaks
            .take()
    }

    pub(crate) fn flush_sync(&self) -> Result<u64, LocalStoreError> {
        let durable_bytes = {
            let mut state = self.state.lock().expect("sim local store lock poisoned");
            state.take_injected_io_error()?;
            let live_total = state.live.total_bytes()?;
            state.budget.check_total(live_total)?;
            state.durable = state.live.clone();
            if let Some(peaks) = &mut state.peaks {
                peaks.durable = peaks.durable.max(live_total);
            }
            live_total
        };
        self.core.record_trace(
            Some(self.host_id),
            TraceEventKind::StoreFlush,
            format!("durable_bytes={durable_bytes}"),
        );
        Ok(durable_bytes)
    }

    pub(crate) fn crash_recover(&self) -> CrashRecoverySummary {
        let mut state = self.state.lock().expect("sim local store lock poisoned");
        let usage = state.usage();
        state.live = state.durable.clone();
        state.record_live(usage.durable_bytes());
        CrashRecoverySummary {
            discarded_volatile_bytes: usage.volatile_bytes(),
            surviving_durable_bytes: usage.durable_bytes(),
            had_unflushed_changes: usage.has_unflushed_changes,
        }
    }

    pub(crate) fn destroy_permanently(&self) {
        let mut state = self.state.lock().expect("sim local store lock poisoned");
        state.destroyed = true;
        state.live = StoreSnapshot::default();
        state.durable = StoreSnapshot::default();
        state.injected_io_errors.clear();
    }
}

impl LocalStore for SimLocalStore {
    fn get_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<Arc<[u8]>, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("sim local store lock poisoned");
            state.take_injected_io_error()?;

            let Some(bytes) = state.live.objects.get(cid) else {
                return Err(LocalStoreError::UnavailableLocally);
            };
            if state.live.corrupt_objects.contains(cid) {
                return Err(LocalStoreError::CorruptLocalData(format!(
                    "stored object {cid} is marked corrupt"
                )));
            }
            cid.verify_raw_bytes_with_policy(bytes, self.policy)
                .map_err(|err| {
                    LocalStoreError::CorruptLocalData(format!(
                        "stored object {cid} failed CID verification: {err}"
                    ))
                })?;
            Ok(Arc::clone(bytes))
        })
    }

    fn contains_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("sim local store lock poisoned");
            state.take_injected_io_error()?;
            Ok(state.live.objects.contains_key(cid))
        })
    }

    fn is_object_durable<'a>(
        &'a self,
        cid: &'a Cid,
    ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("sim local store lock poisoned");
            state.take_injected_io_error()?;

            let (Some(live_bytes), Some(durable_bytes)) =
                (state.live.objects.get(cid), state.durable.objects.get(cid))
            else {
                return Ok(false);
            };
            if state.live.corrupt_objects.contains(cid)
                || state.durable.corrupt_objects.contains(cid)
            {
                return Ok(false);
            }
            if live_bytes.as_ref() != durable_bytes.as_ref() {
                return Ok(false);
            }
            Ok(cid
                .verify_raw_bytes_with_policy(durable_bytes, self.policy)
                .is_ok())
        })
    }

    fn put_object<'a>(
        &'a self,
        cid: &'a Cid,
        bytes: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            let trace_detail = {
                let mut state = self.state.lock().expect("sim local store lock poisoned");
                state.take_injected_io_error()?;

                cid.verify_raw_bytes_with_policy(&bytes, self.policy)
                    .map_err(|err| {
                        LocalStoreError::CorruptLocalData(format!(
                            "refusing to store unverified or mismatched bytes for {cid}: {err}"
                        ))
                    })?;

                let new_len = len_to_u64(bytes.len())?;
                let existing = state.live.objects.get(cid);
                if let Some(existing_bytes) = existing
                    && existing_bytes.as_ref() == bytes.as_ref()
                    && !state.live.corrupt_objects.contains(cid)
                {
                    return Ok(());
                }

                let old_len = match existing {
                    Some(existing_bytes) => len_to_u64(existing_bytes.len())?,
                    None => 0,
                };
                let current_total = state.live.total_bytes()?;
                let projected_total =
                    state
                        .budget
                        .check_replacement(current_total, old_len, new_len)?;

                state.live.object_bytes = state
                    .live
                    .object_bytes
                    .checked_sub(old_len)
                    .and_then(|base| base.checked_add(new_len))
                    .ok_or_else(|| {
                        LocalStoreError::CorruptLocalData(
                            "object byte accounting overflowed or underflowed".into(),
                        )
                    })?;
                state.live.objects.insert(cid.clone(), bytes);
                state.live.corrupt_objects.remove(cid);
                state.record_live(projected_total);
                #[cfg(debug_assertions)]
                state.live.debug_assert_accounting();
                format!("cid={cid} bytes={new_len}")
            };

            self.core.record_trace(
                Some(self.host_id),
                TraceEventKind::StorePutObject,
                trace_detail,
            );
            Ok(())
        })
    }

    fn delete_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            let trace_detail = {
                let mut state = self.state.lock().expect("sim local store lock poisoned");
                state.take_injected_io_error()?;
                validate_delete_allowed(cid, &state.live.pins)?;

                let removed_len = if let Some(removed) = state.live.objects.remove(cid) {
                    let len = len_to_u64(removed.len())?;
                    state.live.object_bytes =
                        state.live.object_bytes.checked_sub(len).ok_or_else(|| {
                            LocalStoreError::CorruptLocalData(
                                "object byte accounting underflow on delete".into(),
                            )
                        })?;
                    Some(len)
                } else {
                    None
                };
                state.live.corrupt_objects.remove(cid);
                #[cfg(debug_assertions)]
                state.live.debug_assert_accounting();
                removed_len.map(|len| format!("cid={cid} bytes={len}"))
            };

            if let Some(detail) = trace_detail {
                self.core.record_trace(
                    Some(self.host_id),
                    TraceEventKind::StoreDeleteObject,
                    detail,
                );
            }
            Ok(())
        })
    }

    fn object_size<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<u64, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("sim local store lock poisoned");
            state.take_injected_io_error()?;
            let Some(bytes) = state.live.objects.get(cid) else {
                return Err(LocalStoreError::UnavailableLocally);
            };
            len_to_u64(bytes.len())
        })
    }

    fn list_object_cids<'a>(&'a self) -> BoxFuture<'a, Result<Vec<Cid>, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("sim local store lock poisoned");
            state.take_injected_io_error()?;
            Ok(state.live.objects.keys().cloned().collect())
        })
    }

    fn get_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<Arc<[u8]>>, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("sim local store lock poisoned");
            state.take_injected_io_error()?;

            let corrupt_key = (namespace.clone(), Box::<[u8]>::from(key));
            if state.live.corrupt_metadata.contains(&corrupt_key) {
                return Err(LocalStoreError::CorruptLocalData(format!(
                    "corrupt local metadata entry in namespace `{namespace}`"
                )));
            }

            Ok(state
                .live
                .metadata
                .get(namespace)
                .and_then(|entries| entries.get(key))
                .cloned())
        })
    }

    fn is_metadata_durable<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("sim local store lock poisoned");
            state.take_injected_io_error()?;

            let (Some(live_val), Some(durable_val)) = (
                state
                    .live
                    .metadata
                    .get(namespace)
                    .and_then(|entries| entries.get(key)),
                state
                    .durable
                    .metadata
                    .get(namespace)
                    .and_then(|entries| entries.get(key)),
            ) else {
                return Ok(false);
            };
            let corrupt_key = (namespace.clone(), Box::<[u8]>::from(key));
            if state.live.corrupt_metadata.contains(&corrupt_key)
                || state.durable.corrupt_metadata.contains(&corrupt_key)
            {
                return Ok(false);
            }
            Ok(live_val.as_ref() == durable_val.as_ref())
        })
    }

    fn metadata_size<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<u64>, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("sim local store lock poisoned");
            state.take_injected_io_error()?;

            let Some(val) = state
                .live
                .metadata
                .get(namespace)
                .and_then(|entries| entries.get(key))
            else {
                return Ok(None);
            };
            Ok(Some(metadata_entry_bytes(namespace, key, val)?))
        })
    }

    fn put_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
        value: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            let trace_detail = {
                let mut state = self.state.lock().expect("sim local store lock poisoned");
                state.take_injected_io_error()?;

                let new_entry_bytes = metadata_entry_bytes(namespace, key, &value)?;
                let old_entry_bytes = match state
                    .live
                    .metadata
                    .get(namespace)
                    .and_then(|entries| entries.get(key))
                {
                    Some(old_val) => metadata_entry_bytes(namespace, key, old_val)?,
                    None => 0,
                };

                let current_total = state.live.total_bytes()?;
                let projected_total = state.budget.check_replacement(
                    current_total,
                    old_entry_bytes,
                    new_entry_bytes,
                )?;

                state.live.metadata_bytes = state
                    .live
                    .metadata_bytes
                    .checked_sub(old_entry_bytes)
                    .and_then(|base| base.checked_add(new_entry_bytes))
                    .ok_or_else(|| {
                        LocalStoreError::CorruptLocalData(
                            "metadata byte accounting overflowed or underflowed".into(),
                        )
                    })?;

                let key_hash = short_sha256_hex(key);
                let val_len = value.len();
                let val_hash = short_sha256_hex(&value);
                state
                    .live
                    .metadata
                    .entry(namespace.clone())
                    .or_default()
                    .insert(Box::<[u8]>::from(key), value);
                state
                    .live
                    .corrupt_metadata
                    .remove(&(namespace.clone(), Box::<[u8]>::from(key)));
                state.record_live(projected_total);
                #[cfg(debug_assertions)]
                state.live.debug_assert_accounting();
                format!(
                    "ns={namespace} key_sha256={key_hash} val_bytes={val_len} val_sha256={val_hash}"
                )
            };

            self.core.record_trace(
                Some(self.host_id),
                TraceEventKind::StorePutMetadata,
                trace_detail,
            );
            Ok(())
        })
    }

    fn delete_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            let trace_detail = {
                let mut state = self.state.lock().expect("sim local store lock poisoned");
                state.take_injected_io_error()?;

                let (removed, remove_namespace) =
                    if let Some(entries) = state.live.metadata.get_mut(namespace) {
                        let removed = entries.remove(key);
                        (removed, entries.is_empty())
                    } else {
                        (None, false)
                    };
                let detail = if let Some(old_val) = removed {
                    let old_bytes = metadata_entry_bytes(namespace, key, &old_val)?;
                    state.live.metadata_bytes = state
                        .live
                        .metadata_bytes
                        .checked_sub(old_bytes)
                        .ok_or_else(|| {
                            LocalStoreError::CorruptLocalData(
                                "metadata byte accounting underflow on delete".into(),
                            )
                        })?;
                    Some(format!(
                        "ns={namespace} key_sha256={}",
                        short_sha256_hex(key)
                    ))
                } else {
                    None
                };
                if remove_namespace {
                    state.live.metadata.remove(namespace);
                }
                state
                    .live
                    .corrupt_metadata
                    .remove(&(namespace.clone(), Box::<[u8]>::from(key)));
                #[cfg(debug_assertions)]
                state.live.debug_assert_accounting();
                detail
            };

            if let Some(detail) = trace_detail {
                self.core.record_trace(
                    Some(self.host_id),
                    TraceEventKind::StoreDeleteMetadata,
                    detail,
                );
            }
            Ok(())
        })
    }

    fn list_metadata_keys<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
    ) -> BoxFuture<'a, Result<Vec<Arc<[u8]>>, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("sim local store lock poisoned");
            state.take_injected_io_error()?;
            let keys = state
                .live
                .metadata
                .get(namespace)
                .map(|entries| entries.keys().map(|k| Arc::from(k.as_ref())).collect())
                .unwrap_or_default();
            Ok(keys)
        })
    }

    fn pin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            let inserted = {
                let mut state = self.state.lock().expect("sim local store lock poisoned");
                state.take_injected_io_error()?;
                if state.live.pins.contains(cid) {
                    false
                } else {
                    let pin_bytes = pin_record_bytes(cid);
                    let current_total = state.live.total_bytes()?;
                    let projected_total = state.budget.check_addition(current_total, pin_bytes)?;

                    state.live.metadata_bytes = state
                        .live
                        .metadata_bytes
                        .checked_add(pin_bytes)
                        .ok_or_else(|| {
                            LocalStoreError::CorruptLocalData(
                                "pin metadata byte accounting overflowed".into(),
                            )
                        })?;
                    state.live.pins.insert(cid.clone());
                    state.record_live(projected_total);
                    #[cfg(debug_assertions)]
                    state.live.debug_assert_accounting();
                    true
                }
            };

            if inserted {
                self.core.record_trace(
                    Some(self.host_id),
                    TraceEventKind::StorePinObject,
                    format!("cid={cid}"),
                );
            }
            Ok(())
        })
    }

    fn unpin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            let removed = {
                let mut state = self.state.lock().expect("sim local store lock poisoned");
                state.take_injected_io_error()?;
                if state.live.pins.remove(cid) {
                    let pin_bytes = pin_record_bytes(cid);
                    state.live.metadata_bytes = state
                        .live
                        .metadata_bytes
                        .checked_sub(pin_bytes)
                        .ok_or_else(|| {
                            LocalStoreError::CorruptLocalData(
                                "pin metadata byte accounting underflow on unpin".into(),
                            )
                        })?;
                    #[cfg(debug_assertions)]
                    state.live.debug_assert_accounting();
                    true
                } else {
                    false
                }
            };

            if removed {
                self.core.record_trace(
                    Some(self.host_id),
                    TraceEventKind::StoreUnpinObject,
                    format!("cid={cid}"),
                );
            }
            Ok(())
        })
    }

    fn is_pinned<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("sim local store lock poisoned");
            state.take_injected_io_error()?;
            Ok(state.live.pins.contains(cid))
        })
    }

    fn pinned_cids<'a>(&'a self) -> BoxFuture<'a, Result<BTreeSet<Cid>, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("sim local store lock poisoned");
            state.take_injected_io_error()?;
            Ok(state.live.pins.clone())
        })
    }

    fn storage_usage<'a>(&'a self) -> BoxFuture<'a, Result<StorageUsage, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("sim local store lock poisoned");
            state.take_injected_io_error()?;
            Ok(state.usage())
        })
    }

    fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            let _durable_bytes = self.flush_sync()?;
            Ok(())
        })
    }
}
