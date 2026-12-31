//! Lightweight deterministic in-memory [`MemoryLocalStore`] contract test
//! double (ADRs 0005, 0006, 0007, and 0008).
//!
//! Backed strictly by `BTreeMap` and `BTreeSet` (zero `HashMap`/`HashSet`,
//! zero ambient I/O), `MemoryLocalStore` enforces capacity budgets, pinned-CID
//! eviction protection, raw-byte CID verification, and an explicit volatile
//! vs. flushed durable state split so downstream crates (such as
//! `collective-host`) can unit-test against [`LocalStore`] without depending
//! on `collective-sim`. [`ProtectedMemoryStore`] pairs the same operations
//! with an injected protection provider and explicit recovery.

mod protected;

pub use protected::{ProtectedMemoryStore, ProtectionCut};

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex};

use collective_object::{Cid, FormatPolicy};
use collective_runtime::BoxFuture;

use crate::budget::{
    CapacityBudget, StorageUsage, len_to_u64, metadata_entry_bytes, pin_record_bytes,
    validate_delete_allowed,
};
use crate::contract::LocalStore;
use crate::error::LocalStoreError;
use crate::metadata::MetadataNamespace;
use crate::protection::RecordKey;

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

struct MemoryStoreState {
    budget: CapacityBudget,
    durable: StoreSnapshot,
    live: StoreSnapshot,
    injected_io_errors: VecDeque<String>,
    protection: Option<Box<protected::ProtectionState>>,
}

impl MemoryStoreState {
    fn policy(&self) -> FormatPolicy {
        self.protection
            .as_ref()
            .map_or(FormatPolicy::AllowDraft, |p| p.policy)
    }

    fn begin_operation(&mut self) -> Result<(), LocalStoreError> {
        if let Some(protection) = &mut self.protection {
            protection.verify(&self.durable)?;
        }
        if let Some(msg) = self.injected_io_errors.pop_front() {
            Err(LocalStoreError::Io(msg))
        } else {
            Ok(())
        }
    }

    fn begin_lookup(&mut self, key: impl FnOnce() -> RecordKey) -> Result<(), LocalStoreError> {
        self.begin_operation()?;
        if let Some(protection) = &mut self.protection {
            protection.check_lookup(&key(), &self.live, &self.durable)?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), LocalStoreError> {
        self.begin_operation()?;
        self.budget.check_total(self.live.total_bytes()?)?;
        if let Some(protection) = &mut self.protection {
            return protection.flush(&self.live, &mut self.durable);
        }
        self.durable = self.live.clone();
        Ok(())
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

/// Deterministic `BTreeMap`-backed [`LocalStore`] contract test double.
///
/// Models volatile in-memory writes versus crash-durable state separated by
/// [`LocalStore::flush`], enforces exact `u64` capacity budgets across objects
/// plus mutable local metadata, enforces pinned-CID non-eviction, verifies raw
/// object bytes against their bare [`Cid`], and provides test hooks for crash
/// simulation, on-disk corruption, and I/O fault injection.
pub struct MemoryLocalStore {
    state: Mutex<MemoryStoreState>,
}

impl fmt::Debug for MemoryLocalStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.lock().expect("memory local store lock poisoned");
        let usage = state.usage();
        f.debug_struct("MemoryLocalStore")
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

impl MemoryLocalStore {
    /// Construct an empty [`MemoryLocalStore`] enforcing an exact
    /// `budget_bytes` storage ceiling.
    #[must_use]
    pub fn new(budget_bytes: u64) -> Self {
        Self::with_state(budget_bytes, None)
    }

    fn with_state(budget_bytes: u64, protection: Option<Box<protected::ProtectionState>>) -> Self {
        Self {
            state: Mutex::new(MemoryStoreState {
                budget: CapacityBudget::new(budget_bytes),
                durable: StoreSnapshot::default(),
                live: StoreSnapshot::default(),
                injected_io_errors: VecDeque::new(),
                protection,
            }),
        }
    }

    /// Construct an empty [`MemoryLocalStore`] with an effectively unbounded
    /// (`u64::MAX`) capacity budget for unit tests that do not test capacity
    /// limits.
    #[must_use]
    pub fn unlimited() -> Self {
        Self::new(u64::MAX)
    }

    /// Return the currently configured capacity budget ceiling in bytes.
    #[must_use]
    pub fn budget_bytes(&self) -> u64 {
        let state = self.state.lock().expect("memory local store lock poisoned");
        state.budget.budget_bytes()
    }

    /// Update the configured capacity budget ceiling to `new_budget_bytes`.
    ///
    /// Fails with [`LocalStoreError::CapacityExceeded`] without mutating the
    /// budget if either `durable_bytes` or `live_bytes` exceeds
    /// `new_budget_bytes`, preserving the hard `durable_bytes <= budget`
    /// invariant.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError::CapacityExceeded`] if current durable or
    /// live usage exceeds `new_budget_bytes`.
    pub fn set_budget(&self, new_budget_bytes: u64) -> Result<(), LocalStoreError> {
        let mut state = self.state.lock().expect("memory local store lock poisoned");
        let durable_total = state.durable.total_bytes()?;
        let live_total = state.live.total_bytes()?;
        let resized = state
            .budget
            .check_resize(durable_total, live_total, new_budget_bytes)?;
        state.budget = resized;
        Ok(())
    }

    /// Return a synchronous snapshot of current [`StorageUsage`].
    #[must_use]
    pub fn usage_snapshot(&self) -> StorageUsage {
        let state = self.state.lock().expect("memory local store lock poisoned");
        state.usage()
    }

    /// Simulate an abrupt host crash (ADR 0005): discard all unflushed object
    /// writes, deletions, metadata mutations, and pin updates, recovering
    /// strictly to the last successful [`LocalStore::flush`] snapshot.
    pub fn simulate_crash(&self) {
        let mut state = self.state.lock().expect("memory local store lock poisoned");
        state.live = state.durable.clone();
    }

    /// Return `true` if `cid` exists in the crash-durable (flushed) snapshot.
    #[must_use]
    pub fn contains_durable_object(&self, cid: &Cid) -> bool {
        let state = self.state.lock().expect("memory local store lock poisoned");
        state.durable.objects.contains_key(cid)
    }

    /// Return the raw bytes for `cid` from the crash-durable (flushed)
    /// snapshot, or `None` if not yet durably flushed.
    #[must_use]
    pub fn get_durable_object(&self, cid: &Cid) -> Option<Arc<[u8]>> {
        let state = self.state.lock().expect("memory local store lock poisoned");
        state.durable.objects.get(cid).cloned()
    }

    /// Return all CIDs currently present in the crash-durable (flushed)
    /// snapshot in canonical sorted order.
    #[must_use]
    pub fn durable_object_cids(&self) -> BTreeSet<Cid> {
        let state = self.state.lock().expect("memory local store lock poisoned");
        state.durable.objects.keys().cloned().collect()
    }

    /// Return all CIDs currently present in the live view in canonical sorted
    /// order.
    #[must_use]
    pub fn live_object_cids(&self) -> BTreeSet<Cid> {
        let state = self.state.lock().expect("memory local store lock poisoned");
        state.live.objects.keys().cloned().collect()
    }

    /// Return all CIDs pinned in the crash-durable (flushed) snapshot in
    /// canonical sorted order.
    #[must_use]
    pub fn durable_pinned_cids(&self) -> BTreeSet<Cid> {
        let state = self.state.lock().expect("memory local store lock poisoned");
        state.durable.pins.clone()
    }

    /// Simulate local on-disk bit-rot for an already-stored object `cid` so
    /// subsequent [`LocalStore::get_object`] calls fail with
    /// [`LocalStoreError::CorruptLocalData`] (preserving exact byte length and
    /// budget invariants).
    ///
    /// Corrupts both the live view and (if already flushed) the durable
    /// snapshot so corruption persists across [`Self::simulate_crash`] until
    /// repaired via [`LocalStore::put_object`] with verified bytes. Calling
    /// this repeatedly on an already-corrupted object is idempotent.
    ///
    /// Returns `true` if `cid` was present in either live or durable state.
    pub fn corrupt_stored_object(&self, cid: &Cid) -> bool {
        let mut state = self.state.lock().expect("memory local store lock poisoned");
        let mut found = false;

        if let Some(live_bytes) = state.live.objects.get(cid).cloned() {
            found = true;
            if let Some(flipped) = flip_bytes_for_corruption(cid, &live_bytes, state.policy()) {
                state.live.objects.insert(cid.clone(), flipped);
            } else {
                state.live.corrupt_objects.insert(cid.clone());
            }
        }

        if let Some(durable_bytes) = state.durable.objects.get(cid).cloned() {
            found = true;
            if let Some(flipped) = flip_bytes_for_corruption(cid, &durable_bytes, state.policy()) {
                state.durable.objects.insert(cid.clone(), flipped);
            } else {
                state.durable.corrupt_objects.insert(cid.clone());
            }
        }

        found
    }

    /// Simulate local corruption of an existing metadata entry under
    /// `(namespace, key)` so subsequent [`LocalStore::get_metadata`] calls
    /// return [`LocalStoreError::CorruptLocalData`] until overwritten or
    /// deleted.
    ///
    /// Returns `true` if the metadata entry existed in live or durable state.
    pub fn corrupt_metadata(&self, namespace: &MetadataNamespace, key: &[u8]) -> bool {
        let mut state = self.state.lock().expect("memory local store lock poisoned");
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
    /// polled [`LocalStore`] operation (in FIFO insertion order).
    pub fn inject_next_io_error(&self, message: impl Into<String>) {
        let mut state = self.state.lock().expect("memory local store lock poisoned");
        state.injected_io_errors.push_back(message.into());
    }

    /// Clear all queued injected [`LocalStoreError::Io`] faults.
    pub fn clear_injected_io_errors(&self) {
        let mut state = self.state.lock().expect("memory local store lock poisoned");
        state.injected_io_errors.clear();
    }
}

impl LocalStore for MemoryLocalStore {
    fn get_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<Arc<[u8]>, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_lookup(|| RecordKey::Object(cid.clone()))?;

            let Some(bytes) = state.live.objects.get(cid) else {
                return Err(LocalStoreError::UnavailableLocally);
            };
            if state.live.corrupt_objects.contains(cid) {
                return Err(LocalStoreError::CorruptLocalData(format!(
                    "stored object {cid} is marked corrupt"
                )));
            }
            cid.verify_raw_bytes_with_policy(bytes, state.policy())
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
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_lookup(|| RecordKey::Object(cid.clone()))?;
            Ok(state.live.objects.contains_key(cid))
        })
    }

    fn is_object_durable<'a>(
        &'a self,
        cid: &'a Cid,
    ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_lookup(|| RecordKey::Object(cid.clone()))?;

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
                .verify_raw_bytes_with_policy(durable_bytes, state.policy())
                .is_ok())
        })
    }

    fn put_object<'a>(
        &'a self,
        cid: &'a Cid,
        bytes: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_lookup(|| RecordKey::Object(cid.clone()))?;

            cid.verify_raw_bytes_with_policy(&bytes, state.policy())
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
            let _projected_total =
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
            #[cfg(debug_assertions)]
            state.live.debug_assert_accounting();
            Ok(())
        })
    }

    fn delete_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_lookup(|| RecordKey::Object(cid.clone()))?;
            validate_delete_allowed(cid, &state.live.pins)?;

            if let Some(removed) = state.live.objects.remove(cid) {
                let removed_len = len_to_u64(removed.len())?;
                state.live.object_bytes = state
                    .live
                    .object_bytes
                    .checked_sub(removed_len)
                    .ok_or_else(|| {
                        LocalStoreError::CorruptLocalData(
                            "object byte accounting underflow on delete".into(),
                        )
                    })?;
            }
            state.live.corrupt_objects.remove(cid);
            #[cfg(debug_assertions)]
            state.live.debug_assert_accounting();
            Ok(())
        })
    }

    fn object_size<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<u64, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_lookup(|| RecordKey::Object(cid.clone()))?;
            let Some(bytes) = state.live.objects.get(cid) else {
                return Err(LocalStoreError::UnavailableLocally);
            };
            len_to_u64(bytes.len())
        })
    }

    fn list_object_cids<'a>(&'a self) -> BoxFuture<'a, Result<Vec<Cid>, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_operation()?;
            Ok(state.live.objects.keys().cloned().collect())
        })
    }

    fn get_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<Arc<[u8]>>, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_lookup(|| RecordKey::Metadata(namespace.clone(), key.into()))?;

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
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_lookup(|| RecordKey::Metadata(namespace.clone(), key.into()))?;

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
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_lookup(|| RecordKey::Metadata(namespace.clone(), key.into()))?;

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
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_lookup(|| RecordKey::Metadata(namespace.clone(), key.into()))?;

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
            let _projected_total =
                state
                    .budget
                    .check_replacement(current_total, old_entry_bytes, new_entry_bytes)?;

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
            #[cfg(debug_assertions)]
            state.live.debug_assert_accounting();
            Ok(())
        })
    }

    fn delete_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_lookup(|| RecordKey::Metadata(namespace.clone(), key.into()))?;

            let (removed, remove_namespace) =
                if let Some(entries) = state.live.metadata.get_mut(namespace) {
                    let removed = entries.remove(key);
                    (removed, entries.is_empty())
                } else {
                    (None, false)
                };
            if let Some(old_val) = removed {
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
            }
            if remove_namespace {
                state.live.metadata.remove(namespace);
            }
            state
                .live
                .corrupt_metadata
                .remove(&(namespace.clone(), Box::<[u8]>::from(key)));
            #[cfg(debug_assertions)]
            state.live.debug_assert_accounting();
            Ok(())
        })
    }

    fn list_metadata_keys<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
    ) -> BoxFuture<'a, Result<Vec<Arc<[u8]>>, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_operation()?;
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
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_lookup(|| RecordKey::Pin(cid.clone()))?;
            if state.live.pins.contains(cid) {
                return Ok(());
            }

            let pin_bytes = pin_record_bytes(cid);
            let current_total = state.live.total_bytes()?;
            let _projected_total = state.budget.check_addition(current_total, pin_bytes)?;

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
            #[cfg(debug_assertions)]
            state.live.debug_assert_accounting();
            Ok(())
        })
    }

    fn unpin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_lookup(|| RecordKey::Pin(cid.clone()))?;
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
            }
            Ok(())
        })
    }

    fn is_pinned<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_lookup(|| RecordKey::Pin(cid.clone()))?;
            Ok(state.live.pins.contains(cid))
        })
    }

    fn pinned_cids<'a>(&'a self) -> BoxFuture<'a, Result<BTreeSet<Cid>, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_operation()?;
            Ok(state.live.pins.clone())
        })
    }

    fn storage_usage<'a>(&'a self) -> BoxFuture<'a, Result<StorageUsage, LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.begin_operation()?;
            Ok(state.usage())
        })
    }

    fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            let mut state = self.state.lock().expect("memory local store lock poisoned");
            state.flush()
        })
    }
}
