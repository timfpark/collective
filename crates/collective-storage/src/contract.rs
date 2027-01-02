//! Object-safe runtime-neutral [`LocalStore`] contract (ADRs 0001, 0003, 0005,
//! 0006, 0007, 0008, and 0010).
//!
//! `LocalStore` isolates trusted local storage completely from peer networking
//! (`collective-transport`):
//! - Immutable raw-byte objects are keyed solely by bare [`Cid`] (never
//!   decryption keys or `ObjectRef` capabilities).
//! - Mutable host-local state (pins, shard boundaries, placements, routing
//!   records, working drafts) lives in explicitly namespaced key-value storage.
//! - Pinning and [`StorageUsage`] hooks protect pinned CIDs from eviction and
//!   expose durable vs. volatile byte usage against the host's capacity budget.
//! - [`LocalStore::flush`] provides an explicit durability barrier separating
//!   volatile writes from crash-durable state.

use std::collections::BTreeSet;
use std::sync::Arc;

use collective_object::Cid;
use collective_runtime::BoxFuture;

use crate::budget::StorageUsage;
use crate::error::LocalStoreError;
use crate::metadata::MetadataNamespace;

/// Process-local identity of one flushed inventory in one uninterrupted
/// owner session. Create a fresh identity on open, recovery and every
/// committed change. Clones compare equal; a new identity never does,
/// even after reopening the same durable checkpoint.
#[derive(Clone)]
pub struct VerifiedGeneration(Arc<()>);

impl VerifiedGeneration {
    #[must_use]
    pub fn fresh() -> Self {
        Self(Arc::new(()))
    }

    #[must_use]
    pub fn matches(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// Object-safe local storage contract for [`crate::MemoryLocalStore`], the
/// simulator's crash-consistent store (`collective-sim`), and the protected
/// on-disk adapter (`collective-storage-fs`).
///
/// Stores are `Send + Sync`. Methods return boxed `Send` futures
/// ([`BoxFuture`]) so callers can use `dyn LocalStore` without depending on
/// a particular async runtime.
///
/// Durable adapters require an injected [`crate::StoreProtection`]. Authenticate
/// the selected checkpoint before trusting presence, absence or retention, and
/// verify opened object bytes against their CID before returning them. Never
/// replace protection failures with an empty view or a cache miss.
pub trait LocalStore: Send + Sync {
    /// Retrieve the raw stored bytes for bare `cid`.
    ///
    /// Returns [`LocalStoreError::UnavailableLocally`] if `cid` is not held on
    /// this host (never implying it is missing from the collection per ADR
    /// 0001), or [`LocalStoreError::CorruptLocalData`] if local bytes fail CID
    /// integrity verification.
    fn get_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<Arc<[u8]>, LocalStoreError>>;

    /// Return `true` if `cid` is present in the store's live view (including
    /// unflushed writes).
    fn contains_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>>;

    /// Return `true` if `cid` is currently retained in the live view **and**
    /// durably committed by [`Self::flush`] with matching verified bytes so a
    /// crash will not lose it (ADR 0003, ADR 0005, ADR 0008).
    ///
    /// Returns `Ok(false)` when `cid` is absent, present only as an unflushed
    /// volatile write, marked for an unflushed deletion, or locally corrupted
    /// in either live or durable state.
    fn is_object_durable<'a>(
        &'a self,
        cid: &'a Cid,
    ) -> BoxFuture<'a, Result<bool, LocalStoreError>>;

    /// Store raw object `bytes` under bare `cid`.
    ///
    /// Implementations must enforce the configured capacity budget (returning
    /// [`LocalStoreError::CapacityExceeded`] without mutating state when the
    /// write would breach the budget), reject mismatched bytes with
    /// [`LocalStoreError::CorruptLocalData`], and treat re-storing an already
    /// present identical `cid` idempotently without double-charging bytes.
    ///
    /// Writes remain volatile until [`Self::flush`] completes (ADR 0005).
    fn put_object<'a>(
        &'a self,
        cid: &'a Cid,
        bytes: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>>;

    /// Remove the object stored under bare `cid` from local storage.
    ///
    /// Refuses deletion with [`LocalStoreError::Pinned`] if `cid` is currently
    /// pinned (enforcing ADR 0008's `pinned_eviction_count == 0` invariant).
    /// Deleting an absent, unpinned `cid` is idempotent and returns `Ok(())`.
    ///
    /// Deletions remain volatile until [`Self::flush`] completes (ADR 0005).
    fn delete_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>>;

    /// Return the exact raw byte length of the locally stored object for `cid`.
    ///
    /// Returns [`LocalStoreError::UnavailableLocally`] if `cid` is not held on
    /// this host.
    fn object_size<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<u64, LocalStoreError>>;

    /// List all bare object [`Cid`]s currently present in the store's live view
    /// (including unflushed writes and excluding unflushed deletions) in
    /// deterministic canonical unsigned-byte lexicographic order with no
    /// duplicates (ADRs 0005, 0006, 0013).
    ///
    /// Includes locally corrupted stored entries so callers (such as
    /// mark-and-sweep garbage collection) can account for every stored object
    /// while integrity verification remains enforced by [`Self::get_object`].
    fn list_object_cids<'a>(&'a self) -> BoxFuture<'a, Result<Vec<Cid>, LocalStoreError>>;

    /// Read a mutable local metadata entry from `namespace` under `key`.
    ///
    /// Returns `Ok(None)` if no entry exists for `(namespace, key)`.
    fn get_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<Arc<[u8]>>, LocalStoreError>>;

    /// Return `true` if `(namespace, key)` is currently retained in the live
    /// view **and** durably committed by [`Self::flush`] with matching bytes
    /// and without local corruption in either live or durable state so a crash
    /// will not lose it (ADR 0003, ADR 0005, ADR 0008, ADR 0014).
    ///
    /// Returns `Ok(false)` when the entry is absent, present only as an
    /// unflushed volatile write or modification, marked for an unflushed
    /// deletion, or locally corrupted in either live or durable state.
    fn is_metadata_durable<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<bool, LocalStoreError>>;

    /// Return the exact deterministic byte size ([`crate::metadata_entry_bytes`])
    /// currently charged to the capacity budget for the live metadata entry
    /// under `(namespace, key)`, or `Ok(None)` if no live entry exists.
    ///
    /// Like [`Self::object_size`], this returns the currently charged byte
    /// count even when the entry is marked locally corrupt (`CorruptLocalData`),
    /// enabling exact net replacement accounting for in-place metadata repair
    /// at capacity (ADR 0008, ADR 0014).
    fn metadata_size<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<u64>, LocalStoreError>>;

    /// Write or replace a mutable local metadata entry in `namespace` under
    /// `key`.
    ///
    /// Metadata byte usage ([`crate::metadata_entry_bytes`]) counts toward the
    /// host's capacity budget (ADR 0008). Returns
    /// [`LocalStoreError::CapacityExceeded`] without mutating state if the net
    /// byte growth exceeds the configured budget.
    ///
    /// Writes remain volatile until [`Self::flush`] completes (ADR 0005).
    fn put_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
        value: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>>;

    /// Delete a mutable local metadata entry from `namespace` under `key`.
    ///
    /// Idempotent when absent. Deletions remain volatile until [`Self::flush`]
    /// completes (ADR 0005).
    fn delete_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<(), LocalStoreError>>;

    /// List all metadata keys currently stored in `namespace` in deterministic
    /// canonical unsigned-byte lexicographic order.
    fn list_metadata_keys<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
    ) -> BoxFuture<'a, Result<Vec<Arc<[u8]>>, LocalStoreError>>;

    /// Protect `cid` from deletion or eviction under storage pressure
    /// (ADR 0001, ADR 0008).
    ///
    /// A CID may be pinned before its object bytes are stored locally
    /// (ADR 0011). Persisted pin records count toward local metadata byte
    /// usage ([`crate::pin_record_bytes`]) and enforce the configured capacity
    /// budget (returning [`LocalStoreError::CapacityExceeded`] without mutating
    /// state if inserting a new pin would exceed the budget). Pinning an
    /// already-pinned CID is idempotent and charges zero additional bytes. Pin
    /// updates become crash-durable on [`Self::flush`].
    fn pin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>>;

    /// Remove pin protection from `cid`, releasing its pin-record metadata
    /// byte charge and making the object eligible for deletion or eviction
    /// under storage pressure.
    ///
    /// Unpinning an unpinned CID is idempotent. Pin updates become
    /// crash-durable on [`Self::flush`].
    fn unpin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>>;

    /// Return `true` if `cid` is currently pinned in the live view.
    fn is_pinned<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>>;

    /// Return all currently pinned CIDs in canonical unsigned-byte
    /// lexicographic order.
    fn pinned_cids<'a>(&'a self) -> BoxFuture<'a, Result<BTreeSet<Cid>, LocalStoreError>>;

    /// Return an exact deterministic [`StorageUsage`] snapshot reporting
    /// durable vs. volatile bytes, pinned-object bytes, and configured
    /// capacity budget (ADRs 0005 and 0008).
    fn storage_usage<'a>(&'a self) -> BoxFuture<'a, Result<StorageUsage, LocalStoreError>>;

    /// Require a clean batch. A store may additionally attest that every
    /// object, metadata entry and pin still matches the exact authenticated
    /// inventory. Return its session-local identity only after rechecking
    /// access and all row bindings. Propagate damage and uncertain outcomes.
    ///
    /// Callers must serialize the check and use at the owner's write gate.
    /// `None` means no reuse: neither usage nor a revision alone proves
    /// equality. This cannot establish a save outcome or replace recovery.
    fn verified_generation(
        &self,
    ) -> BoxFuture<'_, Result<Option<VerifiedGeneration>, LocalStoreError>> {
        Box::pin(async move {
            if self.storage_usage().await?.has_unflushed_changes {
                return Err(LocalStoreError::Busy);
            }
            Ok(None)
        })
    }

    /// Explicitly flush all volatile object, metadata, and pin mutations to
    /// crash-durable storage together, including deletions (ADRs 0005, 0025).
    ///
    /// A copy is reported as durably held only after `flush` succeeds
    /// (ADR 0003, ADR 0008). On [`LocalStoreError::OutcomeUnknown`], isolate
    /// the batch and refuse further mutations, flushes and garbage collection
    /// until recovery verifies the durable decision. Never replay on a guess.
    fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), LocalStoreError>>;
}

impl<S: LocalStore + ?Sized> LocalStore for &S {
    fn get_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<Arc<[u8]>, LocalStoreError>> {
        (**self).get_object(cid)
    }

    fn contains_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        (**self).contains_object(cid)
    }

    fn is_object_durable<'a>(
        &'a self,
        cid: &'a Cid,
    ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        (**self).is_object_durable(cid)
    }

    fn put_object<'a>(
        &'a self,
        cid: &'a Cid,
        bytes: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).put_object(cid, bytes)
    }

    fn delete_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).delete_object(cid)
    }

    fn object_size<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<u64, LocalStoreError>> {
        (**self).object_size(cid)
    }

    fn list_object_cids<'a>(&'a self) -> BoxFuture<'a, Result<Vec<Cid>, LocalStoreError>> {
        (**self).list_object_cids()
    }

    fn get_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<Arc<[u8]>>, LocalStoreError>> {
        (**self).get_metadata(namespace, key)
    }

    fn put_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
        value: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).put_metadata(namespace, key, value)
    }

    fn delete_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).delete_metadata(namespace, key)
    }

    fn list_metadata_keys<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
    ) -> BoxFuture<'a, Result<Vec<Arc<[u8]>>, LocalStoreError>> {
        (**self).list_metadata_keys(namespace)
    }

    fn is_metadata_durable<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        (**self).is_metadata_durable(namespace, key)
    }

    fn metadata_size<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<u64>, LocalStoreError>> {
        (**self).metadata_size(namespace, key)
    }

    fn pin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).pin_object(cid)
    }

    fn unpin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).unpin_object(cid)
    }

    fn is_pinned<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        (**self).is_pinned(cid)
    }

    fn pinned_cids<'a>(&'a self) -> BoxFuture<'a, Result<BTreeSet<Cid>, LocalStoreError>> {
        (**self).pinned_cids()
    }

    fn storage_usage<'a>(&'a self) -> BoxFuture<'a, Result<StorageUsage, LocalStoreError>> {
        (**self).storage_usage()
    }

    fn verified_generation(
        &self,
    ) -> BoxFuture<'_, Result<Option<VerifiedGeneration>, LocalStoreError>> {
        (**self).verified_generation()
    }

    fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).flush()
    }
}

impl<S: LocalStore + ?Sized> LocalStore for Box<S> {
    fn get_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<Arc<[u8]>, LocalStoreError>> {
        (**self).get_object(cid)
    }

    fn contains_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        (**self).contains_object(cid)
    }

    fn is_object_durable<'a>(
        &'a self,
        cid: &'a Cid,
    ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        (**self).is_object_durable(cid)
    }

    fn put_object<'a>(
        &'a self,
        cid: &'a Cid,
        bytes: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).put_object(cid, bytes)
    }

    fn delete_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).delete_object(cid)
    }

    fn object_size<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<u64, LocalStoreError>> {
        (**self).object_size(cid)
    }

    fn list_object_cids<'a>(&'a self) -> BoxFuture<'a, Result<Vec<Cid>, LocalStoreError>> {
        (**self).list_object_cids()
    }

    fn get_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<Arc<[u8]>>, LocalStoreError>> {
        (**self).get_metadata(namespace, key)
    }

    fn put_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
        value: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).put_metadata(namespace, key, value)
    }

    fn delete_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).delete_metadata(namespace, key)
    }

    fn list_metadata_keys<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
    ) -> BoxFuture<'a, Result<Vec<Arc<[u8]>>, LocalStoreError>> {
        (**self).list_metadata_keys(namespace)
    }

    fn is_metadata_durable<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        (**self).is_metadata_durable(namespace, key)
    }

    fn metadata_size<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<u64>, LocalStoreError>> {
        (**self).metadata_size(namespace, key)
    }

    fn pin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).pin_object(cid)
    }

    fn unpin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).unpin_object(cid)
    }

    fn is_pinned<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        (**self).is_pinned(cid)
    }

    fn pinned_cids<'a>(&'a self) -> BoxFuture<'a, Result<BTreeSet<Cid>, LocalStoreError>> {
        (**self).pinned_cids()
    }

    fn storage_usage<'a>(&'a self) -> BoxFuture<'a, Result<StorageUsage, LocalStoreError>> {
        (**self).storage_usage()
    }

    fn verified_generation(
        &self,
    ) -> BoxFuture<'_, Result<Option<VerifiedGeneration>, LocalStoreError>> {
        (**self).verified_generation()
    }

    fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).flush()
    }
}

impl<S: LocalStore + ?Sized> LocalStore for Arc<S> {
    fn get_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<Arc<[u8]>, LocalStoreError>> {
        (**self).get_object(cid)
    }

    fn contains_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        (**self).contains_object(cid)
    }

    fn is_object_durable<'a>(
        &'a self,
        cid: &'a Cid,
    ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        (**self).is_object_durable(cid)
    }

    fn put_object<'a>(
        &'a self,
        cid: &'a Cid,
        bytes: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).put_object(cid, bytes)
    }

    fn delete_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).delete_object(cid)
    }

    fn object_size<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<u64, LocalStoreError>> {
        (**self).object_size(cid)
    }

    fn list_object_cids<'a>(&'a self) -> BoxFuture<'a, Result<Vec<Cid>, LocalStoreError>> {
        (**self).list_object_cids()
    }

    fn get_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<Arc<[u8]>>, LocalStoreError>> {
        (**self).get_metadata(namespace, key)
    }

    fn put_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
        value: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).put_metadata(namespace, key, value)
    }

    fn delete_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).delete_metadata(namespace, key)
    }

    fn list_metadata_keys<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
    ) -> BoxFuture<'a, Result<Vec<Arc<[u8]>>, LocalStoreError>> {
        (**self).list_metadata_keys(namespace)
    }

    fn is_metadata_durable<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        (**self).is_metadata_durable(namespace, key)
    }

    fn metadata_size<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<u64>, LocalStoreError>> {
        (**self).metadata_size(namespace, key)
    }

    fn pin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).pin_object(cid)
    }

    fn unpin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).unpin_object(cid)
    }

    fn is_pinned<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        (**self).is_pinned(cid)
    }

    fn pinned_cids<'a>(&'a self) -> BoxFuture<'a, Result<BTreeSet<Cid>, LocalStoreError>> {
        (**self).pinned_cids()
    }

    fn storage_usage<'a>(&'a self) -> BoxFuture<'a, Result<StorageUsage, LocalStoreError>> {
        (**self).storage_usage()
    }

    fn verified_generation(
        &self,
    ) -> BoxFuture<'_, Result<Option<VerifiedGeneration>, LocalStoreError>> {
        (**self).verified_generation()
    }

    fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        (**self).flush()
    }
}
