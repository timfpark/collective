//! The gate serializes SQLite, the live batch, the access lease and GC.
//! A poll runs to completion without yielding or detaching a write.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use collective_object::Cid;
use collective_runtime::{BoxFuture, CancellationToken};
use collective_storage::{
    CheckpointId, LocalStore, LocalStoreError, MetadataNamespace, StorageUsage, StoreRecord,
    VerifiedGeneration,
};

use super::gc::Step;
use super::{
    AccountLock, Custody, GenerationProvider, Limits, ObjectStore, PendingRotation,
    RetentionSource, Rotation, STORE, io_error, lock, retirement,
};
#[cfg(target_os = "linux")]
pub(super) use crate::LinuxSecretService as Provider;
#[cfg(target_os = "macos")]
pub(super) use crate::MacKeychain as Provider;
use crate::signing::{DailyKey, Lookup, SigningProvider};
use crate::{PrivateDirectory, Result};

type Operation<'a, T> = BoxFuture<'a, Result<T>>;

/// Single-owner protected local storage. Use on a blocking I/O thread.
/// Share this instance, not independently opened SQLite connections.
/// Serialize multi-call batches at the host write gate. Drop never flushes.
///
/// A lost flush outcome fences this handle permanently. Reopen under a
/// fresh lease and inspect the selected checkpoint instead of retrying.
pub struct FsLocalStore {
    gate: Mutex<Result<ObjectStore>>,
    retentions: Option<Box<dyn RetentionSource>>,
}

struct AccountSigners<'a, P> {
    store: &'a FsLocalStore,
    provider: &'a P,
}

impl<P: Custody + SigningProvider> SigningProvider for AccountSigners<'_, P> {
    fn insert(&self, key: DailyKey) -> Result<()> {
        self.store
            .apply(|store| store.insert_signer(self.provider, key))
    }

    fn with_key<T>(&self, id: &Lookup, use_key: impl FnOnce(&DailyKey) -> Result<T>) -> Result<T> {
        self.store.checkpoint()?;
        let result = self.provider.with_key(id, use_key)?;
        self.store.checkpoint()?;
        Ok(result)
    }
}

/// Reserve the stable account directory *before* connecting to a key
/// provider. Opening or provisioning consumes this same lock without a gap.
pub struct LockedAccount<'a> {
    pub(super) account: &'a PrivateDirectory,
    pub(super) owner: AccountLock,
}

impl LockedAccount<'_> {
    /// Stop at the next safe boundary during setup, recovery or an inventory
    /// scan. Cancelling ends this owner's entire lease, not just one lookup.
    #[must_use]
    pub fn cancel_on(mut self, cancel: CancellationToken) -> Self {
        self.owner.cancel = cancel;
        self
    }

    /// A store directory is not proof of a successful initialization.
    /// Only an entirely empty account can be considered for first use.
    pub fn has_store(&self) -> Result<bool> {
        match self.account.open_dir(STORE) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                if self.account.is_empty().map_err(io_error)? {
                    Ok(false)
                } else {
                    Err(collective_storage::ProtectionError::IncompleteCreation.into())
                }
            }
            Err(e) => Err(io_error(e)),
        }
    }

    /// A committed retirement is not a missing or uninitialized store.
    pub fn retirement_pending(&self) -> Result<bool> {
        retirement::pending(self.account)
    }

    /// Only with renewed confirmation. Never begin a retirement here.
    pub fn finish_retirement_confirmed(self, provider: &Provider) -> Result<()> {
        retirement::finish(self.owner, provider)
    }

    /// Verify an existing store. A missing or incomplete store is an error.
    pub fn open(self, provider: &Provider) -> Result<FsLocalStore> {
        ObjectStore::open_locked(self.account, self.owner, provider).map(FsLocalStore::new)
    }

    /// Only for a confirmed new location. Recheck both sides under the lock.
    pub fn create_confirmed(self, provider: &Provider, limits: Limits) -> Result<FsLocalStore> {
        ObjectStore::create_locked(self.account, self.owner, provider, limits)
            .map(FsLocalStore::new)
    }
}

impl FsLocalStore {
    /// Borrow the account's custody for one operation. Inserting a daily
    /// key requires a clean batch and reopens the storage lease after the
    /// vault has been saved, without releasing the account lock.
    pub fn signing<'a>(&'a self, provider: &'a Provider) -> impl SigningProvider + 'a {
        AccountSigners {
            store: self,
            provider,
        }
    }

    /// Take the nonblocking account lock before inspecting either side of
    /// the store/key pair. Never release it between inspection and open.
    pub fn lock(account: &PrivateDirectory) -> Result<LockedAccount<'_>> {
        Ok(LockedAccount {
            account,
            owner: lock(account)?,
        })
    }

    /// Provision only after explicit confirmation at a known new location.
    pub fn create_confirmed(
        account: &PrivateDirectory,
        provider: &Provider,
        limits: Limits,
    ) -> Result<Self> {
        ObjectStore::create_confirmed(account, provider, limits).map(Self::new)
    }

    /// Lock, unlock and recover an existing account. Never creates a
    /// missing store or selects an alternate key or generation.
    pub fn open(account: &PrivateDirectory, provider: &Provider) -> Result<Self> {
        ObjectStore::open(account, provider).map(Self::new)
    }

    pub(crate) fn new(store: ObjectStore) -> Self {
        Self {
            gate: Mutex::new(Ok(store)),
            retentions: None,
        }
    }

    /// Bind the owner's interpretation of opaque retention metadata and
    /// active reservations before sharing this handle. Without a source,
    /// unclassified metadata blocks all object reclamation.
    #[must_use]
    pub fn with_retention_source(mut self, source: impl RetentionSource + 'static) -> Self {
        self.retentions = Some(Box::new(source));
        self
    }

    /// Identify the last verified, durable inventory, not a staged edit.
    pub fn checkpoint(&self) -> Result<CheckpointId> {
        self.apply(|store| {
            store.access(|s| {
                Ok(CheckpointId {
                    identity: s.lease.identity(),
                    revision: s.flushed.revision,
                })
            })
        })
    }

    /// Check a whole sequence of distinct object, pin and metadata puts
    /// against the clean inventory before staging any of them. Charge net
    /// logical growth and probe peak disk space independently. Keep the
    /// owner's write gate through staging and flush: this does not reserve
    /// external free space against other processes.
    pub fn preflight_puts(&self, puts: &[StoreRecord]) -> Result<()> {
        self.apply(|store| store.write(|session| session.preflight_puts(puts)))
    }

    /// Non-destructive. Reads and normal saves use only the selected image.
    pub fn pending_rotation(&self) -> Result<Option<PendingRotation>> {
        self.apply(|store| store.access(|s| Ok(s.head.layout.spare.map(|(state, _)| state))))
    }

    /// Hold the host write gate. Flush the current batch and change keys,
    /// or finish a prior change's cleanup without starting a second rotation.
    /// Use an interactive provider and obtain fresh consent for each call.
    pub fn rotate_confirmed(&self, provider: &Provider) -> Result<Rotation> {
        self.rotate(provider)
    }

    pub(crate) fn rotate(&self, provider: &impl GenerationProvider) -> Result<Rotation> {
        self.apply(|store| {
            provider.authorize_change()?;
            self.flush_locked(store)?;
            store.rotate(provider)
        })
    }

    /// Permanently remove this store and its generation keys only. Requires
    /// separate loss confirmation. Neither closing nor dropping retires it.
    pub fn retire_confirmed(self, provider: &Provider) -> Result<()> {
        self.retire(provider)
    }

    pub(crate) fn retire(self, provider: &impl GenerationProvider) -> Result<()> {
        self.apply(|store| {
            provider.authorize_change()?;
            let needs_flush = store.access(|s| {
                if s.flushed.pending_restore.is_none() {
                    Ok(true)
                } else if s.dirty() {
                    Err(LocalStoreError::Busy)
                } else {
                    Ok(false)
                }
            })?;
            if needs_flush {
                self.flush_locked(store)?;
            }
            retirement::begin(
                store.0.take().ok_or(LocalStoreError::OutcomeUnknown)?,
                provider,
            )
        })
    }

    /// Reclaim unreferenced objects in a clean generation. Flush releases
    /// first. Hold the host write gate through this call, including for
    /// changes to active reservations not owned by the database.
    pub fn collect_garbage(&self) -> Result<StorageUsage> {
        self.apply(|store| {
            store
                .write(|s| s.collect(self.retentions.as_deref()))?
                .into_result()
        })
    }

    pub(super) fn apply<T>(&self, op: impl FnOnce(&mut ObjectStore) -> Result<T>) -> Result<T> {
        let mut state = self
            .gate
            .lock()
            .map_err(|_| LocalStoreError::OutcomeUnknown)?;
        let store = state.as_mut().map_err(|error| error.clone())?;
        let result = op(store);
        if let Err(error) = &result
            && (*error == LocalStoreError::OutcomeUnknown || store.0.is_none())
        {
            *state = Err(error.clone());
        }
        result
    }

    fn run<'a, T>(
        &'a self,
        op: impl FnOnce(&mut ObjectStore) -> Result<T> + Send + 'a,
    ) -> Operation<'a, T> {
        Box::pin(async move { self.apply(op) })
    }

    fn durability<'a>(
        &'a self,
        op: impl FnOnce(&mut ObjectStore) -> Result<bool> + Send + 'a,
    ) -> Operation<'a, bool> {
        Box::pin(async move {
            // The contract reports damaged entries as non-durable. Keep
            // the diagnostic on the fenced handle for reads and writes.
            match self.apply(op) {
                Err(LocalStoreError::CorruptLocalData(_)) => Ok(false),
                result => result,
            }
        })
    }

    fn flush_locked(&self, store: &mut ObjectStore) -> Result<()> {
        store
            .write(|s| match s.check_deletions(self.retentions.as_deref()) {
                Ok(Step::Done(())) => Ok(Step::Done(())),
                Ok(Step::Refused(error)) => {
                    s.discard_batch();
                    Ok(Step::Refused(error))
                }
                Err(error) => {
                    s.discard_batch();
                    Err(error)
                }
            })?
            .into_result()?;
        store.flush()
    }
}

// A host cancellation can win a select before the first poll. Do not
// leave that request's writes available to an unrelated later flush.
struct Flush<'a>(Option<&'a FsLocalStore>);

impl Flush<'_> {
    fn run(mut self) -> Result<()> {
        let owner = self.0.take().expect("flush polled once");
        owner.apply(|store| owner.flush_locked(store))
    }
}

impl Drop for Flush<'_> {
    fn drop(&mut self) {
        if let Some(owner) = self.0 {
            let mut state = owner
                .gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *state = Err(LocalStoreError::OutcomeUnknown);
        }
    }
}

impl LocalStore for FsLocalStore {
    fn get_object<'a>(&'a self, cid: &'a Cid) -> Operation<'a, Arc<[u8]>> {
        self.run(move |s| s.get_object(cid))
    }

    fn contains_object<'a>(&'a self, cid: &'a Cid) -> Operation<'a, bool> {
        self.run(move |s| s.contains_object(cid))
    }

    fn is_object_durable<'a>(&'a self, cid: &'a Cid) -> Operation<'a, bool> {
        self.durability(move |s| s.is_object_durable(cid))
    }

    fn put_object<'a>(&'a self, cid: &'a Cid, bytes: Arc<[u8]>) -> Operation<'a, ()> {
        self.run(move |s| s.put_object(cid, bytes))
    }

    fn delete_object<'a>(&'a self, cid: &'a Cid) -> Operation<'a, ()> {
        self.run(move |store| {
            super::check_cid(cid)?;
            store
                .write(|s| s.check_delete(cid, self.retentions.as_deref()))?
                .into_result()?;
            store.delete_object(cid)
        })
    }

    fn object_size<'a>(&'a self, cid: &'a Cid) -> Operation<'a, u64> {
        self.run(move |s| s.object_size(cid))
    }

    fn list_object_cids<'a>(&'a self) -> Operation<'a, Vec<Cid>> {
        self.run(ObjectStore::list_object_cids)
    }

    fn get_metadata<'a>(
        &'a self,
        ns: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> Operation<'a, Option<Arc<[u8]>>> {
        self.run(move |s| s.get_metadata(ns, key))
    }

    fn is_metadata_durable<'a>(
        &'a self,
        ns: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> Operation<'a, bool> {
        self.durability(move |s| s.is_metadata_durable(ns, key))
    }

    fn metadata_size<'a>(
        &'a self,
        ns: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> Operation<'a, Option<u64>> {
        self.run(move |s| s.metadata_size(ns, key))
    }

    fn put_metadata<'a>(
        &'a self,
        ns: &'a MetadataNamespace,
        key: &'a [u8],
        value: Arc<[u8]>,
    ) -> Operation<'a, ()> {
        self.run(move |s| s.put_metadata(ns, key, value))
    }

    fn delete_metadata<'a>(
        &'a self,
        ns: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> Operation<'a, ()> {
        self.run(move |s| s.delete_metadata(ns, key))
    }

    fn list_metadata_keys<'a>(
        &'a self,
        ns: &'a MetadataNamespace,
    ) -> Operation<'a, Vec<Arc<[u8]>>> {
        self.run(move |s| s.list_metadata_keys(ns))
    }

    fn pin_object<'a>(&'a self, cid: &'a Cid) -> Operation<'a, ()> {
        self.run(move |s| s.pin_object(cid))
    }

    fn unpin_object<'a>(&'a self, cid: &'a Cid) -> Operation<'a, ()> {
        self.run(move |s| s.unpin_object(cid))
    }

    fn is_pinned<'a>(&'a self, cid: &'a Cid) -> Operation<'a, bool> {
        self.run(move |s| s.is_pinned(cid))
    }

    fn pinned_cids<'a>(&'a self) -> Operation<'a, BTreeSet<Cid>> {
        self.run(ObjectStore::pinned_cids)
    }

    fn storage_usage<'a>(&'a self) -> Operation<'a, StorageUsage> {
        self.run(ObjectStore::storage_usage)
    }

    fn verified_generation(&self) -> Operation<'_, Option<VerifiedGeneration>> {
        self.run(|store| {
            store.access(|s| {
                s.verify_rows()?;
                if s.dirty() {
                    return Err(LocalStoreError::Busy);
                }
                Ok(Some(s.generation.clone()))
            })
        })
    }

    fn flush(&self) -> Operation<'_, ()> {
        let pending = Flush(Some(self));
        Box::pin(async move { pending.run() })
    }
}
