//! Offline export and restore under the account lock. A newly sealed
//! database is not selectable until verified with the persisted new key.

mod pipe;
mod stream;
#[cfg(test)]
mod tests;

use std::fmt;
use std::sync::Arc;

use collective_storage::{
    CheckpointId, LocalStore, LocalStoreError, ProtectionError, StoreProtection, StoreRecord,
};
use rusqlite::TransactionBehavior;

use super::adapter::Provider;
use super::database::{Files, page_count, read, sql_error};
use super::index::{self, Page};
use super::{
    AccountLock, Custody, Database, Decision, FsLocalStore, Head, Index, Limits, LockedAccount,
    ObjectStore, STORE, capacity, corrupt, io_error, sync, sync_dir,
};
use crate::{PrivateDirectory, Result};
pub use pipe::BackupPipe;
pub use stream::{ArchiveLocation, VerifiedBackup};

/// The original generation and flush, bound to the complete logical
/// inventory. Only the opaque checkpoint selectors are for display.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct BackupSnapshot {
    pub checkpoint: CheckpointId,
    digest: [u8; 32],
}

impl fmt::Display for BackupSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let id = self.checkpoint.identity;
        write!(
            f,
            "{:032x}.{:032x}@{}",
            u128::from_be_bytes(id.store),
            u128::from_be_bytes(id.generation),
            self.checkpoint.revision
        )
    }
}

impl FsLocalStore {
    /// Export a clean, flushed store, never a live batch. Keep the caller's
    /// standalone ownership through both the file and directory barriers.
    pub fn backup(&self, location: ArchiveLocation, pipe: BackupPipe) -> Result<BackupSnapshot> {
        self.apply(|store| store.write(|session| session.export(location, pipe)))
    }

    /// Present only while this store is durably fenced against mutation.
    pub fn pending_restore(&self) -> Result<Option<BackupSnapshot>> {
        self.apply(|store| store.access(|s| Ok(s.flushed.pending_restore)))
    }

    /// Require an independently opened, current source. The archive alone
    /// cannot establish that a later save, conflict or floor was not lost.
    /// Even a different inventory at the same revision is a refusal.
    pub fn verify_restore_source(&self, source: &Self) -> Result<BackupSnapshot> {
        let pending = self.apply(|store| {
            store.access(|s| {
                let pending = s
                    .flushed
                    .pending_restore
                    .ok_or(ProtectionError::ReconciliationRequired)?;
                if s.snapshot(|_| Ok(()))?.digest != pending.digest {
                    return Err(corrupt());
                }
                Ok(pending)
            })
        })?;
        let known = source.apply(|store| store.write(|s| s.snapshot(|_| Ok(()))))?;
        if known != pending {
            return Err(ProtectionError::ReconciliationRequired.into());
        }
        Ok(pending)
    }

    /// The only transition out of a restored read-only generation. Both
    /// owners remain exclusive across the final application-level binding,
    /// history and rollback checks and this single durable decision.
    pub fn reconcile(
        &mut self,
        source: &mut Self,
        recheck: impl FnOnce(&dyn LocalStore) -> Result<()>,
    ) -> Result<()> {
        let pending = self.verify_restore_source(source)?;
        recheck(self)?;
        self.apply(|store| {
            store.access(|s| {
                if s.flushed.pending_restore != Some(pending) || s.dirty() {
                    return Err(ProtectionError::ReconciliationRequired.into());
                }
                s.live.revision = s.flushed.revision.checked_add(1).ok_or_else(corrupt)?;
                s.live.pending_restore = None;
                if let Err(error) = s.flush() {
                    s.discard_batch();
                    return Err(error);
                }
                s.check().map_err(|_| LocalStoreError::OutcomeUnknown)
            })
        })
    }
}

impl LockedAccount<'_> {
    /// Only after terminal confirmation of this location and both limits.
    /// Never replace a store, initialize on a failed open, or reuse a key.
    pub fn restore_confirmed(
        self,
        provider: &Provider,
        backup: VerifiedBackup,
        limits: Limits,
    ) -> Result<FsLocalStore> {
        restore(self.account, self.owner, provider, backup, limits)
    }
}

fn restore(
    account: &PrivateDirectory,
    owner: AccountLock,
    provider: &impl Custody,
    backup: VerifiedBackup,
    limits: Limits,
) -> Result<FsLocalStore> {
    owner.check()?;
    if !account.is_empty().map_err(io_error)? {
        return Err(ProtectionError::IncompleteCreation.into());
    }
    let snapshot = backup.snapshot();
    let charges = backup.inventory.charges;
    backup.recheck()?;
    limits.logical.check_total(1)?;
    limits
        .disk
        .check_total(limits.logical.budget_bytes().max(4 << 20))?;
    limits
        .logical
        .check_addition(charges.objects, charges.metadata)?;
    capacity::reserve(account, limits.disk, backup.inventory.pages, None)?;
    owner.check()?;
    let lease = provider.provision_restore()?;
    let id = lease.identity();
    if id.store == snapshot.checkpoint.identity.store {
        return Err(ProtectionError::LookupCollision.into());
    }
    owner.check()?;
    if !account.is_empty().map_err(io_error)? {
        return Err(ProtectionError::IncompleteCreation.into());
    }
    let dir = account.create_dir(STORE).map_err(io_error)?;
    sync_dir(&dir)?;
    sync(&owner.file)?;
    let (root, pages) = stage(&dir, &owner, lease.as_ref(), backup, limits)?;
    drop(lease);

    owner.check()?;
    let lease = provider.unlock(id)?;
    let db = Database::open(Files::existing(dir, super::database::DATA.into())?)?;
    if lease.identity() != id
        || page_count(&db.conn)? != pages
        || read(&db.conn, &[])?.as_ref() != Some(&root)
    {
        return Err(ProtectionError::CannotVerifyStore.into());
    }
    let index = Index::open(&db.conn, lease.as_ref(), &root, &owner)?;
    if index.pending_restore != Some(snapshot) || index.limits != limits || index.charges != charges
    {
        return Err(corrupt());
    }
    db.check()?;
    let decision = Decision::stable(limits.disk, index.revision, &root, pages);
    owner.check()?;
    Head::install(&db.files.dir, lease.as_ref(), &owner, None, decision)?;
    db.close()?;
    drop(lease);

    // Follow the durable header, including ordinary isolated WAL recovery,
    // without ever releasing the stable account lock.
    let mut store = ObjectStore::open_locked(account, owner, provider)
        .map_err(|_| LocalStoreError::OutcomeUnknown)?;
    store.access(|s| {
        if s.lease.identity() != id || s.root != root || s.flushed.pending_restore != Some(snapshot)
        {
            return Err(LocalStoreError::OutcomeUnknown);
        }
        Ok(())
    })?;
    Ok(FsLocalStore::new(store))
}

fn stage(
    dir: &PrivateDirectory,
    owner: &AccountLock,
    lease: &dyn StoreProtection,
    backup: VerifiedBackup,
    limits: Limits,
) -> Result<(Arc<[u8]>, u64)> {
    let mut index = Index::empty(limits);
    let (mut db, _) = Database::create(dir.clone(), super::database::DATA.into(), 3, |_| {
        index.seal(lease)
    })?;
    let reserved = backup.inventory.pages;
    index.revision = 1;
    index.pending_restore = Some(backup.snapshot());
    index.charges = backup.inventory.charges;
    let tx = db
        .conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(sql_error)?;
    backup.replay(&owner.cancel, |key, bytes, charge| {
        let token = index::token(lease, key)?;
        if index.pages.contains_key(&token) {
            return Err(ProtectionError::LookupCollision.into());
        }
        let record = StoreRecord {
            key: key.clone(),
            value: bytes.into(),
        };
        let (page, sealed) = Page::seal(lease, token, index.revision, record, charge)?;
        tx.execute(
            "INSERT INTO kv VALUES(?1,?2)",
            [&token.0[..], sealed.as_ref()],
        )
        .map_err(sql_error)?;
        index.pages.insert(token, page);
        Ok(())
    })?;
    cut!(AfterRows);
    let root = index.seal(lease)?;
    if tx
        .execute("UPDATE kv SET v=?1 WHERE k=x''", [root.as_ref()])
        .map_err(sql_error)?
        != 1
    {
        return Err(corrupt());
    }
    let pages = page_count(&tx)?;
    if pages > reserved {
        capacity::reserve(dir, limits.disk, pages, Some(super::database::DATA))?;
    }
    db.files.check()?;
    lease.recheck()?;
    owner.check()?;
    tx.commit().map_err(sql_error)?;
    db.barrier(pages)?;
    db.close()?;
    Ok((root, pages))
}
