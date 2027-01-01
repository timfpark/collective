//! Rotation never overwrites the selected image. An authenticated intent
//! accounts for the new item even if creation succeeds but its reply is lost.
//! On either side of the switch the only retry is to clean up the spare.

use std::collections::btree_map::Entry;
use std::sync::Arc;

use collective_storage::{
    LocalStoreError, ProtectionError, StoreIdentity, StoreProtection, StoreRecord,
};
use rusqlite::Connection;

use super::database::{Database, Files, page_count, read, sql_error};
use super::decision::{Decision, Generation, Head, Layout};
use super::index::{self, Index, Page};
use super::{
    AccountLock, GenerationProvider, ObjectStore, Session, capacity, corrupt, optional, recovery,
    remove, sync_dir,
};
use crate::{PrivateDirectory, Result, SodiumProtection};

/// A verified, usable store with one unselected generation to retire.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PendingRotation {
    /// The switch did not commit. Cleanup leaves the original key in use.
    OriginalSelected,
    /// The switch committed. Cleanup leaves the replacement key in use.
    ReplacementSelected,
}

/// A consent covers either one new rotation or one cleanup, never both.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rotation {
    Rotated,
    Cleaned(PendingRotation),
}

impl Generation {
    pub(super) fn files(self) -> [String; 3] {
        let name = self.name();
        [format!("{name}-journal"), format!("{name}-wal"), name]
    }

    fn check_exclusive(self, dir: &PrivateDirectory) -> Result<()> {
        // Our EXCLUSIVE connections never create a shared WAL index.
        if optional(dir, &format!("{}-shm", self.name()))?.is_some() {
            return Err(LocalStoreError::OutcomeUnknown);
        }
        Ok(())
    }

    fn require_absent(self, dir: &PrivateDirectory) -> Result<()> {
        self.check_exclusive(dir)?;
        for name in self.files() {
            if optional(dir, &name)?.is_some() {
                return Err(LocalStoreError::OutcomeUnknown);
            }
        }
        Ok(())
    }

    pub(super) fn remove_files(
        self,
        dir: &PrivateDirectory,
        owner: &AccountLock,
        lease: &dyn StoreProtection,
        head: &Head,
    ) -> Result<()> {
        self.check_exclusive(dir)?;
        for name in self.files() {
            owner.check()?;
            lease.recheck()?;
            head.check(dir)?;
            if let Some(file) = optional(dir, &name)? {
                remove(dir, &name, &file)?;
            }
        }
        // A previous unlink may not have reached its directory barrier.
        sync_dir(dir)?;
        self.require_absent(dir)
    }
}

pub(super) fn remove_key(provider: &impl GenerationProvider, id: StoreIdentity) -> Result<()> {
    #[cfg(test)]
    cut!(BeforeKeyDeletion);
    provider.retire(id)?;
    #[cfg(test)]
    cut!(AfterKeyDeletion);
    provider.require_absent(id)
}

impl Head {
    /// A vault save-close-reopen invalidates leases, including the one for
    /// the *unchanged* item. Never continue with cached authorization.
    pub(super) fn unlock_again(
        &self,
        dir: &PrivateDirectory,
        provider: &impl GenerationProvider,
    ) -> Result<Box<dyn StoreProtection>> {
        self.check(dir)?;
        let (_, lease) = Self::open(dir, provider)?;
        self.check(dir)?;
        Ok(lease)
    }
}

impl ObjectStore {
    pub(super) fn rotate(&mut self, provider: &impl GenerationProvider) -> Result<Rotation> {
        let reservation = self.access(|s| {
            if s.dirty() {
                return Err(LocalStoreError::Busy);
            }
            if s.head.layout.spare.is_some() {
                Ok(None)
            } else {
                capacity::reserve_rotation(s).map(Some)
            }
        })?;
        // From the first attempted header change any error fences the
        // handle. Only a fresh, verified open can determine the outcome.
        let session = self.0.take().ok_or(ProtectionError::Locked)?;
        let dir = session.db.files.dir.clone();
        let (owner, head) = match reservation {
            Some(pages) => session.switch(provider, pages)?,
            None => {
                session.db.close()?;
                drop(session.lease);
                (session.owner, session.head)
            }
        };

        owner.check()?;
        let lease = head.unlock_again(&dir, provider)?;
        let (db, head, root, index) = recovery::recover(dir.clone(), head, lease.as_ref(), &owner)?;
        let (pending, obsolete) = head.layout.spare.ok_or_else(corrupt)?;
        obsolete.remove_files(&dir, &owner, lease.as_ref(), &head)?;
        owner.check()?;
        lease.recheck()?;
        head.check(&dir)?;
        drop(lease);
        remove_key(provider, obsolete.id)?;
        owner.check()?;
        let lease = head.unlock_again(&dir, provider)?;
        obsolete.require_absent(&dir)?;
        let layout = Layout {
            spare: None,
            ..head.layout
        };
        let head = head.transition(&dir, lease.as_ref(), &owner, head.decision, layout)?;
        *self = Self::start(owner, db, head, lease, root, index)?;
        Ok(if reservation.is_some() {
            Rotation::Rotated
        } else {
            Rotation::Cleaned(pending)
        })
    }
}

impl Session {
    fn switch(
        mut self,
        provider: &impl GenerationProvider,
        reserved: u64,
    ) -> Result<(AccountLock, Head)> {
        let dir = &self.db.files.dir;
        let old = self.head.layout.active;
        let next = Generation {
            id: SodiumProtection::fresh_identity(Some(old.id))?,
            legacy: false,
        };
        drop(self.head.unlock_again(dir, provider)?);
        next.require_absent(dir)?;
        provider.require_absent(next.id)?;
        self.check()?;
        self.head = self.head.transition(
            dir,
            self.lease.as_ref(),
            &self.owner,
            self.head.decision,
            Layout {
                active: old,
                spare: Some((PendingRotation::OriginalSelected, next)),
            },
        )?;
        drop(self.lease);
        self.owner.check()?;
        #[cfg(test)]
        cut!(BeforeKeyCreation);
        let fresh = provider.create_item(next.id)?;
        #[cfg(test)]
        cut!(AfterKeyCreation);
        if fresh.identity() != next.id {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        self.owner.check()?;
        self.lease = self.head.unlock_again(dir, provider)?;
        self.check()?;
        let (replacement, root) = Database::create(dir.clone(), next.name(), reserved, |conn| {
            self.reseal(conn, fresh.as_ref())
        })?;
        let pages = page_count(&replacement.conn)?;
        replacement.barrier(pages)?;
        replacement.close()?;
        drop(fresh);

        self.owner.check()?;
        let persisted = provider.unlock(next.id)?;
        let replacement = Database::open(Files::existing(dir.clone(), next.name())?)?;
        if persisted.identity() != next.id
            || read(&replacement.conn, &[])?.as_ref() != Some(&root)
            || page_count(&replacement.conn)? != pages
            || replacement.files.lengths()? != (pages * capacity::PAGE_SIZE, 0)
        {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        let verified = Index::open(&replacement.conn, persisted.as_ref(), &root, &self.owner)?;
        if verified.revision != self.flushed.revision
            || verified.charges != self.flushed.charges
            || verified.pages.len() != self.flushed.pages.len()
        {
            return Err(corrupt());
        }
        replacement.check()?;
        replacement.close()?;
        let decision = Decision::stable(verified.limits.disk, verified.revision, &root, pages);
        verified
            .limits
            .disk
            .check_total(capacity::allocated(dir)?)?;
        self.check()?;
        #[cfg(test)]
        cut!(BeforeGenerationSwitch);
        let head = self.head.transition(
            dir,
            persisted.as_ref(),
            &self.owner,
            decision,
            Layout {
                active: next,
                spare: Some((PendingRotation::ReplacementSelected, old)),
            },
        )?;
        #[cfg(test)]
        cut!(AfterGenerationSwitch);
        self.db.close()?;
        Ok((self.owner, head))
    }

    fn reseal(&self, conn: &Connection, fresh: &dyn StoreProtection) -> Result<Arc<[u8]>> {
        let mut index = Index::empty(self.flushed.limits);
        index.revision = self.flushed.revision;
        index.pending_restore = self.flushed.pending_restore;
        index.charges = self.flushed.charges;
        for (&old, page) in &self.flushed.pages {
            self.owner.check()?;
            let sealed = read(&self.db.conn, &old.0)?;
            let value = self
                .flushed
                .value(self.lease.as_ref(), old, &page.key, sealed)?
                .ok_or_else(corrupt)?;
            let token = index::token(fresh, &page.key)?;
            let Entry::Vacant(slot) = index.pages.entry(token) else {
                return Err(ProtectionError::LookupCollision.into());
            };
            let record = StoreRecord {
                key: page.key.clone(),
                value: value.0.clone(),
            };
            let (page, row) = Page::seal(fresh, token, index.revision, record, page.bytes)?;
            drop(value);
            #[cfg(feature = "parity-harness")]
            super::cuts::sealed(&row);
            conn.execute("INSERT INTO kv VALUES(?1,?2)", [&token.0[..], row.as_ref()])
                .map_err(sql_error)?;
            slot.insert(page);
        }
        index.seal(fresh)
    }
}
