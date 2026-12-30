//! The live directory shares unchanged pages with the flushed directory.
//! Only changed ciphertext is staged. An absent live page is a deletion;
//! reverting a change restores the original page without rewriting it.

use std::collections::BTreeSet;
use std::sync::Arc;

use collective_object::Cid;
use collective_storage::{
    LocalStoreError, LookupToken, RecordKey, StorageUsage, StoreRecord, len_to_u64,
};
use rusqlite::{ErrorCode, TransactionBehavior};

use super::capacity::{self, PendingPages};
use super::database::{page_count, read, sql_error};
use super::index::{self, Page, Value};
use super::{Session, corrupt};
use crate::Result;

struct Lookup {
    token: LookupToken,
    flushed: Option<Value>,
    live: Option<Value>,
}

impl Session {
    fn lookup(&self, key: &RecordKey) -> Result<Lookup> {
        let lease = self.lease.as_ref();
        let token = index::token(lease, key)?;
        // Even a staged delete cannot free the original token for a
        // different logical name or turn a damaged page into a miss.
        let row = read(&self.db.conn, &token.0)?;
        let flushed = self.flushed.value(lease, token, key, row)?;
        let live = if let Some(row) = self.staged.get(&token) {
            self.live.value(lease, token, key, Some(row.clone()))?
        } else if self.live.pages.contains_key(&token) {
            flushed.clone()
        } else {
            None
        };
        Ok(Lookup {
            token,
            flushed,
            live,
        })
    }

    pub(super) fn get(&self, key: &RecordKey) -> Result<Option<Value>> {
        Ok(self.lookup(key)?.live)
    }

    pub(super) fn size(&self, key: &RecordKey) -> Result<Option<u64>> {
        let found = self.lookup(key)?;
        Ok(self.live.pages.get(&found.token).map(|page| page.bytes))
    }

    pub(super) fn durable(&self, key: &RecordKey) -> Result<bool> {
        let found = self.lookup(key)?;
        Ok(found.live.is_some() && found.live == found.flushed)
    }

    pub(super) fn verify_rows(&self) -> Result<()> {
        self.flushed.verify_rows(&self.db.conn, self.lease.as_ref())
    }

    pub(super) fn pins(&mut self) -> Result<BTreeSet<Cid>> {
        self.verify_rows()?;
        Ok(self.live.pins())
    }

    fn dirty(&self) -> bool {
        !self.staged.is_empty() || self.live.pages.len() != self.flushed.pages.len()
    }

    pub(super) fn usage(&mut self) -> Result<StorageUsage> {
        let pins = self.pins()?;
        let mut usage = StorageUsage {
            budget_bytes: self.live.limits.logical.budget_bytes(),
            durable_object_bytes: self.flushed.charges.objects,
            durable_metadata_bytes: self.flushed.charges.metadata,
            live_object_bytes: self.live.charges.objects,
            live_metadata_bytes: self.live.charges.metadata,
            pinned_object_bytes: self.live.pinned_bytes(&pins)?,
            durable_pinned_object_bytes: self.flushed.pinned_bytes(&self.flushed.pins())?,
            pinned_count: len_to_u64(pins.len())?,
            has_unflushed_changes: self.dirty(),
            ..StorageUsage::default()
        };
        for token in self.staged.keys() {
            let page = self.live.pages.get(token).ok_or_else(corrupt)?;
            let bytes = if matches!(page.key, RecordKey::Object(_)) {
                &mut usage.volatile_object_bytes
            } else {
                &mut usage.volatile_metadata_bytes
            };
            *bytes = bytes.checked_add(page.bytes).ok_or_else(corrupt)?;
        }
        Ok(usage)
    }

    fn reserve(&self, pending: PendingPages, root_len: usize) -> Result<u64> {
        let pages = pending.projected(page_count(&self.db.conn)?, root_len)?;
        capacity::reserve(&self.db.files.dir, self.live.limits.disk, pages, false)?;
        Ok(pages)
    }

    pub(super) fn stage(&mut self, key: RecordKey, value: Option<Arc<[u8]>>) -> Result<()> {
        let new = value
            .as_ref()
            .map(|v| index::charge(&key, v))
            .transpose()?
            .unwrap_or(0);
        let Lookup {
            token,
            flushed,
            live,
        } = self.lookup(&key)?;
        if live.as_ref().map(|v| &v.0) == value.as_ref() {
            return Ok(());
        }
        let restore = flushed.as_ref().map(|v| &v.0) == value.as_ref();
        if matches!(key, RecordKey::Object(_))
            && value.is_some()
            && !restore
            && (live.is_some() || flushed.is_some())
        {
            return Err(corrupt());
        }
        let old = self.live.pages.get(&token).map_or(0, |page| page.bytes);
        let charges = self
            .live
            .charges
            .replace(self.live.limits.logical, &key, old, new)?;
        let count = self
            .live
            .pages
            .len()
            .checked_sub(usize::from(live.is_some()))
            .and_then(|n| n.checked_add(usize::from(value.is_some())))
            .ok_or_else(corrupt)?;
        let root_len = index::root_len(count)?;
        let revision = self.flushed.revision.checked_add(1).ok_or_else(corrupt)?;
        let (page, row) = if restore {
            (self.flushed.pages.get(&token).cloned(), None)
        } else if let Some(value) = value {
            let record = StoreRecord { key, value };
            let (page, row) = Page::seal(self.lease.as_ref(), token, revision, record, new)?;
            (Some(page), Some(row))
        } else {
            (None, None)
        };
        let reserved = self.reserved.replace(
            self.staged.get(&token).map(|v| v.len()),
            row.as_ref().map(|v| v.len()),
        )?;
        if !reserved.is_empty() || count != self.flushed.pages.len() {
            self.reserve(reserved, root_len)?;
        }

        if let Some(page) = page {
            self.live.pages.insert(token, page);
        } else {
            self.live.pages.remove(&token);
        }
        if let Some(row) = row {
            self.staged.insert(token, row);
        } else {
            self.staged.remove(&token);
        }
        self.live.charges = charges;
        self.live.revision = revision;
        self.reserved = reserved;
        Ok(())
    }

    pub(super) fn flush(&mut self) -> Result<()> {
        self.verify_rows()?;
        if !self.dirty() {
            return Ok(());
        }
        let next = self.live.seal(self.lease.as_ref())?;
        match self.commit(&next) {
            Ok(()) => {
                self.flushed = self.live.clone();
                self.root = next;
            }
            Err(error) if error.is_capacity_exceeded() => {
                // SQLITE_FULL may have rolled back the transaction itself.
                // Never let a later flush publish the abandoned batch.
                if !self.db.conn.is_autocommit() || self.check().is_err() {
                    return Err(LocalStoreError::OutcomeUnknown);
                }
                self.live = self.flushed.clone();
                self.staged.clear();
                self.reserved = PendingPages::default();
                return Err(error);
            }
            Err(error) => return Err(error),
        }
        self.staged.clear();
        self.reserved = PendingPages::default();
        Ok(())
    }

    fn commit(&mut self, next: &[u8]) -> Result<()> {
        let reserved = self.reserve(self.reserved, next.len())?;
        self.check_head()?;
        self.db.check()?;
        let tx = self
            .db
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error)?;
        for token in self.flushed.pages.keys() {
            if !self.live.pages.contains_key(token)
                && tx
                    .execute("DELETE FROM kv WHERE k=?1", [&token.0[..]])
                    .map_err(sql_error)?
                    != 1
            {
                return Err(corrupt());
            }
        }
        for (token, row) in &self.staged {
            let page = self.live.pages.get(token).ok_or_else(corrupt)?;
            page.verify(self.lease.as_ref(), *token, row.clone())?;
            let sql = if self.flushed.pages.contains_key(token) {
                "UPDATE kv SET v=?2 WHERE k=?1"
            } else {
                "INSERT INTO kv VALUES(?1,?2)"
            };
            if tx
                .execute(sql, [&token.0[..], row.as_ref()])
                .map_err(sql_error)?
                != 1
            {
                return Err(corrupt());
            }
        }
        if tx
            .execute(
                "UPDATE kv SET v=?1 WHERE k=x'' AND v=?2",
                [next, self.root.as_ref()],
            )
            .map_err(sql_error)?
            != 1
        {
            return Err(corrupt());
        }
        // No dirty pages can spill before COMMIT. Recheck the actual tree
        // if SQLite needed more structural pages than the staging estimate.
        let pages = page_count(&tx)?;
        if pages > reserved {
            capacity::reserve(&self.db.files.dir, self.live.limits.disk, pages, false)?;
        }
        self.lease.recheck()?;
        self.db.files.check(&tx)?;
        tx.commit()
            .map_err(|error| match error.sqlite_error_code() {
                Some(ErrorCode::DiskFull) => sql_error(error),
                _ => LocalStoreError::OutcomeUnknown,
            })
    }
}
