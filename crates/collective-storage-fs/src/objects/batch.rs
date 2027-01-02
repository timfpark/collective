//! The live directory shares unchanged pages with the flushed directory.
//! Only changed ciphertext is staged. An absent live page is a deletion;
//! reverting a change restores the original page without rewriting it.

use std::collections::BTreeSet;
use std::sync::Arc;

use collective_object::Cid;
use collective_storage::{
    LocalStoreError, LookupToken, RecordKey, StorageUsage, StoreRecord, VerifiedGeneration,
    len_to_u64,
};
use rusqlite::{Connection, TransactionBehavior};

use super::capacity::{self, PendingPages};
use super::database::{page_count, read, sql_error};
use super::index::{self, Page, Value};
use super::{Head, Session, corrupt};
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

    pub(super) fn versions(&self, key: &RecordKey) -> Result<(Option<Value>, Option<Value>)> {
        let found = self.lookup(key)?;
        Ok((found.flushed, found.live))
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
        self.flushed
            .verify_rows(&self.db.conn, self.lease.as_ref(), &self.owner)
    }

    pub(super) fn pins(&mut self) -> Result<BTreeSet<Cid>> {
        self.verify_rows()?;
        Ok(self.live.pins())
    }

    pub(super) fn dirty(&self) -> bool {
        !self.staged.is_empty()
            || self.live.pages.len() != self.flushed.pages.len()
            || self.live.pending_restore != self.flushed.pending_restore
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
        capacity::reserve(
            &self.db.files.dir,
            self.live.limits.disk,
            pages,
            Some(&self.db.files.name),
        )?;
        Ok(pages)
    }

    pub(super) fn preflight_puts(&self, puts: &[StoreRecord]) -> Result<()> {
        if self.dirty() {
            return Err(LocalStoreError::Busy);
        }
        let mut charges = self.live.charges;
        let mut count = self.live.pages.len();
        let mut pending = PendingPages::default();
        let mut seen = BTreeSet::new();
        for record in puts {
            self.owner.check()?;
            let key = &record.key;
            match key {
                RecordKey::Object(cid) => super::verify_object(cid, &record.value)?,
                RecordKey::Pin(cid) => super::check_cid(cid)?,
                RecordKey::Metadata(..) => {}
                RecordKey::Control(_) => return Err(corrupt()),
            }
            let new = index::charge(key, &record.value)?;
            let found = self.lookup(key)?;
            if !seen.insert(found.token) {
                return Err(collective_storage::ProtectionError::LookupCollision.into());
            }
            if let Some(value) = found.live {
                if value.0 == record.value {
                    continue;
                }
                if matches!(key, RecordKey::Object(_)) {
                    return Err(corrupt());
                }
            } else {
                count = count.checked_add(1).ok_or_else(corrupt)?;
            }
            let old = self
                .live
                .pages
                .get(&found.token)
                .map_or(0, |page| page.bytes);
            charges = charges.replace(self.live.limits.logical, key, old, new)?;
            // A replacement needs a new sealed row alongside its predecessor.
            pending = pending.replace(None, Some(crate::record::sealed_len(record)?))?;
        }
        if !pending.is_empty() {
            self.reserve(pending, index::root_len(count)?)?;
        }
        Ok(())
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

    pub(super) fn discard_batch(&mut self) {
        self.live = self.flushed.clone();
        self.staged.clear();
        self.reserved = PendingPages::default();
    }

    /// A clean sweep only drops pages. Reserve the whole transaction once,
    /// without probing the filesystem once per unreachable object.
    pub(super) fn stage_sweep(&mut self, cids: Vec<Cid>) -> Result<()> {
        let count = self
            .live
            .pages
            .len()
            .checked_sub(cids.len())
            .ok_or_else(corrupt)?;
        self.reserve(self.reserved, index::root_len(count)?)?;
        self.live.revision = self.flushed.revision.checked_add(1).ok_or_else(corrupt)?;
        for cid in cids {
            let key = RecordKey::Object(cid);
            let token = index::token(self.lease.as_ref(), &key)?;
            let page = self.live.pages.remove(&token).ok_or_else(corrupt)?;
            if page.key != key {
                return Err(corrupt());
            }
            self.live.charges =
                self.live
                    .charges
                    .replace(self.live.limits.logical, &key, page.bytes, 0)?;
        }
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
                self.generation = VerifiedGeneration::fresh();
                self.root = next;
            }
            Err(_) if !self.db.conn.is_autocommit() => return Err(LocalStoreError::OutcomeUnknown),
            Err(error) if error.is_capacity_exceeded() || error == LocalStoreError::Busy => {
                // SQLITE_FULL may have rolled back the transaction itself.
                // Never let a later flush publish the abandoned batch.
                if self.check().is_err() {
                    return Err(LocalStoreError::OutcomeUnknown);
                }
                self.discard_batch();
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
        self.head.check(&self.db.files.dir)?;
        self.db.check()?;
        let tx = self
            .db
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error)?;
        cut!(BeforeWrite);
        let mut deleted = false;
        for token in self.flushed.pages.keys() {
            if self.live.pages.contains_key(token) {
                continue;
            }
            if tx
                .execute("DELETE FROM kv WHERE k=?1", [&token.0[..]])
                .map_err(sql_error)?
                != 1
            {
                return Err(corrupt());
            }
            deleted = true;
        }
        for (token, row) in &self.staged {
            let page = self.live.pages.get(token).ok_or_else(corrupt)?;
            page.verify(self.lease.as_ref(), *token, row.clone())?;
            #[cfg(feature = "parity-harness")]
            super::cuts::sealed(row);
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
        cut!(AfterRows);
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
        if deleted {
            reclaim(&tx)?;
        }
        cut!(AfterWrite);
        // No dirty pages can spill before COMMIT. Recheck the actual tree
        // if SQLite needed more structural pages than the staging estimate.
        let pages = page_count(&tx)?;
        if pages > reserved {
            capacity::reserve(
                &self.db.files.dir,
                self.live.limits.disk,
                pages,
                Some(&self.db.files.name),
            )?;
        }
        self.lease.recheck()?;
        self.db.files.check()?;
        self.owner.check()?;
        let pending = self
            .head
            .decision
            .propose(self.live.revision, next, pages)?;
        // From the first attempted switch through the last directory sync,
        // even a lost reply must fence this owner. Never retry COMMIT.
        let commit = || -> Result<()> {
            self.head = Head::install(
                &self.db.files.dir,
                self.lease.as_ref(),
                &self.owner,
                Some(&self.head),
                pending,
            )?;
            self.db.files.check()?;
            self.lease.recheck()?;
            cut!(BeforeCommit);
            tx.commit().map_err(sql_error)?;
            cut!(AfterCommit);
            Ok(())
        };
        commit().map_err(|_| LocalStoreError::OutcomeUnknown)?;
        self.finish(pages)
            .map_err(|_| LocalStoreError::OutcomeUnknown)
    }

    fn finish(&mut self, pages: u64) -> Result<()> {
        self.db.barrier(pages)?;
        let root = read(&self.db.conn, &[])?.ok_or_else(corrupt)?;
        let selected =
            self.head
                .decision
                .select(self.live.revision, &root, page_count(&self.db.conn)?)?;
        self.live.check_count(&self.db.conn)?;
        self.live
            .verify_rows(&self.db.conn, self.lease.as_ref(), &self.owner)?;
        cut!(BeforeStableMarker);
        self.head = Head::install(
            &self.db.files.dir,
            self.lease.as_ref(),
            &self.owner,
            Some(&self.head),
            selected,
        )?;
        self.live
            .limits
            .disk
            .check_total(capacity::allocated(&self.db.files.dir)?)?;
        cut!(AfterStableMarker);
        Ok(())
    }
}

// Drain every yielded page inside the same rollback boundary as the DELETEs.
fn reclaim(tx: &Connection) -> Result<()> {
    let mut statement = tx.prepare("PRAGMA incremental_vacuum").map_err(sql_error)?;
    let mut rows = statement.query([]).map_err(sql_error)?;
    while rows.next().map_err(sql_error)?.is_some() {
        cut!(VacuumPage);
    }
    let remaining: u32 = tx
        .pragma_query_value(None, "freelist_count", |row| row.get(0))
        .map_err(sql_error)?;
    if remaining != 0 {
        return Err(LocalStoreError::Io(
            "incomplete account space reclamation".into(),
        ));
    }
    Ok(())
}
