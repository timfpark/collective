//! Matched, disposable disk layouts. Only the placement of sealed rows and
//! their physical barriers differ. Stage references into the reviewed trace;
//! stream a single row at a time through protection and the transaction.

mod database;
mod directory;
mod image;
mod probe;
mod protection;
pub(crate) mod safety;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};

use collective_storage::LookupToken;

use super::{Records, TrialEngine};
use crate::report::safety::Event;
use crate::schedule::Candidate;
use crate::telemetry::disk::Meter;
use crate::telemetry::{EngineCounters, Failure, Result};
use crate::workload::{Buffer, Entry, Key, digest};
use database::{Backend, Batch};
use directory::{Directory, filename};
use protection::Index;
pub use protection::Protection;

struct Session {
    db: Backend,
    dir: Directory,
}

pub struct Disk {
    path: PathBuf,
    candidate: Candidate,
    protection: Protection,
    session: Option<Session>,
    revision: u64,
    index: Index,
    durable: Records,
    live: Records,
    staged: BTreeMap<Key, Option<Buffer>>,
    // Preserve child-before-parent insertion order at the physical engine.
    order: Vec<Key>,
    meter: Meter,
}

impl Disk {
    pub fn create(path: &Path, candidate: Candidate, protection: Protection) -> Result<Self> {
        let mut engine = Self::cold(path, candidate, protection, 0);
        let dir = Directory::open(path, true)?;
        let db = Backend::open(candidate, &dir, true, &engine.meter.syncs)?;
        engine.session = Some(Session { db, dir });
        engine.publish(0)?;
        Ok(engine)
    }

    /// No path probes or engine opens until the worker's timed begin_phase.
    /// The preparing owner supplies the selected revision, not the database.
    pub fn cold(path: &Path, candidate: Candidate, protection: Protection, revision: u64) -> Self {
        Self {
            path: path.into(),
            candidate,
            protection,
            revision,
            session: None,
            index: Index::new(),
            durable: Records::default(),
            live: Records::default(),
            staged: BTreeMap::new(),
            order: Vec::new(),
            meter: Meter::default(),
        }
    }

    fn files(&self) -> bool {
        self.candidate == Candidate::Files
    }

    fn session(&self) -> Result<&Session> {
        self.session.as_ref().ok_or(Failure::Durability)
    }

    fn close(&mut self) -> Result<Directory> {
        self.checkpoint()?;
        let Session { db, dir } = self.session.take().ok_or(Failure::Durability)?;
        db.close(&self.meter.syncs)?;
        dir.sync(&self.meter.syncs)?;
        self.meter.sample(dir.blocks()?)?;
        Ok(dir)
    }

    fn load(&mut self, mut dir: Directory) -> Result<()> {
        let db = Backend::open(self.candidate, &dir, false, &self.meter.syncs)?;
        self.authenticate(&db)?;
        self.check_inventory(&db, &mut dir)?;
        self.meter.sample(dir.blocks()?)?;
        self.session = Some(Session { db, dir });
        Ok(())
    }

    fn authenticate(&mut self, db: &Backend) -> Result<()> {
        (self.index, self.durable) = self.protection.load(db, self.revision)?;
        self.live.clone_from(&self.durable);
        self.staged.clear();
        self.order.clear();
        Ok(())
    }

    fn check_inventory(&self, db: &Backend, dir: &mut Directory) -> Result<()> {
        let controls = self.protection.selectors()?;
        let mut expected = BTreeSet::from([vec![], controls[0].0.to_vec(), controls[1].0.to_vec()]);
        let mut files = BTreeSet::new();
        for page in self.index.values() {
            let unique = if self.files() {
                files.insert(filename(page.token))
            } else {
                expected.insert(page.token.0.to_vec())
            };
            if !unique {
                return Err(Failure::IncorrectInventory);
            }
        }
        if db.keys()? != expected {
            return Err(Failure::IncorrectInventory);
        }
        dir.inventory(files)
    }

    fn apply(
        &mut self,
        revision: u64,
        dir: &mut Directory,
        mut batch: Option<&mut Batch<'_>>,
        retired: &mut Vec<LookupToken>,
    ) -> Result<()> {
        let mut occupied = BTreeSet::from(self.protection.selectors()?);
        occupied.extend(self.index.values().map(|p| p.token));
        for key in &self.order {
            crate::trial::check_interrupt()?;
            match &self.staged[key] {
                Some(raw) => {
                    let (page, row) = self.protection.page(revision, key, raw)?;
                    if !occupied.insert(page.token) {
                        return Err(Failure::Protection);
                    }
                    if let Some(tx) = &mut batch {
                        tx.put(&page.token.0, &row, false)?;
                    } else {
                        dir.stage(page.token, &row, &self.meter.syncs)?;
                    }
                    self.index.insert(*key, page);
                }
                None => dir.probe.around(Event::Delete, || {
                    let page = self.index.remove(key).ok_or(Failure::IncorrectInventory)?;
                    if let Some(tx) = &mut batch {
                        tx.remove(&page.token.0)?;
                    } else {
                        retired.push(page.token);
                    }
                    Ok::<_, Failure>(())
                })?,
            }
        }
        Ok(())
    }

    fn publish(&mut self, revision: u64) -> Result<()> {
        // Taking the session also prevents a failed batch from being flushed
        // by a later operation. The supervisor discards the entire trial arm.
        let mut session = self.session.take().ok_or(Failure::Durability)?;
        let Session { db, dir } = &mut session;
        dir.check()?;
        let mut retired = Vec::new();
        let syncs = self.meter.syncs.clone();
        if self.files() {
            self.apply(revision, dir, None, &mut retired)?;
            dir.sync(&syncs)?;
            self.meter.sample(dir.blocks()?)?;
        }
        let probe = dir.probe.clone();
        db.write(&syncs, &probe, |tx| {
            if !self.files() {
                self.apply(revision, dir, Some(tx), &mut retired)?;
            }
            self.protection
                .publish(tx, revision, &self.index, &self.live)?;
            self.meter.sample(dir.blocks()?)
        })?;
        dir.sync(&syncs)?;
        self.meter.sample(dir.blocks()?)?;
        dir.published()?;
        if !retired.is_empty() {
            // Destroy files only after their references are durably gone.
            for token in retired {
                crate::trial::check_interrupt()?;
                dir.remove(token)?;
            }
            dir.sync(&syncs)?;
            self.meter.sample(dir.blocks()?)?;
        }
        probe.around(Event::Reply, || {
            self.revision = revision;
            self.durable.clone_from(&self.live);
            self.staged.clear();
            self.order.clear();
            self.session = Some(session);
            Ok(())
        })
    }

    fn contains(&self, key: &Key) -> bool {
        match self.staged.get(key) {
            Some(value) => value.is_some(),
            None => self.index.contains_key(key),
        }
    }

    fn stage(&mut self, key: Key, value: Option<Buffer>) {
        if self.staged.remove(&key).is_some() {
            // Cancelling a pending put or deletion restores the prior view.
            self.order.retain(|k| *k != key);
        } else {
            self.order.push(key);
            self.staged.insert(key, value);
        }
    }
}

impl TrialEngine for Disk {
    fn begin_phase(&mut self) -> Result<()> {
        self.meter.begin()?;
        if let Some(session) = &self.session {
            self.meter.sample(session.dir.blocks()?)?;
        } else {
            self.load(Directory::open(&self.path, false)?)?;
        }
        self.live.reserve(0, &mut self.meter.logical)
    }

    fn finish_phase(&mut self) -> Result<()> {
        self.close()?;
        Ok(())
    }

    fn counters(&self) -> Result<EngineCounters> {
        self.meter.counters()
    }

    fn put(&mut self, key: Key, bytes: Buffer) -> Result<()> {
        self.session()?;
        if digest(&bytes) != key {
            return Err(Failure::IncorrectBytes);
        }
        if self.contains(&key) {
            return if self.get(&key)?.as_ref() == Some(&bytes) {
                Ok(())
            } else {
                Err(Failure::IncorrectBytes)
            };
        }
        self.live
            .reserve(bytes.len() as u64, &mut self.meter.logical)?;
        self.live.object_bytes += bytes.len() as u64;
        self.stage(key, Some(bytes));
        Ok(())
    }

    fn get(&mut self, key: &Key) -> Result<Option<Buffer>> {
        let session = self.session()?;
        if let Some(change) = self.staged.get(key) {
            return Ok(change.clone());
        }
        let token = self.protection.lookup(key)?;
        let row = if self.files() {
            session.dir.read(token)?
        } else {
            session.db.get(&token.0)?
        };
        match (self.index.get(key), row) {
            (Some(page), Some(row)) if page.token == token => {
                self.protection.read_page(key, page, row).map(Some)
            }
            (None, None) => Ok(None),
            _ => Err(Failure::IncorrectInventory),
        }
    }

    fn keys(&mut self) -> Result<Vec<Key>> {
        let mut session = self.session.take().ok_or(Failure::Durability)?;
        let (index, records) = self.protection.load(&session.db, self.revision)?;
        if index != self.index || records != self.durable {
            return Err(Failure::IncorrectInventory);
        }
        self.check_inventory(&session.db, &mut session.dir)?;
        self.session = Some(session);
        let mut keys: BTreeSet<_> = self.index.keys().copied().collect();
        for (&key, value) in &self.staged {
            if value.is_some() {
                keys.insert(key);
            } else {
                keys.remove(&key);
            }
        }
        Ok(keys.into_iter().collect())
    }

    fn catalog(&mut self, label: u32) -> Result<Option<Entry>> {
        Ok(self.records()?.catalog.get(&label).copied())
    }

    fn records(&mut self) -> Result<Records> {
        let records = self
            .protection
            .read_catalog(&self.session()?.db, self.revision)?;
        if records != self.durable {
            return Err(Failure::IncorrectMetadata);
        }
        Ok(self.live.clone())
    }

    fn save(&mut self, label: u32, entry: Entry, commit: Key) -> Result<()> {
        self.session()?;
        self.live.save(
            label,
            entry,
            commit,
            self.contains(&commit),
            &mut self.meter.logical,
        )
    }

    fn release(&mut self, labels: RangeInclusive<u32>) -> Result<()> {
        self.session()?;
        self.live.release(labels)
    }

    fn delete(&mut self, key: &Key) -> Result<()> {
        self.session()?;
        if self.durable.pins.contains(key) || self.live.pins.contains(key) {
            return Err(Failure::PinEviction);
        }
        let raw = self.get(key)?.ok_or(Failure::IncorrectInventory)?;
        self.live.object_bytes = self
            .live
            .object_bytes
            .checked_sub(raw.len() as u64)
            .ok_or(Failure::IncorrectCharge)?;
        self.stage(*key, None);
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        self.publish(
            self.revision
                .checked_add(1)
                .ok_or(Failure::AccountingOverflow)?,
        )
    }

    fn checkpoint(&mut self) -> Result<()> {
        let session = self.session.as_ref().ok_or(Failure::Durability)?;
        self.meter.sample(session.dir.blocks()?)?;
        session.dir.probe.around(Event::Checkpoint, || {
            session.db.checkpoint(&self.meter.syncs)
        })?;
        self.meter.sample(session.dir.blocks()?)
    }

    fn compact(&mut self) -> Result<()> {
        let session = self.session.as_mut().ok_or(Failure::Durability)?;
        let probe = &session.dir.probe;
        probe.around(Event::Compact, || {
            session.db.compact(&self.meter.syncs, probe)
        })?;
        self.meter.sample(session.dir.blocks()?)
    }

    fn reopen(&mut self) -> Result<()> {
        let dir = self.close()?;
        self.load(dir)
    }
}
