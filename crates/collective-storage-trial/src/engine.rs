//! Trial-only synchronous boundary: one writer, one request at a time.
//! Flush publishes all staged bytes and records together; reopen must read
//! only that generation. No draft codec or production account is involved.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;

use crate::telemetry::{EngineCounters, Failure, LIMITS, Result};
use crate::workload::{Buffer, Entry, Key, digest};

#[cfg(test)]
mod tests;

// Logical charges include namespace and key bytes, not engine framing.
pub const CATALOG_CHARGE: u64 = (b"catalog".len() + size_of::<u32>() + size_of::<Entry>()) as u64;
pub const PIN_CHARGE: u64 = size_of::<Key>() as u64;
pub const TIP_CHARGE: u64 =
    (b"collection.local_commits".len() + b"trial".len() + size_of::<Key>()) as u64;

#[derive(Clone, Default)]
pub struct Records {
    pub catalog: BTreeMap<u32, Entry>,
    pub pins: BTreeSet<Key>,
    pub tip: Option<Key>,
    pub object_bytes: u64,
    pub metadata_bytes: u64,
}

pub trait TrialEngine {
    /// Reset per-phase counters, counting the existing allocation toward peaks.
    fn begin_phase(&mut self) -> Result<()>;
    fn counters(&self) -> Result<EngineCounters>;
    fn put(&mut self, key: Key, bytes: Buffer) -> Result<()>;
    fn get(&mut self, key: &Key) -> Result<Option<Buffer>>;
    /// Canonical digest order, never the underlying engine's token order.
    fn keys(&mut self) -> Result<Vec<Key>>;
    fn catalog(&mut self, label: u32) -> Result<Option<Entry>>;
    fn records(&mut self) -> Result<Records>;
    /// Stage the catalog entry, pin and replacement tip in the open batch.
    fn save(&mut self, label: u32, entry: Entry, commit: Key) -> Result<()>;
    fn release(&mut self, labels: RangeInclusive<u32>) -> Result<()>;
    fn delete(&mut self, key: &Key) -> Result<()>;
    fn flush(&mut self) -> Result<()>;
    fn checkpoint(&mut self) -> Result<()>;
    fn compact(&mut self) -> Result<()>;
    /// Close and reopen without implicitly flushing the live view.
    fn reopen(&mut self) -> Result<()>;
}

#[derive(Clone, Default)]
struct Snapshot {
    objects: BTreeMap<Key, Buffer>,
    records: Records,
}

#[derive(Default)]
pub struct Memory {
    live: Snapshot,
    durable: Snapshot,
    peak: u64,
}

impl Memory {
    fn reserve(&mut self, growth: u64) -> Result<()> {
        let records = &self.live.records;
        let total = records
            .object_bytes
            .checked_add(records.metadata_bytes)
            .and_then(|n| n.checked_add(growth))
            .ok_or(Failure::AccountingOverflow)?;
        if total > LIMITS.logical_bytes {
            return Err(Failure::LogicalLimit);
        }
        self.peak = self.peak.max(total);
        Ok(())
    }
}

impl TrialEngine for Memory {
    fn begin_phase(&mut self) -> Result<()> {
        self.peak = 0;
        self.reserve(0)
    }

    fn counters(&self) -> Result<EngineCounters> {
        Ok(EngineCounters {
            peak_logical_bytes: self.peak,
            ..Default::default()
        })
    }

    fn put(&mut self, key: Key, bytes: Buffer) -> Result<()> {
        if digest(&bytes) != key {
            return Err(Failure::IncorrectBytes);
        }
        if let Some(existing) = self.live.objects.get(&key) {
            return if existing == &bytes {
                Ok(())
            } else {
                Err(Failure::IncorrectBytes)
            };
        }
        self.reserve(bytes.len() as u64)?;
        self.live.records.object_bytes += bytes.len() as u64;
        self.live.objects.insert(key, bytes);
        Ok(())
    }

    fn get(&mut self, key: &Key) -> Result<Option<Buffer>> {
        Ok(self.live.objects.get(key).cloned())
    }

    fn keys(&mut self) -> Result<Vec<Key>> {
        Ok(self.live.objects.keys().copied().collect())
    }

    fn catalog(&mut self, label: u32) -> Result<Option<Entry>> {
        Ok(self.live.records.catalog.get(&label).copied())
    }

    fn records(&mut self) -> Result<Records> {
        Ok(self.live.records.clone())
    }

    fn save(&mut self, label: u32, entry: Entry, commit: Key) -> Result<()> {
        let records = &self.live.records;
        if records.catalog.contains_key(&label) || records.pins.contains(&commit) {
            return Err(Failure::DuplicateSave);
        }
        if !self.live.objects.contains_key(&commit)
            || entry[..32] != commit
            || entry[32..36] != label.to_be_bytes()
        {
            return Err(Failure::IncorrectMetadata);
        }
        let growth =
            CATALOG_CHARGE + PIN_CHARGE + if records.tip.is_none() { TIP_CHARGE } else { 0 };
        self.reserve(growth)?;
        let records = &mut self.live.records;
        records.catalog.insert(label, entry);
        records.pins.insert(commit);
        records.tip = Some(commit);
        records.metadata_bytes += growth;
        Ok(())
    }

    fn release(&mut self, labels: RangeInclusive<u32>) -> Result<()> {
        let records = &mut self.live.records;
        let mut remaining = records.metadata_bytes;
        for label in labels.clone() {
            let entry = records
                .catalog
                .get(&label)
                .ok_or(Failure::IncorrectMetadata)?;
            let key = entry.as_chunks::<32>().0[0];
            if !records.pins.contains(&key) || records.tip == Some(key) {
                return Err(Failure::IncorrectMetadata);
            }
            remaining = remaining
                .checked_sub(CATALOG_CHARGE + PIN_CHARGE)
                .ok_or(Failure::IncorrectCharge)?;
        }
        for label in labels {
            let entry = records.catalog.remove(&label).unwrap();
            records.pins.remove(&entry.as_chunks::<32>().0[0]);
        }
        records.metadata_bytes = remaining;
        Ok(())
    }

    fn delete(&mut self, key: &Key) -> Result<()> {
        if self.live.records.pins.contains(key) || self.durable.records.pins.contains(key) {
            return Err(Failure::PinEviction);
        }
        let bytes = self
            .live
            .objects
            .get(key)
            .ok_or(Failure::IncorrectInventory)?;
        self.live.records.object_bytes = self
            .live
            .records
            .object_bytes
            .checked_sub(bytes.len() as u64)
            .ok_or(Failure::IncorrectCharge)?;
        self.live.objects.remove(key);
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        self.durable.clone_from(&self.live);
        Ok(())
    }

    fn checkpoint(&mut self) -> Result<()> {
        Ok(())
    }

    fn compact(&mut self) -> Result<()> {
        Ok(())
    }

    fn reopen(&mut self) -> Result<()> {
        self.live.clone_from(&self.durable);
        Ok(())
    }
}
