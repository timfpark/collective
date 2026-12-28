//! Trial-only synchronous boundary: one writer, one request at a time.
//! Flush publishes all staged bytes and records together; reopen must read
//! only that generation. No draft codec or production account is involved.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;

use crate::telemetry::{EngineCounters, Failure, LIMITS, Result};
use crate::workload::{Buffer, Entry, Key, digest};

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub mod disk;
#[cfg(test)]
mod tests;

// Logical charges include namespace and key bytes, not engine framing.
pub const CATALOG_CHARGE: u64 = (b"catalog".len() + size_of::<u32>() + size_of::<Entry>()) as u64;
pub const PIN_CHARGE: u64 = size_of::<Key>() as u64;
pub const TIP_CHARGE: u64 =
    (b"collection.local_commits".len() + b"trial".len() + size_of::<Key>()) as u64;

#[derive(Clone, Default, Eq, PartialEq)]
pub struct Records {
    pub catalog: BTreeMap<u32, Entry>,
    pub pins: BTreeSet<Key>,
    pub tip: Option<Key>,
    pub object_bytes: u64,
    pub metadata_bytes: u64,
}

pub trait TrialEngine {
    /// Reset counters and include any cold open in the measured interval.
    fn begin_phase(&mut self) -> Result<()>;
    /// Charge any remaining checkpoint and close work to this phase.
    fn finish_phase(&mut self) -> Result<()> {
        Ok(())
    }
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

impl Records {
    fn reserve(&self, growth: u64, peak: &mut u64) -> Result<()> {
        let total = self
            .object_bytes
            .checked_add(self.metadata_bytes)
            .and_then(|n| n.checked_add(growth))
            .ok_or(Failure::AccountingOverflow)?;
        if total > LIMITS.logical_bytes {
            return Err(Failure::LogicalLimit);
        }
        *peak = (*peak).max(total);
        Ok(())
    }

    fn save(
        &mut self,
        label: u32,
        entry: Entry,
        commit: Key,
        present: bool,
        peak: &mut u64,
    ) -> Result<()> {
        if self.catalog.contains_key(&label) || self.pins.contains(&commit) {
            return Err(Failure::DuplicateSave);
        }
        if !present || entry[..32] != commit || entry[32..36] != label.to_be_bytes() {
            return Err(Failure::IncorrectMetadata);
        }
        let growth = CATALOG_CHARGE + PIN_CHARGE + if self.tip.is_none() { TIP_CHARGE } else { 0 };
        self.reserve(growth, peak)?;
        self.catalog.insert(label, entry);
        self.pins.insert(commit);
        self.tip = Some(commit);
        self.metadata_bytes += growth;
        Ok(())
    }

    fn release(&mut self, labels: RangeInclusive<u32>) -> Result<()> {
        let mut remaining = self.metadata_bytes;
        for label in labels.clone() {
            let entry = self.catalog.get(&label).ok_or(Failure::IncorrectMetadata)?;
            let key = entry.as_chunks::<32>().0[0];
            if !self.pins.contains(&key) || self.tip == Some(key) {
                return Err(Failure::IncorrectMetadata);
            }
            remaining = remaining
                .checked_sub(CATALOG_CHARGE + PIN_CHARGE)
                .ok_or(Failure::IncorrectCharge)?;
        }
        for label in labels {
            let entry = self.catalog.remove(&label).unwrap();
            self.pins.remove(&entry.as_chunks::<32>().0[0]);
        }
        self.metadata_bytes = remaining;
        Ok(())
    }
}

impl TrialEngine for Memory {
    fn begin_phase(&mut self) -> Result<()> {
        self.peak = 0;
        self.live.records.reserve(0, &mut self.peak)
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
        self.live
            .records
            .reserve(bytes.len() as u64, &mut self.peak)?;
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
        self.live.records.save(
            label,
            entry,
            commit,
            self.live.objects.contains_key(&commit),
            &mut self.peak,
        )
    }

    fn release(&mut self, labels: RangeInclusive<u32>) -> Result<()> {
        self.live.records.release(labels)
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
