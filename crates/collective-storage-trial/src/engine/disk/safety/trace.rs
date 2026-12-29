//! The double and each disk replay C1, C2, C3, release of C1, then sweep.
//! The index is not the oracle: compare every byte and both accounting totals.

use std::collections::BTreeSet;

use crate::engine::{Memory, Snapshot, TrialEngine};
use crate::runner::Replay;
use crate::telemetry::{Failure, Result};
use crate::workload::{Key, Workload};

pub(super) struct Trace {
    pub input: Workload,
    snapshots: Vec<Snapshot>,
}

impl Trace {
    pub fn new() -> Result<Self> {
        let mut memory = Memory::default();
        let mut trace = Self {
            input: Workload::recovery(),
            snapshots: vec![Snapshot::default()],
        };
        for revision in 1..=5 {
            trace.apply(&mut memory, revision)?;
            memory.reopen()?;
            let labels = if revision <= 3 {
                1..=revision as u32
            } else {
                2..=3
            };
            let keys = if revision == 5 {
                trace.survivors()
            } else {
                trace.input.saves[..revision.min(3) as usize]
                    .iter()
                    .flat_map(|s| s.puts.iter().copied())
                    .collect()
            };
            Replay::new(&trace.input, &mut memory).verify_inventory(labels, &keys)?;
            trace.snapshots.push(memory.durable.clone());
            trace.compare(&mut memory, revision)?;
        }
        Ok(trace)
    }

    fn survivors(&self) -> BTreeSet<Key> {
        self.input
            .save(2)
            .puts
            .iter()
            .chain(&self.input.save(3).puts)
            .copied()
            .chain([self.input.leaf(1, 1)])
            .collect()
    }

    pub fn charges(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.snapshots
            .iter()
            .skip(1)
            .map(|s| (s.records.object_bytes, s.records.metadata_bytes))
    }

    pub fn apply(&self, engine: &mut dyn TrialEngine, revision: u64) -> Result<()> {
        match revision {
            1..=3 => {
                let prior = (revision > 1).then(|| self.input.save(revision as u32 - 1).commit);
                self.save(engine, revision as u32, prior)
            }
            4 => {
                engine.release(1..=1)?;
                engine.flush()
            }
            5 => {
                let all = self.input.nodes.keys().copied().collect();
                let mut replay = Replay::new(&self.input, engine);
                let records = replay.verify_inventory([2, 3], &all)?;
                replay.sweep(records, &all, &self.survivors())
            }
            _ => Err(Failure::IncorrectMetadata),
        }
    }

    fn save(&self, engine: &mut dyn TrialEngine, label: u32, expected: Option<Key>) -> Result<()> {
        let base = engine.records()?;
        if base.tip != expected || base.catalog.last_key_value().map_or(1, |(n, _)| n + 1) != label
        {
            return Err(Failure::StaleSave);
        }
        Replay::new(&self.input, engine).save(label)
    }

    pub fn compare(&self, engine: &mut dyn TrialEngine, revision: u64) -> Result<()> {
        let snapshot = &self.snapshots[revision as usize];
        let expected = &snapshot.records;
        let records = engine.records()?;
        if records.pins != expected.pins {
            return Err(Failure::PinEviction);
        }
        if (records.object_bytes, records.metadata_bytes)
            != (expected.object_bytes, expected.metadata_bytes)
        {
            return Err(Failure::IncorrectCharge);
        }
        if &records != expected || !engine.keys()?.iter().eq(snapshot.objects.keys()) {
            return Err(Failure::MixedGeneration);
        }
        for key in self.input.nodes.keys().chain(&self.input.absent) {
            if engine.get(key)?.as_ref() != snapshot.objects.get(key) {
                return Err(Failure::IncorrectBytes);
            }
        }
        for save in &self.input.saves {
            if engine.catalog(save.label)?.as_ref() != expected.catalog.get(&save.label) {
                return Err(Failure::IncorrectMetadata);
            }
        }
        for (&label, &entry) in &expected.catalog {
            let commit = entry.as_chunks::<32>().0[0];
            if engine.delete(&commit) != Err(Failure::PinEviction) {
                return Err(Failure::PinEviction);
            }
            if engine.save(label, entry, commit) != Err(Failure::DuplicateSave) {
                return Err(Failure::DuplicateSave);
            }
        }
        let wrong = Some(self.input.absent[0]);
        if self.save(
            engine,
            expected.catalog.last_key_value().map_or(1, |(n, _)| n + 1),
            wrong,
        ) != Err(Failure::StaleSave)
            || engine.records()? != records
        {
            return Err(Failure::StaleSave);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_matching_tip_does_not_mask_damage_to_an_earlier_edition() {
        let trace = Trace::new().unwrap();
        let snapshot = &trace.snapshots[3];
        let mut store = Memory {
            live: snapshot.clone(),
            durable: snapshot.clone(),
            peak: 0,
        };
        store
            .live
            .objects
            .insert(trace.input.leaf(1, 0), b"bad".as_slice().into());
        assert_eq!(trace.compare(&mut store, 3), Err(Failure::IncorrectBytes));
        store.live.clone_from(snapshot);
        store.live.records.pins.remove(&trace.input.save(1).commit);
        assert_eq!(trace.compare(&mut store, 3), Err(Failure::PinEviction));
        store.live.clone_from(snapshot);
        store.live.records.metadata_bytes -= 1;
        assert_eq!(trace.compare(&mut store, 3), Err(Failure::IncorrectCharge));
        store.live.clone_from(snapshot);
        store.live.records.catalog.remove(&1);
        assert_eq!(trace.compare(&mut store, 3), Err(Failure::MixedGeneration));
    }
}
