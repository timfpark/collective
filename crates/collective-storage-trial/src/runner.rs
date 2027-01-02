//! Replay a reviewed trace against any trial engine. Preparation never enters
//! the timed interval, and verification never relies on engine-supplied hashes.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::engine::{CATALOG_CHARGE, Memory, PIN_CHARGE, Records, TIP_CHARGE, TrialEngine};
use crate::schedule::{Case, Phase};
use crate::telemetry::{Failure, LIMITS, Measurement, Observation, Result, Timings};
use crate::workload::{Buffer, FANOUT, Key, Workload, digest};

pub(crate) struct Replay<'a> {
    input: &'a Workload,
    engine: &'a mut dyn TrialEngine,
    start: Instant,
    times: Timings,
}

impl<'a> Replay<'a> {
    pub fn new(input: &'a Workload, engine: &'a mut dyn TrialEngine) -> Self {
        Self {
            input,
            engine,
            start: Instant::now(),
            times: Timings::default(),
        }
    }

    fn check_deadline(&self) -> Result<()> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        crate::trial::check_interrupt()?;
        if self.start.elapsed() > Duration::from_nanos(LIMITS.phase_ns) {
            Err(Failure::PhaseTimeout)
        } else {
            Ok(())
        }
    }

    pub fn save(&mut self, label: u32) -> Result<()> {
        let save = self.input.save(label);
        for (i, &key) in save.puts.iter().enumerate() {
            self.check_deadline()?;
            let bytes = &self.input.nodes[&key].bytes;
            self.engine.put(key, bytes.clone())?;
            if label == 1 && i < self.input.leaf_count && (i + 1).is_multiple_of(4) {
                self.engine.put(key, bytes.clone())?;
            }
        }
        self.engine.save(save.label, save.entry, save.commit)?;
        self.engine.flush()
    }

    fn reopen(&mut self) -> Result<()> {
        let start = Instant::now();
        self.engine.reopen()?;
        self.times.restart_ns = Some(elapsed(start)?);
        Ok(())
    }

    fn import(&mut self) -> Result<()> {
        self.save(1)?;
        self.reopen()?;
        self.verify_inventory([1], &self.input.save(1).puts.iter().copied().collect())?;
        Ok(())
    }

    fn checked(&mut self, key: &Key) -> Result<Buffer> {
        self.check_deadline()?;
        let raw = self.engine.get(key)?.ok_or(Failure::IncorrectInventory)?;
        if digest(&raw) != *key || self.input.nodes.get(key).is_none_or(|n| n.bytes != raw) {
            return Err(Failure::IncorrectBytes);
        }
        Ok(raw)
    }

    fn open(&mut self, label: u32, index: usize) -> Result<()> {
        let entry = self
            .engine
            .catalog(label)?
            .ok_or(Failure::IncorrectMetadata)?;
        if entry != self.input.save(label).entry {
            return Err(Failure::IncorrectMetadata);
        }
        let commit = self.checked(&entry.as_chunks::<32>().0[0])?;
        let mut key = commit.as_chunks::<32>().0[0];
        for level in (0..self.input.height).rev() {
            let node = self.checked(&key)?;
            let slot = index / FANOUT.pow(level) % FANOUT;
            key = node.as_chunks::<32>().0[slot];
        }
        if key != self.input.leaf(label, index) {
            return Err(Failure::IncorrectInventory);
        }
        self.checked(&key)?;
        Ok(())
    }

    fn read(&mut self, label: u32) -> Result<()> {
        self.open(label, 0)?;
        self.times.first_open_ns = Some(elapsed(self.start)?);
        for &index in &self.input.paths {
            let start = Instant::now();
            self.open(label, index)?;
            self.times.operations_ns.push(elapsed(start)?);
        }
        for key in &self.input.absent {
            self.check_deadline()?;
            if self.engine.get(key)?.is_some() {
                return Err(Failure::IncorrectInventory);
            }
        }
        let keys = self.input.saves[..label as usize]
            .iter()
            .flat_map(|s| s.puts.iter().copied())
            .collect();
        self.verify_inventory(1..=label, &keys)?;
        for index in 0..self.input.leaf_count {
            self.checked(&self.input.leaf(label, index))?;
        }
        Ok(())
    }

    fn edit(&mut self) -> Result<()> {
        let last = self.input.last();
        for label in 2..=last {
            let start = Instant::now();
            self.save(label)?;
            self.times.operations_ns.push(elapsed(start)?);
        }
        self.verify_inventory(1..=last, &self.input.nodes.keys().copied().collect())?;
        Ok(())
    }

    pub fn verify_inventory(
        &mut self,
        labels: impl IntoIterator<Item = u32>,
        keys: &BTreeSet<Key>,
    ) -> Result<Records> {
        if !self.engine.keys()?.iter().eq(keys) {
            return Err(Failure::IncorrectInventory);
        }
        let records = self.engine.records()?;
        let mut pins = BTreeSet::new();
        let mut tip = None;
        for label in labels {
            let save = self.input.save(label);
            if records.catalog.get(&label) != Some(&save.entry) {
                return Err(Failure::IncorrectMetadata);
            }
            pins.insert(save.commit);
            tip = Some(save.commit);
        }
        if records.pins != pins || records.catalog.len() != pins.len() || records.tip != tip {
            return Err(Failure::IncorrectMetadata);
        }
        let objects = keys.iter().try_fold(0u64, |n, k| {
            n.checked_add(self.input.nodes[k].bytes.len() as u64)
                .ok_or(Failure::AccountingOverflow)
        })?;
        let metadata = pins.len() as u64 * (CATALOG_CHARGE + PIN_CHARGE)
            + if tip.is_some() { TIP_CHARGE } else { 0 };
        if records.object_bytes != objects || records.metadata_bytes != metadata {
            return Err(Failure::IncorrectCharge);
        }
        Ok(records)
    }

    fn release_gc(&mut self) -> Result<()> {
        let inventory = self.input.nodes.keys().copied().collect::<BTreeSet<_>>();
        let last = self.input.last();
        self.engine.release(2..=last - 1)?;
        self.engine.flush()?;
        let records = self.verify_inventory([1, last], &inventory)?;
        let retained = [1, last]
            .into_iter()
            .flat_map(|label| self.input.save(label).puts.iter().copied())
            .collect();
        self.sweep(records, &inventory, &retained)?;
        self.engine.checkpoint()?;
        self.engine.compact()?;
        self.reopen()?;
        self.verify_inventory([1, last], &retained)?;
        for label in [1, last] {
            self.open(label, 0)?;
        }
        for key in retained {
            self.checked(&key)?;
        }
        Ok(())
    }

    pub fn sweep(
        &mut self,
        records: Records,
        inventory: &BTreeSet<Key>,
        retained: &BTreeSet<Key>,
    ) -> Result<()> {
        let mut pending: Vec<_> = records.pins.into_iter().chain(records.tip).collect();
        let mut marked = BTreeSet::new();
        while let Some(key) = pending.pop() {
            if marked.insert(key) {
                let raw = self.checked(&key)?;
                // Follow only required links, never a commit's parent mention.
                let links = &self.input.nodes[&key].links;
                pending.extend_from_slice(&raw.as_chunks::<32>().0[..links.len()]);
            }
        }
        if &marked != retained {
            return Err(Failure::IncorrectInventory);
        }
        for key in inventory.difference(&marked) {
            self.check_deadline()?;
            self.engine.delete(key)?;
        }
        self.engine.flush()
    }
}

/// Start with a fresh empty engine for each phase. Only mutations need replay.
/// A cold worker must subsequently start a fresh process with verified cache
/// eviction; for warm runs use `prime` once in the measuring process instead.
pub fn prepare(input: &Workload, engine: &mut dyn TrialEngine, phase: Phase) -> Result<()> {
    Replay::new(input, engine).verify_inventory([], &BTreeSet::new())?;
    if phase != Phase::Import {
        Replay::new(input, engine).import()?;
    }
    if phase == Phase::ReleaseGc {
        Replay::new(input, engine).edit()?;
    }
    Ok(())
}

pub fn prime(input: &Workload, engine: &mut dyn TrialEngine, phase: Phase) -> Result<()> {
    match phase {
        Phase::Import => Ok(()),
        Phase::Read | Phase::Edit => Replay::new(input, engine).read(1),
        Phase::ReleaseGc => Replay::new(input, engine).read(input.last()),
    }
}

fn elapsed(start: Instant) -> Result<u64> {
    start
        .elapsed()
        .as_nanos()
        .try_into()
        .map_err(|_| Failure::AccountingOverflow)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn process_usage() -> Result<(u64, u64)> {
    // rustix 1.1 exposes resource limits but not getrusage.
    use nix::sys::resource::{UsageWho, getrusage};
    use nix::sys::time::TimeValLike;

    let usage = getrusage(UsageWho::RUSAGE_SELF).map_err(|_| Failure::CountersUnavailable)?;
    let cpu_us = usage.user_time().num_microseconds() + usage.system_time().num_microseconds();
    let rss_unit = if cfg!(target_os = "macos") { 1 } else { 1024 };
    let cpu = u64::try_from(cpu_us).ok().and_then(|n| n.checked_mul(1000));
    let rss = u64::try_from(usage.max_rss())
        .ok()
        .and_then(|n| n.checked_mul(rss_unit));
    cpu.zip(rss).ok_or(Failure::AccountingOverflow)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn process_usage() -> Result<(u64, u64)> {
    Err(Failure::CountersUnavailable)
}

pub fn measure(input: &Workload, engine: &mut dyn TrialEngine, phase: Phase) -> Observation {
    let mut failures = Vec::new();
    let sample = (|| {
        let (before, _) = process_usage()?;
        let mut replay = Replay::new(input, engine);
        replay.engine.begin_phase()?;
        let outcome = match phase {
            Phase::Import => replay.import(),
            Phase::Read => replay.read(1),
            Phase::Edit => replay.edit(),
            Phase::ReleaseGc => replay.release_gc(),
        };
        failures.extend(outcome.and_then(|()| replay.engine.finish_phase()).err());
        let elapsed_ns = elapsed(replay.start)?;
        let (after, peak_rss_bytes) = process_usage()?;
        Ok(Measurement {
            elapsed_ns,
            cpu_ns: after
                .checked_sub(before)
                .ok_or(Failure::CountersUnavailable)?,
            peak_rss_bytes,
            engine: replay.engine.counters()?,
            timings: replay.times,
        })
    })();
    let measurement = match sample {
        Ok(value) => Some(value),
        Err(error) => {
            failures.push(error);
            None
        }
    };
    let mut observation = Observation {
        measurement,
        failures,
    };
    observation.enforce_limits();
    observation
}

#[derive(Serialize)]
pub struct SelfTest {
    record_kind: &'static str,
    case: Case,
    seed: u8,
    input_sha256: Key,
    phases: BTreeMap<Phase, Observation>,
}

impl SelfTest {
    pub fn passed(&self) -> bool {
        self.phases
            .values()
            .all(|obs| obs.failures.is_empty() && obs.measurement.is_some())
    }
}

pub fn self_test(case: Case, seed: u8) -> SelfTest {
    let input = Workload::generate(case, seed);
    let mut phases = BTreeMap::new();
    for phase in Phase::ALL {
        let mut engine = Memory::default();
        let setup =
            prepare(&input, &mut engine, phase).and_then(|()| prime(&input, &mut engine, phase));
        let observation = match setup {
            Ok(()) => measure(&input, &mut engine, phase),
            Err(failure) => Observation::failed(failure),
        };
        phases.insert(phase, observation);
    }
    SelfTest {
        record_kind: "memory_self_test",
        case,
        seed,
        input_sha256: input.input_sha256,
        phases,
    }
}
