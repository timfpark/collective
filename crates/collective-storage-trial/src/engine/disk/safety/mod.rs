//! Untimed safety exercises. Each cut is taken while the engine is still
//! alive and reopened on an isolated copy, never after normal close/cleanup.

mod budget;
mod damage;
mod process;
mod scan;
mod sqlite;
mod trace;

use std::ops::RangeInclusive;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;

use collective_storage::{LocalStoreError, ProtectionError, StoreIdentity, StoreProtection};
use collective_storage_fs::SodiumProtection;
use guarded_memory::GuardedKey;

use super::image::Image;
use super::probe::{Fault, Journal, Plan, Probe};
use super::{Backend, Directory, Disk, Protection, Session, TrialEngine};
use crate::report::safety::{Event, Exercise, Safety, Trials, ordered};
use crate::schedule::Candidate;
use crate::telemetry::disk::prime_device_counters;
use crate::telemetry::{Failure, Result};
use crate::trial;
use scan::{Fingerprint, Scanner};
use trace::Trace;

pub(crate) use process::worker;

/// A disposable provider item. A failed authentication consumes the lease;
/// each restart requires a fresh unlock, never a replacement item.
struct Item {
    id: StoreIdentity,
    key: GuardedKey<32>,
}

impl Item {
    fn new() -> Result<Self> {
        prime_device_counters();
        let mut key = GuardedKey::allocate_transient().map_err(|_| Failure::Protection)?;
        let protection = SodiumProtection::provision(
            None,
            |_, secret| {
                key.with_key_bytes_mut(|bytes| bytes.copy_from_slice(secret.as_bytes()));
                Ok(())
            },
            || Ok(()),
        )
        .map_err(|_| Failure::Protection)?;
        Ok(Self {
            id: protection.identity(),
            key,
        })
    }

    fn unlock(&self, missing: bool) -> Result<Protection> {
        SodiumProtection::unlock(
            self.id,
            |_, secret| {
                if missing {
                    return Err(ProtectionError::MissingKey);
                }
                self.key
                    .with_key_bytes(|bytes| secret.as_bytes_mut().copy_from_slice(bytes));
                Ok(())
            },
            || Ok(()),
        )
        .map(Protection::Protected)
        .map_err(|e| match e {
            LocalStoreError::Protection(ProtectionError::MissingKey) => Failure::MissingKey,
            _ => Failure::Protection,
        })
    }
}

struct Rig<'a> {
    candidate: Candidate,
    trace: &'a Trace,
    item: Item,
}

impl Rig<'_> {
    fn scanner(&self) -> Scanner {
        let marks = self.item.key.with_key_bytes(Fingerprint::binary_and_text);
        let mut scanner = Scanner::new(&self.trace.input, marks);
        for (objects, metadata) in self.trace.charges() {
            scanner.usage(objects, metadata);
        }
        scanner
    }

    fn create(&self) -> Result<Image> {
        trial::disposable(|path, _| {
            let mut disk = Disk::create(path, self.candidate, self.item.unlock(false)?)?;
            disk.finish_phase()?;
            Image::capture(path).map_err(Into::into)
        })
    }

    /// The harness is the outside witness for the last acknowledged revision
    /// and at most one in-flight successor. Select by authenticating the root
    /// proof, not by a tip, file timestamp or comparison to expected payloads.
    fn recover(&self, path: &Path, allowed: RangeInclusive<u64>, probe: &Probe) -> Result<Disk> {
        let mut disk = Disk::cold(
            path,
            self.candidate,
            self.item.unlock(false)?,
            *allowed.start(),
        );
        let (dir, db) = probe.around(Event::RecoverOpen, || {
            let mut dir = Directory::open(path, false)?;
            dir.probe = probe.clone();
            let db = Backend::open(self.candidate, &dir, false, &disk.meter.syncs)?;
            Ok::<_, Failure>((dir, db))
        })?;
        probe.around(Event::Authenticate, || match disk.authenticate(&db) {
            Err(Failure::Protection) if *allowed.end() == disk.revision + 1 => {
                disk.protection = self.item.unlock(false)?;
                disk.revision += 1;
                disk.authenticate(&db)
            }
            other => other,
        })?;
        disk.session = Some(Session { db, dir });
        for key in disk.index.keys().copied().collect::<Vec<_>>() {
            // After authenticating the index, a missing or invalid required
            // page is local damage, not an ordinary miss or a failed unlock.
            probe.around(Event::VerifyPage, || match disk.get(&key) {
                Ok(Some(_)) => Ok(()),
                Ok(None)
                | Err(
                    Failure::Protection | Failure::IncorrectInventory | Failure::IncorrectBytes,
                ) => Err(Failure::CorruptLocalData),
                Err(other) => Err(other),
            })?;
        }
        let mut session = disk.session.take().ok_or(Failure::Durability)?;
        session.dir.recovery_sync(&disk.meter.syncs)?;
        probe.around(Event::Reconcile, || {
            // Only the trial's own possible staging/retirement names may
            // outlive their transaction. Never infer a save from a stray.
            if disk.files() {
                let input = &self.trace.input;
                let possible = match disk.revision {
                    0..=2 => input.save(disk.revision as u32 + 1).puts.as_slice(),
                    5 => &input.save(1).puts,
                    _ => &[],
                };
                for key in possible.iter().filter(|k| !disk.index.contains_key(*k)) {
                    if disk.revision == 5 && *key == input.leaf(1, 1) {
                        return Err(Failure::PinEviction);
                    }
                    let token = disk.protection.lookup(key)?;
                    if session.dir.read(token)?.is_some() {
                        session.dir.unlink(token)?;
                    }
                }
            }
            disk.check_inventory(&session.db, &mut session.dir)
        })?;
        session.dir.sync(&disk.meter.syncs)?;
        let blocks = session.dir.blocks()?;
        let actual = path
            .read_dir()?
            .try_fold(path.metadata()?.blocks(), |total, entry| {
                total
                    .checked_add(entry?.metadata()?.blocks())
                    .ok_or(Failure::AccountingOverflow)
            })?;
        if actual.checked_mul(512) != Some(blocks.allocated_bytes()?) {
            return Err(Failure::IncorrectCharge);
        }
        disk.meter.sample(blocks)?;
        disk.session = Some(session);
        Ok(disk)
    }

    fn restart(&self, image: &Image, allowed: RangeInclusive<u64>) -> Result<u64> {
        image.isolated(|path| {
            let mut disk = self.recover(path, allowed, &Probe::default())?;
            let selected = disk.revision;
            self.trace.compare(&mut disk, selected)?;
            drop(disk);
            let mut again = self.recover(path, selected..=selected, &Probe::default())?;
            self.trace.compare(&mut again, selected)?;
            Ok(selected)
        })
    }
}

struct Results<'a> {
    trials: &'a mut Trials,
    scanner: Scanner,
    self_test: bool,
}

impl Results<'_> {
    fn case(&mut self, exercise: Exercise, result: Result<()>) {
        let check = self.trials.checks.entry(exercise).or_default();
        check.cases += 1;
        if let Err(failure) = result {
            check.failures.push(failure);
        }
    }

    fn scan(&mut self, image: &Image) {
        self.case(Exercise::ColdImages, self.scanner.scan(image));
    }

    fn observe(&mut self, journal: &Journal) {
        for hash in &journal.ciphertext_hashes {
            self.scanner.hash(hash);
        }
        let mut previous = None;
        for (_, image) in &journal.cuts {
            if !previous.is_some_and(|p| Arc::ptr_eq(p, image)) {
                self.scan(image);
            }
            previous = Some(image);
        }
    }

    fn cut(&mut self, rig: &Rig<'_>, kind: Exercise, image: &Image, allowed: RangeInclusive<u64>) {
        self.case(kind, rig.restart(image, allowed).map(|_| ()));
    }
}

/// Adjacent edges often have byte-identical cold images (e.g. read-only
/// recovery steps). Reuse a verified restart only for those exact bytes.
#[derive(Default)]
struct Restart {
    verified: Option<(Arc<Image>, u64)>,
}

impl Restart {
    fn check(
        &mut self,
        rig: &Rig<'_>,
        image: &Arc<Image>,
        allowed: RangeInclusive<u64>,
    ) -> Result<()> {
        if let Some((previous, revision)) = &self.verified
            && Arc::ptr_eq(previous, image)
        {
            return if allowed.contains(revision) {
                Ok(())
            } else {
                Err(Failure::LostAcknowledgedData)
            };
        }
        let revision = rig.restart(image, allowed)?;
        self.verified = Some((image.clone(), revision));
        Ok(())
    }
}

fn recovery_cuts(
    rig: &Rig<'_>,
    results: &mut Results<'_>,
    image: &Image,
    revision: u64,
) -> Result<()> {
    let journal = image.isolated(|path| {
        let probe = Probe::new(path);
        probe.start(Plan::Record);
        let mut disk = rig.recover(path, revision..=revision, &probe)?;
        let journal = probe.finish();
        rig.trace.compare(&mut disk, revision)?;
        Ok(journal)
    })?;
    results.observe(&journal);
    let mut restart = Restart::default();
    for (_, cut) in &journal.cuts {
        results.case(
            Exercise::RecoveryCuts,
            restart.check(rig, cut, revision..=revision),
        );
    }
    Ok(())
}

fn flush_cuts(
    rig: &Rig<'_>,
    results: &mut Results<'_>,
    revision: u64,
    journal: &Journal,
) -> Result<()> {
    let prior = revision - 1;
    let mut allowed = prior..=prior;
    let mut syncs = 0;
    let mut replied = false;
    let mut restart = Restart::default();
    let order = journal.cuts.iter().map(|(p, _)| *p).collect::<Vec<_>>();
    let valid = ordered(rig.candidate, revision, &order);
    results.trials.flush_order.push(order);
    results.observe(journal);
    if !valid {
        return Err(Failure::Durability);
    }
    for &(point, ref image) in &journal.cuts {
        match (point.event, point.after) {
            // Compaction has its own redb barriers after the reply. They
            // cannot influence the two-phase publication decision.
            (Event::RedbSync, true) if !replied => {
                syncs += 1;
                if syncs == 2 {
                    allowed = revision..=revision;
                }
            }
            (Event::RedbWrite, true) if syncs == 1 && !replied => allowed = prior..=revision,
            (Event::SqliteSyncProxy, true) => {
                syncs += 1;
                allowed = revision..=revision;
            }
            (Event::Commit, true) if *allowed.start() != revision => {
                return Err(Failure::Durability);
            }
            (Event::Reply, true) => replied = true,
            _ => {}
        }
        results.case(
            Exercise::FlushCuts,
            restart.check(rig, image, allowed.clone()),
        );
        if point.event == Event::Commit
            && (revision == 3
                || (revision == 5 && point.after && rig.candidate == Candidate::Files))
        {
            // Cut recovery itself on both a dirty pre-switch image (including
            // staged files) and a committed image without a reply.
            recovery_cuts(
                rig,
                results,
                image,
                if point.after { revision } else { prior },
            )?;
        }
    }
    Ok(())
}

fn replay(rig: &Rig<'_>, results: &mut Results<'_>) -> Result<Vec<Image>> {
    let mut images = vec![rig.create()?];
    for revision in 1..=5 {
        let prior = revision - 1;
        // CI exercises the uncertain third save in depth, but still replays
        // the whole history and checks the sweep. Never rank a partial run.
        let record = !results.self_test || revision == 3;
        let (image, journal) = images[prior as usize].isolated(|path| {
            let probe = Probe::new(path);
            let mut disk = rig.recover(path, prior..=prior, &probe)?;
            if record {
                probe.start(Plan::Record);
            }
            rig.trace.apply(&mut disk, revision)?;
            if revision == 5 {
                disk.checkpoint()?;
                disk.compact()?;
            }
            let journal = probe.finish();
            rig.trace.compare(&mut disk, revision)?;
            disk.finish_phase()?;
            Ok((Image::capture(path)?, journal))
        })?;
        if record {
            flush_cuts(rig, results, revision, &journal)?;
            if rig.candidate != Candidate::Redb {
                sqlite::replay(rig, results, revision, &journal)?;
            }
        }
        results.scan(&image);
        images.push(image);
    }
    Ok(images)
}

fn faults(rig: &Rig<'_>, results: &mut Results<'_>, base: &Image) {
    use Exercise::*;
    let mut cases = vec![
        (Rollback, Fault::Rollback),
        (DirectorySyncError, Fault::DirectorySync),
    ];
    if rig.candidate != Candidate::Sqlite {
        cases.extend([
            (ShortWrite, Fault::Short),
            (TornWrite, Fault::Torn),
            (LostWrite, Fault::Lost),
            (ReorderedWrites, Fault::Reorder),
            (FullDisk, Fault::Full),
            (SyncError, Fault::Sync(1)),
        ]);
    }
    if rig.candidate == Candidate::Redb {
        cases.push((SyncError, Fault::Sync(2)));
    } else {
        cases.extend([false, true].map(|after| (SyncError, Fault::SqliteSync { after })));
    }
    for (kind, fault) in cases {
        let result = base.isolated(|path| {
            let probe = Probe::new(path);
            let mut disk = rig.recover(path, 2..=2, &probe)?;
            probe.start(Plan::Inject(fault));
            let outcome = rig.trace.apply(&mut disk, 3);
            let journal = probe.finish();
            results.observe(&journal);
            if !journal.fired {
                return Err(Failure::FaultNotExercised);
            }
            let allowed = match fault {
                Fault::Short if outcome.is_ok() => 3..=3,
                Fault::Rollback if outcome == Err(Failure::Interrupted) => 2..=2,
                _ if !matches!(outcome, Err(Failure::Io | Failure::Durability)) => {
                    return Err(Failure::Durability);
                }
                Fault::Sync(2) => 2..=3,
                Fault::DirectorySync if rig.candidate != Candidate::Files => 3..=3,
                Fault::SqliteSync { after: true } => 3..=3,
                _ => 2..=2,
            };
            if outcome.is_err() {
                let key = rig.trace.input.leaf(3, 0);
                if disk.get(&key) != Err(Failure::Durability)
                    || disk.release(1..=1) != Err(Failure::Durability)
                    || disk.delete(&key) != Err(Failure::Durability)
                    || disk.flush() != Err(Failure::Durability)
                {
                    return Err(Failure::Durability);
                }
                // Inspect the fault itself, not just whatever a database
                // destructor leaves behind after the error has propagated.
                let interrupted = journal
                    .interruption
                    .as_ref()
                    .ok_or(Failure::FaultNotExercised)?;
                rig.restart(interrupted, allowed.clone())?;
            }
            drop(disk);
            let image = Image::capture(path)?;
            results.scan(&image);
            rig.restart(&image, allowed)?;
            Ok(())
        });
        results.case(kind, result);
    }
}

fn execute(candidate: Candidate, trials: &mut Trials, self_test: bool) -> Result<()> {
    let trace = Trace::new()?;
    trials.input_sha256 = trace.input.input_sha256;
    let rig = Rig {
        trace: &trace,
        candidate,
        item: Item::new()?,
    };
    let mut results = Results {
        trials,
        scanner: rig.scanner(),
        self_test,
    };
    let images = replay(&rig, &mut results)?;
    faults(&rig, &mut results, &images[2]);
    budget::exercise(&rig, &mut results, &images[2])?;
    damage::exercise(&rig, &mut results, &images)?;
    process::exercise(&rig, &mut results, &images);
    Ok(())
}

pub(crate) fn run(candidate: Candidate, self_test: bool) -> Safety {
    let mut trials = Trials {
        boundary: candidate.into(),
        input_sha256: [0; 32],
        hardware_power_loss_tested: false,
        checks: Default::default(),
        flush_order: Vec::new(),
    };
    let outcome = execute(candidate, &mut trials, self_test);
    Safety {
        candidate,
        complete: !self_test && outcome.is_ok(),
        failures: outcome.err().into_iter().collect(),
        trials: Some(trials),
    }
}
