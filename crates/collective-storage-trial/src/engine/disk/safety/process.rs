//! Real owner death and lock contention. Only private pipes carry the item
//! and control bytes. A stop is counted only after observing the requested
//! edge, a SIGKILL exit and successful recovery on the very same directory.

use std::io::{self, Read, Write};
use std::os::unix::fs::MetadataExt;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use guarded_memory::GuardedKey;
use rustix::fs::{OFlags, fcntl_setfl};
use serde::{Deserialize, Serialize};

use super::{
    Candidate, Event, Exercise, Fault, Image, Item, Plan, Probe, Results, Rig, Trace, TrialEngine,
};
use crate::report::safety::Point;
use crate::telemetry::{Failure, Result};
use crate::trial;

const TIMEOUT: Duration = Duration::from_secs(15);
static LIMIT_HIT: AtomicBool = AtomicBool::new(false);

#[derive(Clone, Copy, Deserialize, Serialize)]
enum Action {
    Race,
    Limit,
    Stop { point: Point, revision: u64 },
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Job {
    candidate: Candidate,
    device: u64,
    inode: u64,
    action: Action,
}

fn notify(byte: u8) -> Result<()> {
    io::stdout().write_all(&[byte])?;
    io::stdout().flush()?;
    Ok(())
}

pub(crate) fn worker() -> Result<()> {
    let (job, mut pipe) = trial::read_job::<Job>()?;
    let private = trial::worker_root(job.device, job.inode)?;
    let id = trial::read_identity(&mut pipe)?;
    let mut key = GuardedKey::allocate_transient().map_err(|_| Failure::Protection)?;
    key.with_key_bytes_mut(|bytes| pipe.read_exact(bytes))?;
    let trace = Trace::new()?;
    let rig = Rig {
        candidate: job.candidate,
        trace: &trace,
        item: Item { id, key },
    };
    let path = std::env::current_dir()?;
    private.recheck()?;
    let probe = Probe::new(&path);
    match job.action {
        Action::Race => {
            let acquired = rig.recover(&path, 2..=3, &probe);
            match &acquired {
                Ok(_) => notify(b'H')?,
                Err(Failure::Busy) => notify(b'B')?,
                Err(e) => return Err(*e),
            }
            pipe.read_exact(&mut [0])?;
            let mut disk = match acquired {
                Ok(disk) => disk,
                // Only a known busy *open* can wait. Never replay a write.
                Err(Failure::Busy) => rig.recover(&path, 2..=3, &probe)?,
                Err(e) => return Err(e),
            };
            let outcome = match trace.apply(&mut disk, 3) {
                Ok(()) => b'W',
                Err(Failure::StaleSave) => b'S',
                Err(error) => return Err(error),
            };
            trace.compare(&mut disk, 3)?;
            disk.finish_phase()?;
            notify(outcome)
        }
        Action::Limit => {
            let mut disk = rig.recover(&path, 2..=2, &probe)?;
            signal_hook::flag::register(nix::libc::SIGXFSZ, &LIMIT_HIT)?;
            probe.start(Plan::Inject(Fault::FileLimit));
            let result = trace.apply(&mut disk, 3);
            if !probe.finish().fired
                || !LIMIT_HIT.load(Ordering::Relaxed)
                || !matches!(result, Err(Failure::Durability | Failure::Io))
            {
                return Err(Failure::FaultNotExercised);
            }
            notify(b'F')
        }
        Action::Stop {
            point,
            revision: revision @ (3 | 5),
        } => {
            let prior = revision - 1;
            if point.event == Event::RecoverOpen {
                probe.start(Plan::Stop(point));
            }
            let mut disk = rig.recover(&path, prior..=prior, &probe)?;
            probe.start(Plan::Stop(point));
            trace.apply(&mut disk, revision)?;
            if revision == 5 {
                disk.checkpoint()?;
                disk.compact()?;
            }
            Err(Failure::FaultNotExercised)
        }
        Action::Stop { .. } => Err(Failure::IncorrectMetadata),
    }
}

struct Owner(Child);

impl Drop for Owner {
    fn drop(&mut self) {
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

impl Owner {
    fn launch(rig: &Rig<'_>, path: &Path, action: Action) -> Result<Self> {
        trial::check_interrupt()?;
        let metadata = path.metadata()?;
        let job = Job {
            candidate: rig.candidate,
            device: metadata.dev(),
            inode: metadata.ino(),
            action,
        };
        let mut owner = Self(
            Command::new(std::env::current_exe()?)
                .arg("__safety")
                .current_dir(path)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()?,
        );
        let pipe = owner.0.stdin.as_mut().ok_or(Failure::Io)?;
        trial::send_job(pipe, &job)?;
        rig.item
            .key
            .with_key_bytes(|key| trial::send_item(pipe, rig.item.id, key))?;
        fcntl_setfl(
            owner.0.stdout.as_ref().ok_or(Failure::Io)?,
            OFlags::NONBLOCK,
        )
        .map_err(|_| Failure::Io)?;
        Ok(owner)
    }

    fn read(&mut self) -> Result<u8> {
        let start = Instant::now();
        let mut byte = [0];
        loop {
            trial::check_interrupt()?;
            match self.0.stdout.as_mut().ok_or(Failure::Io)?.read(&mut byte) {
                Ok(1) => return Ok(byte[0]),
                Ok(_) => return Err(Failure::FaultNotExercised),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(e.into()),
            }
            if start.elapsed() > TIMEOUT {
                return Err(Failure::PhaseTimeout);
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    fn finish(&mut self, expected: u8) -> Result<()> {
        if self.read()? != expected || !trial::wait(&mut self.0, TIMEOUT)?.success() {
            return Err(Failure::FaultNotExercised);
        }
        Ok(())
    }
}

fn race(rig: &Rig<'_>, path: &Path) -> Result<()> {
    let mut a = Owner::launch(rig, path, Action::Race)?;
    let mut b = Owner::launch(rig, path, Action::Race)?;
    let (winner, loser) = match (a.read()?, b.read()?) {
        (b'H', b'B') => (a, b),
        (b'B', b'H') => (b, a),
        _ => return Err(Failure::DuplicateSave),
    };
    for (mut owner, expected) in [(winner, b'W'), (loser, b'S')] {
        owner.0.stdin.as_mut().ok_or(Failure::Io)?.write_all(b"+")?;
        owner.finish(expected)?;
    }
    Ok(())
}

fn run(
    rig: &Rig<'_>,
    results: &mut Results<'_>,
    base: &Image,
    action: Action,
    expected: u64,
) -> Result<()> {
    base.isolated(|path| {
        match action {
            Action::Race => race(rig, path)?,
            Action::Limit => Owner::launch(rig, path, action)?.finish(b'F')?,
            Action::Stop { .. } => {
                let mut owner = Owner::launch(rig, path, action)?;
                if owner.read()? != b'!' {
                    return Err(Failure::FaultNotExercised);
                }
                owner.0.kill()?;
                if trial::wait(&mut owner.0, TIMEOUT)?.signal() != Some(nix::libc::SIGKILL) {
                    return Err(Failure::FaultNotExercised);
                }
            }
        }
        results.scan(&Image::capture(path)?);
        let mut disk = rig.recover(path, expected..=expected, &Probe::default())?;
        rig.trace.compare(&mut disk, expected)?;
        disk.reopen()?;
        rig.trace.compare(&mut disk, expected)
    })
}

pub(super) fn exercise(rig: &Rig<'_>, results: &mut Results<'_>, images: &[Image]) {
    use Event::*;
    let race = run(rig, results, &images[2], Action::Race, 3);
    results.case(Exercise::Contention, race);
    let mut cuts = vec![
        (3, RecoverOpen, true, 2),
        (3, Commit, false, 2),
        (3, Commit, true, 3),
        (3, Reply, false, 3),
        (3, Reply, true, 3),
        (5, Delete, true, 4),
        (5, Checkpoint, false, 5),
        (5, Compact, true, 5),
    ];
    if rig.candidate != Candidate::Redb {
        let limit = run(rig, results, &images[2], Action::Limit, 2);
        results.case(Exercise::FileSizeLimit, limit);
        cuts.extend([(3, SqliteWrite, true, 2), (3, SqliteSyncProxy, true, 3)]);
    } else {
        cuts.push((3, RedbSync, true, 2));
    }
    if rig.candidate == Candidate::Files {
        cuts.extend([(3, FileSync, true, 2), (5, Unlink, true, 5)]);
    }
    if results.self_test {
        cuts.retain(|&(_, event, after, _)| event == Commit && after);
    }
    for (revision, event, after, expected) in cuts {
        let action = Action::Stop {
            point: Point { event, after },
            revision,
        };
        let result = run(
            rig,
            results,
            &images[revision as usize - 1],
            action,
            expected,
        );
        results.case(Exercise::ProcessKill, result);
    }
}
