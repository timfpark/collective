//! The supervisor owns cleanup. A fresh measurement process per arm isolates
//! RSS peaks. Cold preparation closes before eviction; warm preparation and
//! the single untimed read pass run in the measurement process.

mod cache;
mod environment;

use std::fs::{File, Permissions};
use std::io::{self, Read, Write};
use std::os::fd::AsFd;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use collective_storage::{ProtectionError, StoreIdentity};
use collective_storage_fs::{PrivateDirectory, SodiumProtection};
use serde::{Deserialize, Serialize};
use signal_hook::consts::{SIGHUP, SIGINT, SIGQUIT, SIGTERM};

use crate::engine::{
    TrialEngine,
    disk::{Disk, Protection},
};
use crate::report::{self, Evidence, Machine, Pair, Series};
use crate::runner;
use crate::schedule::{CacheState, Candidate, Condition, Phase, REPETITIONS, Run, repetitions};
use crate::telemetry::disk::prime_device_counters;
use crate::telemetry::{Failure, LIMITS, Observation, Result};
use crate::workload::{Key, Workload};

const PREFIX: &str = "collective-storage-trial-";
const STORE: &str = "sample";
static INTERRUPTED: AtomicBool = AtomicBool::new(false);

pub fn check_interrupt() -> Result<()> {
    if INTERRUPTED.load(Ordering::Relaxed) {
        return Err(Failure::Interrupted);
    }
    Ok(())
}

pub(crate) fn disposable<T>(
    operation: impl FnOnce(&Path, &PrivateDirectory) -> Result<T>,
) -> Result<T> {
    disposable_owned(|path, private, _| operation(path, &private))
}

fn disposable_owned<T>(
    operation: impl FnOnce(&Path, PrivateDirectory, (u64, u64)) -> Result<T>,
) -> Result<T> {
    check_interrupt()?;
    let temp = tempfile::Builder::new()
        .prefix(PREFIX)
        .permissions(Permissions::from_mode(0o700))
        .tempdir_in(std::env::temp_dir().canonicalize()?)?;
    let trusted = File::open(temp.path())?;
    let metadata = trusted.metadata()?;
    let identity = (metadata.dev(), metadata.ino());
    let private = PrivateDirectory::anchor(temp.path(), &trusted).map_err(|_| Failure::Protection);
    drop(trusted);
    let outcome = private.and_then(|private| operation(temp.path(), private, identity));
    // TempDir also removes by name on drop. Never clean up a replacement,
    // even if the eviction command failed or was interrupted.
    if !temp
        .path()
        .symlink_metadata()
        .is_ok_and(|m| m.is_dir() && (m.dev(), m.ino()) == identity)
    {
        let _ = temp.keep();
        return Err(Failure::Protection);
    }
    temp.close()?;
    outcome
}

pub(crate) fn wait(child: &mut Child, timeout: Duration) -> Result<ExitStatus> {
    let start = Instant::now();
    loop {
        if let Some(status) = child.try_wait()? {
            check_interrupt()?;
            return Ok(status);
        }
        if check_interrupt().is_err() || start.elapsed() > timeout {
            let killed = child.kill();
            child.wait()?;
            killed?;
            check_interrupt()?;
            return Err(Failure::PhaseTimeout);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Job {
    condition: Condition,
    candidate: Candidate,
    seed: u8,
    input: Key,
    protected: bool,
    device: u64,
    inode: u64,
}

/// Hand the disposable item directly between
/// provider callbacks over a private pipe. No key file, argv, environment,
/// user key service, child pre-exec callback or serialized secret.
fn provision(pipe: &mut impl Write) -> Result<Protection> {
    prime_device_counters();
    SodiumProtection::provision(
        None,
        |id, key| send_item(pipe, id, key.as_bytes()).map_err(|_| ProtectionError::Unavailable),
        || Ok(()),
    )
    .map(Protection::Protected)
    .map_err(|_| Failure::Protection)
}

pub(crate) fn send_item(
    pipe: &mut impl Write,
    id: StoreIdentity,
    key: &[u8; 32],
) -> io::Result<()> {
    pipe.write_all(&id.format_version.to_be_bytes())?;
    pipe.write_all(&id.store)?;
    pipe.write_all(&id.generation)?;
    pipe.write_all(key)
}

pub(crate) fn read_identity(pipe: &mut impl Read) -> Result<StoreIdentity> {
    let mut version = [0; 4];
    let mut store = [0; 16];
    let mut generation = [0; 16];
    pipe.read_exact(&mut version)?;
    pipe.read_exact(&mut store)?;
    pipe.read_exact(&mut generation)?;
    Ok(StoreIdentity {
        format_version: u32::from_be_bytes(version),
        store,
        generation,
    })
}

fn unlock(pipe: &mut impl Read) -> Result<Protection> {
    prime_device_counters();
    let id = read_identity(pipe)?;
    SodiumProtection::unlock(
        id,
        |_, key| {
            pipe.read_exact(key.as_bytes_mut())
                .map_err(|_| ProtectionError::MissingKey)
        },
        || Ok(()),
    )
    .map(Protection::Protected)
    .map_err(|_| Failure::Protection)
}

pub(crate) fn send_job(pipe: &mut impl Write, job: &impl Serialize) -> Result<()> {
    let header = serde_json::to_vec(job).map_err(|_| Failure::Io)?;
    let length = u16::try_from(header.len()).map_err(|_| Failure::Io)?;
    pipe.write_all(&length.to_be_bytes())?;
    pipe.write_all(&header)?;
    Ok(())
}

pub(crate) fn read_job<T: serde::de::DeserializeOwned>() -> Result<(T, File)> {
    let mut pipe = File::from(io::stdin().as_fd().try_clone_to_owned()?);
    if !pipe.metadata()?.file_type().is_fifo() {
        return Err(Failure::Protection);
    }
    let mut length = [0; 2];
    pipe.read_exact(&mut length)?;
    let mut bytes = vec![0; usize::from(u16::from_be_bytes(length))];
    pipe.read_exact(&mut bytes)?;
    Ok((
        serde_json::from_slice(&bytes).map_err(|_| Failure::Io)?,
        pipe,
    ))
}

fn checked_root(root: &Path, trusted: &File, identity: (u64, u64)) -> Result<PrivateDirectory> {
    let metadata = trusted.metadata().map_err(|_| Failure::Protection)?;
    if (metadata.dev(), metadata.ino()) != identity {
        return Err(Failure::Protection);
    }
    PrivateDirectory::anchor(root, trusted).map_err(|_| Failure::Protection)
}

#[cfg(target_os = "macos")]
fn reopen_root(root: &Path, identity: (u64, u64)) -> Result<PrivateDirectory> {
    use rustix::fs::{Mode, OFlags, open};

    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW_ANY;
    let trusted = open(root, flags, Mode::empty()).map_err(|_| Failure::Protection)?;
    checked_root(root, &File::from(trusted), identity)
}

pub(crate) fn worker_root(device: u64, inode: u64) -> Result<PrivateDirectory> {
    let root = std::env::current_dir()?;
    if root.parent() != Some(&std::env::temp_dir().canonicalize()?)
        || !root
            .file_name()
            .is_some_and(|s| s.as_encoded_bytes().starts_with(PREFIX.as_bytes()))
    {
        return Err(Failure::Protection);
    }
    checked_root(&root, &File::open(".")?, (device, inode))
}

fn measure() -> Result<Observation> {
    let (job, mut pipe) = read_job::<Job>()?;
    if !(1..=REPETITIONS).contains(&job.seed) {
        return Err(Failure::Protection);
    }
    let private = worker_root(job.device, job.inode)?;
    let protection = if job.protected {
        unlock(&mut pipe)?
    } else {
        Protection::Diagnostic
    };
    drop(pipe);
    let input = Workload::generate(job.condition.case, job.seed);
    if input.input_sha256 != job.input {
        return Err(Failure::IncorrectBytes);
    }
    private.recheck()?;
    let path = std::env::current_dir()?.join(STORE);
    let phase = job.condition.phase;
    let mut disk = match job.condition.cache_state {
        CacheState::Warm => {
            let mut disk = Disk::create(&path, job.candidate, protection)?;
            runner::prepare(&input, &mut disk, phase)?;
            runner::prime(&input, &mut disk, phase)?;
            disk
        }
        CacheState::Cold => {
            let revision = match phase {
                Phase::Import => 0,
                Phase::Read | Phase::Edit => 1,
                Phase::ReleaseGc => u64::from(input.last()),
            };
            Disk::cold(&path, job.candidate, protection, revision)
        }
    };
    Ok(runner::measure(&input, &mut disk, phase))
}

pub fn worker() -> Observation {
    measure().unwrap_or_else(Observation::failed)
}

fn launch(path: &Path, reader: io::PipeReader) -> Result<Observation> {
    check_interrupt()?;
    let mut child = Command::new(std::env::current_exe()?)
        .arg("__measure")
        .current_dir(path)
        .stdin(reader)
        .stdout(Stdio::piped())
        .spawn()?;
    let output = child.stdout.take().ok_or(Failure::Io)?;
    std::thread::scope(|scope| {
        let result = scope.spawn(move || serde_json::from_reader(output));
        // A warm worker may also need import, edit and read preparation.
        let status = wait(&mut child, Duration::from_nanos(LIMITS.phase_ns * 5))?;
        if !status.success() {
            return Err(Failure::Io);
        }
        result
            .join()
            .map_err(|_| Failure::Io)?
            .map_err(|_| Failure::Io)
    })
}

fn arm(
    run: &Run<'_>,
    input: &Workload,
    candidate: Candidate,
    protected: bool,
) -> Result<Observation> {
    disposable_owned(|path, private, identity| {
        private.create_dir(STORE)?;
        let job = Job {
            condition: run.condition,
            candidate,
            protected,
            seed: run.seed,
            input: input.input_sha256,
            device: identity.0,
            inode: identity.1,
        };
        let (reader, mut writer) = io::pipe()?;
        send_job(&mut writer, &job)?;
        let protection = if protected {
            provision(&mut writer)?
        } else {
            Protection::Diagnostic
        };
        drop(writer);
        let private = if let Some(command) = run.eviction {
            let mut disk = Disk::create(&path.join(STORE), candidate, protection)?;
            runner::prepare(input, &mut disk, run.condition.phase)?;
            disk.finish_phase()?;
            drop(disk);
            check_interrupt()?;
            eprintln!("cold-cache candidate={candidate:?} protected={protected}");
            cache::reset(path, private, identity, command)?
        } else {
            drop(protection);
            private
        };
        private.recheck().map_err(|_| Failure::Protection)?;
        launch(path, reader)
    })
}

fn message(failure: Failure) -> &'static str {
    match failure {
        Failure::Interrupted => "storage trial interrupted",
        Failure::UnverifiedCache => {
            "cold cache not verified: require a successful eviction and physical directory and data reads"
        }
        Failure::Protection => {
            "storage trial requires private, local ext4 or APFS storage and working protection"
        }
        Failure::CountersUnavailable => "cannot collect the required build or host metadata",
        _ => "storage trial failed; inspect the reported failure codes",
    }
}

fn setup(machine: u32, args: &[String]) -> std::result::Result<Evidence, &'static str> {
    for signal in [SIGINT, SIGTERM, SIGHUP, SIGQUIT] {
        signal_hook::flag::register(signal, &INTERRUPTED)
            .map_err(|_| "cannot supervise trial cleanup")?;
    }
    let build = environment::build(args).map_err(message)?;
    let host = disposable(|path, _| environment::host(machine, path)).map_err(message)?;
    Ok(Evidence {
        schema_version: 1,
        build,
        machines: vec![Machine {
            host,
            safety: vec![],
            series: vec![],
        }],
    })
}

pub fn safety(machine: u32, args: &[String]) -> std::result::Result<(), &'static str> {
    let mut evidence = setup(machine, args)?;
    let self_test = args.len() == 3;
    for candidate in Candidate::ALL {
        check_interrupt().map_err(message)?;
        evidence.machines[0]
            .safety
            .push(crate::engine::disk::safety::run(candidate, self_test));
    }
    let report = report::companion(evidence)?;
    crate::emit(&report)?;
    if report.evidence.machines[0]
        .safety
        .iter()
        .any(|s| (!self_test && !s.complete) || !s.failures.is_empty())
    {
        return Err("storage safety trial failed; inspect the reported failure codes");
    }
    Ok(())
}

pub fn run(run: Run<'_>, args: &[String]) -> std::result::Result<(), &'static str> {
    let mut evidence = setup(run.machine, args)?;
    let input = Workload::generate(run.condition.case, run.seed);
    let mut series = Vec::new();
    let mut failure = None;
    for candidate in repetitions()[usize::from(run.seed - 1)].order {
        let mut observe = |protected| {
            let obs = arm(&run, &input, candidate, protected).unwrap_or_else(Observation::failed);
            if let Some(&error) = obs.failures.first() {
                failure.get_or_insert(error);
            }
            obs
        };
        let pair = Pair {
            seed: run.seed,
            input_sha256: input.input_sha256,
            protected: observe(true),
            diagnostic_control: observe(false),
        };
        series.push(Series {
            condition: run.condition,
            candidate,
            pairs: vec![pair],
        });
        check_interrupt().map_err(message)?;
    }
    evidence.machines[0].series = series;
    crate::emit(&report::companion(evidence)?)?;
    match failure {
        Some(error) => Err(message(error)),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "macos")]
    #[test]
    fn reopening_and_cleanup_reject_a_replacement_at_the_same_path() {
        use std::fs;
        use std::os::unix::fs::DirBuilderExt;

        let holding = tempfile::tempdir().unwrap();
        let mut replacement = None;
        let result = disposable_owned(|path, private, identity| {
            drop(private);
            drop(reopen_root(path, identity)?);
            fs::rename(path, holding.path().join("original"))?;
            fs::DirBuilder::new().mode(0o700).create(path)?;
            replacement = Some(path.to_owned());
            assert!(matches!(
                reopen_root(path, identity),
                Err(Failure::Protection)
            ));
            Ok(())
        });
        assert_eq!(result, Err(Failure::Protection));
        fs::remove_dir(replacement.unwrap()).unwrap();
    }

    #[test]
    fn restart_uses_the_original_disposable_key_and_errors_remove_all_files() {
        let mut location = None;
        let result = disposable(|root, private| {
            location = Some(root.to_owned());
            private.create_dir(STORE)?;
            let input = Workload::tiny();
            let (mut read, mut write) = io::pipe()?;
            let path = root.join(STORE);
            let mut disk = Disk::create(&path, Candidate::Sqlite, provision(&mut write)?)?;
            drop(write);
            runner::prepare(&input, &mut disk, Phase::Read)?;
            disk.finish_phase()?;
            drop(disk);
            let mut reopened = Disk::cold(&path, Candidate::Sqlite, unlock(&mut read)?, 1);
            assert_eq!(
                runner::measure(&input, &mut reopened, Phase::Read).failures,
                []
            );
            Err::<(), _>(Failure::UnverifiedCache)
        });
        if let Some(path) = location {
            assert_eq!(result, Err(Failure::UnverifiedCache));
            assert!(!path.exists());
        } else {
            assert_eq!(result, Err(Failure::Protection));
        }
    }
}
