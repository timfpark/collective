//! ADR 0025/0026 acceptance. Shared by the small integration regression
//! and the opt-in example. No account path, provider or input from a user.

#![cfg(any(target_os = "linux", target_os = "macos"))]

mod access;
mod account;
mod disk;
mod doubles;
mod process;
mod scan;
mod tamper;
mod trace;

use std::collections::BTreeSet;
use std::io;

use collective_storage::{LocalStoreError, ProtectionError};
use collective_storage_fs::parity_harness::{Effect, Point, engine_version};
use serde::Serialize;
use serde_json::json;
use signal_hook::consts::{SIGHUP, SIGINT, SIGQUIT, SIGTERM};

use disk::{Action, Fixture};
pub use process::{WORKER, worker};
use scan::Scanner;
use trace::Trace;

type Result<T = (), E = Failure> = std::result::Result<T, E>;

// Only fixed diagnostics may escape the harness, including on a failed scan.
#[derive(Debug)]
pub enum Failure {
    Check(&'static str),
    Cut(Point, usize, Box<Failure>),
    Io(io::ErrorKind),
    Protection(ProtectionError),
    Interrupted,
}

impl From<LocalStoreError> for Failure {
    fn from(error: LocalStoreError) -> Self {
        match error {
            LocalStoreError::Protection(reason) => Self::Protection(reason),
            LocalStoreError::Busy => Self::Check("unexpected contention"),
            LocalStoreError::CapacityExceeded { .. } => Self::Check("unexpected capacity refusal"),
            LocalStoreError::CorruptLocalData(_) => Self::Check("unexpected corruption"),
            LocalStoreError::Io(_) => Self::Check("store I/O"),
            LocalStoreError::OutcomeUnknown => Self::Check("unexpected uncertainty"),
            LocalStoreError::Pinned(_) => Self::Check("unexpected retention"),
            LocalStoreError::UnavailableLocally => Self::Check("missing retained object"),
        }
    }
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self::Io(error.kind())
    }
}

impl From<collective_object::ObjectError> for Failure {
    fn from(_: collective_object::ObjectError) -> Self {
        Self::Check("public v1 verification")
    }
}

impl From<collective_sim::SimError> for Failure {
    fn from(_: collective_sim::SimError) -> Self {
        Self::Check("simulated host lifecycle")
    }
}

fn require(condition: bool, reason: &'static str) -> Result {
    if !condition {
        return Err(Failure::Check(reason));
    }
    Ok(())
}

#[derive(Default, Serialize)]
struct Cuts {
    named: usize,
    positions: usize,
    io: usize,
    full: usize,
    exits: usize,
    sigkill: usize,
}

async fn barriers(
    fixture: &Fixture,
    trace: &Trace,
    scanner: &mut Scanner,
    exhaustive: bool,
) -> Result<Cuts> {
    use Point::*;
    let mut cuts = Cuts::default();
    let mut covered = BTreeSet::new();
    for action in [
        Action::Flush,
        Action::Recover,
        Action::Sweep,
        Action::Create,
    ] {
        for plan in fixture.plans.iter().filter(|plan| plan.action == action) {
            cuts.positions += plan.points.len();
            for (index, &point) in plan.points.iter().enumerate() {
                // Default: every named cut, both marker installs, and both
                // recovery decisions. Exhaustive: every repeated occurrence.
                let first = covered.insert(point);
                let repeat = match action {
                    Action::Flush => true,
                    Action::Recover => {
                        matches!(point, AfterReplay | BeforeRecoveryMarker | AfterCopyWrite)
                    }
                    Action::Sweep => matches!(point, BeforeCommit | AfterCommit),
                    Action::Create => matches!(point, BeforeRename | AfterRename),
                };
                if !exhaustive && !first && !repeat {
                    continue;
                }
                let at = |error| Failure::Cut(point, index, Box::new(error));
                if point != Acknowledged {
                    disk::inject(plan, index, Effect::Io, fixture, trace, scanner)
                        .await
                        .map_err(at)?;
                    cuts.io += 1;
                    if exhaustive
                        || matches!(
                            point,
                            AfterRows | BeforeCommit | AfterCommit | BeforeCopyWrite | VacuumPage
                        )
                    {
                        disk::inject(plan, index, Effect::Full, fixture, trace, scanner)
                            .await
                            .map_err(at)?;
                        cuts.full += 1;
                    }
                }
                process::interrupt(plan, index, false, fixture, trace, scanner)
                    .await
                    .map_err(at)?;
                cuts.exits += 1;
                if first
                    && matches!(
                        point,
                        BeforeCommit | AfterCommit | AfterReplay | VacuumPage | Acknowledged
                    )
                {
                    process::interrupt(plan, index, true, fixture, trace, scanner)
                        .await
                        .map_err(at)?;
                    cuts.sigkill += 1;
                }
            }
        }
    }
    cuts.named = covered.len();
    require(
        cuts.named == Acknowledged as usize + 1,
        "incomplete barrier coverage",
    )?;
    Ok(cuts)
}

pub async fn run(exhaustive: bool) -> Result<serde_json::Value> {
    for signal in [SIGINT, SIGTERM, SIGHUP, SIGQUIT] {
        signal_hook::flag::register(signal, &account::INTERRUPTED)?;
    }
    let trace = Trace::new()?;
    doubles::memory(&trace).await?;
    doubles::simulation(&trace).await?;
    let model_only_cuts = doubles::generations(&trace).await?;
    let mut scanner = Scanner::new(&trace)?;
    let fixture = Fixture::record(&trace, &mut scanner).await?;
    disk::regression(&fixture, &trace, &mut scanner).await?;
    let reservation = access::capacity(&mut scanner).await?;
    tamper::independent(&fixture, &trace, &mut scanner).await?;
    let tamper_cases = tamper::matrix(&fixture, &trace, &mut scanner).await?;
    let key_faults = process::owners(&fixture, &trace, &mut scanner).await?;
    let cuts = barriers(&fixture, &trace, &mut scanner, exhaustive).await?;
    account::check_interrupt()?;
    Ok(json!({
        "status": "passed", "fixture": "synthetic-public-v1", "seed": trace::SEED,
        "mode": if exhaustive { "exhaustive" } else { "default" },
        "host": [std::env::consts::OS, std::env::consts::ARCH, fixture.filesystem],
        "build": if cfg!(debug_assertions) { "debug" } else { "release" },
        "sqlite": engine_version(), "custody": "disposable",
        "models": ["protected-memory", "simulated-restart", "sqlite-wal"], "memory_generation_cuts": model_only_cuts,
        "logical_limit": trace.budget, "disk_limit": account::DISK, "creation_reservation": reservation,
        "cuts": cuts, "key_faults": key_faults, "competing_owners": 2, "independent_stores": 2,
        "tamper_rejections": tamper_cases, "scans": scanner.counts,
        "violations": [],
        "not_tested": ["OS custody", "hardware power loss", "independent audit"]
    }))
}

#[tokio::test]
async fn seeded_contract_and_crashes() -> Result {
    let trace = Trace::new()?;
    doubles::memory(&trace).await?;
    doubles::simulation(&trace).await
}

#[cfg(test)]
async fn disk_supported() -> Result<bool> {
    #[cfg(target_os = "linux")]
    {
        use nix::sys::statfs;
        let mount = statfs::statfs(std::env::temp_dir().as_path()).map_err(io::Error::from)?;
        if matches!(
            mount.filesystem_type(),
            statfs::OVERLAYFS_SUPER_MAGIC | statfs::TMPFS_MAGIC
        ) {
            let outcome = account::disposable(async |_| Ok(())).await;
            require(
                matches!(outcome, Err(Failure::Io(io::ErrorKind::Unsupported))),
                "virtual filesystem accepted as disk evidence",
            )?;
            return Ok(false);
        }
    }
    Ok(true)
}

#[tokio::test]
async fn disk_regression_or_explicit_mount_refusal() -> Result {
    let trace = Trace::new()?;
    let mut scanner = scan::Scanner::new(&trace)?;
    if !disk_supported().await? {
        return Ok(());
    }
    let fixture = disk::Fixture::record(&trace, &mut scanner).await?;
    disk::regression(&fixture, &trace, &mut scanner).await?;
    tamper::missing_pin(&fixture, &trace, &mut scanner).await
}
