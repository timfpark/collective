//! The two roles prepare independently, offline, then wait for an explicit
//! release. The automatic controller knows only the loopback commands.

#![cfg(any(target_os = "linux", target_os = "macos"))]

#[path = "../scoped_tls/binding.rs"]
pub mod binding;
#[path = "../scoped_loopback/conformance.rs"]
pub mod conformance;
#[path = "../scoped_loopback/edge.rs"]
pub mod edge;
mod exchange;
#[path = "../scoped_tls/fixture.rs"]
pub mod fixture;
mod preflight;
#[path = "../scoped_tls/tls.rs"]
pub mod tls;

use std::env;
use std::fs::Permissions;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use collective_transport::TransportError;
use serde::{Deserialize, Serialize};
use tempfile::TempDir;
use tokio::process::{Child, Command};

use self::exchange::Run;
use self::preflight::{Fingerprint, Permit, build, check_directory, publish, wait_for};
use TransportError::{Cancelled, Rejected, TimedOut};

type Result<T> = std::result::Result<T, TransportError>;
const LIFETIME: Duration = Duration::from_nanos(fixture::LIFETIME.as_nanos());

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Role {
    Responder,
    Reader,
}

impl Role {
    fn name(self) -> &'static str {
        match self {
            Self::Responder => "responder",
            Self::Reader => "reader",
        }
    }
}

pub async fn run() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let [command, directory] = args.as_slice() else {
        if args.len() == 1 && args[0] == "dry-run" {
            return dry_run(build()?).await;
        }
        eprintln!(
            "usage: r1 dry-run | (responder|reader|prepare-loopback|preflight|start-loopback|stop) DIR\n\
             separate supervised #234 only: r1 (lan-responder|lan-reader|lan-preflight) DIR"
        );
        return Err(Rejected);
    };
    let dir = Path::new(directory);
    check_directory(dir)?;
    let command = command.to_str().ok_or(Rejected)?;
    if command == "stop" {
        preflight::stop(dir)?;
        println!("R1 stop requested");
        return Ok(());
    }
    let build = build()?;
    match command {
        "lan-responder" | "lan-reader" | "lan-preflight" => {
            exchange::lan::run(command, dir, build).await?;
        }
        "prepare-loopback" => {
            Permit::prepare(dir, build)?;
            println!("R1 rehearsal permission created; offline only");
        }
        "preflight" => {
            Permit::preflight(dir, build)?;
            println!("R1 preflight passed; offline only");
        }
        "start-loopback" => release(dir, build)?,
        "responder" | "reader" => {
            let role = if command == "responder" {
                Role::Responder
            } else {
                Role::Reader
            };
            let mut run = Run::new(role);
            let outcome = bounded(dir, run.participate(dir, build)).await;
            run.finish(outcome)?;
        }
        _ => return Err(Rejected),
    }
    Ok(())
}

fn release(dir: &Path, build: Fingerprint) -> Result<()> {
    let permit = Permit::preflight(dir, build)?;
    publish(dir, "start", &permit)?;
    println!("R1 released: one loopback attempt, no retries");
    Ok(())
}

async fn bounded(dir: &Path, work: impl Future<Output = Result<()>>) -> Result<()> {
    bounded_for(dir, LIFETIME, work).await
}

async fn bounded_for(
    dir: &Path,
    lifetime: Duration,
    work: impl Future<Output = Result<()>>,
) -> Result<()> {
    tokio::select! {
        biased;
        signal = tokio::signal::ctrl_c() => {
            signal.map_err(|_| Rejected)?;
            preflight::stop(dir)?;
            Err(Cancelled)
        }
        stop = wait_for(dir, "stop") => stop.and(Err(Cancelled)),
        () = tokio::time::sleep(lifetime) => Err(TimedOut),
        result = work => result,
    }
}

fn spawn(role: Role, dir: &Path) -> Result<Child> {
    Command::new(env::current_exe().map_err(|_| Rejected)?)
        .arg(role.name())
        .arg(dir)
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| Rejected)
}

async fn exited(child: &mut Child) -> Result<()> {
    if !child.wait().await.map_err(|_| Rejected)?.success() {
        return Err(Rejected);
    }
    Ok(())
}

fn workspace() -> Result<TempDir> {
    let work = tempfile::Builder::new()
        .permissions(Permissions::from_mode(0o700))
        .tempdir()
        .map_err(|_| Rejected)?;
    check_directory(work.path())?;
    Ok(work)
}

async fn dry_run(build: Fingerprint) -> Result<()> {
    let work = workspace()?;
    let dir = work.path();
    let mut responder = spawn(Role::Responder, dir)?;
    let mut reader = match spawn(Role::Reader, dir) {
        Ok(reader) => reader,
        Err(error) => {
            responder.kill().await.map_err(|_| Rejected)?;
            return Err(error);
        }
    };
    let control = async {
        wait_for(dir, "responder").await?;
        wait_for(dir, "reader").await?;
        Permit::prepare(dir, build)?;
        release(dir, build)
    };
    let outcome = bounded(dir, async {
        tokio::try_join!(control, exited(&mut responder), exited(&mut reader))?;
        Ok(())
    })
    .await;
    if outcome.is_err() {
        preflight::stop(dir)?;
        for child in [&mut responder, &mut reader] {
            match tokio::time::timeout(Duration::from_secs(1), child.wait()).await {
                Ok(result) => {
                    result.map_err(|_| Rejected)?;
                }
                Err(_) => {
                    eprintln!("R1 forced child cleanup; hold");
                    child.kill().await.map_err(|_| Rejected)?;
                }
            }
        }
    }
    work.close().map_err(|_| Rejected)?;
    outcome?;
    println!("R1 loopback passed: both processes exited; temporary fixtures removed");
    Ok(())
}
