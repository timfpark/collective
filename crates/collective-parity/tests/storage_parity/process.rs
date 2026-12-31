//! Only fixed worker or test flags cross argv. A private, unnamed socket pair on
//! stdin carries control and the guarded synthetic item in either direction.
//! The example's output streams must stay empty, including for deliberate exits.

#[cfg(test)]
mod catalog;

use std::io::{self, Read, Write};
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use collective_storage::{LocalStore, LocalStoreError};
use collective_storage_fs::parity_harness::{DisposableProvider, EXIT, Effect, Event, observe};
use serde::{Deserialize, Serialize};

use super::account::{Account, check_interrupt, disposable};
use super::disk::{self, Action, Fixture, Plan};
use super::scan::Scanner;
use super::trace::{Trace, Version::Edited};
use super::{Failure, Result, access, require};

pub const WORKER: &str = "__storage_parity_worker";
const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Serialize, Deserialize, Clone, Copy)]
enum Job {
    Race,
    Access,
    #[cfg(test)]
    Catalog(catalog::Task),
    Interrupt {
        action: Action,
        index: usize,
        kill: bool,
    },
}

impl Job {
    fn relative_dir(self) -> &'static str {
        match self {
            #[cfg(test)]
            Self::Catalog(task) => task.relative_dir(),
            _ => "",
        }
    }
}

fn byte(stream: &mut UnixStream) -> Result<u8> {
    let mut value = [0];
    stream.read_exact(&mut value)?;
    Ok(value[0])
}

fn configure(socket: &UnixStream) -> Result {
    require(
        socket.local_addr()?.is_unnamed() && socket.peer_addr()?.is_unnamed(),
        "expected a private worker channel",
    )?;
    socket.set_read_timeout(Some(TIMEOUT))?;
    socket.set_write_timeout(Some(TIMEOUT))?;
    Ok(())
}

pub async fn worker() -> Result {
    let mut pipe = UnixStream::from(io::stdin().as_fd().try_clone_to_owned()?);
    configure(&pipe)?;
    let mut request = vec![0; usize::from(byte(&mut pipe)?)];
    pipe.read_exact(&mut request)?;
    let (device, inode, job): (u64, u64, Job) =
        serde_json::from_slice(&request).map_err(|_| Failure::Check("invalid worker request"))?;
    let account = Account::worker(device, inode, job.relative_dir())?;
    let keys = if matches!(
        job,
        Job::Interrupt {
            action: Action::Create,
            ..
        }
    ) {
        DisposableProvider::default()
    } else {
        DisposableProvider::receive(&mut pipe)?
    };
    let trace = Trace::new()?;
    match job {
        #[cfg(test)]
        Job::Catalog(task) => task.run(&account, &keys, &trace, pipe).await?,
        Job::Access => {
            let count = access::key_faults(&account, &keys, &trace).await?;
            pipe.write_all(&[count])?;
        }
        Job::Race => {
            pipe.write_all(b"R")?;
            require(byte(&mut pipe)? == b'+', "missing race start")?;
            let owner = match account.open(&keys) {
                Ok(owner) => Some(owner),
                Err(LocalStoreError::Busy) => {
                    require(
                        account.create(&keys, &trace).err() == Some(LocalStoreError::Busy)
                            && keys.attempts() == (0, 0),
                        "contender reached custody",
                    )?;
                    None
                }
                Err(error) => return Err(error.into()),
            };
            pipe.write_all(if owner.is_some() { b"H" } else { b"B" })?;
            require(byte(&mut pipe)? == b'+', "missing race result")?;
            if let Some(store) = owner {
                trace.edit(&store).await?;
                store.flush().await?;
            }
        }
        Job::Interrupt {
            action,
            index,
            kill,
        } => {
            let mut owner = disk::prepare(action, &account, &keys, &trace).await?;
            let provider = keys.clone();
            let mut sequence = Vec::new();
            let mut hashes = Vec::new();
            let guard = observe(move |event| {
                if let Event::CiphertextHash(hash) = event {
                    hashes.push(hash);
                }
                if let Event::Barrier(point) = event {
                    sequence.push(point as u8);
                    if sequence.len() == index + 1 {
                        pipe.write_all(&sequence).expect("barrier notification");
                        pipe.write_all(&[u8::try_from(hashes.len()).expect("bounded test trace")])
                            .expect("hash count");
                        pipe.write_all(hashes.as_flattened())
                            .expect("ciphertext canaries");
                        if action == Action::Create {
                            let created = provider.attempts().0 != 0;
                            pipe.write_all(&[u8::from(created)])
                                .expect("creation state");
                            if created {
                                provider.send(&mut pipe).expect("disposable item handoff");
                            }
                        }
                        if kill {
                            // An EOF, timeout or normal return is not a confirmed kill.
                            let _ = byte(&mut pipe);
                            std::process::exit(1);
                        }
                        return Some(Effect::Exit);
                    }
                }
                None
            });
            disk::execute(action, &account, &keys, &trace, &mut owner).await?;
            drop(guard);
            return Err(Failure::Check("child missed cut"));
        }
    }
    Ok(())
}

struct Worker {
    child: Child,
    pipe: UnixStream,
}

impl Drop for Worker {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

impl Worker {
    fn start(account: &Account, keys: &DisposableProvider, job: Job) -> Result<Self> {
        check_interrupt()?;
        let meta = account.path.metadata()?;
        let request = serde_json::to_vec(&(meta.dev(), meta.ino(), job))
            .map_err(|_| Failure::Check("worker request"))?;
        let length =
            u8::try_from(request.len()).map_err(|_| Failure::Check("worker request size"))?;
        let (pipe, other) = UnixStream::pair()?;
        configure(&pipe)?;
        let mut command = Command::new(std::env::current_exe()?);
        match job {
            #[cfg(test)]
            Job::Catalog(_) => {
                let (_, module) = module_path!().split_once("::").expect("process module");
                command
                    .arg("--exact")
                    .arg(format!("{module}::catalog::child"))
                    .arg("--ignored")
                    .stdout(Stdio::null());
            }
            _ => {
                command.arg(WORKER).stdout(Stdio::piped());
                require(
                    command.get_args().eq([WORKER]),
                    "unexpected worker argument",
                )?;
            }
        }
        command
            .current_dir(account.path.join(job.relative_dir()))
            .stdin(Stdio::from(OwnedFd::from(other)))
            .stderr(Stdio::piped());
        let mut owner = Self {
            child: command.spawn()?,
            pipe,
        };
        owner.pipe.write_all(&[length])?;
        owner.pipe.write_all(&request)?;
        if !matches!(
            job,
            Job::Interrupt {
                action: Action::Create,
                ..
            }
        ) {
            keys.send(&mut owner.pipe)?;
        }
        Ok(owner)
    }

    fn finish(mut self, expected: Option<i32>) -> Result {
        if expected.is_none() {
            require(self.child.try_wait()?.is_none(), "child died before kill")?;
            self.child.kill()?;
        }
        let start = Instant::now();
        let status = loop {
            if let Some(status) = self.child.try_wait()? {
                break status;
            }
            check_interrupt()?;
            require(start.elapsed() < TIMEOUT, "worker timeout")?;
            std::thread::sleep(Duration::from_millis(2));
        };
        if let Some(mut out) = self.child.stdout.take() {
            require(out.read(&mut [0])? == 0, "worker produced output")?;
        }
        require(
            self.child.stderr.take().expect("stderr").read(&mut [0])? == 0,
            "worker produced diagnostics",
        )?;
        require(
            match expected {
                None => status.signal() == Some(nix::libc::SIGKILL),
                Some(code) => status.code() == Some(code),
            },
            "wrong child termination",
        )
    }
}

pub async fn owners(fixture: &Fixture, trace: &Trace, scanner: &mut Scanner) -> Result<u8> {
    disposable(async |account| {
        fixture.first.restore(account)?;
        let mut a = Worker::start(account, &fixture.keys, Job::Race)?;
        let mut b = Worker::start(account, &fixture.keys, Job::Race)?;
        require(
            byte(&mut a.pipe)? == b'R' && byte(&mut b.pipe)? == b'R',
            "race readiness",
        )?;
        a.pipe.write_all(b"+")?;
        b.pipe.write_all(b"+")?;
        require(
            matches!(
                (byte(&mut a.pipe)?, byte(&mut b.pipe)?),
                (b'H', b'B') | (b'B', b'H')
            ),
            "expected exactly one owner",
        )?;
        a.pipe.write_all(b"+")?;
        b.pipe.write_all(b"+")?;
        a.finish(Some(0))?;
        b.finish(Some(0))?;
        scanner.scan(&account.capture()?)?;
        account.verify(&fixture.keys, trace, Edited).await
    })
    .await?;
    disposable(async |account| {
        fixture.first.restore(account)?;
        let mut child = Worker::start(account, &fixture.keys, Job::Access)?;
        let count = byte(&mut child.pipe)?;
        child.finish(Some(0))?;
        scanner.scan(&account.capture()?)?;
        account.verify(&fixture.keys, trace, Edited).await?;
        Ok(count)
    })
    .await
}

pub async fn interrupt(
    plan: &Plan,
    index: usize,
    kill: bool,
    fixture: &Fixture,
    trace: &Trace,
    scanner: &mut Scanner,
) -> Result {
    disposable(async |account| {
        let mut keys = plan.setup(account, &fixture.keys)?;
        let mut worker = Worker::start(
            account,
            &keys,
            Job::Interrupt {
                action: plan.action,
                index,
                kill,
            },
        )?;
        let mut observed = vec![0; index + 1];
        worker.pipe.read_exact(&mut observed)?;
        require(
            observed
                .into_iter()
                .eq(plan.points[..=index].iter().map(|p| *p as u8)),
            "child followed a different barrier trace",
        )?;
        for _ in 0..byte(&mut worker.pipe)? {
            let mut hash = [0; 32];
            worker.pipe.read_exact(&mut hash)?;
            scanner.ciphertext(&hash)?;
        }
        if plan.action == Action::Create {
            match byte(&mut worker.pipe)? {
                0 => {}
                1 => {
                    keys = DisposableProvider::receive(&mut worker.pipe)?;
                    scanner.add_all(keys.fingerprints()?);
                }
                _ => return Err(Failure::Check("invalid creation result")),
            }
        }
        worker.finish((!kill).then_some(EXIT))?;
        scanner.scan(&account.capture()?)?;
        plan.recover(index, account, &keys, trace).await
    })
    .await
}
