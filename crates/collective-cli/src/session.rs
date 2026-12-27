//! Foreground ownership (ADR 0019). The host and each provisional or
//! accepted role have separate volatile stores and cancellable task groups.

mod registry;
#[cfg(test)]
mod tests;

use std::io::{self, Write};
use std::path::Path;
use std::sync::Arc;

use collective_host::{Host, HostCapabilities, HostConfig};
use collective_runtime::{DeterministicRng, RngSource, TaskGroup};
use collective_storage::MemoryLocalStore;
use collective_tokio::{TokioClock, TokioTaskSpawner, os_rng_source};
use collective_transport::{PeerId, ReachabilityMode, RoutingPolicy, TransportRouter};
use tokio::runtime::{Builder, Handle};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::Mutex;

use crate::control::{Confirmation, Rejection, Reply, Request, Response};
use registry::Selection;

pub(super) const STORE_BYTES: u64 = 16 * 1024 * 1024;
const STATUS: u8 = 1;
const STOP: u8 = 2;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Role {
    Reader = 1,
    Share = 2,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Owner {
    Host,
    Standalone(Role),
}

impl Owner {
    fn tag(self) -> u8 {
        match self {
            Self::Host => 0,
            Self::Standalone(role) => role as u8,
        }
    }
}

pub(super) enum Operation<'a> {
    Start(Owner, &'a [u8]),
    Status,
    Stop,
}

#[derive(Debug)]
pub(super) enum Error {
    Unknown,
    Conflict,
    Interrupted,
    Failed,
}

impl From<io::Error> for Error {
    fn from(_: io::Error) -> Self {
        Self::Unknown
    }
}

fn accepted(reply: Reply) -> Result<(), Error> {
    match reply {
        Ok(bytes) if bytes.is_empty() => Ok(()),
        Err(Rejection::Conflict) => Err(Error::Conflict),
        Err(Rejection::Failed) => Err(Error::Failed),
        _ => Err(Error::Unknown),
    }
}

pub(super) fn run(operation: Operation<'_>) -> Result<Option<String>, Error> {
    // One location per effective account, independent of the invoking
    // shell's working directory, HOME, TMPDIR or other configuration.
    #[cfg(target_os = "linux")]
    let parent = Path::new("/tmp");
    #[cfg(target_os = "macos")]
    let parent = Path::new("/private/tmp");
    let root = parent.join(format!(
        "collective-{}",
        rustix::process::geteuid().as_raw()
    ));
    // No peer workflows are installed yet. An IPC message alone cannot
    // stand in for a verified join or consent to serve a snapshot.
    run_in(&root, operation, async |_, _, _| {
        Err(Rejection::Unsupported)
    })
}

struct Interrupt {
    interrupt: Signal,
    terminate: Signal,
    hangup: Signal,
}

impl Interrupt {
    fn install() -> io::Result<Self> {
        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
            hangup: signal(SignalKind::hangup())?,
        })
    }

    async fn received(&mut self) {
        tokio::select! {
            _ = self.interrupt.recv() => {}
            _ = self.terminate.recv() => {}
            _ = self.hangup.recv() => {}
        }
    }
}

/// `prepare` must validate the entire operation and use only the proposed
/// role's resources. Return a byte count, never the contents, for activity.
fn run_in(
    root: &Path,
    operation: Operation<'_>,
    prepare: impl AsyncFn(Role, &[u8], &Host) -> Result<u64, Rejection>,
) -> Result<Option<String>, Error> {
    Builder::new_current_thread().enable_all().build()?.block_on(async {
        let mut interrupt = Interrupt::install()?;
        let selection = tokio::select! {
            biased;
            () = interrupt.received() => return Err(Error::Interrupted),
            result = registry::select(root, operation) => result?,
        };
        let (server, owner, input) = match selection {
            Selection::Output(output) => return Ok(Some(output)),
            Selection::Prepared(client) => {
                // Past this point we must await the outcome or report
                // uncertainty, not mistake a late interrupt for cancellation.
                accepted(client.commit().await?)?;
                return Ok(None);
            }
            Selection::Own(server, owner, input) => (server, owner, input),
        };

        let sessions = Sessions::new(owner, prepare)?;
        let result = tokio::select! {
            biased;
            () = interrupt.received() => Err(Error::Interrupted),
            Err(error) = sessions.start(input) => Err(error),
            result = server.serve(async |request| sessions.handle(request).await) => result.map_err(Error::from),
        };
        let count = sessions.shutdown().await;
        server.close()?;
        writeln!(io::stderr(), "Connections closed. Sessions discarded: {count}.")?;
        result?.acknowledge().await?;
        Ok(None)
    })
}

fn engine(parent: Option<&Host>) -> Result<Host, Error> {
    let clock = Arc::new(TokioClock::new());
    let rng = Arc::new(os_rng_source().map_err(|_| Error::Failed)?);
    let id = PeerId::from_u64(rng.substream("preview").next_u64());
    let tasks = match parent {
        Some(host) => host.tasks().child_group(),
        None => TaskGroup::new(Arc::new(TokioTaskSpawner::new(Handle::current()))),
    };
    let transport = TransportRouter::new(
        RoutingPolicy::new([]),
        ReachabilityMode::NatRestricted,
        clock.clone(),
    );
    Ok(Host::new(
        HostConfig::new(id).with_pin_published_roots(false),
        HostCapabilities::new(
            clock,
            rng,
            tasks,
            Arc::new(transport),
            Arc::new(MemoryLocalStore::new(STORE_BYTES)),
        ),
    ))
}

type Slot = Mutex<Option<Host>>;

struct Sessions<F> {
    owner: Owner,
    foreground: Option<Host>,
    reader: Slot,
    share: Slot,
    prepare: F,
}

impl<F: AsyncFn(Role, &[u8], &Host) -> Result<u64, Rejection>> Sessions<F> {
    fn new(owner: Owner, prepare: F) -> Result<Self, Error> {
        let foreground = if owner == Owner::Host {
            let host = engine(None)?;
            host.start().map_err(|_| Error::Failed)?;
            writeln!(
                io::stderr(),
                "DRAFT PUBLIC | Foreground host. Ctrl-C here or collective stop to exit.\n\
                 Control: this account only | Donated: 0 B | Announcing: no\n\
                 Peer listener: none | Serving: nothing"
            )?;
            Some(host)
        } else {
            None
        };
        Ok(Self {
            owner,
            foreground,
            reader: Slot::default(),
            share: Slot::default(),
            prepare,
        })
    }

    async fn start(&self, input: &[u8]) -> Result<(), Error> {
        if let Owner::Standalone(role) = self.owner {
            accepted(self.activate(role, input, None).await?)?;
        }
        Ok(())
    }

    async fn handle(&self, request: Request<'_>) -> io::Result<Response> {
        let reply = match request {
            Request::Command(STATUS, []) => Ok(vec![
                self.owner.tag(),
                slot_status(&self.reader),
                slot_status(&self.share),
            ]),
            Request::Command(STOP, [owner]) if *owner == self.owner.tag() => {
                return Ok(Response::Stop);
            }
            Request::Command(STATUS | STOP, _) => Err(Rejection::Malformed),
            Request::Stage(op, input, confirm) if self.owner == Owner::Host => {
                let role = match op {
                    1 => Role::Reader,
                    2 => Role::Share,
                    _ => return Ok(Response::Reply(Err(Rejection::Unsupported))),
                };
                self.activate(role, input, Some(confirm)).await?
            }
            _ => Err(Rejection::Unsupported),
        };
        Ok(Response::Reply(reply))
    }

    async fn activate(
        &self,
        role: Role,
        input: &[u8],
        confirm: Option<Confirmation<'_>>,
    ) -> io::Result<Reply> {
        let work = async {
            let slot = match role {
                Role::Reader => &self.reader,
                Role::Share => &self.share,
            };
            // Reserve before doing any work. Cancellation releases the
            // reservation and drops just this operation's task group.
            let guard = slot.try_lock().map_err(|_| Rejection::Conflict)?;
            if guard.is_some() {
                return Err(Rejection::Conflict);
            }
            let session = engine(self.foreground.as_ref()).map_err(|_| Rejection::Failed)?;
            let bytes = (self.prepare)(role, input, &session).await?;
            Ok((guard, session, bytes))
        };
        let prepared = match confirm {
            Some(confirm) => confirm.run(work).await?,
            None => work.await,
        };
        let (mut guard, session, bytes) = match prepared {
            Ok(session) => session,
            Err(error) => return Ok(Err(error)),
        };
        let notice = match role {
            Role::Reader => "Reader joined: 1 reader",
            Role::Share => "Sharing confirmed: 1 snapshot",
        };
        writeln!(io::stderr(), "{notice} | Transferred: {bytes} B")?;
        *guard = Some(session);
        Ok(Ok(vec![]))
    }

    async fn shutdown(self) -> usize {
        let roles = [self.reader.into_inner(), self.share.into_inner()];
        let count = roles.iter().flatten().count();
        for host in roles.into_iter().flatten().chain(self.foreground) {
            host.shutdown();
            host.wait_idle().await;
        }
        count
    }
}

fn slot_status(slot: &Slot) -> u8 {
    match slot.try_lock() {
        Ok(guard) => u8::from(guard.is_some()),
        Err(_) => 2, // Preparing, not yet active.
    }
}
