//! Foreground ownership (ADRs 0019 and 0028). Each join has a distinct
//! route and task group. Only the reader cache is shared across joins.

mod cache;
mod open;
mod prompt;
mod reader;
mod readers;
mod registry;
mod share;
mod status;
#[cfg(test)]
mod tests;

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use collective_host::{CachePolicy, Host, HostCapabilities, HostConfig};
use collective_http::{HttpPeerTransport, LoopbackTcpDialer};
use collective_runtime::{DeterministicRng, DurationNs, RngSource, TaskGroup};
use collective_storage::MemoryLocalStore;
use collective_tokio::{TokioClock, TokioTaskSpawner, os_rng_source};
use collective_transport::{
    EndpointDescriptor, PeerId, ReachabilityMode, RoutingPolicy, TransportKind, TransportRouter,
};
use tokio::runtime::{Builder, Handle};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::{Notify, RwLock, RwLockWriteGuard};

use crate::control::{Confirmation, Rejection, Reply, Request, Response};
use crate::link::PublicLink;
pub(super) use reader::Action;
use readers::Readers;
use registry::Selection;
#[cfg(test)]
pub(super) use registry::account_lock;
use status::Status;

pub(super) const STORE_BYTES: u64 = 16 * 1024 * 1024;
const STATUS: u8 = 1;
const STOP: u8 = 2;
const READER_ACTION: u8 = 3;
const UNSERVE: u8 = 4;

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
    Join(PublicLink),
    OneShot(PublicLink, String),
    Reader(Action),
    Serve(PathBuf),
    Unserve,
    Status,
    Stop { recover_stale: bool },
}

#[derive(Debug)]
pub(super) enum Error {
    Unknown,
    Interrupted,
    Input,
    Import,
    Declined,
    Output,
    ReaderPrompt,
    Rejected(Rejection),
}

impl From<io::Error> for Error {
    fn from(_: io::Error) -> Self {
        Self::Unknown
    }
}

impl From<Rejection> for Error {
    fn from(reason: Rejection) -> Self {
        Self::Rejected(reason)
    }
}

impl Error {
    pub(super) fn diagnostic(&self) -> (u8, &'static str) {
        match self {
            Self::Unknown => (1, "UNKNOWN: check the owning terminal"),
            Self::Interrupted => (130, "Interrupted."),
            Self::Input => (1, "Cannot read terminal input."),
            Self::Import => (
                1,
                "Cannot serve this directory; nothing shared. Check entries, permissions and size.",
            ),
            Self::Declined => (1, "Sharing declined. Nothing shared."),
            Self::Output => (1, "Cannot write output. Check the destination."),
            Self::ReaderPrompt => (
                1,
                "Ownership conflict. Use 'join <link>' at the owning reader> prompt.",
            ),
            Self::Rejected(reason) => reader::diagnostic(*reason),
        }
    }
}

pub(super) fn tor_only() -> bool {
    std::env::var_os("COLLECTIVE_TOR_ONLY").is_some()
}

pub(super) fn run(operation: Operation<'_>) -> Result<Option<Vec<u8>>, Error> {
    // Cargo builds the walkthrough's real binary without cfg(test). Pass the
    // override unchanged through the registry checks; never retry the default.
    #[cfg(debug_assertions)]
    if let Some(root) = std::env::var_os("COLLECTIVE_CONTROL_DIR") {
        return run_in(Path::new(&root), operation, Preview);
    }

    run_in(&registry::default_root()?, operation, Preview)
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

fn run_in(
    root: &Path,
    operation: Operation<'_>,
    handlers: impl Handlers,
) -> Result<Option<Vec<u8>>, Error> {
    Builder::new_current_thread().enable_all().build()?.block_on(async {
        let mut interrupt = Interrupt::install()?;
        let selection = tokio::select! {
            biased;
            () = interrupt.received() => return Err(Error::Interrupted),
            result = registry::select(root, &operation) => result?,
        };
        let (server, owner, input) = match selection {
            Selection::Output(output) => return Ok(Some(output)),
            Selection::Share(pending) => return pending.commit().await.map(Some),
            Selection::Open(client) => {
                return tokio::select! {
                    biased;
                    () = interrupt.received() => Err(Error::Interrupted),
                    result = open::run(&operation, client) => result.map(|()| None),
                };
            }
            Selection::Prepared(client, proposal) => {
                // Past this point we must await the outcome or report
                // uncertainty, not mistake a late interrupt for cancellation.
                let receipt = client.commit().await??;
                if let Operation::Join(link) = &operation {
                    if receipt.get(1..) != proposal.as_deref() {
                        return Err(Error::Unknown);
                    }
                    reader::report(link, &receipt, None)?;
                }
                return Ok(None);
            }
            Selection::Own(server, owner, input) => (server, owner, input),
        };

        let sessions = Sessions::new(owner, handlers)?;
        let result = tokio::select! {
            biased;
            () = interrupt.received() => Err(Error::Interrupted),
            result = sessions.start(root, &operation, &input) => result.map(|left| (None, left)),
            result = server.serve(async |request| sessions.handle(request).await) => result.map(|stop| (Some(stop), None)).map_err(Error::from),
        };
        let count = sessions.shutdown().await;
        server.close()?;
        writeln!(io::stderr(), "Connections closed. Sessions discarded: {count}.")?;
        let (stop, left) = result?;
        if let Some(stop) = stop {
            stop.acknowledge().await?;
        } else if let Some(alias) = left {
            writeln!(io::stderr(), "{}", reader::left(&alias))?;
        }
        Ok(None)
    })
}

fn engine(
    parent: Option<&Host>,
    link: Option<&PublicLink>,
    cache: Option<&cache::Cache>,
) -> Result<Host, Rejection> {
    let policy = match link {
        None => RoutingPolicy::new([]),
        Some(_) if tor_only() => return Err(Rejection::TorOnly),
        Some(_) => RoutingPolicy::direct_only(),
    };
    let clock = Arc::new(TokioClock::new());
    let rng = Arc::new(os_rng_source().map_err(|_| Rejection::Failed)?);
    let id = PeerId::from_u64(rng.substream("preview").next_u64());
    let tasks = match parent {
        Some(host) => host.tasks().child_group(),
        None => TaskGroup::new(Arc::new(TokioTaskSpawner::new(Handle::current()))),
    };
    let transport = TransportRouter::new(policy, ReachabilityMode::NatRestricted, clock.clone());
    let mut config = HostConfig::new(id).with_pin_published_roots(false);
    if let Some(link) = link {
        let peer = PeerId::from_static(b"snapshot-source");
        let connections = if cache.is_some() { readers::READS } else { 1 };
        transport
            .register_backend(Arc::new(HttpPeerTransport::new(
                LoopbackTcpDialer,
                clock.clone(),
                connections,
                connections,
            )))
            .map_err(|_| Rejection::Failed)?;
        transport.set_peer_endpoints(
            peer.clone(),
            vec![EndpointDescriptor::new(
                TransportKind::DirectTcp,
                link.peer().to_string(),
            )],
        );
        // Leave time for the local READY/COMMIT exchange within its deadline.
        config = config
            .with_known_peers([peer])
            .with_request_timeout(DurationNs::from_secs(1))
            .with_max_retries_per_peer(0);
    }
    let store = match cache {
        Some(cache) => {
            // Local lookup is shared, but automatic writes would bypass
            // staged join confirmation, eviction and reader accounting.
            config = config.with_cache_policy(CachePolicy::Disabled);
            cache.store.clone()
        }
        None => Arc::new(MemoryLocalStore::new(STORE_BYTES)),
    };
    Ok(Host::new(
        config,
        HostCapabilities::new(clock, rng, tasks, Arc::new(transport), store),
    ))
}

struct Share {
    host: Host,
    link: PublicLink,
}

trait Handlers {
    async fn verify_root(&self, host: &Host, root: &collective_object::Cid) -> Reply<reader::Root> {
        reader::verify_root(host, root).await
    }

    async fn prepare_share(&self, _: &[u8], _: Option<&Host>) -> Reply<(Share, u64)> {
        // Only the interactive offer can authorize a real share.
        Err(Rejection::Unsupported)
    }

    async fn read(
        &self,
        source: &mut reader::Source<'_>,
        reader: &reader::Joined,
        action: &Action,
    ) -> Response;
}

struct Preview;

impl Handlers for Preview {
    async fn read(
        &self,
        source: &mut reader::Source<'_>,
        reader: &reader::Joined,
        action: &Action,
    ) -> Response {
        match action {
            Action::List(target) => {
                let path = target.split_once('/').map_or("", |(_, path)| path);
                Response::Listing(reader.list(source, path).await)
            }
            Action::Open(target) => {
                let Some((_, path)) = target.split_once('/') else {
                    return Response::Reply(Err(Rejection::InvalidPath));
                };
                Response::File(open::read(source, &reader.root, path).await)
            }
            Action::Leave(_) => Response::Reply(Err(Rejection::Unavailable)),
        }
    }
}

type Slot = RwLock<Option<Share>>;

struct Sessions<F> {
    owner: Owner,
    foreground: Option<Host>,
    readers: Readers,
    share: Slot,
    withdraw: Notify,
    handlers: F,
}

impl<F: Handlers> Sessions<F> {
    fn new(owner: Owner, handlers: F) -> Result<Self, Error> {
        let foreground = if owner == Owner::Host {
            let host = engine(None, None, None)?;
            host.start().map_err(|_| Rejection::Failed)?;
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
            readers: Readers::new(STORE_BYTES),
            share: Slot::default(),
            withdraw: Notify::new(),
            handlers,
        })
    }

    async fn start(
        &self,
        root: &Path,
        operation: &Operation<'_>,
        input: &[u8],
    ) -> Result<Option<String>, Error> {
        if let Operation::Serve(path) = operation {
            self.serve(path).await?;
        } else if let Owner::Standalone(role) = self.owner {
            let receipt = self.activate(role, input, None).await??;
            if let Operation::Join(link) = operation {
                let status = Status::for_reader(root, self).await?;
                let (alias, first_file) = reader::report(link, &receipt, Some(status.share))?;
                return prompt::run(root, self, alias, first_file).await;
            }
        }
        std::future::pending().await
    }

    async fn handle(&self, request: Request<'_>) -> io::Result<Response> {
        let reply = match request {
            Request::Command(STATUS, []) => self.status().await,
            Request::Command(STOP, [owner]) if *owner == self.owner.tag() => {
                return Ok(Response::Stop);
            }
            Request::Command(UNSERVE, []) if self.owner == Owner::Host => self.unserve().await?,
            Request::Command(STATUS | STOP | UNSERVE, _) => Err(Rejection::Malformed),
            Request::Command(READER_ACTION, input) => match Action::decode(input) {
                Some(Action::Open(_)) | None => Err(Rejection::Malformed),
                Some(action) => return self.dispatch(&action).await,
            },
            Request::Open(input) => return self.open(input).await,
            Request::Stage(op, input, confirm) if self.owner == Owner::Host => {
                let role = match op {
                    1 => Role::Reader,
                    2 => Role::Share,
                    _ => return Ok(Response::Reply(Err(Rejection::Unsupported))),
                };
                self.activate(role, input, Some(confirm)).await?
            }
            Request::Offer(confirm) if self.owner == Owner::Host => tokio::select! {
                biased;
                () = self.withdraw.notified() => Err(Rejection::Conflict),
                reply = self.accept_share(confirm) => reply?,
            },
            _ => Err(Rejection::Unsupported),
        };
        Ok(Response::Reply(reply))
    }

    // Cancel work borrowing the slot before waiting for exclusive access.
    // Keep the reservation through teardown, without touching the other role.
    async fn clear(slot: &Slot, cancel: &Notify) -> bool {
        cancel.notify_waiters();
        let mut slot = slot.write().await;
        let Some(session) = slot.take() else {
            return false;
        };
        session.host.shutdown();
        session.host.wait_idle().await;
        true
    }

    async fn activate(
        &self,
        role: Role,
        input: &[u8],
        confirm: Option<Confirmation<'_>>,
    ) -> io::Result<Reply> {
        if role == Role::Reader {
            return self.join(input, confirm).await;
        }
        let work = async {
            let guard = Self::reserve(&self.share)?;
            let (session, bytes) = self
                .handlers
                .prepare_share(input, self.foreground.as_ref())
                .await?;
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
        if self.owner == Owner::Host {
            writeln!(
                io::stderr(),
                "Sharing confirmed: 1 snapshot | Transferred: {bytes} B"
            )?;
        }
        *guard = Some(session);
        Ok(Ok(Vec::new()))
    }

    // Cancellation releases just this role's reservation and provisional work.
    fn reserve(slot: &Slot) -> Result<RwLockWriteGuard<'_, Option<Share>>, Rejection> {
        let guard = slot.try_write().map_err(|_| Rejection::Conflict)?;
        if guard.is_some() {
            return Err(Rejection::Conflict);
        }
        Ok(guard)
    }

    async fn shutdown(self) -> usize {
        let share = self.share.into_inner();
        let count = self.readers.shutdown().await + usize::from(share.is_some());
        for host in share
            .into_iter()
            .map(|session| session.host)
            .chain(self.foreground)
        {
            host.shutdown();
            host.wait_idle().await;
        }
        count
    }
}

fn slot_status(slot: &Slot) -> u8 {
    match slot.try_read() {
        Ok(guard) => u8::from(guard.is_some()),
        Err(_) => 2, // Preparing, not yet active.
    }
}
