//! Foreground ownership (ADRs 0019, 0028 and 0039). Each join has a distinct
//! route and task group. The share catalog never uses the reader cache.

mod cache;
mod open;
mod prompt;
mod reader;
mod readers;
mod registry;
mod share;
mod status;
pub(crate) mod storage;
#[cfg(test)]
mod tests;
#[cfg(feature = "share-trial")]
pub(super) mod trial;

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use collective_host::{CachePolicy, Host, HostCapabilities, HostConfig};
use collective_http::HttpPeerTransport;
#[cfg(not(feature = "share-trial"))]
use collective_http::LoopbackTcpDialer;
use collective_runtime::{CancellationToken, DeterministicRng, DurationNs, RngSource, TaskGroup};
use collective_storage::MemoryLocalStore;
use collective_tokio::{TokioClock, TokioTaskSpawner, os_rng_source};
use collective_transport::{
    EndpointDescriptor, PeerId, ReachabilityMode, RoutingPolicy, TransportKind, TransportRouter,
};
use tokio::runtime::{Builder, Handle};
use tokio::signal::unix::{Signal, SignalKind, signal};
#[cfg(feature = "share-trial")]
use trial::Dialer as LoopbackTcpDialer;

use crate::control::{Confirmation, Rejection, Reply, Request, Response};
use crate::link::PublicLink;
pub(super) use reader::{Action, Join};
use readers::Readers;
#[cfg(feature = "membership-trial")]
pub(crate) use readers::trial as membership_trial;
use registry::Selection;
#[cfg(test)]
pub(super) use registry::account_lock;
use status::Status;

pub(super) const STORE_BYTES: u64 = 16 * 1024 * 1024;
const READER_ACTION: u8 = 3;
// Never interpret a single-share client's standalone UNSERVE (formerly
// STOP) as permission to shut down all of a new owner's grants.
const STATUS: u8 = 5;
const STOP: u8 = 6;
const UNSERVE: u8 = 7;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Role {
    Reader = 1,
    Share = 2,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Owner {
    Host,
    Standalone(Role),
    Storage,
}

impl Owner {
    fn tag(self) -> u8 {
        match self {
            Self::Host => 0,
            Self::Standalone(role) => role as u8,
            Self::Storage => 3,
        }
    }
}

pub(super) enum Operation<'a> {
    Start(Owner, &'a [u8]),
    Join(Join),
    OneShot(PublicLink, String),
    Aliases,
    Reader(Action),
    Serve { path: PathBuf, name: Option<String> },
    Shares,
    Link { name: String, explicit: bool },
    Unserve(Option<String>),
    Storage(Box<storage::Command>),
    Status,
    Stop { recover_stale: bool },
}

impl Operation<'_> {
    fn output(&self, bytes: &[u8], verbose: bool) -> Result<(), Error> {
        crate::write_stdout(bytes).map_err(|_| Error::Output)?;
        if verbose {
            match self {
                Self::Reader(Action::Leave(_)) => reader::leave_details()?,
                Self::Unserve(_) => writeln!(
                    io::stderr(),
                    "Withdrawal does not clear reader caches or recall copies."
                )?,
                Self::Stop { .. } => writeln!(
                    io::stderr(),
                    "Host, reader and share endpoints clear. No consent retained."
                )?,
                _ => {}
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(super) enum Error {
    Unknown,
    Interrupted,
    Input,
    Import,
    Declined {
        host: bool,
    },
    Output,
    ReaderPrompt,
    ShareConflict,
    NoShare,
    AmbiguousLink,
    NameRequired,
    WithdrawTarget,
    Storage(storage::Failure),
    StorageChange(storage::Failure, &'static str),
    Rejected(Rejection),
    Read {
        reason: Rejection,
        root: collective_object::Cid,
        network: bool,
    },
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

impl From<storage::Failure> for Error {
    fn from(failure: storage::Failure) -> Self {
        Self::Storage(failure)
    }
}

impl Error {
    pub(super) fn diagnostic(&self) -> (u8, &'static str) {
        match self {
            Self::Unknown => (
                1,
                "UNKNOWN: check the owning terminal. Run 'collective status' before retrying.",
            ),
            Self::Interrupted => (130, "Interrupted."),
            Self::Input => (1, "Cannot read terminal input."),
            Self::Import => (
                1,
                "Cannot share this directory; nothing shared by this request. Check entries, permissions and size.",
            ),
            Self::Declined { host: true } => (
                1,
                "Sharing declined. Nothing shared by this request. Foreground host still running.",
            ),
            Self::Declined { host: false } => (
                1,
                "Sharing declined. Nothing shared by this request. Other sessions unchanged.",
            ),
            Self::Output => (
                1,
                "Cannot write output. Check the destination and 'collective status'.",
            ),
            Self::ReaderPrompt => (
                1,
                "Ownership conflict. Use 'join <link>' or 'join --as <alias> <link>' at the owning reader> prompt.",
            ),
            Self::ShareConflict => (
                1,
                "Share name conflict. Choose another name with --as <name>. Check 'collective shares' and 'collective status'.",
            ),
            Self::NoShare => (1, "No active share. Run collective shares."),
            Self::AmbiguousLink => (
                1,
                "Name matches a share and a reader. Use 'collective link --share <name>' for the share.",
            ),
            Self::NameRequired => (
                1,
                "Name one share. Check 'collective shares' and 'collective status'. Nothing changed.",
            ),
            Self::WithdrawTarget => (
                1,
                "Share not found, changed or already closing. Check 'collective shares' and 'collective status'. Nothing changed.",
            ),
            Self::Storage(failure) | Self::StorageChange(failure, _) => (1, failure.message()),
            Self::Rejected(reason) | Self::Read { reason, .. } => reader::diagnostic(*reason),
        }
    }

    pub(super) fn report(&self, prompt: bool, verbose: bool) -> io::Result<u8> {
        let (code, message) = match self {
            Self::Rejected(Rejection::NotJoined) if prompt => (
                1,
                "Not joined. Use 'status' to check names or 'join <link>' to add a reader.",
            ),
            Self::Rejected(Rejection::AliasTaken) if prompt => (
                1,
                "Reader name already in use. Check 'status' and choose another name.",
            ),
            _ => self.diagnostic(),
        };
        let mut err = io::stderr().lock();
        if prompt {
            writeln!(err, "{message} (exit {code})")?;
        } else {
            writeln!(err, "{message}")?;
        }
        match self {
            Self::Storage(failure) => failure.details(&mut err)?,
            Self::StorageChange(failure, guidance) => {
                failure.details(&mut err)?;
                writeln!(err, "{guidance}")?;
            }
            Self::Read { root, network, .. } => {
                writeln!(err, "Edition: {root}\n{}", status::source(*network))?;
                if verbose {
                    writeln!(err, "Read incomplete. No file bytes written.")?;
                }
            }
            // A failed join or listing has no source receipt. Show the
            // network policy without claiming a specific object was fetched.
            Self::Rejected(_) if (3..=7).contains(&code) => writeln!(err, "{}", status::DIRECT)?,
            Self::Interrupted => {
                writeln!(err, "Check 'collective status' for remaining sessions.")?
            }
            Self::Unknown if verbose => writeln!(
                err,
                "Local control could not confirm the outcome. No automatic retry."
            )?,
            _ => {}
        }
        Ok(code)
    }
}

pub(super) fn tor_only() -> bool {
    std::env::var_os("COLLECTIVE_TOR_ONLY").is_some()
}

pub(super) fn run(mut operation: Operation<'_>, verbose: bool) -> Result<(), Error> {
    if let Operation::Storage(command) = &mut operation {
        command.require_terminal()?;
        command.capture_pipe()?;
    }
    // Cargo builds the walkthrough's real binary without cfg(test). Pass the
    // override unchanged through the registry checks; never retry the default.
    #[cfg(debug_assertions)]
    if let Some(root) = std::env::var_os("COLLECTIVE_CONTROL_DIR") {
        return run_in(Path::new(&root), operation, Preview, verbose);
    }

    run_in(&registry::default_root()?, operation, Preview, verbose)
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
    verbose: bool,
) -> Result<(), Error> {
    Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let mut interrupt = Interrupt::install()?;
            if let Operation::Storage(command) = operation {
                return storage::run(root, *command, &mut interrupt).await;
            }
            let selection = tokio::select! {
                biased;
                () = interrupt.received() => return Err(Error::Interrupted),
                result = registry::select(root, &operation, verbose) => result?,
            };
            let (server, owner, input) = match selection {
                Selection::Status(status) => {
                    return match &operation {
                        Operation::Aliases => status.readers.list(),
                        Operation::Shares => status.list_shares(verbose),
                        Operation::Link { name, explicit } => status.link(name, *explicit),
                        _ => status.output(verbose),
                    };
                }
                Selection::Output(bytes) => return operation.output(&bytes, verbose),
                Selection::Share(pending) => {
                    return operation.output(&pending.commit().await?, verbose);
                }
                Selection::Open(client) => {
                    return tokio::select! {
                        biased;
                        () = interrupt.received() => Err(Error::Interrupted),
                        result = open::run(&operation, client, verbose) => result,
                    };
                }
                Selection::Prepared(client, proposal) => {
                    // Past this point we must await the outcome or report
                    // uncertainty, not mistake a late interrupt for cancellation.
                    let receipt = client.commit().await??;
                    if let Operation::Join(join) = &operation {
                        if receipt.get(1..) != Some(proposal.as_slice()) {
                            return Err(Error::Unknown);
                        }
                        reader::report(join, &receipt, None, verbose)?;
                    }
                    return Ok(());
                }
                Selection::Own(server, owner, input) => (server, owner, input),
            };

            let sessions = Sessions::new(owner, handlers, verbose)?;
            let result = tokio::select! {
                biased;
                () = interrupt.received() => Ok(End::Interrupted),
                result = sessions.start(root, &operation, &input) => result,
                result = server.serve(async |request| sessions.handle(root, request).await) => {
                    result.map(End::Requested).map_err(Error::from)
                },
                // A lost client can retire the last reservation without
                // leaving a stream on which to acknowledge shutdown.
                () = sessions.share_owner_done.cancelled() => Ok(End::Eof),
            };
            let shared = sessions.shares.has_served();
            let count = sessions.shutdown().await;
            server.close()?;
            result?.report(root, owner, count?, shared, verbose).await
        })
}

enum End {
    Requested(crate::control::StopReply),
    Leave { alias: String, verbose: bool },
    Eof,
    Interrupted,
}

impl End {
    /// Report only after the owner's tasks and control endpoint are gone.
    async fn report(
        self,
        root: &Path,
        owner: Owner,
        count: usize,
        shared: bool,
        verbose: bool,
    ) -> Result<(), Error> {
        let ended = match owner {
            Owner::Host => "Foreground host ended. Its readers and shares are closed.",
            Owner::Storage => "Standalone storage closed.",
            Owner::Standalone(Role::Reader) => "Standalone reader ended.",
            Owner::Standalone(Role::Share) if !shared => "Standalone share ended. Nothing shared.",
            Owner::Standalone(Role::Share) => {
                "Standalone share ended. Others may still have copies."
            }
        };
        let interrupted = matches!(self, Self::Interrupted);
        match self {
            Self::Requested(stop) => {
                // The client holds the account gate and reports what survives.
                stop.acknowledge().await?;
                writeln!(io::stderr(), "{ended}")?;
            }
            Self::Leave { alias, verbose } => {
                let status = Status::after_exit(root).await?;
                writeln!(io::stderr(), "{}", status.left(&alias))?;
                if verbose {
                    reader::leave_details()?;
                }
            }
            Self::Interrupted if owner == Owner::Host => writeln!(io::stderr(), "{ended}")?,
            Self::Eof | Self::Interrupted => {
                let status = Status::after_exit(root).await?;
                writeln!(io::stderr(), "{ended} {}", status.remaining())?;
            }
        }
        if verbose {
            writeln!(
                io::stderr(),
                "Connections closed. Sessions discarded: {count}."
            )?;
        }
        if interrupted {
            return Err(Error::Interrupted);
        }
        Ok(())
    }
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

trait Handlers {
    async fn verify_root(&self, host: &Host, root: &collective_object::Cid) -> Reply<reader::Root> {
        reader::verify_root(host, root).await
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
            Action::Leave(_) | Action::Rename { .. } => {
                Response::Reply(Err(Rejection::Unavailable))
            }
        }
    }
}

struct Sessions<F> {
    owner: Owner,
    verbose: bool,
    foreground: Option<Host>,
    readers: Readers,
    shares: share::Catalog,
    share_owner_done: CancellationToken,
    storage: storage::Account,
    handlers: F,
}

impl<F: Handlers> Sessions<F> {
    fn new(owner: Owner, handlers: F, verbose: bool) -> Result<Self, Error> {
        let foreground = if owner == Owner::Host {
            let host = engine(None, None, None)?;
            host.start().map_err(|_| Rejection::Failed)?;
            writeln!(
                io::stderr(),
                "Foreground host running. Ctrl-C here or 'collective stop' ends all sessions.\n\
                 DRAFT PUBLIC | Donated: 0 B | Announcing: no\n\
                 Peer listener: none | Serving: nothing"
            )?;
            if verbose {
                writeln!(
                    io::stderr(),
                    "Control: this account only | {} reader slots | {} share slots | {STORE_BYTES} B cache limit",
                    readers::SLOTS,
                    share::SLOTS
                )?;
            }
            Some(host)
        } else {
            None
        };
        let shares = share::Catalog::new()?;
        let share_owner_done = CancellationToken::new();
        if owner == Owner::Standalone(Role::Share) {
            shares.close_on_empty(&share_owner_done);
        }
        Ok(Self {
            owner,
            verbose,
            foreground,
            readers: Readers::new(STORE_BYTES),
            shares,
            share_owner_done,
            storage: storage::Account::default(),
            handlers,
        })
    }

    async fn start(
        &self,
        root: &Path,
        operation: &Operation<'_>,
        input: &[u8],
    ) -> Result<End, Error> {
        if let Operation::Serve { path, name } = operation {
            self.serve(path, name.as_deref()).await?;
        } else if self.owner == Owner::Standalone(Role::Reader) {
            let receipt = self.join(input, None).await??;
            if let Operation::Join(join) = operation {
                let status = Status::for_reader(root, self).await?;
                let prompt = reader::Prompt {
                    share: status.shares.activity(),
                    at_root: true,
                };
                reader::report(join, &receipt, Some(prompt), self.verbose)?;
                return prompt::run(root, self).await;
            }
        }
        std::future::pending().await
    }

    async fn handle(&self, root: &Path, request: Request<'_>) -> io::Result<Response> {
        let can_share = matches!(self.owner, Owner::Host | Owner::Standalone(Role::Share));
        let reply = match request {
            Request::Command(STATUS, []) => {
                #[cfg(feature = "share-trial")]
                trial::sample()?;
                self.status().await
            }
            Request::Command(STOP, [owner]) if *owner == self.owner.tag() => {
                return Ok(Response::Stop(Ok(Vec::new())));
            }
            Request::Stage(UNSERVE, name, confirm) if can_share => {
                return self.unserve(name, confirm).await;
            }
            Request::Command(STATUS | STOP | UNSERVE, _) => Err(Rejection::Malformed),
            Request::Command(READER_ACTION, input) => match Action::decode(input) {
                Some(Action::Open(_)) | None => Err(Rejection::Malformed),
                Some(action) => return self.dispatch(&action).await,
            },
            Request::Open(input) => return self.open(input).await,
            Request::Storage(confirm) if self.owner == Owner::Host => {
                self.storage.handle(root, confirm).await?
            }
            Request::Stage(op, input, confirm)
                if self.owner == Owner::Host && op == Role::Reader as u8 =>
            {
                self.join(input, Some(confirm)).await?
            }
            Request::Offer(confirm) if can_share => {
                let reply = self.accept_share(confirm).await?;
                if self.share_owner_done.is_cancelled() {
                    return Ok(Response::Stop(reply));
                }
                reply
            }
            _ => Err(Rejection::Unsupported),
        };
        Ok(Response::Reply(reply))
    }

    async fn shutdown(self) -> io::Result<usize> {
        let shares = self.shares.shutdown().await;
        self.storage.shutdown().await;
        let readers = self.readers.shutdown().await;
        if let Some(host) = self.foreground {
            host.shutdown();
            host.wait_idle().await;
        }
        Ok(readers + shares?)
    }
}
