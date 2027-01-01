//! ADR 0041. Review in the calling terminal. Only the selected owner may
//! touch a provider or open a store. Nothing here uses a preview host.

mod args;
mod disk;
#[cfg(any(target_os = "linux", test))]
mod enrollment;
mod failure;
mod owner;
pub(crate) mod publisher;
#[cfg(test)]
mod tests;

use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::{Error, Interrupt, Owner, STATUS, STOP, prompt, registry};
use crate::control::{Rejection, Request, Response, Server, StorageClient};
pub(crate) use args::Command;
use args::{Ceilings, Setup, display_size, valid_path};
pub(crate) use failure::Failure;
pub(super) use owner::Account;

type Stamp = (u64, u64, usize);
type Outcome = Result<Report, Failure>;

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Target {
    account: PathBuf,
    #[cfg(target_os = "linux")]
    enrollment: PathBuf,
}

fn overlap(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

impl Target {
    fn validate(&self, runtime: &Path) -> Result<(), Failure> {
        if !valid_path(&self.account) || overlap(&self.account, runtime) {
            return Err(Failure::Location);
        }
        #[cfg(target_os = "linux")]
        if !enrollment::valid_file(&self.enrollment)
            || overlap(&self.enrollment, &self.account)
            || overlap(&self.enrollment, runtime)
        {
            return Err(Failure::Enrollment);
        }
        Ok(())
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Approval {
    location: Stamp,
    limits: Ceilings,
    #[cfg(target_os = "linux")]
    settings: enrollment::Proposal,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
enum Action {
    Verify { non_interactive: bool },
    Prepare(Box<Approval>),
    Publisher(Box<publisher::Request>),
}

#[cfg(any(target_os = "linux", test))]
impl Action {
    fn interactive(&self, owner_terminal: bool) -> bool {
        match self {
            Self::Prepare(_) | Self::Publisher(_) => true,
            Self::Verify { non_interactive } => owner_terminal && !non_interactive,
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Job {
    target: Target,
    action: Action,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
enum Report {
    Absent,
    Verified,
    Prepared,
    Publisher(publisher::Status),
}

fn terminal() -> bool {
    io::stdin().is_terminal() && io::stderr().is_terminal()
}

trait Terminal {
    async fn ask(&mut self, message: &str) -> Result<String, Error>;

    async fn saved(&mut self) -> io::Result<bool> {
        let text = self
            .ask(
                "Save the vault in KeePassXC. Close it and reopen it from disk.\n\
             Did you reopen the saved vault? [y/N] ",
            )
            .await
            .map_err(|_| io::ErrorKind::Interrupted)?;
        Ok(prompt::yes(&text))
    }
}

struct Console;

impl Terminal for Console {
    async fn ask(&mut self, message: &str) -> Result<String, Error> {
        if !terminal() {
            return Err(Failure::Terminal.into());
        }
        {
            let mut err = io::stderr().lock();
            err.write_all(message.as_bytes())
                .and_then(|()| err.flush())
                .map_err(|_| Error::Output)?;
        }
        let answer = prompt::answer().await?;
        Ok(answer.strip_suffix('\n').unwrap_or("").to_owned())
    }
}

/// Shared first-use review. An existing entry can only request verification;
/// this observation never authorizes a write. The owner checks again under
/// the stable lock, including the provider side of the pair.
async fn offer_setup(
    backend: &dyn owner::AccountStoreBackend,
    target: &Target,
    setup: Setup,
    attached: bool,
    tty: &mut impl Terminal,
) -> Result<Action, Error> {
    let location = backend
        .inspect(&target.account)
        .map_err(|_| Failure::Location)?;
    if let Some(dir) = location.existing().map_err(|_| Failure::Location)?
        && !dir.is_empty().map_err(|_| Failure::Location)?
    {
        return Ok(Action::Verify {
            non_interactive: false,
        });
    }
    let owner = if attached {
        "Foreground host"
    } else {
        "Standalone"
    };
    let mut notice = format!(
        "{owner} | Local copies, folder settings and history for this account\nStore: {}\n",
        target.account.join("store").display()
    );
    #[cfg(target_os = "linux")]
    let settings =
        enrollment::review(backend, &target.enrollment, setup.fields, tty, &mut notice).await?;
    #[cfg(target_os = "linux")]
    let provider = "unlocked local KeePassXC vault. Choose Allow, not Allow Once.";
    #[cfg(target_os = "macos")]
    let provider = "unlocked macOS Data Protection Keychain on this Mac. Signed app required.";
    let limits = setup.limits;
    notice.push_str(&format!(
        "Limits: {} of data and records; {} on disk including recovery.\n\
         Key: {provider}\n\
         Lose the key and you lose work without an independent backup.\n\
         Originals stay unchanged. No backup, sharing, publication or donation.\n\
         Prepare protected storage? [y/N] ",
        display_size(limits.logical),
        display_size(limits.disk)
    ));
    if !prompt::yes(&tty.ask(&notice).await?) {
        return Err(Failure::Declined.into());
    }
    Ok(Action::Prepare(Box::new(Approval {
        location: location.identity().map_err(|_| Failure::Changed)?,
        limits,
        #[cfg(target_os = "linux")]
        settings,
    })))
}

async fn review(
    root: &Path,
    command: Command,
    backend: &dyn owner::AccountStoreBackend,
    tty: &mut impl Terminal,
) -> Result<(Job, Option<StorageClient>), Error> {
    let target = command.target()?;
    target.validate(root)?;
    let mut client = match registry::storage_host(root).await? {
        Some(attachment) => Some(attachment.storage().await?),
        None => None,
    };
    let action = match command.setup {
        None => Action::Verify {
            non_interactive: command.non_interactive,
        },
        Some(setup) => {
            let work = offer_setup(backend, &target, setup, client.is_some(), tty);
            if let Some(mut host) = client.take() {
                let result = host.review(work).await?;
                if result.is_err() {
                    host.decline().await?;
                } else {
                    client = Some(host);
                }
                result?
            } else {
                work.await?
            }
        }
    };
    Ok((Job { target, action }, client))
}

async fn attached(
    client: StorageClient,
    job: &Job,
    tty: &mut impl Terminal,
) -> Result<Report, Error> {
    let body = serde_json::to_vec(job).map_err(|_| Error::Unknown)?;
    let preparing = matches!(job.action, Action::Prepare(_));
    let mut reviewed = None;
    let mut declined = false;
    let mut saved = 0;
    let mut expected_saves = usize::from(preparing);
    let reply = client
        .submit(&body, async |question| {
            if declined {
                return Err(io::ErrorKind::InvalidData.into());
            }
            if let Some(bytes) = question {
                let Action::Publisher(request) = &job.action else {
                    return Err(io::ErrorKind::InvalidData.into());
                };
                if reviewed.is_some() {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                let review: publisher::Review =
                    serde_json::from_slice(&bytes).map_err(|_| io::ErrorKind::InvalidData)?;
                reviewed = Some(review.validate(&job.target, request)?);
                expected_saves = match request.destination {
                    publisher::Destination::New { .. } => 2,
                    publisher::Destination::PrepareReplacement { .. } => 1,
                    _ => 0,
                };
                declined = !review.ask(tty).await?;
            } else {
                if saved >= expected_saves || !cfg!(any(target_os = "linux", test)) {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                declined = !tty.saved().await?;
                saved += 1;
            }
            Ok(!declined)
        })
        .await?
        .map_err(|_| Error::Unknown)?;
    let report = serde_json::from_slice::<Outcome>(&reply).map_err(|_| Error::Unknown)??;
    let matches_operation = match (&job.action, report) {
        (Action::Verify { .. }, Report::Verified | Report::Absent)
        | (Action::Prepare(_), Report::Prepared) => true,
        (Action::Publisher(_), Report::Publisher(status)) => reviewed == Some(status),
        _ => false,
    };
    if declined || !matches_operation || (cfg!(target_os = "linux") && saved != expected_saves) {
        return Err(Error::Unknown);
    }
    Ok(report)
}

async fn standalone(
    server: Server,
    account: Account,
    job: Job,
    tty: &mut impl Terminal,
    interrupt: impl Future<Output = ()>,
) -> Result<Report, Error> {
    let tag = Owner::Storage.tag();
    let handle = async |request: Request<'_>| {
        Ok(match request {
            Request::Command(STATUS, []) => Response::Reply(Ok(vec![tag])),
            Request::Command(STOP, [owner]) if *owner == tag => Response::Stop,
            _ => Response::Reply(Err(Rejection::Unsupported)),
        })
    };
    let result = tokio::select! {
        biased;
        () = interrupt => Err(Error::Interrupted),
        stop = server.serve(handle) => stop.map(Err).map_err(Error::from),
        result = account.execute(job, tty) => result.map(Ok).map_err(Error::from),
    };
    // Dropping execute cancels the blocking owner. Drain even on control
    // failure or an interrupt, before releasing the slot or acknowledging.
    account.shutdown().await;
    server.close()?;
    match result? {
        Ok(report) => report.map_err(Into::into),
        Err(stop) => {
            stop.acknowledge().await?;
            Err(Error::Interrupted)
        }
    }
}

async fn perform(
    root: &Path,
    command: Command,
    tty: &mut impl Terminal,
    account: Account,
    interrupt: &mut Interrupt,
) -> Result<(Report, bool), Error> {
    let init = command.setup.is_some();
    let (job, client) = tokio::select! {
        biased;
        () = interrupt.received() => return Err(Error::Interrupted),
        result = review(root, command, account.backend.as_ref(), tty) => result?,
    };
    let result = dispatch(root, job, client, tty, account, interrupt).await?;
    match (init, result.0) {
        (true, Report::Verified) => Err(Failure::Already.into()),
        (true, Report::Absent) => Err(Failure::Missing.into()),
        _ => Ok(result),
    }
}

async fn dispatch(
    root: &Path,
    job: Job,
    client: Option<StorageClient>,
    tty: &mut impl Terminal,
    account: Account,
    interrupt: &mut Interrupt,
) -> Result<(Report, bool), Error> {
    let hosted = client.is_some();
    let report = if let Some(client) = client {
        tokio::select! {
            biased;
            () = interrupt.received() => return Err(Error::Interrupted),
            result = attached(client, &job, tty) => result?,
        }
    } else {
        let server = registry::reserve_storage(root).await?;
        standalone(server, account, job, tty, interrupt.received()).await?
    };
    Ok((report, hosted))
}

/// Internal entrypoint for the first-publication workflow, not a preview
/// command. Never initialize a missing store or replay a lost host request.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "publication command wiring belongs to #533")
)]
pub(super) async fn publisher_identity(
    root: &Path,
    command: &Command,
    request: publisher::Request,
    interrupt: &mut Interrupt,
) -> Result<publisher::Status, Error> {
    if command.setup.is_some() || command.non_interactive || !terminal() {
        return Err(Failure::PublisherTerminal.into());
    }
    publisher_request(
        root,
        command.target()?,
        request,
        &mut Console,
        Account::default(),
        interrupt,
    )
    .await
}

async fn publisher_request(
    root: &Path,
    target: Target,
    request: publisher::Request,
    tty: &mut impl Terminal,
    account: Account,
    interrupt: &mut Interrupt,
) -> Result<publisher::Status, Error> {
    target.validate(root)?;
    let client = tokio::select! {
        biased;
        () = interrupt.received() => return Err(Error::Interrupted),
        result = registry::storage_host(root) => match result? {
            Some(attachment) => Some(attachment.storage().await?),
            None => None,
        },
    };
    let job = Job {
        target,
        action: Action::Publisher(Box::new(request)),
    };
    let (Report::Publisher(status), _) =
        dispatch(root, job, client, tty, account, interrupt).await?
    else {
        return Err(Error::Unknown);
    };
    Ok(status)
}

pub(super) async fn run(
    root: &Path,
    command: Command,
    interrupt: &mut Interrupt,
) -> Result<(), Error> {
    let (report, hosted) =
        perform(root, command, &mut Console, Account::default(), interrupt).await?;
    write_report(
        report,
        hosted,
        &mut io::stdout().lock(),
        &mut io::stderr().lock(),
    )
    .map_err(|_| Error::Output)
}

fn write_report(
    report: Report,
    hosted: bool,
    out: &mut impl Write,
    err: &mut impl Write,
) -> io::Result<()> {
    match report {
        Report::Publisher(_) => return Err(io::ErrorKind::InvalidData.into()),
        Report::Prepared => return writeln!(err, "Account store ready. No folder registered yet."),
        Report::Absent => writeln!(out, "Account store: not initialized."),
        Report::Verified if hosted => writeln!(out, "Account store: verified. Foreground host."),
        Report::Verified => writeln!(out, "Account store: verified. Standalone check finished."),
    }?;
    out.flush()
}
