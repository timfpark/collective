//! ADR 0041. Review in the calling terminal. Only the selected owner may
//! touch a provider or open a store. Nothing here uses a preview host.

mod args;
mod create;
mod disk;
#[cfg(any(target_os = "linux", test))]
mod enrollment;
mod failure;
mod offline;
mod owner;
pub(crate) mod publisher;
pub(super) mod save;
#[cfg(test)]
mod tests;

use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::{Error, Interrupt, Owner, STATUS, STOP, prompt, registry};
use crate::control::{
    Rejection, Request, Response, Server, StorageClient, StorageQuestion, VaultQuestion,
};
pub(crate) use args::Command;
use args::{Ceilings, Intent, Setup, display_size, valid_path};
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

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Approval {
    location: Stamp,
    limits: Ceilings,
    #[cfg(target_os = "linux")]
    settings: enrollment::Proposal,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
enum Change {
    Rotate,
    Retire,
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Reviewed {
    directory: (u64, u64),
    retiring: bool,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
enum Action {
    Verify {
        non_interactive: bool,
    },
    CheckSetup(Box<Approval>),
    Prepare(Box<Approval>),
    Register {
        request: Box<create::Request>,
        setup: Option<Box<Approval>>,
    },
    Change(Change, Reviewed),
    Publisher(Box<publisher::Request>),
    Save(Box<save::Request>),
}

impl Action {
    #[cfg(any(target_os = "linux", test))]
    fn interactive(&self, owner_terminal: bool) -> bool {
        match self {
            Self::CheckSetup(_)
            | Self::Prepare(_)
            | Self::Change(..)
            | Self::Publisher(_)
            | Self::Save(_) => true,
            Self::Register { .. } => owner_terminal,
            Self::Verify { non_interactive } => owner_terminal && !non_interactive,
        }
    }

    fn questions(&self) -> Questions {
        use VaultQuestion::*;
        let plans: &'static [&'static [VaultQuestion]] = match self {
            Self::Verify { .. }
            | Self::CheckSetup(_)
            | Self::Save(_)
            | Self::Register { setup: None, .. } => &[],
            Self::Prepare(_) | Self::Register { setup: Some(_), .. } => &[&[Created]],
            Self::Change(Change::Rotate, _) => &[&[Created, Deleted], &[Deleted]],
            Self::Change(Change::Retire, _) => &[&[Deleted, Deleted]],
            Self::Publisher(request) => match request.destination {
                publisher::Destination::New { .. } => &[&[Created, Created]],
                publisher::Destination::PrepareReplacement { .. } => &[&[Created]],
                publisher::Destination::DiscardReplacement { .. } => &[&[]],
                _ => &[],
            },
        };
        Questions {
            plans,
            asked: Vec::new(),
            declined: false,
            reviewed: None,
        }
    }

    fn accepts(&self, report: Report, answers: &[VaultQuestion], reviewed: Option<Report>) -> bool {
        use VaultQuestion::*;
        let saved = |expected: &[VaultQuestion]| {
            answers == expected || (!cfg!(target_os = "linux") && answers.is_empty())
        };
        match (self, report) {
            (
                Self::Verify { .. },
                Report::Verified | Report::Absent | Report::Pending(_) | Report::ReadOnly { .. },
            ) => answers.is_empty(),
            (Self::Prepare(_), Report::Prepared) => saved(&[Created]),
            (Self::Register { .. }, Report::Registered) => reviewed == Some(report),
            (Self::Change(Change::Rotate, _), Report::Rotated) => saved(&[Created, Deleted]),
            (Self::Change(Change::Rotate, _), Report::Cleaned(_)) => saved(&[Deleted]),
            // A retry after the last confirmed removal can have just an empty directory left.
            (Self::Change(Change::Retire, review), Report::Retired) => {
                saved(&[Deleted])
                    || saved(&[Deleted, Deleted])
                    || (review.retiring && answers.is_empty())
            }
            (Self::Publisher(request), Report::Publisher(_)) if reviewed == Some(report) => {
                match request.destination {
                    publisher::Destination::New { .. } => saved(&[Created, Created]),
                    publisher::Destination::PrepareReplacement { .. } => saved(&[Created]),
                    _ => answers.is_empty(),
                }
            }
            (Self::Save(request), Report::Save(status)) => {
                answers.is_empty() && request.accepts(status, reviewed)
            }
            _ => false,
        }
    }
}

struct Questions {
    plans: &'static [&'static [VaultQuestion]],
    asked: Vec<VaultQuestion>,
    declined: bool,
    reviewed: Option<Report>,
}

impl Questions {
    fn review<T: serde::de::DeserializeOwned>(&self, body: Vec<u8>) -> io::Result<T> {
        if self.declined || self.reviewed.is_some() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        serde_json::from_slice(&body).map_err(|_| io::ErrorKind::InvalidData.into())
    }

    fn check(&mut self, change: VaultQuestion) -> io::Result<()> {
        self.asked.push(change);
        if self.declined
            || !cfg!(any(target_os = "linux", test))
            || !self.plans.iter().any(|plan| plan.starts_with(&self.asked))
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(())
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Job {
    target: Target,
    action: Action,
}

impl Job {
    fn validate(&self, root: &Path) -> Result<(), Failure> {
        self.target.validate(root)?;
        if let Action::Register { request, .. } = &self.action {
            request.validate(&self.target, root)?;
        }
        Ok(())
    }

    fn check_review(&self, backend: &dyn owner::AccountStoreBackend) -> Result<(), Failure> {
        if let Action::Change(_, reviewed) = self.action
            && review_target(backend, &self.target)? != reviewed
        {
            return Err(Failure::Changed);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
enum Selected {
    Original,
    Replacement,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
enum Report {
    Absent,
    Verified,
    ReadOnly {
        source: [u8; 16],
        generation: [u8; 16],
        revision: u64,
    },
    Prepared,
    Registered,
    Pending(Selected),
    Rotated,
    Cleaned(Selected),
    Retired,
    Publisher(publisher::Status),
    Save(save::Status),
}

fn terminal() -> bool {
    io::stdin().is_terminal() && io::stderr().is_terminal()
}

trait Terminal {
    async fn ask(&mut self, message: &str) -> Result<String, Error>;

    fn approved_save(&mut self, _ticket: save::Ticket) {}

    async fn saved(&mut self, change: VaultQuestion) -> io::Result<bool> {
        let action = match change {
            VaultQuestion::Created => "New storage key added.",
            VaultQuestion::Deleted => "Confirm storage key removal.",
        };
        let text = self
            .ask(&format!(
                "{action} Save the vault in KeePassXC. Close it and reopen it from disk.\n\
             Did you reopen the saved vault? [y/N] ",
            ))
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

struct SetupOffer {
    location: collective_storage_fs::PrivateLocation,
    proposal: Box<Approval>,
    notice: String,
}

/// An existing entry can only request verification. The owner checks again
/// under the stable lock, including the provider side of the pair.
async fn review_setup(
    backend: &dyn owner::AccountStoreBackend,
    target: &Target,
    setup: Setup,
    attached: bool,
    _tty: &mut impl Terminal,
) -> Result<Option<SetupOffer>, Error> {
    let location = backend
        .inspect(&target.account)
        .map_err(|_| Failure::Location)?;
    if let Some(dir) = location.existing().map_err(|_| Failure::Location)?
        && !dir.is_empty().map_err(|_| Failure::Location)?
    {
        return Ok(None);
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
        enrollment::review(backend, &target.enrollment, setup.fields, _tty, &mut notice).await?;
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
    Ok(Some(SetupOffer {
        proposal: Box::new(Approval {
            location: location.identity().map_err(|_| Failure::Changed)?,
            limits,
            #[cfg(target_os = "linux")]
            settings,
        }),
        location,
        notice,
    }))
}

async fn offer_setup(offer: SetupOffer, tty: &mut impl Terminal) -> Result<Box<Approval>, Error> {
    if !prompt::yes(&tty.ask(&offer.notice).await?) {
        return Err(Failure::Declined.into());
    }
    // Keep the original directory prefix open across consent, even for
    // a location that does not exist yet.
    if let Some(dir) = offer.location.existing().map_err(|_| Failure::Changed)?
        && !dir.is_empty().map_err(|_| Failure::Changed)?
    {
        return Err(Failure::Changed.into());
    }
    Ok(offer.proposal)
}

fn review_target(
    backend: &dyn owner::AccountStoreBackend,
    target: &Target,
) -> Result<Reviewed, Failure> {
    let account = backend
        .inspect(&target.account)
        .and_then(|location| location.existing())
        .map_err(|_| Failure::Location)?
        .ok_or(Failure::Missing)?;
    let (directory, retiring) = collective_storage_fs::FsLocalStore::review_target(&account)?;
    Ok(Reviewed {
        directory,
        retiring,
    })
}

async fn review_change(
    backend: &dyn owner::AccountStoreBackend,
    target: &Target,
    kind: Change,
    attached: bool,
    tty: &mut impl Terminal,
) -> Result<Action, Error> {
    let reviewed = review_target(backend, target)?;
    if reviewed.retiring && matches!(kind, Change::Rotate) {
        return Err(Failure::Retiring.into());
    }
    let owner = if attached {
        "Foreground host"
    } else {
        "Standalone"
    };
    let mut notice = format!(
        "{owner} | Store: {}\n",
        target.account.join("store").display()
    );
    #[cfg(target_os = "linux")]
    notice.push_str(&format!(
        "KeePassXC enrollment: {}\n",
        target.enrollment.display()
    ));
    if reviewed.retiring {
        notice.push_str("Retirement is incomplete. Finish removing the remaining parts.\n");
    }
    notice.push_str(match kind {
        Change::Rotate => {
            "A second protected copy must fit. No saved work will be evicted.\n\
            If cleanup is pending, only finish cleanup. Otherwise change the local key.\n\
            Rotate the storage key or finish cleanup? [y/N] "
        }
        Change::Retire => {
            "Permanent loss: remove this store's local copies, history and storage keys.\n\
            Work without an independent backup will be lost. This cannot be undone.\n\
            Working files, enrollment, other stores and backups stay unchanged.\n\
            Retire this account store permanently? [y/N] "
        }
    });
    if !prompt::yes(&tty.ask(&notice).await?) {
        return Err(Failure::ChangeDeclined.into());
    }
    Ok(Action::Change(kind, reviewed))
}

async fn select(root: &Path, target: &Target) -> Result<Option<StorageClient>, Error> {
    target.validate(root)?;
    match registry::storage_host(root).await? {
        Some(attachment) => Ok(Some(attachment.storage().await?)),
        None => Ok(None),
    }
}

async fn caller_review<T>(
    client: &mut Option<StorageClient>,
    work: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    let Some(host) = client else {
        return work.await;
    };
    match host.review(work).await? {
        Ok(value) => Ok(value),
        Err(error) => {
            client.take().ok_or(Error::Unknown)?.decline().await?;
            Err(error)
        }
    }
}

async fn review(
    root: &Path,
    command: Command,
    backend: &dyn owner::AccountStoreBackend,
    tty: &mut impl Terminal,
) -> Result<(Job, Option<StorageClient>), Error> {
    let target = command.target()?;
    let mut client = select(root, &target).await?;
    let attached = client.is_some();
    let work = async {
        match command.intent {
            Intent::Status => Ok(Action::Verify {
                non_interactive: command.non_interactive,
            }),
            Intent::Init(setup) => {
                match review_setup(backend, &target, setup, attached, tty).await? {
                    Some(offer) => Ok(Action::Prepare(offer_setup(offer, tty).await?)),
                    None => Ok(Action::Verify {
                        non_interactive: false,
                    }),
                }
            }
            Intent::Change(kind) => review_change(backend, &target, kind, attached, tty).await,
            Intent::Create(..) | Intent::Offline(_) => Err(Error::Unknown),
        }
    };
    let action = caller_review(&mut client, work).await?;
    Ok((Job { target, action }, client))
}

async fn attached(
    client: StorageClient,
    job: &Job,
    tty: &mut impl Terminal,
) -> Result<Report, Error> {
    let body = serde_json::to_vec(job).map_err(|_| Error::Unknown)?;
    let mut questions = job.action.questions();
    let reply = client
        .submit(&body, async |question| match question {
            StorageQuestion::Publisher(bytes) => {
                let Action::Publisher(request) = &job.action else {
                    return Err(io::ErrorKind::InvalidData.into());
                };
                let review: publisher::Review = questions.review(bytes)?;
                questions.reviewed =
                    Some(Report::Publisher(review.validate(&job.target, request)?));
                questions.declined = !review.ask(tty).await?;
                Ok(!questions.declined)
            }
            StorageQuestion::Folder(bytes) => {
                questions.declined = !match &job.action {
                    Action::Register { request, setup } => {
                        let review: create::Review = questions.review(bytes)?;
                        review.validate(&job.target, request, setup.is_some(), &questions.asked)?;
                        questions.reviewed = Some(Report::Registered);
                        review.ask(tty).await?
                    }
                    Action::Save(request) => {
                        let review: save::Review = questions.review(bytes)?;
                        let status = review.validate(&job.target, request)?;
                        questions.reviewed = Some(Report::Save(status));
                        review.ask(tty).await?
                    }
                    _ => return Err(io::ErrorKind::InvalidData.into()),
                };
                Ok(!questions.declined)
            }
            StorageQuestion::Vault(change) => {
                if (matches!(job.action, Action::Publisher(_)) && questions.reviewed.is_none())
                    || (matches!(job.action, Action::Register { .. })
                        && questions.reviewed.is_some())
                {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                questions.check(change)?;
                questions.declined = !tty.saved(change).await?;
                Ok(!questions.declined)
            }
        })
        .await?
        .map_err(|_| Error::Unknown)?;
    let report = serde_json::from_slice::<Outcome>(&reply).map_err(|_| Error::Unknown)??;
    if questions.declined
        || !job
            .action
            .accepts(report, &questions.asked, questions.reviewed)
    {
        return Err(Error::Unknown);
    }
    Ok(report)
}

async fn standalone<T>(
    server: Server,
    account: &Account,
    execute: impl Future<Output = io::Result<Result<T, Failure>>>,
    interrupt: impl Future<Output = ()>,
) -> Result<T, Error> {
    let tag = Owner::Storage.tag();
    let handle = async |request: Request<'_>| {
        Ok(match request {
            Request::Command(STATUS, []) => Response::Reply(Ok(vec![tag])),
            Request::Command(STOP, [owner]) if *owner == tag => Response::Stop(Ok(Vec::new())),
            _ => Response::Reply(Err(Rejection::Unsupported)),
        })
    };
    let result = tokio::select! {
        biased;
        () = interrupt => Err(Error::Interrupted),
        stop = server.serve(handle) => stop.map(Err).map_err(Error::from),
        result = execute => result.map(Ok).map_err(Error::from),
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
    if matches!(command.intent, Intent::Create(..)) {
        let caller =
            collective_working_folder::Directory::current().map_err(create::folder_error)?;
        return create::request(root, command, &caller, tty, account, interrupt).await;
    }
    let init = matches!(command.intent, Intent::Init(_));
    let (job, client) = tokio::select! {
        biased;
        () = interrupt.received() => return Err(Error::Interrupted),
        result = review(root, command, account.backend.as_ref(), tty) => result?,
    };
    let result = dispatch(root, job, client, tty, account, interrupt).await?;
    match (init, result.0) {
        (true, Report::Verified | Report::Pending(_) | Report::ReadOnly { .. }) => {
            Err(Failure::Already.into())
        }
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
    let guidance = match job.action {
        Action::Change(Change::Rotate, _) => Some(
            "Rotation or cleanup not confirmed. Check collective storage status. If cleanup is pending, run collective storage rotate again for cleanup only.",
        ),
        Action::Change(Change::Retire, _) => Some(
            "Retirement not confirmed. Check collective storage status. Run collective storage retire with the same paths to finish an incomplete removal.",
        ),
        _ => None,
    };
    let result = if let Some(client) = client {
        tokio::select! {
            biased;
            () = interrupt.received() => return Err(Error::Interrupted),
            result = attached(client, &job, tty) => result,
        }
    } else {
        let server = registry::reserve_storage(root).await?;
        standalone(
            server,
            &account,
            account.execute(job, tty),
            interrupt.received(),
        )
        .await
    };
    let report = result.map_err(|error| match (error, guidance) {
        (Error::Storage(failure), Some(note)) => Error::StorageChange(failure, note),
        (error, _) => error,
    })?;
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
    if !matches!(command.intent, Intent::Status) || command.non_interactive || !terminal() {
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
    let job = Job {
        target,
        action: Action::Publisher(Box::new(request)),
    };
    let Report::Publisher(status) = owner_request(root, job, tty, account, interrupt).await? else {
        return Err(Error::Unknown);
    };
    Ok(status)
}

async fn owner_request(
    root: &Path,
    job: Job,
    tty: &mut impl Terminal,
    account: Account,
    interrupt: &mut Interrupt,
) -> Result<Report, Error> {
    let client = tokio::select! {
        biased;
        () = interrupt.received() => return Err(Error::Interrupted),
        result = select(root, &job.target) => result?,
    };
    Ok(dispatch(root, job, client, tty, account, interrupt)
        .await?
        .0)
}

pub(super) async fn run(
    root: &Path,
    mut command: Command,
    interrupt: &mut Interrupt,
) -> Result<(), Error> {
    if let Some(operation) = command.take_offline() {
        return offline::run(root, command, operation, &mut Console, interrupt).await;
    }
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
        Report::Publisher(_) | Report::Save(_) => return Err(io::ErrorKind::InvalidData.into()),
        Report::Prepared => return writeln!(err, "Account store ready. No folder registered yet."),
        Report::Registered => {
            return writeln!(
                err,
                "Files unchanged. No editions yet.\nAdd files here or keep editing them normally."
            );
        }
        Report::Rotated => {
            return writeln!(
                err,
                "Storage key rotated. Replacement verified and obsolete copies and key removed."
            );
        }
        Report::Cleaned(Selected::Original) => {
            return writeln!(
                err,
                "Cleanup finished. Original key still in use. Run collective storage rotate again to change it."
            );
        }
        Report::Cleaned(Selected::Replacement) => {
            return writeln!(
                err,
                "Cleanup finished. Replacement key still in use. No new rotation."
            );
        }
        Report::Retired => {
            return writeln!(
                err,
                "Account store retired. Local copies and storage keys removed. Physical erasure is not guaranteed."
            );
        }
        Report::Pending(selected) => {
            let key = match selected {
                Selected::Original => "Original",
                Selected::Replacement => "Replacement",
            };
            writeln!(
                out,
                "Account store: verified. {key} key in use. Cleanup pending. Run collective storage rotate to finish cleanup only."
            )
        }
        Report::Absent => writeln!(out, "Account store: not initialized."),
        Report::ReadOnly {
            source,
            generation,
            revision,
        } => writeln!(
            out,
            "Account store: verified. Recovered snapshot {:032x}.{:032x}@{revision}. Read-only until storage reconcile.",
            u128::from_be_bytes(source),
            u128::from_be_bytes(generation)
        ),
        Report::Verified if hosted => writeln!(out, "Account store: verified. Foreground host."),
        Report::Verified => writeln!(out, "Account store: verified. Standalone check finished."),
    }?;
    out.flush()
}
