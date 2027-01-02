//! Register the caller's physical folder, not the owner's current directory.
//! Keep the provisional binding and reviewed bytes in memory until consent.

use std::io;
use std::path::{Path, PathBuf};

use collective_runtime::RngSource;
use collective_tokio::os_rng_source;
use collective_working_folder::{
    Catalog, Directory, Error as FolderError, Registry, validate_exclusions,
};
use serde::{Deserialize, Serialize};

use super::owner::{Handle, Step, Work};
use super::{
    Account, Action, Command, Error, Failure, Intent, Interrupt, Job, Outcome, Report,
    StorageClient, Target, Terminal, VaultQuestion, caller_review, dispatch, offer_setup, overlap,
    prompt, review_setup, select, valid_path,
};
use crate::working_folder::review::{Base, Change, Entry, Frozen, LIMITS, ReviewFolder};

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    folder: PathBuf,
    identity: (u64, u64),
    exclusions: Vec<String>,
}

impl Request {
    fn paths(&self) -> Vec<&str> {
        self.exclusions.iter().map(String::as_str).collect()
    }

    fn outside_storage(&self, target: &Target) -> Result<(), Failure> {
        if overlap(&self.folder, &target.account) {
            return Err(Failure::FolderOverlap);
        }
        #[cfg(target_os = "linux")]
        if overlap(&self.folder, &target.enrollment) {
            return Err(Failure::FolderOverlap);
        }
        Ok(())
    }

    pub(super) fn validate(&self, target: &Target, root: &Path) -> Result<(), Failure> {
        self.outside_storage(target)?;
        if overlap(&self.folder, root) {
            return Err(Failure::FolderOverlap);
        }
        if !valid_path(&self.folder) {
            return Err(Failure::FolderInput);
        }
        Ok(())
    }

    /// Recheck a first-use submission on the blocking owner before it can
    /// create anything. Reuse always goes through `Registry::bind`.
    pub(super) fn before_setup(&self, target: &Target) -> Result<(), Failure> {
        validate_exclusions(&self.paths()).map_err(folder_error)?;
        self.reopen(target).map(drop)
    }

    fn reopen(&self, target: &Target) -> Result<Directory, Failure> {
        self.outside_storage(target)?;
        let caller = Directory::open(&self.folder).map_err(folder_error)?;
        if caller.location().1 != self.identity {
            return Err(Failure::FolderChanged);
        }
        Ok(caller)
    }
}

pub(super) fn folder_error(error: FolderError) -> Failure {
    match error {
        FolderError::Storage(error) => error.into(),
        FolderError::Cancelled => Failure::Cancelled,
        FolderError::Overlap { .. } | FolderError::Ambiguous { .. } => Failure::FolderConflict,
        FolderError::Changed(_) => Failure::FolderChanged,
        FolderError::Inaccessible { source, .. }
            if source.kind() == io::ErrorKind::FileTooLarge =>
        {
            Failure::SaveLimit
        }
        _ => Failure::FolderInput,
    }
}

/// Probe the selected owner without creating even a standalone control
/// directory. Only a proven unused location and provider permit setup.
async fn check_setup(
    account: &Account,
    client: &mut Option<StorageClient>,
    job: Job,
    tty: &mut impl Terminal,
) -> Result<(), Error> {
    if let Some(host) = client {
        let body = serde_json::to_vec(&job).map_err(|_| Error::Unknown)?;
        if let Some(reply) = host.check_setup(&body).await? {
            let reply = reply.map_err(|_| Error::Unknown)?;
            let failure = serde_json::from_slice::<Outcome>(&reply)
                .map_err(|_| Error::Unknown)?
                .err()
                .ok_or(Error::Unknown)?;
            return Err(failure.into());
        }
    } else if account.execute(job, tty).await?? != Report::Absent {
        return Err(Error::Unknown);
    }
    Ok(())
}

pub(super) async fn request(
    root: &Path,
    command: Command,
    caller: &Directory,
    tty: &mut impl Terminal,
    account: Account,
    interrupt: &mut Interrupt,
) -> Result<(Report, bool), Error> {
    if command.non_interactive {
        return Err(Failure::CreateTerminal.into());
    }
    let target = command.target()?;
    let Intent::Create(setup, exclusions) = command.intent else {
        return Err(Error::Unknown);
    };
    let (folder, identity) = caller.location();
    let request = Box::new(Request {
        folder: folder.to_owned(),
        identity,
        exclusions,
    });
    request.validate(&target, root)?;
    let start = async {
        let mut client = select(root, &target).await?;
        let offer = review_setup(
            account.backend.as_ref(),
            &target,
            setup,
            client.is_some(),
            tty,
        );
        let setup = if let Some(offer) = caller_review(&mut client, offer).await? {
            let probe = Job {
                target: target.clone(),
                action: Action::CheckSetup(offer.proposal.clone()),
            };
            check_setup(&account, &mut client, probe, tty).await?;
            Some(caller_review(&mut client, offer_setup(offer, tty)).await?)
        } else {
            None
        };
        request.reopen(&target)?;
        let job = Job {
            target,
            action: Action::Register { request, setup },
        };
        Ok::<_, Error>((job, client))
    };
    let (job, client) = tokio::select! {
        biased;
        () = interrupt.received() => return Err(Error::Interrupted),
        result = start => result?,
    };
    dispatch(root, job, client, tty, account, interrupt).await
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Review {
    target: Target,
    request: Request,
    prepared: bool,
    included: Vec<(String, Entry)>,
}

impl Review {
    pub(super) fn validate(
        &self,
        target: &Target,
        request: &Request,
        prepared: bool,
        answers: &[VaultQuestion],
    ) -> io::Result<()> {
        if &self.target != target
            || &self.request != request
            || self.prepared != prepared
            || (cfg!(target_os = "linux") && prepared && answers != [VaultQuestion::Created])
            || self.included.len() > LIMITS.max_entries
            || !self.included.is_sorted_by(|a, b| a.0 < b.0)
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut remaining = LIMITS.max_content_bytes;
        for (path, entry) in &self.included {
            if collective_fs::draft::path_components(path).is_err()
                || request
                    .exclusions
                    .iter()
                    .any(|p| Path::new(path).starts_with(p))
            {
                return Err(io::ErrorKind::InvalidData.into());
            }
            if let Entry::File { bytes } = entry {
                remaining = remaining
                    .checked_sub(*bytes as u64)
                    .ok_or(io::ErrorKind::InvalidData)?;
            }
        }
        Ok(())
    }

    pub(super) async fn ask(&self, tty: &mut impl Terminal) -> io::Result<bool> {
        let folder = self.request.folder.display();
        let mut notice = String::new();
        if self.prepared {
            notice.push_str("Account store ready. No folder registered yet.\n");
        }
        notice.push_str(&format!(
            "Folder: {folder} | Protected storage: {}\n",
            self.target.account.display()
        ));
        if self.included.is_empty() {
            notice.push_str("Included: (none)\n");
        }
        for (path, entry) in &self.included {
            notice.push_str(&format!("Included: {path} ({entry})\n"));
        }
        if self.request.exclusions.is_empty() {
            notice.push_str("Excluded: (none)\n");
        }
        for path in &self.request.exclusions {
            notice.push_str(&format!("Excluded: {path} (fixed)\n"));
        }
        notice.push_str(&format!(
            "Registration does not save or share files.\nStart a local collection in {folder}? [y/N] "
        ));
        let answer = tty
            .ask(&notice)
            .await
            .map_err(|_| io::ErrorKind::Interrupted)?;
        Ok(prompt::yes(&answer))
    }
}

pub(super) struct Pending {
    store: [u8; 16],
    registry: Registry,
    frozen: Frozen,
}

pub(super) async fn execute(
    target: &Target,
    handle: &dyn Handle,
    request: &Request,
    prepared: bool,
    approved: Option<Box<Pending>>,
    work: &Work,
) -> Result<Step, Failure> {
    let caller = request.reopen(target)?;
    let paths = request.paths();
    if let Some(pending) = approved {
        if pending.store != handle.store_id()? {
            return Err(Failure::Changed);
        }
        pending
            .frozen
            .revalidate(
                &pending.registry,
                &caller,
                Base::empty(),
                work.cancel.clone(),
            )
            .map_err(|error| match error {
                FolderError::Inaccessible { source, .. }
                    if matches!(
                        source.kind(),
                        io::ErrorKind::InvalidData | io::ErrorKind::NotFound
                    ) =>
                {
                    Failure::FolderChanged
                }
                other => folder_error(other),
            })?;
        work.check()?;
        let mut rng = os_rng_source()
            .map_err(|_| Failure::Unavailable)?
            .crypto_stream("working-folder-registration");
        Catalog::register(
            &target.account,
            &mut handle.local(),
            caller,
            &paths,
            &mut rng,
        )
        .await
        .map_err(folder_error)?;
        return Ok(Step::Done(Report::Registered));
    }

    let mut registry = Catalog::open(&target.account, handle.local())
        .await
        .map_err(folder_error)?
        .into_registry();
    registry
        .bind(request.reopen(target)?, &paths)
        .map_err(folder_error)?;
    let review = registry
        .review(&caller, Base::empty(), work.cancel.clone())
        .map_err(folder_error)?;
    let included = review
        .changes()
        .iter()
        .map(|(name, change)| match change {
            Change::Added(entry) => Ok((name.clone(), *entry)),
            _ => Err(Failure::Corrupt),
        })
        .collect::<Result<_, _>>()?;
    let frozen = review.freeze();
    work.check()?;
    Ok(Step::Register(
        Box::new(Review {
            target: target.clone(),
            request: request.clone(),
            prepared,
            included,
        }),
        Box::new(Pending {
            store: handle.store_id()?,
            registry,
            frozen,
        }),
    ))
}
