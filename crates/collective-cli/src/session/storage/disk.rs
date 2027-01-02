//! The OS provider and SQLite never leave this owner. The account lock
//! precedes provider lookup and stays with the store through recovery.

use std::io;
use std::path::Path;

use collective_storage::{LocalStore, StoreKeyProvider, StoreRecord};
#[cfg(target_os = "linux")]
use collective_storage_fs::LinuxSecretService as Provider;
#[cfg(target_os = "macos")]
use collective_storage_fs::MacKeychain as Provider;
use collective_storage_fs::{
    FsLocalStore, Limits, PendingRotation, PrivateLocation, Rotation, VerifiedBackup,
};

#[cfg(target_os = "linux")]
use super::enrollment::{Saved, Settings};
use super::owner::{AccountStoreBackend, Handle, Opened, Work};
use super::{Action, Approval, Change, Failure, Job, Outcome, Report, Selected, Target, publisher};

pub(super) struct Disk;

impl From<PendingRotation> for Selected {
    fn from(value: PendingRotation) -> Self {
        match value {
            PendingRotation::OriginalSelected => Self::Original,
            PendingRotation::ReplacementSelected => Self::Replacement,
        }
    }
}

pub(super) struct Open {
    pub store: FsLocalStore,
    #[cfg(target_os = "linux")]
    settings: Saved,
}

enum Existing {
    Absent,
    Ready(Box<Open>),
    RetirementFinished,
}

#[cfg(target_os = "macos")]
fn provider() -> Result<collective_storage_fs::MacKeychain, Failure> {
    use collective_storage_fs::{MacKeychain, MacKeychainError};
    MacKeychain::new().map_err(|error| match error {
        MacKeychainError::Access(error) => error.into(),
        MacKeychainError::LoginRequired => Failure::Locked,
        MacKeychainError::Cancelled => Failure::Cancelled,
        MacKeychainError::UntrustedBundle | MacKeychainError::MissingEntitlement => {
            Failure::Unsupported
        }
    })
}

#[cfg(target_os = "linux")]
fn provider(
    enrollment: &super::enrollment::Enrollment,
    interactive: bool,
    work: &Work,
) -> Result<collective_storage_fs::LinuxSecretService, Failure> {
    use collective_storage::ProtectionError;
    use collective_storage_fs::{LinuxSecretService, VaultChange};

    let service = if interactive {
        let confirm = work.confirmation();
        LinuxSecretService::interactive(enrollment.provider(), move |change| {
            let question = match change {
                VaultChange::Created => super::VaultQuestion::Created,
                VaultChange::Deleted => super::VaultQuestion::Deleted,
            };
            if confirm(question) {
                Ok(())
            } else {
                Err(ProtectionError::Cancelled.into())
            }
        })
    } else {
        LinuxSecretService::unattended(enrollment.provider())
    };
    service.map_err(|error| error.0.into())
}

impl AccountStoreBackend for Disk {
    fn inspect(&self, path: &Path) -> io::Result<PrivateLocation> {
        PrivateLocation::inspect(path)
    }

    fn open(&self, job: &Job, work: &Work) -> Result<Opened, Failure> {
        let location = self
            .inspect(&job.target.account)
            .map_err(|_| Failure::Location)?;
        match &job.action {
            Action::Prepare(approval) => Ok(Opened::Ready(Box::new(Open::create(
                location,
                &job.target,
                approval,
                work,
                None,
            )?))),
            Action::Verify { .. }
            | Action::CheckSetup(_)
            | Action::Register { .. }
            | Action::Change(..)
            | Action::Publisher(_)
            | Action::Save(_) => Open::verify_existing(location, job, work),
        }
    }
}

impl Open {
    pub fn required(target: &Target, non_interactive: bool, work: &Work) -> Result<Self, Failure> {
        let location = Disk
            .inspect(&target.account)
            .map_err(|_| Failure::Location)?;
        if location
            .existing()
            .map_err(|_| Failure::Location)?
            .is_none()
        {
            return Err(Failure::Missing);
        }
        let job = Job {
            target: target.clone(),
            action: Action::Verify { non_interactive },
        };
        let open = match Self::open_existing(location, &job, work)? {
            Existing::Ready(open) => *open,
            Existing::Absent => return Err(Failure::Missing),
            Existing::RetirementFinished => return Err(Failure::Retiring),
        };
        open.verify(target)?;
        Ok(open)
    }

    pub fn restore(
        target: &Target,
        location: PrivateLocation,
        approval: Approval,
        backup: VerifiedBackup,
        work: &Work,
    ) -> Result<Self, Failure> {
        let open = Self::create(location, target, &approval, work, Some(backup))?;
        open.verify(target)?;
        Ok(open)
    }

    fn create(
        location: PrivateLocation,
        _target: &Target,
        approval: &Approval,
        work: &Work,
        backup: Option<VerifiedBackup>,
    ) -> Result<Self, Failure> {
        if location.identity().map_err(|_| Failure::Location)? != approval.location {
            return Err(Failure::Changed);
        }
        #[cfg(target_os = "linux")]
        let file = Settings::inspect(&Disk, &_target.enrollment)?;
        #[cfg(target_os = "linux")]
        file.check(&approval.settings)?;
        work.check()?;
        let dir = location.prepare()?;
        let owner = FsLocalStore::lock(&dir)?.cancel_on(work.cancel.clone());
        if owner.has_store()? {
            return Err(Failure::Changed);
        }
        #[cfg(target_os = "macos")]
        let provider = provider()?;
        #[cfg(target_os = "linux")]
        let (provider, settings) = {
            let provider = provider(&approval.settings.values, true, work)?;
            if backup.is_none() {
                provider.verify_uninitialized()?;
            }
            work.check()?;
            (provider, file.install(&approval.settings)?)
        };
        work.check()?;
        let limits = Limits::new(approval.limits.logical, approval.limits.disk);
        let store = match backup {
            Some(backup) => owner.restore_confirmed(&provider, backup, limits)?,
            None => owner.create_confirmed(&provider, limits)?,
        };
        Ok(Self {
            store,
            #[cfg(target_os = "linux")]
            settings,
        })
    }

    fn verify_existing(
        location: PrivateLocation,
        job: &Job,
        work: &Work,
    ) -> Result<Opened, Failure> {
        Ok(match Self::open_existing(location, job, work)? {
            Existing::Absent => Opened::Absent,
            Existing::Ready(open) => Opened::Ready(open),
            Existing::RetirementFinished => Opened::RetirementFinished,
        })
    }

    fn open_existing(
        location: PrivateLocation,
        job: &Job,
        work: &Work,
    ) -> Result<Existing, Failure> {
        let dir = location.existing().map_err(|_| Failure::Location)?;
        let owner = dir.as_ref().map(FsLocalStore::lock).transpose()?;
        let retiring = owner
            .as_ref()
            .map(|locked| locked.retirement_pending())
            .transpose()?
            .unwrap_or(false);
        if retiring && !matches!(job.action, Action::Change(Change::Retire, _)) {
            return Err(Failure::Retiring);
        }
        let present = match &owner {
            Some(locked) => retiring || locked.has_store()?,
            None => false,
        };
        if let Action::CheckSetup(proposal) = &job.action
            && (present || location.identity().map_err(|_| Failure::Location)? != proposal.location)
        {
            return Err(Failure::Changed);
        }
        job.check_review(&Disk)?;
        work.check()?;
        #[cfg(target_os = "macos")]
        let provider = provider()?;
        #[cfg(target_os = "linux")]
        let settings = Settings::inspect(&Disk, &job.target.enrollment)?;
        #[cfg(target_os = "linux")]
        let provider = {
            let values = match &job.action {
                Action::CheckSetup(proposal) => {
                    settings.check(&proposal.settings)?;
                    &proposal.settings.values
                }
                _ => match &settings.saved {
                    Some(saved) => &saved.values,
                    None if !present => return Ok(Existing::Absent),
                    None => return Err(Failure::Enrollment),
                },
            };
            provider(values, job.action.interactive(super::terminal()), work)?
        };
        work.check()?;
        if !present {
            provider.verify_uninitialized()?;
            // A missing directory cannot be locked. Verify absence again
            // against the original open prefix, not a new path lookup.
            match owner {
                Some(locked) if !locked.has_store()? => {}
                None if location.existing().map_err(|_| Failure::Changed)?.is_none() => {}
                _ => return Err(Failure::Changed),
            }
            return Ok(Existing::Absent);
        }
        let owner = owner
            .ok_or(Failure::Missing)?
            .cancel_on(work.cancel.clone());
        if retiring {
            job.check_review(&Disk)?;
            owner.finish_retirement_confirmed(&provider)?;
            return Ok(Existing::RetirementFinished);
        }
        Ok(Existing::Ready(Box::new(Self {
            store: owner.open(&provider)?,
            #[cfg(target_os = "linux")]
            settings: settings.saved.ok_or(Failure::Enrollment)?,
        })))
    }

    // The handle can outlive the calling terminal. A provider used for a
    // change must relay to this operation, never a previous caller's TTY.
    fn change_provider(&self, _job: &Job, work: &Work) -> Result<Provider, Failure> {
        #[cfg(target_os = "linux")]
        let service = provider(
            &self.settings.values,
            _job.action.interactive(super::terminal()),
            work,
        )?;
        #[cfg(target_os = "macos")]
        let service = provider()?;
        work.check()?;
        Ok(service)
    }

    fn check_enrollment(&self, _target: &Target) -> Result<(), Failure> {
        #[cfg(target_os = "linux")]
        if Settings::inspect(&Disk, &_target.enrollment)?
            .saved
            .as_ref()
            != Some(&self.settings)
        {
            return Err(Failure::Enrollment);
        }
        Ok(())
    }
}

impl Handle for Open {
    fn store_id(&self) -> Result<[u8; 16], Failure> {
        Ok(self.store.checkpoint()?.identity.store)
    }

    fn local(&self) -> &dyn LocalStore {
        &self.store
    }

    fn preflight(&self, puts: &[StoreRecord]) -> Result<(), Failure> {
        Ok(self.store.preflight_puts(puts)?)
    }

    fn publisher(
        &self,
        job: &Job,
        request: &publisher::Request,
        work: &Work,
    ) -> Result<publisher::Status, Failure> {
        let provider = self.change_provider(job, work)?;
        let owner = publisher::Owner {
            target: &job.target,
            account_id: &|| {
                self.check_enrollment(&job.target)?;
                self.store_id()
            },
            store: &self.store,
            keys: &self.store.signing(&provider),
            work,
        };
        // The control response carries no installation permit. The future
        // release coordinator must consume it here, inside the owner gate.
        Ok(tokio::runtime::Handle::current()
            .block_on(owner.execute(request))?
            .status())
    }

    fn verify(&self, target: &Target) -> Outcome {
        self.check_enrollment(target)?;
        // A cached checkpoint ID alone says nothing about current access
        // or the continued presence of every authenticated row.
        tokio::runtime::Handle::current()
            .block_on(self.store.verified_generation())?
            .ok_or(Failure::Corrupt)?;
        if let Some(snapshot) = self.store.pending_restore()? {
            return Ok(Report::ReadOnly {
                source: snapshot.checkpoint.identity.store,
                generation: snapshot.checkpoint.identity.generation,
                revision: snapshot.checkpoint.revision,
            });
        }
        Ok(match self.store.pending_rotation()? {
            Some(selected) => Report::Pending(selected.into()),
            None => Report::Verified,
        })
    }

    fn rotate(&self, job: &Job, work: &Work) -> Outcome {
        let provider = self.change_provider(job, work)?;
        Ok(match self.store.rotate_confirmed(&provider)? {
            Rotation::Rotated => Report::Rotated,
            Rotation::Cleaned(selected) => Report::Cleaned(selected.into()),
        })
    }

    fn retire(self: Box<Self>, job: &Job, work: &Work) -> Result<(), Failure> {
        let provider = self.change_provider(job, work)?;
        Ok(self.store.retire_confirmed(&provider)?)
    }
}
