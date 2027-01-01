//! The OS provider and SQLite never leave this owner. The account lock
//! precedes provider lookup and stays with the store through recovery.

use std::io;
use std::path::Path;

use collective_storage::{LocalStore, StoreKeyProvider};
#[cfg(target_os = "linux")]
use collective_storage_fs::LinuxSecretService as Provider;
#[cfg(target_os = "macos")]
use collective_storage_fs::MacKeychain as Provider;
use collective_storage_fs::{FsLocalStore, Limits, PendingRotation, PrivateLocation, Rotation};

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

struct Open {
    store: FsLocalStore,
    #[cfg(target_os = "linux")]
    settings: Saved,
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
    action: &Action,
    work: &Work,
) -> Result<collective_storage_fs::LinuxSecretService, Failure> {
    use collective_storage::ProtectionError;
    use collective_storage_fs::{LinuxSecretService, VaultChange};

    let service = if action.interactive(super::terminal()) {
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
                location, job, approval, work,
            )?))),
            Action::Verify { .. } | Action::Change(..) | Action::Publisher(_) => {
                Open::verify_existing(location, job, work)
            }
        }
    }
}

impl Open {
    fn create(
        location: PrivateLocation,
        _job: &Job,
        approval: &Approval,
        work: &Work,
    ) -> Result<Self, Failure> {
        if location.identity().map_err(|_| Failure::Location)? != approval.location {
            return Err(Failure::Changed);
        }
        #[cfg(target_os = "linux")]
        let file = Settings::inspect(&Disk, &_job.target.enrollment)?;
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
            let provider = provider(&approval.settings.values, &_job.action, work)?;
            provider.verify_uninitialized()?;
            work.check()?;
            (provider, file.install(&approval.settings)?)
        };
        work.check()?;
        let limits = approval.limits;
        let store = owner.create_confirmed(&provider, Limits::new(limits.logical, limits.disk))?;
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
        job.check_review(&Disk)?;
        work.check()?;
        #[cfg(target_os = "macos")]
        let provider = provider()?;
        #[cfg(target_os = "linux")]
        let (provider, settings) = match Settings::inspect(&Disk, &job.target.enrollment)?.saved {
            Some(saved) => (provider(&saved.values, &job.action, work)?, saved),
            None if !present => return Ok(Opened::Absent),
            None => return Err(Failure::Enrollment),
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
            return Ok(Opened::Absent);
        }
        let owner = owner
            .ok_or(Failure::Missing)?
            .cancel_on(work.cancel.clone());
        if retiring {
            job.check_review(&Disk)?;
            owner.finish_retirement_confirmed(&provider)?;
            return Ok(Opened::RetirementFinished);
        }
        Ok(Opened::Ready(Box::new(Self {
            store: owner.open(&provider)?,
            #[cfg(target_os = "linux")]
            settings,
        })))
    }

    // The handle can outlive the calling terminal. A provider used for a
    // change must relay to this operation, never a previous caller's TTY.
    fn change_provider(&self, _job: &Job, work: &Work) -> Result<Provider, Failure> {
        #[cfg(target_os = "linux")]
        let service = provider(&self.settings.values, &_job.action, work)?;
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
                Ok(self.store.checkpoint()?.identity.store)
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
