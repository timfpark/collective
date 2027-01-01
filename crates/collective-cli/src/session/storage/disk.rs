//! The OS provider and SQLite never leave this owner. The account lock
//! precedes provider lookup and stays with the store through recovery.

use std::io;
use std::path::Path;

use collective_storage::{LocalStore, StoreKeyProvider};
use collective_storage_fs::{FsLocalStore, Limits, PrivateLocation, VerifiedBackup};

#[cfg(target_os = "linux")]
use super::enrollment::{Saved, Settings};
use super::owner::{AccountStoreBackend, Handle, Work};
use super::{Action, Approval, Failure, Job, Report, Target};

pub(super) struct Disk;

pub(super) struct Open {
    pub store: FsLocalStore,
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
    interactive: bool,
    setup: bool,
    work: &Work,
) -> Result<collective_storage_fs::LinuxSecretService, Failure> {
    use collective_storage::ProtectionError;
    use collective_storage_fs::{LinuxSecretService, VaultChange};

    let service = if interactive {
        let confirm = work.confirmation();
        LinuxSecretService::interactive(enrollment.provider(), move |change| {
            if setup && change == VaultChange::Created && confirm() {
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

    fn open(&self, job: &Job, work: &Work) -> Result<Option<Box<dyn Handle>>, Failure> {
        let location = self
            .inspect(&job.target.account)
            .map_err(|_| Failure::Location)?;
        let opened = match &job.action {
            Action::Prepare(approval) => {
                Some(Open::create(location, &job.target, approval, work, None)?)
            }
            Action::Verify { .. } => Open::verify_existing(location, job, work)?,
        };
        Ok(opened.map(|handle| Box::new(handle) as Box<dyn Handle>))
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
        let open = Self::verify_existing(location, &job, work)?.ok_or(Failure::Missing)?;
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
            let provider = provider(&approval.settings.values, true, true, work)?;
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
        _job: &Job,
        work: &Work,
    ) -> Result<Option<Self>, Failure> {
        let dir = location.existing().map_err(|_| Failure::Location)?;
        let owner = dir.as_ref().map(FsLocalStore::lock).transpose()?;
        let present = match &owner {
            Some(locked) => locked.has_store()?,
            None => false,
        };
        work.check()?;
        #[cfg(target_os = "macos")]
        let provider = provider()?;
        #[cfg(target_os = "linux")]
        let (provider, settings) = match Settings::inspect(&Disk, &_job.target.enrollment)?.saved {
            Some(saved) => (
                provider(
                    &saved.values,
                    _job.action.interactive(super::terminal()),
                    false,
                    work,
                )?,
                saved,
            ),
            None if !present => return Ok(None),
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
            return Ok(None);
        }
        let store = owner
            .ok_or(Failure::Missing)?
            .cancel_on(work.cancel.clone())
            .open(&provider)?;
        Ok(Some(Self {
            store,
            #[cfg(target_os = "linux")]
            settings,
        }))
    }
}

impl Handle for Open {
    fn verify(&self, _target: &Target) -> Result<Report, Failure> {
        #[cfg(target_os = "linux")]
        if Settings::inspect(&Disk, &_target.enrollment)?
            .saved
            .as_ref()
            != Some(&self.settings)
        {
            return Err(Failure::Enrollment);
        }
        // A cached checkpoint ID alone says nothing about current access
        // or the continued presence of every authenticated row.
        tokio::runtime::Handle::current()
            .block_on(self.store.verified_generation())?
            .ok_or(Failure::Corrupt)?;
        Ok(match self.store.pending_restore()? {
            Some(snapshot) => Report::ReadOnly {
                source: snapshot.checkpoint.identity.store,
                generation: snapshot.checkpoint.identity.generation,
                revision: snapshot.checkpoint.revision,
            },
            None => Report::Verified,
        })
    }
}
