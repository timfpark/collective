//! The OS provider and SQLite never leave this owner. The account lock
//! precedes provider lookup and stays with the store through recovery.

use std::io;
use std::path::Path;

use collective_storage::{LocalStore, StoreKeyProvider};
use collective_storage_fs::{FsLocalStore, Limits, PrivateLocation};

#[cfg(target_os = "linux")]
use super::enrollment::{Saved, Settings};
use super::owner::{AccountStoreBackend, Handle, Work};
use super::{Action, Approval, Failure, Job, Target, publisher};

pub(super) struct Disk;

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

    let setup = matches!(action, Action::Prepare(_) | Action::Publisher(_));
    let service = if action.interactive(super::terminal()) {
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
            Action::Prepare(approval) => Some(Open::create(location, job, approval, work)?),
            Action::Verify { .. } | Action::Publisher(_) => {
                Open::verify_existing(location, job, work)?
            }
        };
        Ok(opened.map(|handle| Box::new(handle) as Box<dyn Handle>))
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
            Some(saved) => (provider(&saved.values, &_job.action, work)?, saved),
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
        #[cfg(target_os = "macos")]
        let provider = provider()?;
        #[cfg(target_os = "linux")]
        let provider = provider(&self.settings.values, &job.action, work)?;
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

    fn verify(&self, target: &Target) -> Result<(), Failure> {
        self.check_enrollment(target)?;
        // A cached checkpoint ID alone says nothing about current access
        // or the continued presence of every authenticated row.
        tokio::runtime::Handle::current()
            .block_on(self.store.verified_generation())?
            .ok_or(Failure::Corrupt)?;
        Ok(())
    }
}
