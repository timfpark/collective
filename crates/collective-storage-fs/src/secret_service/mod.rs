//! Linux custody on an enrolled KeePassXC FreeDesktop Secret Service.
//! Use the libsecret protocol directly: no backend discovery, automatic
//! keyring startup, default collection or plaintext transfer fallback.

mod bus;
mod items;
mod login;
#[cfg(test)]
mod tests;
mod transfer;

use std::fmt;
use std::sync::Arc;

use collective_storage::{
    LocalStoreError, ProtectionError, StoreIdentity, StoreKeyProvider, StoreProtection,
};

use crate::objects::GenerationProvider;
use crate::signing::{DailyKey, Lookup, SigningProvider};
use crate::{Result, SodiumProtection, keys};
use bus::Client;
use items::{Item, Lease};
pub use login::LinuxEnrollment;

type Access<T> = Result<T, ProtectionError>;
type Confirm = dyn Fn(VaultChange) -> Result<(), LinuxCustodyError> + Send + Sync;

fn child<'a>(parent: &str, path: &'a str) -> Access<&'a str> {
    path.strip_prefix(parent)
        .and_then(|suffix| suffix.strip_prefix('/'))
        .filter(|name| !name.is_empty() && !name.contains('/'))
        .ok_or(ProtectionError::Unsupported)
}

/// Safe Linux setup error and guidance for a `LocalStoreError::Protection`
/// returned by this provider. Never includes raw bus or provider diagnostics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LinuxCustodyError(pub ProtectionError);

impl fmt::Display for LinuxCustodyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use ProtectionError::*;
        f.write_str("KeePassXC FreeDesktop Secret Service: ")?;
        match self.0 {
            Unsupported => f.write_str(
                "unsupported setup; use the enrolled executable and a dedicated, \
                 password-protected vault saved on this computer",
            ),
            Locked | Denied | Cancelled | Unavailable => {
                write!(f, "{} in the owning account's login session", self.0)
            }
            MissingKey | IncompleteCreation => write!(
                f,
                "{}. Check the account, machine and volume. Preserve both sides \
                    or restore a verified backup",
                self.0
            ),
            CannotVerifyStore
            | EntropyUnavailable
            | LookupCollision
            | InvalidBackupKey
            | CannotVerifyBackup
            | ReconciliationRequired => self.0.fmt(f),
        }
    }
}

impl std::error::Error for LinuxCustodyError {}

impl From<ProtectionError> for LinuxCustodyError {
    fn from(error: ProtectionError) -> Self {
        Self(error)
    }
}

impl From<LinuxCustodyError> for LocalStoreError {
    fn from(error: LinuxCustodyError) -> Self {
        Self::Protection(error.0)
    }
}

/// A vault change requiring save, close and reopen from local disk.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VaultChange {
    Created,
    Deleted,
}

/// Owner-only provider. Hold the exclusive account lock across the entire
/// operation, including confirmation. Construction disables process dumps.
/// Reopen and authenticate the flushed store before switching generations.
pub struct LinuxSecretService {
    client: Client,
    confirm: Option<Box<Confirm>>,
}

impl LinuxSecretService {
    /// Read existing items only, without prompting or attempting an unlock.
    /// Because KeePassXC keeps per-client item authorizations only in memory
    /// per D-Bus connection, a fresh unattended process succeeds without
    /// prompting only when the vault is already unlocked and KeePassXC's
    /// "Confirm access to item" setting is disabled.
    #[cfg(target_os = "linux")]
    pub fn unattended(enrollment: LinuxEnrollment) -> Result<Self, LinuxCustodyError> {
        Self::connect(enrollment, Arc::new(login::LocalLogin), None)
    }

    /// Allow KeePassXC to request item authorization and to confirm changes.
    /// When prompted, choose **Allow** (remember for the session), not
    /// "Allow Once" (which KeePassXC consumes on read so the post-read lock
    /// check fails immediately). Call `provision` or `retire` only on explicit
    /// user request. `confirm` must return success only after the user saved,
    /// closed and reopened the dedicated vault from disk. Return `Cancelled`
    /// if interrupted. The callback receives no selectors, vault paths or key
    /// material.
    #[cfg(target_os = "linux")]
    pub fn interactive(
        enrollment: LinuxEnrollment,
        confirm: impl Fn(VaultChange) -> Result<(), LinuxCustodyError> + Send + Sync + 'static,
    ) -> Result<Self, LinuxCustodyError> {
        Self::connect(
            enrollment,
            Arc::new(login::LocalLogin),
            Some(Box::new(confirm)),
        )
    }

    fn connect(
        enrollment: LinuxEnrollment,
        login: Arc<dyn login::Login>,
        confirm: Option<Box<Confirm>>,
    ) -> Result<Self, LinuxCustodyError> {
        let client = Client::connect(enrollment, login)?;
        keys::disable_dumps()?;
        client.with_session(|_, _| Ok(()))?;
        Ok(Self { client, confirm })
    }

    fn lease(&self, id: StoreIdentity) -> Access<Lease> {
        if id.format_version != keys::VERSION {
            return Err(ProtectionError::CannotVerifyStore);
        }
        Lease::open(
            self.client.fresh()?,
            Item::Storage(id),
            self.confirm.is_some(),
        )
    }
}

impl SigningProvider for LinuxSecretService {
    fn insert(&self, key: DailyKey) -> Result<()> {
        let confirm = self.confirm.as_ref().ok_or(ProtectionError::Denied)?;
        let id = key.lookup();
        key.persist(
            |bytes| Ok(self.client.create(Item::Daily(id), bytes)?),
            || {
                confirm(VaultChange::Created)?;
                Lease::open(self.client.fresh()?, Item::Daily(id), true)?.signer(id)
            },
        )
    }

    fn with_key<T>(&self, id: &Lookup, use_key: impl FnOnce(&DailyKey) -> Result<T>) -> Result<T> {
        let item = Item::Daily(*id);
        let lease = Lease::open(self.client.fresh()?, item, self.confirm.is_some())?;
        let result = use_key(&lease.signer(*id)?)?;
        lease.recheck(item)?;
        Ok(result)
    }
}

impl StoreKeyProvider for LinuxSecretService {
    fn verify_uninitialized(&self) -> Result<()> {
        Ok(self.client.verify_absent(None)?)
    }

    fn provision(&self, previous: Option<StoreIdentity>) -> Result<Box<dyn StoreProtection>> {
        self.confirm.as_ref().ok_or(ProtectionError::Denied)?;
        if let Some(old) = previous {
            drop(self.unlock(old)?);
        } else {
            self.verify_uninitialized()?;
        }
        self.create_item(SodiumProtection::fresh_identity(previous)?)
    }

    fn provision_restore(&self) -> Result<Box<dyn StoreProtection>> {
        self.confirm.as_ref().ok_or(ProtectionError::Denied)?;
        self.create_item(SodiumProtection::fresh_identity(None)?)
    }

    fn unlock(&self, identity: StoreIdentity) -> Result<Box<dyn StoreProtection>> {
        self.lease(identity)?.into_protection(identity)
    }

    fn retire(&self, obsolete: StoreIdentity) -> Result<()> {
        self.confirm.as_ref().ok_or(ProtectionError::Denied)?;
        match self.lease(obsolete) {
            Ok(lease) => lease.delete(obsolete)?,
            Err(ProtectionError::MissingKey) => {}
            Err(error) => return Err(error.into()),
        }
        self.confirm_absent(obsolete)
    }
}

impl GenerationProvider for LinuxSecretService {
    fn authorize_change(&self) -> Result<()> {
        self.confirm.as_ref().ok_or(ProtectionError::Denied)?;
        Ok(self.client.verify()?)
    }

    fn bind_receipt(&self, digest: &mut sha2::Sha256) {
        self.client.bind_receipt(digest);
    }

    fn require_absent(&self, id: StoreIdentity) -> Result<()> {
        self.confirm.as_ref().ok_or(ProtectionError::Denied)?;
        Ok(self.client.verify_absent(Some(Item::Storage(id)))?)
    }

    fn create_item(&self, id: StoreIdentity) -> Result<Box<dyn StoreProtection>> {
        let confirm = self.confirm.as_ref().ok_or(ProtectionError::Denied)?;
        let protection = SodiumProtection::provision_at(
            id,
            |id, key| self.client.create(Item::Storage(id), key.as_bytes()),
            self.client.access(),
        )?;
        // Never roll back a successful add. Only a new connection after
        // the disk round trip can prove the item matches the resident keys.
        confirm(VaultChange::Created)?;
        self.lease(id)?.verify_and_bind(protection)
    }

    fn confirm_absent(&self, obsolete: StoreIdentity) -> Result<()> {
        let confirm = self.confirm.as_ref().ok_or(ProtectionError::Denied)?;
        // A previous, interrupted deletion can be absent in memory only.
        confirm(VaultChange::Deleted)?;
        self.client
            .fresh()
            .and_then(|client| client.verify_absent(Some(Item::Storage(obsolete))))
            .map_err(|_| LocalStoreError::OutcomeUnknown)
    }
}
