//! One application-private Data Protection Keychain namespace per login.
//! Only the signed macOS bridge can construct a production provider.

use std::fmt;
use std::sync::Arc;

use collective_storage::{
    LocalStoreError, ProtectionError, StoreIdentity, StoreKeyProvider, StoreProtection,
};

use crate::objects::GenerationProvider;
use crate::signing::{DailyKey, Lookup, SigningProvider, opaque_name};
use crate::{Result, SodiumProtection};

#[cfg(target_os = "macos")]
mod native;
#[cfg(test)]
pub(crate) mod tests;

/// Setup failures are actionable without disclosing an OS diagnostic, an
/// item selector or any key bytes. Store operations use `ProtectionError`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MacKeychainError {
    UntrustedBundle,
    MissingEntitlement,
    LoginRequired,
    Cancelled,
    Access(ProtectionError),
}

impl fmt::Display for MacKeychainError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UntrustedBundle => f.write_str(
                "use the signed Collective app bundle with its embedded provisioning profile",
            ),
            Self::MissingEntitlement => f.write_str(
                "reinstall the signed bundle authorized for its private Keychain access group",
            ),
            Self::LoginRequired => f.write_str(
                "use the Data Protection Keychain from the owning user's login session, not a system daemon",
            ),
            Self::Cancelled => f.write_str("Keychain access cancelled; unlock and reopen"),
            Self::Access(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for MacKeychainError {}

impl From<MacKeychainError> for ProtectionError {
    fn from(error: MacKeychainError) -> Self {
        match error {
            MacKeychainError::Access(error) => error,
            MacKeychainError::LoginRequired => Self::Locked,
            MacKeychainError::UntrustedBundle
            | MacKeychainError::MissingEntitlement
            | MacKeychainError::Cancelled => Self::Denied,
        }
    }
}

// Security.framework OSStatus values. Only an explicit errSecItemNotFound
// can establish absence. Never pass through a provider message or query.
const NOT_FOUND: i32 = -25300;

fn status(code: i32) -> Result<(), MacKeychainError> {
    use MacKeychainError::*;
    Err(match code {
        0 => return Ok(()),
        -67062 => UntrustedBundle, // errSecCSUnsigned
        -34018 => MissingEntitlement,
        -60500 => LoginRequired, // errSessionInvalidId
        -128 => Cancelled,       // errSecUserCanceled
        -25308 | -25315 => Access(ProtectionError::Locked), // interaction disallowed/required
        -25293 | -25243 | -34020 => Access(ProtectionError::Denied),
        NOT_FOUND => Access(ProtectionError::MissingKey),
        -25299 => Access(ProtectionError::IncompleteCreation), // errSecDuplicateItem
        -26275 => Access(ProtectionError::CannotVerifyStore),  // errSecDecode
        _ => Access(ProtectionError::Unavailable),
    })
}

fn access(code: i32) -> Result<(), ProtectionError> {
    status(code).map_err(Into::into)
}

trait SecItem: Send + Sync {
    fn check_login(&self) -> i32;
    fn probe(&self, account: Option<&str>) -> i32;
    fn add(&self, item: Item<'_>, key: &[u8]) -> i32;
    fn read(&self, item: Item<'_>, key: &mut [u8]) -> i32;
    fn delete(&self, account: &str) -> i32;
}

// The original service is reserved for storage, including every legacy
// item and orphan. A daily item's service is its opaque lookup identifier.
#[derive(Clone, Copy)]
enum Item<'a> {
    Storage(&'a str),
    Daily(&'a str),
}

fn account(id: StoreIdentity) -> String {
    format!(
        "{:032x}.{:032x}",
        u128::from_be_bytes(id.store),
        u128::from_be_bytes(id.generation)
    )
}

/// Owner-only `StoreKeyProvider` for a single account store on this Mac.
/// Hold the exclusive account lock across all calls, including rotation.
/// A fresh item read confirms key continuity, **not** a durable checkpoint:
/// after flushing, unlock again and verify the checkpoint before switching.
pub struct MacKeychain(Arc<dyn SecItem>);

impl MacKeychain {
    /// Validate the running signed bundle, private group and login session.
    /// This does not create an item, prompt, unlock or open a store.
    #[cfg(target_os = "macos")]
    pub fn new() -> Result<Self, MacKeychainError> {
        Self::connect(Arc::new(native::DataProtection))
    }

    fn connect(items: Arc<dyn SecItem>) -> Result<Self, MacKeychainError> {
        status(items.check_login())?;
        let probe = items.probe(None);
        if probe != NOT_FOUND {
            status(probe)?;
        }
        Ok(Self(items))
    }

    fn session(&self) -> impl Fn() -> Result<(), ProtectionError> + Send + Sync + 'static {
        let items = self.0.clone();
        move || access(items.check_login())
    }

    fn bind(&self, protection: SodiumProtection) -> Result<Box<dyn StoreProtection>> {
        let items = self.0.clone();
        let checked = protection.require_reopen(move |id, key| {
            access(items.read(Item::Storage(&account(id)), key.as_bytes_mut()))
        })?;
        Ok(Box::new(checked))
    }

    fn signer(&self, id: &Lookup) -> Result<DailyKey> {
        access(self.0.check_login())?;
        DailyKey::load(*id, |bytes| {
            Ok(access(self.0.read(Item::Daily(&opaque_name(id)), bytes))?)
        })
    }
}

impl SigningProvider for MacKeychain {
    fn insert(&self, key: DailyKey) -> Result<()> {
        let id = key.lookup();
        access(self.0.check_login())?;
        key.persist(
            |bytes| Ok(access(self.0.add(Item::Daily(&opaque_name(&id)), bytes))?),
            || self.signer(&id),
        )
    }

    fn with_key<T>(&self, id: &Lookup, use_key: impl FnOnce(&DailyKey) -> Result<T>) -> Result<T> {
        let key = self.signer(id)?;
        let result = use_key(&key)?;
        self.signer(id)?.check(key.role(), &key.public())?;
        Ok(result)
    }
}

impl StoreKeyProvider for MacKeychain {
    fn verify_uninitialized(&self) -> Result<()> {
        match access(self.0.probe(None)) {
            Err(ProtectionError::MissingKey) => Ok(()),
            Ok(()) => Err(ProtectionError::IncompleteCreation.into()),
            Err(error) => Err(error.into()),
        }
    }

    fn provision(&self, previous: Option<StoreIdentity>) -> Result<Box<dyn StoreProtection>> {
        if let Some(old) = previous {
            drop(self.unlock(old)?);
        } else {
            self.verify_uninitialized()?;
        }
        self.create_item(SodiumProtection::fresh_identity(previous)?)
    }

    fn provision_restore(&self) -> Result<Box<dyn StoreProtection>> {
        self.create_item(SodiumProtection::fresh_identity(None)?)
    }

    fn unlock(&self, identity: StoreIdentity) -> Result<Box<dyn StoreProtection>> {
        self.bind(SodiumProtection::unlock(
            identity,
            |id, key| access(self.0.read(Item::Storage(&account(id)), key.as_bytes_mut())),
            self.session(),
        )?)
    }

    fn retire(&self, obsolete: StoreIdentity) -> Result<()> {
        let name = account(obsolete);
        // Deletion alone need not authorize reading a locked item.
        match self.unlock(obsolete) {
            Ok(_) => access(self.0.delete(&name))?,
            Err(LocalStoreError::Protection(ProtectionError::MissingKey)) => {}
            Err(error) => return Err(error),
        }
        if self.0.probe(Some(&name)) != NOT_FOUND {
            return Err(LocalStoreError::OutcomeUnknown);
        }
        Ok(())
    }
}

impl GenerationProvider for MacKeychain {
    fn require_absent(&self, id: StoreIdentity) -> Result<()> {
        match access(self.0.probe(Some(&account(id)))) {
            Err(ProtectionError::MissingKey) => Ok(()),
            Ok(()) => Err(ProtectionError::IncompleteCreation.into()),
            Err(error) => Err(error.into()),
        }
    }

    fn create_item(&self, id: StoreIdentity) -> Result<Box<dyn StoreProtection>> {
        // Never undo a successful add on a subsequent failure. The owner
        // must recover the one-sided state, not silently replace the key.
        self.bind(SodiumProtection::provision_at(
            id,
            |id, key| access(self.0.add(Item::Storage(&account(id)), key.as_bytes())),
            self.session(),
        )?)
    }
}
