//! Account storage for Linux and macOS (ADRs 0025, 0026 and 0031).
//! Keep generation keys in the macOS Data Protection Keychain or an
//! enrolled Linux KeePassXC FreeDesktop Secret Service.
//! [`FsLocalStore`] commits protected objects, metadata and pins in SQLite
//! WAL under an exclusive account lock and logical and physical limits.

#![cfg(any(target_os = "linux", target_os = "macos"))]

#[cfg(any(target_os = "macos", test))]
mod keychain;
mod keys;
mod objects;
mod private;
mod protection;
mod record;
#[cfg(any(target_os = "linux", test))]
mod secret_service;
pub mod signing;

#[cfg(target_os = "macos")]
pub use keychain::{MacKeychain, MacKeychainError};
pub use keys::{GenerationKey, SodiumProtection};
#[cfg(feature = "parity-harness")]
pub use objects::parity_harness;
pub use objects::{
    ArchiveLocation, BackupPipe, BackupSnapshot, FsLocalStore, Limits, LockedAccount,
    PendingRotation, RetentionSource, Rotation, VerifiedBackup,
};
pub use private::{PrivateDirectory, PrivateLocation, account_home};
pub use protection::VerifiedInventory;
#[cfg(target_os = "linux")]
pub use secret_service::{LinuxCustodyError, LinuxEnrollment, LinuxSecretService, VaultChange};

type Result<T, E = collective_storage::LocalStoreError> = std::result::Result<T, E>;
