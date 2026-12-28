//! Engine-independent account protection for Linux and macOS (ADRs 0025 and 0026).
//! Keep generation keys in the macOS Data Protection Keychain or an
//! enrolled Linux KeePassXC FreeDesktop Secret Service.
//! No engine, durability barrier or peer operations.

#![cfg(any(target_os = "linux", target_os = "macos"))]

#[cfg(any(target_os = "macos", test))]
mod keychain;
mod keys;
mod private;
mod protection;
mod record;
#[cfg(any(target_os = "linux", test))]
mod secret_service;

#[cfg(target_os = "macos")]
pub use keychain::{MacKeychain, MacKeychainError};
pub use keys::{GenerationKey, SodiumProtection};
pub use private::PrivateDirectory;
pub use protection::VerifiedInventory;
#[cfg(target_os = "linux")]
pub use secret_service::{LinuxCustodyError, LinuxEnrollment, LinuxSecretService, VaultChange};

type Result<T, E = collective_storage::LocalStoreError> = std::result::Result<T, E>;
