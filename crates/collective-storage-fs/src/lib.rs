//! Account storage for Linux and macOS (ADRs 0025, 0026 and 0031).
//! Keep generation keys in the macOS Data Protection Keychain or an
//! enrolled Linux KeePassXC FreeDesktop Secret Service.
//! The internal SQLite adapter stages protected objects, metadata and pins
//! under logical and physical limits. No public `LocalStore` or recovery yet.

#![cfg(any(target_os = "linux", target_os = "macos"))]

#[cfg(any(target_os = "macos", test))]
mod keychain;
mod keys;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "internal until LocalStore integration (#347)")
)]
mod objects;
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
