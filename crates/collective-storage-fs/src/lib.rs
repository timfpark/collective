//! Engine-independent account protection for Linux and macOS (ADRs 0025 and 0026).
//! macOS can keep generation keys in the Data Protection Keychain.
//! No engine, durability barrier or peer operations.

#![cfg(any(target_os = "linux", target_os = "macos"))]

#[cfg(any(target_os = "macos", test))]
mod keychain;
mod keys;
mod private;
mod protection;
mod record;

#[cfg(target_os = "macos")]
pub use keychain::{MacKeychain, MacKeychainError};
pub use keys::{GenerationKey, SodiumProtection};
pub use private::PrivateDirectory;
pub use protection::VerifiedInventory;

type Result<T, E = collective_storage::LocalStoreError> = std::result::Result<T, E>;
