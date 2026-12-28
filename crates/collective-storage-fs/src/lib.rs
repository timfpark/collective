//! Engine-independent account protection for Linux and macOS (ADRs 0025 and 0026).
//! No key service, engine, durability barrier or peer operations.

#![cfg(any(target_os = "linux", target_os = "macos"))]

mod keys;
mod private;
mod protection;
mod record;

pub use keys::{GenerationKey, SodiumProtection};
pub use private::PrivateDirectory;
pub use protection::VerifiedInventory;

type Result<T, E = collective_storage::LocalStoreError> = std::result::Result<T, E>;
