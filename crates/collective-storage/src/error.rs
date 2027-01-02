//! Typed local storage error model (ADRs 0001, 0006, 0008, 0011, 0025 and 0026).
//!
//! [`LocalStoreError`] distinguishes locally unretained objects
//! ([`LocalStoreError::UnavailableLocally`], never proof that an object is
//! missing from a collection) from capacity-budget limits, local data
//! corruption, pin-eviction protection, ownership, key access, uncertain
//! durability and underlying filesystem or database I/O failures.

use std::fmt;

use collective_object::Cid;

/// Failures of the local protection service, never a reason to initialize a
/// replacement store. Do not include provider diagnostics or key material.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProtectionError {
    Locked,
    Denied,
    Cancelled,
    Unavailable,
    /// The service or its configuration cannot provide the required protection.
    Unsupported,
    MissingKey,
    /// An interrupted creation left a provider item without a verified store.
    IncompleteCreation,
    /// A wrong key and an unauthenticated store header are indistinguishable.
    CannotVerifyStore,
    /// The recovery pipe did not supply exactly one usable key.
    InvalidBackupKey,
    /// A wrong recovery key and damaged archive bytes are indistinguishable.
    CannotVerifyBackup,
    /// Restored data is readable, but not yet safe to advance.
    ReconciliationRequired,
    EntropyUnavailable,
    /// A blinded name is already bound to a different logical record.
    LookupCollision,
}

impl fmt::Display for ProtectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Locked => "local store locked; unlock the key service and reopen",
            Self::Denied => "local key access denied; restore access and reopen",
            Self::Cancelled => "local key access cancelled; unlock the key service and reopen",
            Self::Unavailable => "local protection service unavailable; restore access and reopen",
            Self::Unsupported => "unsupported local key service or protection settings",
            Self::MissingKey => "local store key missing; recover the original store and key",
            Self::IncompleteCreation => {
                "incomplete store creation; preserve the store and key for recovery"
            }
            Self::CannotVerifyStore => "Cannot verify this store with this key.",
            Self::InvalidBackupKey => "expected one 32-byte key from a private pipe",
            Self::CannotVerifyBackup => "cannot verify this backup with this key",
            Self::ReconciliationRequired => "restored store is read-only until reconciled",
            Self::EntropyUnavailable => "local protection randomness unavailable",
            Self::LookupCollision => "blinded lookup collision; refusing to substitute a record",
        })
    }
}

impl std::error::Error for ProtectionError {}

/// Failure returned by [`crate::LocalStore`] operations and pure capacity
/// budget checks (ADRs 0001, 0006, 0008, and 0011).
///
/// ADR 0006 establishes the four core local storage failure classes
/// (`UnavailableLocally`, `CapacityExceeded`, `CorruptLocalData`, and `Io`),
/// while ADR 0008 requires a zero-tolerance pinned-object non-eviction
/// invariant (`pinned_eviction_count == 0`), enforced directly by
/// [`Self::Pinned`] when a caller attempts to delete a pinned CID without
/// unpinning it first.
#[derive(Clone, PartialEq, Eq)]
pub enum LocalStoreError {
    /// Object is not stored on this host.
    ///
    /// Signals "not retained here" — never proof that the object is missing
    /// from the collection (ADR 0001, ADR 0006).
    UnavailableLocally,
    /// Writing an object or local metadata entry, lowering the configured
    /// budget, or planning eviction would breach the host's configured storage
    /// limit (ADR 0001, ADR 0006, ADR 0008).
    CapacityExceeded {
        /// Exact bytes required for the operation to succeed (always strictly
        /// greater than `available_bytes` without `u64` overflow).
        requested_bytes: u64,
        /// Exact bytes currently available (or reclaimable from unpinned
        /// objects) within the budget.
        available_bytes: u64,
        /// Configured storage capacity budget ceiling in bytes.
        budget_bytes: u64,
    },
    /// Local stored object bytes failed CID integrity verification or local
    /// records failed authentication or inventory verification.
    CorruptLocalData(String),
    /// The account store cannot be safely accessed with this capability.
    Protection(ProtectionError),
    /// Another owner holds the account lock. Do not take over.
    Busy,
    /// The commit decision is uncertain. Block mutations (including flush)
    /// and garbage collection until explicit, authenticated recovery.
    OutcomeUnknown,
    /// Caller attempted to delete or evict a locally pinned object without
    /// unpinning it first (enforces ADR 0008's `pinned_eviction_count == 0`
    /// invariant). The CID is for the caller, not diagnostics.
    Pinned(Cid),
    /// Underlying filesystem or local database I/O failure (ADR 0006).
    Io(String),
}

impl fmt::Debug for LocalStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnavailableLocally => f.write_str("UnavailableLocally"),
            Self::CapacityExceeded {
                requested_bytes,
                available_bytes,
                budget_bytes,
            } => f
                .debug_struct("CapacityExceeded")
                .field("requested_bytes", requested_bytes)
                .field("available_bytes", available_bytes)
                .field("budget_bytes", budget_bytes)
                .finish(),
            Self::CorruptLocalData(detail) => {
                f.debug_tuple("CorruptLocalData").field(detail).finish()
            }
            Self::Protection(error) => f.debug_tuple("Protection").field(error).finish(),
            Self::Busy => f.write_str("Busy"),
            Self::OutcomeUnknown => f.write_str("OutcomeUnknown"),
            Self::Pinned(_) => f.write_str("Pinned(<redacted>)"),
            Self::Io(detail) => f.debug_tuple("Io").field(detail).finish(),
        }
    }
}

impl LocalStoreError {
    /// Return `true` if the requested object is simply not held locally.
    #[must_use]
    pub const fn is_unavailable_locally(&self) -> bool {
        matches!(self, Self::UnavailableLocally)
    }

    /// Return `true` if the operation would exceed the configured capacity
    /// budget.
    #[must_use]
    pub const fn is_capacity_exceeded(&self) -> bool {
        matches!(self, Self::CapacityExceeded { .. })
    }

    /// Return `true` if local stored data failed integrity verification or
    /// local state is damaged.
    #[must_use]
    pub const fn is_corrupt_local_data(&self) -> bool {
        matches!(self, Self::CorruptLocalData(_))
    }

    /// Return `true` if deletion was refused because the target CID is pinned.
    #[must_use]
    pub const fn is_pinned(&self) -> bool {
        matches!(self, Self::Pinned(_))
    }

    /// Return `true` if an underlying filesystem or database I/O error
    /// occurred.
    #[must_use]
    pub const fn is_io(&self) -> bool {
        matches!(self, Self::Io(_))
    }
}

impl fmt::Display for LocalStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnavailableLocally => f.write_str("object is unavailable locally on this host"),
            Self::CapacityExceeded {
                requested_bytes,
                available_bytes,
                budget_bytes,
            } => write!(
                f,
                "local storage capacity exceeded: need {requested_bytes} bytes, only {available_bytes} bytes available (budget: {budget_bytes} bytes)"
            ),
            Self::CorruptLocalData(detail) => write!(f, "corrupt local storage data: {detail}"),
            Self::Protection(error) => error.fmt(f),
            Self::Busy => f.write_str("local store busy; another owner holds the lock"),
            Self::OutcomeUnknown => f.write_str(
                "Outcome unknown. Reopen and verify the recorded outcome before retrying.",
            ),
            Self::Pinned(_) => f.write_str("cannot delete or evict a pinned object"),
            Self::Io(detail) => write!(f, "local storage I/O error: {detail}"),
        }
    }
}

impl From<ProtectionError> for LocalStoreError {
    fn from(error: ProtectionError) -> Self {
        Self::Protection(error)
    }
}

impl std::error::Error for LocalStoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Protection(error) => Some(error),
            _ => None,
        }
    }
}
