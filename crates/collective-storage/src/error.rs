//! Typed local storage error model (ADRs 0001, 0006, 0008, and 0011).
//!
//! [`LocalStoreError`] distinguishes locally unretained objects
//! ([`LocalStoreError::UnavailableLocally`], never proof that an object is
//! missing from a collection) from capacity-budget limits, local data
//! corruption, pin-eviction protection, and underlying filesystem or database
//! I/O failures.

use std::fmt;

use collective_object::Cid;

/// Failure returned by [`crate::LocalStore`] operations and pure capacity
/// budget checks (ADRs 0001, 0006, 0008, and 0011).
///
/// ADR 0006 establishes the four core local storage failure classes
/// (`UnavailableLocally`, `CapacityExceeded`, `CorruptLocalData`, and `Io`),
/// while ADR 0008 requires a zero-tolerance pinned-object non-eviction
/// invariant (`pinned_eviction_count == 0`), enforced directly by
/// [`Self::Pinned`] when a caller attempts to delete a pinned CID without
/// unpinning it first.
#[derive(Clone, Debug, PartialEq, Eq)]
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
    /// mutable metadata state is damaged (ADR 0006, ADR 0011).
    CorruptLocalData(String),
    /// Caller attempted to delete or evict a locally pinned object without
    /// unpinning it first (enforces ADR 0008's `pinned_eviction_count == 0`
    /// invariant).
    Pinned(Cid),
    /// Underlying filesystem or local database I/O failure (ADR 0006).
    Io(String),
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
            Self::Pinned(cid) => {
                write!(f, "cannot delete or evict pinned object {cid}")
            }
            Self::Io(detail) => write!(f, "local storage I/O error: {detail}"),
        }
    }
}

impl std::error::Error for LocalStoreError {}
