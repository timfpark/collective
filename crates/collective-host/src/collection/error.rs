use std::fmt;

use collective_object::{CollectionError, HeadPosition};
use collective_storage::LocalStoreError;

use crate::{EnrollmentError, PublishError, ReadError};

use super::ResolutionWarning;

/// Host decisions distinct from malformed records and invalid signatures.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeadRejection {
    Rollback {
        incoming: HeadPosition,
        floor: HeadPosition,
    },
    EpochFrozen,
    /// Competing bodies were retained for conflict handling, not overwritten.
    Conflict,
    NoVerifiedHead,
    NotNext,
    PendingTipMismatch,
    NotDescendant,
}

impl fmt::Display for HeadRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rollback { incoming, floor } => {
                write!(f, "head {incoming} is below floor {floor}")
            }
            Self::EpochFrozen => f.write_str("publisher equivocation froze this epoch"),
            Self::Conflict => f.write_str("competing signed heads at the same position"),
            Self::NoVerifiedHead => f.write_str("no verified collection head"),
            Self::NotNext => {
                f.write_str("publication does not extend the current head position and hash")
            }
            Self::PendingTipMismatch => {
                f.write_str("publication does not match the pending local tip")
            }
            Self::NotDescendant => f.write_str("could not verify ancestry from the current commit"),
        }
    }
}

/// Collection operations preserve the underlying format, read and transaction
/// failures, including incomplete rollback of local storage mutations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CollectionStateError {
    UnknownCollection,
    InvalidPetname,
    GovernanceFrozen,
    /// The candidate is not a known fork, or disagrees with a trusted prefix.
    UntrustedPolicy,
    /// No matching open conflict or retained supersession at this position.
    NoConflict,
    /// The signed successor or candidate set changed since preparation or audit.
    StaleResolution,
    InvalidResolution(&'static str),
    /// The caller would otherwise promote or publish without surfacing an
    /// outstanding reader warning. Does not lower the verified floor.
    ResolutionWarnings(Vec<ResolutionWarning>),
    Enrollment(EnrollmentError),
    Verification(CollectionError),
    Head(HeadRejection),
    Target(ReadError),
    Storage(PublishError),
}

impl From<HeadRejection> for CollectionStateError {
    fn from(value: HeadRejection) -> Self {
        Self::Head(value)
    }
}

impl From<CollectionError> for CollectionStateError {
    fn from(value: CollectionError) -> Self {
        match value {
            CollectionError::HeadRollback { incoming, floor } => {
                HeadRejection::Rollback { incoming, floor }.into()
            }
            other => Self::Verification(other),
        }
    }
}

impl From<ReadError> for CollectionStateError {
    fn from(value: ReadError) -> Self {
        Self::Target(value)
    }
}

impl From<EnrollmentError> for CollectionStateError {
    fn from(value: EnrollmentError) -> Self {
        Self::Enrollment(value)
    }
}

impl From<PublishError> for CollectionStateError {
    fn from(value: PublishError) -> Self {
        Self::Storage(value)
    }
}

impl From<LocalStoreError> for CollectionStateError {
    fn from(value: LocalStoreError) -> Self {
        Self::Storage(value.into())
    }
}

impl fmt::Display for CollectionStateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownCollection => f.write_str("no accepted collection policy"),
            Self::InvalidPetname => f.write_str("empty collection petname or control character"),
            Self::GovernanceFrozen => {
                f.write_str("conflicting governance policies froze the collection")
            }
            Self::UntrustedPolicy => f.write_str("unknown or permanently rejected policy branch"),
            Self::NoConflict => f.write_str("no matching collection conflict"),
            Self::StaleResolution => f.write_str("the conflict or resolving head has changed"),
            Self::InvalidResolution(detail) => write!(f, "cannot resolve conflict: {detail}"),
            Self::ResolutionWarnings(warnings) => {
                for warning in warnings {
                    writeln!(f, "{warning}")?;
                }
                Ok(())
            }
            Self::Enrollment(err) => err.fmt(f),
            Self::Verification(err) => err.fmt(f),
            Self::Head(err) => err.fmt(f),
            Self::Target(err) => err.fmt(f),
            Self::Storage(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for CollectionStateError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Verification(err) => Some(err),
            Self::Enrollment(err) => Some(err),
            Self::Target(err) => Some(err),
            Self::Storage(err) => Some(err),
            _ => None,
        }
    }
}
