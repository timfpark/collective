//! Disposable read-only view over the draft path reader (ADR 0042).
//!
//! The foreground trial owns the bindings, source and cache. Both the driver
//! and the kernel double submit the same requests; neither can fetch a CID.

pub mod benchmark;
mod control;
mod source;
mod view;

#[cfg(all(feature = "linux-fuse", target_os = "linux", target_arch = "x86_64"))]
mod linux;
#[cfg(any(
    test,
    all(feature = "linux-fuse", target_os = "linux", target_arch = "x86_64")
))]
mod receipt;
#[cfg(all(feature = "linux-fuse", target_os = "linux", target_arch = "x86_64"))]
pub use linux::{
    Mounted, TrialSession, check_foreground, network_observation, prepare_trial, run, run_trial,
};

pub use control::{Change, Invalidation, Status};
pub use source::{CACHE_BYTES, Counters, Limits, Snapshot};
pub use view::{Attributes, Listing, Operation, Reply, View};

use collective_fs::EntityError;
use collective_fs::draft::directory::EntryKind;
use collective_fs::draft::file::MAX_DATA_BYTES;
use collective_fs::draft::reader::ReadError;
use collective_object::{FormatPolicy, ObjectError};

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
pub const ROOT: u64 = 1;
pub const MAX_READ: u32 = 128 * 1024;
pub const MAX_READAHEAD: u32 = MAX_DATA_BYTES as u32;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Invalid,
    TooLong,
    Overflow,
    NotDirectory,
    IsDirectory,
    NotJoined,
    Absent,
    Unavailable,
    Corrupt,
    Malformed,
    Unsupported,
    Denied,
    ReadOnly,
    Busy,
    TimedOut,
    Interrupted,
    Stale,
    Invalidation,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotJoined => "not in this view; check the active names",
            Self::Absent => "absent from verified directory; check exact spelling",
            Self::Unavailable => "unavailable; restore the same source or check offline mode",
            Self::Corrupt => "wrong object bytes; check the source",
            Self::Malformed => "inconsistent snapshot; request a corrected edition",
            Self::Unsupported => "unsupported; use a compatible reader",
            Self::Denied | Self::ReadOnly => "account-only, read-only view",
            Self::Busy => "busy or over budget; retry later",
            Self::TimedOut => "read timed out; check the source",
            Self::Interrupted => "interrupted; retry if still authorized",
            Self::Stale => "stale; reopen an active name",
            Self::Invalidation => "cache invalidation failed; stop and verify removal",
            Self::NotDirectory => "not a directory; check the parent",
            Self::IsDirectory => "directory; list it instead",
            Self::Invalid | Self::TooLong | Self::Overflow => "invalid name, position or range",
        })
    }
}

impl std::error::Error for Error {}

impl From<EntityError> for Error {
    fn from(error: EntityError) -> Self {
        match error {
            EntityError::UnsupportedSchema { .. }
            | EntityError::Object(
                ObjectError::UnsupportedCidVersion { .. }
                | ObjectError::UnsupportedHashAlgorithm { .. }
                | ObjectError::UnknownEnvelopeVersion { .. }
                | ObjectError::UnsupportedCodec { .. }
                | ObjectError::UnsupportedSchema(_),
            ) => Self::Unsupported,
            EntityError::Object(error) if error.is_peer_fault() => Self::Corrupt,
            EntityError::Object(ObjectError::MissingPermission) => Self::Denied,
            _ => Self::Malformed,
        }
    }
}

impl From<ReadError<Error>> for Error {
    fn from(error: ReadError<Error>) -> Self {
        match error {
            ReadError::InvalidPath(_) | ReadError::InvalidRange { .. } => Self::Invalid,
            ReadError::NameAbsent { .. } => Self::Absent,
            ReadError::WrongKind { expected, .. } => match expected {
                EntryKind::Directory => Self::NotDirectory,
                EntryKind::File => Self::IsDirectory,
            },
            ReadError::Fetch { source, .. } => source,
            ReadError::Entity { source, .. } => source.into(),
        }
    }
}

type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests;
