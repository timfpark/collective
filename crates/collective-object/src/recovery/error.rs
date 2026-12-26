use alloc::vec::Vec;
use core::fmt;

use crate::{Cid, FaultAttribution, ObjectError, ShardError, ShardFaultAttribution};

/// A bad recovery record does not invalidate the shard it names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryFaultAttribution {
    /// Oversized or CID-mismatched bytes received from a serving peer.
    Peer,
    /// Invalid commitments or framing after the serving peer's bytes verified.
    Publisher,
    /// Unsupported format or disallowed draft.
    PolicyGap,
    /// Missing data or an invalid selection by the caller.
    Input,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecoveryError {
    DraftNotAllowed,
    UnsupportedFormat {
        field: &'static str,
        id: u8,
    },
    InvalidParameters {
        k: u64,
        m: u64,
    },
    BoundsExceeded(&'static str),
    /// Raw-byte verification or canonical wire syntax.
    Wire(ObjectError),
    /// Verification of the original descriptor, pages or encoder inputs.
    Shard(ShardError),
    MissingPages(Vec<Cid>),
    MissingObject(Cid),
    WrongShard,
    InvalidFragmentIndex(usize),
    DuplicateFragment(usize),
    InsufficientFragments {
        required: usize,
        actual: usize,
    },
    /// The recovered symbol contradicts the record's source commitment.
    InconsistentSource(usize),
    /// An object failed verification *after* fragment commitments passed.
    ReconstructedObject(ShardError),
}

impl RecoveryError {
    pub(super) fn malformed(detail: &'static str) -> Self {
        Self::Wire(ObjectError::MalformedEncoding { detail })
    }

    #[must_use]
    pub fn fault_attribution(&self) -> RecoveryFaultAttribution {
        use RecoveryFaultAttribution::{Input, Peer, PolicyGap, Publisher};
        match self {
            Self::DraftNotAllowed | Self::UnsupportedFormat { .. } => PolicyGap,
            Self::Wire(error) => match error.fault_attribution() {
                FaultAttribution::Peer => Peer,
                FaultAttribution::Unverifiable => PolicyGap,
                FaultAttribution::PostCid => Publisher,
            },
            Self::Shard(error) => match error.fault_attribution() {
                ShardFaultAttribution::Peer => Peer,
                ShardFaultAttribution::PolicyGap => PolicyGap,
                ShardFaultAttribution::Publisher => Publisher,
            },
            Self::MissingPages(_)
            | Self::MissingObject(_)
            | Self::WrongShard
            | Self::InvalidFragmentIndex(_)
            | Self::DuplicateFragment(_)
            | Self::InsufficientFragments { .. } => Input,
            Self::ReconstructedObject(error) if error.is_policy_gap() => PolicyGap,
            Self::ReconstructedObject(_)
            | Self::InconsistentSource(_)
            | Self::InvalidParameters { .. }
            | Self::BoundsExceeded(_) => Publisher,
        }
    }
}

impl From<ObjectError> for RecoveryError {
    fn from(error: ObjectError) -> Self {
        Self::Wire(error)
    }
}

impl From<ShardError> for RecoveryError {
    fn from(error: ShardError) -> Self {
        Self::Shard(error)
    }
}

impl fmt::Display for RecoveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DraftNotAllowed => f.write_str("draft recovery format not allowed"),
            Self::UnsupportedFormat { field, id } => write!(f, "unsupported {field}: 0x{id:02x}"),
            Self::InvalidParameters { k, m } => write!(f, "invalid recovery parameters {k}+{m}"),
            Self::BoundsExceeded(field) => write!(f, "{field} outside draft recovery bounds"),
            Self::Wire(error) => write!(f, "recovery wire: {error}"),
            Self::Shard(error) => write!(f, "shard input: {error}"),
            Self::MissingPages(pages) => write!(f, "missing {} manifest pages", pages.len()),
            Self::MissingObject(cid) => write!(f, "missing object {cid}"),
            Self::WrongShard => f.write_str("recovery record names a different shard"),
            Self::InvalidFragmentIndex(i) => write!(f, "invalid fragment index {i}"),
            Self::DuplicateFragment(i) => write!(f, "repeated fragment index {i}"),
            Self::InsufficientFragments { required, actual } => {
                write!(f, "need {required} distinct fragments, received {actual}")
            }
            Self::InconsistentSource(i) => write!(f, "reconstructed source {i} disagrees with CID"),
            Self::ReconstructedObject(error) => write!(f, "reconstructed object: {error}"),
        }
    }
}

impl core::error::Error for RecoveryError {}
