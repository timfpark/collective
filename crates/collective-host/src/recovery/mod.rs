//! Optional, blind archival recovery. Placement chooses a tier *after* cutting
//! the DAG. Neither the choice nor a recovery CID enters a published object,
//! shard or edition index. Only ordinary shard admission can create a replica.

mod fetch;
mod release;
mod storage;
mod wire;

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use collective_object::{
    Cid, RecoveryError, RecoveryFaultAttribution, RecoveryInventory, RecoveryRecord, ShardId,
};
use collective_storage::{LocalStoreError, ShardVerificationFault};
use collective_transport::{PeerId, TransportError};

use crate::{Host, RetireError, ShardAdmissionError, ShardAdmissionTelemetry, ShardIntakeCaps};

pub use fetch::RecoverySession;
pub use release::RecoveryRelease;
pub use storage::{FRAGMENTS, RECORDS, REFERENCES, RecoveryWrite};
pub(crate) use wire::decode_request;
pub use wire::{OP_GET_RECOVERY_FRAGMENT, OP_GET_RECOVERY_RECORD};

/// A local experiment parameter, never an identifier or a descriptor field.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RecoveryPolicy {
    #[default]
    FullCopy,
    Hybrid {
        k: usize,
        m: usize,
        hot_replicas: usize,
        full_copy_boundaries: bool,
    },
}

/// Assigned by the caller from verified cuts and local retention policy, not
/// by interpreting payloads on a storage host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShardRole {
    OfflinePin,
    RootOrSpine,
    IndexOrRecoveryMetadata,
    PolicyOrCommitBoundary,
    Archive,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecoveryTier {
    pub full_copies: usize,
    /// `(source, parity)` counts, in addition to any full copies.
    pub coding: Option<(usize, usize)>,
}

impl RecoveryPolicy {
    /// An archive target is a minimum, never permission to evict local pins.
    #[must_use]
    pub fn tier(self, role: ShardRole, full_target: usize) -> RecoveryTier {
        if let Self::Hybrid {
            k,
            m,
            hot_replicas,
            full_copy_boundaries,
        } = self
            && (role == ShardRole::Archive
                || (role == ShardRole::PolicyOrCommitBoundary && !full_copy_boundaries))
        {
            return RecoveryTier {
                full_copies: hot_replicas,
                coding: Some((k, m)),
            };
        }
        RecoveryTier {
            full_copies: full_target,
            coding: None,
        }
    }
}

/// Explicit provider hints within this host's pool. The expected immutable
/// identifiers come from outside the peer responses. No discovery fallback.
#[derive(Clone, Debug)]
pub struct RecoverySources {
    pub shard_id: ShardId,
    pub record_cid: Cid,
    pub metadata_peers: Vec<PeerId>,
    pub fragment_peers: BTreeMap<usize, Vec<PeerId>>,
}

struct Metadata {
    record_cid: Cid,
    record: RecoveryRecord,
    descriptor: Arc<[u8]>,
    pages: BTreeMap<Cid, Arc<[u8]>>,
    inventory: RecoveryInventory,
}

/// `Codec(Publisher)` does not itself quarantine a shard: a broken external
/// coding can name a perfectly good shard. Independently provable inventory
/// faults go through `Admission` and the ordinary quarantine machinery.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecoveryFailure {
    Codec(RecoveryError),
    Admission(Box<ShardAdmissionError>),
    Store(LocalStoreError),
    Retention(Box<RetireError>),
    Transport(TransportError),
    Rollback {
        source: LocalStoreError,
        failures: Vec<LocalStoreError>,
    },
}

impl RecoveryFailure {
    #[must_use]
    pub fn fault_attribution(&self) -> ShardVerificationFault {
        use ShardVerificationFault::{Local, Peer, PolicyGap, Publisher};
        match self {
            Self::Admission(err)
                if matches!(**err, ShardAdmissionError::WireIntakeBudgetExceeded { .. }) =>
            {
                Local
            }
            Self::Admission(err) => err.fault_attribution(),
            Self::Codec(err) => match err.fault_attribution() {
                RecoveryFaultAttribution::Peer => Peer,
                RecoveryFaultAttribution::Publisher => Publisher,
                RecoveryFaultAttribution::PolicyGap => PolicyGap,
                RecoveryFaultAttribution::Input => Local,
            },
            Self::Transport(TransportError::MalformedResponse) => Peer,
            Self::Store(_) | Self::Retention(_) | Self::Transport(_) | Self::Rollback { .. } => {
                Local
            }
        }
    }
}

impl From<LocalStoreError> for RecoveryFailure {
    fn from(e: LocalStoreError) -> Self {
        Self::Store(e)
    }
}

impl From<ShardAdmissionError> for RecoveryFailure {
    fn from(e: ShardAdmissionError) -> Self {
        Self::Admission(Box::new(e))
    }
}

impl From<RecoveryError> for RecoveryFailure {
    fn from(e: RecoveryError) -> Self {
        Self::Codec(e)
    }
}

impl fmt::Display for RecoveryFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Codec(e) => e.fmt(f),
            Self::Store(e) => e.fmt(f),
            Self::Admission(e) => e.fmt(f),
            Self::Retention(e) => e.fmt(f),
            Self::Transport(e) => e.fmt(f),
            Self::Rollback { source, failures } => {
                write!(
                    f,
                    "{source}; incomplete recovery metadata rollback: {failures:?}"
                )
            }
        }
    }
}

impl std::error::Error for RecoveryFailure {}

impl Host {
    /// Share one finite wire/retry budget and peer exclusion set across all
    /// operations in a session, including corrupt responses and failed calls.
    pub fn recovery<'a>(
        &'a self,
        sources: &'a RecoverySources,
        caps: ShardIntakeCaps,
    ) -> RecoverySession<'a> {
        RecoverySession {
            host: self,
            sources,
            caps,
            telemetry: ShardAdmissionTelemetry::default(),
            interpolated_sources: 0,
        }
    }
}
