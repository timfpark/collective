//! Naive Stage 2 schema-agnostic Merkle DAG replication and repair baseline
//! (ADRs 0001, 0002, 0003, 0005, 0006, 0008, 0009, and 0010).
//!
//! Deliberately implements the simplest working bare-[`Cid`] replication and
//! repair loop (full configured peer list, single-object `GetObject` fetches,
//! distinct control-plane operations `HasObject` / `ListRoots` /
//! `AnnounceRoot`, no sharding/Bloom filters/scarcity routing/abuse defenses)
//! so Step 2 protocol ADRs have honest, un-tuned baselines to hill-climb
//! against.
//!
//! Security and durability invariants:
//! - Operates strictly on bare [`Cid`]s and visible [`ObjectEnvelope::links`]
//!   — zero decryption keys and zero application entity schemas.
//! - Refuses to claim a complete copy on [`ObjectError::UnknownEnvelopeVersion`]
//!   (ADR 0003).
//! - Rejects corrupt bytes via mandatory raw-byte CID verification before
//!   writing to [`LocalStore`] (ADR 0002, ADR 0006).
//! - Respects [`LocalStore`] capacity budgets and never evicts pinned objects
//!   (ADR 0001, ADR 0008).
//! - Calls [`LocalStore::flush`] before reporting replicas as durable
//!   (ADR 0003, ADR 0005, ADR 0008).
//! - The background loop runs in the host's [`collective_runtime::TaskGroup`]
//!   and serializes passes with [`crate::Host::reconcile_once`]. Group shutdown
//!   cancels pending timers and wakeups along with the loop (ADR 0005).
//!
//! Each pass shares one peer quarantine across root discovery, presence
//! probes, and object pulls. A malformed response or CID mismatch excludes
//! that peer for the rest of the pass, not future passes. The host reuses
//! intact local objects across editions. When an ancestor meets the copy
//! target but its subtree does not, the host can fetch the ancestor just to
//! inspect its links without storing it. Budget exhaustion is reported
//! separately from other storage failures, which propagate via
//! [`ReplicationError::LocalStore`].

mod completeness;
mod control_state;
mod engine;
mod fetch;
mod partial_holdings;
mod types;

use collective_object::Cid;
#[cfg(doc)]
use collective_object::{ObjectEnvelope, ObjectError};
#[cfg(doc)]
use collective_storage::LocalStore;

pub(crate) use self::completeness::{
    CompletenessCheckError, evaluate_durable_completeness, evaluate_has_object_durable,
};
pub(crate) use self::control_state::{HostControlState, PassWork, TrackedRootReservation};
pub(crate) use self::engine::{ReplicationCancel, ReplicationEngine};
pub use self::fetch::FetchStoreIntent;
pub use self::types::{
    AnnounceRootOutcome, DEFAULT_MAX_RETIRED_ROOTS, DEFAULT_MAX_TRACKED_ROOTS,
    DEFAULT_RECONCILE_INTERVAL, DEFAULT_REPLICATION_K_TARGET, DEFAULT_REPLICATION_WAKE_JITTER_MAX,
    HostProtocolStateDiagnostics, MAX_TRACKED_ROOTS_LIMIT, ReconciliationReport, ReplicationConfig,
    ReplicationError, ReplicationStats, RootReconciliationReport,
};

/// Local facts from the serialized whole-DAG reconciler. Probe counts are
/// claims, not verified holdings. A pull can have several wire attempts;
/// a verified object may never be staged, and staging does not imply flush.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicationEvent {
    Probing,
    Probed {
        present: usize,
        complete: usize,
    },
    Pull(FetchStoreIntent),
    Unavailable,
    Verified,
    Staged,
    AlreadyDurable,
    BudgetExhausted,
    #[cfg(feature = "replication-trial")]
    Superseded,
}

/// Synchronous, output-only diagnostics: tracked root, object and local event.
/// Do not block or reenter the host. No callback result can direct replication.
pub type ReplicationObserver = dyn Fn(&Cid, &Cid, ReplicationEvent) + Send + Sync;

/// Experiment only. Observe successful root replies, including negatives.
/// After all ordinary probes, an empty, non-volunteering destination may
/// defer one automatic pull until its next normal pass. This cannot supply
/// a holder, change a claim, wake a host or mark a root healthy.
#[cfg(feature = "replication-trial")]
pub trait DiagnosticDeferral: Send + Sync {
    fn reply(&self, root: &Cid, peer: &collective_transport::PeerId, complete: bool);

    fn defer(
        &self,
        root: &Cid,
        present: &[collective_transport::PeerId],
        complete: usize,
        target: usize,
    ) -> bool;
}

/// Boundaries of an optional automatic pull, before any local write.
#[cfg(feature = "replication-trial")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepairCheck {
    Dispatch,
    RootVerified,
}

/// Simulation only. A trial can decline one contested pull on an empty
/// disk, never supply a copy, retire data or change the ordinary probes.
/// A dropped pass need not reach `settled`: hints must expire on their own.
#[cfg(feature = "replication-trial")]
pub trait RepairTrial: Send + Sync {
    fn suppress<'a>(
        &'a self,
        root: &'a Cid,
        check: RepairCheck,
    ) -> collective_runtime::BoxFuture<'a, bool>;

    fn settled(&self, report: &RootReconciliationReport);
}
