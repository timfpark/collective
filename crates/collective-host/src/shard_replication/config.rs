//! Configuration, reports, diagnostics, statistics, and typed errors for
//! ADR 0014 full-copy shard replication and post-departure repair.

use std::collections::BTreeSet;
use std::fmt;

use collective_object::{ObjectError, ShardId};
use collective_runtime::DurationNs;
use collective_storage::LocalStoreError;
use collective_transport::PeerId;

use crate::replication::{
    DEFAULT_RECONCILE_INTERVAL, DEFAULT_REPLICATION_K_TARGET, DEFAULT_REPLICATION_WAKE_JITTER_MAX,
};
use crate::shard::config::ShardAdmissionOptions;
use crate::shard_wire::MAX_LIST_SHARDS_ENTRIES;

/// Default target number of structurally complete, durably flushed shard
/// replicas across distinct honest hosts (`3`).
pub const DEFAULT_SHARD_REPLICATION_K_TARGET: usize = DEFAULT_REPLICATION_K_TARGET;

/// Default periodic background shard reconciliation interval (`30s`).
pub const DEFAULT_SHARD_RECONCILE_INTERVAL: DurationNs = DEFAULT_RECONCILE_INTERVAL;

/// Default maximum seeded stagger applied after early shard replication
/// wakeups (`500ms`).
pub const DEFAULT_SHARD_WAKE_JITTER_MAX: DurationNs = DEFAULT_REPLICATION_WAKE_JITTER_MAX;

/// Maximum number of tracked shards supported by the `OP_LIST_SHARDS` wire
/// frame ([`MAX_LIST_SHARDS_ENTRIES`] = `256`).
pub const MAX_TRACKED_SHARDS_LIMIT: usize = MAX_LIST_SHARDS_ENTRIES;

/// Default hard cap on tracked bare [`ShardId`]s in protocol state.
pub const DEFAULT_MAX_TRACKED_SHARDS: usize = MAX_TRACKED_SHARDS_LIMIT;

/// Default hard cap on deliberately released bare [`ShardId`]s remembered
/// locally to suppress automatic re-admission from `OP_LIST_SHARDS` and
/// `OP_ANNOUNCE_SHARD` until explicit local opt-in.
pub const DEFAULT_MAX_RELEASED_SHARDS: usize = 1024;

/// Configuration for opt-in full-copy shard replication and post-departure
/// repair over explicitly supplied or peer-discovered bare [`ShardId`] cuts
/// (ADR 0014).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardReplicationConfig {
    /// Target number of structurally complete, durably flushed replicas across
    /// distinct reachable hosts (default: `3`).
    pub k_target: usize,
    /// Interval between periodic background shard reconciliation passes. Set
    /// to [`DurationNs::ZERO`] to disable periodic timers and run strictly on
    /// wakeups or manual [`crate::Host::reconcile_shards_once`] calls.
    pub reconcile_interval: DurationNs,
    /// Maximum seeded startup stagger before the first background shard
    /// reconciliation pass.
    pub initial_jitter_max: DurationNs,
    /// Maximum seeded stagger applied after early wakeups (inbound
    /// `OP_ANNOUNCE_SHARD` or local `Host::track_shard`).
    pub wake_jitter_max: DurationNs,
    /// Initial explicitly supplied bare [`ShardId`] cuts tracked for
    /// replication and post-departure repair.
    pub tracked_shards: Vec<ShardId>,
    /// Initial bare [`ShardId`]s for which this host explicitly volunteers
    /// spare local capacity even if `>= k_target` peers hold copies. Every
    /// volunteered shard is automatically tracked.
    pub volunteered_shards: Vec<ShardId>,
    /// When `true`, this host volunteers spare capacity for every tracked
    /// shard (default: `false`).
    pub volunteer_all_tracked_shards: bool,
    /// When `true`, each reconciliation pass polls `OP_LIST_SHARDS` on known
    /// peers to discover newly advertised complete shard replicas (default:
    /// `true`).
    pub discover_shards_from_peers: bool,
    /// When `true`, inbound `OP_ANNOUNCE_SHARD` hints are accepted into the
    /// host's bounded in-memory tracked-shard table and wake the background
    /// shard loop without touching `LocalStore` (default: `true`).
    pub accept_announced_shards: bool,
    /// When `true`, successfully admitting or seeding a shard locally
    /// (`Host::admit_shard`, `Host::admit_built_shard`) automatically adds its
    /// `ShardId` to `tracked_shards` (default: `true`).
    pub auto_track_admitted_shards: bool,
    /// Hard ceiling on tracked `ShardId`s (default and maximum:
    /// [`MAX_TRACKED_SHARDS_LIMIT`] = `256`).
    pub max_tracked_shards: usize,
    /// Hard ceiling on deliberately released `ShardId`s remembered locally to
    /// suppress automatic re-admission until explicit local opt-in (default:
    /// [`DEFAULT_MAX_RELEASED_SHARDS`] = `1024`).
    pub max_released_shards: usize,
    /// Admission options (normative `ShardBounds`, host-local
    /// `ShardAcceptanceCaps`, and bounded wire/retry `ShardIntakeCaps`)
    /// applied when pulling or repairing under-replicated shards.
    pub admission_options: ShardAdmissionOptions,
}

impl Default for ShardReplicationConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ShardReplicationConfig {
    /// Construct a default [`ShardReplicationConfig`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            k_target: DEFAULT_SHARD_REPLICATION_K_TARGET,
            reconcile_interval: DEFAULT_SHARD_RECONCILE_INTERVAL,
            initial_jitter_max: DEFAULT_SHARD_RECONCILE_INTERVAL,
            wake_jitter_max: DEFAULT_SHARD_WAKE_JITTER_MAX,
            tracked_shards: Vec::new(),
            volunteered_shards: Vec::new(),
            volunteer_all_tracked_shards: false,
            discover_shards_from_peers: true,
            accept_announced_shards: true,
            auto_track_admitted_shards: true,
            max_tracked_shards: DEFAULT_MAX_TRACKED_SHARDS,
            max_released_shards: DEFAULT_MAX_RELEASED_SHARDS,
            admission_options: ShardAdmissionOptions::new(),
        }
    }

    /// Set the target durable replica count `k_target`.
    #[must_use]
    pub const fn with_k_target(mut self, k_target: usize) -> Self {
        self.k_target = k_target;
        self
    }

    /// Set the periodic background reconciliation interval.
    #[must_use]
    pub const fn with_reconcile_interval(mut self, interval: DurationNs) -> Self {
        self.reconcile_interval = interval;
        self
    }

    /// Set the maximum seeded startup stagger before the first background pass.
    #[must_use]
    pub const fn with_initial_jitter_max(mut self, max_jitter: DurationNs) -> Self {
        self.initial_jitter_max = max_jitter;
        self
    }

    /// Set the maximum seeded stagger applied after early wakeups.
    #[must_use]
    pub const fn with_wake_jitter_max(mut self, max_jitter: DurationNs) -> Self {
        self.wake_jitter_max = max_jitter;
        self
    }

    /// Set explicitly supplied initial tracked bare [`ShardId`] cuts.
    #[must_use]
    pub fn with_tracked_shards(mut self, shards: impl IntoIterator<Item = ShardId>) -> Self {
        self.tracked_shards = shards.into_iter().collect();
        self
    }

    /// Set initial volunteered bare [`ShardId`]s.
    #[must_use]
    pub fn with_volunteered_shards(mut self, shards: impl IntoIterator<Item = ShardId>) -> Self {
        self.volunteered_shards = shards.into_iter().collect();
        self
    }

    /// Configure whether this host volunteers spare capacity for all tracked
    /// shards.
    #[must_use]
    pub const fn with_volunteer_all_tracked_shards(mut self, volunteer_all: bool) -> Self {
        self.volunteer_all_tracked_shards = volunteer_all;
        self
    }

    /// Configure whether reconciliation polls `OP_LIST_SHARDS` on known peers.
    #[must_use]
    pub const fn with_discover_shards_from_peers(mut self, discover: bool) -> Self {
        self.discover_shards_from_peers = discover;
        self
    }

    /// Configure whether inbound `OP_ANNOUNCE_SHARD` hints are accepted.
    #[must_use]
    pub const fn with_accept_announced_shards(mut self, accept: bool) -> Self {
        self.accept_announced_shards = accept;
        self
    }

    /// Configure whether successfully admitted/seeded shards are automatically
    /// tracked.
    #[must_use]
    pub const fn with_auto_track_admitted_shards(mut self, auto_track: bool) -> Self {
        self.auto_track_admitted_shards = auto_track;
        self
    }

    /// Configure the hard ceiling on tracked shards, clamped to
    /// [`MAX_TRACKED_SHARDS_LIMIT`] (`256`).
    #[must_use]
    pub const fn with_max_tracked_shards(mut self, max_shards: usize) -> Self {
        self.max_tracked_shards = if max_shards > MAX_TRACKED_SHARDS_LIMIT {
            MAX_TRACKED_SHARDS_LIMIT
        } else {
            max_shards
        };
        self
    }

    /// Configure the hard ceiling on tracked shards, rejecting values above
    /// [`MAX_TRACKED_SHARDS_LIMIT`].
    ///
    /// # Errors
    ///
    /// Returns [`ShardReplicationError::TrackedShardsLimitExceeded`] if
    /// `max_shards > MAX_TRACKED_SHARDS_LIMIT`.
    pub fn try_with_max_tracked_shards(
        mut self,
        max_shards: usize,
    ) -> Result<Self, ShardReplicationError> {
        if max_shards > MAX_TRACKED_SHARDS_LIMIT {
            return Err(ShardReplicationError::TrackedShardsLimitExceeded {
                requested: max_shards,
                max_supported: MAX_TRACKED_SHARDS_LIMIT,
            });
        }
        self.max_tracked_shards = max_shards;
        Ok(self)
    }

    /// Return the effective tracked-shard ceiling (`<= MAX_TRACKED_SHARDS_LIMIT`).
    #[must_use]
    pub const fn effective_max_tracked_shards(&self) -> usize {
        if self.max_tracked_shards > MAX_TRACKED_SHARDS_LIMIT {
            MAX_TRACKED_SHARDS_LIMIT
        } else {
            self.max_tracked_shards
        }
    }

    /// Configure the hard ceiling on locally suppressed released shards.
    #[must_use]
    pub const fn with_max_released_shards(mut self, max_shards: usize) -> Self {
        self.max_released_shards = max_shards;
        self
    }

    /// Configure [`ShardAdmissionOptions`] applied during shard replication
    /// pulls and in-place repairs.
    #[must_use]
    pub fn with_admission_options(mut self, options: ShardAdmissionOptions) -> Self {
        self.admission_options = options;
        self
    }
}

/// Deterministic snapshot of per-host shard-replication protocol state for
/// ADR 0008 Hosting Cost diagnostics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShardProtocolStateDiagnostics {
    /// Total canonical wire bytes held in tracked/volunteered/released shard
    /// tables.
    pub state_bytes: u64,
    /// Total index entries across tracked and released shard tables.
    pub index_entries: u64,
    /// Number of actively tracked bare [`ShardId`]s.
    pub tracked_shards_count: u64,
    /// Number of volunteered bare [`ShardId`]s.
    pub volunteered_shards_count: u64,
    /// Number of deliberately released bare [`ShardId`]s suppressed from
    /// automatic re-admission.
    pub released_shards_count: u64,
}

/// Cumulative shard replication and repair statistics across passes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShardReplicationStats {
    /// Completed reconciliation passes.
    pub passes_completed: u64,
    /// Failed reconciliation passes (excluding cooperative cancellation and
    /// shutdown).
    pub passes_failed: u64,
    /// Newly tracked `ShardId`s discovered via `OP_LIST_SHARDS`.
    pub shards_discovered: u64,
    /// Shards newly admitted and durably flushed during reconciliation.
    pub shards_admitted: u64,
    /// Locally retained shards repaired in place during reconciliation.
    pub shards_repaired: u64,
    /// Shards permanently quarantined for provable publisher faults during
    /// reconciliation (without penalizing honest serving peers).
    pub shards_quarantined: u64,
    /// Cumulative missing/corrupt objects pulled across shard admissions.
    pub objects_pulled: u64,
    /// Cumulative owned objects deduplicated locally (`0` wire bytes) across
    /// shard admissions.
    pub objects_deduplicated: u64,
    /// Cumulative net incremental storage bytes accepted across shard
    /// admissions.
    pub bytes_accepted: u64,
    /// Cumulative raw wire bytes received across descriptor, manifest, and
    /// object fetches during shard admissions.
    pub wire_bytes_received: u64,
    /// Cumulative provable peer faults observed (`IntegrityMismatch`,
    /// `RawRecordTooLarge`, `MalformedResponse`).
    pub peer_faults: u64,
    /// Reconciliation passes encountering `LocalStoreError::CapacityExceeded`
    /// while admitting a shard.
    pub budget_exhaustions: u64,
    /// Encounters with intact objects carrying an unfamiliar envelope version
    /// (`UnknownChildren` — never quarantined, never advertised).
    pub unknown_children_encounters: u64,
    /// Non-capacity local storage errors encountered during shard
    /// reconciliation.
    pub local_store_errors: u64,
}

/// Outcome classification for one tracked [`ShardId`] during a reconciliation
/// pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShardReconciliationAction {
    /// Local host already held a structurally complete, durably flushed
    /// replica.
    AlreadyComplete,
    /// Remote peers already hold `>= k_target` durable complete replicas and
    /// this host did not volunteer for the shard.
    SufficientReplicas,
    /// Under-replicated or volunteered shard was pulled over bare-`ShardId`
    /// wire ops, deduplicated, structurally verified, and durably flushed.
    Admitted,
    /// Locally retained shard had local corruption or missing objects and was
    /// repaired in place and durably flushed.
    RepairedInPlace,
    /// Shard was already quarantined or newly permanently quarantined due to a
    /// provable publisher fault (honest serving peers unpenalized).
    Quarantined,
    /// Incremental `delta_bytes` exceeded available local `LocalStore` budget;
    /// declined cleanly without evicting pinned or retained data.
    BudgetExhausted,
    /// Shard exceeded this host's local `ShardAcceptanceCaps` (never
    /// quarantined).
    AcceptanceCapExceeded,
    /// Owned object had an unfamiliar `envelope_version` (`UnknownChildren`;
    /// never quarantined and never advertised).
    UnknownChildren,
    /// Under-replicated shard could not be fetched from any healthy peer
    /// (zero eligible holders or bounded wire/retry caps exhausted).
    NoEligibleHolders,
    /// Another concurrent admission for this `ShardId` was already in
    /// progress.
    AdmissionInProgress,
}

/// Per-shard reconciliation report entry returned inside
/// [`ShardReconciliationReport`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SingleShardReconciliationReport {
    /// Reconciled bare [`ShardId`].
    pub shard_id: ShardId,
    /// Action taken during this pass.
    pub action: ShardReconciliationAction,
    /// Durable complete replica count observed after reconciling this shard
    /// (remote complete holders + 1 if locally durable and complete).
    pub observed_replicas: usize,
    /// `true` iff this host holds a structurally complete, durably flushed
    /// replica after this pass.
    pub local_complete_after: bool,
    /// Missing objects fetched and stored during this pass.
    pub objects_fetched: usize,
    /// Locally corrupted objects repaired in place during this pass.
    pub objects_repaired: usize,
    /// Owned objects already held intact locally (excluded from wire transfer).
    pub objects_deduplicated: usize,
    /// Exact incremental storage bytes accepted into `LocalStore`.
    pub accepted_storage_delta_bytes: u64,
    /// Cumulative raw wire bytes received during this shard's admission.
    pub wire_bytes_received: u64,
    /// Logical peers penalized strictly for provable peer faults while
    /// reconciling this shard.
    pub penalized_peers: BTreeSet<PeerId>,
}

/// Summary report returned by [`crate::Host::reconcile_shards_once`] and
/// [`crate::Host::reconcile_shards_once_with_cancel`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShardReconciliationReport {
    /// Newly tracked shards discovered from peer `OP_LIST_SHARDS` responses.
    pub shards_discovered: usize,
    /// Shards newly admitted and durably flushed during this pass.
    pub shards_admitted: usize,
    /// Shards repaired in place during this pass.
    pub shards_repaired: usize,
    /// Shards newly quarantined for publisher faults during this pass.
    pub shards_quarantined: usize,
    /// Total missing/corrupt objects pulled across all shard admissions.
    pub objects_pulled: usize,
    /// Total owned objects deduplicated locally across all shard admissions.
    pub objects_deduplicated: usize,
    /// Total incremental storage bytes accepted into `LocalStore`.
    pub accepted_storage_delta_bytes: u64,
    /// Total raw wire bytes received across all shard admissions.
    pub wire_bytes_received: u64,
    /// Peers penalized for provable peer faults during this pass.
    pub penalized_peers: BTreeSet<PeerId>,
    /// `true` if any shard hit `CapacityExceeded` during this pass.
    pub budget_exhausted: bool,
    /// Per-shard reconciliation breakdown in canonical `ShardId` order.
    pub shards: Vec<SingleShardReconciliationReport>,
}

/// Outcome returned by [`crate::Host::announce_shard`] and
/// [`crate::Host::announce_shard_with_cancel`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AnnounceShardOutcome {
    /// Announced bare [`ShardId`].
    pub shard_id: ShardId,
    /// Total peers contacted via `OP_ANNOUNCE_SHARD`.
    pub peers_contacted: usize,
    /// Peers that accepted (or already tracked) the shard hint.
    pub peers_accepted: usize,
    /// Peers that rejected, timed out, or failed the announcement.
    pub peers_failed: usize,
}

/// Typed error returned by shard replication configuration, announcement, and
/// reconciliation methods.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardReplicationError {
    /// Host has been shut down.
    ShutDown,
    /// Operation was cancelled via caller token or host shutdown.
    Cancelled,
    /// Supplied `ShardId` uses an unsupported or policy-disallowed CID version
    /// or hash algorithm.
    UnverifiableShardId(ObjectError),
    /// Configured `max_tracked_shards` exceeds [`MAX_TRACKED_SHARDS_LIMIT`].
    TrackedShardsLimitExceeded {
        /// Requested ceiling.
        requested: usize,
        /// Hard wire limit ([`MAX_TRACKED_SHARDS_LIMIT`]).
        max_supported: usize,
    },
    /// Tracked shard table is full (`max_tracked_shards`).
    TrackedShardsFull {
        /// Rejected `ShardId`.
        shard_id: ShardId,
        /// Active tracked-shard limit.
        limit: usize,
    },
    /// Underlying non-capacity local storage error.
    LocalStore(LocalStoreError),
}

impl From<ObjectError> for ShardReplicationError {
    fn from(err: ObjectError) -> Self {
        Self::UnverifiableShardId(err)
    }
}

impl From<LocalStoreError> for ShardReplicationError {
    fn from(err: LocalStoreError) -> Self {
        Self::LocalStore(err)
    }
}

impl fmt::Display for ShardReplicationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShutDown => f.write_str("host has been shut down"),
            Self::Cancelled => f.write_str("shard replication operation cancelled"),
            Self::UnverifiableShardId(err) => write!(f, "unverifiable ShardId: {err}"),
            Self::TrackedShardsLimitExceeded {
                requested,
                max_supported,
            } => write!(
                f,
                "max_tracked_shards ({requested}) exceeds wire limit ({max_supported})"
            ),
            Self::TrackedShardsFull { shard_id, limit } => write!(
                f,
                "tracked shard table full (limit {limit}); cannot track {shard_id}"
            ),
            Self::LocalStore(err) => write!(f, "shard replication local store error: {err}"),
        }
    }
}

impl std::error::Error for ShardReplicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::UnverifiableShardId(err) => Some(err),
            Self::LocalStore(err) => Some(err),
            Self::ShutDown
            | Self::Cancelled
            | Self::TrackedShardsLimitExceeded { .. }
            | Self::TrackedShardsFull { .. } => None,
        }
    }
}
