//! Configuration, diagnostics, reports, and errors for whole-DAG replication.

use std::fmt;

use collective_object::{Cid, ObjectError};
use collective_runtime::DurationNs;
#[cfg(doc)]
use collective_storage::LocalStore;
use collective_storage::{CompletenessStatus, LocalStoreError};

#[cfg(doc)]
use crate::peer::PeerClientError;
use crate::wire::MAX_LIST_ROOTS_ENTRIES;

/// Default target number of durable flushed copies on distinct honest hosts
/// per ADR 0008 Stage 2.
pub const DEFAULT_REPLICATION_K_TARGET: usize = 3;

/// Default periodic background reconciliation interval (`30s`).
pub const DEFAULT_RECONCILE_INTERVAL: DurationNs = DurationNs::from_secs(30);

/// Default maximum deterministic stagger applied after an early wakeup
/// (e.g. `AnnounceRoot` or `track_root`) so multiple online hosts do not probe
/// and pull in lockstep (`500ms`).
pub const DEFAULT_REPLICATION_WAKE_JITTER_MAX: DurationNs = DurationNs::from_millis(500);

/// Maximum number of tracked roots supported by the Stage 2 `OP_LIST_ROOTS`
/// wire frame ([`MAX_LIST_ROOTS_ENTRIES`] = `256`).
pub const MAX_TRACKED_ROOTS_LIMIT: usize = MAX_LIST_ROOTS_ENTRIES;

/// Default hard cap on the number of bare root [`Cid`]s tracked in protocol
/// state.
pub const DEFAULT_MAX_TRACKED_ROOTS: usize = MAX_TRACKED_ROOTS_LIMIT;

/// Default hard cap on the number of deliberately retired bare root [`Cid`]s
/// remembered locally to suppress automatic re-admission from peer lists and
/// inbound announcements until an explicit local opt-in.
pub const DEFAULT_MAX_RETIRED_ROOTS: usize = 1024;

/// Configuration for the naive Stage 2 background Merkle DAG replication and
/// repair loop (ADR 0008).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicationConfig {
    /// Target number of durable flushed copies across distinct reachable peers
    /// (default: [`DEFAULT_REPLICATION_K_TARGET`] = `3`).
    pub k_target: usize,
    /// Interval between periodic background reconciliation passes. Setting this
    /// to [`DurationNs::ZERO`] disables periodic timer ticks and runs
    /// event-driven passes on wakeups (or manual [`crate::Host::reconcile_once`]
    /// calls) without busy-looping.
    pub reconcile_interval: DurationNs,
    /// Maximum deterministic startup stagger drawn from the host's injected
    /// replication RNG substream before the first background reconciliation
    /// pass (default: [`DEFAULT_RECONCILE_INTERVAL`]). Set to
    /// [`DurationNs::ZERO`] for an immediate first pass.
    pub initial_jitter_max: DurationNs,
    /// Maximum deterministic stagger drawn after an early wakeup (such as an
    /// inbound `AnnounceRoot` or `Host::track_root`) to prevent lockstep
    /// pulls across online peers (default:
    /// [`DEFAULT_REPLICATION_WAKE_JITTER_MAX`]).
    pub wake_jitter_max: DurationNs,
    /// Initial bare root [`Cid`]s tracked for replication and repair.
    pub tracked_roots: Vec<Cid>,
    /// Initial bare root [`Cid`]s for which this host explicitly volunteers
    /// spare local storage capacity (always attempts to pull and flush a
    /// complete durable copy within budget, even if `>= k_target` peers
    /// already hold copies). Every volunteered root is automatically tracked.
    pub volunteered_roots: Vec<Cid>,
    /// When `true`, this host volunteers spare capacity for every tracked root
    /// (default: `false`).
    pub volunteer_all_tracked_roots: bool,
    /// When `true`, each reconciliation pass polls `OP_LIST_ROOTS` on known
    /// peers to discover newly published roots (default: `true`).
    pub discover_roots_from_peers: bool,
    /// When `true`, inbound `OP_ANNOUNCE_ROOT` control requests are accepted
    /// into the host's bounded in-memory tracked-root table and wake the
    /// background reconciliation loop (never touching [`LocalStore`];
    /// default: `true`).
    pub accept_announced_roots: bool,
    /// When `true`, explicit publication APIs ([`crate::Host::publish_dag`]
    /// and [`crate::Host::publish_access_envelope`]) automatically add only
    /// the intended outer target root (outer `AccessEnvelope` if wrapped, else
    /// `root_ref.cid()`) to `tracked_roots` after `LocalStore::flush()`
    /// succeeds (default: `true`).
    ///
    /// Per ADR 0013, local offline edits (`Host::edit_dag*`) and offline
    /// commits (`Host::commit_edition`) never reserve or populate
    /// `tracked_roots` regardless of this setting.
    pub auto_track_published_roots: bool,
    /// Hard ceiling on tracked roots held in protocol state (default and
    /// maximum: [`MAX_TRACKED_ROOTS_LIMIT`] = `256`, matching
    /// [`MAX_LIST_ROOTS_ENTRIES`] so every accepted root is discoverable via
    /// `OP_LIST_ROOTS`).
    pub max_tracked_roots: usize,
    /// Hard ceiling on deliberately retired bare root [`Cid`]s held in the
    /// host's local re-admission suppression table (default:
    /// [`DEFAULT_MAX_RETIRED_ROOTS`] = `1024`). Existing suppression entries
    /// are preserved until explicit local opt-in; deliberate retirement fails
    /// before mutating storage with [`crate::RetireError::RetiredRootsFull`]
    /// if a batch cannot fit within this ceiling.
    pub max_retired_roots: usize,
}

impl Default for ReplicationConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ReplicationConfig {
    /// Construct a default Stage 2 [`ReplicationConfig`] (`k_target = 3`,
    /// `reconcile_interval = 30s`, `initial_jitter_max = 30s`,
    /// `wake_jitter_max = 500ms`, discovery and announcements enabled).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            k_target: DEFAULT_REPLICATION_K_TARGET,
            reconcile_interval: DEFAULT_RECONCILE_INTERVAL,
            initial_jitter_max: DEFAULT_RECONCILE_INTERVAL,
            wake_jitter_max: DEFAULT_REPLICATION_WAKE_JITTER_MAX,
            tracked_roots: Vec::new(),
            volunteered_roots: Vec::new(),
            volunteer_all_tracked_roots: false,
            discover_roots_from_peers: true,
            accept_announced_roots: true,
            auto_track_published_roots: true,
            max_tracked_roots: DEFAULT_MAX_TRACKED_ROOTS,
            max_retired_roots: DEFAULT_MAX_RETIRED_ROOTS,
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

    /// Set initial tracked bare root [`Cid`]s.
    #[must_use]
    pub fn with_tracked_roots(mut self, roots: impl IntoIterator<Item = Cid>) -> Self {
        self.tracked_roots = roots.into_iter().collect();
        self
    }

    /// Set initial volunteered bare root [`Cid`]s.
    #[must_use]
    pub fn with_volunteered_roots(mut self, roots: impl IntoIterator<Item = Cid>) -> Self {
        self.volunteered_roots = roots.into_iter().collect();
        self
    }

    /// Configure whether this host volunteers spare capacity for all tracked
    /// roots.
    #[must_use]
    pub const fn with_volunteer_all_tracked_roots(mut self, volunteer_all: bool) -> Self {
        self.volunteer_all_tracked_roots = volunteer_all;
        self
    }

    /// Configure whether reconciliation polls `OP_LIST_ROOTS` on known peers.
    #[must_use]
    pub const fn with_discover_roots_from_peers(mut self, discover: bool) -> Self {
        self.discover_roots_from_peers = discover;
        self
    }

    /// Configure whether inbound `OP_ANNOUNCE_ROOT` hints are accepted.
    #[must_use]
    pub const fn with_accept_announced_roots(mut self, accept: bool) -> Self {
        self.accept_announced_roots = accept;
        self
    }

    /// Configure whether locally published roots are automatically tracked.
    #[must_use]
    pub const fn with_auto_track_published_roots(mut self, auto_track: bool) -> Self {
        self.auto_track_published_roots = auto_track;
        self
    }

    /// Configure the hard ceiling on tracked root [`Cid`]s in protocol state,
    /// clamped to [`MAX_TRACKED_ROOTS_LIMIT`] (`256`) so every tracked root
    /// can be advertised via `OP_LIST_ROOTS`.
    ///
    /// Use [`Self::try_with_max_tracked_roots`] to explicitly reject values
    /// exceeding [`MAX_TRACKED_ROOTS_LIMIT`].
    #[must_use]
    pub const fn with_max_tracked_roots(mut self, max_roots: usize) -> Self {
        self.max_tracked_roots = if max_roots > MAX_TRACKED_ROOTS_LIMIT {
            MAX_TRACKED_ROOTS_LIMIT
        } else {
            max_roots
        };
        self
    }

    /// Configure the hard ceiling on tracked root [`Cid`]s in protocol state,
    /// returning [`ReplicationError::TrackedRootsLimitExceeded`] if
    /// `max_roots > MAX_TRACKED_ROOTS_LIMIT`.
    ///
    /// # Errors
    ///
    /// Returns [`ReplicationError::TrackedRootsLimitExceeded`] when
    /// `max_roots` exceeds the `OP_LIST_ROOTS` wire limit
    /// ([`MAX_TRACKED_ROOTS_LIMIT`]).
    pub fn try_with_max_tracked_roots(
        mut self,
        max_roots: usize,
    ) -> Result<Self, ReplicationError> {
        if max_roots > MAX_TRACKED_ROOTS_LIMIT {
            return Err(ReplicationError::TrackedRootsLimitExceeded {
                requested: max_roots,
                max_supported: MAX_TRACKED_ROOTS_LIMIT,
            });
        }
        self.max_tracked_roots = max_roots;
        Ok(self)
    }

    /// Return the effective tracked-root ceiling enforced by [`crate::Host`]
    /// (`min(self.max_tracked_roots, MAX_TRACKED_ROOTS_LIMIT)`).
    #[must_use]
    pub const fn effective_max_tracked_roots(&self) -> usize {
        if self.max_tracked_roots > MAX_TRACKED_ROOTS_LIMIT {
            MAX_TRACKED_ROOTS_LIMIT
        } else {
            self.max_tracked_roots
        }
    }

    /// Configure the hard ceiling on deliberately retired bare root [`Cid`]s
    /// remembered locally to suppress automatic re-admission from peer lists
    /// and inbound announcements until explicit local opt-in (deliberate
    /// retirement fails with [`crate::RetireError::RetiredRootsFull`] when the
    /// budget cannot accommodate a batch).
    #[must_use]
    pub const fn with_max_retired_roots(mut self, max_roots: usize) -> Self {
        self.max_retired_roots = max_roots;
        self
    }
}

/// Exact deterministic snapshot of per-host in-memory protocol state for
/// ADR 0008 Hosting Cost diagnostics (`state_bytes_per_host` and
/// `index_entries_per_host`).
///
/// Byte totals sum exact canonical wire lengths (`PeerId::as_bytes().len()`,
/// `Cid::as_canonical_bytes().len()`, and fixed-width bookkeeping bytes) so
/// diagnostics remain portable and bit-identical across architectures.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HostProtocolStateDiagnostics {
    /// Total canonical byte size of this host's in-memory protocol state
    /// across its known-peer table, tracked/volunteered root table, local
    /// retirement-suppression table, and unflushed-object durability set.
    pub state_bytes: u64,
    /// Total number of in-memory protocol index entries
    /// (`known_peers_count + tracked_roots_count + retired_roots_count + unflushed_objects_count`).
    pub index_entries: u64,
    /// Number of remote peers currently in this host's known-peer table.
    pub known_peers_count: u64,
    /// Number of bare root [`Cid`]s currently tracked by this host.
    pub tracked_roots_count: u64,
    /// Number of tracked root [`Cid`]s for which this host volunteered spare
    /// capacity.
    pub volunteered_roots_count: u64,
    /// Number of deliberately retired bare root [`Cid`]s currently held in
    /// this host's bounded local re-admission suppression table.
    pub retired_roots_count: u64,
    /// Number of locally written objects currently tracked as unflushed
    /// (volatile until [`LocalStore::flush`]).
    pub unflushed_objects_count: u64,
}

/// Cumulative replication and repair telemetry recorded across passes on one
/// [`crate::Host`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReplicationStats {
    /// Completed reconciliation passes.
    pub passes_completed: u64,
    /// Reconciliation passes that failed with a non-cancellation error (such
    /// as a [`LocalStore`] I/O failure).
    pub passes_failed: u64,
    /// Non-capacity [`LocalStore`] errors observed during reconciliation
    /// passes (including failed `put_object` and `flush` durability barriers).
    pub local_store_errors: u64,
    /// New verifiable bare root [`Cid`]s discovered via `OP_LIST_ROOTS`.
    pub roots_discovered: u64,
    /// Verified objects pulled from remote peers and written to [`LocalStore`].
    pub objects_pulled: u64,
    /// Verified raw object bytes pulled from remote peers and written to
    /// [`LocalStore`].
    pub bytes_pulled: u64,
    /// Corrupt peer responses discarded on [`PeerClientError::IntegrityMismatch`]
    /// during repair.
    pub corrupt_rejections: u64,
    /// Successful [`LocalStore::flush`] barriers completed after replication
    /// pulls.
    pub flushes_completed: u64,
    /// Passes in which [`LocalStoreError::CapacityExceeded`] (or zero
    /// remaining headroom) halted further replication pulls without evicting
    /// pinned data.
    pub budget_exhaustions: u64,
    /// Reachable objects encountered with an unfamiliar [`collective_object::EnvelopeVersion`]
    /// (ADR 0003: refused to claim a complete copy).
    pub unknown_envelope_encounters: u64,
}

/// Per-root outcome recorded by a single reconciliation pass.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootReconciliationReport {
    /// Tracked bare root [`Cid`].
    pub root_cid: Cid,
    /// Local durable link-graph completeness evaluated after this pass.
    pub local_status: CompletenessStatus,
    /// Number of reachable remote peers that reported holding a complete
    /// durable copy of `root_cid` during this pass (`0` if skipped because
    /// self already held a complete durable copy).
    pub peer_complete_copies: usize,
    /// Total durable complete copies observed (peers plus self if
    /// `local_status.is_complete_copy()`).
    pub total_complete_copies: usize,
    /// Verified objects pulled and written into [`LocalStore`] for this root.
    pub objects_pulled: u64,
    /// Verified raw bytes pulled and written into [`LocalStore`] for this root.
    pub bytes_pulled: u64,
    /// Corrupt peer responses rejected while repairing this root.
    pub corrupt_rejections: u64,
    /// `true` if [`LocalStore::flush`] succeeded after pulling/committing
    /// objects for this root.
    pub flushed: bool,
    /// `true` if local storage capacity budget prevented storing additional
    /// objects for this root (zero pinned objects evicted).
    pub budget_exhausted: bool,
    /// Reachable CIDs encountered with an unfamiliar envelope version
    /// (ADR 0003: host refused to claim a complete copy).
    pub unknown_envelope_cids: Vec<Cid>,
    /// `true` if this root was already healthy (`>= k_target` complete copies
    /// or locally complete) so BFS traversal was skipped with zero objects
    /// pulled.
    pub skipped_healthy: bool,
}

/// Summary returned by [`crate::Host::reconcile_once`] and
/// [`crate::Host::reconcile_once_with_cancel`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReconciliationReport {
    /// Number of newly discovered verifiable roots learned from peers via
    /// `OP_LIST_ROOTS` during this pass.
    pub roots_discovered: usize,
    /// Per-root reconciliation summaries in canonical sorted [`Cid`] order.
    pub roots: Vec<RootReconciliationReport>,
    /// Aggregate verified objects pulled and written across all tracked roots.
    pub total_objects_pulled: u64,
    /// Aggregate verified raw bytes pulled and written across all tracked
    /// roots.
    pub total_bytes_pulled: u64,
    /// Aggregate corrupt peer responses rejected across this pass.
    pub total_corrupt_rejections: u64,
    /// Number of [`LocalStore::flush`] barriers completed during this pass.
    pub flushes_completed: u64,
    /// `true` if any root encountered local storage budget exhaustion.
    pub budget_exhausted: bool,
}

/// Summary returned by [`crate::Host::announce_root`] and
/// [`crate::Host::announce_root_with_cancel`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AnnounceRootOutcome {
    /// Announced bare root [`Cid`].
    pub root_cid: Cid,
    /// Total configured remote peers contacted.
    pub peers_contacted: usize,
    /// Remote peers that replied with `AnnounceRootResponse { accepted: true }`.
    pub peers_accepted: usize,
    /// Remote peers that returned an error or `accepted: false`.
    pub peers_failed: usize,
}

/// Typed error returned by Stage 2 replication control operations
/// ([`crate::Host::reconcile_once`], [`crate::Host::announce_root`],
/// [`ReplicationConfig::try_with_max_tracked_roots`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplicationError {
    /// The host has been shut down.
    ShutDown,
    /// The operation was cancelled by the caller or by [`crate::Host::shutdown`].
    Cancelled,
    /// A supplied bare [`Cid`] failed format-policy verifiability checks.
    Object(ObjectError),
    /// [`LocalStore`] returned an unrecoverable non-capacity local storage error.
    LocalStore(LocalStoreError),
    /// The host's tracked-root table is at capacity (`limit`) and cannot
    /// accept a new root for `OP_LIST_ROOTS` advertisement.
    TrackedRootsFull {
        /// Bare root [`Cid`] that could not be tracked.
        root_cid: Cid,
        /// Configured tracked-root capacity ceiling (`<= MAX_TRACKED_ROOTS_LIMIT`).
        limit: usize,
    },
    /// A configured `max_tracked_roots` ceiling exceeds the `OP_LIST_ROOTS`
    /// wire limit ([`MAX_TRACKED_ROOTS_LIMIT`]).
    TrackedRootsLimitExceeded {
        /// Caller-requested tracked-root ceiling.
        requested: usize,
        /// Maximum ceiling supported by the wire protocol.
        max_supported: usize,
    },
}

impl From<ObjectError> for ReplicationError {
    fn from(err: ObjectError) -> Self {
        Self::Object(err)
    }
}

impl From<LocalStoreError> for ReplicationError {
    fn from(err: LocalStoreError) -> Self {
        Self::LocalStore(err)
    }
}

impl fmt::Display for ReplicationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShutDown => f.write_str("replication operation aborted: host is shut down"),
            Self::Cancelled => f.write_str("replication operation cancelled"),
            Self::Object(err) => write!(f, "unverifiable root CID: {err}"),
            Self::LocalStore(err) => write!(f, "local storage error during replication: {err}"),
            Self::TrackedRootsFull { root_cid, limit } => write!(
                f,
                "cannot track root {root_cid}: tracked-root table is full (limit {limit})"
            ),
            Self::TrackedRootsLimitExceeded {
                requested,
                max_supported,
            } => write!(
                f,
                "max_tracked_roots ({requested}) exceeds OP_LIST_ROOTS wire limit ({max_supported})"
            ),
        }
    }
}

impl std::error::Error for ReplicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ShutDown
            | Self::Cancelled
            | Self::TrackedRootsFull { .. }
            | Self::TrackedRootsLimitExceeded { .. } => None,
            Self::Object(err) => Some(err),
            Self::LocalStore(err) => Some(err),
        }
    }
}
