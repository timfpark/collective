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

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::pin::pin;
use std::sync::{Arc, Mutex};

use collective_object::{
    Cid, FormatPolicy, ObjectBounds, ObjectEnvelope, ObjectError, decode_envelope,
    verify_and_decode_envelope,
};
use collective_runtime::{
    CancellationToken, Clock, DeterministicRng, DeterministicRngExt, DurationNs, Either, Receiver,
    RngStream, Semaphore, Sender, select_biased, timeout,
};
use collective_storage::{CompletenessStatus, LocalStore, LocalStoreError};
use collective_transport::{Bytes, CallOptions, PeerId, PeerTransport, TransportError};

use crate::host::PeerOrder;
use crate::peer::{PeerClient, PeerClientError, validate_cid_verifiable};
use crate::retire::{
    PARTIAL_HOLDINGS_NAMESPACE, RetireError, decode_partial_holdings, encode_partial_holdings,
};
use crate::wire::{
    ANNOUNCE_ROOT_RESPONSE_BYTES, HAS_OBJECT_RESPONSE_BYTES, HasObjectResponse,
    MAX_LIST_ROOTS_ENTRIES, MAX_LIST_ROOTS_RESPONSE_BYTES,
};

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

/// Fixed per-root bookkeeping bytes charged in
/// [`HostProtocolStateDiagnostics::state_bytes`] for the 1-byte volunteer flag.
const TRACKED_ROOT_FLAG_BYTES: u64 = 1;

/// Fixed per-root bookkeeping bytes charged in
/// [`HostProtocolStateDiagnostics::state_bytes`] for the `u64` monotonic
/// tracking generation stored alongside each tracked root.
const TRACKED_ROOT_GENERATION_BYTES: u64 = 8;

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

// ---------------------------------------------------------------------------
// Shared internal host control state (Host <-> HostPeerHandler <-> Engine)
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct TrackedRootEntry {
    track_gen: u64,
    cancel: CancellationToken,
    /// Verified locally held object CIDs observed or stored while reconciling
    /// this tracked root (including descendants retained when an ancestor is
    /// absent under `InspectLinksOnly` or tight-budget partial replication).
    /// Persisted across `LocalStore::flush()` in memory until this root is
    /// untracked or retired so full-store GC protects durable partial replicas
    /// with zero peer I/O.
    local_holdings: BTreeSet<Cid>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StaleWriteDisposition {
    /// A concurrent `Host::retire_roots` transaction already coordinated the
    /// disposition of all uncommitted volatile writes recorded for this
    /// `(root_cid, track_gen)` against surviving retained reachability and the
    /// selected `RetireMode`.
    HandledByRetire,
}

#[derive(Debug, Default)]
struct ControlStateInner {
    /// Active tracked bare root CIDs mapped to their monotonic insertion
    /// generation (`track_gen`) and root-scoped cancellation token so stale
    /// in-flight reconciliation passes and outbound broadcasts abort
    /// immediately if a root is untracked, retired, or re-tracked concurrently.
    tracked_roots: BTreeMap<Cid, TrackedRootEntry>,
    /// Per-CID active publication reservations so untracking a root mid-publish
    /// cannot release its reserved capacity prematurely before commit/rollback.
    ///
    /// Invariant: `|tracked_roots.keys() ∪ reserved_roots.keys()| <= max_tracked_roots`.
    reserved_roots: BTreeMap<Cid, usize>,
    volunteered_roots: BTreeSet<Cid>,
    /// Bounded local retirement-suppression set holding deliberately retired
    /// bare root [`Cid`]s until an explicit local opt-in (`track_root`,
    /// `volunteer_root`, `announce_root`, or auto-tracked publication).
    /// Existing entries are never silently evicted.
    ///
    /// Invariants:
    /// - Strictly disjoint from `tracked_roots`.
    /// - `retired_roots.len() <= max_retired_roots`.
    retired_roots: BTreeSet<Cid>,
    /// Transient map of uncommitted volatile object CIDs newly written by an
    /// active reconciliation pass for `(root_cid, track_gen)` so a concurrent
    /// `Host::retire_roots` transaction can coordinate their exact disposition
    /// under `storage_write_gate`.
    in_flight_pass_writes: BTreeMap<(Cid, u64), Vec<Cid>>,
    /// Transient disposition recorded by `Host::retire_roots` for invalidated
    /// active reconciliation passes so resuming passes do not delete objects
    /// retained by surviving roots or preserved under `RetireMode::UnpinOnly`.
    stale_write_dispositions: BTreeMap<(Cid, u64), StaleWriteDisposition>,
    next_seq: u64,
    unflushed_objects: BTreeSet<Cid>,
    stats: ReplicationStats,
    last_error: Option<ReplicationError>,
}

impl ControlStateInner {
    fn next_monotonic_seq(&mut self) -> u64 {
        self.next_seq = self.next_seq.saturating_add(1);
        self.next_seq
    }

    fn occupied_root_slots(&self) -> usize {
        let untracked_reserved = self
            .reserved_roots
            .keys()
            .filter(|cid| !self.tracked_roots.contains_key(*cid))
            .count();
        self.tracked_roots.len().saturating_add(untracked_reserved)
    }

    fn can_accommodate_root(&self, cid: &Cid, max_tracked_roots: usize) -> bool {
        self.tracked_roots.contains_key(cid)
            || self.reserved_roots.contains_key(cid)
            || self.occupied_root_slots() < max_tracked_roots
    }

    fn release_root_reservation(&mut self, cid: &Cid) {
        if let Some(count) = self.reserved_roots.get_mut(cid) {
            if *count <= 1 {
                self.reserved_roots.remove(cid);
            } else {
                *count -= 1;
            }
        }
    }

    fn clear_retired_root(&mut self, cid: &Cid) -> bool {
        self.retired_roots.remove(cid)
    }

    /// Insert `cid` into `tracked_roots` (preserving existing generation and
    /// cancellation token if already tracked) and clear any prior local
    /// retirement suppression. Returns `(newly_inserted, track_gen, cancel)`.
    fn insert_tracked_root(&mut self, cid: Cid) -> (bool, u64, CancellationToken) {
        self.clear_retired_root(&cid);
        if let Some(existing) = self.tracked_roots.get(&cid) {
            (false, existing.track_gen, existing.cancel.clone())
        } else {
            let track_gen = self.next_monotonic_seq();
            let cancel = CancellationToken::new();
            self.tracked_roots.insert(
                cid,
                TrackedRootEntry {
                    track_gen,
                    cancel: cancel.clone(),
                    local_holdings: BTreeSet::new(),
                },
            );
            (true, track_gen, cancel)
        }
    }

    fn remove_tracked_root(&mut self, cid: &Cid) -> bool {
        if let Some(entry) = self.tracked_roots.remove(cid) {
            entry.cancel.cancel();
            true
        } else {
            false
        }
    }

    /// Remove `cid` from `tracked_roots` and `volunteered_roots`, cancel its
    /// root-scoped token, coordinate any active in-flight pass writes, and
    /// record `cid` in the bounded local `retired_roots` suppression set.
    /// Caller must have preflighted capacity under `storage_write_gate`.
    /// Returns `true` if `cid` was previously tracked.
    fn record_retired_root(
        &mut self,
        cid: Cid,
        verifiable: bool,
        max_retired_roots: usize,
    ) -> bool {
        self.volunteered_roots.remove(&cid);
        let was_tracked = self.remove_tracked_root(&cid);

        let matching_passes: Vec<(Cid, u64)> = self
            .in_flight_pass_writes
            .keys()
            .filter(|(pass_cid, _)| pass_cid == &cid)
            .cloned()
            .collect();
        for key in matching_passes {
            self.in_flight_pass_writes.remove(&key);
            self.stale_write_dispositions
                .insert(key, StaleWriteDisposition::HandledByRetire);
        }

        if verifiable {
            self.retired_roots.insert(cid);
            debug_assert!(self.retired_roots.len() <= max_retired_roots);
        }
        was_tracked
    }
}

/// RAII registration cleaning up transient in-flight pass write tracking and
/// stale-write disposition entries when `reconcile_single_root` exits via
/// normal return, error, cancellation, or drop.
struct RootPassRegistration<'a> {
    control_state: &'a HostControlState,
    root_cid: Cid,
    track_gen: u64,
}

impl<'a> RootPassRegistration<'a> {
    fn new(control_state: &'a HostControlState, root_cid: Cid, track_gen: u64) -> Self {
        Self {
            control_state,
            root_cid,
            track_gen,
        }
    }
}

impl Drop for RootPassRegistration<'_> {
    fn drop(&mut self) {
        self.control_state
            .unregister_in_flight_pass(&self.root_cid, self.track_gen);
    }
}

/// Completed replication work accumulated incrementally during a single
/// reconciliation pass so partial work preceding a storage error,
/// cancellation, or synchronous future drop is never lost from cumulative
/// diagnostics.
#[derive(Debug, Default)]
pub(crate) struct PassWork {
    pub(crate) roots_discovered: u64,
    pub(crate) objects_pulled: u64,
    pub(crate) bytes_pulled: u64,
    pub(crate) corrupt_rejections: u64,
    pub(crate) flushes_completed: u64,
    pub(crate) budget_exhausted: bool,
    pub(crate) unknown_envelope_encounters: u64,
}

/// RAII guard committing accumulated [`PassWork`] to [`HostControlState`] on
/// normal pass completion, error return, or synchronous future destruction
/// (such as [`collective_runtime::TaskGroup::shutdown`] or dropping a pending
/// manual reconciliation future).
struct PassWorkGuard<'a> {
    control_state: &'a HostControlState,
    work: PassWork,
    committed: bool,
}

impl<'a> PassWorkGuard<'a> {
    fn new(control_state: &'a HostControlState) -> Self {
        Self {
            control_state,
            work: PassWork::default(),
            committed: false,
        }
    }

    fn work_mut(&mut self) -> &mut PassWork {
        &mut self.work
    }

    fn finish_success(mut self) {
        self.committed = true;
        self.control_state.record_pass_success(&self.work);
    }

    fn finish_failure(mut self, error: &ReplicationError) {
        self.committed = true;
        self.control_state.record_pass_failure(&self.work, error);
    }
}

impl Drop for PassWorkGuard<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.committed = true;
            self.control_state.record_pass_aborted(&self.work);
        }
    }
}

/// RAII reservation guaranteeing a tracked-root slot for a specific CID during
/// an in-flight local publish (`Host::publish_dag` /
/// `Host::publish_access_envelope`) so automatic tracking never fails or
/// exceeds `max_tracked_roots` after `LocalStore::flush` succeeds and never
/// leaks capacity on rollback.
pub(crate) struct TrackedRootReservation<'a> {
    state: &'a HostControlState,
    root_cid: Cid,
    active: bool,
}

impl TrackedRootReservation<'_> {
    pub(crate) fn commit(mut self, notify: bool) {
        let newly_inserted = {
            let mut inner = self
                .state
                .inner
                .lock()
                .expect("host control state lock poisoned");
            if self.active {
                inner.release_root_reservation(&self.root_cid);
                self.active = false;
            }
            let (inserted, _, _) = inner.insert_tracked_root(self.root_cid.clone());
            debug_assert!(inner.tracked_roots.len() <= self.state.max_tracked_roots);
            inserted
        };
        if notify && newly_inserted {
            self.state.wake_replication();
        }
    }
}

impl Drop for TrackedRootReservation<'_> {
    fn drop(&mut self) {
        if self.active {
            let mut inner = self
                .state
                .inner
                .lock()
                .expect("host control state lock poisoned");
            inner.release_root_reservation(&self.root_cid);
            self.active = false;
        }
    }
}

/// Thread-safe protocol control state shared between [`crate::Host`],
/// [`crate::HostPeerHandler`], and [`ReplicationEngine`].
///
/// Lock discipline: never held across `.await` points.
pub(crate) struct HostControlState {
    inner: Mutex<ControlStateInner>,
    max_tracked_roots: usize,
    max_retired_roots: usize,
    accept_announced_roots: bool,
    policy: FormatPolicy,
    wake_tx: Option<Sender<()>>,
}

impl fmt::Debug for HostControlState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        f.debug_struct("HostControlState")
            .field("tracked_roots", &inner.tracked_roots.len())
            .field("volunteered_roots", &inner.volunteered_roots.len())
            .field("retired_roots", &inner.retired_roots.len())
            .field("unflushed_objects", &inner.unflushed_objects.len())
            .field("max_tracked_roots", &self.max_tracked_roots)
            .field("max_retired_roots", &self.max_retired_roots)
            .field("accept_announced_roots", &self.accept_announced_roots)
            .finish()
    }
}

impl HostControlState {
    pub(crate) fn new(
        policy: FormatPolicy,
        replication: Option<&ReplicationConfig>,
        wake_tx: Option<Sender<()>>,
    ) -> Self {
        let mut inner = ControlStateInner::default();
        let (max_tracked_roots, max_retired_roots, accept_announced_roots) = match replication {
            Some(cfg) => {
                let cap = cfg.effective_max_tracked_roots();
                for root in &cfg.tracked_roots {
                    if inner.tracked_roots.len() < cap
                        && validate_cid_verifiable(root, policy).is_ok()
                    {
                        inner.insert_tracked_root(root.clone());
                    }
                }
                for root in &cfg.volunteered_roots {
                    if validate_cid_verifiable(root, policy).is_ok()
                        && (inner.tracked_roots.contains_key(root)
                            || inner.tracked_roots.len() < cap)
                    {
                        inner.insert_tracked_root(root.clone());
                        inner.volunteered_roots.insert(root.clone());
                    }
                }
                (cap, cfg.max_retired_roots, cfg.accept_announced_roots)
            }
            None => (DEFAULT_MAX_TRACKED_ROOTS, DEFAULT_MAX_RETIRED_ROOTS, false),
        };

        Self {
            inner: Mutex::new(inner),
            max_tracked_roots,
            max_retired_roots,
            accept_announced_roots,
            policy,
            wake_tx,
        }
    }

    pub(crate) const fn max_tracked_roots(&self) -> usize {
        self.max_tracked_roots
    }

    pub(crate) const fn max_retired_roots(&self) -> usize {
        self.max_retired_roots
    }

    pub(crate) fn accepts_announced_roots(&self) -> bool {
        self.accept_announced_roots
    }

    pub(crate) fn mark_unflushed(&self, cid: Cid) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner.unflushed_objects.insert(cid);
    }

    pub(crate) fn unmark_unflushed(&self, cid: &Cid) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner.unflushed_objects.remove(cid);
    }

    pub(crate) fn clear_unflushed(&self) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner.unflushed_objects.clear();
    }

    pub(crate) fn is_unflushed(&self, cid: &Cid) -> bool {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        inner.unflushed_objects.contains(cid)
    }

    pub(crate) fn has_unflushed_objects(&self) -> bool {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        !inner.unflushed_objects.is_empty()
    }

    pub(crate) fn reserve_tracked_root(
        &self,
        root_cid: &Cid,
    ) -> Result<TrackedRootReservation<'_>, usize> {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        if inner.can_accommodate_root(root_cid, self.max_tracked_roots) {
            *inner.reserved_roots.entry(root_cid.clone()).or_insert(0) += 1;
            debug_assert!(inner.occupied_root_slots() <= self.max_tracked_roots);
            Ok(TrackedRootReservation {
                state: self,
                root_cid: root_cid.clone(),
                active: true,
            })
        } else {
            Err(self.max_tracked_roots)
        }
    }

    /// Explicit local opt-in to track `root_cid` (clears any prior local
    /// retirement suppression for `root_cid` only when accepted), returning
    /// its active `(track_gen, root_cancel)` pair on success.
    pub(crate) fn track_root_with_gen(
        &self,
        root_cid: Cid,
        notify: bool,
    ) -> Option<(u64, CancellationToken)> {
        if validate_cid_verifiable(&root_cid, self.policy).is_err() {
            return None;
        }
        let (result, newly_inserted) = {
            let mut inner = self.inner.lock().expect("host control state lock poisoned");
            if let Some(existing) = inner.tracked_roots.get(&root_cid) {
                (Some((existing.track_gen, existing.cancel.clone())), false)
            } else if inner.can_accommodate_root(&root_cid, self.max_tracked_roots) {
                let (inserted, track_gen, cancel) = inner.insert_tracked_root(root_cid);
                debug_assert!(inner.occupied_root_slots() <= self.max_tracked_roots);
                (Some((track_gen, cancel)), inserted)
            } else {
                (None, false)
            }
        };
        if notify && newly_inserted {
            self.wake_replication();
        }
        result
    }

    /// Explicit local opt-in to track `root_cid` (clears any prior local
    /// retirement suppression for `root_cid` only when accepted).
    pub(crate) fn track_root(&self, root_cid: Cid, notify: bool) -> bool {
        self.track_root_with_gen(root_cid, notify).is_some()
    }

    /// Plain one-time untrack without recording local retirement suppression.
    pub(crate) fn untrack_root(&self, root_cid: &Cid) -> bool {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner.volunteered_roots.remove(root_cid);
        inner.remove_tracked_root(root_cid)
    }

    /// Preflight local retirement-suppression capacity for a complete
    /// deduplicated retirement batch before mutating `LocalStore`.
    pub(crate) fn preflight_retire_roots(&self, root_cids: &[Cid]) -> Result<(), RetireError> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        let current = inner.retired_roots.len();
        let required_additional = root_cids
            .iter()
            .filter(|cid| {
                validate_cid_verifiable(cid, self.policy).is_ok()
                    && !inner.retired_roots.contains(*cid)
            })
            .count();
        if current.saturating_add(required_additional) > self.max_retired_roots {
            return Err(RetireError::RetiredRootsFull {
                required_additional,
                current,
                limit: self.max_retired_roots,
            });
        }
        Ok(())
    }

    pub(crate) fn record_in_flight_pass_write(&self, root_cid: &Cid, track_gen: u64, cid: Cid) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner
            .in_flight_pass_writes
            .entry((root_cid.clone(), track_gen))
            .or_default()
            .push(cid);
    }

    pub(crate) fn in_flight_pass_writes_for_roots(&self, root_cids: &[Cid]) -> Vec<Cid> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        let mut cids = Vec::new();
        for ((pass_root, _), writes) in &inner.in_flight_pass_writes {
            if root_cids.contains(pass_root) {
                cids.extend(writes.iter().cloned());
            }
        }
        cids
    }

    /// Return all uncommitted volatile writes belonging to active in-flight
    /// reconciliation passes whose root is **not** in `excluded_roots`, so a
    /// full-store GC sweep never deletes objects mid-pull for a surviving
    /// root.
    pub(crate) fn in_flight_pass_writes_outside_roots(
        &self,
        excluded_roots: &[Cid],
    ) -> BTreeSet<Cid> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        let mut cids = BTreeSet::new();
        for ((pass_root, _), writes) in &inner.in_flight_pass_writes {
            if !excluded_roots.contains(pass_root) {
                cids.extend(writes.iter().cloned());
            }
        }
        cids
    }

    pub(crate) fn clear_in_flight_pass_writes(&self, root_cid: &Cid, track_gen: u64) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner
            .in_flight_pass_writes
            .remove(&(root_cid.clone(), track_gen));
    }

    pub(crate) fn record_tracked_root_holding(&self, root_cid: &Cid, track_gen: u64, cid: Cid) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        if let Some(entry) = inner.tracked_roots.get_mut(root_cid)
            && entry.track_gen == track_gen
        {
            entry.local_holdings.insert(cid);
        }
    }

    pub(crate) fn tracked_root_holdings_for_roots(&self, root_cids: &[Cid]) -> BTreeSet<Cid> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        let mut holdings = BTreeSet::new();
        for root in root_cids {
            if let Some(entry) = inner.tracked_roots.get(root) {
                holdings.extend(entry.local_holdings.iter().cloned());
            }
        }
        holdings
    }

    pub(crate) fn prune_tracked_root_holdings(&self, deleted_cids: &[Cid]) {
        if deleted_cids.is_empty() {
            return;
        }
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        for entry in inner.tracked_roots.values_mut() {
            for cid in deleted_cids {
                entry.local_holdings.remove(cid);
            }
        }
    }

    fn take_stale_write_disposition(
        &self,
        root_cid: &Cid,
        track_gen: u64,
    ) -> Option<StaleWriteDisposition> {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner
            .stale_write_dispositions
            .remove(&(root_cid.clone(), track_gen))
    }

    fn unregister_in_flight_pass(&self, root_cid: &Cid, track_gen: u64) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        let key = (root_cid.clone(), track_gen);
        inner.in_flight_pass_writes.remove(&key);
        inner.stale_write_dispositions.remove(&key);
    }

    /// Commit deliberate local retirement for canonically sorted `root_cids`:
    /// clears tracking and volunteering, releases tracked-root slots,
    /// invalidates and cancels any in-flight reconciliation passes or outbound
    /// broadcasts for those roots, marks coordinated in-flight pass writes as
    /// handled by this retirement transaction, and records each verifiable CID
    /// in the bounded local suppression set.
    ///
    /// Caller must hold `storage_write_gate` and have succeeded
    /// [`Self::preflight_retire_roots`].
    ///
    /// Returns the canonically sorted subset of `root_cids` that were actively
    /// tracked prior to this call.
    pub(crate) fn retire_roots(&self, root_cids: &[Cid]) -> Vec<Cid> {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        let mut untracked = Vec::new();
        for cid in root_cids {
            let verifiable = validate_cid_verifiable(cid, self.policy).is_ok();
            let was_tracked =
                inner.record_retired_root(cid.clone(), verifiable, self.max_retired_roots);
            if was_tracked {
                untracked.push(cid.clone());
            }
        }
        untracked
    }

    /// Explicit local opt-in to volunteer spare capacity for `root_cid`
    /// (clears any prior local retirement suppression only when accepted).
    pub(crate) fn volunteer_root(&self, root_cid: Cid, notify: bool) -> bool {
        if validate_cid_verifiable(&root_cid, self.policy).is_err() {
            return false;
        }
        let (accepted, changed) = {
            let mut inner = self.inner.lock().expect("host control state lock poisoned");
            if !inner.can_accommodate_root(&root_cid, self.max_tracked_roots) {
                (false, false)
            } else {
                let (t, _, _) = inner.insert_tracked_root(root_cid.clone());
                let v = inner.volunteered_roots.insert(root_cid);
                debug_assert!(inner.occupied_root_slots() <= self.max_tracked_roots);
                (true, t || v)
            }
        };
        if notify && changed {
            self.wake_replication();
        }
        accepted
    }

    pub(crate) fn unvolunteer_root(&self, root_cid: &Cid) -> bool {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner.volunteered_roots.remove(root_cid)
    }

    pub(crate) fn tracked_roots_snapshot(&self) -> Vec<Cid> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        inner.tracked_roots.keys().cloned().collect()
    }

    pub(crate) fn tracked_roots_with_gen_snapshot(&self) -> Vec<(Cid, u64, CancellationToken)> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        inner
            .tracked_roots
            .iter()
            .map(|(cid, entry)| (cid.clone(), entry.track_gen, entry.cancel.clone()))
            .collect()
    }

    pub(crate) fn is_tracked_at_gen(&self, root_cid: &Cid, expected_gen: u64) -> bool {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        inner
            .tracked_roots
            .get(root_cid)
            .is_some_and(|entry| entry.track_gen == expected_gen)
    }

    pub(crate) fn retired_roots_snapshot(&self) -> Vec<Cid> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        inner.retired_roots.iter().cloned().collect()
    }

    pub(crate) fn advertised_roots_for_wire(&self) -> Vec<Cid> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        debug_assert!(inner.tracked_roots.len() <= MAX_LIST_ROOTS_ENTRIES);
        inner.tracked_roots.keys().cloned().collect()
    }

    pub(crate) fn volunteered_roots_snapshot(&self) -> Vec<Cid> {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        inner.volunteered_roots.iter().cloned().collect()
    }

    pub(crate) fn is_volunteered(&self, root_cid: &Cid) -> bool {
        let inner = self.inner.lock().expect("host control state lock poisoned");
        inner.volunteered_roots.contains(root_cid)
    }

    /// Admit a root learned from a peer's `OP_LIST_ROOTS` response.
    ///
    /// Rejects unverifiable CIDs, deliberately retired (locally suppressed)
    /// roots, roots currently reserved for an unflushed local publish, already
    /// tracked roots, and overflows beyond `max_tracked_roots`. Returns `true`
    /// only when newly inserted into `tracked_roots`.
    pub(crate) fn admit_discovered_root(&self, root_cid: Cid) -> bool {
        if validate_cid_verifiable(&root_cid, self.policy).is_err() {
            return false;
        }
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        if inner.retired_roots.contains(&root_cid)
            || inner.tracked_roots.contains_key(&root_cid)
            || inner.reserved_roots.contains_key(&root_cid)
        {
            return false;
        }
        if inner.occupied_root_slots() >= self.max_tracked_roots {
            return false;
        }
        let (inserted, _, _) = inner.insert_tracked_root(root_cid);
        debug_assert!(inner.occupied_root_slots() <= self.max_tracked_roots);
        inserted
    }

    /// Process an inbound `OP_ANNOUNCE_ROOT` hint from a remote peer.
    ///
    /// Rejects deliberately retired (locally suppressed) roots and roots
    /// reserved for an unflushed local publish without waking replication or
    /// re-admitting them.
    pub(crate) fn receive_remote_announcement(&self, root_cid: Cid) -> bool {
        if !self.accept_announced_roots {
            return false;
        }
        if validate_cid_verifiable(&root_cid, self.policy).is_err() {
            return false;
        }
        let (accepted, newly_inserted) = {
            let mut inner = self.inner.lock().expect("host control state lock poisoned");
            if inner.retired_roots.contains(&root_cid) {
                (false, false)
            } else if inner.tracked_roots.contains_key(&root_cid) {
                (true, false)
            } else if inner.reserved_roots.contains_key(&root_cid)
                || inner.occupied_root_slots() >= self.max_tracked_roots
            {
                (false, false)
            } else {
                let (inserted, _, _) = inner.insert_tracked_root(root_cid);
                debug_assert!(inner.occupied_root_slots() <= self.max_tracked_roots);
                (true, inserted)
            }
        };
        if newly_inserted {
            self.wake_replication();
        }
        accepted
    }

    fn accumulate_work_locked(stats: &mut ReplicationStats, work: &PassWork) {
        stats.roots_discovered = stats.roots_discovered.saturating_add(work.roots_discovered);
        stats.objects_pulled = stats.objects_pulled.saturating_add(work.objects_pulled);
        stats.bytes_pulled = stats.bytes_pulled.saturating_add(work.bytes_pulled);
        stats.corrupt_rejections = stats
            .corrupt_rejections
            .saturating_add(work.corrupt_rejections);
        stats.flushes_completed = stats
            .flushes_completed
            .saturating_add(work.flushes_completed);
        if work.budget_exhausted {
            stats.budget_exhaustions = stats.budget_exhaustions.saturating_add(1);
        }
        stats.unknown_envelope_encounters = stats
            .unknown_envelope_encounters
            .saturating_add(work.unknown_envelope_encounters);
    }

    pub(crate) fn record_pass_success(&self, work: &PassWork) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        inner.stats.passes_completed = inner.stats.passes_completed.saturating_add(1);
        Self::accumulate_work_locked(&mut inner.stats, work);
        inner.last_error = None;
    }

    pub(crate) fn record_pass_failure(&self, work: &PassWork, error: &ReplicationError) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        Self::accumulate_work_locked(&mut inner.stats, work);
        if matches!(
            error,
            ReplicationError::Cancelled | ReplicationError::ShutDown
        ) {
            return;
        }
        inner.stats.passes_failed = inner.stats.passes_failed.saturating_add(1);
        if matches!(error, ReplicationError::LocalStore(_)) {
            inner.stats.local_store_errors = inner.stats.local_store_errors.saturating_add(1);
        }
        inner.last_error = Some(error.clone());
    }

    pub(crate) fn record_pass_aborted(&self, work: &PassWork) {
        let mut inner = self.inner.lock().expect("host control state lock poisoned");
        Self::accumulate_work_locked(&mut inner.stats, work);
    }

    pub(crate) fn stats_snapshot(&self) -> ReplicationStats {
        self.inner
            .lock()
            .expect("host control state lock poisoned")
            .stats
    }

    pub(crate) fn last_error_snapshot(&self) -> Option<ReplicationError> {
        self.inner
            .lock()
            .expect("host control state lock poisoned")
            .last_error
            .clone()
    }

    pub(crate) fn diagnostics(&self, known_peers: &[PeerId]) -> HostProtocolStateDiagnostics {
        let inner = self.inner.lock().expect("host control state lock poisoned");

        let known_peers_count = known_peers.len() as u64;
        let peer_bytes: u64 = known_peers.iter().fold(0u64, |acc, peer| {
            acc.saturating_add(peer.as_bytes().len() as u64)
        });

        let tracked_roots_count = inner.tracked_roots.len() as u64;
        let volunteered_roots_count = inner.volunteered_roots.len() as u64;
        let root_bytes: u64 = inner.tracked_roots.keys().fold(0u64, |acc, cid| {
            acc.saturating_add(cid.as_canonical_bytes().len() as u64)
                .saturating_add(TRACKED_ROOT_FLAG_BYTES)
                .saturating_add(TRACKED_ROOT_GENERATION_BYTES)
        });

        let retired_roots_count = inner.retired_roots.len() as u64;
        let retired_bytes: u64 = inner.retired_roots.iter().fold(0u64, |acc, cid| {
            acc.saturating_add(cid.as_canonical_bytes().len() as u64)
        });

        let unflushed_objects_count = inner.unflushed_objects.len() as u64;
        let unflushed_bytes: u64 = inner.unflushed_objects.iter().fold(0u64, |acc, cid| {
            acc.saturating_add(cid.as_canonical_bytes().len() as u64)
        });

        let state_bytes = peer_bytes
            .saturating_add(root_bytes)
            .saturating_add(retired_bytes)
            .saturating_add(unflushed_bytes);

        let index_entries = known_peers_count
            .saturating_add(tracked_roots_count)
            .saturating_add(retired_roots_count)
            .saturating_add(unflushed_objects_count);

        HostProtocolStateDiagnostics {
            state_bytes,
            index_entries,
            known_peers_count,
            tracked_roots_count,
            volunteered_roots_count,
            retired_roots_count,
            unflushed_objects_count,
        }
    }

    pub(crate) fn wake_replication(&self) {
        if let Some(tx) = &self.wake_tx {
            let _ = tx.try_send(());
        }
    }
}

// ---------------------------------------------------------------------------
// Shared durable blind link-graph completeness evaluator (ADR 0003, ADR 0005)
// ---------------------------------------------------------------------------

pub(crate) enum CompletenessCheckError {
    LocalStore(LocalStoreError),
    Cancelled,
}

/// Evaluate whether `store` holds a verified, **crash-durable (flushed)**
/// complete copy of the Merkle DAG rooted at bare `root`, walking strictly
/// visible [`ObjectEnvelope::links`] without decryption keys (ADR 0003,
/// ADR 0005, ADR 0009).
///
/// Uses authoritative per-CID [`LocalStore::is_object_durable`] checks so
/// volatile/unflushed writes (including direct writes or standalone handlers
/// in a mixed durable/volatile store), missing objects, locally corrupted
/// objects, or unverifiable child CIDs never claim
/// [`CompletenessStatus::CompleteCopy`].
///
/// Any intact durable object with [`ObjectError::UnknownEnvelopeVersion`]
/// yields [`CompletenessStatus::UnknownChildren`] — never assumed to have zero
/// links.
pub(crate) async fn evaluate_durable_completeness<S: LocalStore + ?Sized>(
    store: &S,
    root: &Cid,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
    cancel: Option<&CancellationToken>,
) -> Result<CompletenessStatus, CompletenessCheckError> {
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(CompletenessCheckError::Cancelled);
    }

    let mut queue = VecDeque::new();
    let mut visited = BTreeSet::new();
    let mut missing = BTreeSet::new();
    let mut first_unknown: Option<Cid> = None;

    visited.insert(root.clone());
    queue.push_back(root.clone());

    while let Some(cid) = queue.pop_front() {
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(CompletenessCheckError::Cancelled);
        }

        if validate_cid_verifiable(&cid, policy).is_err() {
            missing.insert(cid);
            continue;
        }

        match store.is_object_durable(&cid).await {
            Ok(true) => {}
            Ok(false)
            | Err(LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_)) => {
                missing.insert(cid);
                continue;
            }
            Err(err) => return Err(CompletenessCheckError::LocalStore(err)),
        }

        match store.get_object(&cid).await {
            Ok(raw_bytes) => match verify_and_decode_envelope(&cid, &raw_bytes, bounds, policy) {
                Ok(envelope) => {
                    for child in envelope.links() {
                        if visited.insert(child.clone()) {
                            queue.push_back(child.clone());
                        }
                    }
                }
                Err(ObjectError::UnknownEnvelopeVersion { .. }) => {
                    if first_unknown.is_none() {
                        first_unknown = Some(cid);
                    }
                }
                Err(_) => {
                    missing.insert(cid);
                }
            },
            Err(LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_)) => {
                missing.insert(cid);
            }
            Err(err) => return Err(CompletenessCheckError::LocalStore(err)),
        }
    }

    if let Some(at) = first_unknown {
        Ok(CompletenessStatus::UnknownChildren { at })
    } else if !missing.is_empty() {
        Ok(CompletenessStatus::Incomplete {
            missing: missing.into_iter().collect(),
        })
    } else {
        Ok(CompletenessStatus::CompleteCopy)
    }
}

/// Evaluate durable presence and complete-copy status for a single queried
/// bare `cid` in response to `OP_HAS_OBJECT` using authoritative per-CID
/// [`LocalStore::is_object_durable`] checks (ADR 0003, ADR 0005).
pub(crate) async fn evaluate_has_object_durable<S: LocalStore + ?Sized>(
    store: &S,
    cid: &Cid,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
    cancel: &CancellationToken,
) -> Result<HasObjectResponse, CompletenessCheckError> {
    if cancel.is_cancelled() {
        return Err(CompletenessCheckError::Cancelled);
    }

    match store.is_object_durable(cid).await {
        Ok(true) => {}
        Ok(false)
        | Err(LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_)) => {
            return Ok(HasObjectResponse::absent());
        }
        Err(err) => return Err(CompletenessCheckError::LocalStore(err)),
    }

    if cancel.is_cancelled() {
        return Err(CompletenessCheckError::Cancelled);
    }

    let raw_bytes = match store.get_object(cid).await {
        Ok(bytes) => bytes,
        Err(LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_)) => {
            return Ok(HasObjectResponse::absent());
        }
        Err(err) => return Err(CompletenessCheckError::LocalStore(err)),
    };

    if cancel.is_cancelled() {
        return Err(CompletenessCheckError::Cancelled);
    }

    // Object itself is durably present and verified. Fast-path leaf objects
    // without starting a full BFS, and refuse to claim complete_copy on
    // unfamiliar or invalid envelopes (ADR 0003).
    let envelope = match verify_and_decode_envelope(cid, &raw_bytes, bounds, policy) {
        Ok(env) => env,
        Err(_) => return Ok(HasObjectResponse::present_partial()),
    };

    if envelope.links().is_empty() {
        return Ok(HasObjectResponse::present_complete());
    }

    let status = evaluate_durable_completeness(store, cid, bounds, policy, Some(cancel)).await?;

    if status.is_complete_copy() {
        Ok(HasObjectResponse::present_complete())
    } else {
        Ok(HasObjectResponse::present_partial())
    }
}

// ---------------------------------------------------------------------------
// Naive Stage 2 Replication & Repair Engine
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub(crate) struct ReplicationCancel {
    host: CancellationToken,
    caller: Option<CancellationToken>,
}

impl ReplicationCancel {
    pub(crate) fn host_only(host: CancellationToken) -> Self {
        Self { host, caller: None }
    }

    pub(crate) fn combined(host: CancellationToken, caller: CancellationToken) -> Self {
        Self {
            host,
            caller: Some(caller),
        }
    }

    fn is_cancelled(&self) -> bool {
        self.host.is_cancelled()
            || self
                .caller
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }

    async fn cancelled(&self) {
        match &self.caller {
            Some(caller) => {
                let _ = select_biased(pin!(self.host.cancelled()), pin!(caller.cancelled())).await;
            }
            None => self.host.cancelled().await,
        }
    }

    fn call_token(&self) -> CancellationToken {
        match &self.caller {
            Some(caller) => caller.child_token(),
            None => self.host.child_token(),
        }
    }
}

struct ObjectProbeSummary {
    present_holders: Vec<PeerId>,
    present_count: usize,
    complete_copy_count: usize,
}

enum PulledObject {
    Valid {
        raw_bytes: Bytes,
        envelope: ObjectEnvelope,
    },
    UnknownEnvelope,
    Unavailable,
    Stale,
}

enum StorePullOutcome {
    Stored { newly_inserted: bool },
    AlreadyDurable { metadata_needs_flush: bool },
    BudgetExhausted,
    RootStale,
}

enum EnsurePartialHoldingOutcome {
    AlreadyRecorded { durable: bool },
    Recorded,
    BudgetExhausted,
    ObjectMissing,
    ObjectCorrupt,
    RootStale,
}

enum EnsurePartialHoldingLocked {
    AlreadyRecorded { durable: bool },
    Recorded { prev_raw: Option<Arc<[u8]>> },
    BudgetExhausted,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FetchStoreIntent {
    InspectLinksOnly,
    RepairCorruptInPlace,
    StoreVolunteered,
    StoreUnderReplicated,
}

pub(crate) struct ReplicationEngine {
    config: ReplicationConfig,
    request_timeout: DurationNs,
    max_retries_per_peer: u32,
    retry_backoff_base: DurationNs,
    retry_backoff_max: DurationNs,
    peer_order: PeerOrder,
    bounds: ObjectBounds,
    policy: FormatPolicy,
    clock: Arc<dyn Clock>,
    rng: Mutex<RngStream>,
    store: Arc<dyn LocalStore>,
    storage_write_gate: Arc<Semaphore>,
    reconcile_gate: Arc<Semaphore>,
    peer_client: PeerClient<Arc<dyn PeerTransport>>,
    known_peers: Arc<Mutex<Vec<PeerId>>>,
    control_state: Arc<HostControlState>,
}

impl ReplicationEngine {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        config: ReplicationConfig,
        request_timeout: DurationNs,
        max_retries_per_peer: u32,
        retry_backoff_base: DurationNs,
        retry_backoff_max: DurationNs,
        peer_order: PeerOrder,
        bounds: ObjectBounds,
        policy: FormatPolicy,
        clock: Arc<dyn Clock>,
        rng: RngStream,
        store: Arc<dyn LocalStore>,
        storage_write_gate: Arc<Semaphore>,
        reconcile_gate: Arc<Semaphore>,
        peer_client: PeerClient<Arc<dyn PeerTransport>>,
        known_peers: Arc<Mutex<Vec<PeerId>>>,
        control_state: Arc<HostControlState>,
    ) -> Self {
        Self {
            config,
            request_timeout,
            max_retries_per_peer,
            retry_backoff_base,
            retry_backoff_max,
            peer_order,
            bounds,
            policy,
            clock,
            rng: Mutex::new(rng),
            store,
            storage_write_gate,
            reconcile_gate,
            peer_client,
            known_peers,
            control_state,
        }
    }

    pub(crate) async fn run_loop(
        self: Arc<Self>,
        token: CancellationToken,
        mut wake_rx: Receiver<()>,
    ) {
        if token.is_cancelled() {
            return;
        }

        let initial_delay = self.draw_jitter(self.config.initial_jitter_max);
        if !initial_delay.is_zero() {
            match select_biased(
                pin!(token.cancelled()),
                pin!(select_biased(
                    pin!(wake_rx.recv()),
                    pin!(self.clock.sleep(initial_delay)),
                )),
            )
            .await
            {
                Either::First(()) | Either::Second(Either::First(None)) => return,
                Either::Second(Either::First(Some(()))) => {
                    if !self.sleep_wake_jitter(&token).await {
                        return;
                    }
                }
                Either::Second(Either::Second(())) => {}
            }
        }

        loop {
            if token.is_cancelled() {
                return;
            }

            while wake_rx.try_recv().is_ok() {}

            let cancel = ReplicationCancel::host_only(token.child_token());
            match self.reconcile_once(&cancel).await {
                Ok(_) => {}
                Err(ReplicationError::Cancelled | ReplicationError::ShutDown) => return,
                Err(_) => {
                    // Failure is already recorded in ReplicationStats and
                    // Host::last_replication_error; keep running so subsequent
                    // periodic or wakeup passes retry cleanly.
                }
            }

            if token.is_cancelled() {
                return;
            }

            if self.config.reconcile_interval.is_zero() {
                match select_biased(pin!(token.cancelled()), pin!(wake_rx.recv())).await {
                    Either::First(()) | Either::Second(None) => return,
                    Either::Second(Some(())) => {
                        if !self.sleep_wake_jitter(&token).await {
                            return;
                        }
                    }
                }
            } else {
                match select_biased(
                    pin!(token.cancelled()),
                    pin!(select_biased(
                        pin!(wake_rx.recv()),
                        pin!(self.clock.sleep(self.config.reconcile_interval)),
                    )),
                )
                .await
                {
                    Either::First(()) | Either::Second(Either::First(None)) => return,
                    Either::Second(Either::First(Some(()))) => {
                        if !self.sleep_wake_jitter(&token).await {
                            return;
                        }
                    }
                    Either::Second(Either::Second(())) => {}
                }
            }
        }
    }

    async fn sleep_wake_jitter(&self, token: &CancellationToken) -> bool {
        let delay = self.draw_jitter(self.config.wake_jitter_max);
        if delay.is_zero() {
            return !token.is_cancelled();
        }
        matches!(
            select_biased(pin!(token.cancelled()), pin!(self.clock.sleep(delay))).await,
            Either::Second(())
        )
    }

    pub(crate) async fn announce_root(
        &self,
        root_cid: &Cid,
        cancel: &ReplicationCancel,
    ) -> Result<AnnounceRootOutcome, ReplicationError> {
        if cancel.is_cancelled() {
            return Err(ReplicationError::Cancelled);
        }
        validate_cid_verifiable(root_cid, self.policy)?;

        // Track locally so peers polling OP_LIST_ROOTS also discover this root,
        // and bind this outbound broadcast to the established tracking
        // generation so concurrent retirement/untracking immediately halts
        // announcements to subsequent peers.
        let Some((track_gen, root_cancel)) = self
            .control_state
            .track_root_with_gen(root_cid.clone(), false)
        else {
            return Err(ReplicationError::TrackedRootsFull {
                root_cid: root_cid.clone(),
                limit: self.control_state.max_tracked_roots(),
            });
        };

        let peers = self.order_known_peers(&BTreeSet::new());
        let mut peers_contacted = 0usize;
        let mut peers_accepted = 0usize;
        let mut peers_failed = 0usize;

        for peer in peers {
            if cancel.is_cancelled() {
                return Err(ReplicationError::Cancelled);
            }
            if root_cancel.is_cancelled()
                || !self.control_state.is_tracked_at_gen(root_cid, track_gen)
            {
                break;
            }
            peers_contacted = peers_contacted.saturating_add(1);

            let call_token = cancel.call_token();
            let _guard = call_token.drop_guard();
            let opts = CallOptions::new(self.request_timeout, ANNOUNCE_ROOT_RESPONSE_BYTES)
                .with_idempotent(true)
                .with_cancel(call_token);

            let fut = self
                .peer_client
                .announce_root_with_options(&peer, root_cid, opts);
            match select_biased(
                pin!(cancel.cancelled()),
                pin!(select_biased(
                    pin!(root_cancel.cancelled()),
                    pin!(timeout(&*self.clock, self.request_timeout, fut)),
                )),
            )
            .await
            {
                Either::First(()) => return Err(ReplicationError::Cancelled),
                Either::Second(Either::First(())) => {
                    peers_failed = peers_failed.saturating_add(1);
                    break;
                }
                Either::Second(Either::Second(Ok(Ok(true)))) => {
                    peers_accepted = peers_accepted.saturating_add(1);
                }
                Either::Second(Either::Second(Ok(Err(PeerClientError::Transport(
                    TransportError::Cancelled,
                ))))) => {
                    return Err(ReplicationError::Cancelled);
                }
                Either::Second(Either::Second(Ok(Ok(false)) | Ok(Err(_)) | Err(_))) => {
                    peers_failed = peers_failed.saturating_add(1);
                }
            }
        }

        Ok(AnnounceRootOutcome {
            root_cid: root_cid.clone(),
            peers_contacted,
            peers_accepted,
            peers_failed,
        })
    }

    pub(crate) async fn reconcile_once(
        &self,
        cancel: &ReplicationCancel,
    ) -> Result<ReconciliationReport, ReplicationError> {
        if cancel.is_cancelled() {
            return Err(ReplicationError::Cancelled);
        }

        let _pass_permit = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.reconcile_gate.acquire()),
        )
        .await
        {
            Either::First(()) => return Err(ReplicationError::Cancelled),
            Either::Second(Err(_)) => return Err(ReplicationError::ShutDown),
            Either::Second(Ok(permit)) => permit,
        };

        if cancel.is_cancelled() {
            return Err(ReplicationError::Cancelled);
        }

        let mut work_guard = PassWorkGuard::new(&self.control_state);
        let result = self
            .reconcile_once_locked(cancel, work_guard.work_mut())
            .await;
        match &result {
            Ok(_) => work_guard.finish_success(),
            Err(err) => work_guard.finish_failure(err),
        }
        result
    }

    async fn reconcile_once_locked(
        &self,
        cancel: &ReplicationCancel,
        work: &mut PassWork,
    ) -> Result<ReconciliationReport, ReplicationError> {
        let mut tainted_peers: BTreeSet<PeerId> = BTreeSet::new();
        let ordered_peers = self.order_known_peers(&tainted_peers);

        let mut roots_discovered = 0usize;
        if self.config.discover_roots_from_peers && !ordered_peers.is_empty() {
            roots_discovered = self
                .discover_roots_from_peers(&ordered_peers, &mut tainted_peers, work, cancel)
                .await?;
        }

        let tracked_roots = self.control_state.tracked_roots_with_gen_snapshot();
        let mut report = ReconciliationReport {
            roots_discovered,
            roots: Vec::with_capacity(tracked_roots.len()),
            ..ReconciliationReport::default()
        };

        for (root_cid, track_gen, root_cancel) in tracked_roots {
            if cancel.is_cancelled() {
                return Err(ReplicationError::Cancelled);
            }
            if root_cancel.is_cancelled()
                || !self.control_state.is_tracked_at_gen(&root_cid, track_gen)
            {
                continue;
            }
            let Some(root_report) = self
                .reconcile_single_root(
                    &root_cid,
                    track_gen,
                    &root_cancel,
                    &ordered_peers,
                    &mut tainted_peers,
                    work,
                    cancel,
                )
                .await?
            else {
                continue;
            };
            report.total_objects_pulled = report
                .total_objects_pulled
                .saturating_add(root_report.objects_pulled);
            report.total_bytes_pulled = report
                .total_bytes_pulled
                .saturating_add(root_report.bytes_pulled);
            report.total_corrupt_rejections = report
                .total_corrupt_rejections
                .saturating_add(root_report.corrupt_rejections);
            if root_report.flushed {
                report.flushes_completed = report.flushes_completed.saturating_add(1);
            }
            if root_report.budget_exhausted {
                report.budget_exhausted = true;
            }
            report.roots.push(root_report);
        }

        Ok(report)
    }

    async fn discover_roots_from_peers(
        &self,
        ordered_peers: &[PeerId],
        tainted_peers: &mut BTreeSet<PeerId>,
        work: &mut PassWork,
        cancel: &ReplicationCancel,
    ) -> Result<usize, ReplicationError> {
        let before: BTreeSet<Cid> = self
            .control_state
            .tracked_roots_snapshot()
            .into_iter()
            .collect();
        let mut newly_discovered: BTreeSet<Cid> = BTreeSet::new();

        for peer in ordered_peers {
            if cancel.is_cancelled() {
                return Err(ReplicationError::Cancelled);
            }
            if tainted_peers.contains(peer) {
                continue;
            }

            let call_token = cancel.call_token();
            let _guard = call_token.drop_guard();
            let opts = CallOptions::new(self.request_timeout, MAX_LIST_ROOTS_RESPONSE_BYTES)
                .with_idempotent(true)
                .with_cancel(call_token);

            let fut = self.peer_client.list_roots_with_options(peer, opts);
            let res = match select_biased(
                pin!(cancel.cancelled()),
                pin!(timeout(&*self.clock, self.request_timeout, fut)),
            )
            .await
            {
                Either::First(()) => return Err(ReplicationError::Cancelled),
                Either::Second(Ok(r)) => r,
                Either::Second(Err(_)) => Err(PeerClientError::Transport(TransportError::TimedOut)),
            };

            match res {
                Ok(peer_roots) => {
                    for cid in peer_roots {
                        if !before.contains(&cid)
                            && !newly_discovered.contains(&cid)
                            && self.control_state.admit_discovered_root(cid.clone())
                        {
                            newly_discovered.insert(cid);
                            work.roots_discovered = work.roots_discovered.saturating_add(1);
                        }
                    }
                }
                Err(PeerClientError::Transport(TransportError::Cancelled)) => {
                    return Err(ReplicationError::Cancelled);
                }
                Err(PeerClientError::Transport(TransportError::MalformedResponse)) => {
                    tainted_peers.insert(peer.clone());
                }
                Err(_) => {}
            }
        }

        Ok(newly_discovered.len())
    }

    #[allow(clippy::too_many_arguments)]
    async fn reconcile_single_root(
        &self,
        root_cid: &Cid,
        track_gen: u64,
        root_cancel: &CancellationToken,
        ordered_peers: &[PeerId],
        tainted_peers: &mut BTreeSet<PeerId>,
        work: &mut PassWork,
        cancel: &ReplicationCancel,
    ) -> Result<Option<RootReconciliationReport>, ReplicationError> {
        let _pass_reg = RootPassRegistration::new(&self.control_state, root_cid.clone(), track_gen);

        if root_cancel.is_cancelled() || !self.control_state.is_tracked_at_gen(root_cid, track_gen)
        {
            return Ok(None);
        }

        let initial_local_status = self.eval_local_completeness(root_cid, cancel).await?;
        if root_cancel.is_cancelled() || !self.control_state.is_tracked_at_gen(root_cid, track_gen)
        {
            return Ok(None);
        }

        // If this host already holds a complete durable copy of root_cid, it
        // has nothing left to pull or repair for this root.
        if initial_local_status.is_complete_copy() {
            return Ok(Some(RootReconciliationReport {
                root_cid: root_cid.clone(),
                local_status: initial_local_status,
                peer_complete_copies: 0,
                total_complete_copies: 1,
                objects_pulled: 0,
                bytes_pulled: 0,
                corrupt_rejections: 0,
                flushed: false,
                budget_exhausted: false,
                unknown_envelope_cids: Vec::new(),
                skipped_healthy: true,
            }));
        }

        let volunteered =
            self.config.volunteer_all_tracked_roots || self.control_state.is_volunteered(root_cid);

        if !volunteered && self.config.k_target == 0 {
            return Ok(Some(RootReconciliationReport {
                root_cid: root_cid.clone(),
                local_status: initial_local_status,
                peer_complete_copies: 0,
                total_complete_copies: 0,
                objects_pulled: 0,
                bytes_pulled: 0,
                corrupt_rejections: 0,
                flushed: false,
                budget_exhausted: false,
                unknown_envelope_cids: Vec::new(),
                skipped_healthy: true,
            }));
        }

        let initial_usage = self.read_storage_usage(cancel).await?;
        let has_volatile_objects = initial_usage.volatile_object_bytes > 0
            || initial_usage.has_unflushed_changes
            || self.control_state.has_unflushed_objects();

        // No remote peers configured and no volatile local objects to commit.
        if ordered_peers.is_empty() && !has_volatile_objects {
            let unknown_envelope_cids = match &initial_local_status {
                CompletenessStatus::UnknownChildren { at } => {
                    work.unknown_envelope_encounters =
                        work.unknown_envelope_encounters.saturating_add(1);
                    vec![at.clone()]
                }
                _ => Vec::new(),
            };
            return Ok(Some(RootReconciliationReport {
                root_cid: root_cid.clone(),
                local_status: initial_local_status,
                peer_complete_copies: 0,
                total_complete_copies: 0,
                objects_pulled: 0,
                bytes_pulled: 0,
                corrupt_rejections: 0,
                flushed: false,
                budget_exhausted: false,
                unknown_envelope_cids,
                skipped_healthy: false,
            }));
        }

        // Fast-path root probe: check how many reachable peers hold a complete
        // durable copy of root_cid.
        let Some(root_probe) = self
            .probe_peers_for_object(
                root_cid,
                track_gen,
                root_cancel,
                root_cid,
                ordered_peers,
                tainted_peers,
                cancel,
            )
            .await?
        else {
            return Ok(None);
        };
        if root_cancel.is_cancelled() || !self.control_state.is_tracked_at_gen(root_cid, track_gen)
        {
            return Ok(None);
        }

        if !volunteered && root_probe.complete_copy_count >= self.config.k_target {
            return Ok(Some(RootReconciliationReport {
                root_cid: root_cid.clone(),
                local_status: initial_local_status,
                peer_complete_copies: root_probe.complete_copy_count,
                total_complete_copies: root_probe.complete_copy_count,
                objects_pulled: 0,
                bytes_pulled: 0,
                corrupt_rejections: 0,
                flushed: false,
                budget_exhausted: false,
                unknown_envelope_cids: Vec::new(),
                skipped_healthy: true,
            }));
        }

        // If local store has zero available headroom and no volatile local
        // objects to commit, skip early only when `root_cid` itself is missing
        // locally AND cannot be traversed without storing. When `root_cid`
        // already has `>= k_target` peer copies while fewer than `k_target`
        // peers hold a complete copy, traverse its links in memory without
        // storing it (even when volunteered) so locally stored corrupted
        // descendants can still be repaired in-place at zero net capacity.
        let can_traverse_root_without_storing = root_probe.present_count >= self.config.k_target
            && root_probe.complete_copy_count < self.config.k_target;
        if initial_usage.available_bytes() == 0 && !has_volatile_objects {
            let root_locally_missing = match self.read_local_object(root_cid, cancel).await? {
                Ok(_) | Err(LocalStoreError::CorruptLocalData(_)) => false,
                Err(LocalStoreError::UnavailableLocally) => true,
                Err(err) => return Err(ReplicationError::LocalStore(err)),
            };
            if root_locally_missing && !can_traverse_root_without_storing {
                work.budget_exhausted = true;
                return Ok(Some(RootReconciliationReport {
                    root_cid: root_cid.clone(),
                    local_status: initial_local_status,
                    peer_complete_copies: root_probe.complete_copy_count,
                    total_complete_copies: root_probe.complete_copy_count,
                    objects_pulled: 0,
                    bytes_pulled: 0,
                    corrupt_rejections: 0,
                    flushed: false,
                    budget_exhausted: true,
                    unknown_envelope_cids: Vec::new(),
                    skipped_healthy: false,
                }));
            }
        }

        // Blind BFS traversal over bare CIDs and visible ObjectEnvelope::links.
        // Each queued entry carries `parent_absent`: true when the node was
        // discovered through an ancestor not stored locally (`InspectLinksOnly`
        // or tight-budget volunteered fallback). Any locally stored node with
        // `parent_absent == true` is a detached subtree root persisted under
        // `replication.partial_holdings` so crash-recovered reconstructed hosts
        // protect durable partial replicas offline before reconciliation runs.
        let mut queue: VecDeque<(Cid, bool)> = VecDeque::new();
        let mut visited = BTreeSet::new();
        visited.insert(root_cid.clone());
        queue.push_back((root_cid.clone(), false));

        let mut cached_root_probe = Some(root_probe);
        let mut objects_pulled: u64 = 0;
        let mut bytes_pulled: u64 = 0;
        let mut corrupt_rejections: u64 = 0;
        let mut needs_flush = false;
        let mut pass_volatile_writes: Vec<Cid> = Vec::new();
        let mut pass_partial_holdings_prev: Option<Option<Arc<[u8]>>> = None;
        // Separate budget-exhaustion reporting from write gating so an
        // oversized optional volunteered copy failing capacity does not block
        // smaller under-replicated descendant repairs when positive headroom
        // remains.
        let mut budget_exhausted = false;
        let mut volunteered_budget_exhausted = false;
        let mut required_budget_exhausted = false;
        let mut unknown_envelope_cids: Vec<Cid> = Vec::new();
        let mut peer_complete_copies_for_root: usize = 0;

        while let Some((cid, parent_absent)) = queue.pop_front() {
            if cancel.is_cancelled() {
                return Err(ReplicationError::Cancelled);
            }
            if root_cancel.is_cancelled()
                || !self.control_state.is_tracked_at_gen(root_cid, track_gen)
            {
                self.cleanup_stale_volatile_writes(
                    root_cid,
                    track_gen,
                    &pass_volatile_writes,
                    &mut pass_partial_holdings_prev,
                    cancel,
                )
                .await?;
                return Ok(None);
            }

            if validate_cid_verifiable(&cid, self.policy).is_err() {
                continue;
            }

            let is_root = &cid == root_cid;
            let root_probe_opt = if is_root {
                cached_root_probe.take()
            } else {
                None
            };
            if let Some(ref probe) = root_probe_opt {
                peer_complete_copies_for_root = probe.complete_copy_count;
            }

            // 1. Check LocalStore live view first (handles already-durable
            //    copies, volatile cached or externally written copies needing
            //    flush, and local bit-rot self-repair).
            let (local_present_and_valid, was_locally_corrupt) = match self
                .read_local_object(&cid, cancel)
                .await?
            {
                Ok(raw_bytes) => {
                    match verify_and_decode_envelope(&cid, &raw_bytes, &self.bounds, self.policy) {
                        Ok(envelope) => {
                            let mut ownership_established = true;
                            let mut local_outcome = (true, false);
                            if parent_absent {
                                // Establish durable ownership for a detached
                                // subtree root BEFORE admitting dependent
                                // writes or flushing its subtree.
                                match self
                                    .ensure_detached_partial_holding_for_root(
                                        root_cid,
                                        track_gen,
                                        &cid,
                                        &mut pass_partial_holdings_prev,
                                        cancel,
                                    )
                                    .await?
                                {
                                    EnsurePartialHoldingOutcome::AlreadyRecorded { durable } => {
                                        if !durable {
                                            needs_flush = true;
                                        }
                                    }
                                    EnsurePartialHoldingOutcome::Recorded => {
                                        needs_flush = true;
                                    }
                                    EnsurePartialHoldingOutcome::BudgetExhausted => {
                                        budget_exhausted = true;
                                        work.budget_exhausted = true;
                                        ownership_established = false;
                                    }
                                    EnsurePartialHoldingOutcome::ObjectMissing => {
                                        ownership_established = false;
                                        local_outcome = (false, false);
                                    }
                                    EnsurePartialHoldingOutcome::ObjectCorrupt => {
                                        ownership_established = false;
                                        local_outcome = (false, true);
                                    }
                                    EnsurePartialHoldingOutcome::RootStale => {
                                        self.cleanup_stale_volatile_writes(
                                            root_cid,
                                            track_gen,
                                            &pass_volatile_writes,
                                            &mut pass_partial_holdings_prev,
                                            cancel,
                                        )
                                        .await?;
                                        return Ok(None);
                                    }
                                }
                            }
                            if ownership_established {
                                self.control_state.record_tracked_root_holding(
                                    root_cid,
                                    track_gen,
                                    cid.clone(),
                                );
                                if self.control_state.is_unflushed(&cid)
                                    || !self.is_local_object_durable(&cid, cancel).await?
                                {
                                    needs_flush = true;
                                }
                                for child in envelope.links() {
                                    if visited.insert(child.clone()) {
                                        queue.push_back((child.clone(), false));
                                    }
                                }
                            }
                            local_outcome
                        }
                        Err(ObjectError::UnknownEnvelopeVersion { .. }) => {
                            // ADR 0003: intact bytes with unfamiliar
                            // envelope version — never assume zero links,
                            // never claim complete copy.
                            let mut ownership_established = true;
                            let mut local_outcome = (true, false);
                            if parent_absent {
                                match self
                                    .ensure_detached_partial_holding_for_root(
                                        root_cid,
                                        track_gen,
                                        &cid,
                                        &mut pass_partial_holdings_prev,
                                        cancel,
                                    )
                                    .await?
                                {
                                    EnsurePartialHoldingOutcome::AlreadyRecorded { durable } => {
                                        if !durable {
                                            needs_flush = true;
                                        }
                                    }
                                    EnsurePartialHoldingOutcome::Recorded => {
                                        needs_flush = true;
                                    }
                                    EnsurePartialHoldingOutcome::BudgetExhausted => {
                                        budget_exhausted = true;
                                        work.budget_exhausted = true;
                                        ownership_established = false;
                                    }
                                    EnsurePartialHoldingOutcome::ObjectMissing => {
                                        ownership_established = false;
                                        local_outcome = (false, false);
                                    }
                                    EnsurePartialHoldingOutcome::ObjectCorrupt => {
                                        ownership_established = false;
                                        local_outcome = (false, true);
                                    }
                                    EnsurePartialHoldingOutcome::RootStale => {
                                        self.cleanup_stale_volatile_writes(
                                            root_cid,
                                            track_gen,
                                            &pass_volatile_writes,
                                            &mut pass_partial_holdings_prev,
                                            cancel,
                                        )
                                        .await?;
                                        return Ok(None);
                                    }
                                }
                            }
                            if local_outcome.0 {
                                if ownership_established {
                                    self.control_state.record_tracked_root_holding(
                                        root_cid,
                                        track_gen,
                                        cid.clone(),
                                    );
                                    if self.control_state.is_unflushed(&cid)
                                        || !self.is_local_object_durable(&cid, cancel).await?
                                    {
                                        needs_flush = true;
                                    }
                                }
                                unknown_envelope_cids.push(cid.clone());
                                work.unknown_envelope_encounters =
                                    work.unknown_envelope_encounters.saturating_add(1);
                            }
                            local_outcome
                        }
                        Err(_) => {
                            // Writer-fault/malformed local envelope.
                            (true, false)
                        }
                    }
                }
                Err(LocalStoreError::UnavailableLocally) => (false, false),
                Err(LocalStoreError::CorruptLocalData(_)) => (false, true),
                Err(err) => return Err(ReplicationError::LocalStore(err)),
            };

            if local_present_and_valid {
                continue;
            }

            // 2. Object is missing locally (or locally corrupted and needs
            //    repair). Determine whether to pull & store, inspect links in
            //    memory, or skip an already-healthy subtree.
            //
            //    Keep storage distinct from traversal and keep optional
            //    volunteered budget exhaustion distinct from required
            //    under-replicated repairs: even for a volunteered root,
            //    inability to store an oversized optional copy must not block
            //    in-memory traversal or smaller required descendant repairs
            //    when positive headroom remains (nor in-place repair of a
            //    locally corrupted descendant at zero net capacity).
            let mut root_probe_opt = root_probe_opt;
            let (store_intent, preferred_holders) = if was_locally_corrupt {
                let holders = root_probe_opt
                    .take()
                    .map(|probe| probe.present_holders)
                    .unwrap_or_default();
                (FetchStoreIntent::RepairCorruptInPlace, holders)
            } else {
                let can_store_volunteered = if !volunteered || volunteered_budget_exhausted {
                    false
                } else {
                    let usage = self.read_storage_usage(cancel).await?;
                    if usage.available_bytes() == 0 {
                        budget_exhausted = true;
                        work.budget_exhausted = true;
                        volunteered_budget_exhausted = true;
                        required_budget_exhausted = true;
                        false
                    } else {
                        true
                    }
                };

                if can_store_volunteered {
                    let holders = root_probe_opt
                        .as_ref()
                        .map(|probe| probe.present_holders.clone())
                        .unwrap_or_default();
                    (FetchStoreIntent::StoreVolunteered, holders)
                } else {
                    let probe = match root_probe_opt.take() {
                        Some(p) => p,
                        None => {
                            let Some(p) = self
                                .probe_peers_for_object(
                                    root_cid,
                                    track_gen,
                                    root_cancel,
                                    &cid,
                                    ordered_peers,
                                    tainted_peers,
                                    cancel,
                                )
                                .await?
                            else {
                                self.cleanup_stale_volatile_writes(
                                    root_cid,
                                    track_gen,
                                    &pass_volatile_writes,
                                    &mut pass_partial_holdings_prev,
                                    cancel,
                                )
                                .await?;
                                return Ok(None);
                            };
                            p
                        }
                    };

                    if probe.complete_copy_count >= self.config.k_target {
                        // Entire subtree rooted at `cid` already has
                        // >= k_target complete durable copies on distinct
                        // peers (and if volunteered, optional volunteered
                        // storage is already exhausted for this pass).
                        continue;
                    }

                    if probe.present_count >= self.config.k_target {
                        // `cid` itself has >= k_target copies, but fewer than
                        // k_target peers hold a complete subtree under `cid`.
                        // Fetch `cid` into memory to inspect its visible links
                        // and discover any under-replicated or locally
                        // corrupted descendants without storing `cid`.
                        (FetchStoreIntent::InspectLinksOnly, probe.present_holders)
                    } else {
                        if required_budget_exhausted {
                            continue;
                        }
                        let usage = self.read_storage_usage(cancel).await?;
                        if usage.available_bytes() == 0 {
                            budget_exhausted = true;
                            work.budget_exhausted = true;
                            volunteered_budget_exhausted = true;
                            required_budget_exhausted = true;
                            continue;
                        }
                        (
                            FetchStoreIntent::StoreUnderReplicated,
                            probe.present_holders,
                        )
                    }
                }
            };

            if root_cancel.is_cancelled()
                || !self.control_state.is_tracked_at_gen(root_cid, track_gen)
            {
                self.cleanup_stale_volatile_writes(
                    root_cid,
                    track_gen,
                    &pass_volatile_writes,
                    &mut pass_partial_holdings_prev,
                    cancel,
                )
                .await?;
                return Ok(None);
            }

            let pulled = self
                .fetch_verified_object_for_replication(
                    root_cid,
                    track_gen,
                    root_cancel,
                    &cid,
                    &preferred_holders,
                    ordered_peers,
                    tainted_peers,
                    &mut corrupt_rejections,
                    work,
                    cancel,
                )
                .await?;

            match pulled {
                PulledObject::Stale => {
                    self.cleanup_stale_volatile_writes(
                        root_cid,
                        track_gen,
                        &pass_volatile_writes,
                        &mut pass_partial_holdings_prev,
                        cancel,
                    )
                    .await?;
                    return Ok(None);
                }
                PulledObject::Valid {
                    raw_bytes,
                    envelope,
                } => {
                    if root_cancel.is_cancelled()
                        || !self.control_state.is_tracked_at_gen(root_cid, track_gen)
                    {
                        self.cleanup_stale_volatile_writes(
                            root_cid,
                            track_gen,
                            &pass_volatile_writes,
                            &mut pass_partial_holdings_prev,
                            cancel,
                        )
                        .await?;
                        return Ok(None);
                    }
                    let mut stored_locally = false;
                    if store_intent != FetchStoreIntent::InspectLinksOnly {
                        let raw_len = raw_bytes.len() as u64;
                        match self
                            .store_pulled_object(
                                root_cid,
                                track_gen,
                                &cid,
                                raw_bytes,
                                store_intent == FetchStoreIntent::RepairCorruptInPlace,
                                parent_absent,
                                &mut pass_partial_holdings_prev,
                                cancel,
                            )
                            .await?
                        {
                            StorePullOutcome::Stored { newly_inserted } => {
                                stored_locally = true;
                                if newly_inserted {
                                    pass_volatile_writes.push(cid.clone());
                                }
                                objects_pulled = objects_pulled.saturating_add(1);
                                bytes_pulled = bytes_pulled.saturating_add(raw_len);
                                work.objects_pulled = work.objects_pulled.saturating_add(1);
                                work.bytes_pulled = work.bytes_pulled.saturating_add(raw_len);
                                needs_flush = true;
                            }
                            StorePullOutcome::AlreadyDurable {
                                metadata_needs_flush,
                            } => {
                                stored_locally = true;
                                if metadata_needs_flush {
                                    needs_flush = true;
                                }
                            }
                            StorePullOutcome::RootStale => {
                                self.cleanup_stale_volatile_writes(
                                    root_cid,
                                    track_gen,
                                    &pass_volatile_writes,
                                    &mut pass_partial_holdings_prev,
                                    cancel,
                                )
                                .await?;
                                return Ok(None);
                            }
                            StorePullOutcome::BudgetExhausted => {
                                budget_exhausted = true;
                                work.budget_exhausted = true;
                                match store_intent {
                                    FetchStoreIntent::StoreVolunteered => {
                                        volunteered_budget_exhausted = true;
                                        let traverse_on_exhausted = if !envelope.links().is_empty()
                                        {
                                            let probe = match root_probe_opt.take() {
                                                Some(p) => p,
                                                None => {
                                                    let Some(p) = self
                                                        .probe_peers_for_object(
                                                            root_cid,
                                                            track_gen,
                                                            root_cancel,
                                                            &cid,
                                                            ordered_peers,
                                                            tainted_peers,
                                                            cancel,
                                                        )
                                                        .await?
                                                    else {
                                                        self.cleanup_stale_volatile_writes(
                                                            root_cid,
                                                            track_gen,
                                                            &pass_volatile_writes,
                                                            &mut pass_partial_holdings_prev,
                                                            cancel,
                                                        )
                                                        .await?;
                                                        return Ok(None);
                                                    };
                                                    p
                                                }
                                            };
                                            if probe.present_count < self.config.k_target {
                                                required_budget_exhausted = true;
                                                false
                                            } else {
                                                probe.complete_copy_count < self.config.k_target
                                            }
                                        } else {
                                            false
                                        };
                                        if !traverse_on_exhausted {
                                            continue;
                                        }
                                    }
                                    FetchStoreIntent::StoreUnderReplicated => {
                                        volunteered_budget_exhausted = true;
                                        required_budget_exhausted = true;
                                        continue;
                                    }
                                    FetchStoreIntent::RepairCorruptInPlace => {
                                        continue;
                                    }
                                    FetchStoreIntent::InspectLinksOnly => unreachable!(),
                                }
                            }
                        }
                    }

                    for child in envelope.links() {
                        if visited.insert(child.clone()) {
                            queue.push_back((child.clone(), !stored_locally));
                        }
                    }
                }
                PulledObject::UnknownEnvelope => {
                    // ADR 0003: refuse to claim complete copy; do not assume
                    // empty links and do not penalize the serving peer.
                    unknown_envelope_cids.push(cid);
                    work.unknown_envelope_encounters =
                        work.unknown_envelope_encounters.saturating_add(1);
                }
                PulledObject::Unavailable => {}
            }
        }

        if !needs_flush
            && self
                .has_unflushed_partial_holdings_for_root(root_cid, cancel)
                .await?
        {
            needs_flush = true;
        }

        // Flush verified objects stored during this root pass so replicas
        // become crash-durable before peers count them (ADR 0003, ADR 0005).
        let flushed = if needs_flush {
            if self
                .flush_local_store_for_root(
                    root_cid,
                    track_gen,
                    &pass_volatile_writes,
                    &mut pass_partial_holdings_prev,
                    cancel,
                )
                .await?
            {
                work.flushes_completed = work.flushes_completed.saturating_add(1);
                true
            } else {
                return Ok(None);
            }
        } else {
            if !self.control_state.is_tracked_at_gen(root_cid, track_gen) {
                return Ok(None);
            }
            false
        };

        let final_local_status = self.eval_local_completeness(root_cid, cancel).await?;
        if let CompletenessStatus::UnknownChildren { at } = &final_local_status
            && !unknown_envelope_cids.contains(at)
        {
            unknown_envelope_cids.push(at.clone());
            work.unknown_envelope_encounters = work.unknown_envelope_encounters.saturating_add(1);
        }

        let self_complete = usize::from(final_local_status.is_complete_copy());
        let total_complete_copies = peer_complete_copies_for_root.saturating_add(self_complete);

        Ok(Some(RootReconciliationReport {
            root_cid: root_cid.clone(),
            local_status: final_local_status,
            peer_complete_copies: peer_complete_copies_for_root,
            total_complete_copies,
            objects_pulled,
            bytes_pulled,
            corrupt_rejections,
            flushed,
            budget_exhausted,
            unknown_envelope_cids,
            skipped_healthy: false,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    async fn probe_peers_for_object(
        &self,
        root_cid: &Cid,
        track_gen: u64,
        root_cancel: &CancellationToken,
        cid: &Cid,
        ordered_peers: &[PeerId],
        tainted_peers: &mut BTreeSet<PeerId>,
        cancel: &ReplicationCancel,
    ) -> Result<Option<ObjectProbeSummary>, ReplicationError> {
        let mut present_holders = Vec::new();
        let mut complete_copy_count = 0usize;

        for peer in ordered_peers {
            if cancel.is_cancelled() {
                return Err(ReplicationError::Cancelled);
            }
            if root_cancel.is_cancelled()
                || !self.control_state.is_tracked_at_gen(root_cid, track_gen)
            {
                return Ok(None);
            }
            if tainted_peers.contains(peer) {
                continue;
            }

            let call_token = cancel.call_token();
            let _guard = call_token.drop_guard();
            let opts = CallOptions::new(self.request_timeout, HAS_OBJECT_RESPONSE_BYTES)
                .with_idempotent(true)
                .with_cancel(call_token);

            let fut = self.peer_client.has_object_with_options(peer, cid, opts);
            let res = match select_biased(
                pin!(cancel.cancelled()),
                pin!(select_biased(
                    pin!(root_cancel.cancelled()),
                    pin!(timeout(&*self.clock, self.request_timeout, fut)),
                )),
            )
            .await
            {
                Either::First(()) => return Err(ReplicationError::Cancelled),
                Either::Second(Either::First(())) => return Ok(None),
                Either::Second(Either::Second(Ok(r))) => r,
                Either::Second(Either::Second(Err(_))) => {
                    Err(PeerClientError::Transport(TransportError::TimedOut))
                }
            };

            match res {
                Ok(resp) => {
                    if resp.is_present() {
                        present_holders.push(peer.clone());
                    }
                    if resp.is_complete_copy() {
                        complete_copy_count = complete_copy_count.saturating_add(1);
                    }
                }
                Err(PeerClientError::Transport(TransportError::Cancelled)) => {
                    return Err(ReplicationError::Cancelled);
                }
                Err(PeerClientError::Transport(TransportError::MalformedResponse)) => {
                    tainted_peers.insert(peer.clone());
                }
                Err(PeerClientError::UnverifiableCid(err)) => {
                    return Err(ReplicationError::Object(err));
                }
                Err(_) => {}
            }
        }

        let present_count = present_holders.len();
        Ok(Some(ObjectProbeSummary {
            present_holders,
            present_count,
            complete_copy_count,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    async fn fetch_verified_object_for_replication(
        &self,
        root_cid: &Cid,
        track_gen: u64,
        root_cancel: &CancellationToken,
        cid: &Cid,
        preferred_holders: &[PeerId],
        ordered_peers: &[PeerId],
        tainted_peers: &mut BTreeSet<PeerId>,
        corrupt_rejections: &mut u64,
        work: &mut PassWork,
        cancel: &ReplicationCancel,
    ) -> Result<PulledObject, ReplicationError> {
        // Try peers that reported holding `cid` first, then fall back to any
        // remaining untainted peers in deterministic order.
        let mut candidates = Vec::with_capacity(ordered_peers.len());
        let mut seen = BTreeSet::new();
        for peer in preferred_holders.iter().chain(ordered_peers.iter()) {
            if !tainted_peers.contains(peer) && seen.insert(peer.clone()) {
                candidates.push(peer.clone());
            }
        }

        for peer in candidates {
            for attempt in 0..=self.max_retries_per_peer {
                if cancel.is_cancelled() {
                    return Err(ReplicationError::Cancelled);
                }
                if root_cancel.is_cancelled()
                    || !self.control_state.is_tracked_at_gen(root_cid, track_gen)
                {
                    return Ok(PulledObject::Stale);
                }

                let call_token = cancel.call_token();
                let _guard = call_token.drop_guard();
                let opts = CallOptions::new(self.request_timeout, self.bounds.max_raw_object_bytes)
                    .with_idempotent(true)
                    .with_cancel(call_token);

                let fut = self.peer_client.get_object_with_options(&peer, cid, opts);
                let res = match select_biased(
                    pin!(cancel.cancelled()),
                    pin!(select_biased(
                        pin!(root_cancel.cancelled()),
                        pin!(timeout(&*self.clock, self.request_timeout, fut)),
                    )),
                )
                .await
                {
                    Either::First(()) => return Err(ReplicationError::Cancelled),
                    Either::Second(Either::First(())) => return Ok(PulledObject::Stale),
                    Either::Second(Either::Second(Ok(r))) => r,
                    Either::Second(Either::Second(Err(_))) => {
                        Err(PeerClientError::Transport(TransportError::TimedOut))
                    }
                };

                match res {
                    Ok(raw_bytes) => {
                        // PeerClient already verified CID and envelope; decode
                        // visible links cleanly while keeping payload opaque.
                        match decode_envelope(&raw_bytes, &self.bounds, self.policy) {
                            Ok(envelope) => {
                                return Ok(PulledObject::Valid {
                                    raw_bytes,
                                    envelope,
                                });
                            }
                            Err(ObjectError::UnknownEnvelopeVersion { .. }) => {
                                return Ok(PulledObject::UnknownEnvelope);
                            }
                            Err(_) => return Ok(PulledObject::Unavailable),
                        }
                    }
                    Err(PeerClientError::Transport(TransportError::Cancelled)) => {
                        return Err(ReplicationError::Cancelled);
                    }
                    Err(PeerClientError::IntegrityMismatch { .. }) => {
                        *corrupt_rejections = corrupt_rejections.saturating_add(1);
                        work.corrupt_rejections = work.corrupt_rejections.saturating_add(1);
                        tainted_peers.insert(peer.clone());
                        break;
                    }
                    Err(PeerClientError::Transport(TransportError::MalformedResponse)) => {
                        tainted_peers.insert(peer.clone());
                        break;
                    }
                    Err(PeerClientError::UnknownEnvelopeVersion { .. }) => {
                        // Intact CID-verified bytes with unfamiliar envelope
                        // version — never penalize serving peer or fail over.
                        return Ok(PulledObject::UnknownEnvelope);
                    }
                    Err(
                        PeerClientError::InvalidEnvelope(_)
                        | PeerClientError::UnverifiableCid(_)
                        | PeerClientError::IncompatibleResponseCap { .. },
                    ) => {
                        return Ok(PulledObject::Unavailable);
                    }
                    Err(PeerClientError::Transport(
                        TransportError::TimedOut | TransportError::Overloaded,
                    )) => {
                        if root_cancel.is_cancelled()
                            || !self.control_state.is_tracked_at_gen(root_cid, track_gen)
                        {
                            return Ok(PulledObject::Stale);
                        }
                        if attempt < self.max_retries_per_peer {
                            let delay = self.next_retry_backoff(attempt);
                            if !delay.is_zero() {
                                match select_biased(
                                    pin!(cancel.cancelled()),
                                    pin!(select_biased(
                                        pin!(root_cancel.cancelled()),
                                        pin!(self.clock.sleep(delay)),
                                    )),
                                )
                                .await
                                {
                                    Either::First(()) => return Err(ReplicationError::Cancelled),
                                    Either::Second(Either::First(())) => {
                                        return Ok(PulledObject::Stale);
                                    }
                                    Either::Second(Either::Second(())) => {}
                                }
                            }
                        } else {
                            break;
                        }
                    }
                    Err(PeerClientError::Transport(
                        TransportError::NotFound
                        | TransportError::Unreachable
                        | TransportError::Rejected,
                    )) => {
                        break;
                    }
                }
            }
        }

        Ok(PulledObject::Unavailable)
    }

    #[allow(clippy::too_many_arguments)]
    async fn store_pulled_object(
        &self,
        root_cid: &Cid,
        track_gen: u64,
        cid: &Cid,
        raw_bytes: Bytes,
        was_locally_corrupt: bool,
        parent_absent: bool,
        pass_partial_holdings_prev: &mut Option<Option<Arc<[u8]>>>,
        cancel: &ReplicationCancel,
    ) -> Result<StorePullOutcome, ReplicationError> {
        if cancel.is_cancelled() {
            return Err(ReplicationError::Cancelled);
        }

        let _write_permit = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.storage_write_gate.acquire()),
        )
        .await
        {
            Either::First(()) => return Err(ReplicationError::Cancelled),
            Either::Second(Err(_)) => return Err(ReplicationError::ShutDown),
            Either::Second(Ok(permit)) => permit,
        };

        if cancel.is_cancelled() {
            return Err(ReplicationError::Cancelled);
        }
        if !self.control_state.is_tracked_at_gen(root_cid, track_gen) {
            return Ok(StorePullOutcome::RootStale);
        }

        let existed_before = if was_locally_corrupt {
            true
        } else {
            match select_biased(
                pin!(cancel.cancelled()),
                pin!(self.store.is_object_durable(cid)),
            )
            .await
            {
                Either::First(()) => return Err(ReplicationError::Cancelled),
                Either::Second(Ok(true)) => {
                    let metadata_needs_flush = if parent_absent {
                        match self
                            .ensure_partial_holding_locked(root_cid, cid, cancel)
                            .await?
                        {
                            EnsurePartialHoldingLocked::AlreadyRecorded { durable } => !durable,
                            EnsurePartialHoldingLocked::Recorded { prev_raw } => {
                                if pass_partial_holdings_prev.is_none() {
                                    *pass_partial_holdings_prev = Some(prev_raw);
                                }
                                true
                            }
                            EnsurePartialHoldingLocked::BudgetExhausted => {
                                return Ok(StorePullOutcome::BudgetExhausted);
                            }
                        }
                    } else {
                        false
                    };
                    self.control_state.record_tracked_root_holding(
                        root_cid,
                        track_gen,
                        cid.clone(),
                    );
                    return Ok(StorePullOutcome::AlreadyDurable {
                        metadata_needs_flush,
                    });
                }
                Either::Second(
                    Ok(false)
                    | Err(LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_)),
                ) => {}
                Either::Second(Err(err)) => return Err(ReplicationError::LocalStore(err)),
            }

            match select_biased(
                pin!(cancel.cancelled()),
                pin!(self.store.contains_object(cid)),
            )
            .await
            {
                Either::First(()) => return Err(ReplicationError::Cancelled),
                Either::Second(Ok(present)) => present,
                Either::Second(Err(LocalStoreError::CorruptLocalData(_))) => true,
                Either::Second(Err(err)) => return Err(ReplicationError::LocalStore(err)),
            }
        };

        // Establish durable ownership metadata BEFORE mutating object storage
        // when storing behind an absent ancestor so budget exhaustion or
        // corrupt metadata fails closed without leaving an unprotected object
        // (including when replacing an existing volatile or corrupt entry).
        let metadata_written_prev = if parent_absent {
            match self
                .ensure_partial_holding_locked(root_cid, cid, cancel)
                .await?
            {
                EnsurePartialHoldingLocked::AlreadyRecorded { .. } => None,
                EnsurePartialHoldingLocked::Recorded { prev_raw } => Some(prev_raw),
                EnsurePartialHoldingLocked::BudgetExhausted => {
                    return Ok(StorePullOutcome::BudgetExhausted);
                }
            }
        } else {
            None
        };

        // Mark unflushed BEFORE put_object for protocol-state diagnostics.
        self.control_state.mark_unflushed(cid.clone());
        let raw_arc: Arc<[u8]> = Arc::from(raw_bytes.as_ref());
        let put_result = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.store.put_object(cid, raw_arc)),
        )
        .await
        {
            Either::First(()) => {
                self.control_state.unmark_unflushed(cid);
                if let Some(prev_raw) = metadata_written_prev {
                    let _ = self
                        .restore_partial_holdings_metadata_locked(root_cid, prev_raw)
                        .await;
                }
                return Err(ReplicationError::Cancelled);
            }
            Either::Second(res) => res,
        };

        match put_result {
            Ok(()) => {
                if let Some(prev_raw) = metadata_written_prev
                    && pass_partial_holdings_prev.is_none()
                {
                    *pass_partial_holdings_prev = Some(prev_raw);
                }
                let newly_inserted = !existed_before;
                self.control_state
                    .record_tracked_root_holding(root_cid, track_gen, cid.clone());
                if newly_inserted {
                    self.control_state.record_in_flight_pass_write(
                        root_cid,
                        track_gen,
                        cid.clone(),
                    );
                }
                Ok(StorePullOutcome::Stored { newly_inserted })
            }
            Err(LocalStoreError::CapacityExceeded { .. }) => {
                self.control_state.unmark_unflushed(cid);
                if let Some(prev_raw) = metadata_written_prev {
                    self.restore_partial_holdings_metadata_locked(root_cid, prev_raw)
                        .await?;
                }
                Ok(StorePullOutcome::BudgetExhausted)
            }
            Err(err) => {
                self.control_state.unmark_unflushed(cid);
                if let Some(prev_raw) = metadata_written_prev {
                    let _ = self
                        .restore_partial_holdings_metadata_locked(root_cid, prev_raw)
                        .await;
                }
                Err(ReplicationError::LocalStore(err))
            }
        }
    }

    async fn ensure_partial_holding_locked(
        &self,
        root_cid: &Cid,
        cid: &Cid,
        cancel: &ReplicationCancel,
    ) -> Result<EnsurePartialHoldingLocked, ReplicationError> {
        let root_key = root_cid.as_canonical_bytes();
        let prev_raw = match select_biased(
            pin!(cancel.cancelled()),
            pin!(
                self.store
                    .get_metadata(&PARTIAL_HOLDINGS_NAMESPACE, root_key)
            ),
        )
        .await
        {
            Either::First(()) => return Err(ReplicationError::Cancelled),
            Either::Second(Ok(raw)) => raw,
            Either::Second(Err(err)) => return Err(ReplicationError::LocalStore(err)),
        };
        let mut persisted = match &prev_raw {
            Some(bytes) => decode_partial_holdings(bytes).map_err(ReplicationError::LocalStore)?,
            None => BTreeSet::new(),
        };
        if !persisted.insert(cid.clone()) {
            let durable = match select_biased(
                pin!(cancel.cancelled()),
                pin!(
                    self.store
                        .is_metadata_durable(&PARTIAL_HOLDINGS_NAMESPACE, root_key)
                ),
            )
            .await
            {
                Either::First(()) => return Err(ReplicationError::Cancelled),
                Either::Second(Ok(durable)) => durable,
                Either::Second(Err(err)) => return Err(ReplicationError::LocalStore(err)),
            };
            return Ok(EnsurePartialHoldingLocked::AlreadyRecorded { durable });
        }
        let encoded: Arc<[u8]> = Arc::from(encode_partial_holdings(&persisted));
        match select_biased(
            pin!(cancel.cancelled()),
            pin!(
                self.store
                    .put_metadata(&PARTIAL_HOLDINGS_NAMESPACE, root_key, encoded)
            ),
        )
        .await
        {
            Either::First(()) => Err(ReplicationError::Cancelled),
            Either::Second(Ok(())) => Ok(EnsurePartialHoldingLocked::Recorded { prev_raw }),
            Either::Second(Err(LocalStoreError::CapacityExceeded { .. })) => {
                Ok(EnsurePartialHoldingLocked::BudgetExhausted)
            }
            Either::Second(Err(err)) => Err(ReplicationError::LocalStore(err)),
        }
    }

    async fn restore_partial_holdings_metadata_locked(
        &self,
        root_cid: &Cid,
        prev_meta: Option<Arc<[u8]>>,
    ) -> Result<(), ReplicationError> {
        let root_key = root_cid.as_canonical_bytes();
        match prev_meta {
            Some(prev_bytes) => self
                .store
                .put_metadata(&PARTIAL_HOLDINGS_NAMESPACE, root_key, prev_bytes)
                .await
                .map_err(ReplicationError::LocalStore),
            None => match self
                .store
                .delete_metadata(&PARTIAL_HOLDINGS_NAMESPACE, root_key)
                .await
            {
                Ok(()) | Err(LocalStoreError::UnavailableLocally) => Ok(()),
                Err(err) => Err(ReplicationError::LocalStore(err)),
            },
        }
    }

    async fn ensure_detached_partial_holding_for_root(
        &self,
        root_cid: &Cid,
        track_gen: u64,
        cid: &Cid,
        pass_partial_holdings_prev: &mut Option<Option<Arc<[u8]>>>,
        cancel: &ReplicationCancel,
    ) -> Result<EnsurePartialHoldingOutcome, ReplicationError> {
        if cancel.is_cancelled() {
            return Err(ReplicationError::Cancelled);
        }

        let _write_permit = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.storage_write_gate.acquire()),
        )
        .await
        {
            Either::First(()) => return Err(ReplicationError::Cancelled),
            Either::Second(Err(_)) => return Err(ReplicationError::ShutDown),
            Either::Second(Ok(permit)) => permit,
        };

        if cancel.is_cancelled() {
            return Err(ReplicationError::Cancelled);
        }
        if !self.control_state.is_tracked_at_gen(root_cid, track_gen) {
            return Ok(EnsurePartialHoldingOutcome::RootStale);
        }

        match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.store.contains_object(cid)),
        )
        .await
        {
            Either::First(()) => return Err(ReplicationError::Cancelled),
            Either::Second(Ok(true)) => {}
            Either::Second(Ok(false)) => return Ok(EnsurePartialHoldingOutcome::ObjectMissing),
            Either::Second(Err(LocalStoreError::CorruptLocalData(_))) => {
                return Ok(EnsurePartialHoldingOutcome::ObjectCorrupt);
            }
            Either::Second(Err(err)) => return Err(ReplicationError::LocalStore(err)),
        }

        match self
            .ensure_partial_holding_locked(root_cid, cid, cancel)
            .await?
        {
            EnsurePartialHoldingLocked::AlreadyRecorded { durable } => {
                Ok(EnsurePartialHoldingOutcome::AlreadyRecorded { durable })
            }
            EnsurePartialHoldingLocked::Recorded { prev_raw } => {
                if pass_partial_holdings_prev.is_none() {
                    *pass_partial_holdings_prev = Some(prev_raw);
                }
                Ok(EnsurePartialHoldingOutcome::Recorded)
            }
            EnsurePartialHoldingLocked::BudgetExhausted => {
                Ok(EnsurePartialHoldingOutcome::BudgetExhausted)
            }
        }
    }

    async fn has_unflushed_partial_holdings_for_root(
        &self,
        root_cid: &Cid,
        cancel: &ReplicationCancel,
    ) -> Result<bool, ReplicationError> {
        let root_key = root_cid.as_canonical_bytes();
        let live_entry = match select_biased(
            pin!(cancel.cancelled()),
            pin!(
                self.store
                    .get_metadata(&PARTIAL_HOLDINGS_NAMESPACE, root_key)
            ),
        )
        .await
        {
            Either::First(()) => return Err(ReplicationError::Cancelled),
            Either::Second(Ok(val)) => val,
            Either::Second(Err(err)) => return Err(ReplicationError::LocalStore(err)),
        };
        if live_entry.is_none() {
            return Ok(false);
        }
        match select_biased(
            pin!(cancel.cancelled()),
            pin!(
                self.store
                    .is_metadata_durable(&PARTIAL_HOLDINGS_NAMESPACE, root_key)
            ),
        )
        .await
        {
            Either::First(()) => Err(ReplicationError::Cancelled),
            Either::Second(Ok(durable)) => Ok(!durable),
            Either::Second(Err(err)) => Err(ReplicationError::LocalStore(err)),
        }
    }

    async fn are_all_cids_locally_reachable_from_root(
        &self,
        root_cid: &Cid,
        targets: &BTreeSet<Cid>,
        cancel: &ReplicationCancel,
    ) -> Result<bool, ReplicationError> {
        if targets.is_empty() {
            return Ok(true);
        }
        let mut remaining: BTreeSet<Cid> = targets.clone();
        let mut visited: BTreeSet<Cid> = BTreeSet::new();
        let mut queue: VecDeque<Cid> = VecDeque::new();
        visited.insert(root_cid.clone());
        queue.push_back(root_cid.clone());

        while let Some(cid) = queue.pop_front() {
            if cancel.is_cancelled() {
                return Err(ReplicationError::Cancelled);
            }
            if validate_cid_verifiable(&cid, self.policy).is_err() {
                continue;
            }
            let raw_bytes =
                match select_biased(pin!(cancel.cancelled()), pin!(self.store.get_object(&cid)))
                    .await
                {
                    Either::First(()) => return Err(ReplicationError::Cancelled),
                    Either::Second(Ok(bytes)) => bytes,
                    Either::Second(Err(
                        LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_),
                    )) => continue,
                    Either::Second(Err(err)) => return Err(ReplicationError::LocalStore(err)),
                };

            match verify_and_decode_envelope(&cid, &raw_bytes, &self.bounds, self.policy) {
                Ok(envelope) => {
                    remaining.remove(&cid);
                    if remaining.is_empty() {
                        return Ok(true);
                    }
                    for link in envelope.links() {
                        if visited.insert(link.clone()) {
                            queue.push_back(link.clone());
                        }
                    }
                }
                Err(ObjectError::UnknownEnvelopeVersion { .. }) => {
                    // Raw bytes already passed CID verification, so offline GC
                    // walking from `root_cid` reaches `cid` and fails closed on
                    // its unfamiliar envelope version; do not traverse past it.
                    remaining.remove(&cid);
                    if remaining.is_empty() {
                        return Ok(true);
                    }
                }
                Err(_) => {}
            }
        }

        Ok(remaining.is_empty())
    }

    async fn flush_local_store_for_root(
        &self,
        root_cid: &Cid,
        track_gen: u64,
        pass_volatile_writes: &[Cid],
        pass_partial_holdings_prev: &mut Option<Option<Arc<[u8]>>>,
        cancel: &ReplicationCancel,
    ) -> Result<bool, ReplicationError> {
        if cancel.is_cancelled() {
            return Err(ReplicationError::Cancelled);
        }

        let _write_permit = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.storage_write_gate.acquire()),
        )
        .await
        {
            Either::First(()) => return Err(ReplicationError::Cancelled),
            Either::Second(Err(_)) => return Err(ReplicationError::ShutDown),
            Either::Second(Ok(permit)) => permit,
        };

        if cancel.is_cancelled() {
            return Err(ReplicationError::Cancelled);
        }

        if !self.control_state.is_tracked_at_gen(root_cid, track_gen) {
            self.cleanup_stale_volatile_writes_locked(
                root_cid,
                track_gen,
                pass_volatile_writes,
                pass_partial_holdings_prev,
                cancel,
            )
            .await?;
            return Ok(false);
        }

        // Only remove persisted partial-holdings metadata once every recorded
        // detached subtree root is proven reachable from `root_cid` through
        // locally stored, CID-verified links under `storage_write_gate`.
        let root_key = root_cid.as_canonical_bytes();
        let existing_partial_holdings = match select_biased(
            pin!(cancel.cancelled()),
            pin!(
                self.store
                    .get_metadata(&PARTIAL_HOLDINGS_NAMESPACE, root_key)
            ),
        )
        .await
        {
            Either::First(()) => return Err(ReplicationError::Cancelled),
            Either::Second(Ok(val)) => val,
            Either::Second(Err(err)) => return Err(ReplicationError::LocalStore(err)),
        };
        let mut cleared_partial_holdings: Option<Arc<[u8]>> = None;
        if let Some(raw_bytes) = existing_partial_holdings {
            let persisted =
                decode_partial_holdings(&raw_bytes).map_err(ReplicationError::LocalStore)?;
            if self
                .are_all_cids_locally_reachable_from_root(root_cid, &persisted, cancel)
                .await?
            {
                match select_biased(
                    pin!(cancel.cancelled()),
                    pin!(
                        self.store
                            .delete_metadata(&PARTIAL_HOLDINGS_NAMESPACE, root_key)
                    ),
                )
                .await
                {
                    Either::First(()) => return Err(ReplicationError::Cancelled),
                    Either::Second(Ok(())) => {
                        cleared_partial_holdings = Some(raw_bytes);
                    }
                    Either::Second(Err(LocalStoreError::UnavailableLocally)) => {}
                    Either::Second(Err(err)) => return Err(ReplicationError::LocalStore(err)),
                }
            }
        }

        match select_biased(pin!(cancel.cancelled()), pin!(self.store.flush())).await {
            Either::First(()) => {
                if let Some(prev_bytes) = cleared_partial_holdings {
                    let _ = self
                        .restore_partial_holdings_metadata_locked(root_cid, Some(prev_bytes))
                        .await;
                }
                Err(ReplicationError::Cancelled)
            }
            Either::Second(Ok(())) => {
                self.control_state.clear_unflushed();
                self.control_state
                    .clear_in_flight_pass_writes(root_cid, track_gen);
                *pass_partial_holdings_prev = None;
                Ok(true)
            }
            Either::Second(Err(err)) => {
                if let Some(prev_bytes) = cleared_partial_holdings {
                    let _ = self
                        .restore_partial_holdings_metadata_locked(root_cid, Some(prev_bytes))
                        .await;
                }
                Err(ReplicationError::LocalStore(err))
            }
        }
    }

    async fn cleanup_stale_volatile_writes(
        &self,
        root_cid: &Cid,
        track_gen: u64,
        cids: &[Cid],
        pass_partial_holdings_prev: &mut Option<Option<Arc<[u8]>>>,
        cancel: &ReplicationCancel,
    ) -> Result<(), ReplicationError> {
        if cids.is_empty() && pass_partial_holdings_prev.is_none() {
            return Ok(());
        }
        if cancel.is_cancelled() {
            return Err(ReplicationError::Cancelled);
        }
        let _write_permit = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.storage_write_gate.acquire()),
        )
        .await
        {
            Either::First(()) => return Err(ReplicationError::Cancelled),
            Either::Second(Err(_)) => return Err(ReplicationError::ShutDown),
            Either::Second(Ok(permit)) => permit,
        };
        self.cleanup_stale_volatile_writes_locked(
            root_cid,
            track_gen,
            cids,
            pass_partial_holdings_prev,
            cancel,
        )
        .await
    }

    async fn cleanup_stale_volatile_writes_locked(
        &self,
        root_cid: &Cid,
        track_gen: u64,
        cids: &[Cid],
        pass_partial_holdings_prev: &mut Option<Option<Arc<[u8]>>>,
        cancel: &ReplicationCancel,
    ) -> Result<(), ReplicationError> {
        if self
            .control_state
            .take_stale_write_disposition(root_cid, track_gen)
            == Some(StaleWriteDisposition::HandledByRetire)
        {
            *pass_partial_holdings_prev = None;
            return Ok(());
        }

        if let Some(prev_meta) = pass_partial_holdings_prev.take() {
            let root_key = root_cid.as_canonical_bytes();
            match prev_meta {
                Some(prev_bytes) => {
                    match select_biased(
                        pin!(cancel.cancelled()),
                        pin!(self.store.put_metadata(
                            &PARTIAL_HOLDINGS_NAMESPACE,
                            root_key,
                            prev_bytes,
                        )),
                    )
                    .await
                    {
                        Either::First(()) => return Err(ReplicationError::Cancelled),
                        Either::Second(Ok(())) => {}
                        Either::Second(Err(err)) => {
                            return Err(ReplicationError::LocalStore(err));
                        }
                    }
                }
                None => {
                    match select_biased(
                        pin!(cancel.cancelled()),
                        pin!(
                            self.store
                                .delete_metadata(&PARTIAL_HOLDINGS_NAMESPACE, root_key)
                        ),
                    )
                    .await
                    {
                        Either::First(()) => return Err(ReplicationError::Cancelled),
                        Either::Second(Ok(()) | Err(LocalStoreError::UnavailableLocally)) => {}
                        Either::Second(Err(err)) => {
                            return Err(ReplicationError::LocalStore(err));
                        }
                    }
                }
            }
        }

        // Lazy reachability set from all surviving pinned roots so volatile
        // objects indirectly reachable from a pinned root are never deleted
        // when a pass is invalidated outside Host::retire_roots (e.g. via
        // plain untrack_root).
        let mut pinned_reachable_cache: Option<Option<BTreeSet<Cid>>> = None;

        for cid in cids.iter().rev() {
            if cancel.is_cancelled() {
                return Err(ReplicationError::Cancelled);
            }
            // Fail closed on indeterminate durability: never treat a storage
            // error as proof that an object is volatile/disposable.
            let is_durable = match select_biased(
                pin!(cancel.cancelled()),
                pin!(self.store.is_object_durable(cid)),
            )
            .await
            {
                Either::First(()) => return Err(ReplicationError::Cancelled),
                Either::Second(Ok(durable)) => durable,
                Either::Second(Err(LocalStoreError::UnavailableLocally)) => false,
                Either::Second(Err(err)) => return Err(ReplicationError::LocalStore(err)),
            };
            if is_durable {
                self.control_state.unmark_unflushed(cid);
                continue;
            }
            let is_pinned = match select_biased(
                pin!(cancel.cancelled()),
                pin!(self.store.is_pinned(cid)),
            )
            .await
            {
                Either::First(()) => return Err(ReplicationError::Cancelled),
                Either::Second(Ok(pinned)) => pinned,
                Either::Second(Err(err)) => return Err(ReplicationError::LocalStore(err)),
            };
            if is_pinned {
                continue;
            }

            let pinned_reachable = match &pinned_reachable_cache {
                Some(cached) => cached,
                None => {
                    let computed = self.collect_pinned_reachable_cids(cancel).await?;
                    pinned_reachable_cache.insert(computed)
                }
            };
            match pinned_reachable {
                None => {
                    // Surviving pinned-root reachability could not be proven
                    // complete; fail closed and preserve volatile writes.
                    continue;
                }
                Some(reachable) if reachable.contains(cid) => {
                    continue;
                }
                Some(_) => {}
            }

            match select_biased(
                pin!(cancel.cancelled()),
                pin!(self.store.delete_object(cid)),
            )
            .await
            {
                Either::First(()) => return Err(ReplicationError::Cancelled),
                Either::Second(Ok(()) | Err(LocalStoreError::UnavailableLocally)) => {
                    self.control_state.unmark_unflushed(cid);
                }
                Either::Second(Err(err)) => return Err(ReplicationError::LocalStore(err)),
            }
        }
        Ok(())
    }

    async fn collect_pinned_reachable_cids(
        &self,
        cancel: &ReplicationCancel,
    ) -> Result<Option<BTreeSet<Cid>>, ReplicationError> {
        let pins =
            match select_biased(pin!(cancel.cancelled()), pin!(self.store.pinned_cids())).await {
                Either::First(()) => return Err(ReplicationError::Cancelled),
                Either::Second(Ok(pins)) => pins,
                Either::Second(Err(err)) => return Err(ReplicationError::LocalStore(err)),
            };

        let mut reachable = BTreeSet::new();
        let mut queue = VecDeque::new();
        for pin_cid in pins {
            if reachable.insert(pin_cid.clone()) {
                queue.push_back(pin_cid);
            }
        }

        while let Some(cid) = queue.pop_front() {
            if cancel.is_cancelled() {
                return Err(ReplicationError::Cancelled);
            }
            if validate_cid_verifiable(&cid, self.policy).is_err() {
                return Ok(None);
            }
            let raw_bytes =
                match select_biased(pin!(cancel.cancelled()), pin!(self.store.get_object(&cid)))
                    .await
                {
                    Either::First(()) => return Err(ReplicationError::Cancelled),
                    Either::Second(Ok(bytes)) => bytes,
                    Either::Second(Err(LocalStoreError::UnavailableLocally)) => return Ok(None),
                    Either::Second(Err(err)) => return Err(ReplicationError::LocalStore(err)),
                };
            match verify_and_decode_envelope(&cid, &raw_bytes, &self.bounds, self.policy) {
                Ok(envelope) => {
                    for child in envelope.links() {
                        if reachable.insert(child.clone()) {
                            queue.push_back(child.clone());
                        }
                    }
                }
                Err(ObjectError::UnknownEnvelopeVersion { .. }) => return Ok(None),
                Err(ObjectError::CidMismatch { expected, actual }) => {
                    return Err(ReplicationError::LocalStore(
                        LocalStoreError::CorruptLocalData(format!(
                            "local object CID mismatch: expected {expected}, actual {actual}"
                        )),
                    ));
                }
                Err(_) => return Ok(None),
            }
        }

        Ok(Some(reachable))
    }

    async fn eval_local_completeness(
        &self,
        root_cid: &Cid,
        cancel: &ReplicationCancel,
    ) -> Result<CompletenessStatus, ReplicationError> {
        let token = cancel.call_token();
        let _guard = token.drop_guard();
        let fut = evaluate_durable_completeness(
            &*self.store,
            root_cid,
            &self.bounds,
            self.policy,
            Some(&token),
        );
        match select_biased(pin!(cancel.cancelled()), pin!(fut)).await {
            Either::First(()) | Either::Second(Err(CompletenessCheckError::Cancelled)) => {
                Err(ReplicationError::Cancelled)
            }
            Either::Second(Ok(status)) => Ok(status),
            Either::Second(Err(CompletenessCheckError::LocalStore(err))) => {
                Err(ReplicationError::LocalStore(err))
            }
        }
    }

    async fn is_local_object_durable(
        &self,
        cid: &Cid,
        cancel: &ReplicationCancel,
    ) -> Result<bool, ReplicationError> {
        match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.store.is_object_durable(cid)),
        )
        .await
        {
            Either::First(()) => Err(ReplicationError::Cancelled),
            Either::Second(Ok(durable)) => Ok(durable),
            Either::Second(Err(err)) => Err(ReplicationError::LocalStore(err)),
        }
    }

    async fn read_local_object(
        &self,
        cid: &Cid,
        cancel: &ReplicationCancel,
    ) -> Result<Result<Arc<[u8]>, LocalStoreError>, ReplicationError> {
        match select_biased(pin!(cancel.cancelled()), pin!(self.store.get_object(cid))).await {
            Either::First(()) => Err(ReplicationError::Cancelled),
            Either::Second(res) => Ok(res),
        }
    }

    async fn read_storage_usage(
        &self,
        cancel: &ReplicationCancel,
    ) -> Result<collective_storage::StorageUsage, ReplicationError> {
        match select_biased(pin!(cancel.cancelled()), pin!(self.store.storage_usage())).await {
            Either::First(()) => Err(ReplicationError::Cancelled),
            Either::Second(Ok(usage)) => Ok(usage),
            Either::Second(Err(err)) => Err(ReplicationError::LocalStore(err)),
        }
    }

    fn order_known_peers(&self, tainted_peers: &BTreeSet<PeerId>) -> Vec<PeerId> {
        let known = self
            .known_peers
            .lock()
            .expect("host known_peers lock poisoned")
            .clone();
        let mut candidates: Vec<PeerId> = known
            .into_iter()
            .filter(|peer| !tainted_peers.contains(peer))
            .collect();

        match self.peer_order {
            PeerOrder::SeededShuffle => {
                candidates.sort();
                let mut rng = self.rng.lock().expect("replication rng lock poisoned");
                rng.shuffle(&mut candidates);
            }
            PeerOrder::Configured => {}
        }
        candidates
    }

    fn draw_jitter(&self, max_jitter: DurationNs) -> DurationNs {
        if max_jitter.is_zero() {
            return DurationNs::ZERO;
        }
        let mut rng = self.rng.lock().expect("replication rng lock poisoned");
        rng.gen_duration_ns(DurationNs::ZERO, max_jitter)
    }

    fn next_retry_backoff(&self, attempt: u32) -> DurationNs {
        let shift = attempt.min(31);
        let exp = self.retry_backoff_base.saturating_mul(1u64 << shift);
        let upper = exp.min(self.retry_backoff_max);
        if upper.is_zero() {
            return DurationNs::ZERO;
        }
        let lower = DurationNs::from_nanos(upper.as_nanos() / 2);
        let mut rng = self.rng.lock().expect("replication rng lock poisoned");
        rng.gen_duration_ns(lower, upper)
    }
}
