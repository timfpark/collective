//! Stage 2 continuous durable-storage sampling, `U_corpus` accounting,
//! control-vs.-payload wire telemetry, edit-propagation tracking, and
//! post-departure replica timelines (ADR 0008).
//!
//! All timestamps, byte counts, and time-weighted integrals use exact integer
//! arithmetic (`u64` / `u128`) and observe `LocalStore::flush()` via a thin
//! zero-timer wrapper ([`SamplingLocalStore`]) with zero `TraceLog`
//! perturbation.
//!
//! Submodules:
//! - `observer`: live zero-timer observer (`Stage2Observer`,
//!   `WeakStage2Observer`, `Stage2ObserverState`), active edition tracking
//!   (`LogicalLeafEntry`, `ActiveEdition`), and `SamplingLocalStore`.
//! - `survival`: flushed-durable object verification, per-occurrence
//!   Merkle-path survival evaluation, post-departure replica recovery replay,
//!   and retirement orphan reconciliation.
//! - `placement`: bounded exact post-departure redundancy placement solver and
//!   mandatory durable-pin capacity accounting.
//! - `observer::replicas`: separate whole-DAG observation and exposure report.
//! - `observer::storage`: opt-in attribution of durable byte-time on the same control.
//! - `observer::fairness`: opt-in per-host capacity and upload timelines.

mod observer;
mod placement;
mod survival;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};

use collective_host::{
    HostProtocolStateDiagnostics, ReplicationStats, RetireMode, is_control_operation,
    is_payload_operation,
};
use collective_object::Cid;
use collective_sim::OperationWireTelemetry;
use collective_transport::OperationId;

pub(crate) use self::observer::{
    ActiveEdition, LogicalLeafEntry, SamplingLocalStore, Stage2Observer, WeakStage2Observer,
    fairness, pinned_evictions, replicas, storage,
};
#[allow(unused_imports)]
pub(crate) use self::placement::{DepartureWaveError, PlacementSearchError};
#[cfg(test)]
pub(crate) use self::survival::compute_verifiable_surviving_bytes;
#[allow(unused_imports)]
pub(crate) use self::survival::evaluate_occurrence_survival;
pub use self::survival::fold_outstanding_orphaned_objects;
pub(crate) use self::survival::verified_durable_object;

/// Classify `op` as object-payload (`false`) vs. control-plane (`true`) per
/// ADR 0008, Issue #60, and Issue #96 (`OP_GET_OBJECT` and
/// `OP_GET_SHARD_OBJECTS` via `collective_host::is_payload_operation` are
/// payload transfers; control-plane operations via
/// `collective_host::is_control_operation` and any other non-payload RPCs are
/// control-plane).
#[must_use]
pub fn is_control_plane_op(op: &OperationId) -> bool {
    is_control_operation(op) || !is_payload_operation(op)
}

/// Exact integer wire-byte split between control-plane and object-payload
/// operations (ADR 0008).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WireByteSplit {
    pub control_tx_bytes: u64,
    pub control_rx_bytes: u64,
    pub payload_tx_bytes: u64,
    pub payload_rx_bytes: u64,
}

impl WireByteSplit {
    /// Classify a per-operation telemetry map into control-plane vs.
    /// object-payload byte totals.
    #[must_use]
    pub fn from_per_operation(per_op: &BTreeMap<OperationId, OperationWireTelemetry>) -> Self {
        let mut split = Self::default();
        for (op, bytes) in per_op {
            if is_control_plane_op(op) {
                split.control_tx_bytes = split.control_tx_bytes.saturating_add(bytes.tx_bytes);
                split.control_rx_bytes = split.control_rx_bytes.saturating_add(bytes.rx_bytes);
            } else {
                split.payload_tx_bytes = split.payload_tx_bytes.saturating_add(bytes.tx_bytes);
                split.payload_rx_bytes = split.payload_rx_bytes.saturating_add(bytes.rx_bytes);
            }
        }
        split
    }

    #[must_use]
    pub const fn saturating_add(self, other: Self) -> Self {
        Self {
            control_tx_bytes: self.control_tx_bytes.saturating_add(other.control_tx_bytes),
            control_rx_bytes: self.control_rx_bytes.saturating_add(other.control_rx_bytes),
            payload_tx_bytes: self.payload_tx_bytes.saturating_add(other.payload_tx_bytes),
            payload_rx_bytes: self.payload_rx_bytes.saturating_add(other.payload_rx_bytes),
        }
    }

    #[must_use]
    pub const fn saturating_sub(self, earlier: Self) -> Self {
        Self {
            control_tx_bytes: self
                .control_tx_bytes
                .saturating_sub(earlier.control_tx_bytes),
            control_rx_bytes: self
                .control_rx_bytes
                .saturating_sub(earlier.control_rx_bytes),
            payload_tx_bytes: self
                .payload_tx_bytes
                .saturating_sub(earlier.payload_tx_bytes),
            payload_rx_bytes: self
                .payload_rx_bytes
                .saturating_sub(earlier.payload_rx_bytes),
        }
    }

    #[must_use]
    pub const fn total_tx_bytes(self) -> u64 {
        self.control_tx_bytes.saturating_add(self.payload_tx_bytes)
    }

    #[must_use]
    pub const fn total_rx_bytes(self) -> u64 {
        self.control_rx_bytes.saturating_add(self.payload_rx_bytes)
    }

    #[must_use]
    pub const fn control_total_bytes(self) -> u64 {
        self.control_tx_bytes.saturating_add(self.control_rx_bytes)
    }

    #[must_use]
    pub const fn payload_total_bytes(self) -> u64 {
        self.payload_tx_bytes.saturating_add(self.payload_rx_bytes)
    }

    #[must_use]
    pub const fn total_wire_bytes(self) -> u64 {
        self.total_tx_bytes().saturating_add(self.total_rx_bytes())
    }

    /// Return `control_traffic_fraction` (`control_total / total_wire`), or
    /// `None` when total wire bytes is `0`.
    #[must_use]
    pub fn control_traffic_fraction(self) -> Option<f64> {
        let total = self.total_wire_bytes();
        if total == 0 {
            None
        } else {
            Some((self.control_total_bytes() as f64) / (total as f64))
        }
    }
}

/// Exact `[t_warm, t_end]` wire byte deltas for one honest host split by
/// control-plane vs. object-payload and exact per-`OperationId` breakdown.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HostWindowWireTelemetry {
    pub split: WireByteSplit,
    pub per_operation: BTreeMap<OperationId, OperationWireTelemetry>,
}

/// Piecewise-constant durable storage and `U_corpus` sample across all
/// surviving honest hosts at exact virtual nanosecond `at_ns`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DurableStorageSample {
    pub at_ns: u64,
    pub total_honest_durable_bytes: u64,
    pub total_honest_durable_object_bytes: u64,
    pub total_honest_durable_metadata_bytes: u64,
    pub surviving_honest_hosts: u64,
    pub u_corpus_bytes: u64,
}

/// Exact continuous piecewise-constant durable storage timeline and
/// `[t_warm, t_end]` time-weighted integral (ADR 0008 Dimension 3).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DurableStorageTimeline {
    pub t_warm_ns: u64,
    pub t_end_ns: u64,
    pub samples: Vec<DurableStorageSample>,
    /// Exact integer integral `sum(durable_bytes * dt_ns)` over `[t_warm, t_end]`.
    pub window_durable_byte_ns: u128,
    /// Exact integer integral `sum(u_corpus_bytes * dt_ns)` over `[t_warm, t_end]`.
    pub window_u_corpus_byte_ns: u128,
    /// Exact `U_corpus` at `t_warm_ns`.
    pub u_corpus_at_warm_bytes: u64,
    /// Exact `U_corpus` at `t_end_ns`.
    pub u_corpus_at_end_bytes: u64,
}

fn integrate_storage_samples(
    samples: &[DurableStorageSample],
    start_ns: u64,
    end_ns: u64,
) -> (u128, u128) {
    let mut durable_byte_ns: u128 = 0;
    let mut u_corpus_byte_ns: u128 = 0;

    if !samples.is_empty() && end_ns > start_ns {
        for idx in 0..samples.len() {
            let s = &samples[idx];
            let next_at = samples.get(idx + 1).map_or(end_ns, |n| n.at_ns);
            let seg_start = s.at_ns.max(start_ns);
            let seg_end = next_at.min(end_ns);
            if seg_end > seg_start {
                let dt = u128::from(seg_end - seg_start);
                durable_byte_ns = durable_byte_ns
                    .saturating_add(u128::from(s.total_honest_durable_bytes).saturating_mul(dt));
                u_corpus_byte_ns = u_corpus_byte_ns
                    .saturating_add(u128::from(s.u_corpus_bytes).saturating_mul(dt));
            }
        }
    }

    (durable_byte_ns, u_corpus_byte_ns)
}

impl DurableStorageTimeline {
    /// Compute exact piecewise-constant `[t_warm, t_end]` integrals from
    /// sorted `samples`.
    #[must_use]
    pub fn from_samples(t_warm_ns: u64, t_end_ns: u64, samples: Vec<DurableStorageSample>) -> Self {
        let (durable_byte_ns, u_corpus_byte_ns) =
            integrate_storage_samples(&samples, t_warm_ns, t_end_ns);

        let u_corpus_at_warm_bytes = samples
            .iter()
            .rev()
            .find(|s| s.at_ns <= t_warm_ns)
            .or_else(|| samples.first())
            .map_or(0, |s| s.u_corpus_bytes);
        let u_corpus_at_end_bytes = samples
            .iter()
            .rev()
            .find(|s| s.at_ns <= t_end_ns)
            .or_else(|| samples.last())
            .map_or(0, |s| s.u_corpus_bytes);

        Self {
            t_warm_ns,
            t_end_ns,
            samples,
            window_durable_byte_ns: durable_byte_ns,
            window_u_corpus_byte_ns: u_corpus_byte_ns,
            u_corpus_at_warm_bytes,
            u_corpus_at_end_bytes,
        }
    }

    /// Compute exact piecewise-constant `(durable_byte_ns, u_corpus_byte_ns)`
    /// integrals over any sub-window `[start_ns, end_ns]`.
    ///
    /// Returns `(0, 0)` when `end_ns <= start_ns` or no samples exist.
    #[must_use]
    pub fn integrate_range(&self, start_ns: u64, end_ns: u64) -> (u128, u128) {
        integrate_storage_samples(&self.samples, start_ns, end_ns)
    }

    /// Return `true` if any positive-duration segment within `[t_warm, t_end]`
    /// has `u_corpus_bytes == 0` (or if the window has no covering samples).
    #[must_use]
    pub fn has_zero_u_corpus_segment_in_window(&self) -> bool {
        if self.t_end_ns <= self.t_warm_ns || self.samples.is_empty() {
            return true;
        }
        let mut covered_ns: u64 = 0;
        for idx in 0..self.samples.len() {
            let s = &self.samples[idx];
            let next_at = self.samples.get(idx + 1).map_or(self.t_end_ns, |n| n.at_ns);
            let seg_start = s.at_ns.max(self.t_warm_ns);
            let seg_end = next_at.min(self.t_end_ns);
            if seg_end > seg_start {
                if s.u_corpus_bytes == 0 {
                    return true;
                }
                covered_ns = covered_ns.saturating_add(seg_end - seg_start);
            }
        }
        covered_ns < self.window_duration_ns()
    }

    /// Return the duration of `[t_warm, t_end]` in exact nanoseconds.
    #[must_use]
    pub const fn window_duration_ns(&self) -> u64 {
        self.t_end_ns.saturating_sub(self.t_warm_ns)
    }

    /// Return time-weighted mean total honest durable bytes over `[t_warm, t_end]`.
    #[must_use]
    pub fn time_weighted_mean_durable_bytes(&self) -> Option<f64> {
        let dur = self.window_duration_ns();
        if dur == 0 {
            None
        } else {
            Some((self.window_durable_byte_ns as f64) / (dur as f64))
        }
    }

    /// Return ADR 0008 Dimension 3 `storage_gb_per_useful_gb` computed from
    /// exact `[t_warm, t_end]` integrals (`window_durable_byte_ns /
    /// window_u_corpus_byte_ns`).
    #[must_use]
    pub fn storage_gb_per_useful_gb(&self) -> Option<f64> {
        if self.window_u_corpus_byte_ns == 0 {
            None
        } else {
            Some((self.window_durable_byte_ns as f64) / (self.window_u_corpus_byte_ns as f64))
        }
    }
}

/// Initial warmup replication convergence & end-of-run per-host protocol state
/// diagnostics (ADR 0008 Dimension 3 Hosting Cost).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReplicationConvergenceTelemetry {
    pub enabled: bool,
    pub k_target: usize,
    pub warmup_convergence_deadline_ns: u64,
    pub initial_edition_object_count: u64,
    pub initial_converged: bool,
    pub t_initial_converged_ns: Option<u64>,
    pub per_host_protocol_state: BTreeMap<u64, HostProtocolStateDiagnostics>,
    pub per_host_replication_stats: BTreeMap<u64, ReplicationStats>,
}

/// Exact flushed-durable object replica snapshot recorded along a
/// post-departure repair horizon `[t_depart, t_depart + W_repair]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplicaTimelinePoint {
    pub at_ns: u64,
    pub surviving_honest_hosts: u64,
    pub total_tracked_objects: u64,
    pub recoverable_objects: u64,
    pub lost_objects: u64,
    pub objects_below_k2: u64,
    pub objects_below_k_target: u64,
    pub min_recoverable_replicas: u64,
}

/// Compact deterministic structural summary of one published edition (Edition 0
/// initial publish and subsequent Stage 2 edits), separating logical leaf
/// occurrences from deduplicated physical CIDs (ADR 0008, ADR 0014).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditionTelemetry {
    pub edition_index: usize,
    pub root_cid: Cid,
    pub envelope_cid: Option<Cid>,
    /// Total declared logical leaf occurrences in this edition.
    pub logical_leaf_occurrences: u64,
    /// Total logical plaintext bytes across all declared occurrences.
    pub logical_bytes: u64,
    /// Distinct physical DAG object CIDs reachable from `root_cid`
    /// (excluding any outer `AccessEnvelope`).
    pub unique_physical_objects: u64,
    /// Distinct physical leaf CIDs referenced by `logical_leaf_occurrences`.
    pub unique_leaf_cids: u64,
    /// Distinct interior branch CIDs referenced by `>= 2` distinct parent
    /// branches within this edition's visible link graph.
    pub shared_interior_cids: BTreeSet<Cid>,
    /// Distinct leaf CIDs referenced by `>= 2` distinct parent branches within
    /// this edition's visible link graph.
    pub shared_leaf_cids: BTreeSet<Cid>,
    /// Exact fixture CID path `[root_cid, ..., leaf_cid]` for each declared
    /// logical leaf occurrence in canonical `leaf_position` order.
    pub occurrence_paths: Vec<Vec<Cid>>,
    pub retired: bool,
    pub in_u_corpus: bool,
}

/// Per-occurrence Merkle-path survival verdict for one declared
/// `(edition_index, leaf_position)` logical occurrence (ADR 0002, ADR 0008).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OccurrenceSurvivalStatus {
    pub edition_index: usize,
    pub leaf_position: usize,
    pub cid: Cid,
    pub logical_bytes: u64,
    pub survived: bool,
}

/// Aggregated logical-occurrence survival evaluation across all active
/// retained editions against a verified flushed durable object union.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OccurrenceSurvivalReport {
    pub total_occurrences: u64,
    pub surviving_occurrences: u64,
    pub lost_occurrences: u64,
    pub pre_depart_bytes: u64,
    pub verifiable_surviving_bytes: u64,
    pub lost_occurrence_keys: Vec<(usize, usize)>,
    pub occurrences: Vec<OccurrenceSurvivalStatus>,
}

/// Post-departure durability and flushed-durable replica recovery timeline for
/// one scheduled departure wave (ADR 0008 Dimension 2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DepartureRepairTelemetry {
    pub departure_index: usize,
    pub t_depart_ns: u64,
    pub repair_horizon_ns: u64,
    pub deadline_ns: u64,
    /// Configured repair target before capping at surviving honest host count
    /// and physical storage budgets (ADR 0008 Dimension 2).
    pub configured_k_target: usize,
    /// Effective repair target capped at what surviving honest host count and
    /// storage budgets can physically hold.
    pub k_target: usize,
    pub departed_hosts: Vec<u64>,
    pub departed_original_publisher: bool,
    pub pre_depart_bytes: u64,
    pub verifiable_surviving_bytes: u64,
    /// Total declared logical leaf occurrences across active retained editions
    /// prior to departure.
    pub pre_depart_occurrences: u64,
    /// Declared logical leaf occurrences whose exact `(edition, path)` Merkle
    /// path verifies in the surviving flushed durable union.
    pub verifiable_surviving_occurrences: u64,
    /// Declared logical leaf occurrences that lost credit along their own path
    /// (even if their physical leaf CID remains reachable along another path).
    pub lost_occurrences: u64,
    /// Sorted `(edition_index, leaf_position)` keys of declared occurrences
    /// whose own Merkle path failed verification.
    pub lost_occurrence_keys: Vec<(usize, usize)>,
    pub permanently_lost_objects: u64,
    pub recoverable_objects: u64,
    pub unrestored_objects_at_deadline: u64,
    pub t_safe_k2_ns: Option<u64>,
    pub time_below_k2_ns: Option<u64>,
    pub t_restored_ns: Option<u64>,
    pub recovery_time_ns: Option<u64>,
    pub recovery_completed: bool,
    /// Exact honest-host wire byte delta accrued during this wave's repair
    /// window `[t_depart, min(deadline, t_end)]`.
    pub repair_window_wire: WireByteSplit,
    pub replica_timeline: Vec<ReplicaTimelinePoint>,
}

impl DepartureRepairTelemetry {
    /// Return ADR 0008 `data_loss_fraction = 1 - (verifiable_surviving_bytes /
    /// pre_depart_bytes)`.
    #[must_use]
    pub fn data_loss_fraction(&self) -> Option<f64> {
        if self.pre_depart_bytes == 0 {
            None
        } else {
            let lost = self
                .pre_depart_bytes
                .saturating_sub(self.verifiable_surviving_bytes);
            Some((lost as f64) / (self.pre_depart_bytes as f64))
        }
    }
}

/// Per-edit window propagation and wire-cost telemetry (ADR 0008 Dimension 4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditWindowTelemetry {
    pub edit_index: usize,
    pub scheduled_at_ns: u64,
    pub committed: bool,
    pub edition_index: Option<usize>,
    pub editor_host: u64,
    pub t_edit_ns: Option<u64>,
    pub deadline_ns: Option<u64>,
    pub k_target: usize,
    pub previous_root_cid: Option<Cid>,
    pub new_root_cid: Option<Cid>,
    pub new_envelope_cid: Option<Cid>,
    pub mutated_leaf_indices: Vec<usize>,
    pub objects_changed: u64,
    pub new_object_bytes: u64,
    pub propagation_target_objects: u64,
    pub t_propagated_ns: Option<u64>,
    pub propagation_duration_ns: Option<u64>,
    pub converged: bool,
    pub window_wire: WireByteSplit,
    pub bytes_sent_per_edit: u64,
}

/// Outcome of one scheduled edition retirement event (ADR 0008 Dimension 3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditionRetirementTelemetry {
    pub retirement_index: usize,
    pub edition_index: usize,
    pub t_retire_ns: u64,
    pub grace_period_ns: u64,
    pub u_corpus_drop_at_ns: Option<u64>,
    pub mode: RetireMode,
    pub retired_roots: Vec<Cid>,
    pub hosts_retired: u64,
    pub hosts_skipped_offline: u64,
    pub hosts_deferred_incomplete: u64,
    pub total_objects_deleted: u64,
    pub total_bytes_reclaimed: u64,
    pub total_remaining_orphaned_bytes: u64,
    /// Per-`(host_id, cid)` unreferenced local objects remaining after this
    /// event, mapped to exact raw stored byte length.
    pub remaining_orphaned_objects: BTreeMap<(u64, Cid), u64>,
    /// Per-`(host_id, cid)` unreferenced local objects deleted by this event.
    pub deleted_objects: BTreeSet<(u64, Cid)>,
    /// Per-`(host_id, cid)` retired-edition objects confirmed still referenced
    /// by surviving retained roots on each host during this event.
    pub shared_retained_objects: BTreeSet<(u64, Cid)>,
}

impl EditionRetirementTelemetry {
    /// Return the exact virtual nanosecond at which this retirement's
    /// reclamation grace period expires (`u_corpus_drop_at_ns` when removing
    /// from `U_corpus`, otherwise `t_retire_ns + grace_period_ns`).
    #[must_use]
    pub const fn grace_boundary_ns(&self) -> u64 {
        match self.u_corpus_drop_at_ns {
            Some(drop_ns) => drop_ns,
            None => self.t_retire_ns.saturating_add(self.grace_period_ns),
        }
    }

    /// Return the canonical string identifier for this retirement's [`RetireMode`].
    #[must_use]
    pub const fn mode_str(&self) -> &'static str {
        match self.mode {
            RetireMode::UnpinOnly => "unpin_only",
            RetireMode::CollectUnreferenced => "collect_unreferenced",
        }
    }
}

/// Summary of scheduled temporary sleep / wake outage cycles across honest
/// hosts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SleepOutageTelemetry {
    pub total_sleep_events: u64,
    pub total_wake_events: u64,
    pub per_host_sleep_ns: BTreeMap<u64, u64>,
}

/// Complete Stage 2 deterministic telemetry and timelines attached to
/// [`crate::scorecard::SeedRunResult`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SeedStage2Telemetry {
    pub storage_timeline: DurableStorageTimeline,
    pub per_host_window_wire: BTreeMap<u64, HostWindowWireTelemetry>,
    pub community_window_wire: WireByteSplit,
    /// Exact deduplicated union of honest-host wire bytes accrued during
    /// active departure repair windows within `[t_warm, t_end]` (overlapping
    /// waves are unioned so bytes are never charged twice).
    pub repair_window_wire: WireByteSplit,
    /// Exact non-repair (steady-state) honest-host wire bytes within
    /// `[t_warm, t_end]` (`community_window_wire - repair_window_wire`).
    pub steady_state_window_wire: WireByteSplit,
    pub community_total_wire: WireByteSplit,
    /// Honest sender FIFO wait through t_end, for replay and supplemental trials only.
    pub total_uplink_queue_wait_ns: u128,
    pub replication: ReplicationConvergenceTelemetry,
    pub editions: Vec<EditionTelemetry>,
    pub departures: Vec<DepartureRepairTelemetry>,
    pub edits: Vec<EditWindowTelemetry>,
    pub edition_retirements: Vec<EditionRetirementTelemetry>,
    /// Outstanding uncollected physical orphan bytes remaining across
    /// surviving honest hosts at `t_end` after deduplicating `(host_id, cid)`
    /// across retirement events and reconciling against final durable storage
    /// (`None` when no retirement events ran).
    pub final_remaining_orphaned_bytes: Option<u64>,
    pub sleep_outages: SleepOutageTelemetry,
}

impl SeedStage2Telemetry {
    /// Return `true` if any Stage 2 schedule block produced activity in this
    /// seed run.
    #[must_use]
    pub fn has_stage2_activity(&self) -> bool {
        self.replication.enabled
            || !self.departures.is_empty()
            || !self.edits.is_empty()
            || !self.edition_retirements.is_empty()
            || self.sleep_outages.total_sleep_events > 0
    }
}
