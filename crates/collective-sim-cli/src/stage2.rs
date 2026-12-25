//! Stage 2 continuous durable-storage sampling, `U_corpus` accounting,
//! control-vs.-payload wire telemetry, edit-propagation tracking, and
//! post-departure replica timelines (ADR 0008).
//!
//! All timestamps, byte counts, and time-weighted integrals use exact integer
//! arithmetic (`u64` / `u128`) and observe `LocalStore::flush()` via a thin
//! zero-timer wrapper ([`SamplingLocalStore`]) with zero `TraceLog`
//! perturbation.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex, Weak};

use collective_host::{
    HostProtocolStateDiagnostics, OP_GET_OBJECT, ReplicationStats, RetireMode, is_control_operation,
};
use collective_object::{Cid, FormatPolicy, ObjectBounds, ObjectRef, verify_and_decode_envelope};
use collective_runtime::{BoxFuture, CancellationToken, Clock};
use collective_sim::{
    HostId, HostNetworkTelemetry, OperationWireTelemetry, SimLocalStore, SimPeerTransport,
};
use collective_storage::{LocalStore, LocalStoreError, MetadataNamespace, StorageUsage};
use collective_transport::OperationId;

/// Classify `op` as object-payload (`false`) vs. control-plane (`true`) per
/// ADR 0008 and Issue #60 (`OP_GET_OBJECT` is object-payload; Stage 2
/// control-plane operations `OP_HAS_OBJECT`, `OP_LIST_ROOTS`,
/// `OP_ANNOUNCE_ROOT` via `collective_host::is_control_operation`, and any
/// other non-object-data RPCs are control-plane).
#[must_use]
pub fn is_control_plane_op(op: &OperationId) -> bool {
    is_control_operation(op) || op != &OP_GET_OBJECT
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

/// Fold per-event retirement object dispositions chronologically by
/// `(t_retire_ns, retirement_index)` into the deduplicated set of outstanding
/// `(host_id, cid) -> raw_bytes` orphan objects, removing any objects
/// reclaimed or confirmed retained by later retirement events.
#[must_use]
pub fn fold_outstanding_orphaned_objects(
    events: &[EditionRetirementTelemetry],
) -> BTreeMap<(u64, Cid), u64> {
    let mut ordered: Vec<&EditionRetirementTelemetry> = events.iter().collect();
    ordered.sort_by_key(|ev| (ev.t_retire_ns, ev.retirement_index));
    let mut outstanding: BTreeMap<(u64, Cid), u64> = BTreeMap::new();
    for ev in ordered {
        for key in &ev.deleted_objects {
            outstanding.remove(key);
        }
        for key in &ev.shared_retained_objects {
            outstanding.remove(key);
        }
        for (key, &bytes) in &ev.remaining_orphaned_objects {
            outstanding.insert(key.clone(), bytes);
        }
    }
    outstanding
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

// ---------------------------------------------------------------------------
// Active edition state & live observer wired into SamplingLocalStore
// ---------------------------------------------------------------------------

/// Logical leaf identity and revision tracked independently of stored CIDs so
/// `U_corpus` deduplicates unchanged logical leaves across retained editions
/// without collapsing distinct logical leaves that happen to share identical
/// plaintext in `public` mode (ADR 0008).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LogicalLeafEntry {
    pub(crate) cid: Cid,
    pub(crate) leaf_position: usize,
    pub(crate) revision: u64,
    pub(crate) logical_bytes: u64,
    /// Exact Merkle-path CID sequence from the edition root `R` down to this
    /// leaf (`[R, ..., leaf]`). When non-empty, durability survivability
    /// requires every object and visible-link hop along this exact path to
    /// verify in the surviving flushed durable union (ADR 0002, ADR 0008).
    pub(crate) path_cids: Vec<Cid>,
}

#[derive(Clone, Debug)]
pub(crate) struct ActiveEdition {
    pub(crate) edition_index: usize,
    pub(crate) root_ref: ObjectRef,
    pub(crate) envelope_cid: Option<Cid>,
    pub(crate) leaf_entries: Vec<LogicalLeafEntry>,
    pub(crate) leaf_paths: Vec<Vec<Vec<u8>>>,
    pub(crate) leaf_payloads: Vec<Vec<u8>>,
    pub(crate) member_cids: BTreeSet<Cid>,
    pub(crate) retired: bool,
    pub(crate) in_u_corpus: bool,
}

impl ActiveEdition {
    pub(crate) fn advertised_root_cid(&self) -> &Cid {
        self.envelope_cid
            .as_ref()
            .unwrap_or_else(|| self.root_ref.cid())
    }

    pub(crate) fn all_root_cids(&self) -> Vec<Cid> {
        let mut roots = vec![self.root_ref.cid().clone()];
        if let Some(env) = &self.envelope_cid {
            roots.push(env.clone());
        }
        roots
    }

    pub(crate) fn all_object_cids(&self) -> BTreeSet<Cid> {
        let mut all = self.member_cids.clone();
        if let Some(env) = &self.envelope_cid {
            all.insert(env.clone());
        }
        all
    }

    pub(crate) fn to_telemetry(&self) -> EditionTelemetry {
        let mut unique_leaf_set = BTreeSet::new();
        let mut interior_cids = BTreeSet::new();
        let mut incoming_parents: BTreeMap<Cid, BTreeSet<Cid>> = BTreeMap::new();
        let mut logical_bytes = 0u64;
        let mut occurrence_paths = Vec::with_capacity(self.leaf_entries.len());

        for entry in &self.leaf_entries {
            unique_leaf_set.insert(entry.cid.clone());
            logical_bytes = logical_bytes.saturating_add(entry.logical_bytes);
            occurrence_paths.push(entry.path_cids.clone());
            for idx in 0..entry.path_cids.len() {
                if idx > 0 && idx + 1 < entry.path_cids.len() {
                    interior_cids.insert(entry.path_cids[idx].clone());
                }
                if idx + 1 < entry.path_cids.len() {
                    incoming_parents
                        .entry(entry.path_cids[idx + 1].clone())
                        .or_default()
                        .insert(entry.path_cids[idx].clone());
                }
            }
        }

        let shared_interior_cids: BTreeSet<Cid> = interior_cids
            .into_iter()
            .filter(|cid| incoming_parents.get(cid).is_some_and(|p| p.len() >= 2))
            .collect();
        let shared_leaf_cids: BTreeSet<Cid> = unique_leaf_set
            .iter()
            .filter(|cid| incoming_parents.get(*cid).is_some_and(|p| p.len() >= 2))
            .cloned()
            .collect();

        EditionTelemetry {
            edition_index: self.edition_index,
            root_cid: self.root_ref.cid().clone(),
            envelope_cid: self.envelope_cid.clone(),
            logical_leaf_occurrences: self.leaf_entries.len() as u64,
            logical_bytes,
            unique_physical_objects: self.member_cids.len() as u64,
            unique_leaf_cids: unique_leaf_set.len() as u64,
            shared_interior_cids,
            shared_leaf_cids,
            occurrence_paths,
            retired: self.retired,
            in_u_corpus: self.in_u_corpus,
        }
    }
}

#[derive(Clone, Debug)]
struct TrackedReplicaSample {
    at_ns: u64,
    is_departure_event: bool,
    surviving_honest_hosts: u64,
    counts: BTreeMap<Cid, usize>,
}

#[derive(Clone, Debug)]
struct HostDepartureCapacitySnapshot {
    free_capacity: u64,
    mandatory_cids: BTreeMap<Cid, u64>,
}

#[derive(Clone, Copy, Debug)]
struct RepairWireSegment {
    start_ns: u64,
    after_warm: bool,
    wire: WireByteSplit,
}

struct ActiveDepartureTracker {
    departure_index: usize,
    t_depart_ns: u64,
    repair_horizon_ns: u64,
    deadline_ns: u64,
    configured_k_target: usize,
    k_target: usize,
    departed_hosts: Vec<u64>,
    departed_original_publisher: bool,
    pre_depart_bytes: u64,
    active_editions_snapshot: Vec<ActiveEdition>,
    tracked_cids: BTreeSet<Cid>,
    initial_recoverable_cids: BTreeSet<Cid>,
    host_capacity_snapshots: Vec<HostDepartureCapacitySnapshot>,
    wire_at_depart: WireByteSplit,
    replica_history: Vec<TrackedReplicaSample>,
    finalized: Option<DepartureRepairTelemetry>,
}

struct ActiveEditTracker {
    edit_index: usize,
    scheduled_at_ns: u64,
    allow_concurrent_reads: bool,
    committed: bool,
    edition_index: Option<usize>,
    editor_host: u64,
    t_edit_ns: Option<u64>,
    deadline_ns: Option<u64>,
    k_target: usize,
    previous_root_cid: Option<Cid>,
    new_root_cid: Option<Cid>,
    new_envelope_cid: Option<Cid>,
    mutated_leaf_indices: Vec<usize>,
    objects_changed: u64,
    new_object_bytes: u64,
    target_cids: BTreeSet<Cid>,
    wire_at_edit: WireByteSplit,
    t_propagated_ns: Option<u64>,
    window_wire: Option<WireByteSplit>,
    converged_signal: Option<CancellationToken>,
    finalized: bool,
}

struct Stage2ObserverState {
    honest_stores: BTreeMap<HostId, SimLocalStore>,
    honest_transports: BTreeMap<HostId, SimPeerTransport>,
    sleeping_hosts: BTreeSet<HostId>,
    departed_hosts: BTreeSet<HostId>,
    editions: Vec<ActiveEdition>,
    storage_samples: Vec<DurableStorageSample>,
    // Warmup convergence tracking
    replication_enabled: bool,
    k_target: usize,
    warmup_convergence_deadline_ns: u64,
    initial_target_cids: BTreeSet<Cid>,
    t_initial_converged_ns: Option<u64>,
    // Active departure & edit trackers
    departures: Vec<ActiveDepartureTracker>,
    edits: Vec<ActiveEditTracker>,
    retirements: Vec<EditionRetirementTelemetry>,
    // Sleep / wake accounting
    sleep_started_at: BTreeMap<HostId, u64>,
    sleep_outages: SleepOutageTelemetry,
    // Measurement window wire snapshot taken at t_warm
    wire_at_warm: BTreeMap<HostId, HostNetworkTelemetry>,
    warm_snapshot_taken: bool,
    // Deduplicated union repair-window wire tracking (overlapping waves never double-counted)
    open_repair_waves: usize,
    active_repair_segment: Option<(u64, WireByteSplit)>,
    repair_union_segments: Vec<RepairWireSegment>,
    // Expected pinned CIDs per honest host (updated on new edits & intentional retirements)
    expected_pinned_cids: BTreeMap<HostId, BTreeSet<Cid>>,
    expected_pinned_objects: BTreeMap<HostId, BTreeSet<Cid>>,
    // Pre-departure safety invariant tallies for hosts that permanently depart before t_end
    departed_corrupt_accepted: u64,
    departed_budget_violations: u64,
    departed_pinned_evictions: u64,
    departed_max_durable_bytes: u64,
    // Bounded exact DFS node budget for departure k_target placement checks
    placement_search_node_budget: usize,
}

impl Stage2ObserverState {
    fn current_u_corpus_bytes(&self) -> u64 {
        let mut unique_logical_leaves: BTreeMap<(usize, u64), u64> = BTreeMap::new();
        for edition in &self.editions {
            if edition.in_u_corpus {
                for entry in &edition.leaf_entries {
                    unique_logical_leaves
                        .entry((entry.leaf_position, entry.revision))
                        .or_insert(entry.logical_bytes);
                }
            }
        }
        unique_logical_leaves
            .values()
            .fold(0u64, |acc, &len| acc.saturating_add(len))
    }

    fn record_storage_sample_locked(&mut self, at_ns: u64) {
        let mut total_durable = 0u64;
        let mut total_obj = 0u64;
        let mut total_meta = 0u64;
        let mut surviving = 0u64;

        for (&host_id, store) in &self.honest_stores {
            if self.departed_hosts.contains(&host_id) {
                continue;
            }
            surviving = surviving.saturating_add(1);
            let usage = store.usage_snapshot();
            total_durable = total_durable.saturating_add(usage.durable_bytes());
            total_obj = total_obj.saturating_add(usage.durable_object_bytes);
            total_meta = total_meta.saturating_add(usage.durable_metadata_bytes);
        }

        let sample = DurableStorageSample {
            at_ns,
            total_honest_durable_bytes: total_durable,
            total_honest_durable_object_bytes: total_obj,
            total_honest_durable_metadata_bytes: total_meta,
            surviving_honest_hosts: surviving,
            u_corpus_bytes: self.current_u_corpus_bytes(),
        };

        if let Some(last) = self.storage_samples.last_mut()
            && last.at_ns == at_ns
        {
            *last = sample;
            return;
        }
        self.storage_samples.push(sample);
    }

    fn snapshot_community_wire_locked(&self) -> WireByteSplit {
        let mut total = WireByteSplit::default();
        for transport in self.honest_transports.values() {
            let tel = transport.telemetry();
            total = total.saturating_add(WireByteSplit::from_per_operation(&tel.per_operation));
        }
        total
    }

    /// Snapshot honest community wire totals excluding counter-scoped reader
    /// workload calls (both reader request uplink and honest responder reply
    /// uplink/downlink bytes) while retaining all normal control and
    /// replication traffic for ADR 0008 Dimension 4 edit-window accounting.
    fn snapshot_community_edit_wire_locked(&self) -> WireByteSplit {
        let mut total = WireByteSplit::default();
        for transport in self.honest_transports.values() {
            let per_op = transport.unscoped_per_operation_telemetry();
            total = total.saturating_add(WireByteSplit::from_per_operation(&per_op));
        }
        total
    }

    fn count_durable_replicas_locked(&self, cids: &BTreeSet<Cid>) -> BTreeMap<Cid, usize> {
        let mut counts: BTreeMap<Cid, usize> = cids.iter().map(|c| (c.clone(), 0usize)).collect();
        for (&host_id, store) in &self.honest_stores {
            if self.departed_hosts.contains(&host_id) {
                continue;
            }
            for (cid, count) in &mut counts {
                if verified_durable_object(store, cid).is_some() {
                    *count = count.saturating_add(1);
                }
            }
        }
        counts
    }

    fn check_warmup_convergence_locked(&mut self, at_ns: u64) {
        if !self.replication_enabled
            || self.t_initial_converged_ns.is_some()
            || self.initial_target_cids.is_empty()
            || at_ns > self.warmup_convergence_deadline_ns
        {
            return;
        }
        let counts = self.count_durable_replicas_locked(&self.initial_target_cids);
        if counts.values().all(|&c| c >= self.k_target) {
            self.t_initial_converged_ns = Some(at_ns);
        }
    }

    fn check_edit_propagation_locked(&mut self, at_ns: u64) -> Vec<CancellationToken> {
        let mut needs_wire = false;
        let mut newly_converged = Vec::new();
        for (idx, edit) in self.edits.iter().enumerate() {
            if !edit.committed
                || edit.finalized
                || edit.t_propagated_ns.is_some()
                || edit.deadline_ns.is_none_or(|d| at_ns > d)
            {
                continue;
            }
            let counts = self.count_durable_replicas_locked(&edit.target_cids);
            if !edit.target_cids.is_empty() && counts.values().all(|&c| c >= edit.k_target) {
                newly_converged.push(idx);
                needs_wire = true;
            }
        }
        let mut signals = Vec::new();
        if needs_wire {
            let now_wire = self.snapshot_community_edit_wire_locked();
            for idx in newly_converged {
                let edit = &mut self.edits[idx];
                edit.t_propagated_ns = Some(at_ns);
                edit.window_wire = Some(now_wire.saturating_sub(edit.wire_at_edit));
                edit.finalized = true;
                if let Some(sig) = edit.converged_signal.take() {
                    signals.push(sig);
                }
            }
        }
        signals
    }

    fn snapshot_host_capacities_locked(&self) -> Vec<HostDepartureCapacitySnapshot> {
        let mut snapshots = Vec::new();
        for (&host_id, store) in &self.honest_stores {
            if self.departed_hosts.contains(&host_id) {
                continue;
            }
            let usage = store.usage_snapshot();
            // Every durably pinned object and every durably present descendant
            // reachable from a pinned root via host-visible links must stay on
            // this host without violating `pinned_eviction_count == 0` or
            // pinned-root reachability. Deduplicate shared objects once per host.
            let mandatory_cids = collect_durable_mandatory_cids(store);
            let mandatory_bytes: u64 = mandatory_cids
                .values()
                .copied()
                .fold(0u64, u64::saturating_add);
            let free_capacity = usage
                .budget_bytes
                .saturating_sub(usage.durable_metadata_bytes)
                .saturating_sub(mandatory_bytes);
            snapshots.push(HostDepartureCapacitySnapshot {
                free_capacity,
                mandatory_cids,
            });
        }
        snapshots
    }

    fn compute_effective_departure_k_target_from_snapshots(
        configured_k_target: usize,
        recoverable_cids: &BTreeSet<Cid>,
        host_snapshots: &[HostDepartureCapacitySnapshot],
        durable_union: &BTreeMap<Cid, Arc<[u8]>>,
        node_budget: usize,
    ) -> Result<usize, PlacementSearchError> {
        let recoverable_list: Vec<Cid> = recoverable_cids.iter().cloned().collect();
        let cid_to_idx: BTreeMap<&Cid, usize> = recoverable_list
            .iter()
            .enumerate()
            .map(|(idx, cid)| (cid, idx))
            .collect();
        let mut object_sizes: Vec<Option<u64>> = recoverable_list
            .iter()
            .map(|cid| durable_union.get(cid).map(|raw| raw.len() as u64))
            .collect();
        let mut surviving_hosts: Vec<SurvivingHostPlacement> =
            Vec::with_capacity(host_snapshots.len());

        for snap in host_snapshots {
            let mut mandatory_objects = BTreeSet::new();
            for (cid, &size) in &snap.mandatory_cids {
                if let Some(&idx) = cid_to_idx.get(cid) {
                    mandatory_objects.insert(idx);
                    object_sizes[idx].get_or_insert(size);
                }
            }
            surviving_hosts.push(SurvivingHostPlacement {
                free_capacity: snap.free_capacity,
                mandatory_objects,
            });
        }

        let sizes: Vec<u64> = object_sizes.into_iter().map(|s| s.unwrap_or(0)).collect();
        max_achievable_redundancy_with_budget(
            configured_k_target,
            &sizes,
            &surviving_hosts,
            node_budget,
        )
    }

    fn update_active_departures_locked(
        &mut self,
        at_ns: u64,
        is_departure_event: bool,
        force_append: bool,
    ) {
        let surviving = self
            .honest_stores
            .len()
            .saturating_sub(self.departed_hosts.len()) as u64;

        let active_indices: Vec<usize> = self
            .departures
            .iter()
            .enumerate()
            .filter_map(|(idx, d)| {
                (d.finalized.is_none() && at_ns >= d.t_depart_ns && at_ns <= d.deadline_ns)
                    .then_some(idx)
            })
            .collect();

        for idx in active_indices {
            let tracked = self.departures[idx].tracked_cids.clone();
            let counts = self.count_durable_replicas_locked(&tracked);

            let dep = &mut self.departures[idx];
            let changed = dep.replica_history.last().is_none_or(|prev| {
                prev.surviving_honest_hosts != surviving || prev.counts != counts
            });
            if force_append || changed {
                dep.replica_history.push(TrackedReplicaSample {
                    at_ns,
                    is_departure_event,
                    surviving_honest_hosts: surviving,
                    counts,
                });
            }
        }
    }
}

/// Shared Stage 2 observer hooked into [`SamplingLocalStore`] (via a weak
/// handle to prevent reference cycles) and scenario lifecycle transitions with
/// zero simulator timers or trace perturbations.
#[derive(Clone)]
pub(crate) struct Stage2Observer {
    inner: Arc<Mutex<Stage2ObserverState>>,
}

/// Non-owning observer handle held by [`SamplingLocalStore`] so registered
/// `HostPeerHandler`s inside `SimNetwork` never form a strong reference cycle
/// back to `Stage2ObserverState`.
#[derive(Clone)]
pub(crate) struct WeakStage2Observer {
    inner: Weak<Mutex<Stage2ObserverState>>,
}

impl WeakStage2Observer {
    pub(crate) fn upgrade(&self) -> Option<Stage2Observer> {
        self.inner.upgrade().map(|inner| Stage2Observer { inner })
    }
}

impl Stage2Observer {
    pub(crate) fn new(
        honest_stores: BTreeMap<HostId, SimLocalStore>,
        honest_transports: BTreeMap<HostId, SimPeerTransport>,
        replication_enabled: bool,
        k_target: usize,
        warmup_convergence_deadline_ns: u64,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Stage2ObserverState {
                honest_stores,
                honest_transports,
                sleeping_hosts: BTreeSet::new(),
                departed_hosts: BTreeSet::new(),
                editions: Vec::new(),
                storage_samples: Vec::new(),
                replication_enabled,
                k_target,
                warmup_convergence_deadline_ns,
                initial_target_cids: BTreeSet::new(),
                t_initial_converged_ns: None,
                departures: Vec::new(),
                edits: Vec::new(),
                retirements: Vec::new(),
                sleep_started_at: BTreeMap::new(),
                sleep_outages: SleepOutageTelemetry::default(),
                wire_at_warm: BTreeMap::new(),
                warm_snapshot_taken: false,
                open_repair_waves: 0,
                active_repair_segment: None,
                repair_union_segments: Vec::new(),
                expected_pinned_cids: BTreeMap::new(),
                expected_pinned_objects: BTreeMap::new(),
                departed_corrupt_accepted: 0,
                departed_budget_violations: 0,
                departed_pinned_evictions: 0,
                departed_max_durable_bytes: 0,
                placement_search_node_budget: MAX_PLACEMENT_SEARCH_NODES,
            })),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_placement_search_node_budget(&self, budget: usize) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.placement_search_node_budget = budget;
    }

    pub(crate) fn downgrade(&self) -> WeakStage2Observer {
        WeakStage2Observer {
            inner: Arc::downgrade(&self.inner),
        }
    }

    pub(crate) fn is_host_running(&self, host_id: HostId) -> bool {
        let state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.honest_stores.contains_key(&host_id)
            && !state.sleeping_hosts.contains(&host_id)
            && !state.departed_hosts.contains(&host_id)
    }

    pub(crate) fn register_initial_edition(&self, edition: ActiveEdition, at_ns: u64) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.initial_target_cids = edition.all_object_cids();
        state.editions.push(edition);
        state.record_storage_sample_locked(at_ns);
        state.check_warmup_convergence_locked(at_ns);
    }

    pub(crate) fn record_initial_pins(&self) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        let stores: Vec<(HostId, SimLocalStore)> = state
            .honest_stores
            .iter()
            .map(|(&id, s)| (id, s.clone()))
            .collect();
        for (host_id, store) in stores {
            let pins = store.durable_pinned_cids();
            let present: BTreeSet<Cid> = pins
                .iter()
                .filter(|cid| store.contains_durable_object(cid))
                .cloned()
                .collect();
            state.expected_pinned_cids.insert(host_id, pins);
            state.expected_pinned_objects.insert(host_id, present);
        }
    }

    pub(crate) fn add_expected_pins(&self, host_id: HostId, cids: &[Cid]) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        let state_ref = &mut *state;
        let pins = state_ref.expected_pinned_cids.entry(host_id).or_default();
        let present = state_ref
            .expected_pinned_objects
            .entry(host_id)
            .or_default();
        for cid in cids {
            pins.insert(cid.clone());
            present.insert(cid.clone());
        }
    }

    pub(crate) fn remove_expected_pins(&self, host_id: HostId, cids: &[Cid]) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        if let Some(pins) = state.expected_pinned_cids.get_mut(&host_id) {
            for cid in cids {
                pins.remove(cid);
            }
        }
        if let Some(present) = state.expected_pinned_objects.get_mut(&host_id) {
            for cid in cids {
                present.remove(cid);
            }
        }
    }

    pub(crate) fn expected_pins_for(&self, host_id: HostId) -> (BTreeSet<Cid>, BTreeSet<Cid>) {
        let state = self.inner.lock().expect("stage2 observer lock poisoned");
        (
            state
                .expected_pinned_cids
                .get(&host_id)
                .cloned()
                .unwrap_or_default(),
            state
                .expected_pinned_objects
                .get(&host_id)
                .cloned()
                .unwrap_or_default(),
        )
    }

    pub(crate) fn latest_edition(&self) -> ActiveEdition {
        let state = self.inner.lock().expect("stage2 observer lock poisoned");
        state
            .editions
            .last()
            .expect("at least initial edition must exist")
            .clone()
    }

    pub(crate) fn edition(&self, edition_index: usize) -> Option<ActiveEdition> {
        let state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.editions.get(edition_index).cloned()
    }

    pub(crate) fn active_editions_except(&self, exclude_edition: usize) -> Vec<ActiveEdition> {
        let state = self.inner.lock().expect("stage2 observer lock poisoned");
        state
            .editions
            .iter()
            .filter(|e| !e.retired && e.edition_index != exclude_edition)
            .cloned()
            .collect()
    }

    pub(crate) fn mark_edition_retired(&self, edition_index: usize) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        if let Some(ed) = state.editions.get_mut(edition_index) {
            ed.retired = true;
        }
    }

    pub(crate) fn remove_edition_from_u_corpus(&self, edition_index: usize, at_ns: u64) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        if let Some(ed) = state.editions.get_mut(edition_index) {
            ed.in_u_corpus = false;
        }
        state.record_storage_sample_locked(at_ns);
    }

    pub(crate) fn record_retirement_telemetry(&self, telemetry: EditionRetirementTelemetry) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.retirements.push(telemetry);
    }

    pub(crate) fn lookup_durable_object_any_honest(&self, cid: &Cid) -> Option<Arc<[u8]>> {
        let state = self.inner.lock().expect("stage2 observer lock poisoned");
        for (&host_id, store) in &state.honest_stores {
            if state.departed_hosts.contains(&host_id) {
                continue;
            }
            if let Some(raw) = verified_durable_object(store, cid) {
                return Some(raw);
            }
        }
        None
    }

    pub(crate) fn snapshot_community_edit_wire(&self) -> WireByteSplit {
        let state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.snapshot_community_edit_wire_locked()
    }

    pub(crate) fn snapshot_at_warm(&self, t_warm_ns: u64) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        let mut snap = BTreeMap::new();
        let mut now_wire = WireByteSplit::default();
        for (&host_id, transport) in &state.honest_transports {
            let tel = transport.telemetry();
            now_wire =
                now_wire.saturating_add(WireByteSplit::from_per_operation(&tel.per_operation));
            snap.insert(host_id, tel);
        }
        state.wire_at_warm = snap;
        // Split any repair segment straddling t_warm so pre-warm repair bytes
        // are never included in the [t_warm, t_end] repair wire breakdown.
        if let Some((seg_start_ns, seg_start_wire)) = state.active_repair_segment.take() {
            state.repair_union_segments.push(RepairWireSegment {
                start_ns: seg_start_ns,
                after_warm: false,
                wire: now_wire.saturating_sub(seg_start_wire),
            });
            state.active_repair_segment = Some((t_warm_ns, now_wire));
        }
        state.warm_snapshot_taken = true;
        state.record_storage_sample_locked(t_warm_ns);
    }

    pub(crate) fn on_host_flushed(&self, _host_id: HostId, at_ns: u64) {
        let signals = {
            let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
            state.record_storage_sample_locked(at_ns);
            state.check_warmup_convergence_locked(at_ns);
            let signals = state.check_edit_propagation_locked(at_ns);
            state.update_active_departures_locked(at_ns, false, false);
            signals
        };
        for sig in signals {
            sig.cancel();
        }
    }

    pub(crate) fn on_host_slept(&self, host_id: HostId, at_ns: u64) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.sleeping_hosts.insert(host_id);
        state.sleep_started_at.insert(host_id, at_ns);
        state.sleep_outages.total_sleep_events =
            state.sleep_outages.total_sleep_events.saturating_add(1);
    }

    pub(crate) fn on_host_woke(&self, host_id: HostId, at_ns: u64) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.sleeping_hosts.remove(&host_id);
        if let Some(started) = state.sleep_started_at.remove(&host_id) {
            let delta = at_ns.saturating_sub(started);
            let entry = state
                .sleep_outages
                .per_host_sleep_ns
                .entry(host_id.as_u64())
                .or_insert(0);
            *entry = entry.saturating_add(delta);
        }
        state.sleep_outages.total_wake_events =
            state.sleep_outages.total_wake_events.saturating_add(1);
    }

    pub(crate) fn record_pre_departure_safety_check(&self, host_id: HostId) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        let Some(store) = state.honest_stores.get(&host_id).cloned() else {
            return;
        };
        let usage = store.usage_snapshot();
        let durable_bytes = usage.durable_bytes();
        state.departed_max_durable_bytes = state.departed_max_durable_bytes.max(durable_bytes);
        if !usage.is_within_budget() || durable_bytes > usage.budget_bytes {
            state.departed_budget_violations = state.departed_budget_violations.saturating_add(1);
        }
        let durable_pins = store.durable_pinned_cids();
        let live_cids = store.live_object_cids();
        if let Some(expected_pins) = state.expected_pinned_cids.get(&host_id).cloned() {
            let expected_present = state
                .expected_pinned_objects
                .get(&host_id)
                .cloned()
                .unwrap_or_default();
            for pin_cid in &expected_pins {
                let pin_intact = durable_pins.contains(pin_cid);
                let obj_intact = !expected_present.contains(pin_cid)
                    || (store.contains_durable_object(pin_cid) && live_cids.contains(pin_cid));
                if !pin_intact || !obj_intact {
                    state.departed_pinned_evictions =
                        state.departed_pinned_evictions.saturating_add(1);
                }
            }
        }
        for cid in store.durable_object_cids() {
            match store.get_durable_object(&cid) {
                Some(raw) if cid.verify_raw_bytes(&raw).is_ok() => {}
                _ => {
                    state.departed_corrupt_accepted =
                        state.departed_corrupt_accepted.saturating_add(1);
                }
            }
        }
    }

    pub(crate) fn departed_safety_tallies(&self) -> (u64, u64, u64, u64) {
        let state = self.inner.lock().expect("stage2 observer lock poisoned");
        (
            state.departed_corrupt_accepted,
            state.departed_budget_violations,
            state.departed_pinned_evictions,
            state.departed_max_durable_bytes,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn begin_departure_wave(
        &self,
        departure_index: usize,
        t_depart_ns: u64,
        repair_horizon_ns: u64,
        configured_k_target: usize,
        departed_host_ids: &[HostId],
        departed_original_publisher: bool,
    ) -> Result<(), DepartureWaveError> {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");

        // Close any open sleep timers on departing hosts and mark departed.
        for &host_id in departed_host_ids {
            state.sleeping_hosts.remove(&host_id);
            if let Some(started) = state.sleep_started_at.remove(&host_id) {
                let delta = t_depart_ns.saturating_sub(started);
                let entry = state
                    .sleep_outages
                    .per_host_sleep_ns
                    .entry(host_id.as_u64())
                    .or_insert(0);
                *entry = entry.saturating_add(delta);
            }
            state.departed_hosts.insert(host_id);
        }

        // Record exact post-departure durable storage drop immediately.
        state.record_storage_sample_locked(t_depart_ns);

        // Update any earlier still-open departure waves (marked as departure
        // event so a second departure wave does not falsely flag premature
        // deletion).
        state.update_active_departures_locked(t_depart_ns, true, true);

        let active_editions_snapshot: Vec<ActiveEdition> = state
            .editions
            .iter()
            .filter(|e| !e.retired)
            .cloned()
            .collect();

        let pre_depart_bytes = active_editions_snapshot.iter().fold(0u64, |acc, ed| {
            ed.leaf_entries.iter().fold(acc, |inner, entry| {
                inner.saturating_add(entry.logical_bytes)
            })
        });
        if pre_depart_bytes == 0 {
            return Err(DepartureWaveError::ZeroPreDepartBytes);
        }

        let mut tracked_cids = BTreeSet::new();
        for ed in &active_editions_snapshot {
            tracked_cids.extend(ed.all_object_cids());
        }
        let durable_union = collect_verified_durable_union(&state);
        let initial_recoverable_cids =
            compute_recoverable_cids(&active_editions_snapshot, &tracked_cids, &durable_union);
        let host_capacity_snapshots = state.snapshot_host_capacities_locked();

        let effective_k_target =
            Stage2ObserverState::compute_effective_departure_k_target_from_snapshots(
                configured_k_target,
                &initial_recoverable_cids,
                &host_capacity_snapshots,
                &durable_union,
                state.placement_search_node_budget,
            )
            .map_err(DepartureWaveError::PlacementSearch)?;

        let wire_at_depart = state.snapshot_community_wire_locked();
        if state.open_repair_waves == 0 {
            state.active_repair_segment = Some((t_depart_ns, wire_at_depart));
        }
        state.open_repair_waves = state.open_repair_waves.saturating_add(1);

        let tracker = ActiveDepartureTracker {
            departure_index,
            t_depart_ns,
            repair_horizon_ns,
            deadline_ns: t_depart_ns.saturating_add(repair_horizon_ns),
            configured_k_target,
            k_target: effective_k_target,
            departed_hosts: departed_host_ids.iter().map(|h| h.as_u64()).collect(),
            departed_original_publisher,
            pre_depart_bytes,
            active_editions_snapshot,
            tracked_cids,
            initial_recoverable_cids,
            host_capacity_snapshots,
            wire_at_depart,
            replica_history: Vec::new(),
            finalized: None,
        };
        state.departures.push(tracker);
        state.update_active_departures_locked(t_depart_ns, true, true);
        Ok(())
    }

    pub(crate) fn finalize_departure_wave(
        &self,
        departure_index: usize,
        at_ns: u64,
    ) -> Result<(), PlacementSearchError> {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        let Some(pos) = state
            .departures
            .iter()
            .position(|d| d.departure_index == departure_index)
        else {
            return Ok(());
        };
        if state.departures[pos].finalized.is_some() {
            return Ok(());
        }

        state.update_active_departures_locked(at_ns, false, true);

        // Build exact union of CID-verified flushed durable objects across
        // surviving honest hosts at the repair horizon for ADR 0008
        // Merkle-path survivability and horizon-consistent recovery tracking.
        let durable_union = collect_verified_durable_union(&state);
        let now_wire = state.snapshot_community_wire_locked();
        let node_budget = state.placement_search_node_budget;

        let (horizon_recoverable_cids, effective_k_target) = {
            let dep = &state.departures[pos];
            let horizon_recoverable = compute_recoverable_cids(
                &dep.active_editions_snapshot,
                &dep.tracked_cids,
                &durable_union,
            );
            let k_target = if horizon_recoverable == dep.initial_recoverable_cids {
                dep.k_target
            } else {
                Stage2ObserverState::compute_effective_departure_k_target_from_snapshots(
                    dep.configured_k_target,
                    &horizon_recoverable,
                    &dep.host_capacity_snapshots,
                    &durable_union,
                    node_budget,
                )?
            };
            (horizon_recoverable, k_target)
        };

        // Close this wave's wire tracking and close the deduplicated union
        // segment only when the last overlapping repair wave finishes.
        state.open_repair_waves = state.open_repair_waves.saturating_sub(1);
        if state.open_repair_waves == 0
            && let Some((seg_start_ns, seg_start_wire)) = state.active_repair_segment.take()
        {
            let after_warm = state.warm_snapshot_taken;
            state.repair_union_segments.push(RepairWireSegment {
                start_ns: seg_start_ns,
                after_warm,
                wire: now_wire.saturating_sub(seg_start_wire),
            });
        }

        let dep = &mut state.departures[pos];
        dep.k_target = effective_k_target;

        let survival = evaluate_occurrence_survival(&dep.active_editions_snapshot, &durable_union);
        let verifiable_surviving_bytes = survival.verifiable_surviving_bytes;
        let total_tracked_objects = dep.tracked_cids.len() as u64;
        let permanently_lost_objects =
            dep.tracked_cids
                .len()
                .saturating_sub(horizon_recoverable_cids.len()) as u64;

        let (t_safe_k2_ns, t_restored_ns, replica_timeline) = evaluate_departure_recovery_history(
            &dep.replica_history,
            &horizon_recoverable_cids,
            total_tracked_objects,
            permanently_lost_objects,
            effective_k_target,
        );

        let unrestored = replica_timeline
            .last()
            .map_or(horizon_recoverable_cids.len() as u64, |p| {
                p.objects_below_k_target
            });

        let time_below_k2_ns = t_safe_k2_ns.map(|t| t.saturating_sub(dep.t_depart_ns));
        let recovery_time_ns = t_restored_ns.map(|t| t.saturating_sub(dep.t_depart_ns));
        let repair_window_wire = now_wire.saturating_sub(dep.wire_at_depart);

        dep.finalized = Some(DepartureRepairTelemetry {
            departure_index: dep.departure_index,
            t_depart_ns: dep.t_depart_ns,
            repair_horizon_ns: dep.repair_horizon_ns,
            deadline_ns: dep.deadline_ns,
            configured_k_target: dep.configured_k_target,
            k_target: effective_k_target,
            departed_hosts: dep.departed_hosts.clone(),
            departed_original_publisher: dep.departed_original_publisher,
            pre_depart_bytes: dep.pre_depart_bytes,
            verifiable_surviving_bytes,
            pre_depart_occurrences: survival.total_occurrences,
            verifiable_surviving_occurrences: survival.surviving_occurrences,
            lost_occurrences: survival.lost_occurrences,
            lost_occurrence_keys: survival.lost_occurrence_keys,
            permanently_lost_objects,
            recoverable_objects: horizon_recoverable_cids.len() as u64,
            unrestored_objects_at_deadline: unrestored,
            t_safe_k2_ns,
            time_below_k2_ns,
            t_restored_ns,
            recovery_time_ns,
            recovery_completed: t_restored_ns.is_some(),
            repair_window_wire,
            replica_timeline,
        });
        Ok(())
    }

    pub(crate) fn register_scheduled_edit(
        &self,
        edit_index: usize,
        scheduled_at_ns: u64,
        allow_concurrent_reads: bool,
        editor_host: HostId,
        k_target: usize,
        mutated_leaf_indices: Vec<usize>,
    ) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.edits.push(ActiveEditTracker {
            edit_index,
            scheduled_at_ns,
            allow_concurrent_reads,
            committed: false,
            edition_index: None,
            editor_host: editor_host.as_u64(),
            t_edit_ns: None,
            deadline_ns: None,
            k_target,
            previous_root_cid: None,
            new_root_cid: None,
            new_envelope_cid: None,
            mutated_leaf_indices,
            objects_changed: 0,
            new_object_bytes: 0,
            target_cids: BTreeSet::new(),
            wire_at_edit: WireByteSplit::default(),
            t_propagated_ns: None,
            window_wire: None,
            converged_signal: None,
            finalized: false,
        });
    }

    pub(crate) fn active_quiet_edit_window(&self) -> Option<(usize, u64, u64)> {
        let state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.edits.iter().find_map(|edit| {
            if edit.committed && !edit.finalized && !edit.allow_concurrent_reads {
                Some((
                    edit.edit_index,
                    edit.t_edit_ns.unwrap_or(edit.scheduled_at_ns),
                    edit.deadline_ns.unwrap_or(edit.scheduled_at_ns),
                ))
            } else {
                None
            }
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn commit_edit_edition(
        &self,
        edit_index: usize,
        commit_at_ns: u64,
        deadline_ns: u64,
        previous_root_cid: Cid,
        mut new_edition: ActiveEdition,
        exact_new_cids: Vec<Cid>,
        exact_new_bytes: u64,
        wire_at_commit: WireByteSplit,
        converged_signal: CancellationToken,
    ) {
        let signals = {
            let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
            let edition_index = state.editions.len();
            new_edition.edition_index = edition_index;
            let new_root_cid = new_edition.root_ref.cid().clone();
            let new_envelope_cid = new_edition.envelope_cid.clone();

            let mut target_cids: BTreeSet<Cid> = exact_new_cids.iter().cloned().collect();
            if let Some(env_cid) = &new_envelope_cid {
                target_cids.insert(env_cid.clone());
            }

            state.editions.push(new_edition);
            if let Some(edit) = state.edits.iter_mut().find(|e| e.edit_index == edit_index) {
                edit.committed = true;
                edit.edition_index = Some(edition_index);
                edit.t_edit_ns = Some(commit_at_ns);
                edit.deadline_ns = Some(deadline_ns);
                edit.previous_root_cid = Some(previous_root_cid);
                edit.new_root_cid = Some(new_root_cid);
                edit.new_envelope_cid = new_envelope_cid;
                edit.objects_changed = exact_new_cids.len() as u64;
                edit.new_object_bytes = exact_new_bytes;
                edit.target_cids = target_cids;
                edit.wire_at_edit = wire_at_commit;
                edit.converged_signal = Some(converged_signal);
            }

            state.record_storage_sample_locked(commit_at_ns);
            state.check_edit_propagation_locked(commit_at_ns)
        };
        for sig in signals {
            sig.cancel();
        }
    }

    pub(crate) fn finalize_edit_window(&self, edit_index: usize, at_ns: u64) {
        let signals = {
            let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
            let signals = state.check_edit_propagation_locked(at_ns);
            let needs_wire = state
                .edits
                .iter()
                .any(|e| e.edit_index == edit_index && e.committed && !e.finalized);
            if needs_wire {
                let now_wire = state.snapshot_community_edit_wire_locked();
                if let Some(edit) = state
                    .edits
                    .iter_mut()
                    .find(|e| e.edit_index == edit_index && e.committed && !e.finalized)
                {
                    edit.window_wire = Some(now_wire.saturating_sub(edit.wire_at_edit));
                    edit.finalized = true;
                    edit.converged_signal = None;
                }
            }
            signals
        };
        for sig in signals {
            sig.cancel();
        }
    }

    pub(crate) fn finish(
        &self,
        t_warm_ns: u64,
        t_end_ns: u64,
        per_host_protocol_state: BTreeMap<u64, HostProtocolStateDiagnostics>,
        per_host_replication_stats: BTreeMap<u64, ReplicationStats>,
    ) -> Result<SeedStage2Telemetry, PlacementSearchError> {
        let pending_dep_indices: Vec<usize> = {
            let state = self.inner.lock().expect("stage2 observer lock poisoned");
            state
                .departures
                .iter()
                .filter(|d| d.finalized.is_none())
                .map(|d| d.departure_index)
                .collect()
        };
        for dep_idx in pending_dep_indices {
            self.finalize_departure_wave(dep_idx, t_end_ns)?;
        }

        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");

        // Close any honest hosts still sleeping at t_end.
        let open_sleepers: Vec<(HostId, u64)> = state
            .sleep_started_at
            .iter()
            .map(|(&h, &s)| (h, s))
            .collect();
        for (host_id, started) in open_sleepers {
            let delta = t_end_ns.saturating_sub(started);
            let entry = state
                .sleep_outages
                .per_host_sleep_ns
                .entry(host_id.as_u64())
                .or_insert(0);
            *entry = entry.saturating_add(delta);
        }
        state.sleep_started_at.clear();

        // Record closing storage sample at exact t_end.
        state.record_storage_sample_locked(t_end_ns);

        // Finalize any open committed edits that reached t_end without explicit
        // deadline firing; uncommitted edits remain explicitly recorded with
        // committed = false and zero propagation wire bytes.
        let has_open_committed_edits = state.edits.iter().any(|e| e.committed && !e.finalized);
        if has_open_committed_edits {
            let end_wire = state.snapshot_community_edit_wire_locked();
            for edit in &mut state.edits {
                if edit.committed && !edit.finalized {
                    edit.window_wire = Some(end_wire.saturating_sub(edit.wire_at_edit));
                    edit.finalized = true;
                    edit.converged_signal = None;
                }
            }
        }
        for edit in &mut state.edits {
            if !edit.committed {
                edit.finalized = true;
                edit.converged_signal = None;
            }
        }

        // Compute exact [t_warm, t_end] and [0, t_end] per-host & community wire splits.
        let mut per_host_window_wire = BTreeMap::new();
        let mut community_window_wire = WireByteSplit::default();
        let mut community_total_wire = WireByteSplit::default();

        for (&host_id, transport) in &state.honest_transports {
            let tel_end = transport.telemetry();
            let total_split = WireByteSplit::from_per_operation(&tel_end.per_operation);
            community_total_wire = community_total_wire.saturating_add(total_split);

            let tel_warm = state.wire_at_warm.get(&host_id);
            let mut delta_per_op = BTreeMap::new();
            for (op, end_bytes) in &tel_end.per_operation {
                let warm_bytes = tel_warm
                    .and_then(|w| w.per_operation.get(op))
                    .copied()
                    .unwrap_or_default();
                let delta = end_bytes.saturating_sub(warm_bytes);
                if delta.total_wire_bytes() > 0 {
                    delta_per_op.insert(op.clone(), delta);
                }
            }
            let host_window_split = WireByteSplit::from_per_operation(&delta_per_op);
            community_window_wire = community_window_wire.saturating_add(host_window_split);
            per_host_window_wire.insert(
                host_id.as_u64(),
                HostWindowWireTelemetry {
                    split: host_window_split,
                    per_operation: delta_per_op,
                },
            );
        }

        let storage_timeline = DurableStorageTimeline::from_samples(
            t_warm_ns,
            t_end_ns,
            state.storage_samples.clone(),
        );

        let replication = ReplicationConvergenceTelemetry {
            enabled: state.replication_enabled,
            k_target: state.k_target,
            warmup_convergence_deadline_ns: state.warmup_convergence_deadline_ns,
            initial_edition_object_count: state.initial_target_cids.len() as u64,
            initial_converged: state.t_initial_converged_ns.is_some(),
            t_initial_converged_ns: state.t_initial_converged_ns,
            per_host_protocol_state,
            per_host_replication_stats,
        };

        let mut departures: Vec<DepartureRepairTelemetry> = state
            .departures
            .iter()
            .filter_map(|d| d.finalized.clone())
            .collect();
        departures.sort_by_key(|d| d.departure_index);

        let mut edits: Vec<EditWindowTelemetry> = state
            .edits
            .iter()
            .map(|e| {
                let window_wire = e.window_wire.unwrap_or_default();
                let propagation_duration_ns = match (e.t_propagated_ns, e.t_edit_ns) {
                    (Some(t_prop), Some(t_edit)) => Some(t_prop.saturating_sub(t_edit)),
                    _ => None,
                };
                EditWindowTelemetry {
                    edit_index: e.edit_index,
                    scheduled_at_ns: e.scheduled_at_ns,
                    committed: e.committed,
                    edition_index: e.edition_index,
                    editor_host: e.editor_host,
                    t_edit_ns: e.t_edit_ns,
                    deadline_ns: e.deadline_ns,
                    k_target: e.k_target,
                    previous_root_cid: e.previous_root_cid.clone(),
                    new_root_cid: e.new_root_cid.clone(),
                    new_envelope_cid: e.new_envelope_cid.clone(),
                    mutated_leaf_indices: e.mutated_leaf_indices.clone(),
                    objects_changed: e.objects_changed,
                    new_object_bytes: e.new_object_bytes,
                    propagation_target_objects: e.target_cids.len() as u64,
                    t_propagated_ns: e.t_propagated_ns,
                    propagation_duration_ns,
                    converged: e.committed && e.t_propagated_ns.is_some(),
                    window_wire,
                    bytes_sent_per_edit: window_wire.total_tx_bytes(),
                }
            })
            .collect();
        edits.sort_by_key(|e| e.edit_index);

        let mut edition_retirements = state.retirements.clone();
        edition_retirements.sort_by_key(|r| r.retirement_index);
        let final_remaining_orphaned_bytes = if edition_retirements.is_empty() {
            None
        } else {
            let folded = fold_outstanding_orphaned_objects(&edition_retirements);
            Some(reconcile_outstanding_orphaned_bytes(&state, &folded))
        };

        let mut repair_window_wire = WireByteSplit::default();
        for seg in &state.repair_union_segments {
            let in_window = if state.warm_snapshot_taken {
                seg.after_warm
            } else {
                seg.start_ns >= t_warm_ns
            };
            if in_window {
                repair_window_wire = repair_window_wire.saturating_add(seg.wire);
            }
        }
        let steady_state_window_wire = community_window_wire.saturating_sub(repair_window_wire);

        let editions: Vec<EditionTelemetry> = state
            .editions
            .iter()
            .map(ActiveEdition::to_telemetry)
            .collect();

        Ok(SeedStage2Telemetry {
            storage_timeline,
            per_host_window_wire,
            community_window_wire,
            repair_window_wire,
            steady_state_window_wire,
            community_total_wire,
            replication,
            editions,
            departures,
            edits,
            edition_retirements,
            final_remaining_orphaned_bytes,
            sleep_outages: state.sleep_outages.clone(),
        })
    }
}

/// Reconcile chronologically folded retirement orphan objects against surviving
/// honest hosts' final durable storage at `t_end`, excluding permanently
/// departed hosts, deleted objects, and any CID re-referenced by a surviving
/// pinned or active edition root.
fn reconcile_outstanding_orphaned_bytes(
    state: &Stage2ObserverState,
    folded: &BTreeMap<(u64, Cid), u64>,
) -> u64 {
    if folded.is_empty() {
        return 0;
    }
    let mut by_host: BTreeMap<u64, BTreeSet<Cid>> = BTreeMap::new();
    for (host_id, cid) in folded.keys() {
        by_host.entry(*host_id).or_default().insert(cid.clone());
    }

    let mut total = 0u64;
    for (host_u64, candidate_cids) in by_host {
        let host_id = HostId::new(host_u64);
        if state.departed_hosts.contains(&host_id) {
            continue;
        }
        let Some(store) = state.honest_stores.get(&host_id) else {
            continue;
        };
        let mut retained_roots: BTreeSet<Cid> = store.durable_pinned_cids();
        for ed in &state.editions {
            if !ed.retired {
                for root in ed.all_root_cids() {
                    if store.contains_durable_object(&root) {
                        retained_roots.insert(root);
                    }
                }
            }
        }
        let retained_cids = collect_local_reachable_cids(store, &retained_roots);
        for cid in candidate_cids {
            if !retained_cids.contains(&cid)
                && let Some(raw) = store.get_durable_object(&cid)
            {
                total = total.saturating_add(raw.len() as u64);
            }
        }
    }
    total
}

fn collect_local_reachable_cids(store: &SimLocalStore, roots: &BTreeSet<Cid>) -> BTreeSet<Cid> {
    let mut visited = BTreeSet::new();
    let mut queue = VecDeque::new();
    for root in roots {
        if visited.insert(root.clone()) {
            queue.push_back(root.clone());
        }
    }
    while let Some(cid) = queue.pop_front() {
        if let Some(raw) = store.get_durable_object(&cid)
            && let Ok(env) = verify_and_decode_envelope(
                &cid,
                &raw,
                &ObjectBounds::DRAFT_DEFAULT,
                FormatPolicy::AllowDraft,
            )
        {
            for link in env.links() {
                if visited.insert(link.clone()) {
                    queue.push_back(link.clone());
                }
            }
        }
    }
    visited
}

/// Return `Some(raw)` iff `store` holds a flushed durable copy of `cid` whose
/// exact raw bytes verify against `cid` and decode a valid object envelope.
pub(crate) fn verified_durable_object(store: &SimLocalStore, cid: &Cid) -> Option<Arc<[u8]>> {
    let raw = store.get_durable_object(cid)?;
    verify_and_decode_envelope(
        cid,
        &raw,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .ok()?;
    Some(raw)
}

/// Collect the union of CID-verified **flushed durable** objects across all
/// surviving honest hosts (ignoring departed hosts, volatile unflushed writes,
/// and any locally corrupted copy).
fn collect_verified_durable_union(state: &Stage2ObserverState) -> BTreeMap<Cid, Arc<[u8]>> {
    let mut durable_union: BTreeMap<Cid, Arc<[u8]>> = BTreeMap::new();
    for (&host_id, store) in &state.honest_stores {
        if state.departed_hosts.contains(&host_id) {
            continue;
        }
        for cid in store.durable_object_cids() {
            if !durable_union.contains_key(&cid)
                && let Some(raw) = verified_durable_object(store, &cid)
            {
                durable_union.insert(cid, raw);
            }
        }
    }
    durable_union
}

/// Compute the surviving verifiable subset of `tracked_cids` from
/// `durable_union`. When any tracked object is missing, restricts the subset
/// to objects reachable from active edition roots through intact CID-verified
/// visible links so orphaned descendants beneath a lost interior node count as
/// lost (ADR 0002, ADR 0008).
fn compute_recoverable_cids(
    editions: &[ActiveEdition],
    tracked_cids: &BTreeSet<Cid>,
    durable_union: &BTreeMap<Cid, Arc<[u8]>>,
) -> BTreeSet<Cid> {
    let mut present_cids = BTreeSet::new();
    let mut missing_any = false;
    for cid in tracked_cids {
        if durable_union.contains_key(cid) {
            present_cids.insert(cid.clone());
        } else {
            missing_any = true;
        }
    }
    if missing_any {
        let verified_links = decode_verified_visible_links(durable_union);
        collect_reachable_recoverable_cids(editions, &present_cids, &verified_links)
    } else {
        present_cids
    }
}

/// Replay per-object verified durable replica history over the horizon's
/// surviving verifiable subset `recoverable_cids` to determine exact
/// `t_safe_k2_ns`, `t_restored_ns`, and compressed `ReplicaTimelinePoint`s.
fn evaluate_departure_recovery_history(
    replica_history: &[TrackedReplicaSample],
    recoverable_cids: &BTreeSet<Cid>,
    total_tracked_objects: u64,
    permanently_lost_objects: u64,
    k_target: usize,
) -> (Option<u64>, Option<u64>, Vec<ReplicaTimelinePoint>) {
    let mut t_safe_k2_ns: Option<u64> = None;
    let mut t_restored_ns: Option<u64> = None;
    let mut prev_counts: BTreeMap<Cid, usize> = BTreeMap::new();
    let mut replica_timeline: Vec<ReplicaTimelinePoint> = Vec::new();

    for (sample_idx, sample) in replica_history.iter().enumerate() {
        let mut below_k2 = 0u64;
        let mut below_k_target = 0u64;
        let mut min_replicas = u64::MAX;
        let mut non_departure_drop_below_k2 = false;
        let mut non_departure_drop_below_k_target = false;

        for cid in recoverable_cids {
            let count = sample.counts.get(cid).copied().unwrap_or(0);
            if count < 2 {
                below_k2 = below_k2.saturating_add(1);
            }
            if count < k_target {
                below_k_target = below_k_target.saturating_add(1);
            }
            min_replicas = min_replicas.min(count as u64);

            if !sample.is_departure_event
                && let Some(&prev) = prev_counts.get(cid)
                && count < prev
            {
                if count < 2 {
                    non_departure_drop_below_k2 = true;
                }
                if count < k_target {
                    non_departure_drop_below_k_target = true;
                }
            }
        }
        if recoverable_cids.is_empty() {
            min_replicas = 0;
        }

        if !recoverable_cids.is_empty() {
            if non_departure_drop_below_k2 {
                t_safe_k2_ns = None;
            } else if below_k2 == 0 && t_safe_k2_ns.is_none() {
                t_safe_k2_ns = Some(sample.at_ns);
            }

            if non_departure_drop_below_k_target {
                t_restored_ns = None;
            } else if below_k_target == 0 && t_restored_ns.is_none() {
                t_restored_ns = Some(sample.at_ns);
            }
        }

        prev_counts = recoverable_cids
            .iter()
            .map(|cid| (cid.clone(), sample.counts.get(cid).copied().unwrap_or(0)))
            .collect();

        let point = ReplicaTimelinePoint {
            at_ns: sample.at_ns,
            surviving_honest_hosts: sample.surviving_honest_hosts,
            total_tracked_objects,
            recoverable_objects: recoverable_cids.len() as u64,
            lost_objects: permanently_lost_objects,
            objects_below_k2: below_k2,
            objects_below_k_target: below_k_target,
            min_recoverable_replicas: min_replicas,
        };

        let is_boundary = sample_idx == 0 || sample_idx + 1 == replica_history.len();
        let changed = replica_timeline.last().is_none_or(|prev| {
            prev.surviving_honest_hosts != point.surviving_honest_hosts
                || prev.objects_below_k2 != point.objects_below_k2
                || prev.objects_below_k_target != point.objects_below_k_target
                || prev.min_recoverable_replicas != point.min_recoverable_replicas
        });
        if is_boundary || changed {
            if let Some(last) = replica_timeline.last_mut()
                && last.at_ns == sample.at_ns
            {
                *last = point;
            } else {
                replica_timeline.push(point);
            }
        }
    }

    (t_safe_k2_ns, t_restored_ns, replica_timeline)
}

/// Verify raw bytes and decode host-visible `links` for every valid object in
/// `durable_union`.
fn decode_verified_visible_links(
    durable_union: &BTreeMap<Cid, Arc<[u8]>>,
) -> BTreeMap<Cid, BTreeSet<Cid>> {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;
    let mut verified_links = BTreeMap::new();
    for (cid, raw) in durable_union {
        if let Ok(envelope) = verify_and_decode_envelope(cid, raw, &bounds, policy) {
            verified_links.insert(cid.clone(), envelope.links().iter().cloned().collect());
        }
    }
    verified_links
}

/// Collect the subset of `present_cids` reachable from active edition roots
/// via verified surviving visible links in `verified_links`.
fn collect_reachable_recoverable_cids(
    editions: &[ActiveEdition],
    present_cids: &BTreeSet<Cid>,
    verified_links: &BTreeMap<Cid, BTreeSet<Cid>>,
) -> BTreeSet<Cid> {
    let mut reachable = BTreeSet::new();
    for ed in editions {
        if let Some(env_cid) = &ed.envelope_cid {
            let Some(env_links) = verified_links.get(env_cid) else {
                continue;
            };
            if !env_links.contains(ed.root_ref.cid()) {
                continue;
            }
            if present_cids.contains(env_cid) {
                reachable.insert(env_cid.clone());
            }
        }

        let mut queue = VecDeque::new();
        let root_cid = ed.root_ref.cid().clone();
        if verified_links.contains_key(&root_cid) {
            queue.push_back(root_cid);
        }
        while let Some(cid) = queue.pop_front() {
            if !present_cids.contains(&cid) || !reachable.insert(cid.clone()) {
                continue;
            }
            if let Some(children) = verified_links.get(&cid) {
                for child in children {
                    if !reachable.contains(child) && verified_links.contains_key(child) {
                        queue.push_back(child.clone());
                    }
                }
            }
        }
    }
    reachable
}

/// Evaluate ADR 0008 per-occurrence Merkle-path survival across `editions`
/// strictly through intact CID-verified host-visible `ObjectEnvelope::links`
/// present in `durable_union` (zero entity decoding and zero decryption keys).
///
/// Each declared `(edition_index, leaf_position)` occurrence is verified along
/// its own fixture `path_cids` from the edition's retained root (and outer
/// `AccessEnvelope`, when present) down to its leaf CID. A shared physical CID
/// remaining reachable along another path or another edition never repairs a
/// broken citation.
pub(crate) fn evaluate_occurrence_survival(
    editions: &[ActiveEdition],
    durable_union: &BTreeMap<Cid, Arc<[u8]>>,
) -> OccurrenceSurvivalReport {
    let verified_links = decode_verified_visible_links(durable_union);
    let mut report = OccurrenceSurvivalReport::default();

    for ed in editions {
        let envelope_ok = match &ed.envelope_cid {
            Some(env_cid) => verified_links
                .get(env_cid)
                .is_some_and(|links| links.contains(ed.root_ref.cid())),
            None => true,
        };

        let needs_bfs_fallback =
            envelope_ok && ed.leaf_entries.iter().any(|e| e.path_cids.is_empty());
        let fallback_reachable = if needs_bfs_fallback {
            let mut reachable = BTreeSet::new();
            let mut queue = VecDeque::new();
            let root_cid = ed.root_ref.cid().clone();
            if verified_links.contains_key(&root_cid) {
                queue.push_back(root_cid);
            }
            while let Some(cid) = queue.pop_front() {
                if !reachable.insert(cid.clone()) {
                    continue;
                }
                if let Some(children) = verified_links.get(&cid) {
                    for child in children {
                        if !reachable.contains(child) && verified_links.contains_key(child) {
                            queue.push_back(child.clone());
                        }
                    }
                }
            }
            reachable
        } else {
            BTreeSet::new()
        };

        for entry in &ed.leaf_entries {
            let survived = envelope_ok
                && if entry.path_cids.is_empty() {
                    fallback_reachable.contains(&entry.cid)
                } else {
                    verify_exact_visible_path(
                        ed.root_ref.cid(),
                        &entry.cid,
                        &entry.path_cids,
                        &verified_links,
                    )
                };

            report.total_occurrences = report.total_occurrences.saturating_add(1);
            report.pre_depart_bytes = report.pre_depart_bytes.saturating_add(entry.logical_bytes);
            if survived {
                report.surviving_occurrences = report.surviving_occurrences.saturating_add(1);
                report.verifiable_surviving_bytes = report
                    .verifiable_surviving_bytes
                    .saturating_add(entry.logical_bytes);
            } else {
                report.lost_occurrences = report.lost_occurrences.saturating_add(1);
                report
                    .lost_occurrence_keys
                    .push((ed.edition_index, entry.leaf_position));
            }
            report.occurrences.push(OccurrenceSurvivalStatus {
                edition_index: ed.edition_index,
                leaf_position: entry.leaf_position,
                cid: entry.cid.clone(),
                logical_bytes: entry.logical_bytes,
                survived,
            });
        }
    }

    report
}

/// Evaluate ADR 0008 `verifiable_surviving_bytes` across `editions` strictly
/// through intact CID-verified host-visible Merkle paths present in
/// `durable_union`.
#[cfg(test)]
pub(crate) fn compute_verifiable_surviving_bytes(
    editions: &[ActiveEdition],
    durable_union: &BTreeMap<Cid, Arc<[u8]>>,
) -> u64 {
    evaluate_occurrence_survival(editions, durable_union).verifiable_surviving_bytes
}

fn verify_exact_visible_path(
    expected_root: &Cid,
    expected_leaf: &Cid,
    path_cids: &[Cid],
    verified_links: &BTreeMap<Cid, BTreeSet<Cid>>,
) -> bool {
    if path_cids.first() != Some(expected_root) || path_cids.last() != Some(expected_leaf) {
        return false;
    }
    for (idx, cid) in path_cids.iter().enumerate() {
        let Some(links) = verified_links.get(cid) else {
            return false;
        };
        if let Some(next) = path_cids.get(idx + 1)
            && !links.contains(next)
        {
            return false;
        }
    }
    true
}

// ---------------------------------------------------------------------------
// Zero-timer LocalStore sampling wrapper
// ---------------------------------------------------------------------------

/// Thin [`LocalStore`] wrapper around [`SimLocalStore`] that triggers
/// [`Stage2Observer::on_host_flushed`] immediately after every durable
/// `flush()` with zero extra timers or `TraceLog` perturbations.
///
/// Holds a [`WeakStage2Observer`] so `SimNetwork -> HostPeerHandler ->
/// SamplingLocalStore` never forms a strong reference cycle back to
/// [`Stage2Observer`].
pub(crate) struct SamplingLocalStore {
    host_id: HostId,
    inner: SimLocalStore,
    clock: Arc<dyn Clock>,
    observer: WeakStage2Observer,
}

impl SamplingLocalStore {
    pub(crate) fn new(
        host_id: HostId,
        inner: SimLocalStore,
        clock: Arc<dyn Clock>,
        observer: WeakStage2Observer,
    ) -> Self {
        Self {
            host_id,
            inner,
            clock,
            observer,
        }
    }
}

impl LocalStore for SamplingLocalStore {
    fn get_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<Arc<[u8]>, LocalStoreError>> {
        self.inner.get_object(cid)
    }

    fn contains_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        self.inner.contains_object(cid)
    }

    fn is_object_durable<'a>(
        &'a self,
        cid: &'a Cid,
    ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        self.inner.is_object_durable(cid)
    }

    fn put_object<'a>(
        &'a self,
        cid: &'a Cid,
        bytes: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        self.inner.put_object(cid, bytes)
    }

    fn delete_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        self.inner.delete_object(cid)
    }

    fn object_size<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<u64, LocalStoreError>> {
        self.inner.object_size(cid)
    }

    fn get_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<Arc<[u8]>>, LocalStoreError>> {
        self.inner.get_metadata(namespace, key)
    }

    fn put_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
        value: Arc<[u8]>,
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        self.inner.put_metadata(namespace, key, value)
    }

    fn delete_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        self.inner.delete_metadata(namespace, key)
    }

    fn list_metadata_keys<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
    ) -> BoxFuture<'a, Result<Vec<Arc<[u8]>>, LocalStoreError>> {
        self.inner.list_metadata_keys(namespace)
    }

    fn pin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        self.inner.pin_object(cid)
    }

    fn unpin_object<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        self.inner.unpin_object(cid)
    }

    fn is_pinned<'a>(&'a self, cid: &'a Cid) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        self.inner.is_pinned(cid)
    }

    fn pinned_cids<'a>(&'a self) -> BoxFuture<'a, Result<BTreeSet<Cid>, LocalStoreError>> {
        self.inner.pinned_cids()
    }

    fn storage_usage<'a>(&'a self) -> BoxFuture<'a, Result<StorageUsage, LocalStoreError>> {
        self.inner.storage_usage()
    }

    fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), LocalStoreError>> {
        Box::pin(async move {
            let res = self.inner.flush().await;
            if res.is_ok()
                && let Some(observer) = self.observer.upgrade()
            {
                observer.on_host_flushed(self.host_id, self.clock.now().as_nanos());
            }
            res
        })
    }
}

const MAX_PLACEMENT_SEARCH_NODES: usize = 100_000;
const MAX_PLACEMENT_MEMO_ENTRIES: usize = 50_000;

/// Error returned when starting a Stage 2 permanent departure wave fails
/// ADR 0008 validity or exact placement checks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DepartureWaveError {
    /// ADR 0008 Dimension 2 rejects durability evaluation when
    /// `pre_depart_bytes == 0`.
    ZeroPreDepartBytes,
    /// Exact achievable redundancy search exhausted its node budget.
    PlacementSearch(PlacementSearchError),
}

impl fmt::Display for DepartureWaveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroPreDepartBytes => write!(
                f,
                "invalid durability scenario: pre_depart_bytes == 0 (ADR 0008 rejects zero retained bytes)"
            ),
            Self::PlacementSearch(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for DepartureWaveError {}

/// Error returned when the bounded exact departure placement solver exhausts
/// its node budget before proving a candidate redundancy target feasible or
/// infeasible (never silently downgrading `k_target`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PlacementSearchError {
    pub(crate) configured_k_target: usize,
    pub(crate) unresolved_k: usize,
    pub(crate) node_budget: usize,
}

impl fmt::Display for PlacementSearchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "could not determine exact achievable departure repair target k={} \
             (configured k_target={}): placement search exhausted budget of {} nodes",
            self.unresolved_k, self.configured_k_target, self.node_budget
        )
    }
}

impl std::error::Error for PlacementSearchError {}

/// Remaining free object capacity and mandatory pinned/reachable recoverable
/// object indices on a single surviving host.
#[derive(Clone, Debug, PartialEq, Eq)]
struct SurvivingHostPlacement {
    free_capacity: u64,
    mandatory_objects: BTreeSet<usize>,
}

/// Tri-state result of testing whether a candidate redundancy target `k` is
/// physically achievable across surviving hosts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PlacementFeasibility {
    Feasible,
    Infeasible,
    SearchExhausted,
}

/// Collect all durably present objects on `store` that are either directly
/// durably pinned or reachable from any durably pinned root via verified
/// host-visible `ObjectEnvelope::links()`. Shared objects reachable from
/// multiple pinned roots are deduplicated once per host.
fn collect_durable_mandatory_cids(store: &SimLocalStore) -> BTreeMap<Cid, u64> {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;
    let mut mandatory: BTreeMap<Cid, u64> = BTreeMap::new();
    let mut visited: BTreeSet<Cid> = BTreeSet::new();
    let mut queue: VecDeque<Cid> = VecDeque::new();

    for pin in store.durable_pinned_cids() {
        if visited.insert(pin.clone()) {
            queue.push_back(pin);
        }
    }

    while let Some(cid) = queue.pop_front() {
        let Some(raw) = store.get_durable_object(&cid) else {
            continue;
        };
        mandatory.insert(cid.clone(), raw.len() as u64);
        if let Ok(env) = verify_and_decode_envelope(&cid, &raw, &bounds, policy) {
            for child in env.links() {
                if visited.insert(child.clone()) {
                    queue.push_back(child.clone());
                }
            }
        }
    }

    mandatory
}

#[derive(Clone, Copy, Debug)]
struct ResidualItem {
    orig_idx: usize,
    size: u64,
    need: usize,
}

#[derive(Clone, Debug)]
struct ResidualHost {
    cap: u64,
    forbidden: BTreeSet<usize>,
}

struct SearchContext {
    items: Vec<ResidualItem>,
    type_forbidden: Vec<Vec<bool>>,
    type_has_forbidden_from: Vec<Vec<bool>>,
    suffix_bytes: Vec<u128>,
    suffix_gcd: Vec<u64>,
    min_item_size: u64,
}

fn gcd_u64(mut a: u64, mut b: u64) -> u64 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

/// Computes the exact maximum redundancy `k <= min(configured_k_target, hosts.len())`
/// such that `k` indivisible copies of every recoverable object in `object_sizes`
/// can be placed across distinct surviving hosts while honoring each host's
/// mandatory pinned/reachable placements and remaining free capacity.
///
/// Returns `Err(PlacementSearchError)` if the bounded exact search exhausts its
/// node budget before proving a candidate `k` feasible or infeasible — never
/// silently lowering `k_target` on exhaustion.
#[cfg(test)]
fn max_achievable_redundancy(
    configured_k_target: usize,
    object_sizes: &[u64],
    hosts: &[SurvivingHostPlacement],
) -> Result<usize, PlacementSearchError> {
    max_achievable_redundancy_with_budget(
        configured_k_target,
        object_sizes,
        hosts,
        MAX_PLACEMENT_SEARCH_NODES,
    )
}

fn max_achievable_redundancy_with_budget(
    configured_k_target: usize,
    object_sizes: &[u64],
    hosts: &[SurvivingHostPlacement],
    node_budget: usize,
) -> Result<usize, PlacementSearchError> {
    let surviving_count = hosts.len();
    let max_k = configured_k_target.min(surviving_count);
    if max_k == 0 || object_sizes.is_empty() {
        return Ok(max_k);
    }

    if object_sizes.iter().all(|&s| s == 0) {
        return Ok(max_k);
    }

    for k in (1..=max_k).rev() {
        match check_k_feasibility(k, object_sizes, hosts, node_budget) {
            PlacementFeasibility::Feasible => return Ok(k),
            PlacementFeasibility::Infeasible => continue,
            PlacementFeasibility::SearchExhausted => {
                return Err(PlacementSearchError {
                    configured_k_target,
                    unresolved_k: k,
                    node_budget,
                });
            }
        }
    }
    Ok(0)
}

fn max_count_from_prefix(pref: &[u128], r: usize, cap: u64) -> usize {
    let cap_u128 = u128::from(cap);
    let mut lo = 0usize;
    let mut hi = r;
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        if pref[r] - pref[r - mid] <= cap_u128 {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    lo
}

fn group_sorted_bins_descending(vals: &[(u64, usize)]) -> Vec<((u64, usize), usize)> {
    let mut groups: Vec<((u64, usize), usize)> = Vec::new();
    for &v in vals {
        if let Some(last) = groups.last_mut()
            && last.0 == v
        {
            last.1 += 1;
        } else {
            groups.push((v, 1));
        }
    }
    groups
}

fn try_greedy_placement(ctx: &SearchContext, bins: &[(u64, usize)], mode: u8) -> bool {
    let mut rem: Vec<(u64, usize)> = bins.to_vec();
    let mut item_order: Vec<usize> = (0..ctx.items.len()).collect();
    if mode == 3 {
        let slack: Vec<usize> = ctx
            .items
            .iter()
            .enumerate()
            .map(|(j, it)| {
                let elig = bins
                    .iter()
                    .filter(|&&(cap, tid)| cap >= it.size && !ctx.type_forbidden[tid][j])
                    .count();
                elig.saturating_sub(it.need)
            })
            .collect();
        item_order.sort_unstable_by(|&a, &b| {
            slack[a]
                .cmp(&slack[b])
                .then_with(|| ctx.items[b].size.cmp(&ctx.items[a].size))
                .then_with(|| ctx.items[b].need.cmp(&ctx.items[a].need))
                .then_with(|| a.cmp(&b))
        });
    }

    for item_idx in item_order {
        let it = ctx.items[item_idx];
        let s = it.size;
        let need = it.need;
        match mode {
            // Worst-Fit Decreasing: pick the `need` allowed bins with largest remaining capacity.
            0 => {
                let mut eligible: Vec<(u64, usize)> = rem
                    .iter()
                    .enumerate()
                    .filter_map(|(h_idx, &(cap, tid))| {
                        (cap >= s && !ctx.type_forbidden[tid][item_idx]).then_some((cap, h_idx))
                    })
                    .collect();
                if eligible.len() < need {
                    return false;
                }
                eligible.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
                for &(_, h_idx) in eligible.iter().take(need) {
                    rem[h_idx].0 -= s;
                }
            }
            // Best-Fit Decreasing / Most-Constrained Best-Fit: pick the `need` allowed bins
            // with smallest remaining capacity >= s.
            1 | 3 => {
                let mut eligible: Vec<(u64, usize)> = rem
                    .iter()
                    .enumerate()
                    .filter_map(|(h_idx, &(cap, tid))| {
                        (cap >= s && !ctx.type_forbidden[tid][item_idx]).then_some((cap, h_idx))
                    })
                    .collect();
                if eligible.len() < need {
                    return false;
                }
                eligible.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
                for &(_, h_idx) in eligible.iter().take(need) {
                    rem[h_idx].0 -= s;
                }
            }
            // First-Fit Decreasing: keep initial descending bin order, pick first `need` fitting allowed bins.
            _ => {
                let mut picked = 0usize;
                for &mut (ref mut cap, tid) in &mut rem {
                    if *cap >= s && !ctx.type_forbidden[tid][item_idx] {
                        *cap -= s;
                        picked += 1;
                        if picked == need {
                            break;
                        }
                    }
                }
                if picked < need {
                    return false;
                }
            }
        }
    }
    true
}

fn check_k_feasibility(
    k: usize,
    object_sizes: &[u64],
    hosts: &[SurvivingHostPlacement],
    node_budget: usize,
) -> PlacementFeasibility {
    let mut items: Vec<ResidualItem> = Vec::new();
    let mut active_orig: BTreeSet<usize> = BTreeSet::new();

    for (orig_idx, &size) in object_sizes.iter().enumerate() {
        if size == 0 {
            continue;
        }
        let mandatory_count = hosts
            .iter()
            .filter(|h| h.mandatory_objects.contains(&orig_idx))
            .count();
        let need = k.saturating_sub(mandatory_count);
        if need > 0 {
            items.push(ResidualItem {
                orig_idx,
                size,
                need,
            });
            active_orig.insert(orig_idx);
        }
    }

    if items.is_empty() {
        return PlacementFeasibility::Feasible;
    }

    let mut res_hosts: Vec<ResidualHost> = hosts
        .iter()
        .map(|h| ResidualHost {
            cap: h.free_capacity,
            forbidden: h
                .mandatory_objects
                .iter()
                .copied()
                .filter(|idx| active_orig.contains(idx))
                .collect(),
        })
        .collect();

    // Equivalence-preserving fixpoint reductions:
    // 1. Drop satisfied items and hosts unable to hold any remaining item.
    // 2. Forced-placement unit propagation: when an item has exactly `need`
    //    eligible hosts, every eligible host must take it.
    // 3. Full-host reduction: any host with capacity >= sum of all active items
    //    it is allowed to hold can optimally take one copy of each of them.
    loop {
        items.retain(|it| it.need > 0);
        if items.is_empty() {
            return PlacementFeasibility::Feasible;
        }
        let min_size = items.iter().map(|it| it.size).min().unwrap_or(u64::MAX);
        res_hosts.retain(|h| {
            h.cap >= min_size && items.iter().any(|it| !h.forbidden.contains(&it.orig_idx))
        });

        let mut changed = false;

        // Per-item eligibility check and forced-placement propagation.
        for it in &mut items {
            if it.need == 0 {
                continue;
            }
            let eligible: Vec<usize> = res_hosts
                .iter()
                .enumerate()
                .filter_map(|(h_idx, h)| {
                    (h.cap >= it.size && !h.forbidden.contains(&it.orig_idx)).then_some(h_idx)
                })
                .collect();
            if eligible.len() < it.need {
                return PlacementFeasibility::Infeasible;
            }
            if eligible.len() == it.need {
                for h_idx in eligible {
                    res_hosts[h_idx].cap -= it.size;
                }
                it.need = 0;
                changed = true;
                break;
            }
        }
        if changed {
            continue;
        }

        // Full-host reduction.
        let mut full_host_idx = None;
        for (h_idx, h) in res_hosts.iter().enumerate() {
            let sum_allowed: u128 = items
                .iter()
                .filter(|it| !h.forbidden.contains(&it.orig_idx))
                .map(|it| u128::from(it.size))
                .sum();
            if u128::from(h.cap) >= sum_allowed {
                full_host_idx = Some(h_idx);
                break;
            }
        }
        if let Some(h_idx) = full_host_idx {
            let host = res_hosts.swap_remove(h_idx);
            for it in &mut items {
                if !host.forbidden.contains(&it.orig_idx) {
                    it.need = it.need.saturating_sub(1);
                }
            }
            continue;
        }

        break;
    }

    // Order residual items by descending size, descending need, and ascending
    // eligible host count (most constrained first).
    let elig_counts: BTreeMap<usize, usize> = items
        .iter()
        .map(|it| {
            let c = res_hosts
                .iter()
                .filter(|h| h.cap >= it.size && !h.forbidden.contains(&it.orig_idx))
                .count();
            (it.orig_idx, c)
        })
        .collect();
    items.sort_unstable_by(|a, b| {
        b.size
            .cmp(&a.size)
            .then_with(|| b.need.cmp(&a.need))
            .then_with(|| elig_counts[&a.orig_idx].cmp(&elig_counts[&b.orig_idx]))
            .then_with(|| a.orig_idx.cmp(&b.orig_idx))
    });

    // Intern host forbidden masks; type 0 is reserved for unconstrained hosts.
    let n = items.len();
    let mut type_forbidden: Vec<Vec<bool>> = vec![vec![false; n]];
    let mut type_intern: BTreeMap<Vec<bool>, usize> = BTreeMap::new();
    type_intern.insert(vec![false; n], 0);

    let mut bins: Vec<(u64, usize)> = Vec::with_capacity(res_hosts.len());
    for h in &res_hosts {
        let mask: Vec<bool> = items
            .iter()
            .map(|it| h.forbidden.contains(&it.orig_idx))
            .collect();
        let tid = if let Some(&existing) = type_intern.get(&mask) {
            existing
        } else {
            let next = type_forbidden.len();
            type_forbidden.push(mask.clone());
            type_intern.insert(mask, next);
            next
        };
        bins.push((h.cap, tid));
    }
    bins.sort_unstable_by(|a, b| b.cmp(a));

    let type_has_forbidden_from: Vec<Vec<bool>> = type_forbidden
        .iter()
        .map(|mask| {
            let mut suffix = vec![false; n + 1];
            for idx in (0..n).rev() {
                suffix[idx] = mask[idx] || suffix[idx + 1];
            }
            suffix
        })
        .collect();

    let mut suffix_bytes = vec![0u128; n + 1];
    let mut suffix_gcd = vec![0u64; n + 1];
    for idx in (0..n).rev() {
        let it = items[idx];
        suffix_bytes[idx] =
            suffix_bytes[idx + 1] + (it.need as u128).saturating_mul(u128::from(it.size));
        suffix_gcd[idx] = if idx + 1 == n {
            it.size
        } else {
            gcd_u64(it.size, suffix_gcd[idx + 1])
        };
    }

    // Necessary GCD-rounded total capacity bound.
    let g_all = suffix_gcd[0];
    let usable_total: u128 = bins
        .iter()
        .map(|&(cap, _)| u128::from(if g_all > 1 { cap - (cap % g_all) } else { cap }))
        .sum();
    if usable_total < suffix_bytes[0] {
        return PlacementFeasibility::Infeasible;
    }

    // Necessary per-prefix object-count and byte-capacity bounds over grouped
    // `(capacity, host_type)` pairs.
    let bin_groups = group_sorted_bins_descending(&bins);
    let mut allowed_pref: Vec<Vec<u128>> = vec![vec![0u128]; type_forbidden.len()];
    let mut req_slots = 0usize;
    let mut req_bytes = 0u128;
    for r in 1..=n {
        let it = items[r - 1];
        req_slots = req_slots.saturating_add(it.need);
        req_bytes = req_bytes.saturating_add((it.need as u128).saturating_mul(u128::from(it.size)));
        for (tid, mask) in type_forbidden.iter().enumerate() {
            if !mask[r - 1] {
                let last = *allowed_pref[tid].last().expect("non-empty prefix");
                allowed_pref[tid].push(last + u128::from(it.size));
            }
        }

        let mut max_slots = 0usize;
        let mut max_bytes = 0u128;
        for &((cap, tid), mult) in &bin_groups {
            let p = &allowed_pref[tid];
            let allowed_len = p.len() - 1;
            let c = max_count_from_prefix(p, allowed_len, cap);
            if c == 0 {
                continue;
            }
            max_slots = max_slots.saturating_add(c.saturating_mul(mult));
            let host_bytes = u128::from(cap).min(p[c]);
            max_bytes = max_bytes.saturating_add(host_bytes.saturating_mul(mult as u128));
        }
        if max_slots < req_slots || max_bytes < req_bytes {
            return PlacementFeasibility::Infeasible;
        }
    }

    let ctx = SearchContext {
        min_item_size: items[n - 1].size,
        items,
        type_forbidden,
        type_has_forbidden_from,
        suffix_bytes,
        suffix_gcd,
    };

    // Fast constructive witness check via four deterministic heuristics.
    for mode in 0..4u8 {
        if try_greedy_placement(&ctx, &bins, mode) {
            return PlacementFeasibility::Feasible;
        }
    }

    // Exact symmetry-broken branch-and-bound over remaining `(capacity, host_type)`
    // multisets, preserving `SearchExhausted` distinctly from `Infeasible`.
    let mut failed_memo: BTreeSet<(usize, Vec<(u64, usize)>)> = BTreeSet::new();
    let mut nodes_left = node_budget;
    search_distinct_placement(0, bins, &ctx, &mut failed_memo, &mut nodes_left)
}

fn search_distinct_placement(
    idx: usize,
    bins: Vec<(u64, usize)>,
    ctx: &SearchContext,
    failed_memo: &mut BTreeSet<(usize, Vec<(u64, usize)>)>,
    nodes_left: &mut usize,
) -> PlacementFeasibility {
    let n = ctx.items.len();
    if idx == n {
        return PlacementFeasibility::Feasible;
    }
    if *nodes_left == 0 {
        return PlacementFeasibility::SearchExhausted;
    }
    *nodes_left -= 1;

    let it = ctx.items[idx];
    let s = it.size;
    let need = it.need;

    let mut eligible: Vec<(u64, usize)> = Vec::new();
    let mut ineligible: Vec<(u64, usize)> = Vec::new();
    for &(cap, tid) in &bins {
        if cap >= s && !ctx.type_forbidden[tid][idx] {
            eligible.push((cap, tid));
        } else {
            ineligible.push((cap, tid));
        }
    }

    if eligible.len() < need {
        return PlacementFeasibility::Infeasible;
    }
    if idx + 1 == n {
        return PlacementFeasibility::Feasible;
    }

    // Exact GCD-rounded total residual capacity bound.
    let g = ctx.suffix_gcd[idx];
    let rem_cap_usable: u128 = bins
        .iter()
        .map(|&(cap, _)| u128::from(if g > 1 { cap - (cap % g) } else { cap }))
        .sum();
    if rem_cap_usable < ctx.suffix_bytes[idx] {
        return PlacementFeasibility::Infeasible;
    }

    // Same-size object run bound honoring per-host forbidden masks.
    let mut group_end = idx + 1;
    while group_end < n && ctx.items[group_end].size == s {
        group_end += 1;
    }
    let total_need_s: usize = ctx.items[idx..group_end]
        .iter()
        .map(|item| item.need)
        .fold(0usize, usize::saturating_add);
    let slots_for_s: usize = bins
        .iter()
        .take_while(|&&(cap, _)| cap >= s)
        .map(|&(cap, tid)| {
            let allowed_q = (idx..group_end)
                .filter(|&j| !ctx.type_forbidden[tid][j])
                .count();
            ((cap / s) as usize).min(allowed_q)
        })
        .fold(0usize, usize::saturating_add);
    if slots_for_s < total_need_s {
        return PlacementFeasibility::Infeasible;
    }

    let memo_key = (idx, bins);
    if failed_memo.contains(&memo_key) {
        return PlacementFeasibility::Infeasible;
    }

    let groups = group_sorted_bins_descending(&eligible);
    let mut suffix_avail = vec![0usize; groups.len() + 1];
    for g_idx in (0..groups.len()).rev() {
        suffix_avail[g_idx] = suffix_avail[g_idx + 1] + groups[g_idx].1;
    }

    let mut takes = vec![0usize; groups.len()];
    #[allow(clippy::too_many_arguments)]
    fn branch_groups(
        g_idx: usize,
        remaining_need: usize,
        groups: &[((u64, usize), usize)],
        suffix_avail: &[usize],
        takes: &mut [usize],
        ineligible: &[(u64, usize)],
        s: u64,
        idx: usize,
        ctx: &SearchContext,
        failed_memo: &mut BTreeSet<(usize, Vec<(u64, usize)>)>,
        nodes_left: &mut usize,
    ) -> PlacementFeasibility {
        if remaining_need == 0 || g_idx == groups.len() {
            debug_assert_eq!(remaining_need, 0);
            let next_idx = idx + 1;
            let min_future_size = ctx.min_item_size;
            let mut next_bins = Vec::with_capacity(ineligible.len() + suffix_avail[0]);
            for (i, &((cap, tid), mult)) in groups.iter().enumerate() {
                let take = if i < g_idx { takes[i] } else { 0 };
                let next_tid = if ctx.type_has_forbidden_from[tid][next_idx] {
                    tid
                } else {
                    0
                };
                let reduced = cap - s;
                if reduced >= min_future_size {
                    for _ in 0..take {
                        next_bins.push((reduced, next_tid));
                    }
                }
                if cap >= min_future_size {
                    for _ in 0..(mult - take) {
                        next_bins.push((cap, next_tid));
                    }
                }
            }
            for &(cap, tid) in ineligible {
                if cap >= min_future_size {
                    let next_tid = if ctx.type_has_forbidden_from[tid][next_idx] {
                        tid
                    } else {
                        0
                    };
                    next_bins.push((cap, next_tid));
                }
            }
            next_bins.sort_unstable_by(|a, b| b.cmp(a));
            return search_distinct_placement(next_idx, next_bins, ctx, failed_memo, nodes_left);
        }

        let mult = groups[g_idx].1;
        let max_take = remaining_need.min(mult);
        let min_take = remaining_need.saturating_sub(suffix_avail[g_idx + 1]);
        for take in (min_take..=max_take).rev() {
            takes[g_idx] = take;
            match branch_groups(
                g_idx + 1,
                remaining_need - take,
                groups,
                suffix_avail,
                takes,
                ineligible,
                s,
                idx,
                ctx,
                failed_memo,
                nodes_left,
            ) {
                PlacementFeasibility::Feasible => return PlacementFeasibility::Feasible,
                PlacementFeasibility::SearchExhausted => {
                    return PlacementFeasibility::SearchExhausted;
                }
                PlacementFeasibility::Infeasible => {}
            }
        }
        takes[g_idx] = 0;
        PlacementFeasibility::Infeasible
    }

    let result = branch_groups(
        0,
        need,
        &groups,
        &suffix_avail,
        &mut takes,
        &ineligible,
        s,
        idx,
        ctx,
        failed_memo,
        nodes_left,
    );
    if result == PlacementFeasibility::Infeasible && failed_memo.len() < MAX_PLACEMENT_MEMO_ENTRIES
    {
        failed_memo.insert(memo_key);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unpinned_hosts(caps: &[u64]) -> Vec<SurvivingHostPlacement> {
        caps.iter()
            .map(|&free_capacity| SurvivingHostPlacement {
                free_capacity,
                mandatory_objects: BTreeSet::new(),
            })
            .collect()
    }

    #[test]
    fn max_achievable_redundancy_rejects_fragmented_impossible_targets() {
        // Fragmented-budget case: 3 distinct 4096-byte leaves plus a small root
        // (~250 B), two full holders and two 7000-byte hosts. Aggregate capacity
        // and individual-fit both permit k=3, yet each 7000-byte host holds at
        // most one leaf, so at most 8 leaf replicas fit instead of 9 -> k=2.
        let objects = [4130, 4130, 4130, 250];
        let hosts = unpinned_hosts(&[1_048_576, 1_048_576, 7000, 7000]);
        assert_eq!(max_achievable_redundancy(3, &objects, &hosts), Ok(2));

        // When one small host can hold two leaves + root (9000 B) and the other
        // holds the third leaf (5000 B), k=3 IS physically achievable.
        let feasible_hosts = unpinned_hosts(&[1_048_576, 1_048_576, 9000, 5000]);
        assert_eq!(
            max_achievable_redundancy(3, &objects, &feasible_hosts),
            Ok(3)
        );
    }

    #[test]
    fn max_achievable_redundancy_handles_non_prefix_bin_packing_and_distinct_host_copies() {
        // Every prefix count and byte bound passes for [5, 5, 4, 4, 4] into
        // [8, 8, 8] (total 22 <= 24), yet the two 5s occupy two bins that can
        // fit no 4s, leaving all three 4s for one 8-byte bin -> impossible.
        assert_eq!(
            max_achievable_redundancy(1, &[5, 5, 4, 4, 4], &unpinned_hosts(&[8, 8, 8])),
            Ok(0)
        );

        // Feasible tight packing [7,4,2], [5,5,3], [4,4,3,2] into three 13-byte
        // bins where greedy heuristics fail and exact DFS proves feasibility.
        let hard_sizes = [7, 5, 5, 4, 4, 4, 3, 3, 2, 2];
        let hard_hosts = unpinned_hosts(&[13, 13, 13]);
        assert_eq!(
            max_achievable_redundancy(1, &hard_sizes, &hard_hosts),
            Ok(1)
        );

        // Distinct-host constraint: three 5-byte objects on three 10-byte hosts
        // can achieve k=2 ({A,B}, {A,C}, {B,C}) but not k=3 (at most 6 slots < 9).
        assert_eq!(
            max_achievable_redundancy(3, &[5, 5, 5], &unpinned_hosts(&[10, 10, 10])),
            Ok(2)
        );

        // One 15-byte full host + two 5-byte hosts can hold k=1 full copy plus
        // only 2 of 3 objects for the second copy -> effective k=1, not 2.
        assert_eq!(
            max_achievable_redundancy(2, &[5, 5, 5], &unpinned_hosts(&[15, 5, 5])),
            Ok(1)
        );
    }

    #[test]
    fn max_achievable_redundancy_preserves_mandatory_pinned_placements() {
        // Depth-0 retained-edition case: old leaf (obj 0) is pinned on hosts
        // 0, 1, 2; new leaf (obj 1) is pinned on host 0; hosts 1 and 2 have
        // remaining free capacity < 4130 after their mandatory pinned old leaf.
        // Only host 0 can hold obj 1 -> effective k_target is 1, never 2.
        let objects = [4130, 4130];
        let hosts = vec![
            SurvivingHostPlacement {
                free_capacity: 1_000_000,
                mandatory_objects: BTreeSet::from([0, 1]),
            },
            SurvivingHostPlacement {
                free_capacity: 2_800,
                mandatory_objects: BTreeSet::from([0]),
            },
            SurvivingHostPlacement {
                free_capacity: 2_800,
                mandatory_objects: BTreeSet::from([0]),
            },
        ];
        assert_eq!(max_achievable_redundancy(2, &objects, &hosts), Ok(1));

        // Distinct-host prohibition for mandatory copies: host 0 already holds
        // mandatory obj 0 (size 5) with 5 free bytes; host 1 holds nothing with
        // 5 free bytes. Placing a second copy of obj 0 on host 0 is forbidden,
        // so obj 0 consumes host 1's 5 bytes, leaving no second slot for obj 1.
        let pair_hosts_impossible = vec![
            SurvivingHostPlacement {
                free_capacity: 5,
                mandatory_objects: BTreeSet::from([0]),
            },
            SurvivingHostPlacement {
                free_capacity: 5,
                mandatory_objects: BTreeSet::new(),
            },
        ];
        assert_eq!(
            max_achievable_redundancy(2, &[5, 5], &pair_hosts_impossible),
            Ok(1)
        );

        // Giving host 1 10 free bytes allows obj 0 -> host 1 and obj 1 -> {0, 1}.
        let pair_hosts_feasible = vec![
            SurvivingHostPlacement {
                free_capacity: 5,
                mandatory_objects: BTreeSet::from([0]),
            },
            SurvivingHostPlacement {
                free_capacity: 10,
                mandatory_objects: BTreeSet::new(),
            },
        ];
        assert_eq!(
            max_achievable_redundancy(2, &[5, 5], &pair_hosts_feasible),
            Ok(2)
        );

        // Cyclic distinct-host placement: each host pins a different object and
        // has room for one extra object -> k=2 achievable via cyclic rotation,
        // k=3 impossible.
        let cyclic_hosts = vec![
            SurvivingHostPlacement {
                free_capacity: 5,
                mandatory_objects: BTreeSet::from([0]),
            },
            SurvivingHostPlacement {
                free_capacity: 5,
                mandatory_objects: BTreeSet::from([1]),
            },
            SurvivingHostPlacement {
                free_capacity: 5,
                mandatory_objects: BTreeSet::from([2]),
            },
        ];
        assert_eq!(
            max_achievable_redundancy(3, &[5, 5, 5], &cyclic_hosts),
            Ok(2)
        );
    }

    #[test]
    fn max_achievable_redundancy_handles_parity_case_and_errors_on_search_exhaustion() {
        // 1. Concrete feasible residual k=1 parity case: B = 262_144, capacities
        // [48B - 2, 22B + 1], objects [2B + 1], [B + 2^i for i=1..=17], and 50
        // objects of size B. GCD rounding proves the impossible branch immediately
        // and recovers the exact target Ok(1), never silently downgrading to 0.
        let b: u64 = 262_144;
        let parity_caps = unpinned_hosts(&[48 * b - 2, 22 * b + 1]);
        let mut parity_objects = Vec::with_capacity(68);
        parity_objects.push(2 * b + 1);
        for i in 1..=17u32 {
            parity_objects.push(b + (1u64 << i));
        }
        parity_objects.extend(std::iter::repeat_n(b, 50));
        assert_eq!(
            max_achievable_redundancy(1, &parity_objects, &parity_caps),
            Ok(1)
        );
        // Under a 1-node search budget that cannot reach the feasible branch,
        // the solver must return Err(PlacementSearchError), never Ok(0).
        assert_eq!(
            max_achievable_redundancy_with_budget(1, &parity_objects, &parity_caps, 1),
            Err(PlacementSearchError {
                configured_k_target: 1,
                unresolved_k: 1,
                node_budget: 1,
            })
        );

        // 2. Feasible residual k=1 instance that exhausts the full production
        // search budget (MAX_PLACEMENT_SEARCH_NODES = 100_000):
        // B = 1_048_576, capacities [50B - 4, 21B + 2], objects [2B + 1],
        // [B + 2^i for i=2..=19], 50 objects of size B, and a single 1-byte
        // object (forcing suffix_gcd == 1 across all 18 powers of two).
        // Exact witness:
        //   Bin 0 (50B - 4): all 18 (B + 2^i) items (19B - 4) + 31 * B = 50B - 4.
        //   Bin 1 (21B + 2): (2B + 1) + 19 * B + 1 = 21B + 2.
        // Putting (2B + 1) on Bin 0 first creates an impossible mod-4 branch
        // with 2^18 = 262,144 > 100,000 distinct states. Must error explicitly
        // instead of silently downgrading k_target to 0.
        let big_b: u64 = 1_048_576;
        let exhaust_caps = unpinned_hosts(&[50 * big_b - 4, 21 * big_b + 2]);
        let mut exhaust_objects = Vec::with_capacity(70);
        exhaust_objects.push(2 * big_b + 1);
        let mut pow_sum: u64 = 0;
        for i in 2..=19u32 {
            let v = big_b + (1u64 << i);
            pow_sum += v;
            exhaust_objects.push(v);
        }
        exhaust_objects.extend(std::iter::repeat_n(big_b, 50));
        exhaust_objects.push(1);
        // Verify exact feasible witness sums before invoking solver.
        assert_eq!(pow_sum + 31 * big_b, 50 * big_b - 4);
        assert_eq!((2 * big_b + 1) + 19 * big_b + 1, 21 * big_b + 2);

        assert_eq!(
            max_achievable_redundancy(1, &exhaust_objects, &exhaust_caps),
            Err(PlacementSearchError {
                configured_k_target: 1,
                unresolved_k: 1,
                node_budget: MAX_PLACEMENT_SEARCH_NODES,
            })
        );
    }

    #[test]
    fn durable_storage_timeline_integrate_range_clips_post_grace_subwindows_exactly() {
        let samples = vec![
            DurableStorageSample {
                at_ns: 0,
                total_honest_durable_bytes: 100,
                total_honest_durable_object_bytes: 100,
                total_honest_durable_metadata_bytes: 0,
                surviving_honest_hosts: 2,
                u_corpus_bytes: 50,
            },
            DurableStorageSample {
                at_ns: 1_000,
                total_honest_durable_bytes: 150,
                total_honest_durable_object_bytes: 150,
                total_honest_durable_metadata_bytes: 0,
                surviving_honest_hosts: 2,
                u_corpus_bytes: 75,
            },
            DurableStorageSample {
                at_ns: 3_000,
                total_honest_durable_bytes: 120,
                total_honest_durable_object_bytes: 120,
                total_honest_durable_metadata_bytes: 0,
                surviving_honest_hosts: 2,
                u_corpus_bytes: 50,
            },
        ];
        let tl = DurableStorageTimeline::from_samples(500, 5_000, samples);
        assert_eq!(
            tl.integrate_range(500, 5_000),
            (tl.window_durable_byte_ns, tl.window_u_corpus_byte_ns)
        );
        // Exact post-grace window [3_000, 5_000] (2_000 ns at 120 B durable / 50 B corpus).
        assert_eq!(tl.integrate_range(3_000, 5_000), (240_000, 100_000));
        // Sub-window starting inside a piecewise-constant segment [2_000, 4_000].
        assert_eq!(
            tl.integrate_range(2_000, 4_000),
            (150 * 1_000 + 120 * 1_000, 75 * 1_000 + 50 * 1_000)
        );
        // Empty / past-end ranges return (0, 0).
        assert_eq!(tl.integrate_range(5_000, 5_000), (0, 0));
        assert_eq!(tl.integrate_range(6_000, 5_000), (0, 0));
    }
}
