//! Stage 2 continuous durable-storage sampling, `U_corpus` accounting,
//! control-vs.-payload wire telemetry, edit-propagation tracking, and
//! post-departure replica timelines (ADR 0008).
//!
//! All timestamps, byte counts, and time-weighted integrals use exact integer
//! arithmetic (`u64` / `u128`) and observe `LocalStore::flush()` via a thin
//! zero-timer wrapper ([`SamplingLocalStore`]) with zero `TraceLog`
//! perturbation.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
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

impl DurableStorageTimeline {
    /// Compute exact piecewise-constant `[t_warm, t_end]` integrals from
    /// sorted `samples`.
    #[must_use]
    pub fn from_samples(t_warm_ns: u64, t_end_ns: u64, samples: Vec<DurableStorageSample>) -> Self {
        let mut durable_byte_ns: u128 = 0;
        let mut u_corpus_byte_ns: u128 = 0;

        if !samples.is_empty() && t_end_ns > t_warm_ns {
            for idx in 0..samples.len() {
                let s = &samples[idx];
                let next_at = samples.get(idx + 1).map_or(t_end_ns, |n| n.at_ns);
                let seg_start = s.at_ns.max(t_warm_ns);
                let seg_end = next_at.min(t_end_ns);
                if seg_end > seg_start {
                    let dt = u128::from(seg_end - seg_start);
                    durable_byte_ns = durable_byte_ns.saturating_add(
                        u128::from(s.total_honest_durable_bytes).saturating_mul(dt),
                    );
                    u_corpus_byte_ns = u_corpus_byte_ns
                        .saturating_add(u128::from(s.u_corpus_bytes).saturating_mul(dt));
                }
            }
        }

        let u_corpus_at_warm_bytes = samples
            .iter()
            .rev()
            .find(|s| s.at_ns <= t_warm_ns)
            .or_else(|| samples.first())
            .map_or(0, |s| s.u_corpus_bytes);
        let u_corpus_at_end_bytes = samples.last().map_or(0, |s| s.u_corpus_bytes);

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
    pub permanently_lost_objects: u64,
    pub recoverable_objects: u64,
    pub unrestored_objects_at_deadline: u64,
    pub t_safe_k2_ns: Option<u64>,
    pub time_below_k2_ns: Option<u64>,
    pub t_restored_ns: Option<u64>,
    pub recovery_time_ns: Option<u64>,
    pub recovery_completed: bool,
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
    pub community_total_wire: WireByteSplit,
    pub replication: ReplicationConvergenceTelemetry,
    pub departures: Vec<DepartureRepairTelemetry>,
    pub edits: Vec<EditWindowTelemetry>,
    pub edition_retirements: Vec<EditionRetirementTelemetry>,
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
    total_tracked_objects: u64,
    recoverable_cids: BTreeSet<Cid>,
    permanently_lost_objects: u64,
    last_replica_counts: BTreeMap<Cid, usize>,
    t_safe_k2_ns: Option<u64>,
    t_restored_ns: Option<u64>,
    replica_timeline: Vec<ReplicaTimelinePoint>,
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
    // Expected pinned CIDs per honest host (updated on new edits & intentional retirements)
    expected_pinned_cids: BTreeMap<HostId, BTreeSet<Cid>>,
    expected_pinned_objects: BTreeMap<HostId, BTreeSet<Cid>>,
    // Pre-departure safety invariant tallies for hosts that permanently depart before t_end
    departed_corrupt_accepted: u64,
    departed_budget_violations: u64,
    departed_pinned_evictions: u64,
    departed_max_durable_bytes: u64,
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

    fn count_durable_replicas_locked(&self, cids: &BTreeSet<Cid>) -> BTreeMap<Cid, usize> {
        let mut counts: BTreeMap<Cid, usize> = cids.iter().map(|c| (c.clone(), 0usize)).collect();
        for (&host_id, store) in &self.honest_stores {
            if self.departed_hosts.contains(&host_id) {
                continue;
            }
            for (cid, count) in &mut counts {
                if store.contains_durable_object(cid) {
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
            if counts.values().all(|&c| c >= edit.k_target) {
                newly_converged.push(idx);
                needs_wire = true;
            }
        }
        let mut signals = Vec::new();
        if needs_wire {
            let now_wire = self.snapshot_community_wire_locked();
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

    fn compute_effective_departure_k_target_locked(
        &self,
        configured_k_target: usize,
        recoverable_cids: &BTreeSet<Cid>,
    ) -> usize {
        let mut surviving_avail_budgets: Vec<u64> = Vec::new();
        let mut object_sizes: BTreeMap<Cid, u64> = BTreeMap::new();

        for (&host_id, store) in &self.honest_stores {
            if self.departed_hosts.contains(&host_id) {
                continue;
            }
            let usage = store.usage_snapshot();
            // Any durably pinned object outside `recoverable_cids` (for example,
            // a retired edition still pinned on a subset of hosts) cannot be
            // evicted without violating `pinned_eviction_count == 0`.
            let extra_pinned_bytes: u64 = store
                .durable_pinned_cids()
                .iter()
                .filter(|cid| !recoverable_cids.contains(*cid))
                .filter_map(|cid| store.get_durable_object(cid).map(|raw| raw.len() as u64))
                .fold(0u64, u64::saturating_add);
            let avail_for_objects = usage
                .budget_bytes
                .saturating_sub(usage.durable_metadata_bytes)
                .saturating_sub(extra_pinned_bytes);
            surviving_avail_budgets.push(avail_for_objects);

            for cid in recoverable_cids {
                if !object_sizes.contains_key(cid)
                    && let Some(raw) = store.get_durable_object(cid)
                {
                    object_sizes.insert(cid.clone(), raw.len() as u64);
                }
            }
        }

        let sizes: Vec<u64> = object_sizes.values().copied().collect();
        max_achievable_redundancy(configured_k_target, &sizes, &surviving_avail_budgets)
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
            let recoverable = self.departures[idx].recoverable_cids.clone();
            let k_target = self.departures[idx].k_target;
            let counts = self.count_durable_replicas_locked(&recoverable);

            let mut below_k2 = 0u64;
            let mut below_k_target = 0u64;
            let mut min_replicas = u64::MAX;
            let mut non_departure_drop_below_k2 = false;
            let mut non_departure_drop_below_k_target = false;

            {
                let prev_counts = &self.departures[idx].last_replica_counts;
                for (cid, &count) in &counts {
                    if count < 2 {
                        below_k2 = below_k2.saturating_add(1);
                    }
                    if count < k_target {
                        below_k_target = below_k_target.saturating_add(1);
                    }
                    min_replicas = min_replicas.min(count as u64);

                    if !is_departure_event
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
            }
            if recoverable.is_empty() {
                min_replicas = 0;
            }

            let dep = &mut self.departures[idx];
            if !recoverable.is_empty() {
                if non_departure_drop_below_k2 {
                    dep.t_safe_k2_ns = None;
                } else if below_k2 == 0 && dep.t_safe_k2_ns.is_none() {
                    dep.t_safe_k2_ns = Some(at_ns);
                }

                if non_departure_drop_below_k_target {
                    dep.t_restored_ns = None;
                } else if below_k_target == 0 && dep.t_restored_ns.is_none() {
                    dep.t_restored_ns = Some(at_ns);
                }
            }
            dep.last_replica_counts = counts;

            let point = ReplicaTimelinePoint {
                at_ns,
                surviving_honest_hosts: surviving,
                total_tracked_objects: dep.total_tracked_objects,
                recoverable_objects: recoverable.len() as u64,
                lost_objects: dep.permanently_lost_objects,
                objects_below_k2: below_k2,
                objects_below_k_target: below_k_target,
                min_recoverable_replicas: min_replicas,
            };

            let changed = dep.replica_timeline.last().is_none_or(|prev| {
                prev.surviving_honest_hosts != point.surviving_honest_hosts
                    || prev.objects_below_k2 != point.objects_below_k2
                    || prev.objects_below_k_target != point.objects_below_k_target
                    || prev.min_recoverable_replicas != point.min_recoverable_replicas
            });
            if force_append || changed {
                if let Some(last) = dep.replica_timeline.last_mut()
                    && last.at_ns == at_ns
                {
                    *last = point;
                } else {
                    dep.replica_timeline.push(point);
                }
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
                expected_pinned_cids: BTreeMap::new(),
                expected_pinned_objects: BTreeMap::new(),
                departed_corrupt_accepted: 0,
                departed_budget_violations: 0,
                departed_pinned_evictions: 0,
                departed_max_durable_bytes: 0,
            })),
        }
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
            if let Some(raw) = store.get_durable_object(cid) {
                return Some(raw);
            }
        }
        None
    }

    pub(crate) fn snapshot_community_wire(&self) -> WireByteSplit {
        let state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.snapshot_community_wire_locked()
    }

    pub(crate) fn snapshot_at_warm(&self, t_warm_ns: u64) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        let mut snap = BTreeMap::new();
        for (&host_id, transport) in &state.honest_transports {
            snap.insert(host_id, transport.telemetry());
        }
        state.wire_at_warm = snap;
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
    ) {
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

        let mut tracked_cids = BTreeSet::new();
        for ed in &active_editions_snapshot {
            tracked_cids.extend(ed.all_object_cids());
        }
        let counts = state.count_durable_replicas_locked(&tracked_cids);
        let mut recoverable_cids = BTreeSet::new();
        let mut permanently_lost_objects = 0u64;
        for (cid, count) in counts {
            if count > 0 {
                recoverable_cids.insert(cid);
            } else {
                permanently_lost_objects = permanently_lost_objects.saturating_add(1);
            }
        }

        let effective_k_target = state
            .compute_effective_departure_k_target_locked(configured_k_target, &recoverable_cids);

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
            total_tracked_objects: tracked_cids.len() as u64,
            recoverable_cids,
            permanently_lost_objects,
            last_replica_counts: BTreeMap::new(),
            t_safe_k2_ns: None,
            t_restored_ns: None,
            replica_timeline: Vec::new(),
            finalized: None,
        };
        state.departures.push(tracker);
        state.update_active_departures_locked(t_depart_ns, true, true);
    }

    pub(crate) fn finalize_departure_wave(&self, departure_index: usize, at_ns: u64) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.update_active_departures_locked(at_ns, false, true);

        // Build exact union of flushed durable objects across surviving honest
        // hosts for ADR 0008 Merkle-path survivability verification.
        let mut durable_union: BTreeMap<Cid, Arc<[u8]>> = BTreeMap::new();
        for (&host_id, store) in &state.honest_stores {
            if state.departed_hosts.contains(&host_id) {
                continue;
            }
            for cid in store.durable_object_cids() {
                if !durable_union.contains_key(&cid)
                    && let Some(raw) = store.get_durable_object(&cid)
                {
                    durable_union.insert(cid, raw);
                }
            }
        }

        let Some(dep) = state
            .departures
            .iter_mut()
            .find(|d| d.departure_index == departure_index)
        else {
            return;
        };
        if dep.finalized.is_some() {
            return;
        }

        let verifiable_surviving_bytes =
            compute_verifiable_surviving_bytes(&dep.active_editions_snapshot, &durable_union);
        let unrestored = dep
            .replica_timeline
            .last()
            .map_or(dep.recoverable_cids.len() as u64, |p| {
                p.objects_below_k_target
            });

        let time_below_k2_ns = dep.t_safe_k2_ns.map(|t| t.saturating_sub(dep.t_depart_ns));
        let recovery_time_ns = dep.t_restored_ns.map(|t| t.saturating_sub(dep.t_depart_ns));

        dep.finalized = Some(DepartureRepairTelemetry {
            departure_index: dep.departure_index,
            t_depart_ns: dep.t_depart_ns,
            repair_horizon_ns: dep.repair_horizon_ns,
            deadline_ns: dep.deadline_ns,
            configured_k_target: dep.configured_k_target,
            k_target: dep.k_target,
            departed_hosts: dep.departed_hosts.clone(),
            departed_original_publisher: dep.departed_original_publisher,
            pre_depart_bytes: dep.pre_depart_bytes,
            verifiable_surviving_bytes,
            permanently_lost_objects: dep.permanently_lost_objects,
            recoverable_objects: dep.recoverable_cids.len() as u64,
            unrestored_objects_at_deadline: unrestored,
            t_safe_k2_ns: dep.t_safe_k2_ns,
            time_below_k2_ns,
            t_restored_ns: dep.t_restored_ns,
            recovery_time_ns,
            recovery_completed: dep.t_restored_ns.is_some(),
            replica_timeline: dep.replica_timeline.clone(),
        });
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
                let now_wire = state.snapshot_community_wire_locked();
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
    ) -> SeedStage2Telemetry {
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
            self.finalize_departure_wave(dep_idx, t_end_ns);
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
            let end_wire = state.snapshot_community_wire_locked();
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

        SeedStage2Telemetry {
            storage_timeline,
            per_host_window_wire,
            community_window_wire,
            community_total_wire,
            replication,
            departures,
            edits,
            edition_retirements,
            sleep_outages: state.sleep_outages.clone(),
        }
    }
}

/// Evaluate ADR 0008 `verifiable_surviving_bytes` across `editions` strictly
/// through intact CID-verified host-visible Merkle paths present in
/// `durable_union`.
fn compute_verifiable_surviving_bytes(
    editions: &[ActiveEdition],
    durable_union: &BTreeMap<Cid, Arc<[u8]>>,
) -> u64 {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;
    let mut total_surviving = 0u64;

    for ed in editions {
        if let Some(env_cid) = &ed.envelope_cid {
            let Some(env_raw) = durable_union.get(env_cid) else {
                continue;
            };
            let Ok(env_envelope) = verify_and_decode_envelope(env_cid, env_raw, &bounds, policy)
            else {
                continue;
            };
            if !env_envelope.links().contains(ed.root_ref.cid()) {
                continue;
            }
        }

        let mut reachable = BTreeSet::new();
        let mut queue = VecDeque::new();
        let root_cid = ed.root_ref.cid().clone();
        if durable_union.contains_key(&root_cid) {
            queue.push_back(root_cid);
        }

        while let Some(cid) = queue.pop_front() {
            if !reachable.insert(cid.clone()) {
                continue;
            }
            let Some(raw) = durable_union.get(&cid) else {
                continue;
            };
            let Ok(envelope) = verify_and_decode_envelope(&cid, raw, &bounds, policy) else {
                reachable.remove(&cid);
                continue;
            };
            for child in envelope.links() {
                if !reachable.contains(child) && durable_union.contains_key(child) {
                    queue.push_back(child.clone());
                }
            }
        }

        for entry in &ed.leaf_entries {
            if reachable.contains(&entry.cid) {
                total_surviving = total_surviving.saturating_add(entry.logical_bytes);
            }
        }
    }

    total_surviving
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

/// Computes the exact maximum redundancy `k <= min(configured_k_target, host_capacities.len())`
/// such that `k` indivisible copies of every recoverable object in `object_sizes`
/// can be placed across distinct surviving hosts without exceeding any host's
/// available object capacity.
fn max_achievable_redundancy(
    configured_k_target: usize,
    object_sizes: &[u64],
    host_capacities: &[u64],
) -> usize {
    let surviving_count = host_capacities.len();
    let max_k = configured_k_target.min(surviving_count);
    if max_k == 0 || object_sizes.is_empty() {
        return max_k;
    }

    let mut sizes: Vec<u64> = object_sizes.iter().copied().filter(|&s| s > 0).collect();
    if sizes.is_empty() {
        return max_k;
    }
    sizes.sort_unstable_by(|a, b| b.cmp(a));

    let retained_bytes: u128 = sizes.iter().map(|&s| u128::from(s)).sum();

    // Every host with capacity >= retained_bytes can hold one full copy of
    // every recoverable object simultaneously; assigning one copy to each full
    // host is always optimal and reduces the remaining target to `k - full_hosts`.
    let full_hosts = host_capacities
        .iter()
        .filter(|&&c| u128::from(c) >= retained_bytes)
        .count();
    if full_hosts >= max_k {
        return max_k;
    }

    let min_size = *sizes.last().expect("non-empty sizes");
    let mut small_caps: Vec<u64> = host_capacities
        .iter()
        .copied()
        .filter(|&c| u128::from(c) < retained_bytes && c >= min_size)
        .collect();
    small_caps.sort_unstable_by(|a, b| b.cmp(a));

    if small_caps.is_empty() {
        return full_hosts;
    }

    let mut pref = Vec::with_capacity(sizes.len() + 1);
    pref.push(0u128);
    for &s in &sizes {
        let next = pref.last().copied().unwrap_or(0) + u128::from(s);
        pref.push(next);
    }

    for k in (full_hosts + 1..=max_k).rev() {
        if can_place_distinct_copies(&sizes, &pref, &small_caps, k - full_hosts) {
            return k;
        }
    }
    full_hosts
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

fn group_sorted_descending(vals: &[u64]) -> Vec<(u64, usize)> {
    let mut groups: Vec<(u64, usize)> = Vec::new();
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

fn try_greedy_placement(sizes: &[u64], caps: &[u64], k: usize, mode: u8) -> bool {
    let mut rem = caps.to_vec();
    for &s in sizes {
        match mode {
            // Worst-Fit Decreasing: pick the `k` bins with largest remaining capacity.
            0 => {
                rem.sort_unstable_by(|a, b| b.cmp(a));
                if rem.len() < k || rem[k - 1] < s {
                    return false;
                }
                for slot in rem.iter_mut().take(k) {
                    *slot -= s;
                }
            }
            // Best-Fit Decreasing: pick the `k` bins with smallest remaining capacity >= s.
            1 => {
                let mut eligible: Vec<(u64, usize)> = rem
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, &c)| (c >= s).then_some((c, idx)))
                    .collect();
                if eligible.len() < k {
                    return false;
                }
                eligible.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
                for &(_, idx) in eligible.iter().take(k) {
                    rem[idx] -= s;
                }
            }
            // First-Fit Decreasing: keep initial descending bin order, pick first `k` fitting bins.
            _ => {
                let mut picked = 0usize;
                for slot in &mut rem {
                    if *slot >= s {
                        *slot -= s;
                        picked += 1;
                        if picked == k {
                            break;
                        }
                    }
                }
                if picked < k {
                    return false;
                }
            }
        }
    }
    true
}

fn can_place_distinct_copies(sizes: &[u64], pref: &[u128], caps: &[u64], k: usize) -> bool {
    if k == 0 {
        return true;
    }
    if caps.len() < k || caps[k - 1] < sizes[0] {
        return false;
    }

    // Necessary per-prefix object-count and byte-capacity bounds over grouped
    // host capacities (catches fragmented budgets like two 7000-byte hosts
    // unable to hold three 4096-byte leaves in microseconds).
    let cap_groups = group_sorted_descending(caps);
    for r in 1..=sizes.len() {
        let mut max_slots = 0usize;
        let mut max_bytes = 0u128;
        for &(cap, mult) in &cap_groups {
            let c = max_count_from_prefix(pref, r, cap);
            if c == 0 {
                continue;
            }
            max_slots = max_slots.saturating_add(c.saturating_mul(mult));
            let host_bytes = u128::from(cap).min(pref[c]);
            max_bytes = max_bytes.saturating_add(host_bytes.saturating_mul(mult as u128));
        }
        if max_slots < k.saturating_mul(r) {
            return false;
        }
        if max_bytes < (k as u128).saturating_mul(pref[r]) {
            return false;
        }
    }

    // Fast constructive witness check via three deterministic heuristics.
    for mode in 0..3u8 {
        if try_greedy_placement(sizes, caps, k, mode) {
            return true;
        }
    }

    // Exact symmetry-broken branch-and-bound over remaining bin capacity
    // multisets when necessary bounds pass but greedy heuristics fail.
    let mut failed_memo: BTreeSet<(usize, Vec<u64>)> = BTreeSet::new();
    let mut nodes_left = MAX_PLACEMENT_SEARCH_NODES;
    matches!(
        search_distinct_placement(
            0,
            caps.to_vec(),
            sizes,
            pref,
            k,
            &mut failed_memo,
            &mut nodes_left,
        ),
        Some(true)
    )
}

fn search_distinct_placement(
    idx: usize,
    rem: Vec<u64>,
    sizes: &[u64],
    pref: &[u128],
    k: usize,
    failed_memo: &mut BTreeSet<(usize, Vec<u64>)>,
    nodes_left: &mut usize,
) -> Option<bool> {
    let n = sizes.len();
    if idx == n {
        return Some(true);
    }
    if *nodes_left == 0 {
        return None;
    }
    *nodes_left -= 1;

    let s = sizes[idx];
    if rem.len() < k || rem[k - 1] < s {
        return Some(false);
    }
    if idx + 1 == n {
        return Some(true);
    }

    let rem_bytes_needed = (k as u128).saturating_mul(pref[n] - pref[idx]);
    let rem_cap_total: u128 = rem.iter().map(|&c| u128::from(c)).sum();
    if rem_cap_total < rem_bytes_needed {
        return Some(false);
    }

    // Same-size object run bound: each host can store at most `min(q, c / s)`
    // of the next `q` equal-sized distinct objects.
    let mut group_end = idx + 1;
    while group_end < n && sizes[group_end] == s {
        group_end += 1;
    }
    let q = group_end - idx;
    let slots_for_s: usize = rem
        .iter()
        .take_while(|&&c| c >= s)
        .map(|&c| ((c / s) as usize).min(q))
        .fold(0usize, usize::saturating_add);
    if slots_for_s < k.saturating_mul(q) {
        return Some(false);
    }

    let memo_key = (idx, rem.clone());
    if failed_memo.contains(&memo_key) {
        return Some(false);
    }

    let eligible_len = rem.partition_point(|&c| c >= s);
    let groups = group_sorted_descending(&rem[..eligible_len]);
    let ineligible = &rem[eligible_len..];
    let min_future_size = sizes[n - 1];

    let mut suffix_avail = vec![0usize; groups.len() + 1];
    for g in (0..groups.len()).rev() {
        suffix_avail[g] = suffix_avail[g + 1] + groups[g].1;
    }

    let mut takes = vec![0usize; groups.len()];
    #[allow(clippy::too_many_arguments)]
    fn branch_groups(
        g_idx: usize,
        remaining_k: usize,
        groups: &[(u64, usize)],
        suffix_avail: &[usize],
        takes: &mut [usize],
        ineligible: &[u64],
        s: u64,
        min_future_size: u64,
        idx: usize,
        sizes: &[u64],
        pref: &[u128],
        k: usize,
        failed_memo: &mut BTreeSet<(usize, Vec<u64>)>,
        nodes_left: &mut usize,
    ) -> Option<bool> {
        if remaining_k == 0 || g_idx == groups.len() {
            debug_assert_eq!(remaining_k, 0);
            let mut next_rem = Vec::with_capacity(ineligible.len() + suffix_avail[0]);
            for (i, &(cap, mult)) in groups.iter().enumerate() {
                let take = if i < g_idx { takes[i] } else { 0 };
                let reduced = cap - s;
                if reduced >= min_future_size {
                    for _ in 0..take {
                        next_rem.push(reduced);
                    }
                }
                if cap >= min_future_size {
                    for _ in 0..(mult - take) {
                        next_rem.push(cap);
                    }
                }
            }
            for &cap in ineligible {
                if cap >= min_future_size {
                    next_rem.push(cap);
                }
            }
            next_rem.sort_unstable_by(|a, b| b.cmp(a));
            return search_distinct_placement(
                idx + 1,
                next_rem,
                sizes,
                pref,
                k,
                failed_memo,
                nodes_left,
            );
        }

        let mult = groups[g_idx].1;
        let max_take = remaining_k.min(mult);
        let min_take = remaining_k.saturating_sub(suffix_avail[g_idx + 1]);
        for take in (min_take..=max_take).rev() {
            takes[g_idx] = take;
            match branch_groups(
                g_idx + 1,
                remaining_k - take,
                groups,
                suffix_avail,
                takes,
                ineligible,
                s,
                min_future_size,
                idx,
                sizes,
                pref,
                k,
                failed_memo,
                nodes_left,
            ) {
                Some(true) => return Some(true),
                None => return None,
                Some(false) => {}
            }
        }
        takes[g_idx] = 0;
        Some(false)
    }

    let result = branch_groups(
        0,
        k,
        &groups,
        &suffix_avail,
        &mut takes,
        ineligible,
        s,
        min_future_size,
        idx,
        sizes,
        pref,
        k,
        failed_memo,
        nodes_left,
    );
    if result == Some(false) && failed_memo.len() < MAX_PLACEMENT_MEMO_ENTRIES {
        failed_memo.insert(memo_key);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn max_achievable_redundancy_rejects_fragmented_impossible_targets() {
        // Reviewer's exact fragmented-budget case: 3 distinct 4096-byte leaves
        // plus a small root (~250 B), two full holders and two 7000-byte hosts.
        // Aggregate capacity (39,200 >= 3 * 12,640) and individual-fit (4 >= 3)
        // both permit k=3, yet each 7000-byte host holds at most one leaf, so
        // at most 8 leaf replicas fit instead of 9 -> effective k_target is 2.
        let objects = [4130, 4130, 4130, 250];
        let hosts = [1_048_576, 1_048_576, 7000, 7000];
        assert_eq!(max_achievable_redundancy(3, &objects, &hosts), 2);

        // When one small host can hold two leaves + root (9000 B) and the other
        // holds the third leaf (5000 B), k=3 IS physically achievable.
        let feasible_hosts = [1_048_576, 1_048_576, 9000, 5000];
        assert_eq!(max_achievable_redundancy(3, &objects, &feasible_hosts), 3);
    }

    #[test]
    fn max_achievable_redundancy_handles_non_prefix_bin_packing_and_distinct_host_copies() {
        // Every prefix count and byte bound passes for [5, 5, 4, 4, 4] into
        // [8, 8, 8] (total 22 <= 24), yet the two 5s occupy two bins that can
        // fit no 4s, leaving all three 4s for one 8-byte bin -> impossible.
        assert_eq!(
            max_achievable_redundancy(1, &[5, 5, 4, 4, 4], &[8, 8, 8]),
            0
        );

        // Feasible tight packing [7,4,2], [5,5,3], [4,4,3,2] into three 13-byte
        // bins where ALL three greedy heuristics (WFD, BFD, FFD) fail and the
        // exact symmetry-broken DFS must prove feasibility.
        let hard_sizes = [7, 5, 5, 4, 4, 4, 3, 3, 2, 2];
        let hard_caps = [13, 13, 13];
        for mode in 0..3u8 {
            assert!(!try_greedy_placement(&hard_sizes, &hard_caps, 1, mode));
        }
        assert_eq!(max_achievable_redundancy(1, &hard_sizes, &hard_caps), 1);

        // Distinct-host constraint: three 5-byte objects on three 10-byte hosts
        // can achieve k=2 ({A,B}, {A,C}, {B,C}) but not k=3 (at most 6 slots < 9).
        assert_eq!(max_achievable_redundancy(3, &[5, 5, 5], &[10, 10, 10]), 2);

        // One 15-byte full host + two 5-byte hosts can hold k=1 full copy plus
        // only 2 of 3 objects for the second copy -> effective k=1, not 2.
        assert_eq!(max_achievable_redundancy(2, &[5, 5, 5], &[15, 5, 5]), 1);
    }
}
