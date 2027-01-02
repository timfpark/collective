//! Live zero-timer Stage 2 observer (`Stage2Observer`, `WeakStage2Observer`,
//! `Stage2ObserverState`), active edition state (`LogicalLeafEntry`,
//! `ActiveEdition`), and `SamplingLocalStore` wrapper (ADR 0008).

pub(crate) mod fairness;
pub(crate) mod replicas;
pub(crate) mod storage;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, Weak};

use collective_host::{HostProtocolStateDiagnostics, ReplicationStats};
use collective_object::{Cid, ObjectRef};
use collective_runtime::{BoxFuture, CancellationToken, Clock};
use collective_sim::{HostId, HostNetworkTelemetry, SimLocalStore, SimPeerTransport};
use collective_storage::{LocalStore, LocalStoreError, MetadataNamespace, StorageUsage};

use crate::traffic::{Origin, Probe, repair::absence::Diagnostic};

use super::placement::{
    DepartureWaveError, HostDepartureCapacitySnapshot, MAX_PLACEMENT_SEARCH_NODES,
    PlacementSearchError, compute_effective_departure_k_target_from_snapshots,
};
use super::survival::{
    TrackedReplicaSample, collect_verified_durable_union, compute_recoverable_cids,
    evaluate_departure_recovery_history, evaluate_occurrence_survival,
    fold_outstanding_orphaned_objects, reconcile_outstanding_orphaned_bytes,
    verified_durable_object,
};
use super::{
    DepartureRepairTelemetry, DurableStorageSample, DurableStorageTimeline, EditWindowTelemetry,
    EditionRetirementTelemetry, EditionTelemetry, HostWindowWireTelemetry,
    ReplicationConvergenceTelemetry, SeedStage2Telemetry, SleepOutageTelemetry, WireByteSplit,
};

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
    target_metadata: Vec<(MetadataNamespace, Cid)>,
    wire_at_edit: WireByteSplit,
    t_propagated_ns: Option<u64>,
    window_wire: Option<WireByteSplit>,
    converged_signal: Option<CancellationToken>,
    finalized: bool,
}

struct Stage2ObserverState {
    traffic: Option<Probe>,
    diagnostic: Option<Diagnostic>,
    isolated: Option<HostId>,
    fairness: Option<fairness::Capture>,
    honest_stores: BTreeMap<HostId, SimLocalStore>,
    honest_transports: BTreeMap<HostId, SimPeerTransport>,
    sleeping_hosts: BTreeSet<HostId>,
    departed_hosts: BTreeSet<HostId>,
    editions: Vec<ActiveEdition>,
    storage_samples: Vec<DurableStorageSample>,
    replicas: Option<replicas::Capture>,
    storage_breakdown: Option<storage::Capture>,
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
    /// Count logical plaintext once per `(leaf_position, revision)` across
    /// editions still in the corpus, including any retirement grace period.
    /// Shared CIDs at different positions count separately; replicas and
    /// access envelopes add no useful bytes. In contrast, `pre_depart_bytes`
    /// counts every occurrence in every active edition at departure.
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

    /// Charge each surviving honest store's actual durable usage, including
    /// metadata, corrupt bytes, and unreclaimed orphans. Only the last sample
    /// at one instant contributes to the next nonzero time interval.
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
        } else {
            self.storage_samples.push(sample);
        }
        self.record_diagnostics_locked(at_ns);
    }

    fn record_diagnostics_locked(&mut self, at_ns: u64) {
        if let Some(reference) = &self.diagnostic {
            reference.update(
                self.sleeping_hosts.iter().map(|id| id.to_peer_id()),
                self.isolated.map(|id| id.to_peer_id()),
                self.departed_hosts.iter().map(|id| id.to_peer_id()),
            );
        }
        self.record_replicas(at_ns);
        self.record_storage_breakdown(at_ns);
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
            if let Some(probe) = &self.traffic {
                probe.close_goal(Origin::Initial);
            }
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
            if !edit.target_cids.is_empty()
                && counts.values().all(|&c| c >= edit.k_target)
                && edit.target_metadata.iter().all(|(ns, key)| {
                    self.honest_stores
                        .iter()
                        .filter(|(id, store)| {
                            !self.departed_hosts.contains(id)
                                && store
                                    .get_durable_metadata(ns, key.as_canonical_bytes())
                                    .is_some()
                        })
                        .count()
                        >= edit.k_target
                })
            {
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
                if let Some(probe) = &self.traffic {
                    probe.close_goal(Origin::Edit(edit.edit_index));
                }
                if let Some(sig) = edit.converged_signal.take() {
                    signals.push(sig);
                }
            }
        }
        signals
    }

    fn snapshot_host_capacities_locked(&self) -> Vec<HostDepartureCapacitySnapshot> {
        self.honest_stores
            .iter()
            .filter(|(id, _)| !self.departed_hosts.contains(id))
            .map(|(_, store)| HostDepartureCapacitySnapshot::from_store(store))
            .collect()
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
                traffic: None,
                diagnostic: None,
                isolated: None,
                fairness: None,
                honest_stores,
                honest_transports,
                sleeping_hosts: BTreeSet::new(),
                departed_hosts: BTreeSet::new(),
                editions: Vec::new(),
                storage_samples: Vec::new(),
                replicas: None,
                storage_breakdown: None,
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

    pub(crate) fn watch_traffic(&self, probe: Probe) {
        self.inner
            .lock()
            .expect("stage2 observer lock poisoned")
            .traffic = Some(probe);
    }

    pub(crate) fn enable_diagnostic(&self, reference: Diagnostic) {
        self.inner
            .lock()
            .expect("stage2 observer lock poisoned")
            .diagnostic = Some(reference);
    }

    pub(crate) fn on_isolation(&self, host: Option<HostId>, at_ns: u64) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.isolated = host;
        state.record_diagnostics_locked(at_ns);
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
        self.register_initial_catalog(std::iter::once(edition), at_ns);
    }

    /// Sample once: no single root can close a multi-root placement goal.
    pub(crate) fn register_initial_catalog(
        &self,
        editions: impl IntoIterator<Item = ActiveEdition>,
        at_ns: u64,
    ) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        let mut editions = editions.into_iter();
        let first = editions.next().expect("nonempty initial catalog");
        state.initial_target_cids = first.all_object_cids();
        state.editions.push(first);
        for edition in editions {
            state.initial_target_cids.extend(edition.all_object_cids());
            state.editions.push(edition);
        }
        if let Some(probe) = &state.traffic {
            probe.publish(
                Origin::Initial,
                &state.initial_target_cids,
                state.warmup_convergence_deadline_ns,
            );
        }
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

    pub(crate) fn mark_edition_retired(&self, edition_index: usize, at_ns: u64) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        if let Some(ed) = state.editions.get_mut(edition_index) {
            ed.retired = true;
            state.record_diagnostics_locked(at_ns);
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
        // A host can drop its tracked root after its last retirement flush.
        state.record_storage_breakdown(telemetry.t_retire_ns);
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
        if let Some(probe) = &state.traffic {
            probe.warm();
        }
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
        state.record_diagnostics_locked(at_ns);
        state.sleep_started_at.insert(host_id, at_ns);
        state.sleep_outages.total_sleep_events =
            state.sleep_outages.total_sleep_events.saturating_add(1);
    }

    pub(crate) fn on_host_woke(&self, host_id: HostId, at_ns: u64) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.sleeping_hosts.remove(&host_id);
        state.record_diagnostics_locked(at_ns);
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
        if let Some(expected) = state.expected_pinned_cids.get(&host_id) {
            let present = state.expected_pinned_objects.get(&host_id);
            let checked_present = present.is_some();
            let evictions = pinned_evictions(&store, &store.live_object_cids(), expected, present);
            state.departed_pinned_evictions =
                state.departed_pinned_evictions.saturating_add(evictions);
            if checked_present && let Some(capture) = &mut state.fairness {
                capture
                    .departed_pins
                    .insert(host_id, (usage.pinned_count, evictions));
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
        let durable_union =
            collect_verified_durable_union(&state.honest_stores, &state.departed_hosts);
        let initial_recoverable_cids =
            compute_recoverable_cids(&active_editions_snapshot, &tracked_cids, &durable_union);
        let host_capacity_snapshots = state.snapshot_host_capacities_locked();

        let effective_k_target = compute_effective_departure_k_target_from_snapshots(
            configured_k_target,
            &initial_recoverable_cids,
            &host_capacity_snapshots,
            |cid| durable_union.get(cid).map(|raw| raw.len() as u64),
            state.placement_search_node_budget,
        )
        .map_err(DepartureWaveError::PlacementSearch)?;

        let wire_at_depart = state.snapshot_community_wire_locked();
        if let Some(probe) = &state.traffic {
            probe.wave(departure_index, true);
        }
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
        let durable_union =
            collect_verified_durable_union(&state.honest_stores, &state.departed_hosts);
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
                compute_effective_departure_k_target_from_snapshots(
                    dep.configured_k_target,
                    &horizon_recoverable,
                    &dep.host_capacity_snapshots,
                    |cid| durable_union.get(cid).map(|raw| raw.len() as u64),
                    node_budget,
                )?
            };
            (horizon_recoverable, k_target)
        };

        // Close this wave's wire tracking and close the deduplicated union
        // segment only when the last overlapping repair wave finishes.
        if let Some(probe) = &state.traffic {
            probe.wave(departure_index, false);
        }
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
            target_metadata: Vec::new(),
            wire_at_edit: WireByteSplit::default(),
            t_propagated_ns: None,
            window_wire: None,
            converged_signal: None,
            finalized: false,
        });
    }

    /// Experimental copies must flush their index and new shard retention
    /// records too. Whole-DAG edits leave this additional target set empty.
    pub(crate) fn require_edit_metadata(
        &self,
        edit: usize,
        targets: Vec<(MetadataNamespace, Cid)>,
    ) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.edits[edit].target_metadata = targets;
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
            if let Some(probe) = &state.traffic {
                probe.publish(Origin::Edit(edit_index), &target_cids, deadline_ns);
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
                if let Some(probe) = &state.traffic {
                    probe.close_goal(Origin::Edit(edit_index));
                }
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
        let mut total_uplink_queue_wait_ns = 0;

        for (&host_id, transport) in &state.honest_transports {
            let tel_end = transport.telemetry();
            total_uplink_queue_wait_ns += tel_end.uplink_queue_wait_ns;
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
            Some(reconcile_outstanding_orphaned_bytes(
                &state.honest_stores,
                &state.departed_hosts,
                &state.editions,
                &folded,
            ))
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
            total_uplink_queue_wait_ns,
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

pub(crate) fn pinned_evictions(
    store: &SimLocalStore,
    live_cids: &BTreeSet<Cid>,
    expected: &BTreeSet<Cid>,
    expected_present: Option<&BTreeSet<Cid>>,
) -> u64 {
    let durable_pins = store.durable_pinned_cids();
    expected
        .iter()
        .filter(|cid| {
            !durable_pins.contains(*cid)
                || (expected_present.is_some_and(|set| set.contains(*cid))
                    && !(store.contains_durable_object(cid) && live_cids.contains(*cid)))
        })
        .count() as u64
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

    fn list_object_cids<'a>(&'a self) -> BoxFuture<'a, Result<Vec<Cid>, LocalStoreError>> {
        self.inner.list_object_cids()
    }

    fn get_metadata<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<Arc<[u8]>>, LocalStoreError>> {
        self.inner.get_metadata(namespace, key)
    }

    fn is_metadata_durable<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<bool, LocalStoreError>> {
        self.inner.is_metadata_durable(namespace, key)
    }

    fn metadata_size<'a>(
        &'a self,
        namespace: &'a MetadataNamespace,
        key: &'a [u8],
    ) -> BoxFuture<'a, Result<Option<u64>, LocalStoreError>> {
        self.inner.metadata_size(namespace, key)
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
