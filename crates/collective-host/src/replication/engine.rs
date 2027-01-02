//! Background scheduling, root announcement and discovery, and reconciliation
//! of tracked roots over verified visible links.

use std::collections::{BTreeSet, VecDeque};
use std::pin::pin;
use std::sync::{Arc, Mutex};

use collective_object::{Cid, FormatPolicy, ObjectBounds, ObjectError, verify_and_decode_envelope};
use collective_runtime::{
    CancellationToken, Clock, DeterministicRng, DeterministicRngExt, DurationNs, Either, Receiver,
    RngStream, Semaphore, select_biased, timeout,
};
use collective_storage::{CompletenessStatus, LocalStore, LocalStoreError};
use collective_transport::{CallOptions, PeerId, PeerTransport, TransportError};

use crate::host::PeerOrder;
use crate::peer::{PeerClient, PeerClientError, validate_cid_verifiable};
use crate::shard::state::ShardHostState;
use crate::wire::{ANNOUNCE_ROOT_RESPONSE_BYTES, MAX_LIST_ROOTS_RESPONSE_BYTES};

use super::control_state::{PassWorkGuard, RootPassRegistration};
use super::fetch::{FetchStoreIntent, PulledObject, StorePullOutcome};
use super::partial_holdings::EnsurePartialHoldingOutcome;
use super::{
    AnnounceRootOutcome, HostControlState, PassWork, ReconciliationReport, ReplicationConfig,
    ReplicationError, ReplicationEvent, ReplicationObserver, RootReconciliationReport,
};

#[derive(Clone)]
pub(crate) struct ReplicationCancel {
    pub(super) host: CancellationToken,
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

    pub(super) fn is_cancelled(&self) -> bool {
        self.host.is_cancelled()
            || self
                .caller
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }

    pub(super) async fn cancelled(&self) {
        match &self.caller {
            Some(caller) => {
                let _ = select_biased(pin!(self.host.cancelled()), pin!(caller.cancelled())).await;
            }
            None => self.host.cancelled().await,
        }
    }

    pub(super) fn call_token(&self) -> CancellationToken {
        match &self.caller {
            Some(caller) => caller.child_token(),
            None => self.host.child_token(),
        }
    }
}

pub(crate) struct ReplicationEngine {
    pub(crate) observer: Option<Box<ReplicationObserver>>,
    #[cfg(feature = "replication-trial")]
    pub(crate) deferral: Option<Box<dyn super::DiagnosticDeferral>>,
    #[cfg(feature = "replication-trial")]
    pub(crate) repair_trial: Option<Box<dyn super::RepairTrial>>,
    config: ReplicationConfig,
    pub(super) request_timeout: DurationNs,
    pub(super) max_retries_per_peer: u32,
    retry_backoff_base: DurationNs,
    retry_backoff_max: DurationNs,
    peer_order: PeerOrder,
    pub(super) bounds: ObjectBounds,
    pub(super) policy: FormatPolicy,
    pub(super) clock: Arc<dyn Clock>,
    rng: Mutex<RngStream>,
    pub(super) store: Arc<dyn LocalStore>,
    pub(super) storage_write_gate: Arc<Semaphore>,
    reconcile_gate: Arc<Semaphore>,
    pub(super) peer_client: PeerClient<Arc<dyn PeerTransport>>,
    known_peers: Arc<Mutex<Vec<PeerId>>>,
    pub(super) control_state: Arc<HostControlState>,
    pub(super) shard_state: Arc<ShardHostState>,
}

impl ReplicationEngine {
    pub(super) fn observe(&self, root: &Cid, cid: &Cid, event: ReplicationEvent) {
        if let Some(observer) = &self.observer {
            observer(root, cid, event);
        }
    }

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
        shard_state: Arc<ShardHostState>,
    ) -> Self {
        Self {
            observer: None,
            #[cfg(feature = "replication-trial")]
            deferral: None,
            #[cfg(feature = "replication-trial")]
            repair_trial: None,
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
            shard_state,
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
            #[cfg(feature = "replication-trial")]
            if let Some(trial) = &self.repair_trial {
                trial.settled(&root_report);
            }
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

        let at_target = root_probe.complete_copy_count >= self.config.k_target;
        #[cfg(feature = "replication-trial")]
        let deferred = !volunteered
            && !at_target
            && !has_volatile_objects
            && initial_usage.durable_object_bytes == 0
            && self.deferral.as_ref().is_some_and(|trial| {
                trial.defer(
                    root_cid,
                    &root_probe.present_holders,
                    root_probe.complete_copy_count,
                    self.config.k_target,
                )
            });
        #[cfg(not(feature = "replication-trial"))]
        let deferred = false;
        #[cfg(feature = "replication-trial")]
        let trial = self.repair_trial.as_ref().filter(|_| {
            !volunteered
                && !has_volatile_objects
                && initial_usage.durable_object_bytes == 0
                && root_probe.complete_copy_count >= 2
                && root_probe.complete_copy_count + 1 == self.config.k_target
                && root_probe.present_count == root_probe.complete_copy_count
        });
        #[cfg(feature = "replication-trial")]
        let suppress = async |gate: &dyn super::RepairTrial, check| {
            select_biased(
                pin!(cancel.cancelled()),
                select_biased(
                    pin!(root_cancel.cancelled()),
                    gate.suppress(root_cid, check),
                ),
            )
            .await
        };
        #[cfg(feature = "replication-trial")]
        let deferred = if let Some(gate) = trial {
            match suppress(gate.as_ref(), super::RepairCheck::Dispatch).await {
                Either::First(()) => return Err(ReplicationError::Cancelled),
                Either::Second(Either::First(())) => return Ok(None),
                Either::Second(Either::Second(skip)) => skip,
            }
        } else {
            deferred
        };
        if !volunteered && (at_target || deferred) {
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
                skipped_healthy: at_target,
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

            self.observe(root_cid, &cid, ReplicationEvent::Pull(store_intent));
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
                    self.observe(root_cid, &cid, ReplicationEvent::Verified);
                    #[cfg(feature = "replication-trial")]
                    if is_root
                        && store_intent == FetchStoreIntent::StoreUnderReplicated
                        && let Some(gate) = trial
                    {
                        match suppress(gate.as_ref(), super::RepairCheck::RootVerified).await {
                            Either::First(()) => return Err(ReplicationError::Cancelled),
                            Either::Second(Either::First(())) => return Ok(None),
                            Either::Second(Either::Second(true)) => {
                                self.observe(root_cid, &cid, ReplicationEvent::Superseded);
                                continue;
                            }
                            Either::Second(Either::Second(false)) => {}
                        }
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
                                self.observe(root_cid, &cid, ReplicationEvent::Staged);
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
                                self.observe(root_cid, &cid, ReplicationEvent::AlreadyDurable);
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
                                self.observe(root_cid, &cid, ReplicationEvent::BudgetExhausted);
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
                PulledObject::Unavailable => {
                    self.observe(root_cid, &cid, ReplicationEvent::Unavailable);
                }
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

    pub(super) fn next_retry_backoff(&self, attempt: u32) -> DurationNs {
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
