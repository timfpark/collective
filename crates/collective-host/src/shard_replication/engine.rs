//! Full-copy shard replication, peer discovery, announcement, and
//! post-departure repair reconciliation engine plus [`Host`] convenience APIs
//! (ADR 0005, ADR 0006, ADR 0008, and ADR 0014).

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::sync::{Arc, Mutex};

use collective_object::{BuiltShard, Cid, FormatPolicy, ShardId};
use collective_runtime::{
    BoxFuture, CancellationToken, Clock, DeterministicRng, DeterministicRngExt, DurationNs, Either,
    Receiver, RngStream, Semaphore, select_biased, timeout,
};
use collective_storage::{LocalStoreError, ShardVerificationError};
use collective_transport::{Bytes, CallOptions, PeerId, PeerTransport, TransportError};

use crate::host::{Host, PeerOrder};
use crate::peer::{PeerClient, PeerClientError, validate_cid_verifiable};
use crate::shard::config::{ShardAdmissionOptions, ShardAdmissionOutcome, ShardRetentionStatus};
use crate::shard::error::{ShardAdmissionError, ShardFetchError};
use crate::shard::fetch::{
    FetchedShardObjectBatch, FetchedShardRecord, ShardFetchRequest, ShardFetchSource,
};
use crate::shard::intake::ShardTrackGuard;
use crate::shard::state::ShardRuntime;
use crate::shard_replication::config::{
    AnnounceShardOutcome, ShardProtocolStateDiagnostics, ShardReconciliationAction,
    ShardReconciliationReport, ShardReplicationConfig, ShardReplicationError,
    ShardReplicationStats, SingleShardReconciliationReport,
};
use crate::shard_replication::state::{ShardControlState, ShardPassWork};
use crate::shard_wire::{
    ANNOUNCE_SHARD_RESPONSE_BYTES, HAS_SHARD_RESPONSE_BYTES, MAX_LIST_SHARDS_ENTRIES,
    MAX_LIST_SHARDS_RESPONSE_BYTES, PeerShardFetchSource,
};

/// In-memory [`ShardFetchSource`] supplying a locally built [`BuiltShard`]'s
/// canonical descriptor and manifest pages (returning `NotFound` for object
/// fetches because all edition objects are expected to be already present in
/// `LocalStore`).
///
/// Used by [`Host::admit_built_shard`] to seed an explicitly supplied shard
/// cut through `#87`'s full five-stage verification and flush pipeline with
/// zero network traffic.
#[derive(Clone, Debug)]
pub struct BuiltShardFetchSource {
    shard_id: ShardId,
    descriptor_bytes: Bytes,
    manifest_pages: BTreeMap<Cid, Bytes>,
}

impl BuiltShardFetchSource {
    /// Construct a [`BuiltShardFetchSource`] from a [`BuiltShard`].
    #[must_use]
    pub fn from_built_shard(built: &BuiltShard) -> Self {
        let mut manifest_pages = BTreeMap::new();
        for (cid, raw_bytes) in built.manifest().pages() {
            manifest_pages.insert(cid.clone(), Bytes::copy_from_slice(raw_bytes));
        }
        Self {
            shard_id: built.shard_id().clone(),
            descriptor_bytes: Bytes::copy_from_slice(built.descriptor_bytes()),
            manifest_pages,
        }
    }
}

impl ShardFetchSource for BuiltShardFetchSource {
    fn fetch_descriptor<'a>(
        &'a self,
        shard_id: &'a ShardId,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        Box::pin(async move {
            if request.cancel.is_cancelled() {
                return Err(ShardFetchError::transport(TransportError::Cancelled));
            }
            if shard_id == &self.shard_id {
                Ok(FetchedShardRecord::new(None, self.descriptor_bytes.clone()))
            } else {
                Err(ShardFetchError::transport(TransportError::NotFound))
            }
        })
    }

    fn fetch_manifest_page<'a>(
        &'a self,
        page_cid: &'a Cid,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        Box::pin(async move {
            if request.cancel.is_cancelled() {
                return Err(ShardFetchError::transport(TransportError::Cancelled));
            }
            match self.manifest_pages.get(page_cid) {
                Some(raw) => Ok(FetchedShardRecord::new(None, raw.clone())),
                None => Err(ShardFetchError::transport(TransportError::NotFound)),
            }
        })
    }

    fn fetch_objects<'a>(
        &'a self,
        _cids: &'a [Cid],
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardObjectBatch, ShardFetchError>> {
        Box::pin(async move {
            if request.cancel.is_cancelled() {
                return Err(ShardFetchError::transport(TransportError::Cancelled));
            }
            Err(ShardFetchError::transport(TransportError::NotFound))
        })
    }
}

#[derive(Clone)]
pub(crate) struct ShardReplicationCancel {
    host: CancellationToken,
    caller: Option<CancellationToken>,
}

impl ShardReplicationCancel {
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

struct ShardPassWorkGuard<'a> {
    control: &'a ShardControlState,
    work: ShardPassWork,
    committed: bool,
}

impl<'a> ShardPassWorkGuard<'a> {
    fn new(control: &'a ShardControlState) -> Self {
        Self {
            control,
            work: ShardPassWork::default(),
            committed: false,
        }
    }

    fn work_mut(&mut self) -> &mut ShardPassWork {
        &mut self.work
    }

    fn finish_success(mut self) {
        self.committed = true;
        self.control.record_pass_success(&self.work);
    }

    fn finish_failure(mut self, error: &ShardReplicationError) {
        self.committed = true;
        self.control.record_pass_failure(&self.work, error);
    }
}

impl Drop for ShardPassWorkGuard<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.committed = true;
            self.control.record_pass_aborted(&self.work);
        }
    }
}

pub(crate) struct ShardReplicationEngine {
    config: ShardReplicationConfig,
    request_timeout: DurationNs,
    peer_order: PeerOrder,
    policy: FormatPolicy,
    clock: Arc<dyn Clock>,
    rng: Mutex<RngStream>,
    transport: Arc<dyn PeerTransport>,
    peer_client: PeerClient<Arc<dyn PeerTransport>>,
    known_peers: Arc<Mutex<Vec<PeerId>>>,
    shard_reconcile_gate: Arc<Semaphore>,
    shard_control: Arc<ShardControlState>,
    shard_runtime: ShardRuntime,
}

impl ShardReplicationEngine {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        config: ShardReplicationConfig,
        request_timeout: DurationNs,
        peer_order: PeerOrder,
        policy: FormatPolicy,
        clock: Arc<dyn Clock>,
        rng: RngStream,
        transport: Arc<dyn PeerTransport>,
        peer_client: PeerClient<Arc<dyn PeerTransport>>,
        known_peers: Arc<Mutex<Vec<PeerId>>>,
        shard_reconcile_gate: Arc<Semaphore>,
        shard_control: Arc<ShardControlState>,
        shard_runtime: ShardRuntime,
    ) -> Self {
        Self {
            config,
            request_timeout,
            peer_order,
            policy,
            clock,
            rng: Mutex::new(rng),
            transport,
            peer_client,
            known_peers,
            shard_reconcile_gate,
            shard_control,
            shard_runtime,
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

            let cancel = ShardReplicationCancel::host_only(token.child_token());
            match self.reconcile_once(&cancel).await {
                Ok(_) => {}
                Err(ShardReplicationError::Cancelled | ShardReplicationError::ShutDown) => return,
                Err(_) => {
                    // Failure is already recorded in ShardReplicationStats and
                    // Host::last_shard_replication_error; continue running.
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

    fn draw_jitter(&self, max_jitter: DurationNs) -> DurationNs {
        let max_ns = max_jitter.as_nanos();
        if max_ns == 0 {
            return DurationNs::ZERO;
        }
        let mut rng = self
            .rng
            .lock()
            .expect("shard replication RNG lock poisoned");
        let delay_ns = match max_ns.checked_add(1) {
            Some(upper) => rng.gen_range_u64(0, upper),
            None => rng.next_u64(),
        };
        DurationNs::from_nanos(delay_ns)
    }

    fn order_known_peers(&self, excluded: &BTreeSet<PeerId>) -> Vec<PeerId> {
        let snapshot: Vec<PeerId> = self
            .known_peers
            .lock()
            .expect("shard replication known_peers lock poisoned")
            .iter()
            .filter(|peer| !excluded.contains(*peer))
            .cloned()
            .collect();

        match self.peer_order {
            PeerOrder::Configured => snapshot,
            PeerOrder::SeededShuffle => {
                let mut sorted = snapshot;
                sorted.sort();
                if sorted.len() > 1 {
                    let mut rng = self
                        .rng
                        .lock()
                        .expect("shard replication RNG lock poisoned");
                    rng.shuffle(&mut sorted);
                }
                sorted
            }
        }
    }

    pub(crate) async fn announce_shard(
        &self,
        shard_id: &ShardId,
        cancel: &ShardReplicationCancel,
    ) -> Result<AnnounceShardOutcome, ShardReplicationError> {
        if cancel.is_cancelled() {
            return Err(ShardReplicationError::Cancelled);
        }
        validate_cid_verifiable(shard_id.as_cid(), self.policy)?;

        let Some((track_gen, shard_cancel)) = self
            .shard_control
            .track_shard_with_gen(shard_id.clone(), false)
        else {
            return Err(ShardReplicationError::TrackedShardsFull {
                shard_id: shard_id.clone(),
                limit: self.shard_control.max_tracked_shards(),
            });
        };

        let peers = self.order_known_peers(&BTreeSet::new());
        let mut peers_contacted = 0usize;
        let mut peers_accepted = 0usize;
        let mut peers_failed = 0usize;

        for peer in peers {
            if cancel.is_cancelled() {
                return Err(ShardReplicationError::Cancelled);
            }
            if shard_cancel.is_cancelled()
                || !self.shard_control.is_tracked_at_gen(shard_id, track_gen)
            {
                break;
            }
            peers_contacted = peers_contacted.saturating_add(1);

            let call_token = cancel.call_token();
            let _guard = call_token.drop_guard();
            let opts = CallOptions::new(self.request_timeout, ANNOUNCE_SHARD_RESPONSE_BYTES)
                .with_idempotent(true)
                .with_cancel(call_token);

            let fut = self
                .peer_client
                .announce_shard_with_options(&peer, shard_id, opts);
            match select_biased(
                pin!(cancel.cancelled()),
                pin!(select_biased(
                    pin!(shard_cancel.cancelled()),
                    pin!(timeout(&*self.clock, self.request_timeout, fut)),
                )),
            )
            .await
            {
                Either::First(()) => return Err(ShardReplicationError::Cancelled),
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
                    return Err(ShardReplicationError::Cancelled);
                }
                Either::Second(Either::Second(Ok(Ok(false)) | Ok(Err(_)) | Err(_))) => {
                    peers_failed = peers_failed.saturating_add(1);
                }
            }
        }

        Ok(AnnounceShardOutcome {
            shard_id: shard_id.clone(),
            peers_contacted,
            peers_accepted,
            peers_failed,
        })
    }

    pub(crate) async fn reconcile_once(
        &self,
        cancel: &ShardReplicationCancel,
    ) -> Result<ShardReconciliationReport, ShardReplicationError> {
        if self.shard_runtime.is_shut_down() {
            return Err(ShardReplicationError::ShutDown);
        }
        if cancel.is_cancelled() {
            return Err(ShardReplicationError::Cancelled);
        }

        let _pass_permit = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.shard_reconcile_gate.acquire()),
        )
        .await
        {
            Either::First(()) => return Err(ShardReplicationError::Cancelled),
            Either::Second(Err(_)) => return Err(ShardReplicationError::ShutDown),
            Either::Second(Ok(permit)) => permit,
        };

        if self.shard_runtime.is_shut_down() {
            return Err(ShardReplicationError::ShutDown);
        }
        if cancel.is_cancelled() {
            return Err(ShardReplicationError::Cancelled);
        }

        let mut work_guard = ShardPassWorkGuard::new(&self.shard_control);
        let result = self
            .reconcile_once_locked(cancel, work_guard.work_mut())
            .await;
        match &result {
            Ok(_) => work_guard.finish_success(),
            Err(err) => work_guard.finish_failure(err),
        }
        result
    }

    #[allow(clippy::too_many_lines)]
    async fn reconcile_once_locked(
        &self,
        cancel: &ShardReplicationCancel,
        work: &mut ShardPassWork,
    ) -> Result<ShardReconciliationReport, ShardReplicationError> {
        let mut tainted_peers: BTreeSet<PeerId> = BTreeSet::new();
        let ordered_peers = self.order_known_peers(&tainted_peers);

        let mut discovered_holders: BTreeMap<ShardId, Vec<PeerId>> = BTreeMap::new();
        let mut peers_listed_cleanly: BTreeSet<PeerId> = BTreeSet::new();
        let mut shards_discovered = 0usize;

        if self.config.discover_shards_from_peers && !ordered_peers.is_empty() {
            for peer in &ordered_peers {
                if cancel.is_cancelled() {
                    return Err(ShardReplicationError::Cancelled);
                }
                if tainted_peers.contains(peer) {
                    continue;
                }
                let call_token = cancel.call_token();
                let _guard = call_token.drop_guard();
                let opts = CallOptions::new(self.request_timeout, MAX_LIST_SHARDS_RESPONSE_BYTES)
                    .with_idempotent(true)
                    .with_cancel(call_token);
                let fut = self.peer_client.list_shards_with_options(peer, opts);
                match select_biased(
                    pin!(cancel.cancelled()),
                    pin!(timeout(&*self.clock, self.request_timeout, fut)),
                )
                .await
                {
                    Either::First(()) => return Err(ShardReplicationError::Cancelled),
                    Either::Second(Ok(Ok(shards))) => {
                        // Only treat OP_LIST_SHARDS as an exhaustive negative
                        // inventory when strictly below the wire-frame ceiling:
                        // peers holding >= MAX_LIST_SHARDS_ENTRIES shards
                        // truncate their response, so explicitly tracked shards
                        // absent from the list must still be probed via
                        // OP_HAS_SHARD.
                        if shards.len() < MAX_LIST_SHARDS_ENTRIES {
                            peers_listed_cleanly.insert(peer.clone());
                        }
                        for shard_id in shards {
                            let quarantined = self
                                .shard_runtime
                                .is_shard_quarantined(&shard_id)
                                .await
                                .map_err(ShardReplicationError::LocalStore)?;
                            if quarantined {
                                continue;
                            }
                            discovered_holders
                                .entry(shard_id.clone())
                                .or_default()
                                .push(peer.clone());
                            if self.shard_control.admit_discovered_shard(shard_id) {
                                shards_discovered = shards_discovered.saturating_add(1);
                                work.shards_discovered = work.shards_discovered.saturating_add(1);
                            }
                        }
                    }
                    Either::Second(Ok(Err(PeerClientError::Transport(
                        TransportError::Cancelled,
                    )))) => {
                        return Err(ShardReplicationError::Cancelled);
                    }
                    Either::Second(Ok(Err(err))) => {
                        if err.should_penalize_peer() {
                            tainted_peers.insert(peer.clone());
                            work.peer_faults = work.peer_faults.saturating_add(1);
                        }
                    }
                    Either::Second(Err(_timeout)) => {}
                }
            }
        }

        let tracked_shards = self.shard_control.tracked_shards_with_gen_snapshot();
        let mut report = ShardReconciliationReport {
            shards_discovered,
            shards: Vec::with_capacity(tracked_shards.len()),
            ..ShardReconciliationReport::default()
        };

        for (shard_id, track_gen, shard_cancel) in tracked_shards {
            if cancel.is_cancelled() {
                return Err(ShardReplicationError::Cancelled);
            }
            if shard_cancel.is_cancelled()
                || !self.shard_control.is_tracked_at_gen(&shard_id, track_gen)
            {
                continue;
            }

            let Some(single) = self
                .reconcile_single_shard(
                    &shard_id,
                    track_gen,
                    &shard_cancel,
                    &ordered_peers,
                    &peers_listed_cleanly,
                    &discovered_holders,
                    &mut tainted_peers,
                    work,
                    cancel,
                )
                .await?
            else {
                continue;
            };

            match single.action {
                ShardReconciliationAction::Admitted => {
                    report.shards_admitted = report.shards_admitted.saturating_add(1);
                }
                ShardReconciliationAction::RepairedInPlace => {
                    report.shards_repaired = report.shards_repaired.saturating_add(1);
                }
                ShardReconciliationAction::Quarantined => {
                    report.shards_quarantined = report.shards_quarantined.saturating_add(1);
                }
                ShardReconciliationAction::BudgetExhausted => {
                    report.budget_exhausted = true;
                }
                ShardReconciliationAction::AlreadyComplete
                | ShardReconciliationAction::SufficientReplicas
                | ShardReconciliationAction::AcceptanceCapExceeded
                | ShardReconciliationAction::UnknownChildren
                | ShardReconciliationAction::NoEligibleHolders
                | ShardReconciliationAction::AdmissionInProgress => {}
            }
            report.objects_pulled = report
                .objects_pulled
                .saturating_add(single.objects_fetched)
                .saturating_add(single.objects_repaired);
            report.objects_deduplicated = report
                .objects_deduplicated
                .saturating_add(single.objects_deduplicated);
            report.accepted_storage_delta_bytes = report
                .accepted_storage_delta_bytes
                .saturating_add(single.accepted_storage_delta_bytes);
            report.wire_bytes_received = report
                .wire_bytes_received
                .saturating_add(single.wire_bytes_received);
            report
                .penalized_peers
                .extend(single.penalized_peers.iter().cloned());
            report.shards.push(single);
        }

        report.penalized_peers.extend(tainted_peers);
        Ok(report)
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn reconcile_single_shard(
        &self,
        shard_id: &ShardId,
        track_gen: u64,
        shard_cancel: &CancellationToken,
        ordered_peers: &[PeerId],
        peers_listed_cleanly: &BTreeSet<PeerId>,
        discovered_holders: &BTreeMap<ShardId, Vec<PeerId>>,
        tainted_peers: &mut BTreeSet<PeerId>,
        work: &mut ShardPassWork,
        cancel: &ShardReplicationCancel,
    ) -> Result<Option<SingleShardReconciliationReport>, ShardReplicationError> {
        let is_stale = || {
            shard_cancel.is_cancelled()
                || !self.shard_control.is_tracked_at_gen(shard_id, track_gen)
        };

        if self.shard_runtime.is_shut_down() {
            return Err(ShardReplicationError::ShutDown);
        }
        if cancel.is_cancelled() {
            return Err(ShardReplicationError::Cancelled);
        }
        if is_stale() {
            return Ok(None);
        }

        let mut entry = SingleShardReconciliationReport {
            shard_id: shard_id.clone(),
            action: ShardReconciliationAction::NoEligibleHolders,
            observed_replicas: 0,
            local_complete_after: false,
            objects_fetched: 0,
            objects_repaired: 0,
            objects_deduplicated: 0,
            accepted_storage_delta_bytes: 0,
            wire_bytes_received: 0,
            penalized_peers: BTreeSet::new(),
        };

        // 1. Pre-flight permanent quarantine check (0 peer bytes).
        let quarantined = match select_biased(
            pin!(cancel.cancelled()),
            pin!(select_biased(
                pin!(shard_cancel.cancelled()),
                pin!(self.shard_runtime.is_shard_quarantined(shard_id)),
            )),
        )
        .await
        {
            Either::First(()) => return Err(ShardReplicationError::Cancelled),
            Either::Second(Either::First(())) => return Ok(None),
            Either::Second(Either::Second(res)) => {
                res.map_err(ShardReplicationError::LocalStore)?
            }
        };
        if quarantined {
            entry.action = ShardReconciliationAction::Quarantined;
            return Ok(Some(entry));
        }

        if is_stale() {
            return Ok(None);
        }

        // 2. Audit local retention & structural completeness.
        let mut needs_in_place_repair = false;
        let verify_res = match select_biased(
            pin!(cancel.cancelled()),
            pin!(select_biased(
                pin!(shard_cancel.cancelled()),
                pin!(
                    self.shard_runtime
                        .verify_retained_shard(shard_id, &self.config.admission_options)
                ),
            )),
        )
        .await
        {
            Either::First(()) => return Err(ShardReplicationError::Cancelled),
            Either::Second(Either::First(())) => return Ok(None),
            Either::Second(Either::Second(res)) => res,
        };
        if is_stale() {
            return Ok(None);
        }
        match verify_res {
            Ok(ShardRetentionStatus::Quarantined(_)) => {
                entry.action = ShardReconciliationAction::Quarantined;
                return Ok(Some(entry));
            }
            Ok(status) if status.is_durable_complete_replica() => {
                let remote_count = discovered_holders.get(shard_id).map_or(0, Vec::len);
                entry.action = ShardReconciliationAction::AlreadyComplete;
                entry.observed_replicas = remote_count.saturating_add(1);
                entry.local_complete_after = true;
                return Ok(Some(entry));
            }
            Ok(ShardRetentionStatus::Retained { .. }) => {
                // Previously retained shard is locally incomplete or had
                // non-durable/corrupt objects: repair in place.
                needs_in_place_repair = true;
            }
            Ok(ShardRetentionStatus::NotRetained | ShardRetentionStatus::Unflushed) => {}
            Err(ShardVerificationError::LocalStore(LocalStoreError::CorruptLocalData(_))) => {
                needs_in_place_repair = true;
            }
            Err(ShardVerificationError::LocalStore(err)) => {
                return Err(ShardReplicationError::LocalStore(err));
            }
            Err(_) => {
                needs_in_place_repair = true;
            }
        }

        // 3. Determine remote durable complete replica holders via discovered
        //    OP_LIST_SHARDS results and OP_HAS_SHARD probes for any unprobed
        //    peers.
        let mut confirmed_holders: Vec<PeerId> = Vec::new();
        let mut confirmed_holder_set: BTreeSet<PeerId> = BTreeSet::new();
        let mut fallback_peers: Vec<PeerId> = Vec::new();

        if let Some(listed) = discovered_holders.get(shard_id) {
            for peer in listed {
                if !tainted_peers.contains(peer) && confirmed_holder_set.insert(peer.clone()) {
                    confirmed_holders.push(peer.clone());
                }
            }
        }

        for peer in ordered_peers {
            if cancel.is_cancelled() {
                return Err(ShardReplicationError::Cancelled);
            }
            if is_stale() {
                return Ok(None);
            }
            if tainted_peers.contains(peer)
                || peers_listed_cleanly.contains(peer)
                || confirmed_holder_set.contains(peer)
            {
                continue;
            }
            let call_token = cancel.call_token();
            let _guard = call_token.drop_guard();
            let opts = CallOptions::new(self.request_timeout, HAS_SHARD_RESPONSE_BYTES)
                .with_idempotent(true)
                .with_cancel(call_token);
            let fut = self
                .peer_client
                .has_shard_with_options(peer, shard_id, opts);
            match select_biased(
                pin!(cancel.cancelled()),
                pin!(select_biased(
                    pin!(shard_cancel.cancelled()),
                    pin!(timeout(&*self.clock, self.request_timeout, fut)),
                )),
            )
            .await
            {
                Either::First(()) => return Err(ShardReplicationError::Cancelled),
                Either::Second(Either::First(())) => return Ok(None),
                Either::Second(Either::Second(Ok(Ok(resp)))) => {
                    if resp.is_durable_complete_replica()
                        && confirmed_holder_set.insert(peer.clone())
                    {
                        confirmed_holders.push(peer.clone());
                    }
                }
                Either::Second(Either::Second(Ok(Err(PeerClientError::Transport(
                    TransportError::Cancelled,
                ))))) => {
                    if self.shard_runtime.is_shut_down() {
                        return Err(ShardReplicationError::ShutDown);
                    }
                    if cancel.is_cancelled() {
                        return Err(ShardReplicationError::Cancelled);
                    }
                    if is_stale() {
                        return Ok(None);
                    }
                    return Err(ShardReplicationError::Cancelled);
                }
                Either::Second(Either::Second(Ok(Err(err)))) => {
                    if err.should_penalize_peer() {
                        tainted_peers.insert(peer.clone());
                        entry.penalized_peers.insert(peer.clone());
                        work.peer_faults = work.peer_faults.saturating_add(1);
                    } else if matches!(
                        err,
                        PeerClientError::Transport(
                            TransportError::TimedOut | TransportError::Overloaded
                        )
                    ) {
                        fallback_peers.push(peer.clone());
                    }
                }
                Either::Second(Either::Second(Err(_timeout))) => {
                    fallback_peers.push(peer.clone());
                }
            }
        }

        if cancel.is_cancelled() {
            return Err(ShardReplicationError::Cancelled);
        }
        if is_stale() {
            return Ok(None);
        }

        let remote_replicas = confirmed_holders.len();
        entry.observed_replicas = remote_replicas;

        let volunteered =
            self.config.volunteer_all_tracked_shards || self.shard_control.is_volunteered(shard_id);
        let should_pull =
            needs_in_place_repair || volunteered || remote_replicas < self.config.k_target;

        if !should_pull {
            entry.action = ShardReconciliationAction::SufficientReplicas;
            return Ok(Some(entry));
        }

        if confirmed_holders.is_empty() && fallback_peers.is_empty() {
            entry.action = ShardReconciliationAction::NoEligibleHolders;
            return Ok(Some(entry));
        }

        // 4. Execute #87's five-stage deduplicating admission/repair pipeline
        //    over bare-ShardId peer wire operations.
        let fetch_source = PeerShardFetchSource::new(
            Arc::clone(&self.transport),
            confirmed_holders,
            fallback_peers,
            self.request_timeout,
            self.policy,
        );

        let admission_res = self
            .shard_runtime
            .admit_shard_inner(
                shard_id,
                &fetch_source,
                &self.config.admission_options,
                Some(cancel.call_token()),
                Some(ShardTrackGuard {
                    track_gen,
                    cancel: shard_cancel.clone(),
                }),
            )
            .await;

        match admission_res {
            Ok(outcome) => {
                entry.objects_fetched = outcome.fetched_missing_objects.len();
                entry.objects_repaired = outcome.repaired_corrupt_objects.len();
                entry.objects_deduplicated = outcome.deduplicated_objects.len();
                entry.accepted_storage_delta_bytes = outcome.accepted_storage_delta_bytes;
                entry.wire_bytes_received = outcome.telemetry.wire_bytes_received;
                entry
                    .penalized_peers
                    .extend(outcome.telemetry.penalized_peers.iter().cloned());
                tainted_peers.extend(outcome.telemetry.penalized_peers.iter().cloned());
                entry.observed_replicas = remote_replicas.saturating_add(1);
                entry.local_complete_after = true;

                let is_repair =
                    needs_in_place_repair || !outcome.repaired_corrupt_objects.is_empty();
                entry.action = if is_repair {
                    work.shards_repaired = work.shards_repaired.saturating_add(1);
                    ShardReconciliationAction::RepairedInPlace
                } else {
                    work.shards_admitted = work.shards_admitted.saturating_add(1);
                    ShardReconciliationAction::Admitted
                };

                work.objects_pulled = work
                    .objects_pulled
                    .saturating_add((entry.objects_fetched + entry.objects_repaired) as u64);
                work.objects_deduplicated = work
                    .objects_deduplicated
                    .saturating_add(entry.objects_deduplicated as u64);
                work.bytes_accepted = work
                    .bytes_accepted
                    .saturating_add(entry.accepted_storage_delta_bytes);
                work.wire_bytes_received = work
                    .wire_bytes_received
                    .saturating_add(entry.wire_bytes_received);
                work.peer_faults = work
                    .peer_faults
                    .saturating_add(u64::from(outcome.telemetry.peer_faults));
                Ok(Some(entry))
            }
            Err(err) => {
                if let Some(tel) = err.telemetry() {
                    entry.wire_bytes_received = tel.wire_bytes_received;
                    entry
                        .penalized_peers
                        .extend(tel.penalized_peers.iter().cloned());
                    tainted_peers.extend(tel.penalized_peers.iter().cloned());
                    work.wire_bytes_received = work
                        .wire_bytes_received
                        .saturating_add(tel.wire_bytes_received);
                    work.peer_faults = work.peer_faults.saturating_add(u64::from(tel.peer_faults));
                }

                match err {
                    ShardAdmissionError::ShutDown => Err(ShardReplicationError::ShutDown),
                    ShardAdmissionError::Cancelled { .. } => {
                        if self.shard_runtime.is_shut_down() {
                            Err(ShardReplicationError::ShutDown)
                        } else if cancel.is_cancelled() {
                            Err(ShardReplicationError::Cancelled)
                        } else if is_stale() {
                            Ok(None)
                        } else {
                            Err(ShardReplicationError::Cancelled)
                        }
                    }
                    ShardAdmissionError::AdmissionInProgress { .. } => {
                        entry.action = ShardReconciliationAction::AdmissionInProgress;
                        Ok(Some(entry))
                    }
                    ShardAdmissionError::Quarantined { .. } => {
                        entry.action = ShardReconciliationAction::Quarantined;
                        Ok(Some(entry))
                    }
                    ShardAdmissionError::Verification { quarantined, .. } if quarantined => {
                        // Provable post-CID publisher fault: ShardId is now
                        // permanently quarantined without penalizing honest
                        // serving peers.
                        work.shards_quarantined = work.shards_quarantined.saturating_add(1);
                        entry.action = ShardReconciliationAction::Quarantined;
                        Ok(Some(entry))
                    }
                    ShardAdmissionError::AcceptanceCapExceeded { .. } => {
                        entry.action = ShardReconciliationAction::AcceptanceCapExceeded;
                        Ok(Some(entry))
                    }
                    ShardAdmissionError::UnknownChildren { .. } => {
                        work.unknown_children_encounters =
                            work.unknown_children_encounters.saturating_add(1);
                        entry.action = ShardReconciliationAction::UnknownChildren;
                        Ok(Some(entry))
                    }
                    ShardAdmissionError::LocalStore {
                        source: LocalStoreError::CapacityExceeded { .. },
                        ..
                    } => {
                        work.budget_exhausted = true;
                        entry.action = ShardReconciliationAction::BudgetExhausted;
                        Ok(Some(entry))
                    }
                    ShardAdmissionError::LocalStore { source, .. } => {
                        Err(ShardReplicationError::LocalStore(source))
                    }
                    ShardAdmissionError::IncompleteRollback { source, .. } => match *source {
                        ShardAdmissionError::ShutDown => Err(ShardReplicationError::ShutDown),
                        ShardAdmissionError::Cancelled { .. } => {
                            if self.shard_runtime.is_shut_down() {
                                Err(ShardReplicationError::ShutDown)
                            } else if cancel.is_cancelled() {
                                Err(ShardReplicationError::Cancelled)
                            } else if is_stale() {
                                Ok(None)
                            } else {
                                Err(ShardReplicationError::Cancelled)
                            }
                        }
                        ShardAdmissionError::LocalStore { source: local, .. } => {
                            Err(ShardReplicationError::LocalStore(local))
                        }
                        other if other.is_quarantined() => {
                            work.shards_quarantined = work.shards_quarantined.saturating_add(1);
                            entry.action = ShardReconciliationAction::Quarantined;
                            Ok(Some(entry))
                        }
                        _ => {
                            entry.action = ShardReconciliationAction::NoEligibleHolders;
                            Ok(Some(entry))
                        }
                    },
                    ShardAdmissionError::Verification { .. }
                    | ShardAdmissionError::UnverifiableOwnedObjects { .. }
                    | ShardAdmissionError::IncompleteAfterFetch { .. }
                    | ShardAdmissionError::WireIntakeBudgetExceeded { .. }
                    | ShardAdmissionError::PeerFetchExhausted { .. } => {
                        entry.action = ShardReconciliationAction::NoEligibleHolders;
                        Ok(Some(entry))
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Host public shard-wire & full-copy shard-replication APIs
// ---------------------------------------------------------------------------

impl Host {
    /// Construct a live bare-`ShardId` peer wire [`PeerShardFetchSource`]
    /// using this host's injected [`PeerTransport`], trying `preferred_peers`
    /// first and falling back to this host's configured `known_peers`.
    #[must_use]
    pub fn peer_shard_fetch_source(&self, preferred_peers: Vec<PeerId>) -> PeerShardFetchSource {
        let fallback_peers = self.known_peers();
        PeerShardFetchSource::new(
            Arc::clone(&self.transport),
            preferred_peers,
            fallback_peers,
            self.config.request_timeout,
            self.config.policy,
        )
    }

    /// Seed an explicitly supplied locally built [`BuiltShard`] whose edition
    /// objects already exist in this host's [`LocalStore`], running `#87`'s
    /// full five-stage verification, structural link audit, and durable
    /// `LocalStore::flush()` with zero network traffic.
    ///
    /// # Errors
    ///
    /// Returns [`ShardAdmissionError`] if any object is missing/corrupt, fails
    /// structural verification, or exceeds capacity/acceptance bounds.
    pub async fn admit_built_shard(
        &self,
        built: &BuiltShard,
        options: &ShardAdmissionOptions,
    ) -> Result<ShardAdmissionOutcome, ShardAdmissionError> {
        let source = BuiltShardFetchSource::from_built_shard(built);
        self.admit_shard(built.shard_id(), &source, options).await
    }

    /// Pull and durably admit bare `shard_id` from remote peers over
    /// bare-`ShardId` peer wire operations (`OP_GET_SHARD_DESCRIPTOR`,
    /// `OP_GET_MANIFEST_PAGE`, and chunked `OP_GET_SHARD_OBJECTS`), trying
    /// `preferred_peers` first and failing over across `known_peers`.
    ///
    /// # Errors
    ///
    /// Returns [`ShardAdmissionError`] with ADR 0014 four-way fault
    /// attribution.
    pub async fn pull_shard_from_peers(
        &self,
        shard_id: &ShardId,
        preferred_peers: Vec<PeerId>,
        options: &ShardAdmissionOptions,
    ) -> Result<ShardAdmissionOutcome, ShardAdmissionError> {
        let source = self.peer_shard_fetch_source(preferred_peers);
        self.admit_shard(shard_id, &source, options).await
    }

    /// Track bare `shard_id` for full-copy shard replication and repair
    /// (clearing any prior local release suppression).
    ///
    /// # Errors
    ///
    /// Returns [`ShardReplicationError::UnverifiableShardId`] or
    /// [`ShardReplicationError::TrackedShardsFull`].
    pub fn track_shard(&self, shard_id: ShardId) -> Result<bool, ShardReplicationError> {
        validate_cid_verifiable(shard_id.as_cid(), self.config.policy)?;
        let already = self
            .shard_control
            .tracked_shards_snapshot()
            .contains(&shard_id);
        if !self.shard_control.track_shard(shard_id.clone(), true) {
            return Err(ShardReplicationError::TrackedShardsFull {
                shard_id,
                limit: self.shard_control.max_tracked_shards(),
            });
        }
        Ok(!already)
    }

    /// Stop tracking (and unvolunteer) bare `shard_id`.
    pub fn untrack_shard(&self, shard_id: &ShardId) -> bool {
        self.shard_control.untrack_shard(shard_id)
    }

    /// Return canonically sorted bare [`ShardId`]s currently tracked for
    /// full-copy shard replication.
    #[must_use]
    pub fn tracked_shards(&self) -> Vec<ShardId> {
        self.shard_control.tracked_shards_snapshot()
    }

    /// Return the configured maximum tracked-shard limit.
    #[must_use]
    pub fn max_tracked_shards(&self) -> usize {
        self.shard_control.max_tracked_shards()
    }

    /// Return canonically sorted deliberately released bare [`ShardId`]s
    /// currently suppressed from automatic re-admission.
    #[must_use]
    pub fn released_shards(&self) -> Vec<ShardId> {
        self.shard_control.released_shards_snapshot()
    }

    /// Return the configured maximum released-shard suppression limit.
    #[must_use]
    pub fn max_released_shards(&self) -> usize {
        self.shard_control.max_released_shards()
    }

    /// Explicitly volunteer spare local capacity for bare `shard_id` (also
    /// tracking it and clearing any prior local release suppression).
    ///
    /// # Errors
    ///
    /// Returns [`ShardReplicationError::UnverifiableShardId`] or
    /// [`ShardReplicationError::TrackedShardsFull`].
    pub fn volunteer_shard(&self, shard_id: ShardId) -> Result<bool, ShardReplicationError> {
        validate_cid_verifiable(shard_id.as_cid(), self.config.policy)?;
        let already = self.shard_control.is_volunteered(&shard_id);
        if !self.shard_control.volunteer_shard(shard_id.clone(), true) {
            return Err(ShardReplicationError::TrackedShardsFull {
                shard_id,
                limit: self.shard_control.max_tracked_shards(),
            });
        }
        Ok(!already)
    }

    /// Stop volunteering spare capacity for `shard_id` (keeping it tracked).
    pub fn unvolunteer_shard(&self, shard_id: &ShardId) -> bool {
        self.shard_control.unvolunteer_shard(shard_id)
    }

    /// Return canonically sorted volunteered bare [`ShardId`]s.
    #[must_use]
    pub fn volunteered_shards(&self) -> Vec<ShardId> {
        self.shard_control.volunteered_shards_snapshot()
    }

    /// Broadcast an advisory `OP_ANNOUNCE_SHARD` notification for bare
    /// `shard_id` to all known peers.
    ///
    /// # Errors
    ///
    /// Returns [`ShardReplicationError`] on shutdown, cancellation,
    /// unverifiable `ShardId`, or tracked-shard table overflow.
    pub async fn announce_shard(
        &self,
        shard_id: &ShardId,
    ) -> Result<AnnounceShardOutcome, ShardReplicationError> {
        if self.is_shut_down() {
            return Err(ShardReplicationError::ShutDown);
        }
        let cancel = ShardReplicationCancel::host_only(self.tasks.cancellation_token());
        self.shard_replication_engine
            .announce_shard(shard_id, &cancel)
            .await
    }

    /// Broadcast an advisory `OP_ANNOUNCE_SHARD` notification for bare
    /// `shard_id` with cooperative caller cancellation.
    ///
    /// # Errors
    ///
    /// Returns [`ShardReplicationError`].
    pub async fn announce_shard_with_cancel(
        &self,
        shard_id: &ShardId,
        cancel: CancellationToken,
    ) -> Result<AnnounceShardOutcome, ShardReplicationError> {
        if self.is_shut_down() {
            return Err(ShardReplicationError::ShutDown);
        }
        let combined = ShardReplicationCancel::combined(self.tasks.cancellation_token(), cancel);
        self.shard_replication_engine
            .announce_shard(shard_id, &combined)
            .await
    }

    /// Execute one serialized full-copy shard reconciliation and repair pass.
    ///
    /// # Errors
    ///
    /// Returns [`ShardReplicationError`] on shutdown, cancellation, or
    /// non-capacity local storage failure.
    pub async fn reconcile_shards_once(
        &self,
    ) -> Result<ShardReconciliationReport, ShardReplicationError> {
        if self.is_shut_down() {
            return Err(ShardReplicationError::ShutDown);
        }
        let cancel = ShardReplicationCancel::host_only(self.tasks.cancellation_token());
        self.shard_replication_engine.reconcile_once(&cancel).await
    }

    /// Execute one serialized full-copy shard reconciliation and repair pass
    /// with cooperative caller cancellation.
    ///
    /// # Errors
    ///
    /// Returns [`ShardReplicationError`].
    pub async fn reconcile_shards_once_with_cancel(
        &self,
        cancel: CancellationToken,
    ) -> Result<ShardReconciliationReport, ShardReplicationError> {
        if self.is_shut_down() {
            return Err(ShardReplicationError::ShutDown);
        }
        let combined = ShardReplicationCancel::combined(self.tasks.cancellation_token(), cancel);
        self.shard_replication_engine
            .reconcile_once(&combined)
            .await
    }

    /// Return a deterministic snapshot of cumulative shard replication stats.
    #[must_use]
    pub fn shard_replication_stats(&self) -> ShardReplicationStats {
        self.shard_control.stats_snapshot()
    }

    /// Return the most recent non-cancelled shard replication error, if any.
    #[must_use]
    pub fn last_shard_replication_error(&self) -> Option<ShardReplicationError> {
        self.shard_control.last_error_snapshot()
    }

    /// Return exact canonical per-host shard-replication protocol state
    /// diagnostics.
    #[must_use]
    pub fn shard_protocol_state_diagnostics(&self) -> ShardProtocolStateDiagnostics {
        self.shard_control.diagnostics()
    }
}
