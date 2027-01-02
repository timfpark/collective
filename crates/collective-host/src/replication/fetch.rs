//! Peer probes, verified object pulls, and local reads and writes for a root pass.

use std::collections::BTreeSet;
use std::pin::pin;
use std::sync::Arc;

use collective_object::{Cid, ObjectEnvelope, ObjectError, decode_envelope};
use collective_runtime::{CancellationToken, Either, select_biased, timeout};
use collective_storage::{CompletenessStatus, LocalStoreError};
use collective_transport::{Bytes, CallOptions, PeerId, TransportError};

use crate::peer::PeerClientError;
use crate::wire::HAS_OBJECT_RESPONSE_BYTES;

use super::partial_holdings::EnsurePartialHoldingLocked;
use super::{
    CompletenessCheckError, PassWork, ReplicationCancel, ReplicationEngine, ReplicationError,
    ReplicationEvent, evaluate_durable_completeness,
};

pub(super) struct ObjectProbeSummary {
    pub(super) present_holders: Vec<PeerId>,
    pub(super) present_count: usize,
    pub(super) complete_copy_count: usize,
}

pub(super) enum PulledObject {
    Valid {
        raw_bytes: Bytes,
        envelope: ObjectEnvelope,
    },
    UnknownEnvelope,
    Unavailable,
    Stale,
}

pub(super) enum StorePullOutcome {
    Stored { newly_inserted: bool },
    AlreadyDurable { metadata_needs_flush: bool },
    BudgetExhausted,
    RootStale,
}

/// Why the reconciler decided to fetch an object, before any retries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FetchStoreIntent {
    InspectLinksOnly,
    RepairCorruptInPlace,
    StoreVolunteered,
    StoreUnderReplicated,
}

impl ReplicationEngine {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn probe_peers_for_object(
        &self,
        root_cid: &Cid,
        track_gen: u64,
        root_cancel: &CancellationToken,
        cid: &Cid,
        ordered_peers: &[PeerId],
        tainted_peers: &mut BTreeSet<PeerId>,
        cancel: &ReplicationCancel,
    ) -> Result<Option<ObjectProbeSummary>, ReplicationError> {
        self.observe(root_cid, cid, ReplicationEvent::Probing);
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
                    #[cfg(feature = "replication-trial")]
                    if cid == root_cid
                        && let Some(trial) = &self.deferral
                    {
                        trial.reply(root_cid, peer, resp.is_complete_copy());
                    }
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
        self.observe(
            root_cid,
            cid,
            ReplicationEvent::Probed {
                present: present_count,
                complete: complete_copy_count,
            },
        );
        Ok(Some(ObjectProbeSummary {
            present_holders,
            present_count,
            complete_copy_count,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn fetch_verified_object_for_replication(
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
    pub(super) async fn store_pulled_object(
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

    pub(super) async fn eval_local_completeness(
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

    pub(super) async fn is_local_object_durable(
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

    pub(super) async fn read_local_object(
        &self,
        cid: &Cid,
        cancel: &ReplicationCancel,
    ) -> Result<Result<Arc<[u8]>, LocalStoreError>, ReplicationError> {
        match select_biased(pin!(cancel.cancelled()), pin!(self.store.get_object(cid))).await {
            Either::First(()) => Err(ReplicationError::Cancelled),
            Either::Second(res) => Ok(res),
        }
    }

    pub(super) async fn read_storage_usage(
        &self,
        cancel: &ReplicationCancel,
    ) -> Result<collective_storage::StorageUsage, ReplicationError> {
        match select_biased(pin!(cancel.cancelled()), pin!(self.store.storage_usage())).await {
            Either::First(()) => Err(ReplicationError::Cancelled),
            Either::Second(Ok(usage)) => Ok(usage),
            Either::Second(Err(err)) => Err(ReplicationError::LocalStore(err)),
        }
    }
}
