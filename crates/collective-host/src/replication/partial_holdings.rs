//! Detached subtree ownership, per-root flushes, and cleanup of stale writes
//! under the host storage write gate.

use std::collections::{BTreeSet, VecDeque};
use std::pin::pin;
use std::sync::Arc;

use collective_object::{Cid, ObjectError, verify_and_decode_envelope};
use collective_runtime::{Either, select_biased};
use collective_storage::LocalStoreError;

use crate::peer::validate_cid_verifiable;
use crate::retire::{
    PARTIAL_HOLDINGS_NAMESPACE, RetentionContext, RetireError, decode_partial_holdings,
    encode_partial_holdings,
};

use super::control_state::StaleWriteDisposition;
use super::{ReplicationCancel, ReplicationEngine, ReplicationError};

pub(super) enum EnsurePartialHoldingOutcome {
    AlreadyRecorded { durable: bool },
    Recorded,
    BudgetExhausted,
    ObjectMissing,
    ObjectCorrupt,
    RootStale,
}

pub(super) enum EnsurePartialHoldingLocked {
    AlreadyRecorded { durable: bool },
    Recorded { prev_raw: Option<Arc<[u8]>> },
    BudgetExhausted,
}

impl ReplicationEngine {
    pub(super) async fn ensure_partial_holding_locked(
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

    pub(super) async fn restore_partial_holdings_metadata_locked(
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

    pub(super) async fn ensure_detached_partial_holding_for_root(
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

    pub(super) async fn has_unflushed_partial_holdings_for_root(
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

    pub(super) async fn flush_local_store_for_root(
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

    pub(super) async fn cleanup_stale_volatile_writes(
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

        // A re-tracked root owns its detached subtrees even though the pass
        // that discovered them is stale.
        if let Some(prev_meta) = pass_partial_holdings_prev.take()
            && !self
                .control_state
                .tracked_roots_snapshot()
                .contains(root_cid)
        {
            match select_biased(
                pin!(cancel.cancelled()),
                pin!(self.restore_partial_holdings_metadata_locked(root_cid, prev_meta)),
            )
            .await
            {
                Either::First(()) => return Err(ReplicationError::Cancelled),
                Either::Second(result) => result?,
            }
        }

        let mut candidates = Vec::new();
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
            if !is_pinned {
                candidates.push(cid);
            }
        }
        if candidates.is_empty() {
            return Ok(());
        }

        // Under the write gate, retire only this generation's claim so the
        // pass cannot keep its own orphaned writes alive.
        self.control_state
            .clear_in_flight_pass_writes(root_cid, track_gen);
        let retention = RetentionContext {
            store: self.store.as_ref(),
            control_state: &self.control_state,
            shard_state: &self.shard_state,
            bounds: self.bounds,
            policy: self.policy,
            cancel: &cancel.host,
        };
        let inspect = async {
            let refs = retention
                .collect_retained_shard_protected_refs(None, true)
                .await?;
            retention
                .protected_objects_locked(refs.object_cids, &[])
                .await
        };
        let protected = match select_biased(pin!(cancel.cancelled()), pin!(inspect)).await {
            Either::First(()) | Either::Second(Err(RetireError::ShutDown)) => {
                return Err(ReplicationError::Cancelled);
            }
            Either::Second(Ok(protected)) => protected,
            Either::Second(Err(err)) => {
                return match err.cleanup_store_error() {
                    Some(error) => Err(ReplicationError::LocalStore(error)),
                    None => Ok(()),
                };
            }
        };

        candidates.retain(|cid| !protected.contains(*cid));
        let (committed, _, _deletion_guard) =
            self.shard_state
                .begin_object_deletions(candidates, |cid| cid, None);
        for cid in committed {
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
}
