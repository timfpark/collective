//! ADR 0014 five-stage local deduplicating shard admission and in-place repair
//! pipeline on [`Host`].
//!
//! Coordinates:
//! 1. **Descriptor admission** ([`crate::shard::intake`]): raw-byte `ShardId`
//!    verification, normative [`ShardBounds`], and host-local
//!    [`crate::shard::ShardAcceptanceCaps`].
//! 2. **CID-verified deduplication & incremental reservation**: bounded
//!    canonical Merkle manifest verification, `LocalStore::get_object`
//!    CID-verified inspection (never trusting unverified
//!    `contains_object`/`object_size`), in-place `CorruptLocalData` repair
//!    costing (`raw_byte_length.saturating_sub(corrupt_local_bytes)`), exact
//!    net `LocalStore::put_metadata` growth, and atomic `delta_bytes`
//!    reservation against concurrent admissions.
//! 3. **Bounded intake vs incremental storage accounting**: targeted fetch of
//!    only missing/corrupt CIDs with normative `max_raw_object_bytes` intake
//!    cap, separate wire/retry ceilings, unsolicited/duplicate rejection,
//!    pre-storage CID and `raw_byte_length` checks, and `LocalStore` writes.
//! 4. **Structural audit before `flush()`**: verify the visible link graph
//!    before writing [`SHARD_RETENTION_NAMESPACE`] and flushing the store.
//! 5. **Status and fault attribution**: [`ShardAdmissionError::fault_attribution`]
//!    distinguishes local, peer, policy, and publisher failures. A CID-valid
//!    length contradiction, whether found locally or during a fetch, implicates
//!    the publisher. Discard the incoming bytes before storage and quarantine
//!    the shard, not the serving peer. [`ShardAdmissionError::UnknownChildren`]
//!    prevents a complete replica claim without quarantining the shard.

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::sync::Arc;

use collective_object::{
    Cid, ManifestEntry, ObjectError, ShardBounds, ShardDescriptor, ShardError, ShardId,
    ShardOverflowField, VerifiedManifest, verify_manifest_entry_bytes,
};
use collective_runtime::{CancellationToken, Either, select_biased};
use collective_storage::{
    LocalStoreError, MetadataNamespace, ShardStructuralStatus, ShardVerificationError,
    verify_shard_structural_in_store_with_policy,
};
use collective_transport::{Bytes, PeerId, TransportError};

use crate::host::Host;
use crate::shard::config::{ShardAdmissionOptions, ShardAdmissionOutcome, ShardAdmissionTelemetry};
use crate::shard::error::{ShardAdmissionError, ShardFetchError};
use crate::shard::fetch::{PeerObjectShardFetchSource, ShardFetchRequest, ShardFetchSource};
use crate::shard::intake::{
    AdmissionCancel, ShardTrackGuard, WireStage, account_wire_bytes,
    check_descriptor_acceptance_caps, check_manifest_acceptance_caps,
    map_verifiability_to_shard_error, overflow_admission_err, record_retry,
};
use crate::shard::metadata::{
    RetainedShardKind, RetainedShardRecord, SHARD_DESCRIPTORS_NAMESPACE,
    SHARD_MANIFEST_PAGES_NAMESPACE, SHARD_RETENTION_NAMESPACE, plan_metadata_write,
};
use crate::shard::quarantine::UncommittedWrites;
use crate::shard::release::ArcPageLookup;
use crate::shard::state::{ReservationConflict, ShardRuntime};

struct PendingObjectPlan {
    entry: ManifestEntry,
    is_repair: bool,
    reserved_bytes: u64,
}

struct Stage2Plan {
    reserved_delta_bytes: u64,
    reserved_missing_object_bytes: u64,
    reserved_repair_object_bytes: u64,
    reserved_metadata_bytes: u64,
    deduplicated_objects: BTreeSet<Cid>,
    pending_objects: BTreeMap<Cid, PendingObjectPlan>,
    descriptor_meta_reserved_bytes: u64,
    manifest_meta_reserved_bytes: BTreeMap<Cid, u64>,
    retention_meta_reserved_bytes: u64,
}

impl Host {
    /// Construct a [`PeerObjectShardFetchSource`] combining caller-supplied
    /// raw descriptor and manifest page bytes with live `OP_GET_OBJECT` peer
    /// pulls over this host's injected [`collective_transport::PeerTransport`]
    /// and configured `known_peers`.
    #[must_use]
    pub fn peer_object_fetch_source(
        &self,
        descriptors: BTreeMap<ShardId, Bytes>,
        manifest_pages: BTreeMap<Cid, Bytes>,
    ) -> PeerObjectShardFetchSource {
        PeerObjectShardFetchSource::new(
            descriptors,
            manifest_pages,
            Arc::clone(&self.transport),
            Arc::clone(&self.known_peers),
            self.config.request_timeout,
            self.config.policy,
        )
    }

    /// Execute ADR 0014's five-stage local deduplicating shard admission and
    /// in-place repair pipeline for bare `shard_id`.
    ///
    /// # Errors
    ///
    /// Returns [`ShardAdmissionError`] with four-way ADR 0014 fault
    /// attribution (`Local`, `Peer`, `PolicyGap`, `Publisher`). Only provable
    /// post-CID `Publisher` faults permanently quarantine `shard_id`, and
    /// honest serving peers are never penalized for publisher faults.
    pub async fn admit_shard(
        &self,
        shard_id: &ShardId,
        source: &dyn ShardFetchSource,
        options: &ShardAdmissionOptions,
    ) -> Result<ShardAdmissionOutcome, ShardAdmissionError> {
        self.shard_runtime()
            .admit_shard_inner(shard_id, source, options, None, None)
            .await
    }

    /// Execute ADR 0014's five-stage local deduplicating shard admission and
    /// in-place repair pipeline with cooperative caller cancellation.
    ///
    /// # Errors
    ///
    /// Returns the same [`ShardAdmissionError`] variants as
    /// [`Self::admit_shard`], plus [`ShardAdmissionError::Cancelled`].
    pub async fn admit_shard_with_cancel(
        &self,
        shard_id: &ShardId,
        source: &dyn ShardFetchSource,
        options: &ShardAdmissionOptions,
        cancel: CancellationToken,
    ) -> Result<ShardAdmissionOutcome, ShardAdmissionError> {
        self.shard_runtime()
            .admit_shard_inner(shard_id, source, options, Some(cancel), None)
            .await
    }

    /// Repair a previously retained or partially held shard in place (including
    /// same-length `CorruptLocalData` recovery at zero net object growth even
    /// at 100% storage capacity).
    ///
    /// # Errors
    ///
    /// Returns the same [`ShardAdmissionError`] variants as
    /// [`Self::admit_shard`].
    pub async fn repair_shard(
        &self,
        shard_id: &ShardId,
        source: &dyn ShardFetchSource,
        options: &ShardAdmissionOptions,
    ) -> Result<ShardAdmissionOutcome, ShardAdmissionError> {
        self.admit_shard(shard_id, source, options).await
    }
}

impl ShardRuntime {
    fn is_track_guard_current(
        &self,
        shard_id: &ShardId,
        track_guard: Option<&ShardTrackGuard>,
    ) -> bool {
        track_guard.is_none_or(|guard| {
            !guard.cancel.is_cancelled()
                && self
                    .shard_control
                    .is_tracked_at_gen(shard_id, guard.track_gen)
        })
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) async fn admit_shard_inner(
        &self,
        shard_id: &ShardId,
        source: &dyn ShardFetchSource,
        options: &ShardAdmissionOptions,
        caller_cancel: Option<CancellationToken>,
        track_guard: Option<ShardTrackGuard>,
    ) -> Result<ShardAdmissionOutcome, ShardAdmissionError> {
        if self.is_shut_down() {
            return Err(ShardAdmissionError::ShutDown);
        }

        let cancel = AdmissionCancel::new(
            self.host_cancel(),
            caller_cancel,
            track_guard.as_ref().map(|guard| guard.cancel.clone()),
        );
        let mut telemetry = ShardAdmissionTelemetry::default();
        if cancel.is_cancelled() || !self.is_track_guard_current(shard_id, track_guard.as_ref()) {
            return Err(ShardAdmissionError::cancelled(telemetry));
        }

        // Pre-flight 1: permanent quarantine check (0 peer bytes, 0 writes).
        match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.shard_quarantine_record(shard_id)),
        )
        .await
        {
            Either::First(()) => return Err(ShardAdmissionError::cancelled(telemetry)),
            Either::Second(Ok(Some(record))) => {
                return Err(ShardAdmissionError::Quarantined {
                    shard_id: shard_id.clone(),
                    record,
                });
            }
            Either::Second(Ok(None)) => {}
            Either::Second(Err(source)) => {
                return Err(ShardAdmissionError::local_store(
                    shard_id, source, telemetry,
                ));
            }
        }

        // Pre-flight 2: ensure ShardId itself is verifiable under FormatPolicy
        // before dialing any peer (PolicyGap; never quarantines).
        if let Err(err) = map_verifiability_to_shard_error(shard_id.as_cid(), self.policy) {
            return Err(ShardAdmissionError::unquarantined_verification(
                shard_id,
                ShardVerificationError::Shard(err),
                telemetry,
            ));
        }

        if cancel.is_cancelled() || !self.is_track_guard_current(shard_id, track_guard.as_ref()) {
            return Err(ShardAdmissionError::cancelled(telemetry));
        }

        let reservation_guard = match self.shard_state.try_begin_admission(shard_id.clone()) {
            Ok(guard) => guard,
            Err(ReservationConflict::AlreadyInProgress) => {
                return Err(ShardAdmissionError::AdmissionInProgress {
                    shard_id: shard_id.clone(),
                });
            }
            Err(ReservationConflict::Quarantined(record)) => {
                return Err(ShardAdmissionError::Quarantined {
                    shard_id: shard_id.clone(),
                    record,
                });
            }
            Err(ReservationConflict::CapacityExceeded(source)) => {
                return Err(ShardAdmissionError::local_store(
                    shard_id, source, telemetry,
                ));
            }
        };

        let shard_bounds = options.effective_shard_bounds(self.bounds.max_raw_object_bytes);
        let intake_caps = options.intake_caps;

        // ===================================================================
        // Stage 1: Descriptor admission
        // ===================================================================
        let (descriptor, descriptor_bytes) = match self
            .fetch_and_verify_descriptor(
                shard_id,
                source,
                &shard_bounds,
                intake_caps,
                &cancel,
                &mut telemetry,
            )
            .await
        {
            Ok(pair) => pair,
            Err(err) => {
                reservation_guard.release();
                return Err(err);
            }
        };

        let plan = match descriptor.validate_with_policy(&shard_bounds, self.policy) {
            Ok(plan) => plan,
            Err(err) => {
                let final_err = self
                    .handle_verification_failure(
                        shard_id,
                        ShardVerificationError::Shard(err),
                        true,
                        &mut UncommittedWrites::new(),
                        &reservation_guard,
                        telemetry,
                    )
                    .await;
                return Err(final_err);
            }
        };

        if let Err(err) = check_descriptor_acceptance_caps(
            shard_id,
            &descriptor,
            descriptor_bytes.len(),
            plan.total_pages(),
            options.acceptance_caps,
            &telemetry,
        ) {
            reservation_guard.release();
            return Err(err);
        }

        // ===================================================================
        // Stage 2a: Bounded canonical paged Merkle manifest verification
        // ===================================================================
        let (verified_manifest, manifest_pages) = match self
            .fetch_and_verify_manifest(
                shard_id,
                &descriptor,
                source,
                &shard_bounds,
                intake_caps,
                &cancel,
                &mut telemetry,
            )
            .await
        {
            Ok(pair) => pair,
            Err(err) => {
                reservation_guard.release();
                return Err(err);
            }
        };

        if let Err(err) = check_manifest_acceptance_caps(
            shard_id,
            verified_manifest.page_count(),
            verified_manifest.manifest_metadata_bytes(),
            options.acceptance_caps,
            &telemetry,
        ) {
            reservation_guard.release();
            return Err(err);
        }

        // ===================================================================
        // Stage 2b & 2c: CID-verified deduplication & incremental reservation
        // ===================================================================
        let retention_kind = if descriptor.stop_boundaries().is_empty() {
            RetainedShardKind::CompleteCopy
        } else {
            RetainedShardKind::WholeShard
        };
        let retention_record_bytes =
            Arc::<[u8]>::from(RetainedShardRecord::new(retention_kind).encode().as_slice());

        let stage2_plan = match self
            .prepare_stage2_dedup_and_reserve(
                shard_id,
                &descriptor,
                &descriptor_bytes,
                &verified_manifest,
                &manifest_pages,
                &retention_record_bytes,
                &shard_bounds,
                &cancel,
                &mut telemetry,
            )
            .await
        {
            Ok(stage2) => stage2,
            Err(err) => {
                reservation_guard.release();
                return Err(err);
            }
        };

        let reserved_delta_bytes = stage2_plan.reserved_delta_bytes;
        let reserved_missing_object_bytes = stage2_plan.reserved_missing_object_bytes;
        let reserved_repair_object_bytes = stage2_plan.reserved_repair_object_bytes;
        let reserved_metadata_bytes = stage2_plan.reserved_metadata_bytes;
        let deduplicated_objects = stage2_plan.deduplicated_objects;
        let descriptor_meta_reserved_bytes = stage2_plan.descriptor_meta_reserved_bytes;
        let manifest_meta_reserved_bytes = stage2_plan.manifest_meta_reserved_bytes;
        let retention_meta_reserved_bytes = stage2_plan.retention_meta_reserved_bytes;
        let mut pending_objects = stage2_plan.pending_objects;

        // ===================================================================
        // Stage 3: Targeted fetch (bounded wire intake vs storage delta)
        // ===================================================================
        let mut uncommitted = UncommittedWrites::new();
        let mut accepted_object_delta_bytes: u64 = 0;
        let mut accepted_metadata_delta_bytes: u64 = 0;
        let mut accepted_storage_delta_bytes: u64 = 0;
        let mut fetched_missing_objects: BTreeSet<Cid> = BTreeSet::new();
        let mut repaired_corrupt_objects: BTreeSet<Cid> = BTreeSet::new();
        let mut per_item_retries: BTreeMap<Cid, u32> = BTreeMap::new();
        let mut per_item_excluded: BTreeMap<Cid, BTreeSet<PeerId>> = BTreeMap::new();

        let mut verified_shard_objects: u64 = deduplicated_objects.len() as u64;
        let mut verified_shard_bytes: u64 = deduplicated_objects
            .iter()
            .filter_map(|cid| verified_manifest.get_entry(cid))
            .fold(0u64, |acc, e| acc.saturating_add(e.raw_byte_length()));

        let batch_cap = intake_caps.effective_batch_items();
        let stage3_fetch_cancel = cancel.fetch_token();
        let _stage3_fetch_guard = stage3_fetch_cancel.drop_guard();

        while !pending_objects.is_empty() {
            if cancel.is_cancelled() || !self.is_track_guard_current(shard_id, track_guard.as_ref())
            {
                return Err(self
                    .abort_with_rollback(
                        shard_id,
                        ShardAdmissionError::cancelled(telemetry),
                        &mut uncommitted,
                        &reservation_guard,
                    )
                    .await);
            }

            let batch_cids: Vec<Cid> = pending_objects.keys().take(batch_cap).cloned().collect();
            let focus_cid = batch_cids[0].clone();
            let focus_attempt = per_item_retries.get(&focus_cid).copied().unwrap_or(0);
            let mut excluded_peers = telemetry.penalized_peers.clone();
            if let Some(extra) = per_item_excluded.get(&focus_cid) {
                excluded_peers.extend(extra.iter().cloned());
            }

            let request = ShardFetchRequest {
                shard_id: shard_id.clone(),
                // ADR 0014 Stage 3: ALWAYS normative max_raw_object_bytes —
                // never narrowed to untrusted manifest raw_byte_length or
                // remaining delta_bytes!
                max_item_bytes: shard_bounds.max_raw_object_bytes,
                attempt: focus_attempt,
                excluded_peers,
                cancel: stage3_fetch_cancel.clone(),
            };

            let fetch_res = match select_biased(
                pin!(cancel.cancelled()),
                pin!(source.fetch_objects(&batch_cids, request)),
            )
            .await
            {
                Either::First(()) => {
                    return Err(self
                        .abort_with_rollback(
                            shard_id,
                            ShardAdmissionError::cancelled(telemetry),
                            &mut uncommitted,
                            &reservation_guard,
                        )
                        .await);
                }
                Either::Second(res) => res,
            };

            let batch = match fetch_res {
                Ok(batch) => batch,
                Err(fetch_err) => {
                    if fetch_err.error == TransportError::Cancelled {
                        return Err(self
                            .abort_with_rollback(
                                shard_id,
                                ShardAdmissionError::cancelled(telemetry),
                                &mut uncommitted,
                                &reservation_guard,
                            )
                            .await);
                    }
                    if fetch_err.error == TransportError::MalformedResponse {
                        telemetry.record_peer_penalty(fetch_err.peer.clone());
                    } else if matches!(
                        fetch_err.error,
                        TransportError::NotFound
                            | TransportError::Unreachable
                            | TransportError::Rejected
                    ) && let Some(ref peer) = fetch_err.peer
                    {
                        per_item_excluded
                            .entry(focus_cid.clone())
                            .or_default()
                            .insert(peer.clone());
                    }

                    if let Err(exhausted) = record_retry(
                        shard_id,
                        &focus_cid,
                        &mut per_item_retries,
                        &mut telemetry,
                        intake_caps,
                        Some(fetch_err),
                        None,
                    ) {
                        return Err(self
                            .abort_with_rollback(
                                shard_id,
                                exhausted,
                                &mut uncommitted,
                                &reservation_guard,
                            )
                            .await);
                    }
                    continue;
                }
            };

            if batch.items.is_empty() {
                telemetry.record_peer_penalty(batch.peer.clone());
                if let Err(exhausted) = record_retry(
                    shard_id,
                    &focus_cid,
                    &mut per_item_retries,
                    &mut telemetry,
                    intake_caps,
                    Some(ShardFetchError::new(
                        batch.peer,
                        TransportError::MalformedResponse,
                    )),
                    None,
                ) {
                    return Err(self
                        .abort_with_rollback(
                            shard_id,
                            exhausted,
                            &mut uncommitted,
                            &reservation_guard,
                        )
                        .await);
                }
                continue;
            }

            let batch_wire_bytes: u64 = batch.items.iter().fold(0u64, |acc, item| {
                acc.saturating_add(item.raw_bytes.len() as u64)
            });
            if let Err(wire_err) = account_wire_bytes(
                shard_id,
                &mut telemetry,
                intake_caps,
                WireStage::Object,
                batch_wire_bytes,
            ) {
                return Err(self
                    .abort_with_rollback(shard_id, wire_err, &mut uncommitted, &reservation_guard)
                    .await);
            }

            let batch_peer = batch.peer;
            for item in batch.items {
                // Reject unsolicited CIDs absent from M(S) as peer MalformedResponse.
                if verified_manifest.get_entry(&item.cid).is_none() {
                    telemetry.unsolicited_objects_rejected =
                        telemetry.unsolicited_objects_rejected.saturating_add(1);
                    telemetry.record_peer_penalty(batch_peer.clone());
                    let retry_cid = pending_objects.keys().next().unwrap_or(&focus_cid).clone();
                    if let Err(exhausted) = record_retry(
                        shard_id,
                        &retry_cid,
                        &mut per_item_retries,
                        &mut telemetry,
                        intake_caps,
                        Some(ShardFetchError::new(
                            batch_peer.clone(),
                            TransportError::MalformedResponse,
                        )),
                        None,
                    ) {
                        return Err(self
                            .abort_with_rollback(
                                shard_id,
                                exhausted,
                                &mut uncommitted,
                                &reservation_guard,
                            )
                            .await);
                    }
                    break;
                }

                // Reject unsolicited duplicate CIDs (already intact locally or
                // already accepted earlier in this admission) as peer
                // MalformedResponse.
                let Some(plan_entry) = pending_objects.get(&item.cid) else {
                    telemetry.duplicate_objects_rejected =
                        telemetry.duplicate_objects_rejected.saturating_add(1);
                    telemetry.record_peer_penalty(batch_peer.clone());
                    let retry_cid = pending_objects.keys().next().unwrap_or(&focus_cid).clone();
                    if let Err(exhausted) = record_retry(
                        shard_id,
                        &retry_cid,
                        &mut per_item_retries,
                        &mut telemetry,
                        intake_caps,
                        Some(ShardFetchError::new(
                            batch_peer.clone(),
                            TransportError::MalformedResponse,
                        )),
                        None,
                    ) {
                        return Err(self
                            .abort_with_rollback(
                                shard_id,
                                exhausted,
                                &mut uncommitted,
                                &reservation_guard,
                            )
                            .await);
                    }
                    break;
                };

                // Verify raw CID first (peer fault), then exact raw_byte_length
                // BEFORE storage (publisher fault -> discard pre-storage without
                // penalizing honest peers, rollback, permanently quarantine).
                if let Err(shard_err) = verify_manifest_entry_bytes(
                    &plan_entry.entry,
                    &item.raw_bytes,
                    &shard_bounds,
                    self.policy,
                ) {
                    if shard_err.is_peer_fault() {
                        match shard_err {
                            ShardError::IntegrityMismatch { .. } => {
                                telemetry.cid_integrity_failures =
                                    telemetry.cid_integrity_failures.saturating_add(1);
                            }
                            ShardError::RawRecordTooLarge { .. } => {
                                telemetry.raw_record_too_large_failures =
                                    telemetry.raw_record_too_large_failures.saturating_add(1);
                            }
                            _ => {}
                        }
                        telemetry.record_peer_penalty(batch_peer.clone());
                        let failed_cid = item.cid.clone();
                        if let Err(exhausted) = record_retry(
                            shard_id,
                            &failed_cid,
                            &mut per_item_retries,
                            &mut telemetry,
                            intake_caps,
                            None,
                            Some(shard_err),
                        ) {
                            return Err(self
                                .abort_with_rollback(
                                    shard_id,
                                    exhausted,
                                    &mut uncommitted,
                                    &reservation_guard,
                                )
                                .await);
                        }
                        break;
                    }

                    return Err(self
                        .handle_verification_failure(
                            shard_id,
                            ShardVerificationError::Shard(shard_err),
                            false,
                            &mut uncommitted,
                            &reservation_guard,
                            telemetry,
                        )
                        .await);
                }

                let plan_entry = pending_objects
                    .remove(&item.cid)
                    .expect("verified pending object present");
                let raw_arc: Arc<[u8]> = Arc::from(item.raw_bytes.as_ref());

                let net_obj_growth = match self
                    .store_verified_shard_object(
                        shard_id,
                        &item.cid,
                        raw_arc,
                        plan_entry.is_repair,
                        &mut uncommitted,
                        &cancel,
                        &telemetry,
                    )
                    .await
                {
                    Ok(growth) => growth,
                    Err(store_err) => {
                        return Err(self
                            .abort_with_rollback(
                                shard_id,
                                store_err,
                                &mut uncommitted,
                                &reservation_guard,
                            )
                            .await);
                    }
                };

                accepted_object_delta_bytes =
                    accepted_object_delta_bytes.saturating_add(net_obj_growth);
                accepted_storage_delta_bytes =
                    accepted_storage_delta_bytes.saturating_add(net_obj_growth);
                reservation_guard.consume(plan_entry.reserved_bytes);

                verified_shard_objects = verified_shard_objects.saturating_add(1);
                verified_shard_bytes =
                    verified_shard_bytes.saturating_add(plan_entry.entry.raw_byte_length());
                debug_assert!(accepted_storage_delta_bytes <= reserved_delta_bytes);
                debug_assert!(verified_shard_objects <= descriptor.total_objects());
                debug_assert!(verified_shard_bytes <= descriptor.total_bytes());

                if plan_entry.is_repair {
                    repaired_corrupt_objects.insert(item.cid.clone());
                } else {
                    fetched_missing_objects.insert(item.cid.clone());
                }
                per_item_retries.remove(&item.cid);
                per_item_excluded.remove(&item.cid);
            }
        }

        // ===================================================================
        // Stage 3b & Stage 4: Metadata writes, #94 structural link audit,
        // deferred retention write, and atomic LocalStore::flush().
        // ===================================================================
        let write_permit = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.storage_write_gate.acquire()),
        )
        .await
        {
            Either::First(()) | Either::Second(Err(_)) => {
                return Err(self
                    .abort_with_rollback(
                        shard_id,
                        ShardAdmissionError::cancelled(telemetry),
                        &mut uncommitted,
                        &reservation_guard,
                    )
                    .await);
            }
            Either::Second(Ok(permit)) => permit,
        };
        if self.is_shut_down()
            || cancel.is_cancelled()
            || !self.is_track_guard_current(shard_id, track_guard.as_ref())
        {
            let primary = if self.is_shut_down() {
                ShardAdmissionError::ShutDown
            } else {
                ShardAdmissionError::cancelled(telemetry)
            };
            return Err(self
                .abort_with_rollback_locked(
                    shard_id,
                    primary,
                    &mut uncommitted,
                    &reservation_guard,
                    write_permit,
                )
                .await);
        }

        let descriptor_growth = match self
            .put_tracked_metadata_locked(
                shard_id,
                &SHARD_DESCRIPTORS_NAMESPACE,
                shard_id.as_canonical_bytes(),
                Arc::clone(&descriptor_bytes),
                &mut uncommitted,
                &telemetry,
            )
            .await
        {
            Ok(g) => g,
            Err(store_err) => {
                return Err(self
                    .abort_with_rollback_locked(
                        shard_id,
                        store_err,
                        &mut uncommitted,
                        &reservation_guard,
                        write_permit,
                    )
                    .await);
            }
        };
        accepted_metadata_delta_bytes =
            accepted_metadata_delta_bytes.saturating_add(descriptor_growth);
        accepted_storage_delta_bytes =
            accepted_storage_delta_bytes.saturating_add(descriptor_growth);
        reservation_guard.consume(descriptor_meta_reserved_bytes);

        for (page_cid, page_reserved_bytes) in &manifest_meta_reserved_bytes {
            let page_bytes = Arc::clone(
                manifest_pages
                    .get(page_cid)
                    .expect("verified manifest page present"),
            );
            let growth = match self
                .put_tracked_metadata_locked(
                    shard_id,
                    &SHARD_MANIFEST_PAGES_NAMESPACE,
                    page_cid.as_canonical_bytes(),
                    page_bytes,
                    &mut uncommitted,
                    &telemetry,
                )
                .await
            {
                Ok(g) => g,
                Err(store_err) => {
                    return Err(self
                        .abort_with_rollback_locked(
                            shard_id,
                            store_err,
                            &mut uncommitted,
                            &reservation_guard,
                            write_permit,
                        )
                        .await);
                }
            };
            accepted_metadata_delta_bytes = accepted_metadata_delta_bytes.saturating_add(growth);
            accepted_storage_delta_bytes = accepted_storage_delta_bytes.saturating_add(growth);
            reservation_guard.consume(*page_reserved_bytes);
        }

        let structural_report = match verify_shard_structural_in_store_with_policy(
            &descriptor,
            &ArcPageLookup(&manifest_pages),
            self.store.as_ref(),
            &shard_bounds,
            &self.bounds,
            self.policy,
        )
        .await
        {
            Ok(report) => report,
            Err(ver_err) => {
                return Err(self
                    .handle_verification_failure_locked(
                        shard_id,
                        ver_err,
                        false,
                        &mut uncommitted,
                        &reservation_guard,
                        telemetry,
                        write_permit,
                    )
                    .await);
            }
        };

        match &structural_report.status {
            ShardStructuralStatus::CompleteCopy | ShardStructuralStatus::WholeShard { .. } => {}
            ShardStructuralStatus::UnknownChildren { at } => {
                let at = at.clone();
                return Err(self
                    .abort_with_rollback_locked(
                        shard_id,
                        ShardAdmissionError::UnknownChildren {
                            shard_id: shard_id.clone(),
                            at,
                            report: Box::new(structural_report),
                            telemetry: Box::new(telemetry),
                        },
                        &mut uncommitted,
                        &reservation_guard,
                        write_permit,
                    )
                    .await);
            }
            ShardStructuralStatus::Incomplete { .. } => {
                return Err(self
                    .abort_with_rollback_locked(
                        shard_id,
                        ShardAdmissionError::IncompleteAfterFetch {
                            shard_id: shard_id.clone(),
                            report: Box::new(structural_report),
                            telemetry: Box::new(telemetry),
                        },
                        &mut uncommitted,
                        &reservation_guard,
                        write_permit,
                    )
                    .await);
            }
        }

        self.shard_state.mark_unflushed(shard_id.clone());
        uncommitted.marked_unflushed_shard = true;

        let retention_growth = match self
            .put_tracked_metadata_locked(
                shard_id,
                &SHARD_RETENTION_NAMESPACE,
                shard_id.as_canonical_bytes(),
                retention_record_bytes,
                &mut uncommitted,
                &telemetry,
            )
            .await
        {
            Ok(g) => g,
            Err(store_err) => {
                return Err(self
                    .abort_with_rollback_locked(
                        shard_id,
                        store_err,
                        &mut uncommitted,
                        &reservation_guard,
                        write_permit,
                    )
                    .await);
            }
        };
        accepted_metadata_delta_bytes =
            accepted_metadata_delta_bytes.saturating_add(retention_growth);
        accepted_storage_delta_bytes =
            accepted_storage_delta_bytes.saturating_add(retention_growth);
        reservation_guard.consume(retention_meta_reserved_bytes);

        debug_assert!(accepted_storage_delta_bytes <= reserved_delta_bytes);

        if self.is_shut_down()
            || cancel.is_cancelled()
            || !self.is_track_guard_current(shard_id, track_guard.as_ref())
        {
            let primary = if self.is_shut_down() {
                ShardAdmissionError::ShutDown
            } else {
                ShardAdmissionError::cancelled(telemetry)
            };
            return Err(self
                .abort_with_rollback_locked(
                    shard_id,
                    primary,
                    &mut uncommitted,
                    &reservation_guard,
                    write_permit,
                )
                .await);
        }

        if let Err(flush_err) = self.store.flush().await {
            return Err(self
                .abort_with_rollback_locked(
                    shard_id,
                    ShardAdmissionError::local_store(shard_id, flush_err, telemetry),
                    &mut uncommitted,
                    &reservation_guard,
                    write_permit,
                )
                .await);
        }

        self.control_state.clear_unflushed();
        self.shard_state.clear_unflushed();
        match track_guard.as_ref() {
            Some(guard) => {
                let _ = self
                    .shard_control
                    .record_admitted_shard_at_gen(shard_id, guard.track_gen);
            }
            None => {
                self.shard_control.record_admitted_shard(shard_id.clone());
            }
        }
        drop(write_permit);
        reservation_guard.release();

        Ok(ShardAdmissionOutcome {
            shard_id: shard_id.clone(),
            descriptor,
            structural_report,
            reserved_delta_bytes,
            reserved_missing_object_bytes,
            reserved_repair_object_bytes,
            reserved_metadata_bytes,
            accepted_storage_delta_bytes,
            accepted_object_delta_bytes,
            accepted_metadata_delta_bytes,
            deduplicated_objects,
            fetched_missing_objects,
            repaired_corrupt_objects,
            flushed: true,
            telemetry,
        })
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn prepare_stage2_dedup_and_reserve(
        &self,
        shard_id: &ShardId,
        descriptor: &ShardDescriptor,
        descriptor_bytes: &[u8],
        verified_manifest: &VerifiedManifest,
        manifest_pages: &BTreeMap<Cid, Arc<[u8]>>,
        retention_record_bytes: &[u8],
        shard_bounds: &ShardBounds,
        cancel: &AdmissionCancel,
        telemetry: &mut ShardAdmissionTelemetry,
    ) -> Result<Stage2Plan, ShardAdmissionError> {
        let write_permit = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.storage_write_gate.acquire()),
        )
        .await
        {
            Either::First(()) | Either::Second(Err(_)) => {
                return Err(ShardAdmissionError::cancelled(telemetry.clone()));
            }
            Either::Second(Ok(permit)) => permit,
        };
        if self.is_shut_down() {
            return Err(ShardAdmissionError::ShutDown);
        }
        if cancel.is_cancelled() {
            return Err(ShardAdmissionError::cancelled(telemetry.clone()));
        }

        let mut deduplicated_objects = BTreeSet::new();
        let mut pending_objects: BTreeMap<Cid, PendingObjectPlan> = BTreeMap::new();
        let mut unverifiable_cids = Vec::new();
        let mut reserved_missing_object_bytes: u64 = 0;
        let mut reserved_repair_object_bytes: u64 = 0;

        for entry in verified_manifest.entries() {
            let cid = entry.object_cid();
            if let Err(err) = map_verifiability_to_shard_error(cid, self.policy) {
                if descriptor.entry_roots().binary_search(cid).is_ok() {
                    return Err(ShardAdmissionError::unquarantined_verification(
                        shard_id,
                        ShardVerificationError::Shard(err),
                        telemetry.clone(),
                    ));
                }
                unverifiable_cids.push(cid.clone());
                continue;
            }

            let get_res =
                match select_biased(pin!(cancel.cancelled()), pin!(self.store.get_object(cid)))
                    .await
                {
                    Either::First(()) => {
                        return Err(ShardAdmissionError::cancelled(telemetry.clone()));
                    }
                    Either::Second(res) => res,
                };

            match get_res {
                Ok(raw_bytes) => {
                    // Verify raw CID integrity directly without applying the
                    // peer wire-intake size cap first: if an intact local
                    // object verifies against `cid` yet disagrees with the
                    // manifest's declared `raw_byte_length` (even if the real
                    // object exceeds `shard_bounds.max_raw_object_bytes`), that
                    // proves a publisher length contradiction and must
                    // immediately quarantine `ShardId` with zero object fetches.
                    match cid.verify_raw_bytes(&raw_bytes) {
                        Ok(()) => {
                            let actual_len = raw_bytes.len() as u64;
                            if actual_len != entry.raw_byte_length() {
                                let err = ShardError::EntryByteLengthMismatch {
                                    object_cid: cid.clone(),
                                    expected: entry.raw_byte_length(),
                                    actual: actual_len,
                                };
                                return Err(self
                                    .quarantine_if_publisher_fault_locked(
                                        shard_id,
                                        ShardVerificationError::Shard(err),
                                        false,
                                        telemetry.clone(),
                                        &write_permit,
                                    )
                                    .await);
                            }
                            debug_assert!(raw_bytes.len() <= shard_bounds.max_raw_object_bytes);
                            deduplicated_objects.insert(cid.clone());
                        }
                        Err(
                            ObjectError::UnsupportedCidVersion { .. }
                            | ObjectError::UnsupportedHashAlgorithm { .. },
                        ) => {
                            unverifiable_cids.push(cid.clone());
                        }
                        Err(_) => {
                            let corrupt_len = raw_bytes.len() as u64;
                            let net_repair = entry.raw_byte_length().saturating_sub(corrupt_len);
                            reserved_repair_object_bytes = reserved_repair_object_bytes
                                .checked_add(net_repair)
                                .ok_or_else(|| {
                                    overflow_admission_err(
                                        shard_id,
                                        ShardOverflowField::LeafTotalBytes,
                                        telemetry,
                                    )
                                })?;
                            pending_objects.insert(
                                cid.clone(),
                                PendingObjectPlan {
                                    entry: entry.clone(),
                                    is_repair: true,
                                    reserved_bytes: net_repair,
                                },
                            );
                        }
                    }
                }
                Err(LocalStoreError::UnavailableLocally) => {
                    let cost = entry.raw_byte_length();
                    reserved_missing_object_bytes = reserved_missing_object_bytes
                        .checked_add(cost)
                        .ok_or_else(|| {
                            overflow_admission_err(
                                shard_id,
                                ShardOverflowField::LeafTotalBytes,
                                telemetry,
                            )
                        })?;
                    pending_objects.insert(
                        cid.clone(),
                        PendingObjectPlan {
                            entry: entry.clone(),
                            is_repair: false,
                            reserved_bytes: cost,
                        },
                    );
                }
                Err(LocalStoreError::CorruptLocalData(_)) => {
                    let corrupt_local_bytes = match self.store.object_size(cid).await {
                        Ok(sz) => sz,
                        Err(
                            LocalStoreError::UnavailableLocally
                            | LocalStoreError::CorruptLocalData(_),
                        ) => 0,
                        Err(source) => {
                            return Err(ShardAdmissionError::local_store(
                                shard_id,
                                source,
                                telemetry.clone(),
                            ));
                        }
                    };
                    let net_repair = entry.raw_byte_length().saturating_sub(corrupt_local_bytes);
                    reserved_repair_object_bytes = reserved_repair_object_bytes
                        .checked_add(net_repair)
                        .ok_or_else(|| {
                            overflow_admission_err(
                                shard_id,
                                ShardOverflowField::LeafTotalBytes,
                                telemetry,
                            )
                        })?;
                    pending_objects.insert(
                        cid.clone(),
                        PendingObjectPlan {
                            entry: entry.clone(),
                            is_repair: true,
                            reserved_bytes: net_repair,
                        },
                    );
                }
                Err(source) => {
                    return Err(ShardAdmissionError::local_store(
                        shard_id,
                        source,
                        telemetry.clone(),
                    ));
                }
            }
        }

        if !unverifiable_cids.is_empty() {
            return Err(ShardAdmissionError::UnverifiableOwnedObjects {
                shard_id: shard_id.clone(),
                cids: unverifiable_cids,
                telemetry: Box::new(telemetry.clone()),
            });
        }

        let descriptor_meta_reserved_bytes = plan_metadata_write(
            self.store.as_ref(),
            &SHARD_DESCRIPTORS_NAMESPACE,
            shard_id.as_canonical_bytes(),
            descriptor_bytes,
        )
        .await
        .map_err(|source| ShardAdmissionError::local_store(shard_id, source, telemetry.clone()))?
        .net_growth_bytes;

        let mut reserved_metadata_bytes = descriptor_meta_reserved_bytes;
        let mut manifest_meta_reserved_bytes = BTreeMap::new();
        for (page_cid, page_bytes) in manifest_pages {
            let net_growth_bytes = plan_metadata_write(
                self.store.as_ref(),
                &SHARD_MANIFEST_PAGES_NAMESPACE,
                page_cid.as_canonical_bytes(),
                page_bytes,
            )
            .await
            .map_err(|source| {
                ShardAdmissionError::local_store(shard_id, source, telemetry.clone())
            })?
            .net_growth_bytes;
            reserved_metadata_bytes = reserved_metadata_bytes
                .checked_add(net_growth_bytes)
                .ok_or_else(|| {
                    overflow_admission_err(
                        shard_id,
                        ShardOverflowField::ManifestMetadataBytes,
                        telemetry,
                    )
                })?;
            manifest_meta_reserved_bytes.insert(page_cid.clone(), net_growth_bytes);
        }

        let retention_meta_reserved_bytes = plan_metadata_write(
            self.store.as_ref(),
            &SHARD_RETENTION_NAMESPACE,
            shard_id.as_canonical_bytes(),
            retention_record_bytes,
        )
        .await
        .map_err(|source| ShardAdmissionError::local_store(shard_id, source, telemetry.clone()))?
        .net_growth_bytes;
        reserved_metadata_bytes = reserved_metadata_bytes
            .checked_add(retention_meta_reserved_bytes)
            .ok_or_else(|| {
                overflow_admission_err(
                    shard_id,
                    ShardOverflowField::ManifestMetadataBytes,
                    telemetry,
                )
            })?;

        let reserved_delta_bytes = reserved_missing_object_bytes
            .checked_add(reserved_repair_object_bytes)
            .and_then(|partial| partial.checked_add(reserved_metadata_bytes))
            .ok_or_else(|| {
                overflow_admission_err(shard_id, ShardOverflowField::LeafTotalBytes, telemetry)
            })?;

        let usage = self.store.storage_usage().await.map_err(|source| {
            ShardAdmissionError::local_store(shard_id, source, telemetry.clone())
        })?;

        let owned_cids: BTreeSet<Cid> = verified_manifest
            .entries()
            .iter()
            .map(|e| e.object_cid().clone())
            .collect();
        let manifest_page_cids: BTreeSet<Cid> = manifest_pages.keys().cloned().collect();

        if let Err(conflict) = self.shard_state.commit_stage2_reservation(
            shard_id,
            reserved_delta_bytes,
            usage,
            owned_cids,
            manifest_page_cids,
        ) {
            return Err(match conflict {
                ReservationConflict::AlreadyInProgress => {
                    ShardAdmissionError::AdmissionInProgress {
                        shard_id: shard_id.clone(),
                    }
                }
                ReservationConflict::Quarantined(record) => ShardAdmissionError::Quarantined {
                    shard_id: shard_id.clone(),
                    record,
                },
                ReservationConflict::CapacityExceeded(source) => {
                    ShardAdmissionError::local_store(shard_id, source, telemetry.clone())
                }
            });
        }

        Ok(Stage2Plan {
            reserved_delta_bytes,
            reserved_missing_object_bytes,
            reserved_repair_object_bytes,
            reserved_metadata_bytes,
            deduplicated_objects,
            pending_objects,
            descriptor_meta_reserved_bytes,
            manifest_meta_reserved_bytes,
            retention_meta_reserved_bytes,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn store_verified_shard_object(
        &self,
        shard_id: &ShardId,
        cid: &Cid,
        raw_bytes: Arc<[u8]>,
        is_repair: bool,
        uncommitted: &mut UncommittedWrites,
        cancel: &AdmissionCancel,
        telemetry: &ShardAdmissionTelemetry,
    ) -> Result<u64, ShardAdmissionError> {
        let _write_permit = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.storage_write_gate.acquire()),
        )
        .await
        {
            Either::First(()) | Either::Second(Err(_)) => {
                return Err(ShardAdmissionError::cancelled(telemetry.clone()));
            }
            Either::Second(Ok(permit)) => permit,
        };
        if self.is_shut_down() || cancel.is_cancelled() {
            return Err(if self.is_shut_down() {
                ShardAdmissionError::ShutDown
            } else {
                ShardAdmissionError::cancelled(telemetry.clone())
            });
        }

        let existed_before = match self.store.get_object(cid).await {
            Ok(existing) if existing.as_ref() == raw_bytes.as_ref() => return Ok(0),
            Ok(_) => true,
            Err(LocalStoreError::UnavailableLocally) => false,
            Err(LocalStoreError::CorruptLocalData(_)) => true,
            Err(source) => {
                return Err(ShardAdmissionError::local_store(
                    shard_id,
                    source,
                    telemetry.clone(),
                ));
            }
        };

        let usage_before = self.store.storage_usage().await.map_err(|source| {
            ShardAdmissionError::local_store(shard_id, source, telemetry.clone())
        })?;

        self.control_state.mark_unflushed(cid.clone());
        if let Err(source) = self.store.put_object(cid, raw_bytes).await {
            if !existed_before {
                self.control_state.unmark_unflushed(cid);
            }
            return Err(ShardAdmissionError::local_store(
                shard_id,
                source,
                telemetry.clone(),
            ));
        }

        if !existed_before && !is_repair {
            uncommitted.newly_written_objects.push(cid.clone());
        }

        let usage_after = self.store.storage_usage().await.map_err(|source| {
            ShardAdmissionError::local_store(shard_id, source, telemetry.clone())
        })?;

        Ok(usage_after
            .live_bytes()
            .saturating_sub(usage_before.live_bytes()))
    }

    #[allow(clippy::too_many_arguments)]
    async fn put_tracked_metadata_locked(
        &self,
        shard_id: &ShardId,
        namespace: &MetadataNamespace,
        key: &[u8],
        value: Arc<[u8]>,
        uncommitted: &mut UncommittedWrites,
        telemetry: &ShardAdmissionTelemetry,
    ) -> Result<u64, ShardAdmissionError> {
        // Revalidate current metadata under `storage_write_gate` so concurrent
        // admissions that already wrote identical bytes skip redundant writes
        // and never capture stale Stage 2 rollback snapshots.
        let current_backup = match self.store.get_metadata(namespace, key).await {
            Ok(Some(existing)) if existing.as_ref() == value.as_ref() => return Ok(0),
            Ok(Some(existing)) => Some(existing),
            Ok(None) | Err(LocalStoreError::CorruptLocalData(_)) => None,
            Err(source) => {
                return Err(ShardAdmissionError::local_store(
                    shard_id,
                    source,
                    telemetry.clone(),
                ));
            }
        };

        let usage_before = self.store.storage_usage().await.map_err(|source| {
            ShardAdmissionError::local_store(shard_id, source, telemetry.clone())
        })?;

        if let Err(source) = self.store.put_metadata(namespace, key, value).await {
            return Err(ShardAdmissionError::local_store(
                shard_id,
                source,
                telemetry.clone(),
            ));
        }
        uncommitted
            .metadata_backups
            .push((namespace.clone(), key.to_vec(), current_backup));

        let usage_after = self.store.storage_usage().await.map_err(|source| {
            ShardAdmissionError::local_store(shard_id, source, telemetry.clone())
        })?;

        Ok(usage_after
            .live_bytes()
            .saturating_sub(usage_before.live_bytes()))
    }
}
