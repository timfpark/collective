//! Stage 1 descriptor intake, Stage 2a bounded canonical Merkle manifest
//! traversal/intake, wire-budget & retry accounting, and host-local acceptance
//! cap checks for ADR 0014 shard admission.

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::sync::Arc;

use collective_object::{
    Cid, FormatPolicy, ManifestVerification, ObjectError, ShardBoundKind, ShardBounds,
    ShardDescriptor, ShardError, ShardId, ShardOverflowField, VerifiedManifest,
    verify_and_decode_shard_descriptor, verify_manifest,
};
use collective_runtime::{CancellationToken, Either, select_biased, select_biased_3};
use collective_storage::{LocalStoreError, ShardVerificationError};
use collective_transport::{PeerId, TransportError};

use crate::peer::validate_cid_verifiable;
use crate::shard::ShardFetchPipeline;
use crate::shard::config::{
    ShardAcceptanceCapKind, ShardAcceptanceCaps, ShardAdmissionTelemetry, ShardIntakeCaps,
};
use crate::shard::error::{ShardAdmissionError, ShardFetchError};
use crate::shard::fetch::{ShardFetchRequest, ShardFetchSource};
use crate::shard::metadata::{SHARD_DESCRIPTORS_NAMESPACE, SHARD_MANIFEST_PAGES_NAMESPACE};
use crate::shard::release::ArcPageLookup;
use crate::shard::state::ShardRuntime;

/// Per-shard tracking generation and cancellation token propagated from
/// reconciliation into `admit_shard_inner` so concurrent `release_shard` or
/// `untrack_shard` aborts stale admissions cleanly before `flush()` or
/// `record_admitted_shard`.
#[derive(Clone)]
pub(crate) struct ShardTrackGuard {
    pub(crate) track_gen: u64,
    pub(crate) cancel: CancellationToken,
}

#[derive(Clone)]
pub(crate) struct AdmissionCancel {
    host: CancellationToken,
    caller: Option<CancellationToken>,
    shard: Option<CancellationToken>,
}

impl AdmissionCancel {
    pub(crate) const fn new(
        host: CancellationToken,
        caller: Option<CancellationToken>,
        shard: Option<CancellationToken>,
    ) -> Self {
        Self {
            host,
            caller,
            shard,
        }
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.host.is_cancelled()
            || self
                .caller
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
            || self
                .shard
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }

    pub(crate) fn fetch_token(&self) -> CancellationToken {
        if let Some(shard) = &self.shard {
            shard.child_token()
        } else if let Some(caller) = &self.caller {
            caller.child_token()
        } else {
            self.host.child_token()
        }
    }

    pub(crate) async fn cancelled(&self) {
        match (&self.caller, &self.shard) {
            (Some(caller), Some(shard)) => {
                let _ = select_biased_3(
                    pin!(self.host.cancelled()),
                    pin!(caller.cancelled()),
                    pin!(shard.cancelled()),
                )
                .await;
            }
            (Some(caller), None) => {
                let _ = select_biased(pin!(self.host.cancelled()), pin!(caller.cancelled())).await;
            }
            (None, Some(shard)) => {
                let _ = select_biased(pin!(self.host.cancelled()), pin!(shard.cancelled())).await;
            }
            (None, None) => {
                self.host.cancelled().await;
            }
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum WireStage {
    Descriptor,
    Manifest,
    Object,
    RecoveryRecord,
    Fragment,
}

pub(crate) fn account_wire_bytes(
    shard_id: &ShardId,
    telemetry: &mut ShardAdmissionTelemetry,
    intake_caps: ShardIntakeCaps,
    stage: WireStage,
    added: u64,
) -> Result<(), ShardAdmissionError> {
    let next_total = telemetry.wire_bytes_received.saturating_add(added);
    telemetry.wire_bytes_received = next_total;
    match stage {
        WireStage::Descriptor => {
            telemetry.descriptor_wire_bytes = telemetry.descriptor_wire_bytes.saturating_add(added);
        }
        WireStage::Manifest => {
            telemetry.manifest_wire_bytes = telemetry.manifest_wire_bytes.saturating_add(added);
        }
        WireStage::Object => {
            telemetry.object_wire_bytes = telemetry.object_wire_bytes.saturating_add(added);
        }
        WireStage::RecoveryRecord => {
            telemetry.recovery_record_wire_bytes =
                telemetry.recovery_record_wire_bytes.saturating_add(added);
        }
        WireStage::Fragment => {
            telemetry.fragment_wire_bytes = telemetry.fragment_wire_bytes.saturating_add(added);
        }
    }
    if next_total > intake_caps.max_total_wire_bytes {
        return Err(ShardAdmissionError::WireIntakeBudgetExceeded {
            shard_id: shard_id.clone(),
            received_bytes: next_total,
            limit_bytes: intake_caps.max_total_wire_bytes,
            telemetry: Box::new(telemetry.clone()),
        });
    }
    Ok(())
}

pub(crate) fn check_descriptor_acceptance_caps(
    shard_id: &ShardId,
    descriptor: &ShardDescriptor,
    descriptor_bytes_len: usize,
    planned_pages: u64,
    caps: ShardAcceptanceCaps,
    telemetry: &ShardAdmissionTelemetry,
) -> Result<(), ShardAdmissionError> {
    if let Some(limit) = caps.max_descriptor_bytes
        && descriptor_bytes_len > limit
    {
        return Err(ShardAdmissionError::acceptance_cap_exceeded(
            shard_id,
            ShardAcceptanceCapKind::DescriptorBytes,
            descriptor_bytes_len as u64,
            limit as u64,
            telemetry.clone(),
        ));
    }
    if let Some(limit) = caps.max_entry_roots
        && descriptor.entry_roots().len() > limit
    {
        return Err(ShardAdmissionError::acceptance_cap_exceeded(
            shard_id,
            ShardAcceptanceCapKind::EntryRoots,
            descriptor.entry_roots().len() as u64,
            limit as u64,
            telemetry.clone(),
        ));
    }
    if let Some(limit) = caps.max_stop_boundaries
        && descriptor.stop_boundaries().len() > limit
    {
        return Err(ShardAdmissionError::acceptance_cap_exceeded(
            shard_id,
            ShardAcceptanceCapKind::StopBoundaries,
            descriptor.stop_boundaries().len() as u64,
            limit as u64,
            telemetry.clone(),
        ));
    }
    if let Some(limit) = caps.max_total_objects
        && descriptor.total_objects() > limit
    {
        return Err(ShardAdmissionError::acceptance_cap_exceeded(
            shard_id,
            ShardAcceptanceCapKind::TotalObjects,
            descriptor.total_objects(),
            limit,
            telemetry.clone(),
        ));
    }
    if let Some(limit) = caps.max_total_bytes
        && descriptor.total_bytes() > limit
    {
        return Err(ShardAdmissionError::acceptance_cap_exceeded(
            shard_id,
            ShardAcceptanceCapKind::TotalBytes,
            descriptor.total_bytes(),
            limit,
            telemetry.clone(),
        ));
    }
    if let Some(limit) = caps.max_manifest_pages
        && planned_pages > limit as u64
    {
        return Err(ShardAdmissionError::acceptance_cap_exceeded(
            shard_id,
            ShardAcceptanceCapKind::ManifestPages,
            planned_pages,
            limit as u64,
            telemetry.clone(),
        ));
    }
    Ok(())
}

pub(crate) fn check_manifest_acceptance_caps(
    shard_id: &ShardId,
    page_count: usize,
    metadata_bytes: usize,
    caps: ShardAcceptanceCaps,
    telemetry: &ShardAdmissionTelemetry,
) -> Result<(), ShardAdmissionError> {
    if let Some(limit) = caps.max_manifest_pages
        && page_count > limit
    {
        return Err(ShardAdmissionError::acceptance_cap_exceeded(
            shard_id,
            ShardAcceptanceCapKind::ManifestPages,
            page_count as u64,
            limit as u64,
            telemetry.clone(),
        ));
    }
    if let Some(limit) = caps.max_manifest_metadata_bytes
        && metadata_bytes > limit
    {
        return Err(ShardAdmissionError::acceptance_cap_exceeded(
            shard_id,
            ShardAcceptanceCapKind::ManifestMetadataBytes,
            metadata_bytes as u64,
            limit as u64,
            telemetry.clone(),
        ));
    }
    Ok(())
}

pub(crate) fn map_verifiability_to_shard_error(
    cid: &Cid,
    policy: FormatPolicy,
) -> Result<(), ShardError> {
    match validate_cid_verifiable(cid, policy) {
        Ok(()) => Ok(()),
        Err(ObjectError::UnsupportedCidVersion { version }) => {
            Err(ShardError::UnsupportedCidVersion { version })
        }
        Err(ObjectError::UnsupportedHashAlgorithm { algorithm }) => {
            Err(ShardError::UnsupportedHashAlgorithm { algorithm })
        }
        Err(_) => Err(ShardError::UnsupportedCidVersion {
            version: cid.version(),
        }),
    }
}

/// Strictly pre-parse Step 1 manifest page verification: checks policy
/// verifiability (`PolicyGap`), normative `max_manifest_page_bytes` (`Peer`),
/// and raw-byte CID digest (`Peer`) without running standalone header decoding
/// so post-CID tree-level checks (such as `DescriptorVersionMismatch`) stay
/// accurately classified as `Publisher` faults by `verify_manifest`.
pub(crate) fn verify_page_cid_within_bounds(
    page_cid: &Cid,
    raw_bytes: &[u8],
    shard_bounds: &ShardBounds,
    policy: FormatPolicy,
) -> Result<(), ShardError> {
    map_verifiability_to_shard_error(page_cid, policy)?;
    if raw_bytes.len() > shard_bounds.max_manifest_page_bytes {
        return Err(ShardError::RawRecordTooLarge {
            kind: ShardBoundKind::ManifestPageBytes,
            actual: raw_bytes.len(),
            limit: shard_bounds.max_manifest_page_bytes,
        });
    }
    page_cid
        .verify_raw_bytes(raw_bytes)
        .map_err(|err| match err {
            ObjectError::CidMismatch { expected, actual } => {
                ShardError::IntegrityMismatch { expected, actual }
            }
            ObjectError::UnsupportedCidVersion { version } => {
                ShardError::UnsupportedCidVersion { version }
            }
            ObjectError::UnsupportedHashAlgorithm { algorithm } => {
                ShardError::UnsupportedHashAlgorithm { algorithm }
            }
            _ => ShardError::MalformedEncoding {
                detail: "manifest page CID verification failed",
            },
        })
}

pub(super) enum ObjectFailure {
    Fetch(ShardFetchError),
    Verification(ShardError),
}

pub(super) fn record_retry(
    shard_id: &ShardId,
    item_cid: &Cid,
    per_item_retries: &mut BTreeMap<Cid, u32>,
    telemetry: &mut ShardAdmissionTelemetry,
    intake_caps: ShardIntakeCaps,
    pipeline: Option<&mut ShardFetchPipeline<'_>>,
    failure: ObjectFailure,
) -> Result<(), ShardAdmissionError> {
    let item_count = per_item_retries.get(item_cid).copied().unwrap_or(0);
    if pipeline.is_some_and(|p| p.exhausted(&telemetry.penalized_peers))
        || item_count >= intake_caps.max_retries_per_item
        || telemetry.total_retries >= intake_caps.max_total_retries
    {
        let (last_fetch_error, last_shard_error) = match failure {
            ObjectFailure::Fetch(error) => (Some(error), None),
            ObjectFailure::Verification(error) => (None, Some(error)),
        };
        return Err(ShardAdmissionError::peer_fetch_exhausted(
            shard_id,
            last_fetch_error,
            last_shard_error,
            telemetry.clone(),
        ));
    }
    per_item_retries.insert(item_cid.clone(), item_count + 1);
    telemetry.total_retries += 1;
    Ok(())
}

pub(crate) fn overflow_admission_err(
    shard_id: &ShardId,
    field: ShardOverflowField,
    telemetry: &ShardAdmissionTelemetry,
) -> ShardAdmissionError {
    ShardAdmissionError::unquarantined_verification(
        shard_id,
        ShardVerificationError::Shard(ShardError::ArithmeticOverflow { field }),
        telemetry.clone(),
    )
}

impl ShardRuntime {
    pub(crate) async fn fetch_and_verify_descriptor(
        &self,
        shard_id: &ShardId,
        source: &dyn ShardFetchSource,
        shard_bounds: &ShardBounds,
        intake_caps: ShardIntakeCaps,
        cancel: &AdmissionCancel,
        telemetry: &mut ShardAdmissionTelemetry,
    ) -> Result<(ShardDescriptor, Arc<[u8]>), ShardAdmissionError> {
        // Reuse locally cached descriptor iff it passes CID verification.
        match select_biased(
            pin!(cancel.cancelled()),
            pin!(
                self.store
                    .get_metadata(&SHARD_DESCRIPTORS_NAMESPACE, shard_id.as_canonical_bytes())
            ),
        )
        .await
        {
            Either::First(()) => {
                return Err(ShardAdmissionError::cancelled(telemetry.clone()));
            }
            Either::Second(Ok(Some(local_bytes))) => {
                match verify_and_decode_shard_descriptor(
                    shard_id,
                    &local_bytes,
                    shard_bounds,
                    self.policy,
                ) {
                    Ok(desc) => return Ok((desc, local_bytes)),
                    Err(err) if err.is_peer_fault() => {
                        // Locally stored descriptor metadata suffered corruption;
                        // fall through to fetch a fresh copy for in-place repair.
                    }
                    Err(err) => {
                        let final_err = self
                            .quarantine_if_publisher_fault(
                                shard_id,
                                ShardVerificationError::Shard(err),
                                true,
                                telemetry.clone(),
                            )
                            .await;
                        return Err(final_err);
                    }
                }
            }
            Either::Second(Ok(None) | Err(LocalStoreError::CorruptLocalData(_))) => {}
            Either::Second(Err(source)) => {
                return Err(ShardAdmissionError::local_store(
                    shard_id,
                    source,
                    telemetry.clone(),
                ));
            }
        }

        let mut retries: u32 = 0;
        let mut item_excluded: BTreeSet<PeerId> = BTreeSet::new();

        loop {
            if cancel.is_cancelled() {
                return Err(ShardAdmissionError::cancelled(telemetry.clone()));
            }
            let mut excluded = telemetry.penalized_peers.clone();
            excluded.extend(item_excluded.iter().cloned());
            let fetch_cancel = cancel.fetch_token();
            let _fetch_guard = fetch_cancel.drop_guard();
            let request = ShardFetchRequest {
                shard_id: shard_id.clone(),
                max_item_bytes: shard_bounds.max_descriptor_bytes,
                attempt: retries,
                excluded_peers: excluded,
                cancel: fetch_cancel,
            };
            let fetched = match select_biased(
                pin!(cancel.cancelled()),
                pin!(source.fetch_descriptor(shard_id, request)),
            )
            .await
            {
                Either::First(()) => {
                    return Err(ShardAdmissionError::cancelled(telemetry.clone()));
                }
                Either::Second(Ok(rec)) => rec,
                Either::Second(Err(fetch_err)) => {
                    account_wire_bytes(
                        shard_id,
                        telemetry,
                        intake_caps,
                        WireStage::Descriptor,
                        fetch_err.received_bytes,
                    )?;
                    if fetch_err.error == TransportError::Cancelled {
                        return Err(ShardAdmissionError::cancelled(telemetry.clone()));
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
                        item_excluded.insert(peer.clone());
                    }
                    if retries >= intake_caps.max_retries_per_item
                        || telemetry.total_retries >= intake_caps.max_total_retries
                    {
                        return Err(ShardAdmissionError::peer_fetch_exhausted(
                            shard_id,
                            Some(fetch_err),
                            None,
                            telemetry.clone(),
                        ));
                    }
                    retries += 1;
                    telemetry.total_retries += 1;
                    continue;
                }
            };

            account_wire_bytes(
                shard_id,
                telemetry,
                intake_caps,
                WireStage::Descriptor,
                fetched.raw_bytes.len() as u64,
            )?;

            match verify_and_decode_shard_descriptor(
                shard_id,
                &fetched.raw_bytes,
                shard_bounds,
                self.policy,
            ) {
                Ok(desc) => {
                    return Ok((desc, Arc::from(fetched.raw_bytes.as_ref())));
                }
                Err(err) if err.is_peer_fault() => {
                    match err {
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
                    telemetry.record_peer_penalty(fetched.peer);
                    if retries >= intake_caps.max_retries_per_item
                        || telemetry.total_retries >= intake_caps.max_total_retries
                    {
                        return Err(ShardAdmissionError::peer_fetch_exhausted(
                            shard_id,
                            None,
                            Some(err),
                            telemetry.clone(),
                        ));
                    }
                    retries += 1;
                    telemetry.total_retries += 1;
                }
                Err(err) => {
                    let final_err = self
                        .quarantine_if_publisher_fault(
                            shard_id,
                            ShardVerificationError::Shard(err),
                            true,
                            telemetry.clone(),
                        )
                        .await;
                    return Err(final_err);
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn fetch_and_verify_manifest(
        &self,
        shard_id: &ShardId,
        descriptor: &ShardDescriptor,
        source: &dyn ShardFetchSource,
        shard_bounds: &ShardBounds,
        intake_caps: ShardIntakeCaps,
        cancel: &AdmissionCancel,
        telemetry: &mut ShardAdmissionTelemetry,
    ) -> Result<(VerifiedManifest, BTreeMap<Cid, Arc<[u8]>>), ShardAdmissionError> {
        let mut pages: BTreeMap<Cid, Arc<[u8]>> = BTreeMap::new();

        loop {
            match verify_manifest(
                descriptor,
                &ArcPageLookup(&pages),
                shard_bounds,
                self.policy,
            ) {
                Ok(ManifestVerification::Complete(verified)) => return Ok((verified, pages)),
                Ok(ManifestVerification::Incomplete { missing_pages }) => {
                    for page_cid in missing_pages {
                        let page_bytes = self
                            .fetch_and_verify_single_manifest_page(
                                shard_id,
                                &page_cid,
                                source,
                                shard_bounds,
                                intake_caps,
                                cancel,
                                telemetry,
                            )
                            .await?;
                        pages.insert(page_cid, page_bytes);
                    }
                }
                Err(err) => {
                    let final_err = self
                        .quarantine_if_publisher_fault(
                            shard_id,
                            ShardVerificationError::Shard(err),
                            false,
                            telemetry.clone(),
                        )
                        .await;
                    return Err(final_err);
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn fetch_and_verify_single_manifest_page(
        &self,
        shard_id: &ShardId,
        page_cid: &Cid,
        source: &dyn ShardFetchSource,
        shard_bounds: &ShardBounds,
        intake_caps: ShardIntakeCaps,
        cancel: &AdmissionCancel,
        telemetry: &mut ShardAdmissionTelemetry,
    ) -> Result<Arc<[u8]>, ShardAdmissionError> {
        match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.store.get_metadata(
                &SHARD_MANIFEST_PAGES_NAMESPACE,
                page_cid.as_canonical_bytes()
            )),
        )
        .await
        {
            Either::First(()) => {
                return Err(ShardAdmissionError::cancelled(telemetry.clone()));
            }
            Either::Second(Ok(Some(local_bytes))) => {
                if verify_page_cid_within_bounds(page_cid, &local_bytes, shard_bounds, self.policy)
                    .is_ok()
                {
                    return Ok(local_bytes);
                }
            }
            Either::Second(Ok(None) | Err(LocalStoreError::CorruptLocalData(_))) => {}
            Either::Second(Err(source)) => {
                return Err(ShardAdmissionError::local_store(
                    shard_id,
                    source,
                    telemetry.clone(),
                ));
            }
        }

        if let Err(err) = map_verifiability_to_shard_error(page_cid, self.policy) {
            return Err(ShardAdmissionError::unquarantined_verification(
                shard_id,
                ShardVerificationError::Shard(err),
                telemetry.clone(),
            ));
        }

        let mut retries: u32 = 0;
        let mut item_excluded: BTreeSet<PeerId> = BTreeSet::new();

        loop {
            if cancel.is_cancelled() {
                return Err(ShardAdmissionError::cancelled(telemetry.clone()));
            }
            let mut excluded = telemetry.penalized_peers.clone();
            excluded.extend(item_excluded.iter().cloned());
            let fetch_cancel = cancel.fetch_token();
            let _fetch_guard = fetch_cancel.drop_guard();
            let request = ShardFetchRequest {
                shard_id: shard_id.clone(),
                max_item_bytes: shard_bounds.max_manifest_page_bytes,
                attempt: retries,
                excluded_peers: excluded,
                cancel: fetch_cancel,
            };
            let fetched = match select_biased(
                pin!(cancel.cancelled()),
                pin!(source.fetch_manifest_page(page_cid, request)),
            )
            .await
            {
                Either::First(()) => {
                    return Err(ShardAdmissionError::cancelled(telemetry.clone()));
                }
                Either::Second(Ok(rec)) => rec,
                Either::Second(Err(fetch_err)) => {
                    account_wire_bytes(
                        shard_id,
                        telemetry,
                        intake_caps,
                        WireStage::Manifest,
                        fetch_err.received_bytes,
                    )?;
                    if fetch_err.error == TransportError::Cancelled {
                        return Err(ShardAdmissionError::cancelled(telemetry.clone()));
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
                        item_excluded.insert(peer.clone());
                    }
                    if retries >= intake_caps.max_retries_per_item
                        || telemetry.total_retries >= intake_caps.max_total_retries
                    {
                        return Err(ShardAdmissionError::peer_fetch_exhausted(
                            shard_id,
                            Some(fetch_err),
                            None,
                            telemetry.clone(),
                        ));
                    }
                    retries += 1;
                    telemetry.total_retries += 1;
                    continue;
                }
            };

            account_wire_bytes(
                shard_id,
                telemetry,
                intake_caps,
                WireStage::Manifest,
                fetched.raw_bytes.len() as u64,
            )?;

            match verify_page_cid_within_bounds(
                page_cid,
                &fetched.raw_bytes,
                shard_bounds,
                self.policy,
            ) {
                Ok(()) => return Ok(Arc::from(fetched.raw_bytes.as_ref())),
                Err(err) if err.is_peer_fault() => {
                    match err {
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
                    telemetry.record_peer_penalty(fetched.peer);
                    if retries >= intake_caps.max_retries_per_item
                        || telemetry.total_retries >= intake_caps.max_total_retries
                    {
                        return Err(ShardAdmissionError::peer_fetch_exhausted(
                            shard_id,
                            None,
                            Some(err),
                            telemetry.clone(),
                        ));
                    }
                    retries += 1;
                    telemetry.total_retries += 1;
                }
                Err(err) => {
                    let final_err = self
                        .quarantine_if_publisher_fault(
                            shard_id,
                            ShardVerificationError::Shard(err),
                            false,
                            telemetry.clone(),
                        )
                        .await;
                    return Err(final_err);
                }
            }
        }
    }
}
