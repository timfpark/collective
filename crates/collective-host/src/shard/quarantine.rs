//! Durable `ShardId` quarantine state, four-claim durable retention
//! inspection, and shared-reference-safe rollback cleanup for failed shard
//! admissions (ADR 0003, ADR 0005, ADR 0008, ADR 0014).

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::sync::Arc;

use collective_object::{Cid, ShardId};
use collective_runtime::{Either, SemaphorePermit, select_biased};
use collective_storage::{
    LocalStoreError, MetadataNamespace, ShardVerificationError,
    verify_shard_structural_in_store_with_policy,
};

use crate::host::Host;
use crate::retire::{RetireError, collect_local_retained_cids_in_store};
use crate::shard::config::{ShardAdmissionOptions, ShardAdmissionTelemetry, ShardRetentionStatus};
use crate::shard::error::{ShardAdmissionError, ShardRollbackFailure, ShardRollbackOperation};
use crate::shard::metadata::{
    RetainedShardRecord, SHARD_DESCRIPTORS_NAMESPACE, SHARD_MANIFEST_PAGES_NAMESPACE,
    SHARD_QUARANTINE_NAMESPACE, SHARD_RETENTION_NAMESPACE, ShardQuarantineReason,
    ShardQuarantineRecord, decode_shard_id_key, plan_metadata_write,
};
use crate::shard::release::{ArcPageLookup, LoadShardMetadataError, load_local_shard_metadata};
use crate::shard::state::{ShardReservationGuard, ShardRuntime};

/// Saved metadata rollback entry `(namespace, key, prior_value)`.
pub(crate) type MetadataBackupEntry = (MetadataNamespace, Vec<u8>, Option<Arc<[u8]>>);

/// Saved quarantine metadata rollback entry `(shard_id, key, prior_value)`.
type QuarantineWriteBackup = (ShardId, Vec<u8>, Option<Arc<[u8]>>);

/// Tracks uncommitted volatile writes made during one shard admission so any
/// abort, publisher fault, `UnknownChildren`, or failed `flush()` rolls back
/// cleanly without touching shared or pre-existing objects.
pub(crate) struct UncommittedWrites {
    pub(crate) newly_written_objects: Vec<Cid>,
    pub(crate) metadata_backups: Vec<MetadataBackupEntry>,
    pub(crate) marked_unflushed_shard: bool,
}

impl UncommittedWrites {
    pub(crate) const fn new() -> Self {
        Self {
            newly_written_objects: Vec::new(),
            metadata_backups: Vec::new(),
            marked_unflushed_shard: false,
        }
    }
}

impl Host {
    /// Check whether `shard_id` is permanently quarantined on this host
    /// (consulting both the in-memory quarantine mirror and durable
    /// `SHARD_QUARANTINE_NAMESPACE` metadata in `LocalStore`).
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError`] on local storage I/O or corrupt metadata
    /// failure.
    pub async fn is_shard_quarantined(&self, shard_id: &ShardId) -> Result<bool, LocalStoreError> {
        self.shard_runtime().is_shard_quarantined(shard_id).await
    }

    /// Look up the permanent [`ShardQuarantineRecord`] for `shard_id`, if
    /// quarantined in memory or durably in `LocalStore`.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError`] on local storage I/O or corrupt quarantine
    /// metadata failure.
    pub async fn shard_quarantine_record(
        &self,
        shard_id: &ShardId,
    ) -> Result<Option<ShardQuarantineRecord>, LocalStoreError> {
        self.shard_runtime().shard_quarantine_record(shard_id).await
    }

    /// Persist any in-memory quarantined `ShardId` records whose durable
    /// `SHARD_QUARANTINE_NAMESPACE` writes were previously deferred due to
    /// storage capacity limits or active concurrent shard reservations
    /// (ADR 0014).
    ///
    /// Respects all currently active shard `delta_bytes` reservations and
    /// flushes `LocalStore` atomically (rolling back metadata writes if
    /// `flush()` fails). Returns the canonically sorted `ShardId`s durably
    /// persisted by this call; any records that still exceed unreserved
    /// headroom remain enforced in memory and pending for a future call.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError`] on storage I/O or flush failure.
    pub async fn flush_pending_quarantines(&self) -> Result<Vec<ShardId>, LocalStoreError> {
        self.shard_runtime().flush_pending_quarantines().await
    }

    /// Return all permanently quarantined shards known to this host (merging
    /// in-memory state and durable `SHARD_QUARANTINE_NAMESPACE` records) in
    /// canonical sorted order.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError`] on local storage I/O or corrupt metadata.
    pub async fn quarantined_shards(
        &self,
    ) -> Result<BTreeMap<ShardId, ShardQuarantineRecord>, LocalStoreError> {
        self.shard_runtime().quarantined_shards().await
    }

    /// Return canonically sorted `ShardId`s currently recorded durably in
    /// `SHARD_RETENTION_NAMESPACE` excluding any unflushed volatile admissions.
    ///
    /// Call [`Self::is_shard_durably_retained`] or
    /// [`Self::verify_retained_shard`] to audit per-object crash durability
    /// and structural completeness before advertising a complete replica.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError`] on local storage I/O or corrupt metadata.
    pub async fn retained_shards(&self) -> Result<BTreeSet<ShardId>, LocalStoreError> {
        self.shard_runtime().retained_shards().await
    }

    /// Return `true` iff `shard_id` satisfies **both** structural completeness
    /// (ADR 0014 claim 2) **and** crash-durable retention across
    /// `LocalStore::flush()` (ADR 0014 claim 4), with zero unflushed writes,
    /// all shard metadata durably committed (`LocalStore::is_metadata_durable`),
    /// and every owned object durably intact (`LocalStore::is_object_durable`).
    ///
    /// Never makes false durable retention claims across crashes, unflushed
    /// volatile writes, or post-flush local bit-rot.
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError`] on underlying storage I/O failure.
    pub async fn is_shard_durably_retained(
        &self,
        shard_id: &ShardId,
    ) -> Result<bool, LocalStoreError> {
        self.shard_runtime()
            .is_shard_durably_retained(shard_id)
            .await
    }

    /// Audit `shard_id` against all four ADR 0014 claims, separating
    /// `NotRetained`, `Quarantined`, `Unflushed`, and `Retained` (with live
    /// structural completeness report and per-object plus metadata crash
    /// durability).
    ///
    /// Serializes against concurrent local storage mutations via
    /// `storage_write_gate` so inspection never races in-flight admission or
    /// release writes.
    ///
    /// # Errors
    ///
    /// Returns [`ShardVerificationError`] on underlying storage I/O failure or
    /// structural/manifest verification failure of local metadata.
    pub async fn verify_retained_shard(
        &self,
        shard_id: &ShardId,
        options: &ShardAdmissionOptions,
    ) -> Result<ShardRetentionStatus, ShardVerificationError> {
        self.shard_runtime()
            .verify_retained_shard(shard_id, options)
            .await
    }
}

impl ShardRuntime {
    pub(crate) async fn is_shard_quarantined(
        &self,
        shard_id: &ShardId,
    ) -> Result<bool, LocalStoreError> {
        Ok(self.shard_quarantine_record(shard_id).await?.is_some())
    }

    pub(crate) async fn shard_quarantine_record(
        &self,
        shard_id: &ShardId,
    ) -> Result<Option<ShardQuarantineRecord>, LocalStoreError> {
        if let Some(record) = self.shard_state.get_quarantined(shard_id) {
            return Ok(Some(record));
        }
        match self
            .store
            .get_metadata(&SHARD_QUARANTINE_NAMESPACE, shard_id.as_canonical_bytes())
            .await?
        {
            Some(bytes) => {
                let record = ShardQuarantineRecord::decode(&bytes)?;
                let persisted = self
                    .store
                    .is_metadata_durable(&SHARD_QUARANTINE_NAMESPACE, shard_id.as_canonical_bytes())
                    .await?;
                self.shard_state
                    .record_quarantined(shard_id.clone(), record, persisted);
                Ok(Some(record))
            }
            None => Ok(None),
        }
    }

    pub(crate) async fn flush_pending_quarantines(&self) -> Result<Vec<ShardId>, LocalStoreError> {
        if self.is_shut_down() || self.shard_state.pending_quarantines_snapshot().is_empty() {
            return Ok(Vec::new());
        }
        let host_cancel = self.host_cancel();
        let _write_permit = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.storage_write_gate.acquire()),
        )
        .await
        {
            Either::First(()) | Either::Second(Err(_)) => return Ok(Vec::new()),
            Either::Second(Ok(permit)) => permit,
        };
        if self.is_shut_down() {
            return Ok(Vec::new());
        }

        let pending = self.shard_state.pending_quarantines_snapshot();
        if pending.is_empty() {
            return Ok(Vec::new());
        }

        let usage = self.store.storage_usage().await?;
        let reserved = self.shard_state.total_reserved_bytes();
        let mut remaining_unreserved = usage.available_bytes().saturating_sub(reserved);

        let mut written_backups: Vec<QuarantineWriteBackup> = Vec::new();
        let mut to_flush_identical: Vec<ShardId> = Vec::new();

        for (shard_id, record) in pending {
            let key = shard_id.as_canonical_bytes();
            let value = Arc::<[u8]>::from(record.encode().as_slice());
            let plan = plan_metadata_write(
                self.store.as_ref(),
                &SHARD_QUARANTINE_NAMESPACE,
                key,
                &value,
            )
            .await?;

            if plan.already_identical {
                if self
                    .store
                    .is_metadata_durable(&SHARD_QUARANTINE_NAMESPACE, key)
                    .await?
                {
                    self.shard_state.mark_quarantine_persisted(&shard_id);
                } else {
                    to_flush_identical.push(shard_id);
                }
                continue;
            }

            if plan.net_growth_bytes > remaining_unreserved {
                continue;
            }

            if let Err(err) = self
                .store
                .put_metadata(&SHARD_QUARANTINE_NAMESPACE, key, value)
                .await
            {
                self.rollback_quarantine_metadata_writes(&written_backups)
                    .await;
                return Err(err);
            }
            remaining_unreserved = remaining_unreserved.saturating_sub(plan.net_growth_bytes);
            let key_owned = key.to_vec();
            written_backups.push((shard_id, key_owned, plan.existing_value));
        }

        if written_backups.is_empty() && to_flush_identical.is_empty() {
            return Ok(Vec::new());
        }

        if let Err(err) = self.store.flush().await {
            self.rollback_quarantine_metadata_writes(&written_backups)
                .await;
            return Err(err);
        }

        self.control_state.clear_unflushed();
        self.shard_state.clear_unflushed();

        let mut persisted = BTreeSet::new();
        for (shard_id, _, _) in written_backups {
            self.shard_state.mark_quarantine_persisted(&shard_id);
            persisted.insert(shard_id);
        }
        for shard_id in to_flush_identical {
            self.shard_state.mark_quarantine_persisted(&shard_id);
            persisted.insert(shard_id);
        }
        Ok(persisted.into_iter().collect())
    }

    async fn rollback_quarantine_metadata_writes(&self, written_backups: &[QuarantineWriteBackup]) {
        for (_, key, backup) in written_backups.iter().rev() {
            match backup {
                Some(old_val) => {
                    let _ = self
                        .store
                        .put_metadata(&SHARD_QUARANTINE_NAMESPACE, key, Arc::clone(old_val))
                        .await;
                }
                None => {
                    let _ = self
                        .store
                        .delete_metadata(&SHARD_QUARANTINE_NAMESPACE, key)
                        .await;
                }
            }
        }
    }

    pub(crate) async fn quarantined_shards(
        &self,
    ) -> Result<BTreeMap<ShardId, ShardQuarantineRecord>, LocalStoreError> {
        let mut merged = self.shard_state.quarantined_snapshot();
        let keys = self
            .store
            .list_metadata_keys(&SHARD_QUARANTINE_NAMESPACE)
            .await?;
        for key in keys {
            let shard_id = decode_shard_id_key(&key)?;
            if let Some(bytes) = self
                .store
                .get_metadata(&SHARD_QUARANTINE_NAMESPACE, &key)
                .await?
            {
                let record = ShardQuarantineRecord::decode(&bytes)?;
                merged.entry(shard_id).or_insert(record);
            }
        }
        Ok(merged)
    }

    pub(crate) async fn retained_shards(&self) -> Result<BTreeSet<ShardId>, LocalStoreError> {
        let host_cancel = self.host_cancel();
        let _write_permit = if self.is_shut_down() {
            None
        } else {
            match select_biased(
                pin!(host_cancel.cancelled()),
                pin!(self.storage_write_gate.acquire()),
            )
            .await
            {
                Either::First(()) | Either::Second(Err(_)) => return Ok(BTreeSet::new()),
                Either::Second(Ok(permit)) => Some(permit),
            }
        };

        let unflushed = self.shard_state.unflushed_snapshot();
        let keys = self
            .store
            .list_metadata_keys(&SHARD_RETENTION_NAMESPACE)
            .await?;
        let mut out = BTreeSet::new();
        for key in keys {
            let shard_id = decode_shard_id_key(&key)?;
            if unflushed.contains(&shard_id) {
                continue;
            }
            if !self
                .store
                .is_metadata_durable(&SHARD_RETENTION_NAMESPACE, &key)
                .await?
                || !self
                    .store
                    .is_metadata_durable(&SHARD_DESCRIPTORS_NAMESPACE, &key)
                    .await?
            {
                continue;
            }
            out.insert(shard_id);
        }
        Ok(out)
    }

    pub(crate) async fn is_shard_durably_retained(
        &self,
        shard_id: &ShardId,
    ) -> Result<bool, LocalStoreError> {
        match self
            .verify_retained_shard(shard_id, &ShardAdmissionOptions::new())
            .await
        {
            Ok(status) => Ok(status.is_durable_complete_replica()),
            Err(ShardVerificationError::LocalStore(err)) => Err(err),
            Err(_) => Ok(false),
        }
    }

    pub(crate) async fn verify_retained_shard(
        &self,
        shard_id: &ShardId,
        options: &ShardAdmissionOptions,
    ) -> Result<ShardRetentionStatus, ShardVerificationError> {
        let host_cancel = self.host_cancel();
        let _write_permit = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.storage_write_gate.acquire()),
        )
        .await
        {
            Either::First(()) | Either::Second(Err(_)) => {
                return Ok(ShardRetentionStatus::NotRetained);
            }
            Either::Second(Ok(permit)) => permit,
        };

        if let Some(record) = self.shard_quarantine_record(shard_id).await? {
            return Ok(ShardRetentionStatus::Quarantined(record));
        }
        if self.shard_state.is_unflushed(shard_id) {
            return Ok(ShardRetentionStatus::Unflushed);
        }
        let Some(ret_bytes) = self
            .store
            .get_metadata(&SHARD_RETENTION_NAMESPACE, shard_id.as_canonical_bytes())
            .await?
        else {
            return Ok(ShardRetentionStatus::NotRetained);
        };
        let _ = RetainedShardRecord::decode(&ret_bytes)?;

        let shard_bounds = options.effective_shard_bounds(self.bounds.max_raw_object_bytes);
        let loaded = match load_local_shard_metadata(
            self.store.as_ref(),
            shard_id,
            &shard_bounds,
            self.policy,
            &host_cancel,
        )
        .await
        {
            Ok(loaded) => loaded,
            Err(LoadShardMetadataError::ShutDown) => return Ok(ShardRetentionStatus::NotRetained),
            Err(LoadShardMetadataError::Missing { .. }) => {
                return Ok(ShardRetentionStatus::NotRetained);
            }
            Err(LoadShardMetadataError::Corrupt(detail)) => {
                return Err(ShardVerificationError::LocalStore(
                    LocalStoreError::CorruptLocalData(detail),
                ));
            }
            Err(LoadShardMetadataError::LocalStore(err)) => {
                return Err(ShardVerificationError::LocalStore(err));
            }
        };

        let mut all_metadata_durable = self
            .store
            .is_metadata_durable(&SHARD_RETENTION_NAMESPACE, shard_id.as_canonical_bytes())
            .await?
            && self
                .store
                .is_metadata_durable(&SHARD_DESCRIPTORS_NAMESPACE, shard_id.as_canonical_bytes())
                .await?;
        if all_metadata_durable {
            for page_cid in loaded.manifest_pages.keys() {
                if !self
                    .store
                    .is_metadata_durable(
                        &SHARD_MANIFEST_PAGES_NAMESPACE,
                        page_cid.as_canonical_bytes(),
                    )
                    .await?
                {
                    all_metadata_durable = false;
                    break;
                }
            }
        }
        if !all_metadata_durable {
            return Ok(ShardRetentionStatus::Unflushed);
        }

        let structural_report = verify_shard_structural_in_store_with_policy(
            &loaded.descriptor,
            &ArcPageLookup(&loaded.manifest_pages),
            self.store.as_ref(),
            &shard_bounds,
            &self.bounds,
            self.policy,
        )
        .await?;

        let mut all_objects_durable = structural_report.is_structurally_complete();
        if all_objects_durable {
            for entry in loaded.verified_manifest.entries() {
                if !self.store.is_object_durable(entry.object_cid()).await? {
                    all_objects_durable = false;
                    break;
                }
            }
        }

        Ok(ShardRetentionStatus::Retained {
            descriptor: Box::new(loaded.descriptor),
            structural_report: Box::new(structural_report),
            all_objects_durable,
        })
    }

    pub(crate) async fn handle_verification_failure(
        &self,
        shard_id: &ShardId,
        ver_err: ShardVerificationError,
        is_descriptor_stage: bool,
        uncommitted: &mut UncommittedWrites,
        reservation_guard: &ShardReservationGuard,
        telemetry: ShardAdmissionTelemetry,
    ) -> ShardAdmissionError {
        let cleanup_errors = self
            .rollback_uncommitted_writes(shard_id, uncommitted)
            .await;
        reservation_guard.release();
        let final_err = self
            .quarantine_if_publisher_fault(shard_id, ver_err, is_descriptor_stage, telemetry)
            .await;
        if cleanup_errors.is_empty() {
            final_err
        } else {
            ShardAdmissionError::IncompleteRollback {
                shard_id: shard_id.clone(),
                source: Box::new(final_err),
                cleanup_errors,
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn handle_verification_failure_locked(
        &self,
        shard_id: &ShardId,
        ver_err: ShardVerificationError,
        is_descriptor_stage: bool,
        uncommitted: &mut UncommittedWrites,
        reservation_guard: &ShardReservationGuard,
        telemetry: ShardAdmissionTelemetry,
        write_permit: SemaphorePermit<'_>,
    ) -> ShardAdmissionError {
        let cleanup_errors = self
            .rollback_uncommitted_writes_locked(shard_id, uncommitted, &write_permit)
            .await;
        reservation_guard.release();
        let final_err = self
            .quarantine_if_publisher_fault_locked(
                shard_id,
                ver_err,
                is_descriptor_stage,
                telemetry,
                &write_permit,
            )
            .await;
        drop(write_permit);
        if cleanup_errors.is_empty() {
            final_err
        } else {
            ShardAdmissionError::IncompleteRollback {
                shard_id: shard_id.clone(),
                source: Box::new(final_err),
                cleanup_errors,
            }
        }
    }

    pub(crate) async fn abort_with_rollback(
        &self,
        shard_id: &ShardId,
        primary: ShardAdmissionError,
        uncommitted: &mut UncommittedWrites,
        reservation_guard: &ShardReservationGuard,
    ) -> ShardAdmissionError {
        let cleanup_errors = self
            .rollback_uncommitted_writes(shard_id, uncommitted)
            .await;
        reservation_guard.release();
        if cleanup_errors.is_empty() {
            primary
        } else {
            ShardAdmissionError::IncompleteRollback {
                shard_id: shard_id.clone(),
                source: Box::new(primary),
                cleanup_errors,
            }
        }
    }

    pub(crate) async fn abort_with_rollback_locked(
        &self,
        shard_id: &ShardId,
        primary: ShardAdmissionError,
        uncommitted: &mut UncommittedWrites,
        reservation_guard: &ShardReservationGuard,
        write_permit: SemaphorePermit<'_>,
    ) -> ShardAdmissionError {
        let cleanup_errors = self
            .rollback_uncommitted_writes_locked(shard_id, uncommitted, &write_permit)
            .await;
        drop(write_permit);
        reservation_guard.release();
        if cleanup_errors.is_empty() {
            primary
        } else {
            ShardAdmissionError::IncompleteRollback {
                shard_id: shard_id.clone(),
                source: Box::new(primary),
                cleanup_errors,
            }
        }
    }

    pub(crate) async fn rollback_uncommitted_writes(
        &self,
        shard_id: &ShardId,
        uncommitted: &mut UncommittedWrites,
    ) -> Vec<ShardRollbackFailure> {
        if uncommitted.newly_written_objects.is_empty()
            && uncommitted.metadata_backups.is_empty()
            && !uncommitted.marked_unflushed_shard
        {
            return Vec::new();
        }
        let Ok(write_permit) = self.storage_write_gate.acquire().await else {
            return self
                .rollback_uncommitted_writes_inner(shard_id, uncommitted)
                .await;
        };
        let errors = self
            .rollback_uncommitted_writes_locked(shard_id, uncommitted, &write_permit)
            .await;
        drop(write_permit);
        errors
    }

    pub(crate) async fn rollback_uncommitted_writes_locked(
        &self,
        shard_id: &ShardId,
        uncommitted: &mut UncommittedWrites,
        _write_permit: &SemaphorePermit<'_>,
    ) -> Vec<ShardRollbackFailure> {
        self.rollback_uncommitted_writes_inner(shard_id, uncommitted)
            .await
    }

    async fn rollback_uncommitted_writes_inner(
        &self,
        shard_id: &ShardId,
        uncommitted: &mut UncommittedWrites,
    ) -> Vec<ShardRollbackFailure> {
        let mut cleanup_errors = Vec::new();
        if uncommitted.newly_written_objects.is_empty()
            && uncommitted.metadata_backups.is_empty()
            && !uncommitted.marked_unflushed_shard
        {
            return cleanup_errors;
        }

        let host_cancel = self.host_cancel();
        let has_objects_to_delete = !uncommitted.newly_written_objects.is_empty();
        let has_manifest_pages_to_rollback = uncommitted
            .metadata_backups
            .iter()
            .any(|(ns, _, _)| *ns == SHARD_MANIFEST_PAGES_NAMESPACE);

        let mut protected_objects = self.shard_state.protected_object_cids(Some(shard_id));
        let mut protected_manifest_pages = self
            .shard_state
            .protected_manifest_page_cids(Some(shard_id));
        let mut object_deletion_safe = true;
        let mut manifest_page_rollback_safe = true;

        if has_objects_to_delete || has_manifest_pages_to_rollback {
            let exclude_retained = BTreeSet::from([shard_id.clone()]);
            match self
                .collect_retained_shard_protected_refs(
                    &exclude_retained,
                    Some(shard_id),
                    false,
                    &host_cancel,
                )
                .await
            {
                Ok(refs) => {
                    protected_objects.extend(refs.object_cids);
                    protected_manifest_pages.extend(refs.manifest_page_cids);
                    if !refs.complete {
                        object_deletion_safe = false;
                        manifest_page_rollback_safe = false;
                    }
                }
                Err(RetireError::LocalStore(error)) => {
                    object_deletion_safe = false;
                    manifest_page_rollback_safe = false;
                    cleanup_errors.push(ShardRollbackFailure {
                        target: "retained_shards".into(),
                        operation: ShardRollbackOperation::InspectProtectedReferences,
                        error,
                    });
                }
                Err(_) => {
                    object_deletion_safe = false;
                    manifest_page_rollback_safe = false;
                }
            }
        }

        if has_objects_to_delete {
            match self.store.pinned_cids().await {
                Ok(pins) => {
                    if !pins.is_empty() {
                        match collect_local_retained_cids_in_store(
                            self.store.as_ref(),
                            &self.bounds,
                            self.policy,
                            &pins,
                            false,
                            &host_cancel,
                        )
                        .await
                        {
                            Ok((pin_cids, complete)) => {
                                protected_objects.extend(pin_cids);
                                if !complete {
                                    object_deletion_safe = false;
                                }
                            }
                            Err(RetireError::LocalStore(error)) => {
                                protected_objects.extend(pins);
                                object_deletion_safe = false;
                                cleanup_errors.push(ShardRollbackFailure {
                                    target: "pinned_reachability".into(),
                                    operation: ShardRollbackOperation::InspectProtectedReferences,
                                    error,
                                });
                            }
                            Err(_) => {
                                protected_objects.extend(pins);
                                object_deletion_safe = false;
                            }
                        }
                    }
                }
                Err(error) => {
                    object_deletion_safe = false;
                    cleanup_errors.push(ShardRollbackFailure {
                        target: "pinned_cids".into(),
                        operation: ShardRollbackOperation::InspectProtectedReferences,
                        error,
                    });
                }
            }
        }

        for (namespace, key, backup) in uncommitted.metadata_backups.drain(..).rev() {
            // Never delete or overwrite a shared manifest page with pre-repair
            // invalid bytes when another retained shard or active admission
            // protects that page (or when retained-shard inspection failed).
            if namespace == SHARD_MANIFEST_PAGES_NAMESPACE
                && (!manifest_page_rollback_safe
                    || Cid::from_canonical_bytes(&key)
                        .is_ok_and(|page_cid| protected_manifest_pages.contains(&page_cid)))
            {
                continue;
            }
            match backup {
                Some(old_val) => {
                    if let Err(error) = self.store.put_metadata(&namespace, &key, old_val).await {
                        cleanup_errors.push(ShardRollbackFailure {
                            target: format!("{namespace} ({}B key)", key.len()),
                            operation: ShardRollbackOperation::RestoreMetadata { namespace },
                            error,
                        });
                    }
                }
                None => {
                    if let Err(error) = self.store.delete_metadata(&namespace, &key).await {
                        cleanup_errors.push(ShardRollbackFailure {
                            target: format!("{namespace} ({}B key)", key.len()),
                            operation: ShardRollbackOperation::DeleteMetadata { namespace },
                            error,
                        });
                    }
                }
            }
        }

        let raw_candidates: Vec<Cid> = uncommitted.newly_written_objects.drain(..).rev().collect();
        if object_deletion_safe && !raw_candidates.is_empty() {
            let unreferenced_candidates: Vec<Cid> = raw_candidates
                .into_iter()
                .filter(|cid| !protected_objects.contains(cid))
                .collect();
            let (committed_deletes, _newly_preserved, _deletion_guard) = self
                .shard_state
                .begin_object_deletions(unreferenced_candidates, |cid| cid, Some(shard_id));
            for cid in committed_deletes {
                match self.store.delete_object(&cid).await {
                    Ok(()) => {
                        self.control_state.unmark_unflushed(&cid);
                    }
                    Err(LocalStoreError::Pinned(_)) => {}
                    Err(error) => {
                        cleanup_errors.push(ShardRollbackFailure {
                            target: cid.to_string(),
                            operation: ShardRollbackOperation::DeleteObject,
                            error,
                        });
                    }
                }
            }
        }

        if uncommitted.marked_unflushed_shard {
            self.shard_state.unmark_unflushed(shard_id);
            uncommitted.marked_unflushed_shard = false;
        }

        cleanup_errors
    }

    pub(crate) async fn quarantine_if_publisher_fault(
        &self,
        shard_id: &ShardId,
        ver_err: ShardVerificationError,
        is_descriptor_stage: bool,
        telemetry: ShardAdmissionTelemetry,
    ) -> ShardAdmissionError {
        let Ok(write_permit) = self.storage_write_gate.acquire().await else {
            return self.quarantine_if_publisher_fault_unlocked_memory_only(
                shard_id,
                ver_err,
                is_descriptor_stage,
                telemetry,
            );
        };
        let err = self
            .quarantine_if_publisher_fault_locked(
                shard_id,
                ver_err,
                is_descriptor_stage,
                telemetry,
                &write_permit,
            )
            .await;
        drop(write_permit);
        err
    }

    fn quarantine_if_publisher_fault_unlocked_memory_only(
        &self,
        shard_id: &ShardId,
        ver_err: ShardVerificationError,
        is_descriptor_stage: bool,
        telemetry: ShardAdmissionTelemetry,
    ) -> ShardAdmissionError {
        let reason = match &ver_err {
            ShardVerificationError::Shard(se) => {
                ShardQuarantineReason::from_shard_error(se, is_descriptor_stage)
            }
            other => ShardQuarantineReason::from_verification_error(other),
        };
        let Some(reason) = reason else {
            return ShardAdmissionError::Verification {
                shard_id: shard_id.clone(),
                source: Box::new(ver_err),
                quarantined: false,
                quarantine_persisted: false,
                quarantine_persist_error: None,
                telemetry: Box::new(telemetry),
            };
        };
        let record = ShardQuarantineRecord::new(reason);
        self.shard_state
            .record_quarantined(shard_id.clone(), record, false);
        ShardAdmissionError::Verification {
            shard_id: shard_id.clone(),
            source: Box::new(ver_err),
            quarantined: true,
            quarantine_persisted: false,
            quarantine_persist_error: None,
            telemetry: Box::new(telemetry),
        }
    }

    pub(crate) async fn quarantine_if_publisher_fault_locked(
        &self,
        shard_id: &ShardId,
        ver_err: ShardVerificationError,
        is_descriptor_stage: bool,
        telemetry: ShardAdmissionTelemetry,
        write_permit: &SemaphorePermit<'_>,
    ) -> ShardAdmissionError {
        let reason = match &ver_err {
            ShardVerificationError::Shard(se) => {
                ShardQuarantineReason::from_shard_error(se, is_descriptor_stage)
            }
            other => ShardQuarantineReason::from_verification_error(other),
        };

        let Some(reason) = reason else {
            return ShardAdmissionError::Verification {
                shard_id: shard_id.clone(),
                source: Box::new(ver_err),
                quarantined: false,
                quarantine_persisted: false,
                quarantine_persist_error: None,
                telemetry: Box::new(telemetry),
            };
        };

        let record = ShardQuarantineRecord::new(reason);
        // Record in-memory quarantine unconditionally first so this host
        // refuses re-admission immediately even if LocalStore is at 100% or
        // active concurrent shard reservations leave insufficient unreserved
        // headroom.
        self.shard_state
            .record_quarantined(shard_id.clone(), record, false);

        let (quarantine_persisted, quarantine_persist_error) = self
            .persist_quarantine_record_locked(shard_id, record, write_permit)
            .await;

        ShardAdmissionError::Verification {
            shard_id: shard_id.clone(),
            source: Box::new(ver_err),
            quarantined: true,
            quarantine_persisted,
            quarantine_persist_error: quarantine_persist_error.map(Box::new),
            telemetry: Box::new(telemetry),
        }
    }

    async fn persist_quarantine_record_locked(
        &self,
        shard_id: &ShardId,
        record: ShardQuarantineRecord,
        _write_permit: &SemaphorePermit<'_>,
    ) -> (bool, Option<LocalStoreError>) {
        let key = shard_id.as_canonical_bytes();
        let value = Arc::<[u8]>::from(record.encode().as_slice());

        let plan = match plan_metadata_write(
            self.store.as_ref(),
            &SHARD_QUARANTINE_NAMESPACE,
            key,
            &value,
        )
        .await
        {
            Ok(plan) => plan,
            Err(err) => return (false, Some(err)),
        };

        if plan.already_identical {
            match self
                .store
                .is_metadata_durable(&SHARD_QUARANTINE_NAMESPACE, key)
                .await
            {
                Ok(true) => {
                    self.shard_state.mark_quarantine_persisted(shard_id);
                    return (true, None);
                }
                Ok(false) => {}
                Err(err) => return (false, Some(err)),
            }
        }

        let usage = match self.store.storage_usage().await {
            Ok(usage) => usage,
            Err(err) => return (false, Some(err)),
        };
        let other_reserved = self.shard_state.reserved_bytes_excluding(Some(shard_id));
        let unreserved_available = usage.available_bytes().saturating_sub(other_reserved);
        if plan.net_growth_bytes > unreserved_available {
            return (
                false,
                Some(LocalStoreError::CapacityExceeded {
                    requested_bytes: plan.net_growth_bytes,
                    available_bytes: unreserved_available,
                    budget_bytes: usage.budget_bytes,
                }),
            );
        }

        if !plan.already_identical
            && let Err(err) = self
                .store
                .put_metadata(&SHARD_QUARANTINE_NAMESPACE, key, value)
                .await
        {
            return (false, Some(err));
        }

        match self.store.flush().await {
            Ok(()) => {
                self.control_state.clear_unflushed();
                self.shard_state.clear_unflushed();
                self.shard_state.mark_quarantine_persisted(shard_id);
                (true, None)
            }
            Err(err) => {
                if !plan.already_identical {
                    match plan.existing_value {
                        Some(old_val) => {
                            let _ = self
                                .store
                                .put_metadata(&SHARD_QUARANTINE_NAMESPACE, key, old_val)
                                .await;
                        }
                        None => {
                            let _ = self
                                .store
                                .delete_metadata(&SHARD_QUARANTINE_NAMESPACE, key)
                                .await;
                        }
                    }
                }
                (false, Some(err))
            }
        }
    }
}
