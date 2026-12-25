//! Durable `ShardId` quarantine state, four-claim durable retention
//! inspection, and shared-reference-safe rollback cleanup for failed shard
//! admissions (ADR 0003, ADR 0005, ADR 0008, ADR 0014).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_object::{Cid, ShardId};
use collective_storage::{
    LocalStoreError, MetadataNamespace, ShardVerificationError,
    verify_shard_structural_in_store_with_policy,
};

use crate::host::Host;
use crate::shard::config::{ShardAdmissionOptions, ShardAdmissionTelemetry, ShardRetentionStatus};
use crate::shard::error::{ShardAdmissionError, ShardRollbackFailure, ShardRollbackOperation};
use crate::shard::metadata::{
    RetainedShardRecord, SHARD_MANIFEST_PAGES_NAMESPACE, SHARD_QUARANTINE_NAMESPACE,
    SHARD_RETENTION_NAMESPACE, ShardQuarantineReason, ShardQuarantineRecord, decode_shard_id_key,
};
use crate::shard::release::{ArcPageLookup, LoadShardMetadataError, load_local_shard_metadata};
use crate::shard::state::ShardReservationGuard;

/// Saved metadata rollback entry `(namespace, key, prior_value)`.
pub(crate) type MetadataBackupEntry = (MetadataNamespace, Vec<u8>, Option<Arc<[u8]>>);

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
        Ok(self.shard_quarantine_record(shard_id).await?.is_some())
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
                self.shard_state
                    .record_quarantined(shard_id.clone(), record);
                Ok(Some(record))
            }
            None => Ok(None),
        }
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

    /// Return canonically sorted `ShardId`s currently recorded in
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
        let unflushed = self.shard_state.unflushed_snapshot();
        let keys = self
            .store
            .list_metadata_keys(&SHARD_RETENTION_NAMESPACE)
            .await?;
        let mut out = BTreeSet::new();
        for key in keys {
            let shard_id = decode_shard_id_key(&key)?;
            if !unflushed.contains(&shard_id) {
                out.insert(shard_id);
            }
        }
        Ok(out)
    }

    /// Return `true` iff `shard_id` satisfies **both** structural completeness
    /// (ADR 0014 claim 2) **and** crash-durable retention across
    /// `LocalStore::flush()` (ADR 0014 claim 4), with zero unflushed writes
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
        match self
            .verify_retained_shard(shard_id, &ShardAdmissionOptions::new())
            .await
        {
            Ok(status) => Ok(status.is_durable_complete_replica()),
            Err(ShardVerificationError::LocalStore(err)) => Err(err),
            Err(_) => Ok(false),
        }
    }

    /// Audit `shard_id` against all four ADR 0014 claims, separating
    /// `NotRetained`, `Quarantined`, `Unflushed`, and `Retained` (with live
    /// structural completeness report and per-object crash durability).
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

        let shard_bounds = options.effective_shard_bounds(self.config.bounds.max_raw_object_bytes);
        let host_cancel = self.tasks.cancellation_token();
        let loaded = match load_local_shard_metadata(
            self.store.as_ref(),
            shard_id,
            &shard_bounds,
            self.config.policy,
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

        let structural_report = verify_shard_structural_in_store_with_policy(
            &loaded.descriptor,
            &ArcPageLookup(&loaded.manifest_pages),
            self.store.as_ref(),
            &shard_bounds,
            &self.config.bounds,
            self.config.policy,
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
        let final_err = self
            .quarantine_if_publisher_fault(shard_id, ver_err, is_descriptor_stage, telemetry)
            .await;
        reservation_guard.release();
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

    pub(crate) async fn rollback_uncommitted_writes(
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

        let _write_permit = self.storage_write_gate.acquire().await.ok();

        let host_cancel = self.tasks.cancellation_token();
        let mut protected_objects = self.shard_state.protected_object_cids(Some(shard_id));
        let mut protected_manifest_pages = self
            .shard_state
            .protected_manifest_page_cids(Some(shard_id));
        let mut object_deletion_safe = true;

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
                }
            }
            Err(_) => {
                object_deletion_safe = false;
            }
        }

        if let Ok(pins) = self.store.pinned_cids().await
            && !pins.is_empty()
        {
            match self
                .collect_local_retained_cids(&pins, false, &host_cancel)
                .await
            {
                Ok((pin_cids, complete)) => {
                    protected_objects.extend(pin_cids);
                    if !complete {
                        object_deletion_safe = false;
                    }
                }
                Err(_) => {
                    protected_objects.extend(pins);
                    object_deletion_safe = false;
                }
            }
        }

        for (namespace, key, backup) in uncommitted.metadata_backups.drain(..).rev() {
            if namespace == SHARD_MANIFEST_PAGES_NAMESPACE
                && let Ok(page_cid) = Cid::from_canonical_bytes(&key)
                && protected_manifest_pages.contains(&page_cid)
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

        for cid in uncommitted.newly_written_objects.drain(..).rev() {
            if !object_deletion_safe || protected_objects.contains(&cid) {
                continue;
            }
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
        // refuses re-admission immediately even if LocalStore is at 100%.
        self.shard_state
            .record_quarantined(shard_id.clone(), record);

        let (quarantine_persisted, quarantine_persist_error) =
            self.persist_quarantine_record(shard_id, record).await;

        ShardAdmissionError::Verification {
            shard_id: shard_id.clone(),
            source: Box::new(ver_err),
            quarantined: true,
            quarantine_persisted,
            quarantine_persist_error: quarantine_persist_error.map(Box::new),
            telemetry: Box::new(telemetry),
        }
    }

    async fn persist_quarantine_record(
        &self,
        shard_id: &ShardId,
        record: ShardQuarantineRecord,
    ) -> (bool, Option<LocalStoreError>) {
        let Ok(_write_permit) = self.storage_write_gate.acquire().await else {
            return (false, None);
        };
        let key = shard_id.as_canonical_bytes();
        let value = Arc::<[u8]>::from(record.encode().as_slice());
        if let Err(err) = self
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
                (true, None)
            }
            Err(err) => {
                let _ = self
                    .store
                    .delete_metadata(&SHARD_QUARANTINE_NAMESPACE, key)
                    .await;
                (false, Some(err))
            }
        }
    }
}
