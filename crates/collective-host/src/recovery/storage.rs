//! Symbols are indexed outside the object table, even for k = 1. Reuse the
//! shard descriptor and manifest page cache, but never its retention marker.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_object::{
    Cid, EncodedRecovery, FormatPolicy, RecoveryInventory, RecoveryRecord, ShardBounds, ShardId,
    encode_recovery_record,
};
use collective_runtime::CancellationToken;
use collective_storage::{LocalStore, LocalStoreError, MetadataNamespace, metadata_entry_bytes};

use super::{Metadata, RecoveryFailure};
use crate::shard::metadata::plan_metadata_write;
use crate::shard::release::{
    ArcPageLookup, LoadShardMetadataError, LoadedShardMetadata, load_local_shard_metadata,
};
use crate::shard::state::{ReservationConflict, ShardReservationGuard};
use crate::shard_wire::handler::{ShardCheckError, verify_durable_complete_shard};
use crate::{
    Host, HostPeerHandler, SHARD_DESCRIPTORS_NAMESPACE, SHARD_MANIFEST_PAGES_NAMESPACE,
    ShardAdmissionError,
};

pub const RECORDS: MetadataNamespace = MetadataNamespace::from_static("recovery.records");
pub const FRAGMENTS: MetadataNamespace = MetadataNamespace::from_static("recovery.fragments");
pub const REFERENCES: MetadataNamespace = MetadataNamespace::from_static("recovery.editions");

/// Net budget charge, including namespace and key bytes. Repaired bytes are
/// reported separately: same-width replacement needs no extra disk space.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecoveryWrite {
    pub reserved_delta_bytes: u64,
    pub new_fragment_bytes: u64,
    pub repaired_fragment_bytes: u64,
}

pub(super) struct PendingWrite {
    _guard: ShardReservationGuard,
    rows: Vec<Row>,
}

pub(super) struct Change {
    pub namespace: MetadataNamespace,
    pub key: Vec<u8>,
    pub value: Option<Arc<[u8]>>,
    pub previous: Option<Arc<[u8]>>,
}

impl Change {
    async fn apply(
        &self,
        store: &dyn LocalStore,
        value: &Option<Arc<[u8]>>,
    ) -> Result<(), LocalStoreError> {
        match value {
            Some(bytes) => {
                store
                    .put_metadata(&self.namespace, &self.key, Arc::clone(bytes))
                    .await
            }
            None => store.delete_metadata(&self.namespace, &self.key).await,
        }
    }
}

/// Caller holds the host write gate. No peer awaits inside a transaction.
pub(super) async fn commit(
    store: &dyn LocalStore,
    changes: &[Change],
) -> Result<(), RecoveryFailure> {
    let mut done = 0;
    let result = async {
        for change in changes {
            change.apply(store, &change.value).await?;
            done += 1;
        }
        store.flush().await
    }
    .await;
    if let Err(source) = result {
        let mut failures = Vec::new();
        for change in changes[..done].iter().rev() {
            if let Err(err) = change.apply(store, &change.previous).await {
                failures.push(err);
            }
        }
        if failures.is_empty() {
            return Err(source.into());
        }
        return Err(RecoveryFailure::Rollback { source, failures });
    }
    Ok(())
}

pub(super) async fn load_inventory(
    store: &dyn LocalStore,
    id: &ShardId,
    policy: FormatPolicy,
    cancel: &CancellationToken,
) -> Result<LoadedShardMetadata, RecoveryFailure> {
    load_local_shard_metadata(store, id, &ShardBounds::DRAFT_DEFAULT, policy, cancel)
        .await
        .map_err(|e| match e {
            LoadShardMetadataError::ShutDown => ShardAdmissionError::ShutDown.into(),
            LoadShardMetadataError::LocalStore(err) => err.into(),
            LoadShardMetadataError::Missing { missing_cid } => {
                LocalStoreError::CorruptLocalData(format!("missing inventory {missing_cid}")).into()
            }
            LoadShardMetadataError::Corrupt(detail) => {
                LocalStoreError::CorruptLocalData(detail).into()
            }
        })
}

impl<S: LocalStore> HostPeerHandler<S> {
    /// A flushed full holder can generate a requested symbol on demand. This
    /// avoids treating the publisher's transient codeword as free storage.
    pub(super) async fn encode_local_locked(
        &self,
        id: &ShardId,
        k: usize,
        m: usize,
        cancel: &CancellationToken,
    ) -> Result<EncodedRecovery, RecoveryFailure> {
        let store = self.store.as_ref();
        let complete = verify_durable_complete_shard(
            store,
            id,
            &self.shard_bounds,
            &self.bounds,
            self.policy,
            self.shard_state.as_deref(),
            cancel,
        )
        .await
        .map_err(|e| match e {
            ShardCheckError::Cancelled => RecoveryFailure::from(ShardAdmissionError::ShutDown),
            ShardCheckError::LocalStore(err) => err.into(),
        })?;
        if !complete {
            return Err(LocalStoreError::UnavailableLocally.into());
        }
        let loaded = load_inventory(store, id, self.policy, cancel).await?;
        let inventory = RecoveryInventory::verify(
            id,
            &loaded.descriptor_bytes,
            &ArcPageLookup(&loaded.manifest_pages),
            self.policy,
        )?;
        let mut objects = BTreeMap::new();
        for entry in loaded.verified_manifest.entries() {
            if cancel.is_cancelled() {
                return Err(ShardAdmissionError::ShutDown.into());
            }
            let cid = entry.object_cid();
            objects.insert(cid, store.get_object(cid).await?);
        }
        Ok(inventory.encode(k, m, |cid| objects.get(cid).map(AsRef::as_ref), self.policy)?)
    }
}

impl Host {
    /// Publish a full copy of the external record for a locally durable shard.
    /// No fragments or new edition objects are stored. The holder can supply
    /// any position until its full copy is released.
    pub async fn archive_shard(
        &self,
        edition: &Cid,
        id: &ShardId,
        k: usize,
        m: usize,
    ) -> Result<(Cid, RecoveryRecord), RecoveryFailure> {
        let _permit = self
            .acquire_storage_write_permit()
            .await
            .map_err(|_| ShardAdmissionError::ShutDown)?;
        if self.shard_state.is_admission_in_progress(id) {
            return Err(ShardAdmissionError::AdmissionInProgress {
                shard_id: id.clone(),
            }
            .into());
        }
        let encoded = self
            .peer_handler
            .encode_local_locked(id, k, m, &self.cancellation_token())
            .await?;
        let record_cid = encoded.record_cid();
        let record = encoded.record();
        let rows = reference_rows(edition, record_cid, record, self.config.policy)?;
        self.write_recovery_locked(id, rows).await?;
        Ok((record_cid.clone(), record.clone()))
    }

    /// Reserve only outstanding disk growth before pulling any symbol. Share
    /// the reservation pool with full-copy admissions and opportunistic reads.
    pub(super) async fn reserve_recovery(
        &self,
        edition: &Cid,
        metadata: &Metadata,
        position: Option<usize>,
    ) -> Result<PendingWrite, RecoveryFailure> {
        let record = &metadata.record;
        let id = record.shard_id();
        let conflict = |err| -> RecoveryFailure {
            match err {
                ReservationConflict::AlreadyInProgress => {
                    ShardAdmissionError::AdmissionInProgress {
                        shard_id: id.clone(),
                    }
                    .into()
                }
                ReservationConflict::Quarantined(record) => ShardAdmissionError::Quarantined {
                    shard_id: id.clone(),
                    record,
                }
                .into(),
                ReservationConflict::CapacityExceeded(e) => e.into(),
            }
        };
        let _permit = self
            .acquire_storage_write_permit()
            .await
            .map_err(|_| ShardAdmissionError::ShutDown)?;
        let guard = self
            .shard_state
            .try_begin_admission(id.clone())
            .map_err(conflict)?;
        let mut rows = reference_rows(edition, &metadata.record_cid, record, self.config.policy)?;
        rows.push((
            SHARD_DESCRIPTORS_NAMESPACE,
            record.shard_id().as_canonical_bytes().to_vec(),
            Arc::clone(&metadata.descriptor),
        ));
        rows.extend(metadata.pages.iter().map(|(cid, raw)| {
            (
                SHARD_MANIFEST_PAGES_NAMESPACE,
                cid.as_canonical_bytes().to_vec(),
                Arc::clone(raw),
            )
        }));
        let mut delta = 0;
        for (ns, key, bytes) in &rows {
            let previous = self.store.metadata_size(ns, key).await?.unwrap_or(0);
            delta += metadata_entry_bytes(ns, key, bytes)?.saturating_sub(previous);
        }
        if let Some(i) = position {
            let cid = record
                .fragment_cids()
                .get(i)
                .ok_or(collective_object::RecoveryError::InvalidFragmentIndex(i))?;
            let key = cid.as_canonical_bytes();
            let previous = self
                .store
                .metadata_size(&FRAGMENTS, key)
                .await?
                .unwrap_or(0);
            let charged = metadata_entry_bytes(&FRAGMENTS, key, &[])? + record.symbol_len() as u64;
            delta += charged.saturating_sub(previous);
        }
        self.shard_state
            .commit_stage2_reservation(
                id,
                delta,
                self.store.storage_usage().await?,
                BTreeSet::new(),
                metadata.pages.keys().cloned().collect(),
            )
            .map_err(conflict)?;
        Ok(PendingWrite {
            _guard: guard,
            rows,
        })
    }

    pub(super) async fn store_recovery(
        &self,
        mut pending: PendingWrite,
        metadata: &Metadata,
        symbol: Option<(usize, Arc<[u8]>)>,
    ) -> Result<RecoveryWrite, RecoveryFailure> {
        let record = &metadata.record;
        if let Some((index, bytes)) = symbol {
            record.verify_fragment(index, &bytes, self.config.policy)?;
            pending.rows.push((
                FRAGMENTS,
                record.fragment_cids()[index].as_canonical_bytes().to_vec(),
                bytes,
            ));
        }
        let _permit = self
            .acquire_storage_write_permit()
            .await
            .map_err(|_| ShardAdmissionError::ShutDown)?;
        self.write_recovery_locked(record.shard_id(), pending.rows)
            .await
    }

    async fn write_recovery_locked(
        &self,
        id: &ShardId,
        rows: Vec<Row>,
    ) -> Result<RecoveryWrite, RecoveryFailure> {
        if let Some(record) = self.shard_quarantine_record(id).await? {
            return Err(ShardAdmissionError::Quarantined {
                shard_id: id.clone(),
                record,
            }
            .into());
        }
        let mut result = RecoveryWrite::default();
        let mut changes = Vec::new();
        for (namespace, key, bytes) in rows {
            let plan = plan_metadata_write(self.store.as_ref(), &namespace, &key, &bytes).await?;
            if plan.already_identical {
                continue;
            }
            result.reserved_delta_bytes += plan.net_growth_bytes;
            if namespace == FRAGMENTS {
                if plan.existed_corrupt || plan.existing_value.is_some() {
                    result.repaired_fragment_bytes += bytes.len() as u64;
                } else {
                    result.new_fragment_bytes += bytes.len() as u64;
                }
            }
            changes.push(Change {
                namespace,
                key,
                value: Some(bytes),
                previous: plan.existing_value,
            });
        }
        let usage = self.store.storage_usage().await?;
        let available = usage
            .available_bytes()
            .saturating_sub(self.shard_state.reserved_bytes_excluding(Some(id)));
        if result.reserved_delta_bytes > available {
            return Err(LocalStoreError::CapacityExceeded {
                requested_bytes: result.reserved_delta_bytes,
                available_bytes: available,
                budget_bytes: usage.budget_bytes,
            }
            .into());
        }
        commit(self.store.as_ref(), &changes).await?;
        Ok(result)
    }
}

type Row = (MetadataNamespace, Vec<u8>, Arc<[u8]>);

fn reference_rows(
    edition: &Cid,
    record_cid: &Cid,
    record: &RecoveryRecord,
    policy: FormatPolicy,
) -> Result<Vec<Row>, RecoveryFailure> {
    crate::peer::validate_cid_verifiable(edition, policy)
        .map_err(collective_object::RecoveryError::Wire)?;
    let key = [
        record.shard_id().as_canonical_bytes(),
        edition.as_canonical_bytes(),
    ]
    .concat();
    Ok(vec![
        (REFERENCES, key, Arc::from([0x81])),
        (
            RECORDS,
            record_cid.as_canonical_bytes().to_vec(),
            Arc::from(encode_recovery_record(record, policy)?),
        ),
    ])
}
