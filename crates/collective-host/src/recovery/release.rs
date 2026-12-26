//! Local retirement is a mark/sweep of external records, not a network delete.
//! Several editions can use one shard, several codings can name a shard, and
//! even unrelated records can commit the same symbol CID.

use std::collections::{BTreeMap, BTreeSet};

use collective_object::{Cid, RecoveryRecord, ShardId, verify_and_decode_recovery_record};
use collective_storage::{LocalStoreError, metadata_entry_bytes};

use super::storage::{Change, commit, load_inventory};
use super::{FRAGMENTS, RECORDS, REFERENCES, RecoveryFailure};
use crate::shard::release::LoadedShardMetadata;
use crate::{
    Host, SHARD_DESCRIPTORS_NAMESPACE, SHARD_MANIFEST_PAGES_NAMESPACE, ShardAdmissionError,
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecoveryRelease {
    pub records: BTreeSet<Cid>,
    pub fragments: BTreeSet<Cid>,
    pub reclaimed_bytes: u64,
}

fn corrupt(error: impl std::fmt::Display) -> LocalStoreError {
    LocalStoreError::CorruptLocalData(format!("recovery metadata: {error}"))
}

impl Host {
    pub(crate) async fn recovery_records_locked(
        &self,
    ) -> Result<BTreeMap<Cid, RecoveryRecord>, LocalStoreError> {
        let mut records = BTreeMap::new();
        for key in self.store.list_metadata_keys(&RECORDS).await? {
            let cid = Cid::from_canonical_bytes(&key).map_err(corrupt)?;
            let raw = self
                .store
                .get_metadata(&RECORDS, &key)
                .await?
                .ok_or_else(|| corrupt("missing record"))?;
            let record = verify_and_decode_recovery_record(&cid, &raw, self.config.policy)
                .map_err(corrupt)?;
            records.insert(cid, record);
        }
        Ok(records)
    }

    /// Shared inventory pages must survive releasing a *full* shard even on
    /// a host that no longer wants to retain any of its edition objects.
    pub(crate) async fn recovery_inventories_locked(
        &self,
        records: &BTreeMap<Cid, RecoveryRecord>,
    ) -> Result<BTreeMap<ShardId, LoadedShardMetadata>, LocalStoreError> {
        let mut inventories = BTreeMap::new();
        for record in records.values() {
            let id = record.shard_id();
            if !inventories.contains_key(id) {
                let loaded = load_inventory(
                    self.store.as_ref(),
                    id,
                    self.config.policy,
                    &self.cancellation_token(),
                )
                .await
                .map_err(|err| match err {
                    RecoveryFailure::Store(e) => e,
                    other => corrupt(other),
                })?;
                inventories.insert(id.clone(), loaded);
            }
        }
        Ok(inventories)
    }

    /// Remove the supplied edition references and collect unreferenced
    /// recovery state. `retained` is the union of any additional retained
    /// directories (including editions not seeded on this host). Pass empty
    /// `retired` to sweep again after unpinning or releasing full copies.
    /// Incomplete local reachability aborts the sweep before any deletion.
    pub async fn release_recovery(
        &self,
        retired: &[Cid],
        retained: &BTreeSet<ShardId>,
    ) -> Result<RecoveryRelease, RecoveryFailure> {
        let _permit = self
            .acquire_storage_write_permit()
            .await
            .map_err(|_| ShardAdmissionError::ShutDown)?;
        let mut result = RecoveryRelease::default();
        let records = self.recovery_records_locked().await?;
        if records.is_empty() {
            return Ok(result);
        }
        let mut keep = retained.clone();
        keep.extend(self.tracked_shards());
        let mut deletes = BTreeSet::new();
        for key in self.store.list_metadata_keys(&REFERENCES).await? {
            let (id, rest) = Cid::decode_prefix(&key).map_err(corrupt)?;
            let edition = Cid::from_canonical_bytes(rest).map_err(corrupt)?;
            if self.store.get_metadata(&REFERENCES, &key).await?.as_deref() != Some(&[0x81]) {
                return Err(corrupt("invalid edition reference").into());
            }
            let id = ShardId::from_cid(id);
            if retired.contains(&edition) {
                if self.shard_state.is_admission_in_progress(&id) {
                    return Err(ShardAdmissionError::AdmissionInProgress { shard_id: id }.into());
                }
                deletes.insert((REFERENCES, key.to_vec()));
            } else {
                keep.insert(id);
            }
        }

        let cancel = self.cancellation_token();
        let runtime = self.shard_runtime();
        let retention = runtime.retention_context(&cancel);
        let refs = retention
            .collect_retained_shard_protected_refs(None, true)
            .await
            .map_err(|e| RecoveryFailure::Retention(Box::new(e)))?;
        let live = retention
            .protected_objects_locked(refs.object_cids, &[])
            .await
            .map_err(|e| RecoveryFailure::Retention(Box::new(e)))?;
        let pins = self.store.pinned_cids().await?;
        let mut kept_pages = refs.manifest_page_cids;
        let mut candidate_pages = BTreeSet::new();
        for (id, loaded) in self.recovery_inventories_locked(&records).await? {
            if self.shard_state.is_admission_in_progress(&id)
                || loaded
                    .descriptor
                    .entry_roots()
                    .iter()
                    .any(|cid| live.contains(cid) || refs.stop_boundaries.contains(cid))
                || loaded
                    .verified_manifest
                    .entries()
                    .iter()
                    .any(|entry| pins.contains(entry.object_cid()))
            {
                keep.insert(id.clone());
            }
            if keep.contains(&id) {
                kept_pages.extend(loaded.manifest_pages.into_keys());
            } else {
                deletes.insert((
                    SHARD_DESCRIPTORS_NAMESPACE,
                    id.as_canonical_bytes().to_vec(),
                ));
                candidate_pages.extend(loaded.manifest_pages.into_keys());
            }
        }
        for page in candidate_pages.difference(&kept_pages) {
            deletes.insert((
                SHARD_MANIFEST_PAGES_NAMESPACE,
                page.as_canonical_bytes().to_vec(),
            ));
        }
        let mut kept_symbols = BTreeSet::new();
        for (cid, record) in records {
            if keep.contains(record.shard_id()) {
                kept_symbols.extend(record.fragment_cids().iter().cloned());
            } else {
                deletes.insert((RECORDS, cid.as_canonical_bytes().to_vec()));
                result.records.insert(cid);
            }
        }
        for key in self.store.list_metadata_keys(&FRAGMENTS).await? {
            let cid = Cid::from_canonical_bytes(&key).map_err(corrupt)?;
            if !kept_symbols.contains(&cid) {
                deletes.insert((FRAGMENTS, key.to_vec()));
                result.fragments.insert(cid);
            }
        }
        let mut changes = Vec::new();
        for (namespace, key) in deletes {
            let previous = self
                .store
                .get_metadata(&namespace, &key)
                .await?
                .ok_or_else(|| corrupt("missing release target"))?;
            result.reclaimed_bytes += metadata_entry_bytes(&namespace, &key, &previous)?;
            changes.push(Change {
                namespace,
                key,
                value: None,
                previous: Some(previous),
            });
        }
        if !changes.is_empty() {
            commit(self.store.as_ref(), &changes).await?;
        }
        Ok(result)
    }
}
