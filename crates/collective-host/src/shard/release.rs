//! Shared-object-safe shard release, shard inventory protection for host-wide
//! retention marking, and rollback helpers (ADRs 0002, 0003, 0008, 0010, and 0014).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::sync::Arc;

use collective_object::{
    Cid, FormatPolicy, ManifestPageLookup, ManifestVerification, ShardBounds, ShardDescriptor,
    ShardId, VerifiedManifest, verify_and_decode_shard_descriptor, verify_manifest,
};
use collective_runtime::{CancellationToken, Either, select_biased};
use collective_storage::{LocalStore, LocalStoreError, MetadataNamespace, metadata_entry_bytes};

use crate::host::Host;
use crate::retire::{RetentionContext, RetireError};
use crate::shard::config::{ShardReleaseOptions, ShardReleaseOutcome};
use crate::shard::error::{ShardReleaseError, ShardRollbackFailure, ShardRollbackOperation};
use crate::shard::metadata::{
    RetainedShardRecord, SHARD_DESCRIPTORS_NAMESPACE, SHARD_MANIFEST_PAGES_NAMESPACE,
    SHARD_RETENTION_NAMESPACE, decode_shard_id_key,
};
use crate::shard::state::CacheReservationGuard;

type DeletedMetadataBackup = (MetadataNamespace, Vec<u8>, Arc<[u8]>);
type ReleaseObjectDelete = (Cid, Option<Arc<[u8]>>, u64);

/// Lightweight [`ManifestPageLookup`] adapter over a `BTreeMap<Cid, Arc<[u8]>>`.
pub(crate) struct ArcPageLookup<'a>(pub(crate) &'a BTreeMap<Cid, Arc<[u8]>>);

impl ManifestPageLookup for ArcPageLookup<'_> {
    fn lookup_manifest_page(&self, page_cid: &Cid) -> Option<Cow<'_, [u8]>> {
        self.0
            .get(page_cid)
            .map(|bytes| Cow::Borrowed(bytes.as_ref()))
    }
}

/// Verified descriptor, raw manifest pages, and canonical manifest inventory
/// loaded strictly from local `LocalStore` metadata for one retained shard.
pub(crate) struct LoadedShardMetadata {
    pub(crate) descriptor: ShardDescriptor,
    pub(crate) descriptor_bytes: Arc<[u8]>,
    pub(crate) manifest_pages: BTreeMap<Cid, Arc<[u8]>>,
    pub(crate) verified_manifest: VerifiedManifest,
}

pub(crate) enum LoadShardMetadataError {
    ShutDown,
    Missing { missing_cid: Cid },
    Corrupt(String),
    LocalStore(LocalStoreError),
}

/// Load and verify a retained shard's descriptor and complete canonical
/// manifest tree strictly from `LocalStore` metadata.
pub(crate) async fn load_local_shard_metadata(
    store: &dyn LocalStore,
    shard_id: &ShardId,
    shard_bounds: &ShardBounds,
    policy: FormatPolicy,
    host_cancel: &CancellationToken,
) -> Result<LoadedShardMetadata, LoadShardMetadataError> {
    let descriptor_bytes = match select_biased(
        pin!(host_cancel.cancelled()),
        pin!(store.get_metadata(&SHARD_DESCRIPTORS_NAMESPACE, shard_id.as_canonical_bytes())),
    )
    .await
    {
        Either::First(()) => return Err(LoadShardMetadataError::ShutDown),
        Either::Second(Ok(Some(bytes))) => bytes,
        Either::Second(Ok(None)) => {
            return Err(LoadShardMetadataError::Missing {
                missing_cid: shard_id.as_cid().clone(),
            });
        }
        Either::Second(Err(LocalStoreError::CorruptLocalData(detail))) => {
            return Err(LoadShardMetadataError::Corrupt(detail));
        }
        Either::Second(Err(err)) => return Err(LoadShardMetadataError::LocalStore(err)),
    };

    let descriptor =
        verify_and_decode_shard_descriptor(shard_id, &descriptor_bytes, shard_bounds, policy)
            .map_err(|err| LoadShardMetadataError::Corrupt(err.to_string()))?;

    let mut manifest_pages: BTreeMap<Cid, Arc<[u8]>> = BTreeMap::new();
    let verified_manifest = loop {
        match verify_manifest(
            &descriptor,
            &ArcPageLookup(&manifest_pages),
            shard_bounds,
            policy,
        ) {
            Ok(ManifestVerification::Complete(verified)) => break verified,
            Ok(ManifestVerification::Incomplete { missing_pages }) => {
                for page_cid in missing_pages {
                    let meta_res = select_biased(
                        pin!(host_cancel.cancelled()),
                        pin!(store.get_metadata(
                            &SHARD_MANIFEST_PAGES_NAMESPACE,
                            page_cid.as_canonical_bytes(),
                        )),
                    )
                    .await;
                    let page_bytes = match meta_res {
                        Either::First(()) => return Err(LoadShardMetadataError::ShutDown),
                        Either::Second(Ok(Some(bytes))) => bytes,
                        Either::Second(Ok(None)) => {
                            return Err(LoadShardMetadataError::Missing {
                                missing_cid: page_cid,
                            });
                        }
                        Either::Second(Err(LocalStoreError::CorruptLocalData(detail))) => {
                            return Err(LoadShardMetadataError::Corrupt(detail));
                        }
                        Either::Second(Err(err)) => {
                            return Err(LoadShardMetadataError::LocalStore(err));
                        }
                    };
                    manifest_pages.insert(page_cid, page_bytes);
                }
            }
            Err(err) => return Err(LoadShardMetadataError::Corrupt(err.to_string())),
        }
    };

    Ok(LoadedShardMetadata {
        descriptor,
        descriptor_bytes,
        manifest_pages,
        verified_manifest,
    })
}

/// Protected object and manifest-page CID sets collected across surviving
/// retained shards, active concurrent admissions, and active cache
/// reservations.
pub(crate) struct ProtectedShardRefs {
    pub(crate) object_cids: BTreeSet<Cid>,
    pub(crate) manifest_page_cids: BTreeSet<Cid>,
    pub(crate) stop_boundaries: BTreeSet<Cid>,
    pub(crate) complete: bool,
}

impl Host {
    /// Protect one cached bare [`Cid`] from reclamation until the returned
    /// [`CacheReservationGuard`] is dropped (ADR 0014).
    ///
    /// Returns `None` if `cid` is already committed to deletion by an
    /// in-progress deletion transaction.
    #[must_use]
    pub fn reserve_cached_object(&self, cid: Cid) -> Option<CacheReservationGuard> {
        self.shard_state
            .reserve_cached_objects(std::iter::once(cid))
    }

    /// Protect one or more cached bare [`Cid`]s from reclamation until the
    /// returned [`CacheReservationGuard`] is dropped (ADR 0014).
    ///
    /// Returns `None` (without registering any partial reservation) if any
    /// requested CID is already committed to deletion by an in-progress
    /// deletion transaction.
    #[must_use]
    pub fn reserve_cached_objects(
        &self,
        cids: impl IntoIterator<Item = Cid>,
    ) -> Option<CacheReservationGuard> {
        self.shard_state.reserve_cached_objects(cids)
    }

    /// Return the exact sum of unspent incremental `delta_bytes` currently
    /// reserved by active concurrent shard admissions on this host.
    #[must_use]
    pub fn active_shard_reserved_bytes(&self) -> u64 {
        self.shard_state.total_reserved_bytes()
    }

    /// Shared-object-safe release of a single retained shard `shard_id`
    /// (ADR 0014).
    ///
    /// Deletes per-shard retention and descriptor metadata, manifest pages not
    /// referenced by any surviving retained shard or active admission, and
    /// owned objects in `M(S)` (strictly respecting `stop_boundaries`) not
    /// protected by any surviving host retention (see [`Self::release_shards`]),
    /// then flushes `LocalStore` atomically with rollback on failure.
    ///
    /// # Errors
    ///
    /// Returns [`ShardReleaseError`] on shutdown, active concurrent admission,
    /// incomplete/corrupt surviving retained reachability (fail-closed), or
    /// local storage failure.
    pub async fn release_shard(
        &self,
        shard_id: &ShardId,
    ) -> Result<ShardReleaseOutcome, ShardReleaseError> {
        self.release_shard_with_options(shard_id, &ShardReleaseOptions::new())
            .await
    }

    /// Shared-object-safe release of a single retained shard with explicit
    /// [`ShardReleaseOptions`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ShardReleaseError`] variants as [`Self::release_shard`].
    pub async fn release_shard_with_options(
        &self,
        shard_id: &ShardId,
        options: &ShardReleaseOptions,
    ) -> Result<ShardReleaseOutcome, ShardReleaseError> {
        self.release_shards(std::slice::from_ref(shard_id), options)
            .await
    }

    /// Atomically release one or more retained shards in a single serialized
    /// `LocalStore` transaction and `flush()` (ADR 0014).
    ///
    /// Releasing overlapping shards together in one call reclaims objects
    /// shared exclusively among the released set while preserving every object
    /// still referenced by any surviving retained shard, independent pin,
    /// pending local commit tip, history pin, `options.retained_roots`,
    /// tracked replica or partial holding, in-flight replication write,
    /// active admission, [`crate::CacheReservation`], or [`CacheReservationGuard`].
    /// Only manifest members are deletion candidates; following links past
    /// `stop_boundaries` would include objects the shard does not own.
    ///
    /// # Errors
    ///
    /// Returns [`ShardReleaseError`] on shutdown, active concurrent admission
    /// for a target shard, incomplete/corrupt surviving retained reachability
    /// (fail-closed), or local storage failure (with full rollback).
    pub async fn release_shards(
        &self,
        shard_ids: &[ShardId],
        options: &ShardReleaseOptions,
    ) -> Result<ShardReleaseOutcome, ShardReleaseError> {
        if self.is_shut_down() {
            return Err(ShardReleaseError::ShutDown);
        }

        let target_shards: BTreeSet<ShardId> = shard_ids.iter().cloned().collect();
        if target_shards.is_empty() {
            return Ok(ShardReleaseOutcome::default());
        }

        let _write_permit = self
            .acquire_storage_write_permit()
            .await
            .map_err(|_| ShardReleaseError::ShutDown)?;
        let host_cancel = self.tasks.cancellation_token();
        if host_cancel.is_cancelled() {
            return Err(ShardReleaseError::ShutDown);
        }

        for shard_id in &target_shards {
            if self.shard_state.is_admission_in_progress(shard_id) {
                return Err(ShardReleaseError::AdmissionInProgress {
                    shard_id: shard_id.clone(),
                });
            }
        }

        let shard_bounds = options.effective_shard_bounds(self.config.bounds.max_raw_object_bytes);
        let runtime = self.shard_runtime();
        let retention = runtime.retention_context(&host_cancel);

        let (all_retained, _) = retention
            .retained_shard_ids(true)
            .await
            .map_err(map_retire_error_to_release)?;
        let retained_to_release: Vec<ShardId> =
            target_shards.intersection(&all_retained).cloned().collect();
        if retained_to_release.is_empty() {
            let untracked_shards = if options.untrack_shards {
                let targets: Vec<ShardId> = target_shards.into_iter().collect();
                self.shard_control.record_released_shards(&targets)
            } else {
                Vec::new()
            };
            return Ok(ShardReleaseOutcome {
                untracked_shards,
                ..ShardReleaseOutcome::default()
            });
        }
        // 1. Load metadata for every target shard being released (strictly
        //    enumerating M(S) — stop_boundaries are never included in M(S)).
        let mut release_retention_backups: Vec<(ShardId, Arc<[u8]>)> = Vec::new();
        let mut release_descriptor_backups: Vec<(ShardId, Arc<[u8]>)> = Vec::new();
        let mut candidate_manifest_pages: BTreeMap<Cid, Arc<[u8]>> = BTreeMap::new();
        let mut candidate_objects: BTreeSet<Cid> = BTreeSet::new();

        for shard_id in &retained_to_release {
            let (ret_bytes, loaded) = match retention
                .load_retained_shard(shard_id, &shard_bounds)
                .await
            {
                Ok(loaded) => loaded,
                Err(LoadShardMetadataError::ShutDown) => return Err(ShardReleaseError::ShutDown),
                Err(LoadShardMetadataError::Missing { missing_cid }) => {
                    return Err(ShardReleaseError::CorruptShardMetadata {
                        shard_id: shard_id.clone(),
                        detail: format!("missing local shard metadata {missing_cid}"),
                    });
                }
                Err(LoadShardMetadataError::Corrupt(detail)) => {
                    return Err(ShardReleaseError::CorruptShardMetadata {
                        shard_id: shard_id.clone(),
                        detail,
                    });
                }
                Err(LoadShardMetadataError::LocalStore(err)) => {
                    return Err(ShardReleaseError::LocalStore(err));
                }
            };

            release_retention_backups.push((shard_id.clone(), ret_bytes));
            release_descriptor_backups.push((shard_id.clone(), loaded.descriptor_bytes));
            for (page_cid, page_bytes) in loaded.manifest_pages {
                candidate_manifest_pages.insert(page_cid, page_bytes);
            }
            for entry in loaded.verified_manifest.entries() {
                candidate_objects.insert(entry.object_cid().clone());
            }
        }

        // 2. Only the released inventories lose their protection. A tracked
        //    edition or a detached partial replica can still own their objects.
        let mut protected = retention
            .collect_shard_refs_for(
                all_retained.difference(&target_shards),
                &shard_bounds,
                None,
                true,
            )
            .await
            .map_err(|(shard_id, error)| match error {
                LoadShardMetadataError::ShutDown => ShardReleaseError::ShutDown,
                LoadShardMetadataError::Missing { missing_cid } => {
                    ShardReleaseError::UnavailableRetainedShardMetadata {
                        shard_id,
                        missing_cid,
                    }
                }
                LoadShardMetadataError::Corrupt(detail) => {
                    ShardReleaseError::CorruptShardMetadata { shard_id, detail }
                }
                LoadShardMetadataError::LocalStore(err) => ShardReleaseError::LocalStore(err),
            })?;
        let records = self.recovery_records_locked().await?;
        let recovery = self.recovery_inventories_locked(&records).await?;
        release_descriptor_backups.retain(|(id, _)| !recovery.contains_key(id));
        for inventory in recovery.into_values() {
            protected
                .manifest_page_cids
                .extend(inventory.manifest_pages.into_keys());
        }
        let protected_objects = retention
            .protected_objects_locked(protected.object_cids, &options.retained_roots)
            .await
            .map_err(map_retire_error_to_release)?;

        // 3. Partition candidate manifest pages and owned objects into
        //    delete vs preserve in canonical sorted order.
        let mut pages_to_delete: Vec<(Cid, Arc<[u8]>)> = Vec::new();
        let mut preserved_manifest_pages: Vec<Cid> = Vec::new();
        for (page_cid, page_bytes) in candidate_manifest_pages {
            if protected.manifest_page_cids.contains(&page_cid) {
                preserved_manifest_pages.push(page_cid);
            } else {
                pages_to_delete.push((page_cid, page_bytes));
            }
        }

        let mut objects_to_delete: Vec<ReleaseObjectDelete> = Vec::new();
        let mut preserved_objects: Vec<Cid> = Vec::new();
        for cid in candidate_objects {
            if protected_objects.contains(&cid) {
                preserved_objects.push(cid);
                continue;
            }
            let obj_res = select_biased(
                pin!(host_cancel.cancelled()),
                pin!(self.store.get_object(&cid)),
            )
            .await;
            match obj_res {
                Either::First(()) => return Err(ShardReleaseError::ShutDown),
                Either::Second(Ok(raw)) => {
                    let len = raw.len() as u64;
                    objects_to_delete.push((cid, Some(raw), len));
                }
                Either::Second(Err(LocalStoreError::UnavailableLocally)) => {}
                Either::Second(Err(LocalStoreError::CorruptLocalData(_))) => {
                    let len = match self.store.object_size(&cid).await {
                        Ok(sz) => sz,
                        Err(
                            LocalStoreError::UnavailableLocally
                            | LocalStoreError::CorruptLocalData(_),
                        ) => 0,
                        Err(err) => return Err(ShardReleaseError::LocalStore(err)),
                    };
                    objects_to_delete.push((cid, None, len));
                }
                Either::Second(Err(err)) => return Err(ShardReleaseError::LocalStore(err)),
            }
        }

        if self.is_shut_down() {
            return Err(ShardReleaseError::ShutDown);
        }

        // Atomically re-check live cache reservations and active admissions
        // right before entering the deletion phase, committing remaining
        // objects to `pending_deletions` under `_deletion_guard` so no
        // concurrent `reserve_cached_object(s)` call can obtain a guard for a
        // CID committed to deletion while deletes/flush/rollback execute.
        let (objects_to_delete, newly_preserved, _deletion_guard) = self
            .shard_state
            .begin_object_deletions(objects_to_delete, |(cid, _, _)| cid, None);
        if !newly_preserved.is_empty() {
            preserved_objects.extend(newly_preserved);
            preserved_objects.sort();
            preserved_objects.dedup();
        }

        // 4. Transactional metadata + object deletion + flush with full rollback.
        let mut deleted_metadata_backups: Vec<DeletedMetadataBackup> = Vec::new();
        let mut deleted_object_backups: Vec<(Cid, Arc<[u8]>)> = Vec::new();
        let mut reclaimed_metadata_bytes: u64 = 0;
        let mut reclaimed_object_bytes: u64 = 0;

        for (shard_id, old_val) in &release_retention_backups {
            let key = shard_id.as_canonical_bytes().to_vec();
            let entry_bytes = metadata_entry_bytes(&SHARD_RETENTION_NAMESPACE, &key, old_val)?;
            if let Err(err) = self
                .store
                .delete_metadata(&SHARD_RETENTION_NAMESPACE, &key)
                .await
            {
                return Err(self
                    .fail_shard_release_with_rollback(
                        err,
                        &deleted_metadata_backups,
                        &deleted_object_backups,
                    )
                    .await);
            }
            reclaimed_metadata_bytes = reclaimed_metadata_bytes.saturating_add(entry_bytes);
            deleted_metadata_backups.push((
                SHARD_RETENTION_NAMESPACE.clone(),
                key,
                Arc::clone(old_val),
            ));
        }

        let mut deleted_descriptor_shards = Vec::with_capacity(release_descriptor_backups.len());
        for (shard_id, old_val) in &release_descriptor_backups {
            let key = shard_id.as_canonical_bytes().to_vec();
            let entry_bytes = metadata_entry_bytes(&SHARD_DESCRIPTORS_NAMESPACE, &key, old_val)?;
            if let Err(err) = self
                .store
                .delete_metadata(&SHARD_DESCRIPTORS_NAMESPACE, &key)
                .await
            {
                return Err(self
                    .fail_shard_release_with_rollback(
                        err,
                        &deleted_metadata_backups,
                        &deleted_object_backups,
                    )
                    .await);
            }
            reclaimed_metadata_bytes = reclaimed_metadata_bytes.saturating_add(entry_bytes);
            deleted_descriptor_shards.push(shard_id.clone());
            deleted_metadata_backups.push((
                SHARD_DESCRIPTORS_NAMESPACE.clone(),
                key,
                Arc::clone(old_val),
            ));
        }

        let mut deleted_manifest_pages = Vec::with_capacity(pages_to_delete.len());
        for (page_cid, old_val) in &pages_to_delete {
            let key = page_cid.as_canonical_bytes().to_vec();
            let entry_bytes = metadata_entry_bytes(&SHARD_MANIFEST_PAGES_NAMESPACE, &key, old_val)?;
            if let Err(err) = self
                .store
                .delete_metadata(&SHARD_MANIFEST_PAGES_NAMESPACE, &key)
                .await
            {
                return Err(self
                    .fail_shard_release_with_rollback(
                        err,
                        &deleted_metadata_backups,
                        &deleted_object_backups,
                    )
                    .await);
            }
            reclaimed_metadata_bytes = reclaimed_metadata_bytes.saturating_add(entry_bytes);
            deleted_manifest_pages.push(page_cid.clone());
            deleted_metadata_backups.push((
                SHARD_MANIFEST_PAGES_NAMESPACE.clone(),
                key,
                Arc::clone(old_val),
            ));
        }

        let mut deleted_objects = Vec::with_capacity(objects_to_delete.len());
        for (cid, backup, len) in objects_to_delete {
            if let Err(err) = self.store.delete_object(&cid).await {
                return Err(self
                    .fail_shard_release_with_rollback(
                        err,
                        &deleted_metadata_backups,
                        &deleted_object_backups,
                    )
                    .await);
            }
            reclaimed_object_bytes = reclaimed_object_bytes.saturating_add(len);
            deleted_objects.push(cid.clone());
            if let Some(raw) = backup {
                deleted_object_backups.push((cid, raw));
            }
        }

        if let Err(err) = self.store.flush().await {
            return Err(self
                .fail_shard_release_with_rollback(
                    err,
                    &deleted_metadata_backups,
                    &deleted_object_backups,
                )
                .await);
        }

        self.control_state.clear_unflushed();
        self.shard_state.clear_unflushed();
        if !deleted_objects.is_empty() {
            self.remove_reachability_cids(&deleted_objects);
        }

        let untracked_shards = if options.untrack_shards {
            let targets: Vec<ShardId> = target_shards.into_iter().collect();
            self.shard_control.record_released_shards(&targets)
        } else {
            Vec::new()
        };

        Ok(ShardReleaseOutcome {
            released_shards: retained_to_release,
            untracked_shards,
            deleted_descriptor_shards,
            deleted_manifest_pages,
            preserved_manifest_pages,
            deleted_objects,
            preserved_objects,
            reclaimed_object_bytes,
            reclaimed_metadata_bytes,
            flushed: true,
        })
    }

    async fn fail_shard_release_with_rollback(
        &self,
        source: LocalStoreError,
        deleted_metadata_backups: &[DeletedMetadataBackup],
        deleted_object_backups: &[(Cid, Arc<[u8]>)],
    ) -> ShardReleaseError {
        let mut cleanup_errors = Vec::new();

        for (cid, raw_bytes) in deleted_object_backups.iter().rev() {
            if let Err(error) = self.store.put_object(cid, Arc::clone(raw_bytes)).await {
                cleanup_errors.push(ShardRollbackFailure {
                    target: cid.to_string(),
                    operation: ShardRollbackOperation::RestoreObject,
                    error,
                });
            }
        }

        for (namespace, key, value) in deleted_metadata_backups.iter().rev() {
            if let Err(error) = self
                .store
                .put_metadata(namespace, key, Arc::clone(value))
                .await
            {
                cleanup_errors.push(ShardRollbackFailure {
                    target: format!("{namespace} ({}B key)", key.len()),
                    operation: ShardRollbackOperation::RestoreMetadata {
                        namespace: namespace.clone(),
                    },
                    error,
                });
            }
        }

        if cleanup_errors.is_empty() {
            ShardReleaseError::LocalStore(source)
        } else {
            ShardReleaseError::IncompleteRollback {
                source,
                cleanup_errors,
            }
        }
    }
}

impl RetentionContext<'_> {
    async fn retained_shard_ids(
        &self,
        fail_closed: bool,
    ) -> Result<(BTreeSet<ShardId>, bool), RetireError> {
        let keys = match select_biased(
            pin!(self.cancel.cancelled()),
            pin!(self.store.list_metadata_keys(&SHARD_RETENTION_NAMESPACE)),
        )
        .await
        {
            Either::First(()) => return Err(RetireError::ShutDown),
            Either::Second(res) => res?,
        };
        let mut ids = BTreeSet::new();
        let mut complete = true;
        for key in keys {
            match decode_shard_id_key(&key) {
                Ok(id) => {
                    ids.insert(id);
                }
                Err(err) if fail_closed => return Err(RetireError::LocalStore(err)),
                Err(_) => complete = false,
            }
        }
        Ok((ids, complete))
    }

    async fn load_retained_shard(
        &self,
        shard_id: &ShardId,
        bounds: &ShardBounds,
    ) -> Result<(Arc<[u8]>, LoadedShardMetadata), LoadShardMetadataError> {
        let record = match select_biased(
            pin!(self.cancel.cancelled()),
            pin!(
                self.store
                    .get_metadata(&SHARD_RETENTION_NAMESPACE, shard_id.as_canonical_bytes())
            ),
        )
        .await
        {
            Either::First(()) => return Err(LoadShardMetadataError::ShutDown),
            Either::Second(Ok(Some(bytes))) => bytes,
            Either::Second(Ok(None)) => {
                return Err(LoadShardMetadataError::Corrupt(
                    "retention entry vanished under write lock".into(),
                ));
            }
            Either::Second(Err(LocalStoreError::CorruptLocalData(detail))) => {
                return Err(LoadShardMetadataError::Corrupt(detail));
            }
            Either::Second(Err(err)) => return Err(LoadShardMetadataError::LocalStore(err)),
        };
        RetainedShardRecord::decode(&record)
            .map_err(|err| LoadShardMetadataError::Corrupt(err.to_string()))?;
        let loaded =
            load_local_shard_metadata(self.store, shard_id, bounds, self.policy, self.cancel)
                .await?;
        Ok((record, loaded))
    }

    async fn collect_shard_refs_for<'a>(
        &self,
        surviving: impl Iterator<Item = &'a ShardId>,
        bounds: &ShardBounds,
        exclude_active: Option<&ShardId>,
        fail_closed: bool,
    ) -> Result<ProtectedShardRefs, (ShardId, LoadShardMetadataError)> {
        let mut object_cids = self.shard_state.protected_object_cids(exclude_active);
        let mut manifest_page_cids = self
            .shard_state
            .protected_manifest_page_cids(exclude_active);
        let mut complete = true;
        let mut stop_boundaries = BTreeSet::new();
        for shard_id in surviving {
            match self.load_retained_shard(shard_id, bounds).await {
                Ok((_, loaded)) => {
                    stop_boundaries.extend(loaded.descriptor.stop_boundaries().iter().cloned());
                    manifest_page_cids.extend(loaded.manifest_pages.into_keys());
                    object_cids.extend(
                        loaded
                            .verified_manifest
                            .entries()
                            .iter()
                            .map(|entry| entry.object_cid().clone()),
                    );
                }
                Err(
                    LoadShardMetadataError::Missing { .. } | LoadShardMetadataError::Corrupt(_),
                ) if !fail_closed => complete = false,
                Err(error) => return Err((shard_id.clone(), error)),
            }
        }
        Ok(ProtectedShardRefs {
            object_cids,
            manifest_page_cids,
            stop_boundaries,
            complete,
        })
    }

    pub(crate) async fn collect_retained_shard_protected_refs(
        &self,
        rolling_back: Option<&ShardId>,
        fail_closed: bool,
    ) -> Result<ProtectedShardRefs, RetireError> {
        let (mut surviving, complete) = self.retained_shard_ids(fail_closed).await?;
        if let Some(id) = rolling_back {
            surviving.remove(id);
        }
        let shard_bounds = ShardBounds {
            max_raw_object_bytes: self.bounds.max_raw_object_bytes,
            ..ShardBounds::DRAFT_DEFAULT
        };
        let mut refs = self
            .collect_shard_refs_for(surviving.iter(), &shard_bounds, rolling_back, fail_closed)
            .await
            .map_err(|(shard_id, error)| match error {
                LoadShardMetadataError::ShutDown => RetireError::ShutDown,
                LoadShardMetadataError::Missing { missing_cid } => {
                    RetireError::UnavailableRetainedObject { at: missing_cid }
                }
                LoadShardMetadataError::Corrupt(detail) => {
                    RetireError::LocalStore(LocalStoreError::CorruptLocalData(format!(
                        "corrupt retained shard {shard_id} metadata: {detail}"
                    )))
                }
                LoadShardMetadataError::LocalStore(err) => RetireError::LocalStore(err),
            })?;
        refs.complete &= complete;
        Ok(refs)
    }
}

fn map_retire_error_to_release(err: RetireError) -> ShardReleaseError {
    match err {
        RetireError::ShutDown => ShardReleaseError::ShutDown,
        RetireError::UnknownRetainedChildren { at, version } => {
            ShardReleaseError::UnknownRetainedChildren { at, version }
        }
        RetireError::UnavailableRetainedObject { at } => {
            ShardReleaseError::UnavailableRetainedObject { at }
        }
        RetireError::UnverifiableRetainedCid { at, source } => {
            ShardReleaseError::UnverifiableRetainedCid { at, source }
        }
        RetireError::Object { cid, source } => {
            ShardReleaseError::RetainedObjectInvalid { cid, source }
        }
        RetireError::LocalStore(e) => ShardReleaseError::LocalStore(e),
        RetireError::IncompleteRollback { source, .. } => ShardReleaseError::LocalStore(source),
        RetireError::RetiredRootsFull { .. } => {
            unreachable!("retention inspection does not reserve retired roots")
        }
    }
}
