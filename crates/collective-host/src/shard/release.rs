//! Shared-object-safe shard release, shared-reference GC protection across
//! retained shards / independent pins / active admissions / cache reservations,
//! and rollback helpers (ADRs 0002, 0003, 0008, 0010, and 0014).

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
use crate::retire::RetireError;
use crate::shard::config::{ShardReleaseOptions, ShardReleaseOutcome};
use crate::shard::error::{ShardReleaseError, ShardRollbackFailure, ShardRollbackOperation};
use crate::shard::metadata::{
    RetainedShardRecord, SHARD_DESCRIPTORS_NAMESPACE, SHARD_MANIFEST_PAGES_NAMESPACE,
    SHARD_RETENTION_NAMESPACE, decode_shard_id_key,
};
use crate::shard::state::{CacheReservationGuard, ShardRuntime};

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
    pub(crate) complete: bool,
}

impl Host {
    /// Reserve one cached bare [`Cid`] against deletion by shard release,
    /// edition retirement, or admission rollback cleanup until the returned
    /// [`CacheReservationGuard`] is dropped (ADR 0014).
    ///
    /// Returns `None` if `cid` is already committed to deletion by an
    /// in-progress release, retirement, or rollback transaction.
    #[must_use]
    pub fn reserve_cached_object(&self, cid: Cid) -> Option<CacheReservationGuard> {
        self.shard_state
            .reserve_cached_objects(std::iter::once(cid))
    }

    /// Reserve one or more cached bare [`Cid`]s against deletion by shard
    /// release, edition retirement, or admission rollback cleanup until the
    /// returned [`CacheReservationGuard`] is dropped (ADR 0014).
    ///
    /// Returns `None` (without registering any partial reservation) if any
    /// requested CID is already committed to deletion by an in-progress
    /// release, retirement, or rollback transaction.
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
    /// referenced by any surviving retained shard, independent pin, active
    /// admission, or active [`CacheReservationGuard`], then flushes
    /// `LocalStore` atomically with rollback on failure.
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

        let all_retention_keys = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.store.list_metadata_keys(&SHARD_RETENTION_NAMESPACE)),
        )
        .await
        {
            Either::First(()) => return Err(ShardReleaseError::ShutDown),
            Either::Second(res) => res?,
        };

        let mut all_retained: BTreeSet<ShardId> = BTreeSet::new();
        for key in all_retention_keys {
            all_retained.insert(decode_shard_id_key(&key)?);
        }

        let retained_to_release: Vec<ShardId> = target_shards
            .iter()
            .filter(|id| all_retained.contains(*id))
            .cloned()
            .collect();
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
        let releasing_set: BTreeSet<ShardId> = retained_to_release.iter().cloned().collect();

        // 1. Load metadata for every target shard being released (strictly
        //    enumerating M(S) — stop_boundaries are never included in M(S)).
        let mut release_retention_backups: Vec<(ShardId, Arc<[u8]>)> = Vec::new();
        let mut release_descriptor_backups: Vec<(ShardId, Arc<[u8]>)> = Vec::new();
        let mut candidate_manifest_pages: BTreeMap<Cid, Arc<[u8]>> = BTreeMap::new();
        let mut candidate_objects: BTreeSet<Cid> = BTreeSet::new();

        for shard_id in &retained_to_release {
            let ret_bytes = match select_biased(
                pin!(host_cancel.cancelled()),
                pin!(
                    self.store
                        .get_metadata(&SHARD_RETENTION_NAMESPACE, shard_id.as_canonical_bytes(),)
                ),
            )
            .await
            {
                Either::First(()) => return Err(ShardReleaseError::ShutDown),
                Either::Second(Ok(Some(bytes))) => bytes,
                Either::Second(Ok(None)) => {
                    return Err(ShardReleaseError::CorruptShardMetadata {
                        shard_id: shard_id.clone(),
                        detail: "retention entry vanished under write lock".into(),
                    });
                }
                Either::Second(Err(LocalStoreError::CorruptLocalData(detail))) => {
                    return Err(ShardReleaseError::CorruptShardMetadata {
                        shard_id: shard_id.clone(),
                        detail,
                    });
                }
                Either::Second(Err(err)) => return Err(ShardReleaseError::LocalStore(err)),
            };
            let _ = RetainedShardRecord::decode(&ret_bytes).map_err(|err| {
                ShardReleaseError::CorruptShardMetadata {
                    shard_id: shard_id.clone(),
                    detail: err.to_string(),
                }
            })?;
            release_retention_backups.push((shard_id.clone(), ret_bytes));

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

            release_descriptor_backups.push((shard_id.clone(), loaded.descriptor_bytes));
            for (page_cid, page_bytes) in loaded.manifest_pages {
                candidate_manifest_pages.insert(page_cid, page_bytes);
            }
            for entry in loaded.verified_manifest.entries() {
                candidate_objects.insert(entry.object_cid().clone());
            }
        }

        // 2. Collect ALL protected object and manifest-page CIDs from:
        //    (a) surviving retained shards (fail-closed),
        //    (b) active concurrent shard admissions & cache reservations, and
        //    (c) independent pins + explicit retained_roots (fail-closed,
        //        sharing the `retire` module's blind visible-link GC contract).
        let mut protected_objects = self.shard_state.protected_object_cids(None);
        let mut protected_manifest_pages = self.shard_state.protected_manifest_page_cids(None);

        for surviving_id in all_retained.difference(&releasing_set) {
            let loaded = match load_local_shard_metadata(
                self.store.as_ref(),
                surviving_id,
                &shard_bounds,
                self.config.policy,
                &host_cancel,
            )
            .await
            {
                Ok(loaded) => loaded,
                Err(LoadShardMetadataError::ShutDown) => return Err(ShardReleaseError::ShutDown),
                Err(LoadShardMetadataError::Missing { missing_cid }) => {
                    return Err(ShardReleaseError::UnavailableRetainedShardMetadata {
                        shard_id: surviving_id.clone(),
                        missing_cid,
                    });
                }
                Err(LoadShardMetadataError::Corrupt(detail)) => {
                    return Err(ShardReleaseError::CorruptShardMetadata {
                        shard_id: surviving_id.clone(),
                        detail,
                    });
                }
                Err(LoadShardMetadataError::LocalStore(err)) => {
                    return Err(ShardReleaseError::LocalStore(err));
                }
            };
            for page_cid in loaded.manifest_pages.keys() {
                protected_manifest_pages.insert(page_cid.clone());
            }
            for entry in loaded.verified_manifest.entries() {
                protected_objects.insert(entry.object_cid().clone());
            }
        }

        let current_pins = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.store.pinned_cids()),
        )
        .await
        {
            Either::First(()) => return Err(ShardReleaseError::ShutDown),
            Either::Second(res) => res?,
        };
        let mut pin_and_retained_roots = current_pins;
        for extra in &options.retained_roots {
            pin_and_retained_roots.insert(extra.clone());
        }
        let pending_tips = self
            .load_pending_local_commit_tips_locked(&host_cancel)
            .await
            .map_err(map_retire_error_to_release)?;
        for tip in pending_tips {
            pin_and_retained_roots.insert(tip.commit_cid);
            if let Some(env_cid) = tip.envelope_cid {
                pin_and_retained_roots.insert(env_cid);
            }
        }
        let history_pins = self
            .load_history_pins_locked(&host_cancel)
            .await
            .map_err(map_retire_error_to_release)?;
        for (_, hist_cid) in history_pins {
            pin_and_retained_roots.insert(hist_cid);
        }
        if !pin_and_retained_roots.is_empty() {
            let (pin_reachable, _) = self
                .collect_local_retained_cids(&pin_and_retained_roots, true, &host_cancel)
                .await
                .map_err(map_retire_error_to_release)?;
            protected_objects.extend(pin_reachable);
        }

        // 3. Partition candidate manifest pages and owned objects into
        //    delete vs preserve in canonical sorted order.
        let mut pages_to_delete: Vec<(Cid, Arc<[u8]>)> = Vec::new();
        let mut preserved_manifest_pages: Vec<Cid> = Vec::new();
        for (page_cid, page_bytes) in candidate_manifest_pages {
            if protected_manifest_pages.contains(&page_cid) {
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

    pub(crate) async fn collect_retained_shard_protected_refs(
        &self,
        exclude_retained: &BTreeSet<ShardId>,
        exclude_active: Option<&ShardId>,
        fail_closed_on_incomplete: bool,
        host_cancel: &CancellationToken,
    ) -> Result<ProtectedShardRefs, RetireError> {
        self.shard_runtime()
            .collect_retained_shard_protected_refs(
                exclude_retained,
                exclude_active,
                fail_closed_on_incomplete,
                host_cancel,
            )
            .await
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

impl ShardRuntime {
    /// Collect all object and manifest-page CIDs owned by retained shards
    /// (excluding `exclude_shards`), active concurrent shard admissions
    /// (excluding `exclude_active`), and active cache reservations.
    ///
    /// Shared by [`Host::retire_roots`] and admission rollback cleanup so
    /// edition retirement and rollback never delete objects still referenced by
    /// retained shards, active admissions, or cache reservations.
    pub(crate) async fn collect_retained_shard_protected_refs(
        &self,
        exclude_retained: &BTreeSet<ShardId>,
        exclude_active: Option<&ShardId>,
        fail_closed_on_incomplete: bool,
        host_cancel: &CancellationToken,
    ) -> Result<ProtectedShardRefs, RetireError> {
        let mut object_cids = self.shard_state.protected_object_cids(exclude_active);
        let mut manifest_page_cids = self
            .shard_state
            .protected_manifest_page_cids(exclude_active);
        let mut complete = true;

        let retention_keys = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.store.list_metadata_keys(&SHARD_RETENTION_NAMESPACE)),
        )
        .await
        {
            Either::First(()) => return Err(RetireError::ShutDown),
            Either::Second(Ok(keys)) => keys,
            Either::Second(Err(err)) => return Err(RetireError::LocalStore(err)),
        };

        if retention_keys.is_empty() {
            return Ok(ProtectedShardRefs {
                object_cids,
                manifest_page_cids,
                complete,
            });
        }

        let shard_bounds = ShardBounds {
            max_raw_object_bytes: self.bounds.max_raw_object_bytes,
            ..ShardBounds::DRAFT_DEFAULT
        };

        for key in retention_keys {
            let shard_id = match decode_shard_id_key(&key) {
                Ok(id) => id,
                Err(err) => {
                    if fail_closed_on_incomplete {
                        return Err(RetireError::LocalStore(err));
                    }
                    complete = false;
                    continue;
                }
            };
            if exclude_retained.contains(&shard_id) {
                continue;
            }
            match load_local_shard_metadata(
                self.store.as_ref(),
                &shard_id,
                &shard_bounds,
                self.policy,
                host_cancel,
            )
            .await
            {
                Ok(loaded) => {
                    for page_cid in loaded.manifest_pages.keys() {
                        manifest_page_cids.insert(page_cid.clone());
                    }
                    for entry in loaded.verified_manifest.entries() {
                        object_cids.insert(entry.object_cid().clone());
                    }
                }
                Err(LoadShardMetadataError::ShutDown) => return Err(RetireError::ShutDown),
                Err(LoadShardMetadataError::Missing { missing_cid }) => {
                    if fail_closed_on_incomplete {
                        return Err(RetireError::UnavailableRetainedObject { at: missing_cid });
                    }
                    complete = false;
                }
                Err(LoadShardMetadataError::Corrupt(detail)) => {
                    if fail_closed_on_incomplete {
                        return Err(RetireError::LocalStore(LocalStoreError::CorruptLocalData(
                            format!("corrupt retained shard {shard_id} metadata: {detail}"),
                        )));
                    }
                    complete = false;
                }
                Err(LoadShardMetadataError::LocalStore(err)) => {
                    return Err(RetireError::LocalStore(err));
                }
            }
        }

        Ok(ProtectedShardRefs {
            object_cids,
            manifest_page_cids,
            complete,
        })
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
            unreachable!("collect_local_retained_cids never produces RetiredRootsFull")
        }
    }
}
