//! Object encoding, DAG publication, and transactional writes with rollback.

use std::collections::BTreeSet;
use std::pin::pin;
use std::sync::Arc;

use collective_object::{
    Cid, CidVersion, CompressionCodec, DRAFT_AEAD_NONCE_LEN, EncodedObject, ObjectError, ObjectKey,
    ObjectRef, WriteEncryption, decode_envelope, encode_object, verify_and_decode_envelope,
};
use collective_runtime::{DeterministicRngExt, Either, SemaphorePermit, select_biased};
use collective_storage::{LocalStoreError, MetadataNamespace};

use crate::peer::validate_cid_verifiable;

use super::{
    CachePolicy, Host, ObjectEncryption, PublishError, PublishOptions, PublishedBatch,
    PublishedDag, PublishedObject, RollbackFailure, RollbackOperation,
};

pub(crate) enum MetadataMutation {
    Put {
        namespace: MetadataNamespace,
        key: Vec<u8>,
        value: Arc<[u8]>,
        audit_cid: Cid,
    },
    Delete {
        namespace: MetadataNamespace,
        key: Vec<u8>,
        audit_cid: Cid,
    },
}

struct AppliedMetadataMutation {
    namespace: MetadataNamespace,
    key: Vec<u8>,
    previous: Option<Arc<[u8]>>,
    audit_cid: Cid,
}

impl Host {
    /// Encode one schema-agnostic Merkle DAG object (canonically sorted,
    /// duplicate-free visible `links` + opaque `payload` bytes) using this
    /// host's configured [`collective_object::ObjectBounds`],
    /// [`collective_object::FormatPolicy`], and injected cryptographic
    /// randomness (for [`ObjectEncryption::Keyed`]).
    ///
    /// Does not write to [`collective_storage::LocalStore`]; pass resulting [`EncodedObject`]
    /// values to [`Self::write_objects`] or [`Self::publish_dag`].
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] if `links` are non-canonical or if `bounds`,
    /// `compression`, or `policy` checks fail.
    pub fn encode_object(
        &self,
        links: &[Cid],
        payload: &[u8],
        compression: CompressionCodec,
        encryption: ObjectEncryption,
    ) -> Result<(EncodedObject, ObjectRef), ObjectError> {
        self.encode_with_mode(encryption == ObjectEncryption::Keyed, |enc| {
            encode_object(
                links,
                payload,
                compression,
                enc,
                &self.config.bounds,
                self.config.policy,
            )
        })
    }

    /// Local-first object write: encode one generic Merkle DAG object
    /// (sorted visible `links` + opaque `payload` bytes), write it to
    /// [`collective_storage::LocalStore`], optionally pin its [`Cid`], and call
    /// [`collective_storage::LocalStore::flush`] before returning the trusted [`ObjectRef`]
    /// (ADRs 0001, 0002, 0003, 0009, and 0010).
    ///
    /// # Errors
    ///
    /// - [`PublishError::ShutDown`] if the host has been shut down.
    /// - [`PublishError::Object`] if encoding or bounds/policy checks fail
    ///   (leaves [`collective_storage::LocalStore`] untouched).
    /// - [`PublishError::LocalStore`] or [`PublishError::IncompleteRollback`]
    ///   on storage failure.
    pub async fn write_object(
        &self,
        links: &[Cid],
        payload: &[u8],
        compression: CompressionCodec,
        encryption: ObjectEncryption,
        pin: bool,
    ) -> Result<PublishedObject, PublishError> {
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }
        let (encoded, object_ref) = self.encode_object(links, payload, compression, encryption)?;
        let bytes_written = encoded.raw_bytes().len() as u64;
        let pins = if pin {
            vec![encoded.cid().clone()]
        } else {
            Vec::new()
        };
        self.write_pin_and_flush(&[encoded], &pins).await?;
        Ok(PublishedObject {
            object_ref,
            bytes_written,
        })
    }

    /// Local-first batch object write: validate a batch of pre-encoded
    /// [`EncodedObject`] values against this host's [`collective_object::ObjectBounds`] and
    /// [`collective_object::FormatPolicy`] (keeping payloads opaque), deduplicate preserving
    /// order, write into [`collective_storage::LocalStore`], pin `pins`, and call
    /// [`collective_storage::LocalStore::flush`] atomically with transactional rollback on failure.
    ///
    /// This batch and [`Self::publish_dag`] share a storage write gate with
    /// read-cache inserts and flushes. The host holds the permit through
    /// flush or rollback so another operation cannot commit a partial batch.
    /// Rollback removes only newly added pins and objects.
    ///
    /// # Errors
    ///
    /// - [`PublishError::ShutDown`] if the host has been shut down.
    /// - [`PublishError::Object`] if any object fails CID/envelope/bounds/policy
    ///   validation (leaves [`collective_storage::LocalStore`] untouched).
    /// - [`PublishError::LocalStore`] or [`PublishError::IncompleteRollback`]
    ///   on storage failure.
    pub async fn write_objects(
        &self,
        objects: impl IntoIterator<Item = EncodedObject>,
        pins: &[Cid],
    ) -> Result<PublishedBatch, PublishError> {
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }
        let ordered_objects = self.dedup_and_validate_objects(objects)?;
        let unique_pins = dedup_cids(pins.iter().cloned());
        let objects_written = ordered_objects.len();
        let bytes_written = sum_object_bytes(&ordered_objects);
        self.write_pin_and_flush(&ordered_objects, &unique_pins)
            .await?;
        Ok(PublishedBatch {
            objects_written,
            bytes_written,
        })
    }

    /// Local-first explicit DAG root publication: validate a batch of
    /// pre-encoded DAG objects against this host's [`collective_object::ObjectBounds`] and
    /// [`collective_object::FormatPolicy`] (keeping non-root payloads opaque), verify that
    /// `root_ref` refers to an object either in `objects` or already retained
    /// in [`collective_storage::LocalStore`] (such as a previously saved offline edit or commit
    /// from [`Self::edit_dag`] / [`Self::commit_edition`]) and passes
    /// ADR 0009/0010 decoding (steps 1-5) before building
    /// grants, optionally wrap a keyed `root_ref` in a recipient-anonymous
    /// [`collective_object::AccessEnvelope`] via [`crate::AccessGrantBuilder`],
    /// persist all distinct objects into [`collective_storage::LocalStore`],
    /// pin published roots if configured, and call
    /// [`collective_storage::LocalStore::flush`] before returning the trusted
    /// [`PublishedDag`] (ADRs 0001, 0002, 0003, 0005, 0009, 0010, and 0013).
    ///
    /// When [`crate::ReplicationConfig::auto_track_published_roots`] is enabled,
    /// reserves a tracked-root slot for **only** the intended outer target
    /// root (the outer [`collective_object::AccessEnvelope`] CID when wrapped, otherwise
    /// `root_ref.cid()`) before writing and commits it into `tracked_roots`
    /// (clearing any prior local retirement suppression for that root)
    /// strictly after `LocalStore::flush()` succeeds — never advertising
    /// unflushed state on capacity or storage failure.
    ///
    /// When `root_ref` is not included in `objects`, the [`collective_storage::LocalStore`] lookup
    /// is coordinated under the host's write serialization gate so a
    /// concurrent publish rollback cannot invalidate an existing root.
    ///
    /// # Errors
    ///
    /// - [`PublishError::ShutDown`] if the host has been shut down.
    /// - [`PublishError::TrackedRootsFull`] if `auto_track_published_roots` is
    ///   enabled and the tracked-root table cannot accommodate the outer
    ///   published root (leaves [`collective_storage::LocalStore`] and suppression state
    ///   untouched).
    /// - [`PublishError::Object`] if any object or access envelope violates
    ///   [`collective_object::ObjectBounds`] or [`collective_object::FormatPolicy`],
    ///   if `root_ref` fails ADR 0009/0010 decoding against the root object's bytes (such as a
    ///   public/keyed mismatch or wrong decryption key), or if
    ///   `options.access_envelope` is provided for a non-keyed `root_ref`
    ///   (leaves [`collective_storage::LocalStore`] completely untouched).
    /// - [`PublishError::LocalStore`] if `root_ref` is absent from both
    ///   `objects` and [`collective_storage::LocalStore`]
    ///   ([`LocalStoreError::UnavailableLocally`]), if a locally retained root fails integrity checks
    ///   ([`LocalStoreError::CorruptLocalData`]), or if writing, pinning, or
    ///   flushing fails and all newly inserted volatile objects and pins were
    ///   cleanly rolled back.
    /// - [`PublishError::IncompleteRollback`] if writing, pinning, or flushing
    ///   fails and one or more rollback cleanup steps also fail (preserving
    ///   pre-existing pins and reporting both the original error and cleanup
    ///   failures explicitly).
    pub async fn publish_dag(
        &self,
        objects: impl IntoIterator<Item = EncodedObject>,
        root_ref: ObjectRef,
        options: &PublishOptions,
    ) -> Result<PublishedDag, PublishError> {
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }
        validate_cid_verifiable(root_ref.cid(), self.config.policy)?;

        let mut ordered_objects = self.dedup_and_validate_objects(objects)?;
        let mut seen_cids: BTreeSet<Cid> =
            ordered_objects.iter().map(|o| o.cid().clone()).collect();

        // Validate `root_ref` against either the batch's root object or an
        // existing locally retained object (looked up under the write gate so
        // concurrent rollbacks cannot invalidate it) before building grants or
        // mutating LocalStore.
        let write_permit = if let Some(root_obj) = ordered_objects
            .iter()
            .find(|obj| obj.cid() == root_ref.cid())
        {
            self.decode_dag_object(&root_ref, root_obj.raw_bytes())?;
            None
        } else {
            let permit = self.acquire_storage_write_permit().await?;
            let host_cancel = self.tasks.cancellation_token();
            let existing_root_bytes = match select_biased(
                pin!(host_cancel.cancelled()),
                pin!(self.store.get_object(root_ref.cid())),
            )
            .await
            {
                Either::First(()) => return Err(PublishError::ShutDown),
                Either::Second(res) => res?,
            };
            self.decode_dag_object(&root_ref, &existing_root_bytes)
                .map_err(map_local_publish_decode_error)?;
            Some(permit)
        };

        let published_envelope = match &options.access_envelope {
            None => None,
            Some(spec) => {
                let (encoded_env, published_env) = self.encode_access_envelope(&root_ref, spec)?;
                push_unique_object(&mut ordered_objects, &mut seen_cids, encoded_env);
                Some(published_env)
            }
        };

        let pin_roots = options.pin_roots.unwrap_or(self.config.pin_published_roots);
        let mut roots_to_pin: Vec<Cid> = Vec::new();
        if pin_roots {
            roots_to_pin.push(root_ref.cid().clone());
            if let Some(env) = &published_envelope {
                roots_to_pin.push(env.cid.clone());
            }
        }
        let roots_to_pin = dedup_cids(roots_to_pin);

        let objects_written = ordered_objects.len();
        let bytes_written = sum_object_bytes(&ordered_objects);

        let _write_permit = match write_permit {
            Some(permit) => permit,
            None => self.acquire_storage_write_permit().await?,
        };

        let auto_track = self
            .config
            .replication
            .as_ref()
            .is_some_and(|r| r.auto_track_published_roots);
        let advertised_root = published_envelope
            .as_ref()
            .map_or(root_ref.cid(), |env| &env.cid)
            .clone();
        let track_reservation = if auto_track {
            Some(
                self.control_state
                    .reserve_tracked_root(&advertised_root)
                    .map_err(|limit| PublishError::TrackedRootsFull {
                        root_cid: advertised_root.clone(),
                        limit,
                    })?,
            )
        } else {
            None
        };

        self.write_pin_and_flush_locked(&ordered_objects, &roots_to_pin)
            .await?;

        if let Some(reservation) = track_reservation {
            reservation.commit(true);
        }

        Ok(PublishedDag {
            root_ref,
            access_envelope: published_envelope,
            objects_written,
            bytes_written,
        })
    }

    pub(crate) fn dedup_and_validate_objects(
        &self,
        objects: impl IntoIterator<Item = EncodedObject>,
    ) -> Result<Vec<EncodedObject>, ObjectError> {
        self.require_draft_writer()?;
        let mut ordered = Vec::new();
        let mut seen = BTreeSet::new();
        for obj in objects {
            if seen.contains(obj.cid()) {
                continue;
            }
            verify_and_decode_envelope(
                obj.cid(),
                obj.raw_bytes(),
                &self.config.bounds,
                self.config.policy,
            )?;
            seen.insert(obj.cid().clone());
            ordered.push(obj);
        }
        Ok(ordered)
    }

    // Selecting a verification policy does not authorize durable saves (ADR 0027).
    pub(crate) fn require_draft_writer(&self) -> Result<(), ObjectError> {
        if !self.config.policy.allows_draft() {
            return Err(ObjectError::UnsupportedCidVersion {
                version: CidVersion::DRAFT_V1,
            });
        }
        Ok(())
    }

    pub(crate) fn encode_with_mode<F>(
        &self,
        is_keyed: bool,
        encode: F,
    ) -> Result<(EncodedObject, ObjectRef), ObjectError>
    where
        F: FnOnce(WriteEncryption<'_>) -> Result<EncodedObject, ObjectError>,
    {
        self.require_draft_writer()?;
        if is_keyed {
            let (key, nonce) = self.generate_key_and_nonce();
            let enc = encode(WriteEncryption::DraftAeadV1 { key: &key, nonce })?;
            let r = ObjectRef::keyed(enc.cid().clone(), key);
            Ok((enc, r))
        } else {
            let enc = encode(WriteEncryption::None)?;
            let r = ObjectRef::public(enc.cid().clone());
            Ok((enc, r))
        }
    }

    fn generate_key_and_nonce(&self) -> (ObjectKey, [u8; DRAFT_AEAD_NONCE_LEN]) {
        let mut rng = self
            .publish_crypto_rng
            .lock()
            .expect("host publish_crypto_rng lock poisoned");
        let key_bytes = rng.fill_array::<{ ObjectKey::RECOMMENDED_LEN }>();
        let nonce = rng.fill_array::<DRAFT_AEAD_NONCE_LEN>();
        (ObjectKey::from_array(key_bytes), nonce)
    }

    pub(crate) async fn acquire_storage_write_permit(
        &self,
    ) -> Result<SemaphorePermit<'_>, PublishError> {
        let host_cancel = self.tasks.cancellation_token();
        let permit = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.storage_write_gate.acquire()),
        )
        .await
        {
            Either::First(()) | Either::Second(Err(_)) => return Err(PublishError::ShutDown),
            Either::Second(Ok(permit)) => permit,
        };
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }
        Ok(permit)
    }

    async fn write_pin_and_flush(
        &self,
        objects: &[EncodedObject],
        pins: &[Cid],
    ) -> Result<(), PublishError> {
        let _write_permit = self.acquire_storage_write_permit().await?;
        self.write_pin_and_flush_locked(objects, pins).await
    }

    pub(crate) async fn write_pin_and_flush_locked(
        &self,
        objects: &[EncodedObject],
        pins: &[Cid],
    ) -> Result<(), PublishError> {
        self.write_pin_metadata_cache_and_flush_locked(objects, pins, &[], &[])
            .await
    }

    pub(crate) async fn write_pin_metadata_and_flush_locked(
        &self,
        objects: &[EncodedObject],
        pins: &[Cid],
        metadata_ops: &[MetadataMutation],
    ) -> Result<(), PublishError> {
        self.write_pin_metadata_cache_and_flush_locked(objects, pins, metadata_ops, &[])
            .await
    }

    pub(crate) async fn write_pin_cache_and_flush_locked(
        &self,
        objects: &[EncodedObject],
        pins: &[Cid],
        staged_remote_cache: &[(Cid, Arc<[u8]>)],
    ) -> Result<(), PublishError> {
        self.write_pin_metadata_cache_and_flush_locked(objects, pins, &[], staged_remote_cache)
            .await
    }

    async fn write_pin_metadata_cache_and_flush_locked(
        &self,
        objects: &[EncodedObject],
        pins: &[Cid],
        metadata_ops: &[MetadataMutation],
        staged_remote_cache: &[(Cid, Arc<[u8]>)],
    ) -> Result<(), PublishError> {
        self.write_verified_and_flush_locked(
            objects.iter().map(|obj| (obj.cid(), obj.raw_bytes())),
            pins,
            metadata_ops,
            staged_remote_cache,
        )
        .await
    }

    /// The caller holds the write permit and has verified each CID against
    /// these exact bytes, including policy objects using an epoch-specific hash.
    pub(crate) async fn write_verified_and_flush_locked<'a>(
        &self,
        objects: impl ExactSizeIterator<Item = (&'a Cid, &'a [u8])> + Clone,
        pins: &[Cid],
        metadata_ops: &[MetadataMutation],
        staged_remote_cache: &[(Cid, Arc<[u8]>)],
    ) -> Result<(), PublishError> {
        let mut newly_inserted_objects: Vec<Cid> = Vec::new();
        let mut newly_added_pins: Vec<Cid> = Vec::new();
        let mut applied_metadata: Vec<AppliedMetadataMutation> = Vec::new();
        let mut written_cids: BTreeSet<Cid> = BTreeSet::new();

        for (cid, raw_bytes) in objects.clone() {
            let existed_before = match self.store.contains_object(cid).await {
                Ok(present) => present,
                Err(err) => {
                    return Err(self
                        .fail_publish_with_rollback(
                            err,
                            &newly_added_pins,
                            &newly_inserted_objects,
                            &applied_metadata,
                        )
                        .await);
                }
            };
            if !existed_before {
                self.control_state.mark_unflushed(cid.clone());
            }
            if let Err(err) = self.store.put_object(cid, Arc::from(raw_bytes)).await {
                if !existed_before {
                    self.control_state.unmark_unflushed(cid);
                }
                return Err(self
                    .fail_publish_with_rollback(
                        err,
                        &newly_added_pins,
                        &newly_inserted_objects,
                        &applied_metadata,
                    )
                    .await);
            }
            written_cids.insert(cid.clone());
            if !existed_before {
                newly_inserted_objects.push(cid.clone());
            }
        }

        for cid in pins {
            let already_pinned = match self.store.is_pinned(cid).await {
                Ok(pinned) => pinned,
                Err(err) => {
                    return Err(self
                        .fail_publish_with_rollback(
                            err,
                            &newly_added_pins,
                            &newly_inserted_objects,
                            &applied_metadata,
                        )
                        .await);
                }
            };
            if let Err(err) = self.store.pin_object(cid).await {
                return Err(self
                    .fail_publish_with_rollback(
                        err,
                        &newly_added_pins,
                        &newly_inserted_objects,
                        &applied_metadata,
                    )
                    .await);
            }
            if !already_pinned {
                newly_added_pins.push(cid.clone());
            }
        }

        for op in metadata_ops {
            match op {
                MetadataMutation::Put {
                    namespace,
                    key,
                    value,
                    audit_cid,
                } => {
                    let previous = match self.store.get_metadata(namespace, key).await {
                        Ok(prev) => prev,
                        Err(err) => {
                            return Err(self
                                .fail_publish_with_rollback(
                                    err,
                                    &newly_added_pins,
                                    &newly_inserted_objects,
                                    &applied_metadata,
                                )
                                .await);
                        }
                    };
                    if let Err(err) = self
                        .store
                        .put_metadata(namespace, key, Arc::clone(value))
                        .await
                    {
                        return Err(self
                            .fail_publish_with_rollback(
                                err,
                                &newly_added_pins,
                                &newly_inserted_objects,
                                &applied_metadata,
                            )
                            .await);
                    }
                    applied_metadata.push(AppliedMetadataMutation {
                        namespace: namespace.clone(),
                        key: key.clone(),
                        previous,
                        audit_cid: audit_cid.clone(),
                    });
                }
                MetadataMutation::Delete {
                    namespace,
                    key,
                    audit_cid,
                } => {
                    let previous = match self.store.get_metadata(namespace, key).await {
                        Ok(prev) => prev,
                        Err(err) => {
                            return Err(self
                                .fail_publish_with_rollback(
                                    err,
                                    &newly_added_pins,
                                    &newly_inserted_objects,
                                    &applied_metadata,
                                )
                                .await);
                        }
                    };
                    if previous.is_none() {
                        continue;
                    }
                    if let Err(err) = self.store.delete_metadata(namespace, key).await {
                        return Err(self
                            .fail_publish_with_rollback(
                                err,
                                &newly_added_pins,
                                &newly_inserted_objects,
                                &applied_metadata,
                            )
                            .await);
                    }
                    applied_metadata.push(AppliedMetadataMutation {
                        namespace: namespace.clone(),
                        key: key.clone(),
                        previous,
                        audit_cid: audit_cid.clone(),
                    });
                }
            }
        }

        if self.config.cache_policy != CachePolicy::Disabled {
            for (cid, raw_bytes) in staged_remote_cache {
                if written_cids.contains(cid) {
                    continue;
                }
                let existed_before = match self.store.contains_object(cid).await {
                    Ok(present) => present,
                    Err(err) => {
                        return Err(self
                            .fail_publish_with_rollback(
                                err,
                                &newly_added_pins,
                                &newly_inserted_objects,
                                &applied_metadata,
                            )
                            .await);
                    }
                };
                if existed_before {
                    continue;
                }
                self.control_state.mark_unflushed(cid.clone());
                match self.store.put_object(cid, Arc::clone(raw_bytes)).await {
                    Ok(()) => {
                        written_cids.insert(cid.clone());
                        newly_inserted_objects.push(cid.clone());
                    }
                    Err(LocalStoreError::CapacityExceeded { .. }) => {
                        self.control_state.unmark_unflushed(cid);
                        // Opportunistic cache must never fail a valid edit or
                        // evict pinned objects under budget pressure.
                    }
                    Err(err) => {
                        self.control_state.unmark_unflushed(cid);
                        return Err(self
                            .fail_publish_with_rollback(
                                err,
                                &newly_added_pins,
                                &newly_inserted_objects,
                                &applied_metadata,
                            )
                            .await);
                    }
                }
            }
        }

        if let Err(err) = self.store.flush().await {
            return Err(self
                .fail_publish_with_rollback(
                    err,
                    &newly_added_pins,
                    &newly_inserted_objects,
                    &applied_metadata,
                )
                .await);
        }
        self.control_state.clear_unflushed();

        // Update verified reachability index strictly after durable flush.
        let mut link_entries: Vec<(Cid, Arc<[Cid]>)> =
            Vec::with_capacity(objects.len() + staged_remote_cache.len());
        for (cid, raw_bytes) in objects {
            if let Ok(env) = decode_envelope(raw_bytes, &self.config.bounds, self.config.policy) {
                link_entries.push((cid.clone(), Arc::from(env.links())));
            }
        }
        if self.config.cache_policy != CachePolicy::Disabled {
            for (cid, raw_bytes) in staged_remote_cache {
                if let Ok(env) = decode_envelope(raw_bytes, &self.config.bounds, self.config.policy)
                {
                    link_entries.push((cid.clone(), Arc::from(env.links())));
                }
            }
        }
        self.record_verified_links_batch(link_entries);

        Ok(())
    }

    async fn fail_publish_with_rollback(
        &self,
        source: LocalStoreError,
        newly_added_pins: &[Cid],
        newly_inserted_objects: &[Cid],
        applied_metadata: &[AppliedMetadataMutation],
    ) -> PublishError {
        let mut cleanup_errors = Vec::new();
        // 1. Delete newly inserted metadata entries first to release budget.
        for applied in applied_metadata.iter().rev() {
            if applied.previous.is_none()
                && let Err(error) = self
                    .store
                    .delete_metadata(&applied.namespace, &applied.key)
                    .await
            {
                cleanup_errors.push(RollbackFailure {
                    cid: applied.audit_cid.clone(),
                    operation: RollbackOperation::DeleteMetadata,
                    error,
                });
            }
        }
        // 2. Remove newly added pins (unlocking newly inserted objects).
        for cid in newly_added_pins.iter().rev() {
            if let Err(error) = self.store.unpin_object(cid).await {
                cleanup_errors.push(RollbackFailure {
                    cid: cid.clone(),
                    operation: RollbackOperation::Unpin,
                    error,
                });
            }
        }
        // 3. Delete newly inserted volatile objects to release budget.
        for cid in newly_inserted_objects.iter().rev() {
            match self.store.delete_object(cid).await {
                Ok(()) => {
                    self.control_state.unmark_unflushed(cid);
                }
                Err(error) => {
                    cleanup_errors.push(RollbackFailure {
                        cid: cid.clone(),
                        operation: RollbackOperation::DeleteObject,
                        error,
                    });
                }
            }
        }
        // 4. Restore overwritten or deleted pre-existing metadata entries now
        //    that newly inserted objects/pins/metadata have been reclaimed.
        for applied in applied_metadata.iter().rev() {
            if let Some(prev) = &applied.previous
                && let Err(error) = self
                    .store
                    .put_metadata(&applied.namespace, &applied.key, Arc::clone(prev))
                    .await
            {
                cleanup_errors.push(RollbackFailure {
                    cid: applied.audit_cid.clone(),
                    operation: RollbackOperation::RestoreMetadata,
                    error,
                });
            }
        }
        if cleanup_errors.is_empty() {
            PublishError::LocalStore(source)
        } else {
            PublishError::IncompleteRollback {
                source,
                cleanup_errors,
            }
        }
    }
}

pub(crate) fn map_local_publish_decode_error(source: ObjectError) -> PublishError {
    match source {
        ObjectError::CidMismatch { expected, actual } => {
            PublishError::LocalStore(LocalStoreError::CorruptLocalData(format!(
                "local object CID mismatch: expected {expected}, actual {actual}"
            )))
        }
        other => PublishError::Object(other),
    }
}

pub(crate) fn push_unique_object(
    out: &mut Vec<EncodedObject>,
    seen: &mut BTreeSet<Cid>,
    encoded: EncodedObject,
) {
    if seen.insert(encoded.cid().clone()) {
        out.push(encoded);
    }
}

pub(crate) fn dedup_cids(cids: impl IntoIterator<Item = Cid>) -> Vec<Cid> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for cid in cids {
        if seen.insert(cid.clone()) {
            out.push(cid);
        }
    }
    out
}

pub(crate) fn sum_object_bytes(objects: &[EncodedObject]) -> u64 {
    objects.iter().fold(0u64, |acc, obj| {
        acc.saturating_add(obj.raw_bytes().len() as u64)
    })
}
