//! Recipient grants and access envelope publication and resolution (ADR 0010).

use std::fmt;
use std::sync::Arc;

use collective_object::{
    AccessEnvelope, AccessSlot, Cid, CompressionCodec, DRAFT_AEAD_NONCE_LEN, EncodedObject,
    ObjectError, ObjectKey, ObjectRef, canonicalize_links, decode_object_ref,
    decrypt_draft_aead_v1, encode_access_envelope_object, encode_object_ref, encrypt_draft_aead_v1,
};
use collective_runtime::{CancellationToken, ChaCha20Rng, CryptoRng, DeterministicRngExt};

use super::{
    Host, PublishError, PublishedAccessEnvelope, RawSource, ReadCancel, ReadError, ReadState,
    ResolvedAccessEnvelope, map_local_decode_error,
};

const DRAFT_ACCESS_SLOT_AD_DOMAIN: &[u8] = b"collective-draft-access-slot-v1\x00";

/// Runtime-neutral grant builder invoked by [`Host::publish_dag`] or
/// [`Host::encode_access_envelope`] **after** generating a keyed root
/// [`ObjectRef`], so wrapped [`AccessSlot`] entries commit to the actual
/// `(target_cid, target_key)` capability (ADR 0010).
pub trait AccessGrantBuilder: fmt::Debug + Send + Sync {
    /// Build recipient-anonymous wrapped [`AccessSlot`] entries for `root_ref`
    /// using injected cryptographic randomness.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] if `root_ref` is not keyed or slot wrapping
    /// fails.
    fn build_slots(
        &self,
        root_ref: &ObjectRef,
        rng: &mut dyn CryptoRng,
    ) -> Result<Vec<AccessSlot>, ObjectError>;
}

/// Runtime-neutral grant resolver that attempts to unwrap an
/// [`AccessEnvelope`] into an authorized reader's [`ObjectRef::Keyed`]
/// capability (ADR 0010).
pub trait AccessGrantResolver: fmt::Debug + Send + Sync {
    /// Attempt to unwrap `envelope` for this recipient.
    ///
    /// Returns `Ok(Some(root_ref))` when a slot unwraps cleanly to a keyed
    /// capability matching `envelope.target_cid()`, `Ok(None)` when no slot is
    /// addressed to this recipient, or `Err(ObjectError)` when an unwrapped
    /// grant is malformed or targets a different CID.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] on a malformed or mismatched unwrapped grant.
    fn resolve_envelope(&self, envelope: &AccessEnvelope)
    -> Result<Option<ObjectRef>, ObjectError>;
}

fn draft_access_slot_ad(target_cid: &Cid) -> Vec<u8> {
    let cid_bytes = target_cid.as_canonical_bytes();
    let mut ad = Vec::with_capacity(DRAFT_ACCESS_SLOT_AD_DOMAIN.len() + cid_bytes.len());
    ad.extend_from_slice(DRAFT_ACCESS_SLOT_AD_DOMAIN);
    ad.extend_from_slice(cid_bytes);
    ad
}

/// Stage 1 deterministic in-memory [`AccessGrantBuilder`] stand-in that wraps
/// the published keyed root [`ObjectRef`] to each recipient's [`ObjectKey`]
/// using `DRAFT_AEAD_V1` with a fresh random nonce and `target_cid` bound as
/// associated data (ADR 0010).
///
/// **Non-durable stand-in:** Step 3 replaces this with audited key-private
/// public-key wrapping; slot bytes already carry no cleartext recipient
/// identity and bind `target_cid` to prevent slot transplantation.
#[derive(Clone, Debug, Default)]
pub struct DraftAccessGrantBuilder {
    recipient_keys: Vec<ObjectKey>,
}

impl DraftAccessGrantBuilder {
    /// Construct a [`DraftAccessGrantBuilder`] for `recipient_keys`.
    #[must_use]
    pub fn new(recipient_keys: impl IntoIterator<Item = ObjectKey>) -> Self {
        Self {
            recipient_keys: recipient_keys.into_iter().collect(),
        }
    }

    /// Append an authorized recipient wrapping key.
    #[must_use]
    pub fn with_recipient(mut self, recipient_key: ObjectKey) -> Self {
        self.recipient_keys.push(recipient_key);
        self
    }

    /// Return the number of configured recipients.
    #[must_use]
    pub fn recipient_count(&self) -> usize {
        self.recipient_keys.len()
    }
}

impl AccessGrantBuilder for DraftAccessGrantBuilder {
    fn build_slots(
        &self,
        root_ref: &ObjectRef,
        rng: &mut dyn CryptoRng,
    ) -> Result<Vec<AccessSlot>, ObjectError> {
        if !root_ref.is_keyed() {
            return Err(ObjectError::MalformedEncoding {
                detail: "access envelope grants require a keyed ObjectRef",
            });
        }
        let plaintext = encode_object_ref(root_ref);
        let ad = draft_access_slot_ad(root_ref.cid());
        let mut slots = Vec::with_capacity(self.recipient_keys.len());
        for recipient_key in &self.recipient_keys {
            let nonce = rng.fill_array::<DRAFT_AEAD_NONCE_LEN>();
            let wrapped = encrypt_draft_aead_v1(recipient_key, nonce, &ad, &plaintext)?;
            slots.push(AccessSlot::new(wrapped)?);
        }
        Ok(AccessEnvelope::canonicalize_slots(slots))
    }
}

/// Stage 1 deterministic in-memory [`AccessGrantResolver`] matching
/// [`DraftAccessGrantBuilder`] (ADR 0010).
#[derive(Clone, Debug)]
pub struct DraftAccessGrantResolver {
    recipient_key: ObjectKey,
}

impl DraftAccessGrantResolver {
    /// Construct a [`DraftAccessGrantResolver`] holding one recipient's draft
    /// wrapping key.
    #[must_use]
    pub const fn new(recipient_key: ObjectKey) -> Self {
        Self { recipient_key }
    }
}

impl AccessGrantResolver for DraftAccessGrantResolver {
    fn resolve_envelope(
        &self,
        envelope: &AccessEnvelope,
    ) -> Result<Option<ObjectRef>, ObjectError> {
        let ad = draft_access_slot_ad(envelope.target_cid());
        for slot in envelope.slots() {
            match decrypt_draft_aead_v1(&self.recipient_key, &ad, slot.as_bytes()) {
                Ok(plaintext) => {
                    let recovered = decode_object_ref(&plaintext)?;
                    if !recovered.is_keyed() {
                        return Err(ObjectError::MalformedEncoding {
                            detail: "access envelope slot decoded to non-keyed ObjectRef",
                        });
                    }
                    if recovered.cid() != envelope.target_cid() {
                        return Err(ObjectError::MalformedEncoding {
                            detail: "access envelope slot target CID does not match envelope target_cid",
                        });
                    }
                    return Ok(Some(recovered));
                }
                Err(ObjectError::DecryptionFailed) => {}
                Err(err) => return Err(err),
            }
        }
        Ok(None)
    }
}

/// Specification for publishing an optional recipient-anonymous
/// [`AccessEnvelope`] wrapping a keyed root [`ObjectRef`] (ADR 0010).
#[derive(Clone, Debug)]
pub struct PublishAccessEnvelope {
    /// Runtime-neutral grant builder invoked to produce recipient-anonymous
    /// [`AccessSlot`] entries for the keyed root [`ObjectRef`].
    pub grant_builder: Arc<dyn AccessGrantBuilder>,
    /// Optional subgroup/role envelope CIDs (sorted and deduplicated
    /// canonically before encoding).
    pub subgroup_links: Vec<Cid>,
    /// Optional encrypted reader/editor roster bytes.
    pub roster: Option<Vec<u8>>,
}

impl PublishAccessEnvelope {
    /// Construct a [`PublishAccessEnvelope`] using a runtime-neutral
    /// [`AccessGrantBuilder`].
    #[must_use]
    pub fn new(grant_builder: Arc<dyn AccessGrantBuilder>) -> Self {
        Self {
            grant_builder,
            subgroup_links: Vec::new(),
            roster: None,
        }
    }

    /// Convenience constructor for Stage 1 draft recipient-anonymous slot
    /// wrapping using [`DraftAccessGrantBuilder`].
    #[must_use]
    pub fn for_draft_recipients(recipient_keys: impl IntoIterator<Item = ObjectKey>) -> Self {
        Self::new(Arc::new(DraftAccessGrantBuilder::new(recipient_keys)))
    }

    /// Attach optional subgroup/role envelope CIDs.
    #[must_use]
    pub fn with_subgroup_links(mut self, links: impl IntoIterator<Item = Cid>) -> Self {
        self.subgroup_links.extend(links);
        self
    }

    /// Attach an optional encrypted reader/editor roster.
    #[must_use]
    pub fn with_roster(mut self, roster: impl Into<Vec<u8>>) -> Self {
        self.roster = Some(roster.into());
        self
    }
}

impl Host {
    /// Build and encode a recipient-anonymous [`AccessEnvelope`] object
    /// wrapping a keyed `root_ref` using `spec.grant_builder` and this host's
    /// injected cryptographic randomness, [`collective_object::ObjectBounds`], and
    /// [`collective_object::FormatPolicy`] (ADR 0010).
    ///
    /// Does not write to [`collective_storage::LocalStore`].
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] if `root_ref` is not keyed, `grant_builder`
    /// fails, or envelope bounds/policy checks fail.
    pub fn encode_access_envelope(
        &self,
        root_ref: &ObjectRef,
        spec: &PublishAccessEnvelope,
    ) -> Result<(EncodedObject, PublishedAccessEnvelope), ObjectError> {
        if !root_ref.is_keyed() {
            return Err(ObjectError::MalformedEncoding {
                detail: "access envelope grants require a keyed ObjectRef",
            });
        }
        let raw_slots = {
            let seed = self.generate_slot_rng_seed();
            let mut slot_rng = ChaCha20Rng::from_seed(seed);
            spec.grant_builder.build_slots(root_ref, &mut slot_rng)?
        };
        let slots = AccessEnvelope::canonicalize_slots(raw_slots);
        let subgroup_links = canonicalize_links(spec.subgroup_links.iter().cloned());
        let envelope = AccessEnvelope::new_with_format(
            self.config.access_envelope_format,
            root_ref.cid().clone(),
            slots,
            subgroup_links,
            spec.roster.clone(),
        )?;
        let encoded = encode_access_envelope_object(
            &envelope,
            CompressionCodec::NONE,
            &self.config.bounds,
            self.config.policy,
        )?;
        let cid = encoded.cid().clone();
        Ok((encoded, PublishedAccessEnvelope { cid, envelope }))
    }

    /// Local control API: encode, store, optionally pin, and flush a
    /// standalone [`AccessEnvelope`] object (ADR 0010, ADR 0013).
    ///
    /// When [`crate::ReplicationConfig::auto_track_published_roots`] is enabled,
    /// reserves a tracked-root slot for the envelope CID before writing and
    /// commits it into `tracked_roots` (clearing any prior local retirement
    /// suppression) strictly after `LocalStore::flush()` succeeds — never
    /// advertising unflushed state on capacity or storage failure.
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] on shutdown, encoding, tracked-root capacity
    /// exhaustion (when `auto_track_published_roots` is enabled), or storage
    /// failure.
    pub async fn publish_access_envelope(
        &self,
        envelope: &AccessEnvelope,
        pin: bool,
    ) -> Result<PublishedAccessEnvelope, PublishError> {
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }
        self.config
            .access_envelope_format
            .check_supported(envelope.format())?;
        let encoded = encode_access_envelope_object(
            envelope,
            CompressionCodec::NONE,
            &self.config.bounds,
            self.config.policy,
        )?;
        let cid = encoded.cid().clone();
        let pins = if pin { vec![cid.clone()] } else { Vec::new() };

        let _write_permit = self.acquire_storage_write_permit().await?;
        let auto_track = self
            .config
            .replication
            .as_ref()
            .is_some_and(|r| r.auto_track_published_roots);
        let track_reservation = if auto_track {
            Some(
                self.control_state
                    .reserve_tracked_root(&cid)
                    .map_err(|limit| PublishError::TrackedRootsFull {
                        root_cid: cid.clone(),
                        limit,
                    })?,
            )
        } else {
            None
        };

        self.write_pin_and_flush_locked(&[encoded], &pins).await?;
        if let Some(reservation) = track_reservation {
            reservation.commit(true);
        }
        Ok(PublishedAccessEnvelope {
            cid,
            envelope: envelope.clone(),
        })
    }

    /// Fetch (local-first) and verify an [`AccessEnvelope`] object, then
    /// unwrap the authorized reader's [`ObjectRef::Keyed`] capability using
    /// `resolver` (ADR 0010).
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] on unavailability, fetch failure, envelope
    /// validation failure, [`ObjectError::MissingPermission`] when no slot
    /// unwraps for `resolver`, local storage error, or cancellation.
    pub async fn resolve_access_envelope(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
    ) -> Result<ResolvedAccessEnvelope, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.resolve_access_envelope_inner(envelope_cid, resolver, &cancel)
            .await
    }

    /// Fetch (local-first) and unwrap an [`AccessEnvelope`] bound to both
    /// [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as
    /// [`Self::resolve_access_envelope`].
    pub async fn resolve_access_envelope_with_cancel(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        caller_cancel: CancellationToken,
    ) -> Result<ResolvedAccessEnvelope, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.resolve_access_envelope_inner(envelope_cid, resolver, &cancel)
            .await
    }

    async fn resolve_access_envelope_inner(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        cancel: &ReadCancel,
    ) -> Result<ResolvedAccessEnvelope, ReadError> {
        let mut state = ReadState::default();
        let (root_ref, envelope) = self
            .fetch_and_unwrap_envelope(envelope_cid, resolver, cancel, &mut state)
            .await?;
        self.flush_cached_reads(envelope_cid, cancel, &state)
            .await?;
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        Ok(ResolvedAccessEnvelope {
            envelope_cid: envelope_cid.clone(),
            root_ref,
            envelope,
            telemetry: state.telemetry,
        })
    }

    pub(crate) fn decode_access_envelope_bytes(
        &self,
        cid: &Cid,
        raw: &[u8],
    ) -> Result<AccessEnvelope, ObjectError> {
        self.config
            .access_envelope_format
            .decode_access_envelope_object(cid, raw, 1, &self.config.bounds, self.config.policy)
            .map(|(_, envelope)| envelope)
    }

    pub(crate) async fn fetch_and_unwrap_envelope(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<(ObjectRef, AccessEnvelope), ReadError> {
        let raw = self.resolve_raw_object(envelope_cid, cancel, state).await?;
        let envelope = match raw {
            RawSource::Local(raw_bytes) => self
                .decode_access_envelope_bytes(envelope_cid, &raw_bytes)
                .map_err(|source| map_local_decode_error(envelope_cid, source, state.telemetry))?,
            RawSource::Remote(raw_bytes) => {
                let env = self
                    .decode_access_envelope_bytes(envelope_cid, &raw_bytes)
                    .map_err(|source| ReadError::Object {
                        cid: envelope_cid.clone(),
                        source,
                        telemetry: state.telemetry,
                    })?;
                let raw_arc: Arc<[u8]> = Arc::from(raw_bytes.as_ref());
                self.cache_remote_arc(envelope_cid, raw_arc, cancel, state)
                    .await?;
                env
            }
        };

        let resolved =
            resolver
                .resolve_envelope(&envelope)
                .map_err(|source| ReadError::Object {
                    cid: envelope_cid.clone(),
                    source,
                    telemetry: state.telemetry,
                })?;

        match resolved {
            Some(root_ref) => {
                if !root_ref.is_keyed() {
                    return Err(ReadError::Object {
                        cid: envelope_cid.clone(),
                        source: ObjectError::MalformedEncoding {
                            detail: "access envelope resolver returned non-keyed ObjectRef",
                        },
                        telemetry: state.telemetry,
                    });
                }
                if root_ref.cid() != envelope.target_cid() {
                    return Err(ReadError::Object {
                        cid: envelope_cid.clone(),
                        source: ObjectError::MalformedEncoding {
                            detail: "access envelope resolver returned ObjectRef for wrong target CID",
                        },
                        telemetry: state.telemetry,
                    });
                }
                Ok((root_ref, envelope))
            }
            None => Err(ReadError::Object {
                cid: envelope_cid.clone(),
                source: ObjectError::MissingPermission,
                telemetry: state.telemetry,
            }),
        }
    }

    fn generate_slot_rng_seed(&self) -> [u8; 32] {
        let mut rng = self
            .publish_crypto_rng
            .lock()
            .expect("host publish_crypto_rng lock poisoned");
        rng.fill_array::<32>()
    }
}
