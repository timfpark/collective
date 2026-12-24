//! Stage 1 runtime-neutral [`Host`] orchestration: local-first library
//! collection publishing, local-first verified `R1 -> B1 -> P1` page reading,
//! deterministic peer failover, opportunistic budget-aware caching, and
//! structured [`TaskGroup`] lifecycle management (ADRs 0001, 0002, 0003, 0005,
//! 0006, 0007, 0008, 0009, and 0010).
//!
//! Per ADR 0005, [`Host`] receives all five runtime-neutral capabilities
//! (`Clock`, `RngSource`, `TaskGroup`, `PeerTransport`, `LocalStore`) via
//! explicit dependency injection and never inspects whether it is running
//! inside the deterministic simulator or a production binary.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};

use collective_object::{
    AccessEnvelope, AccessSlot, Cid, CompressionCodec, DRAFT_AEAD_NONCE_LEN, EncodedObject,
    FormatPolicy, ObjectBounds, ObjectError, ObjectKey, ObjectRef, WriteEncryption,
    canonicalize_links, decode_access_envelope_object, decode_object_ref, decrypt_draft_aead_v1,
    encode_access_envelope_object, encode_object_ref, encrypt_draft_aead_v1,
};
use collective_runtime::{
    CancellationToken, ChaCha20Rng, Clock, CryptoRng, CryptoRngStream, DeterministicRng,
    DeterministicRngExt, DurationNs, Either, RngSource, RngStream, Semaphore, SpawnError,
    TaskGroup, TaskGroupHandle, TaskHandle, WaitIdleFuture, select_biased, timeout,
};
use collective_storage::{LocalStore, LocalStoreError};
use collective_transport::{
    CallOptions, DEFAULT_CALL_TIMEOUT, PeerHandler, PeerId, PeerTransport, TransportError,
};

use crate::entity::{
    Book, Collection, Page, decode_book_object, decode_collection_object, decode_page_object,
    encode_book_object, encode_collection_object, encode_page_object,
};
use crate::peer::{HostPeerHandler, PeerClient, PeerClientError, validate_cid_verifiable};

/// Default maximum same-peer retries on transient [`TransportError::TimedOut`]
/// or [`TransportError::Overloaded`] responses before failing over.
pub const DEFAULT_MAX_RETRIES_PER_PEER: u32 = 2;

/// Default base delay for deterministic exponential retry backoff (`50ms`).
pub const DEFAULT_RETRY_BACKOFF_BASE: DurationNs = DurationNs::from_millis(50);

/// Default maximum delay cap for deterministic retry backoff (`2s`).
pub const DEFAULT_RETRY_BACKOFF_MAX: DurationNs = DurationNs::from_secs(2);

const RNG_TAG_PEER_ORDER: &str = "collective-host:peer-order";
const RNG_TAG_RETRY_BACKOFF: &str = "collective-host:retry-backoff";
const RNG_TAG_PUBLISH_CRYPTO: &str = "collective-host:publish";
const DRAFT_ACCESS_SLOT_AD_DOMAIN: &[u8] = b"collective-draft-access-slot-v1\x00";

/// Policy governing opportunistic caching of verified remotely fetched objects
/// into [`LocalStore`] during page reads (ADRs 0001, 0005, and 0008).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CachePolicy {
    /// Do not cache remotely fetched objects into [`LocalStore`].
    Disabled,
    /// Opportunistically store verified remotely fetched objects in
    /// [`LocalStore`] (volatile live view) without evicting pinned data,
    /// ignoring [`LocalStoreError::CapacityExceeded`] gracefully (default).
    #[default]
    Opportunistic,
    /// Opportunistically store verified remotely fetched objects in
    /// [`LocalStore`] and call [`LocalStore::flush`] once the full page read
    /// succeeds, ignoring [`LocalStoreError::CapacityExceeded`] gracefully
    /// without evicting pinned data.
    OpportunisticDurable,
}

/// Strategy controlling the order in which known peers are queried for missing
/// objects during remote page reads (ADR 0005, ADR 0008).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PeerOrder {
    /// Sort eligible peers canonically and apply a deterministic Fisher-Yates
    /// shuffle using the host's injected [`RngSource`] substream (default).
    #[default]
    SeededShuffle,
    /// Query eligible peers in their deduplicated configured order without
    /// shuffling.
    Configured,
}

/// Configuration for constructing a Stage 1 [`Host`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostConfig {
    /// This host's logical peer identifier (automatically excluded from
    /// outbound peer lists so the host never dials itself).
    pub local_peer_id: PeerId,
    /// Initial configured remote peers known to this host in Stage 1.
    pub known_peers: Vec<PeerId>,
    /// Per-request deadline enforced on outbound `GetObject` calls.
    pub request_timeout: DurationNs,
    /// Maximum same-peer retries on transient [`TransportError::TimedOut`] or
    /// [`TransportError::Overloaded`] errors before failing over.
    pub max_retries_per_peer: u32,
    /// Base delay for deterministic exponential backoff (with bounded equal
    /// jitter). Set to [`DurationNs::ZERO`] to retry without sleeping.
    pub retry_backoff_base: DurationNs,
    /// Maximum cap on retry backoff sleep duration.
    pub retry_backoff_max: DurationNs,
    /// Policy governing opportunistic caching of verified remote objects.
    pub cache_policy: CachePolicy,
    /// Ordering strategy for trying known peers on missing objects.
    pub peer_order: PeerOrder,
    /// Whether locally published roots (`R1` and optional `AccessEnvelope`
    /// `E1`) are pinned in [`LocalStore`] by default.
    pub pin_published_roots: bool,
    /// Normative [`ObjectBounds`] enforced across peer fetches and entity
    /// encode/decode.
    pub bounds: ObjectBounds,
    /// Active [`FormatPolicy`] (`AllowDraft` in Stage 1; `DurableOnly` for
    /// frozen durable formats).
    pub policy: FormatPolicy,
}

impl HostConfig {
    /// Construct a Stage 1 [`HostConfig`] for `local_peer_id` with sensible
    /// deterministic defaults.
    #[must_use]
    pub fn new(local_peer_id: PeerId) -> Self {
        Self {
            local_peer_id,
            known_peers: Vec::new(),
            request_timeout: DEFAULT_CALL_TIMEOUT,
            max_retries_per_peer: DEFAULT_MAX_RETRIES_PER_PEER,
            retry_backoff_base: DEFAULT_RETRY_BACKOFF_BASE,
            retry_backoff_max: DEFAULT_RETRY_BACKOFF_MAX,
            cache_policy: CachePolicy::Opportunistic,
            peer_order: PeerOrder::SeededShuffle,
            pin_published_roots: true,
            bounds: ObjectBounds::DRAFT_DEFAULT,
            policy: FormatPolicy::AllowDraft,
        }
    }

    /// Set the initial configured remote peer list.
    #[must_use]
    pub fn with_known_peers(mut self, peers: impl IntoIterator<Item = PeerId>) -> Self {
        self.known_peers = normalize_known_peers(&self.local_peer_id, peers);
        self
    }

    /// Set the per-request timeout enforced on outbound `GetObject` calls.
    #[must_use]
    pub const fn with_request_timeout(mut self, timeout: DurationNs) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Set the maximum number of same-peer retries on `TimedOut`/`Overloaded`.
    #[must_use]
    pub const fn with_max_retries_per_peer(mut self, max_retries: u32) -> Self {
        self.max_retries_per_peer = max_retries;
        self
    }

    /// Configure the deterministic retry backoff base and ceiling.
    #[must_use]
    pub fn with_retry_backoff(mut self, base: DurationNs, max: DurationNs) -> Self {
        self.retry_backoff_base = base;
        self.retry_backoff_max = max.max(base);
        self
    }

    /// Configure the opportunistic read-caching policy.
    #[must_use]
    pub const fn with_cache_policy(mut self, cache_policy: CachePolicy) -> Self {
        self.cache_policy = cache_policy;
        self
    }

    /// Configure the peer ordering strategy used for remote fetches.
    #[must_use]
    pub const fn with_peer_order(mut self, peer_order: PeerOrder) -> Self {
        self.peer_order = peer_order;
        self
    }

    /// Configure whether locally published roots are pinned by default.
    #[must_use]
    pub const fn with_pin_published_roots(mut self, pin: bool) -> Self {
        self.pin_published_roots = pin;
        self
    }

    /// Override the normative [`ObjectBounds`] enforced by this host.
    #[must_use]
    pub const fn with_bounds(mut self, bounds: ObjectBounds) -> Self {
        self.bounds = bounds;
        self
    }

    /// Override the active [`FormatPolicy`] enforced by this host.
    #[must_use]
    pub const fn with_policy(mut self, policy: FormatPolicy) -> Self {
        self.policy = policy;
        self
    }
}

/// The five runtime-neutral capabilities injected into every [`Host`]
/// (ADR 0005, ADR 0006, ADR 0007).
pub struct HostCapabilities {
    /// Monotonic clock and timers.
    pub clock: Arc<dyn Clock>,
    /// Scoped deterministic / cryptographic randomness factory.
    pub rng: Arc<dyn RngSource>,
    /// Structured per-host task group governing background tasks and shutdown.
    pub tasks: TaskGroup,
    /// Runtime-neutral outbound peer transport.
    pub transport: Arc<dyn PeerTransport>,
    /// Runtime-neutral local object and metadata store.
    pub store: Arc<dyn LocalStore>,
}

impl fmt::Debug for HostCapabilities {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostCapabilities")
            .field("tasks_closed", &self.tasks.is_closed())
            .field("active_tasks", &self.tasks.active_tasks())
            .finish_non_exhaustive()
    }
}

impl HostCapabilities {
    /// Bundle the five injected runtime-neutral host capabilities.
    #[must_use]
    pub fn new(
        clock: Arc<dyn Clock>,
        rng: Arc<dyn RngSource>,
        tasks: TaskGroup,
        transport: Arc<dyn PeerTransport>,
        store: Arc<dyn LocalStore>,
    ) -> Self {
        Self {
            clock,
            rng,
            tasks,
            transport,
            store,
        }
    }
}

/// Draft book input for local Stage 1 collection publishing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BookDraft {
    /// UTF-8 book title.
    pub title: String,
    /// Ordered map of page number -> raw page content bytes.
    pub pages: BTreeMap<u64, Vec<u8>>,
    /// Optional non-required bare-[`Cid`] mentions excluded from visible
    /// object `links` (ADR 0003, ADR 0010).
    pub mentions: Vec<Cid>,
}

impl BookDraft {
    /// Construct an empty [`BookDraft`] with `title`.
    #[must_use]
    pub fn new(title: impl Into<String>) -> Self {
        Self {
            title: title.into(),
            pages: BTreeMap::new(),
            mentions: Vec::new(),
        }
    }

    /// Add or replace a raw-byte page at `page_number`.
    #[must_use]
    pub fn with_page(mut self, page_number: u64, content: impl Into<Vec<u8>>) -> Self {
        self.pages.insert(page_number, content.into());
        self
    }

    /// Add or replace a UTF-8 text page at `page_number`.
    #[must_use]
    pub fn with_page_text(mut self, page_number: u64, text: impl Into<String>) -> Self {
        self.pages.insert(page_number, text.into().into_bytes());
        self
    }

    /// Attach a non-required bare-[`Cid`] mention (excluded from visible links).
    #[must_use]
    pub fn with_mention(mut self, mention: Cid) -> Self {
        self.mentions.push(mention);
        self
    }

    /// Attach multiple non-required bare-[`Cid`] mentions (excluded from
    /// visible links).
    #[must_use]
    pub fn with_mentions(mut self, mentions: impl IntoIterator<Item = Cid>) -> Self {
        self.mentions.extend(mentions);
        self
    }
}

/// Draft library collection input (books and their pages) for local Stage 1
/// publishing (`R1 -> [B1, A]`, `B1 -> [P1, Q]`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CollectionDraft {
    /// Ordered catalog mapping UTF-8 catalog title -> [`BookDraft`].
    pub books: BTreeMap<String, BookDraft>,
}

impl CollectionDraft {
    /// Construct an empty [`CollectionDraft`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            books: BTreeMap::new(),
        }
    }

    /// Insert or replace a [`BookDraft`] indexed by `book.title`.
    #[must_use]
    pub fn with_book(mut self, book: BookDraft) -> Self {
        self.books.insert(book.title.clone(), book);
        self
    }

    /// Insert or replace a [`BookDraft`] under an explicit `catalog_title`.
    #[must_use]
    pub fn with_titled_book(mut self, catalog_title: impl Into<String>, book: BookDraft) -> Self {
        self.books.insert(catalog_title.into(), book);
        self
    }
}

/// Runtime-neutral grant builder invoked by [`Host::publish_collection`]
/// **after** generating the fresh keyed collection root (`root_ref`), so
/// wrapped [`AccessSlot`] entries commit to the actual published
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
/// [`AccessEnvelope`] (`E1`) alongside a keyed collection root (`R1`)
/// (ADR 0010).
#[derive(Clone, Debug)]
pub struct PublishAccessEnvelope {
    /// Runtime-neutral grant builder invoked after generating the fresh keyed
    /// root [`ObjectRef`] (`R1`) to produce recipient-anonymous [`AccessSlot`]
    /// entries.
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

/// Encryption and access-envelope mode for local Stage 1 collection publishing
/// (ADR 0009, ADR 0010).
#[derive(Clone, Debug, Default)]
pub enum PublishMode {
    /// Public-domain plaintext collection (`encryption = none`,
    /// `ObjectRef::Public`, no access envelope).
    #[default]
    Public,
    /// Private capability-encrypted collection using `DRAFT_AEAD_V1` with
    /// fresh random per-object keys and nonces drawn from the host's injected
    /// [`RngSource::crypto_stream`] (`ObjectRef::Keyed` throughout), plus an
    /// optional [`AccessEnvelope`] object wrapping `R1`.
    Keyed {
        /// Optional [`AccessEnvelope`] specification wrapping `R1`.
        access_envelope: Option<PublishAccessEnvelope>,
    },
}

/// Options controlling [`Host::publish_collection`].
#[derive(Clone, Debug)]
pub struct PublishOptions {
    /// Public or keyed encryption mode.
    pub mode: PublishMode,
    /// Optional lossless compression stage for leaf [`Page`] objects
    /// (defaults to [`CompressionCodec::NONE`]). Metadata objects (`Book`,
    /// `Collection`, `AccessEnvelope`) always use [`CompressionCodec::NONE`]
    /// per ADR 0010.
    pub page_compression: CompressionCodec,
    /// Optional override for pinning published roots (`R1` and optional `E1`).
    /// When `None`, inherits [`HostConfig::pin_published_roots`].
    pub pin_roots: Option<bool>,
}

impl Default for PublishOptions {
    fn default() -> Self {
        Self::public()
    }
}

impl PublishOptions {
    /// Publish a public plaintext collection using default host pinning policy.
    #[must_use]
    pub const fn public() -> Self {
        Self {
            mode: PublishMode::Public,
            page_compression: CompressionCodec::NONE,
            pin_roots: None,
        }
    }

    /// Publish a capability-encrypted collection without an access envelope.
    #[must_use]
    pub const fn keyed() -> Self {
        Self {
            mode: PublishMode::Keyed {
                access_envelope: None,
            },
            page_compression: CompressionCodec::NONE,
            pin_roots: None,
        }
    }

    /// Publish a capability-encrypted collection accompanied by an
    /// [`AccessEnvelope`] wrapping `R1`.
    #[must_use]
    pub const fn keyed_with_envelope(envelope: PublishAccessEnvelope) -> Self {
        Self {
            mode: PublishMode::Keyed {
                access_envelope: Some(envelope),
            },
            page_compression: CompressionCodec::NONE,
            pin_roots: None,
        }
    }

    /// Override the compression codec applied to leaf [`Page`] objects.
    #[must_use]
    pub const fn with_page_compression(mut self, compression: CompressionCodec) -> Self {
        self.page_compression = compression;
        self
    }

    /// Explicitly enable or disable pinning of published roots for this call.
    #[must_use]
    pub const fn with_pin_roots(mut self, pin: bool) -> Self {
        self.pin_roots = Some(pin);
        self
    }
}

/// Stored content-addressed [`AccessEnvelope`] object (`E1`) produced during
/// publishing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedAccessEnvelope {
    /// Content identifier of the stored `AccessEnvelope` object (`E1`).
    pub cid: Cid,
    /// Validated [`AccessEnvelope`] entity targeting `R1`.
    pub envelope: AccessEnvelope,
}

/// Durable result returned by [`Host::publish_collection`] after
/// [`LocalStore::flush`] succeeds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedCollection {
    /// Trusted root reference (`R1`): [`ObjectRef::Public`] for public
    /// collections or [`ObjectRef::Keyed`] for encrypted collections.
    pub root_ref: ObjectRef,
    /// Optional published [`AccessEnvelope`] (`E1`) wrapping `R1`.
    pub access_envelope: Option<PublishedAccessEnvelope>,
    /// Catalog title -> published book [`ObjectRef`].
    pub book_refs: BTreeMap<String, ObjectRef>,
    /// Catalog title -> (page number -> published page [`ObjectRef`]).
    pub page_refs: BTreeMap<String, BTreeMap<u64, ObjectRef>>,
    /// Number of distinct content-addressed objects written to [`LocalStore`]
    /// (pages, books, root, and optional access envelope).
    pub objects_written: usize,
    /// Total raw stored object bytes across all distinct published objects.
    pub bytes_written: u64,
}

/// Cleanup operation attempted while rolling back a failed publish
/// transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RollbackOperation {
    /// Removing a newly added pin via [`LocalStore::unpin_object`].
    Unpin,
    /// Deleting a newly inserted volatile object via
    /// [`LocalStore::delete_object`].
    DeleteObject,
}

impl fmt::Display for RollbackOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unpin => f.write_str("unpin"),
            Self::DeleteObject => f.write_str("delete object"),
        }
    }
}

/// A single cleanup failure recorded during rollback of a failed publish
/// transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RollbackFailure {
    /// Bare [`Cid`] whose cleanup step failed.
    pub cid: Cid,
    /// Cleanup operation that failed.
    pub operation: RollbackOperation,
    /// Underlying [`LocalStoreError`] returned by the cleanup step.
    pub error: LocalStoreError,
}

impl fmt::Display for RollbackFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}: {}", self.operation, self.cid, self.error)
    }
}

/// Typed error returned by local [`Host`] publish operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PublishError {
    /// The host has been shut down and no longer accepts local publish writes.
    ShutDown,
    /// Encoding or validating an entity, stored object, or access envelope
    /// failed (for example, [`ObjectBounds`] or [`FormatPolicy`] violation).
    Object(ObjectError),
    /// Writing, pinning, or flushing to [`LocalStore`] failed (for example,
    /// [`LocalStoreError::CapacityExceeded`] or [`LocalStoreError::Io`]), and
    /// all newly inserted volatile objects and pins were cleanly rolled back.
    LocalStore(LocalStoreError),
    /// Writing, pinning, or flushing to [`LocalStore`] failed, and one or more
    /// rollback cleanup steps also failed (for example, an initially absent
    /// pre-pinned object could not be deleted without violating pin
    /// protection, or cleanup hit an I/O error).
    ///
    /// Pre-existing pins are preserved, and both the original publish error
    /// (`source`) and every failed cleanup step (`cleanup_errors`) are
    /// reported explicitly.
    IncompleteRollback {
        /// Original [`LocalStoreError`] that caused publication to fail.
        source: LocalStoreError,
        /// Failed cleanup steps encountered during rollback.
        cleanup_errors: Vec<RollbackFailure>,
    },
}

impl PublishError {
    /// Return `true` if rollback left partial writes or pins behind.
    #[must_use]
    pub const fn is_incomplete_rollback(&self) -> bool {
        matches!(self, Self::IncompleteRollback { .. })
    }
}

impl From<ObjectError> for PublishError {
    fn from(err: ObjectError) -> Self {
        Self::Object(err)
    }
}

impl From<LocalStoreError> for PublishError {
    fn from(err: LocalStoreError) -> Self {
        Self::LocalStore(err)
    }
}

impl fmt::Display for PublishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShutDown => f.write_str("cannot publish collection: host is shut down"),
            Self::Object(err) => write!(f, "failed to encode collection object: {err}"),
            Self::LocalStore(err) => write!(f, "local store error while publishing: {err}"),
            Self::IncompleteRollback {
                source,
                cleanup_errors,
            } => write!(
                f,
                "local store error while publishing ({source}); rollback incomplete with {} cleanup failure(s)",
                cleanup_errors.len()
            ),
        }
    }
}

impl std::error::Error for PublishError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ShutDown => None,
            Self::Object(err) => Some(err),
            Self::LocalStore(err) | Self::IncompleteRollback { source: err, .. } => Some(err),
        }
    }
}

/// DAG traversal stage during a Stage 1 `E1 -> R1 -> B1 -> P1` read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadStage {
    /// Recipient-anonymous access envelope (`E1`).
    AccessEnvelope,
    /// Collection root object (`R1`).
    CollectionRoot,
    /// Book object (`B1`).
    Book,
    /// Leaf page object (`P1`).
    Page,
}

impl fmt::Display for ReadStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AccessEnvelope => f.write_str("access envelope"),
            Self::CollectionRoot => f.write_str("collection root"),
            Self::Book => f.write_str("book"),
            Self::Page => f.write_str("page"),
        }
    }
}

/// Telemetry recorded over a single local-first page read (`R1 -> B1 -> P1`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReadTelemetry {
    /// Path objects satisfied directly from [`LocalStore`] with zero peer I/O.
    pub local_hits: u64,
    /// Path objects fetched and CID-verified from remote peers.
    pub remote_fetches: u64,
    /// Corrupt peer responses rejected by raw-byte CID verification
    /// ([`PeerClientError::IntegrityMismatch`]).
    pub corrupt_rejections: u64,
    /// Total verified raw object bytes fetched from remote peers.
    pub bytes_fetched: u64,
}

/// Verified outcome of a complete `R1 -> B1 -> P1` page read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageReadOutcome {
    /// Verified leaf [`Page`] entity.
    pub page: Page,
    /// Verified `Collection` root [`Cid`] (`R1`).
    pub root_cid: Cid,
    /// Verified `Book` [`Cid`] (`B1`).
    pub book_cid: Cid,
    /// Verified `Page` [`Cid`] (`P1`).
    pub page_cid: Cid,
    /// Read telemetry (`local_hits`, `remote_fetches`, `corrupt_rejections`,
    /// `bytes_fetched`).
    pub telemetry: ReadTelemetry,
}

impl PageReadOutcome {
    /// Borrow the verified raw page content bytes.
    #[must_use]
    pub fn bytes(&self) -> &[u8] {
        self.page.content()
    }

    /// Borrow the verified page content as UTF-8 text.
    ///
    /// # Errors
    ///
    /// Returns [`std::str::Utf8Error`] if the page bytes are not valid UTF-8.
    pub fn as_utf8(&self) -> Result<&str, std::str::Utf8Error> {
        self.page.as_utf8()
    }

    /// Consume this outcome and return the verified raw page bytes.
    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.page.into_bytes()
    }
}

/// Typed error returned by [`Host::read_page`] and [`Host::read_public_page`].
///
/// Any partial-path failure (for example, verifying `R1` and `B1` but failing
/// to fetch or verify `P1`) returns an error — never partial success credit
/// (ADR 0008) — while still preserving [`ReadTelemetry`] for accounting.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadPageError {
    /// Required object is not held in [`LocalStore`] and no remote peers are
    /// configured or reachable (never proof that the object is missing from
    /// the collection; ADR 0001).
    UnavailableLocally {
        /// Path stage where the object was needed.
        stage: ReadStage,
        /// Bare [`Cid`] of the locally unavailable object.
        cid: Cid,
        /// Telemetry accumulated prior to failure.
        telemetry: ReadTelemetry,
    },
    /// Required object is not held locally and all configured peers failed to
    /// supply a valid verified copy.
    FetchFailed {
        /// Path stage where remote retrieval failed.
        stage: ReadStage,
        /// Bare [`Cid`] that could not be fetched.
        cid: Cid,
        /// Last peer error observed before exhausting candidates.
        last_error: PeerClientError,
        /// Telemetry accumulated across attempts (including any
        /// `corrupt_rejections` and prior path fetches).
        telemetry: ReadTelemetry,
    },
    /// Verified `Collection` root (`R1`) does not contain `title`.
    BookNotInCollection {
        /// Requested book title.
        title: String,
        /// Verified collection root [`Cid`].
        root_cid: Cid,
        /// Telemetry accumulated while resolving `R1`.
        telemetry: ReadTelemetry,
    },
    /// Verified `Book` (`B1`) does not contain `page_number`.
    PageNotInBook {
        /// Requested book title.
        book_title: String,
        /// Requested page number.
        page_number: u64,
        /// Verified book [`Cid`].
        book_cid: Cid,
        /// Telemetry accumulated while resolving `R1 -> B1`.
        telemetry: ReadTelemetry,
    },
    /// A CID-verified object failed ADR 0009/0010 decoding, key-agreement,
    /// decryption, decompression, entity parsing, or visible-link
    /// cross-checking (or used an unverifiable CID).
    Object {
        /// Path stage where object validation or decoding failed.
        stage: ReadStage,
        /// Bare [`Cid`] of the failing object.
        cid: Cid,
        /// Underlying [`ObjectError`].
        source: ObjectError,
        /// Telemetry accumulated prior to failure.
        telemetry: ReadTelemetry,
    },
    /// [`LocalStore`] returned an I/O or local-corruption failure.
    LocalStore {
        /// Path stage where local storage failed.
        stage: ReadStage,
        /// Bare [`Cid`] involved in the local storage operation.
        cid: Cid,
        /// Underlying [`LocalStoreError`].
        source: LocalStoreError,
        /// Telemetry accumulated prior to failure.
        telemetry: ReadTelemetry,
    },
    /// The read was cancelled by the caller or by [`Host::shutdown`].
    Cancelled {
        /// Telemetry accumulated before cancellation.
        telemetry: ReadTelemetry,
    },
}

impl ReadPageError {
    /// Return the [`ReadTelemetry`] accumulated before this error occurred.
    #[must_use]
    pub const fn telemetry(&self) -> &ReadTelemetry {
        match self {
            Self::UnavailableLocally { telemetry, .. }
            | Self::FetchFailed { telemetry, .. }
            | Self::BookNotInCollection { telemetry, .. }
            | Self::PageNotInBook { telemetry, .. }
            | Self::Object { telemetry, .. }
            | Self::LocalStore { telemetry, .. }
            | Self::Cancelled { telemetry } => telemetry,
        }
    }

    /// Return `true` if this failure is [`Self::UnavailableLocally`].
    #[must_use]
    pub const fn is_unavailable_locally(&self) -> bool {
        matches!(self, Self::UnavailableLocally { .. })
    }

    /// Return `true` if this failure is [`Self::Cancelled`].
    #[must_use]
    pub const fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled { .. })
    }
}

impl fmt::Display for ReadPageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnavailableLocally { stage, cid, .. } => write!(
                f,
                "{stage} object {cid} is unavailable locally and no peers are reachable"
            ),
            Self::FetchFailed {
                stage,
                cid,
                last_error,
                ..
            } => write!(
                f,
                "failed to fetch {stage} object {cid} from known peers: {last_error}"
            ),
            Self::BookNotInCollection {
                title, root_cid, ..
            } => write!(
                f,
                "book {title:?} not found in verified collection {root_cid}"
            ),
            Self::PageNotInBook {
                book_title,
                page_number,
                book_cid,
                ..
            } => write!(
                f,
                "page {page_number} not found in verified book {book_title:?} ({book_cid})"
            ),
            Self::Object {
                stage, cid, source, ..
            } => write!(f, "invalid {stage} object {cid}: {source}"),
            Self::LocalStore {
                stage, cid, source, ..
            } => write!(f, "local storage error at {stage} object {cid}: {source}"),
            Self::Cancelled { .. } => f.write_str("page read cancelled"),
        }
    }
}

impl std::error::Error for ReadPageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::FetchFailed { last_error, .. } => Some(last_error),
            Self::Object { source, .. } => Some(source),
            Self::LocalStore { source, .. } => Some(source),
            Self::UnavailableLocally { .. }
            | Self::BookNotInCollection { .. }
            | Self::PageNotInBook { .. }
            | Self::Cancelled { .. } => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LifecycleState {
    Idle,
    Running,
    ShutDown,
}

#[derive(Default)]
struct ReadState {
    tainted_peers: BTreeSet<PeerId>,
    last_taint_error: Option<PeerClientError>,
    telemetry: ReadTelemetry,
    cached_any: bool,
}

#[derive(Clone)]
struct ReadCancel {
    host: CancellationToken,
    caller: Option<CancellationToken>,
}

impl ReadCancel {
    fn host_only(host: CancellationToken) -> Self {
        Self { host, caller: None }
    }

    fn combined(host: CancellationToken, caller: CancellationToken) -> Self {
        Self {
            host,
            caller: Some(caller),
        }
    }

    fn is_cancelled(&self) -> bool {
        self.host.is_cancelled()
            || self
                .caller
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }

    async fn cancelled(&self) {
        match &self.caller {
            Some(caller) => {
                let _ = select_biased(pin!(self.host.cancelled()), pin!(caller.cancelled())).await;
            }
            None => self.host.cancelled().await,
        }
    }

    fn call_token(&self) -> CancellationToken {
        match &self.caller {
            Some(caller) => caller.child_token(),
            None => self.host.child_token(),
        }
    }
}

/// Core runtime-neutral Stage 1 Collective host (ADRs 0001, 0002, 0005, 0006,
/// 0007, 0008, 0009, and 0010).
///
/// Orchestrates local-first library collection publishing, local-first
/// verified `R1 -> B1 -> P1` page reads with deterministic peer failover and
/// opportunistic budget-aware caching, read-only inbound [`PeerHandler`]
/// dispatch via [`Host::peer_handler`], and structured background task
/// lifecycle via [`TaskGroup`].
pub struct Host {
    config: HostConfig,
    clock: Arc<dyn Clock>,
    rng: Arc<dyn RngSource>,
    peer_order_rng: Mutex<RngStream>,
    retry_backoff_rng: Mutex<RngStream>,
    publish_crypto_rng: Mutex<CryptoRngStream>,
    tasks: TaskGroup,
    store: Arc<dyn LocalStore>,
    storage_write_gate: Semaphore,
    peer_client: PeerClient<Arc<dyn PeerTransport>>,
    peer_handler: Arc<HostPeerHandler<Arc<dyn LocalStore>>>,
    known_peers: Mutex<Vec<PeerId>>,
    lifecycle: Mutex<LifecycleState>,
}

impl fmt::Debug for Host {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Host")
            .field("local_peer_id", &self.config.local_peer_id)
            .field("known_peers", &self.known_peers().len())
            .field("cache_policy", &self.config.cache_policy)
            .field("peer_order", &self.config.peer_order)
            .field("active_tasks", &self.tasks.active_tasks())
            .field("shut_down", &self.is_shut_down())
            .finish_non_exhaustive()
    }
}

impl Host {
    /// Construct a [`Host`] from `config` and the five injected runtime-neutral
    /// [`HostCapabilities`].
    #[must_use]
    pub fn new(mut config: HostConfig, capabilities: HostCapabilities) -> Self {
        let normalized_peers =
            normalize_known_peers(&config.local_peer_id, config.known_peers.iter().cloned());
        config.known_peers = normalized_peers.clone();

        let peer_order_rng = capabilities.rng.substream(RNG_TAG_PEER_ORDER);
        let retry_backoff_rng = capabilities.rng.substream(RNG_TAG_RETRY_BACKOFF);
        let publish_crypto_rng = capabilities.rng.crypto_stream(RNG_TAG_PUBLISH_CRYPTO);

        let peer_client = PeerClient::new(capabilities.transport)
            .with_bounds(config.bounds)
            .with_policy(config.policy)
            .with_default_timeout(config.request_timeout);

        let peer_handler = Arc::new(
            HostPeerHandler::new(Arc::clone(&capabilities.store)).with_policy(config.policy),
        );

        let initial_lifecycle = if capabilities.tasks.is_closed() {
            LifecycleState::ShutDown
        } else {
            LifecycleState::Idle
        };
        let storage_write_gate = Semaphore::new(1);
        if capabilities.tasks.is_closed() {
            storage_write_gate.close();
        }

        Self {
            config,
            clock: capabilities.clock,
            rng: capabilities.rng,
            peer_order_rng: Mutex::new(peer_order_rng),
            retry_backoff_rng: Mutex::new(retry_backoff_rng),
            publish_crypto_rng: Mutex::new(publish_crypto_rng),
            tasks: capabilities.tasks,
            store: capabilities.store,
            storage_write_gate,
            peer_client,
            peer_handler,
            known_peers: Mutex::new(normalized_peers),
            lifecycle: Mutex::new(initial_lifecycle),
        }
    }

    /// Return this host's local logical [`PeerId`].
    #[must_use]
    pub const fn peer_id(&self) -> &PeerId {
        &self.config.local_peer_id
    }

    /// Borrow the immutable [`HostConfig`] snapshot used to configure this
    /// host.
    #[must_use]
    pub const fn config(&self) -> &HostConfig {
        &self.config
    }

    /// Return the current deduplicated list of configured remote peers
    /// (excluding [`Self::peer_id`]).
    #[must_use]
    pub fn known_peers(&self) -> Vec<PeerId> {
        self.known_peers
            .lock()
            .expect("host known_peers lock poisoned")
            .clone()
    }

    /// Replace the configured remote peer list (automatically deduplicating
    /// entries and excluding [`Self::peer_id`]).
    pub fn set_known_peers(&self, peers: impl IntoIterator<Item = PeerId>) {
        let normalized = normalize_known_peers(&self.config.local_peer_id, peers);
        *self
            .known_peers
            .lock()
            .expect("host known_peers lock poisoned") = normalized;
    }

    /// Borrow the injected monotonic [`Clock`].
    #[must_use]
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// Borrow the injected scoped [`RngSource`].
    #[must_use]
    pub fn rng_source(&self) -> &Arc<dyn RngSource> {
        &self.rng
    }

    /// Borrow the injected [`LocalStore`].
    #[must_use]
    pub fn store(&self) -> &Arc<dyn LocalStore> {
        &self.store
    }

    /// Borrow the configured outbound [`PeerClient`].
    #[must_use]
    pub const fn peer_client(&self) -> &PeerClient<Arc<dyn PeerTransport>> {
        &self.peer_client
    }

    /// Return this host's read-only inbound [`PeerHandler`] for registration
    /// with simulated, HTTP, or Tor transports (ADR 0006, ADR 0007).
    #[must_use]
    pub fn peer_handler(&self) -> Arc<dyn PeerHandler> {
        Arc::clone(&self.peer_handler) as Arc<dyn PeerHandler>
    }

    /// Return a cloneable handle to this host's structured [`TaskGroup`].
    #[must_use]
    pub fn tasks(&self) -> TaskGroupHandle {
        self.tasks.handle()
    }

    /// Return the host's lifecycle [`CancellationToken`], cancelled
    /// synchronously when [`Self::shutdown`] (or a parent task group) closes.
    #[must_use]
    pub fn cancellation_token(&self) -> CancellationToken {
        self.tasks.cancellation_token()
    }

    /// Start the host lifecycle by spawning its structured lifecycle task in
    /// [`TaskGroup`].
    ///
    /// Calling `start` more than once while running is idempotent and returns
    /// `Ok(())`. Calling `start` after [`Self::shutdown`] returns
    /// [`SpawnError::Closed`].
    ///
    /// # Errors
    ///
    /// Returns [`SpawnError::Closed`] if the host or its injected
    /// [`TaskGroup`] has already been shut down.
    pub fn start(&self) -> Result<(), SpawnError> {
        {
            let mut state = self.lifecycle.lock().expect("host lifecycle lock poisoned");
            if self.tasks.is_closed() || *state == LifecycleState::ShutDown {
                *state = LifecycleState::ShutDown;
                return Err(SpawnError::Closed);
            }
            if *state == LifecycleState::Running {
                return Ok(());
            }
        }

        let handle = self
            .tasks
            .spawn_with_token(|token| async move { token.cancelled().await })?;

        let mut state = self.lifecycle.lock().expect("host lifecycle lock poisoned");
        if self.tasks.is_closed() || *state == LifecycleState::ShutDown {
            *state = LifecycleState::ShutDown;
            drop(state);
            handle.abort();
            return Err(SpawnError::Closed);
        }
        if *state == LifecycleState::Running {
            drop(state);
            handle.abort();
            return Ok(());
        }
        *state = LifecycleState::Running;
        Ok(())
    }

    /// Spawn a background task scoped to this host's [`TaskGroup`].
    ///
    /// # Errors
    ///
    /// Returns [`SpawnError::Closed`] if the host has been shut down.
    pub fn spawn_background<F>(&self, future: F) -> Result<TaskHandle<F::Output>, SpawnError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.tasks.spawn(future)
    }

    /// Spawn a background task receiving a child [`CancellationToken`] scoped
    /// to this host's [`TaskGroup`].
    ///
    /// # Errors
    ///
    /// Returns [`SpawnError::Closed`] if the host has been shut down.
    pub fn spawn_background_with_token<F, Fut>(
        &self,
        make_future: F,
    ) -> Result<TaskHandle<Fut::Output>, SpawnError>
    where
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future + Send + 'static,
        Fut::Output: Send + 'static,
    {
        self.tasks.spawn_with_token(make_future)
    }

    /// Return the number of currently active tasks owned by this host's
    /// [`TaskGroup`].
    #[must_use]
    pub fn active_background_tasks(&self) -> usize {
        self.tasks.active_tasks()
    }

    /// Return `true` if [`Self::start`] succeeded and the host has not been
    /// shut down.
    #[must_use]
    pub fn is_running(&self) -> bool {
        if self.tasks.is_closed() {
            return false;
        }
        let state = self.lifecycle.lock().expect("host lifecycle lock poisoned");
        *state == LifecycleState::Running
    }

    /// Return `true` if [`Self::shutdown`] (or a parent [`TaskGroup`]
    /// shutdown) has closed this host.
    #[must_use]
    pub fn is_shut_down(&self) -> bool {
        self.tasks.is_closed()
    }

    /// Synchronously shut down this host, cancelling its [`CancellationToken`]
    /// and immediately dropping all pending background tasks via
    /// [`TaskGroup::shutdown`].
    ///
    /// Idempotent across repeated calls.
    pub fn shutdown(&self) {
        {
            let mut state = self.lifecycle.lock().expect("host lifecycle lock poisoned");
            *state = LifecycleState::ShutDown;
        }
        self.storage_write_gate.close();
        self.tasks.shutdown();
    }

    /// Return a future that resolves once [`Self::active_background_tasks`]
    /// reaches zero.
    #[must_use]
    pub fn wait_idle(&self) -> WaitIdleFuture {
        self.tasks.wait_idle()
    }

    /// Local control API: publish a Stage 1 library collection bottom-up
    /// (`pages -> books -> collection root`, plus optional `AccessEnvelope`
    /// for keyed collections) into [`LocalStore`], pin published roots if
    /// configured, and call [`LocalStore::flush`] before returning the trusted
    /// root [`ObjectRef`] (ADRs 0001, 0002, 0003, 0005, 0009, and 0010).
    ///
    /// # Errors
    ///
    /// - [`PublishError::ShutDown`] if the host has been shut down.
    /// - [`PublishError::Object`] if any entity, stored object, or access
    ///   envelope violates [`ObjectBounds`] or [`FormatPolicy`] (leaves
    ///   [`LocalStore`] completely untouched).
    /// - [`PublishError::LocalStore`] if writing, pinning, or flushing fails
    ///   and all newly inserted volatile objects and pins were cleanly rolled
    ///   back.
    /// - [`PublishError::IncompleteRollback`] if writing, pinning, or flushing
    ///   fails and one or more rollback cleanup steps also fail (preserving
    ///   pre-existing pins and reporting both the original error and cleanup
    ///   failures explicitly).
    pub async fn publish_collection(
        &self,
        draft: &CollectionDraft,
        options: &PublishOptions,
    ) -> Result<PublishedCollection, PublishError> {
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }

        let is_keyed = matches!(options.mode, PublishMode::Keyed { .. });
        let mut ordered_objects: Vec<EncodedObject> = Vec::new();
        let mut seen_cids: BTreeSet<Cid> = BTreeSet::new();
        let mut book_refs: BTreeMap<String, ObjectRef> = BTreeMap::new();
        let mut page_refs: BTreeMap<String, BTreeMap<u64, ObjectRef>> = BTreeMap::new();

        // Phase 1: deterministically encode bottom-up (pages -> books -> R1 ->
        // optional E1) and validate all bounds/policies before touching LocalStore.
        for (catalog_title, book_draft) in &draft.books {
            let mut this_book_pages: BTreeMap<u64, ObjectRef> = BTreeMap::new();
            for (&page_number, content) in &book_draft.pages {
                let page = Page::new(content.clone());
                let (encoded, page_ref) = self.encode_with_mode(is_keyed, |enc| {
                    encode_page_object(
                        &page,
                        options.page_compression,
                        enc,
                        &self.config.bounds,
                        self.config.policy,
                    )
                })?;
                push_unique_object(&mut ordered_objects, &mut seen_cids, encoded);
                this_book_pages.insert(page_number, page_ref);
            }

            let book = Book::new(book_draft.title.clone(), this_book_pages.clone())
                .with_mentions(book_draft.mentions.iter().cloned());
            let (encoded_book, book_ref) = self.encode_with_mode(is_keyed, |enc| {
                encode_book_object(
                    &book,
                    CompressionCodec::NONE,
                    enc,
                    &self.config.bounds,
                    self.config.policy,
                )
            })?;
            push_unique_object(&mut ordered_objects, &mut seen_cids, encoded_book);
            book_refs.insert(catalog_title.clone(), book_ref);
            page_refs.insert(catalog_title.clone(), this_book_pages);
        }

        let collection = Collection::new(book_refs.clone());
        let (encoded_root, root_ref) = self.encode_with_mode(is_keyed, |enc| {
            encode_collection_object(
                &collection,
                CompressionCodec::NONE,
                enc,
                &self.config.bounds,
                self.config.policy,
            )
        })?;
        push_unique_object(&mut ordered_objects, &mut seen_cids, encoded_root);

        let published_envelope = match &options.mode {
            PublishMode::Public
            | PublishMode::Keyed {
                access_envelope: None,
            } => None,
            PublishMode::Keyed {
                access_envelope: Some(spec),
            } => {
                let raw_slots = {
                    let seed = self.generate_slot_rng_seed();
                    let mut slot_rng = ChaCha20Rng::from_seed(seed);
                    spec.grant_builder.build_slots(&root_ref, &mut slot_rng)?
                };
                let slots = AccessEnvelope::canonicalize_slots(raw_slots);
                let subgroup_links = canonicalize_links(spec.subgroup_links.iter().cloned());
                let envelope = AccessEnvelope::new(
                    root_ref.cid().clone(),
                    slots,
                    subgroup_links,
                    spec.roster.clone(),
                )?;
                let encoded_env = encode_access_envelope_object(
                    &envelope,
                    CompressionCodec::NONE,
                    &self.config.bounds,
                    self.config.policy,
                )?;
                let env_cid = encoded_env.cid().clone();
                push_unique_object(&mut ordered_objects, &mut seen_cids, encoded_env);
                Some(PublishedAccessEnvelope {
                    cid: env_cid,
                    envelope,
                })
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

        let objects_written = ordered_objects.len();
        let bytes_written: u64 = ordered_objects.iter().fold(0u64, |acc, obj| {
            acc.saturating_add(obj.raw_bytes().len() as u64)
        });

        // Phase 2: persist bottom-up into LocalStore with clean rollback of
        // newly inserted volatile objects/pins on any failure before flush().
        self.write_pin_and_flush(&ordered_objects, &roots_to_pin)
            .await?;

        Ok(PublishedCollection {
            root_ref,
            access_envelope: published_envelope,
            book_refs,
            page_refs,
            objects_written,
            bytes_written,
        })
    }

    /// Convenience wrapper publishing a public (unencrypted) Stage 1 library
    /// collection using [`PublishOptions::public`].
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] on shutdown, encoding, or storage failure.
    pub async fn publish_public_collection(
        &self,
        draft: &CollectionDraft,
    ) -> Result<PublishedCollection, PublishError> {
        self.publish_collection(draft, &PublishOptions::public())
            .await
    }

    /// Convenience wrapper publishing a capability-encrypted Stage 1 library
    /// collection (with an optional [`PublishAccessEnvelope`]).
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] on shutdown, encoding, or storage failure.
    pub async fn publish_keyed_collection(
        &self,
        draft: &CollectionDraft,
        access_envelope: Option<PublishAccessEnvelope>,
    ) -> Result<PublishedCollection, PublishError> {
        let options = match access_envelope {
            Some(spec) => PublishOptions::keyed_with_envelope(spec),
            None => PublishOptions::keyed(),
        };
        self.publish_collection(draft, &options).await
    }

    /// Local control API: encode, store, optionally pin, and flush a
    /// standalone [`AccessEnvelope`] object (ADR 0010).
    ///
    /// # Errors
    ///
    /// Returns [`PublishError`] on shutdown, encoding, or storage failure.
    pub async fn publish_access_envelope(
        &self,
        envelope: &AccessEnvelope,
        pin: bool,
    ) -> Result<PublishedAccessEnvelope, PublishError> {
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }
        let encoded = encode_access_envelope_object(
            envelope,
            CompressionCodec::NONE,
            &self.config.bounds,
            self.config.policy,
        )?;
        let cid = encoded.cid().clone();
        let pins = if pin { vec![cid.clone()] } else { Vec::new() };
        self.write_pin_and_flush(&[encoded], &pins).await?;
        Ok(PublishedAccessEnvelope {
            cid,
            envelope: envelope.clone(),
        })
    }

    /// Local-first verified page read for `R1 -> B1 -> P1` from a trusted root
    /// [`ObjectRef`] (`ObjectRef::Public` or `ObjectRef::Keyed`).
    ///
    /// Checks [`LocalStore`] first for every object on the path, falling back
    /// to known peers one object at a time with deterministic/seeded peer
    /// ordering, bounded retries on `TimedOut`/`Overloaded`, immediate
    /// failover on `NotFound`/`Unreachable`/`MalformedResponse`/`IntegrityMismatch`,
    /// per-read quarantine of peers that sent corrupt bytes, full ADR 0009/0010
    /// six-step verification, and budget-safe opportunistic caching.
    ///
    /// # Errors
    ///
    /// Returns [`ReadPageError`] on offline unavailability, peer exhaustion,
    /// missing catalog/book entries, object/link/decryption failures, local
    /// storage errors, or cancellation. Partial path reads never return `Ok`.
    pub async fn read_page(
        &self,
        root: &ObjectRef,
        book_title: &str,
        page_number: u64,
    ) -> Result<PageReadOutcome, ReadPageError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.read_page_inner(root, book_title, page_number, &cancel)
            .await
    }

    /// Local-first verified page read bound to both [`Host::shutdown`] and an
    /// explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadPageError`] variants as [`Self::read_page`].
    pub async fn read_page_with_cancel(
        &self,
        root: &ObjectRef,
        book_title: &str,
        page_number: u64,
        caller_cancel: CancellationToken,
    ) -> Result<PageReadOutcome, ReadPageError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.read_page_inner(root, book_title, page_number, &cancel)
            .await
    }

    /// Convenience wrapper for reading a page from a public (unencrypted)
    /// collection identified by bare root [`Cid`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadPageError`] variants as [`Self::read_page`].
    pub async fn read_public_page(
        &self,
        root_cid: &Cid,
        book_title: &str,
        page_number: u64,
    ) -> Result<PageReadOutcome, ReadPageError> {
        let root_ref = ObjectRef::public(root_cid.clone());
        self.read_page(&root_ref, book_title, page_number).await
    }

    /// Convenience wrapper for reading a page from a public (unencrypted)
    /// collection with an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadPageError`] variants as [`Self::read_page`].
    pub async fn read_public_page_with_cancel(
        &self,
        root_cid: &Cid,
        book_title: &str,
        page_number: u64,
        caller_cancel: CancellationToken,
    ) -> Result<PageReadOutcome, ReadPageError> {
        let root_ref = ObjectRef::public(root_cid.clone());
        self.read_page_with_cancel(&root_ref, book_title, page_number, caller_cancel)
            .await
    }

    /// Fetch (local-first) and verify an [`AccessEnvelope`] (`E1`), then
    /// unwrap the authorized reader's [`ObjectRef::Keyed`] capability using
    /// `resolver` (ADR 0010).
    ///
    /// # Errors
    ///
    /// Returns [`ReadPageError`] on unavailability, fetch failure, envelope
    /// validation failure, [`ObjectError::MissingPermission`] when no slot
    /// unwraps for `resolver`, local storage error, or cancellation.
    pub async fn resolve_access_envelope(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
    ) -> Result<ObjectRef, ReadPageError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.resolve_access_envelope_inner(envelope_cid, resolver, &cancel)
            .await
    }

    /// Fetch (local-first) and unwrap an [`AccessEnvelope`] (`E1`) bound to
    /// both [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadPageError`] variants as
    /// [`Self::resolve_access_envelope`].
    pub async fn resolve_access_envelope_with_cancel(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        caller_cancel: CancellationToken,
    ) -> Result<ObjectRef, ReadPageError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.resolve_access_envelope_inner(envelope_cid, resolver, &cancel)
            .await
    }

    /// Local-first verified page read starting from an [`AccessEnvelope`] CID
    /// (`E1 -> R1 -> B1 -> P1`), resolving the root capability with `resolver`
    /// before traversing the collection (ADR 0010).
    ///
    /// # Errors
    ///
    /// Returns [`ReadPageError`] on envelope or page resolution failure,
    /// missing permission, local storage error, or cancellation.
    pub async fn read_page_via_envelope(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        book_title: &str,
        page_number: u64,
    ) -> Result<PageReadOutcome, ReadPageError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.read_page_via_envelope_inner(envelope_cid, resolver, book_title, page_number, &cancel)
            .await
    }

    /// Local-first verified page read starting from an [`AccessEnvelope`] CID
    /// bound to both [`Host::shutdown`] and an explicit caller
    /// [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadPageError`] variants as
    /// [`Self::read_page_via_envelope`].
    pub async fn read_page_via_envelope_with_cancel(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        book_title: &str,
        page_number: u64,
        caller_cancel: CancellationToken,
    ) -> Result<PageReadOutcome, ReadPageError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.read_page_via_envelope_inner(envelope_cid, resolver, book_title, page_number, &cancel)
            .await
    }

    async fn resolve_access_envelope_inner(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        cancel: &ReadCancel,
    ) -> Result<ObjectRef, ReadPageError> {
        let mut state = ReadState::default();
        let root_ref = self
            .fetch_and_unwrap_envelope(envelope_cid, resolver, cancel, &mut state)
            .await?;
        self.flush_cached_reads(ReadStage::AccessEnvelope, envelope_cid, cancel, &state)
            .await?;
        if cancel.is_cancelled() {
            return Err(ReadPageError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        Ok(root_ref)
    }

    async fn read_page_via_envelope_inner(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        book_title: &str,
        page_number: u64,
        cancel: &ReadCancel,
    ) -> Result<PageReadOutcome, ReadPageError> {
        let mut state = ReadState::default();
        let root_ref = self
            .fetch_and_unwrap_envelope(envelope_cid, resolver, cancel, &mut state)
            .await?;
        self.read_page_with_state(&root_ref, book_title, page_number, cancel, &mut state)
            .await
    }

    async fn fetch_and_unwrap_envelope(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<ObjectRef, ReadPageError> {
        let envelope_ref = ObjectRef::public(envelope_cid.clone());
        let envelope = self
            .resolve_and_decode(
                ReadStage::AccessEnvelope,
                &envelope_ref,
                cancel,
                state,
                |r, raw, bounds, policy| {
                    decode_access_envelope_object(r.cid(), raw, 1, bounds, policy)
                        .map(|(_, env)| env)
                },
            )
            .await?;

        let resolved =
            resolver
                .resolve_envelope(&envelope)
                .map_err(|source| ReadPageError::Object {
                    stage: ReadStage::AccessEnvelope,
                    cid: envelope_cid.clone(),
                    source,
                    telemetry: state.telemetry,
                })?;

        match resolved {
            Some(root_ref) => {
                if !root_ref.is_keyed() {
                    return Err(ReadPageError::Object {
                        stage: ReadStage::AccessEnvelope,
                        cid: envelope_cid.clone(),
                        source: ObjectError::MalformedEncoding {
                            detail: "access envelope resolver returned non-keyed ObjectRef",
                        },
                        telemetry: state.telemetry,
                    });
                }
                if root_ref.cid() != envelope.target_cid() {
                    return Err(ReadPageError::Object {
                        stage: ReadStage::AccessEnvelope,
                        cid: envelope_cid.clone(),
                        source: ObjectError::MalformedEncoding {
                            detail: "access envelope resolver returned ObjectRef for wrong target CID",
                        },
                        telemetry: state.telemetry,
                    });
                }
                Ok(root_ref)
            }
            None => Err(ReadPageError::Object {
                stage: ReadStage::AccessEnvelope,
                cid: envelope_cid.clone(),
                source: ObjectError::MissingPermission,
                telemetry: state.telemetry,
            }),
        }
    }

    async fn read_page_inner(
        &self,
        root: &ObjectRef,
        book_title: &str,
        page_number: u64,
        cancel: &ReadCancel,
    ) -> Result<PageReadOutcome, ReadPageError> {
        let mut state = ReadState::default();
        self.read_page_with_state(root, book_title, page_number, cancel, &mut state)
            .await
    }

    async fn read_page_with_state(
        &self,
        root: &ObjectRef,
        book_title: &str,
        page_number: u64,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<PageReadOutcome, ReadPageError> {
        // Step 1: resolve and verify Collection root (R1).
        let collection = self
            .resolve_and_decode(
                ReadStage::CollectionRoot,
                root,
                cancel,
                state,
                |r, raw, bounds, policy| {
                    decode_collection_object(r, raw, bounds, policy).map(|(_, c)| c)
                },
            )
            .await?;

        let book_ref = collection
            .book(book_title)
            .ok_or_else(|| ReadPageError::BookNotInCollection {
                title: book_title.to_owned(),
                root_cid: root.cid().clone(),
                telemetry: state.telemetry,
            })?
            .clone();

        // Step 2: resolve and verify Book (B1).
        let book = self
            .resolve_and_decode(
                ReadStage::Book,
                &book_ref,
                cancel,
                state,
                |r, raw, bounds, policy| decode_book_object(r, raw, bounds, policy).map(|(_, b)| b),
            )
            .await?;

        let page_ref = book
            .page(page_number)
            .ok_or_else(|| ReadPageError::PageNotInBook {
                book_title: book_title.to_owned(),
                page_number,
                book_cid: book_ref.cid().clone(),
                telemetry: state.telemetry,
            })?
            .clone();

        // Step 3: resolve and verify leaf Page (P1).
        let page = self
            .resolve_and_decode(
                ReadStage::Page,
                &page_ref,
                cancel,
                state,
                |r, raw, bounds, policy| decode_page_object(r, raw, bounds, policy).map(|(_, p)| p),
            )
            .await?;

        self.flush_cached_reads(ReadStage::Page, page_ref.cid(), cancel, state)
            .await?;

        if cancel.is_cancelled() {
            return Err(ReadPageError::Cancelled {
                telemetry: state.telemetry,
            });
        }

        Ok(PageReadOutcome {
            page,
            root_cid: root.cid().clone(),
            book_cid: book_ref.cid().clone(),
            page_cid: page_ref.cid().clone(),
            telemetry: state.telemetry,
        })
    }

    async fn flush_cached_reads(
        &self,
        stage: ReadStage,
        cid: &Cid,
        cancel: &ReadCancel,
        state: &ReadState,
    ) -> Result<(), ReadPageError> {
        if !(state.cached_any && self.config.cache_policy == CachePolicy::OpportunisticDurable) {
            return Ok(());
        }
        if cancel.is_cancelled() {
            return Err(ReadPageError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        let _write_permit = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.storage_write_gate.acquire()),
        )
        .await
        {
            Either::First(()) | Either::Second(Err(_)) => {
                return Err(ReadPageError::Cancelled {
                    telemetry: state.telemetry,
                });
            }
            Either::Second(Ok(permit)) => permit,
        };
        if cancel.is_cancelled() {
            return Err(ReadPageError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        match select_biased(pin!(cancel.cancelled()), pin!(self.store.flush())).await {
            Either::First(()) => Err(ReadPageError::Cancelled {
                telemetry: state.telemetry,
            }),
            Either::Second(Ok(())) => Ok(()),
            Either::Second(Err(source)) => Err(ReadPageError::LocalStore {
                stage,
                cid: cid.clone(),
                source,
                telemetry: state.telemetry,
            }),
        }
    }

    async fn resolve_and_decode<T, F>(
        &self,
        stage: ReadStage,
        reference: &ObjectRef,
        cancel: &ReadCancel,
        state: &mut ReadState,
        decode_fn: F,
    ) -> Result<T, ReadPageError>
    where
        F: FnOnce(&ObjectRef, &[u8], &ObjectBounds, FormatPolicy) -> Result<T, ObjectError>,
    {
        if cancel.is_cancelled() {
            return Err(ReadPageError::Cancelled {
                telemetry: state.telemetry,
            });
        }

        let cid = reference.cid();

        // Pre-flight CID verifiability check: unknown hash algorithms or
        // policy-disallowed draft CIDs are unverifiable locally and remotely
        // (ADR 0002, ADR 0009).
        if let Err(source) = validate_cid_verifiable(cid, self.config.policy) {
            return Err(ReadPageError::Object {
                stage,
                cid: cid.clone(),
                source,
                telemetry: state.telemetry,
            });
        }

        // 1. Always check LocalStore first (ADR 0001), awaiting cancellation
        // alongside the asynchronous storage lookup.
        let local_lookup =
            match select_biased(pin!(cancel.cancelled()), pin!(self.store.get_object(cid))).await {
                Either::First(()) => {
                    return Err(ReadPageError::Cancelled {
                        telemetry: state.telemetry,
                    });
                }
                Either::Second(res) => res,
            };
        match local_lookup {
            Ok(raw_bytes) => {
                state.telemetry.local_hits = state.telemetry.local_hits.saturating_add(1);
                return decode_fn(
                    reference,
                    &raw_bytes,
                    &self.config.bounds,
                    self.config.policy,
                )
                .map_err(|source| match source {
                    ObjectError::CidMismatch { expected, actual } => ReadPageError::LocalStore {
                        stage,
                        cid: cid.clone(),
                        source: LocalStoreError::CorruptLocalData(format!(
                            "local object CID mismatch: expected {expected}, actual {actual}"
                        )),
                        telemetry: state.telemetry,
                    },
                    other => ReadPageError::Object {
                        stage,
                        cid: cid.clone(),
                        source: other,
                        telemetry: state.telemetry,
                    },
                });
            }
            Err(LocalStoreError::UnavailableLocally) => {}
            Err(source) => {
                return Err(ReadPageError::LocalStore {
                    stage,
                    cid: cid.clone(),
                    source,
                    telemetry: state.telemetry,
                });
            }
        }

        if cancel.is_cancelled() {
            return Err(ReadPageError::Cancelled {
                telemetry: state.telemetry,
            });
        }

        // 2. Build ordered list of eligible untainted known peers.
        let known = self.known_peers();
        if known.is_empty() {
            return Err(ReadPageError::UnavailableLocally {
                stage,
                cid: cid.clone(),
                telemetry: state.telemetry,
            });
        }

        let candidates = self.order_candidate_peers(&known, &state.tainted_peers);
        if candidates.is_empty() {
            return Err(ReadPageError::FetchFailed {
                stage,
                cid: cid.clone(),
                last_error: state
                    .last_taint_error
                    .clone()
                    .unwrap_or(PeerClientError::Transport(TransportError::Unreachable)),
                telemetry: state.telemetry,
            });
        }

        // 3. Fetch missing object one peer at a time.
        let mut last_error: Option<PeerClientError> = None;
        let mut all_unreachable = true;

        for peer in candidates {
            for attempt in 0..=self.config.max_retries_per_peer {
                if cancel.is_cancelled() {
                    return Err(ReadPageError::Cancelled {
                        telemetry: state.telemetry,
                    });
                }

                let call_token = cancel.call_token();
                let _call_cancel_guard = call_token.drop_guard();
                let opts = CallOptions::new(
                    self.config.request_timeout,
                    self.config.bounds.max_raw_object_bytes,
                )
                .with_idempotent(true)
                .with_cancel(call_token);

                let call_fut = self.peer_client.get_object_with_options(&peer, cid, opts);
                let call_result = match select_biased(
                    pin!(cancel.cancelled()),
                    pin!(timeout(&*self.clock, self.config.request_timeout, call_fut)),
                )
                .await
                {
                    Either::First(()) => Err(PeerClientError::Transport(TransportError::Cancelled)),
                    Either::Second(Ok(res)) => res,
                    Either::Second(Err(_)) => {
                        Err(PeerClientError::Transport(TransportError::TimedOut))
                    }
                };

                match call_result {
                    Ok(raw_bytes) => {
                        state.telemetry.remote_fetches =
                            state.telemetry.remote_fetches.saturating_add(1);
                        state.telemetry.bytes_fetched = state
                            .telemetry
                            .bytes_fetched
                            .saturating_add(raw_bytes.len() as u64);

                        // Steps 1-6 full ADR 0009/0010 decode and visible-link
                        // cross-check before caching.
                        let decoded = decode_fn(
                            reference,
                            &raw_bytes,
                            &self.config.bounds,
                            self.config.policy,
                        )
                        .map_err(|source| ReadPageError::Object {
                            stage,
                            cid: cid.clone(),
                            source,
                            telemetry: state.telemetry,
                        })?;

                        // Opportunistically cache verified raw bytes without
                        // failing the read on CapacityExceeded or evicting
                        // pinned data, serialized against publish transactions
                        // and responsive to cancellation.
                        if self.config.cache_policy != CachePolicy::Disabled {
                            if cancel.is_cancelled() {
                                return Err(ReadPageError::Cancelled {
                                    telemetry: state.telemetry,
                                });
                            }
                            let _write_permit = match select_biased(
                                pin!(cancel.cancelled()),
                                pin!(self.storage_write_gate.acquire()),
                            )
                            .await
                            {
                                Either::First(()) | Either::Second(Err(_)) => {
                                    return Err(ReadPageError::Cancelled {
                                        telemetry: state.telemetry,
                                    });
                                }
                                Either::Second(Ok(permit)) => permit,
                            };
                            if cancel.is_cancelled() {
                                return Err(ReadPageError::Cancelled {
                                    telemetry: state.telemetry,
                                });
                            }
                            let put_result = match select_biased(
                                pin!(cancel.cancelled()),
                                pin!(self.store.put_object(cid, Arc::from(raw_bytes.as_ref()))),
                            )
                            .await
                            {
                                Either::First(()) => {
                                    return Err(ReadPageError::Cancelled {
                                        telemetry: state.telemetry,
                                    });
                                }
                                Either::Second(res) => res,
                            };
                            match put_result {
                                Ok(()) => {
                                    state.cached_any = true;
                                }
                                Err(LocalStoreError::CapacityExceeded { .. }) => {}
                                Err(source) => {
                                    return Err(ReadPageError::LocalStore {
                                        stage,
                                        cid: cid.clone(),
                                        source,
                                        telemetry: state.telemetry,
                                    });
                                }
                            }
                        }

                        return Ok(decoded);
                    }
                    Err(PeerClientError::Transport(TransportError::Cancelled)) => {
                        return Err(ReadPageError::Cancelled {
                            telemetry: state.telemetry,
                        });
                    }
                    Err(err @ PeerClientError::IntegrityMismatch { .. }) => {
                        all_unreachable = false;
                        state.telemetry.corrupt_rejections =
                            state.telemetry.corrupt_rejections.saturating_add(1);
                        state.tainted_peers.insert(peer.clone());
                        state.last_taint_error = Some(err.clone());
                        last_error = Some(err);
                        break;
                    }
                    Err(err @ PeerClientError::Transport(TransportError::MalformedResponse)) => {
                        all_unreachable = false;
                        state.tainted_peers.insert(peer.clone());
                        state.last_taint_error = Some(err.clone());
                        last_error = Some(err);
                        break;
                    }
                    Err(err @ PeerClientError::Transport(TransportError::NotFound)) => {
                        all_unreachable = false;
                        last_error = Some(err);
                        break;
                    }
                    Err(err @ PeerClientError::Transport(TransportError::Unreachable)) => {
                        last_error = Some(err);
                        break;
                    }
                    Err(
                        err @ PeerClientError::Transport(
                            TransportError::TimedOut | TransportError::Overloaded,
                        ),
                    ) => {
                        all_unreachable = false;
                        last_error = Some(err);
                        if attempt < self.config.max_retries_per_peer {
                            let delay = self.next_retry_backoff(attempt);
                            if !delay.is_zero() {
                                match select_biased(
                                    pin!(cancel.cancelled()),
                                    pin!(self.clock.sleep(delay)),
                                )
                                .await
                                {
                                    Either::First(()) => {
                                        return Err(ReadPageError::Cancelled {
                                            telemetry: state.telemetry,
                                        });
                                    }
                                    Either::Second(()) => {}
                                }
                            }
                        } else {
                            break;
                        }
                    }
                    Err(PeerClientError::UnverifiableCid(source)) => {
                        return Err(ReadPageError::Object {
                            stage,
                            cid: cid.clone(),
                            source,
                            telemetry: state.telemetry,
                        });
                    }
                    Err(PeerClientError::UnknownEnvelopeVersion { version }) => {
                        return Err(ReadPageError::Object {
                            stage,
                            cid: cid.clone(),
                            source: ObjectError::UnknownEnvelopeVersion { version },
                            telemetry: state.telemetry,
                        });
                    }
                    Err(PeerClientError::InvalidEnvelope(source)) => {
                        return Err(ReadPageError::Object {
                            stage,
                            cid: cid.clone(),
                            source,
                            telemetry: state.telemetry,
                        });
                    }
                    Err(
                        err @ (PeerClientError::Transport(TransportError::Rejected)
                        | PeerClientError::IncompatibleResponseCap { .. }),
                    ) => {
                        return Err(ReadPageError::FetchFailed {
                            stage,
                            cid: cid.clone(),
                            last_error: err,
                            telemetry: state.telemetry,
                        });
                    }
                }
            }
        }

        if all_unreachable && state.tainted_peers.is_empty() {
            Err(ReadPageError::UnavailableLocally {
                stage,
                cid: cid.clone(),
                telemetry: state.telemetry,
            })
        } else {
            Err(ReadPageError::FetchFailed {
                stage,
                cid: cid.clone(),
                last_error: last_error
                    .or_else(|| state.last_taint_error.clone())
                    .unwrap_or(PeerClientError::Transport(TransportError::Unreachable)),
                telemetry: state.telemetry,
            })
        }
    }

    fn order_candidate_peers(
        &self,
        known: &[PeerId],
        tainted_peers: &BTreeSet<PeerId>,
    ) -> Vec<PeerId> {
        let mut candidates: Vec<PeerId> = known
            .iter()
            .filter(|peer| !tainted_peers.contains(*peer))
            .cloned()
            .collect();

        match self.config.peer_order {
            PeerOrder::SeededShuffle => {
                candidates.sort();
                let mut rng = self
                    .peer_order_rng
                    .lock()
                    .expect("host peer_order_rng lock poisoned");
                rng.shuffle(&mut candidates);
            }
            PeerOrder::Configured => {}
        }

        candidates
    }

    fn next_retry_backoff(&self, attempt: u32) -> DurationNs {
        let shift = attempt.min(31);
        let exp = self.config.retry_backoff_base.saturating_mul(1u64 << shift);
        let upper = exp.min(self.config.retry_backoff_max);
        if upper.is_zero() {
            return DurationNs::ZERO;
        }
        let lower = DurationNs::from_nanos(upper.as_nanos() / 2);
        let mut rng = self
            .retry_backoff_rng
            .lock()
            .expect("host retry_backoff_rng lock poisoned");
        rng.gen_duration_ns(lower, upper)
    }

    fn encode_with_mode<F>(
        &self,
        is_keyed: bool,
        encode: F,
    ) -> Result<(EncodedObject, ObjectRef), ObjectError>
    where
        F: FnOnce(WriteEncryption<'_>) -> Result<EncodedObject, ObjectError>,
    {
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

    fn generate_slot_rng_seed(&self) -> [u8; 32] {
        let mut rng = self
            .publish_crypto_rng
            .lock()
            .expect("host publish_crypto_rng lock poisoned");
        rng.fill_array::<32>()
    }

    async fn write_pin_and_flush(
        &self,
        objects: &[EncodedObject],
        pins: &[Cid],
    ) -> Result<(), PublishError> {
        let host_cancel = self.tasks.cancellation_token();
        let _write_permit = match select_biased(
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

        let mut newly_inserted_objects: Vec<Cid> = Vec::new();
        let mut newly_added_pins: Vec<Cid> = Vec::new();

        for obj in objects {
            let cid = obj.cid();
            let existed_before = match self.store.contains_object(cid).await {
                Ok(present) => present,
                Err(err) => {
                    return Err(self
                        .fail_publish_with_rollback(err, &newly_added_pins, &newly_inserted_objects)
                        .await);
                }
            };
            if let Err(err) = self.store.put_object(cid, Arc::from(obj.raw_bytes())).await {
                return Err(self
                    .fail_publish_with_rollback(err, &newly_added_pins, &newly_inserted_objects)
                    .await);
            }
            if !existed_before {
                newly_inserted_objects.push(cid.clone());
            }
        }

        for cid in pins {
            let already_pinned = match self.store.is_pinned(cid).await {
                Ok(pinned) => pinned,
                Err(err) => {
                    return Err(self
                        .fail_publish_with_rollback(err, &newly_added_pins, &newly_inserted_objects)
                        .await);
                }
            };
            if let Err(err) = self.store.pin_object(cid).await {
                return Err(self
                    .fail_publish_with_rollback(err, &newly_added_pins, &newly_inserted_objects)
                    .await);
            }
            if !already_pinned {
                newly_added_pins.push(cid.clone());
            }
        }

        if let Err(err) = self.store.flush().await {
            return Err(self
                .fail_publish_with_rollback(err, &newly_added_pins, &newly_inserted_objects)
                .await);
        }

        Ok(())
    }

    async fn fail_publish_with_rollback(
        &self,
        source: LocalStoreError,
        newly_added_pins: &[Cid],
        newly_inserted_objects: &[Cid],
    ) -> PublishError {
        let mut cleanup_errors = Vec::new();
        for cid in newly_added_pins.iter().rev() {
            if let Err(error) = self.store.unpin_object(cid).await {
                cleanup_errors.push(RollbackFailure {
                    cid: cid.clone(),
                    operation: RollbackOperation::Unpin,
                    error,
                });
            }
        }
        for cid in newly_inserted_objects.iter().rev() {
            if let Err(error) = self.store.delete_object(cid).await {
                cleanup_errors.push(RollbackFailure {
                    cid: cid.clone(),
                    operation: RollbackOperation::DeleteObject,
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

fn push_unique_object(
    out: &mut Vec<EncodedObject>,
    seen: &mut BTreeSet<Cid>,
    encoded: EncodedObject,
) {
    if seen.insert(encoded.cid().clone()) {
        out.push(encoded);
    }
}

fn normalize_known_peers(
    local_peer_id: &PeerId,
    peers: impl IntoIterator<Item = PeerId>,
) -> Vec<PeerId> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for peer in peers {
        if &peer == local_peer_id {
            continue;
        }
        if seen.insert(peer.clone()) {
            out.push(peer);
        }
    }
    out
}
