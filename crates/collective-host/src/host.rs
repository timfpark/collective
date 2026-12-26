//! Runtime-neutral [`Host`] orchestration: local-first generic Merkle DAG
//! object writing and root publishing, local-first verified object fetching
//! and decoding, generic DAG path and subtree traversal, deterministic peer
//! failover, opportunistic budget-aware caching, and structured [`TaskGroup`]
//! lifecycle management (ADRs 0001, 0002, 0003, 0005, 0006, 0007, 0008, 0009,
//! and 0010).
//!
//! Per ADR 0003, [`Host`] is strictly schema-agnostic and never interprets
//! application entity schemas. Per ADR 0005, [`Host`] receives all five
//! runtime-neutral capabilities (`Clock`, `RngSource`, `TaskGroup`,
//! `PeerTransport`, `LocalStore`) via explicit dependency injection and never
//! inspects whether it is running inside the deterministic simulator or a
//! production binary.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};

use collective_object::{
    AccessEnvelope, AccessSlot, Cid, CommitBounds, CompressionCodec, DRAFT_AEAD_NONCE_LEN,
    DecodedObject, EncodedObject, FormatPolicy, ObjectBounds, ObjectEnvelope, ObjectError,
    ObjectKey, ObjectRef, WriteEncryption, canonicalize_links, decode_access_envelope_object,
    decode_envelope, decode_object_for_ref, decode_object_ref, decrypt_draft_aead_v1,
    encode_access_envelope_object, encode_object, encode_object_ref, encrypt_draft_aead_v1,
    verify_and_decode_envelope,
};
use collective_runtime::{
    CancellationToken, ChaCha20Rng, Clock, CryptoRng, CryptoRngStream, DeterministicRng,
    DeterministicRngExt, DurationNs, Either, Receiver, RngSource, RngStream, Semaphore,
    SemaphorePermit, SpawnError, TaskGroup, TaskGroupHandle, TaskHandle, WaitIdleFuture,
    bounded_channel, select_biased, timeout,
};
use collective_storage::{CompletenessStatus, LocalStore, LocalStoreError, MetadataNamespace};
use collective_transport::{
    Bytes, CallOptions, DEFAULT_CALL_TIMEOUT, PeerHandler, PeerId, PeerTransport, TransportError,
};

use crate::peer::{HostPeerHandler, PeerClient, PeerClientError, validate_cid_verifiable};
use crate::replication::{
    AnnounceRootOutcome, CompletenessCheckError, HostControlState, HostProtocolStateDiagnostics,
    ReconciliationReport, ReplicationCancel, ReplicationConfig, ReplicationEngine,
    ReplicationError, ReplicationStats, evaluate_durable_completeness,
};
use crate::shard::state::{ShardHostState, ShardRuntime};
use crate::shard_replication::{ShardControlState, ShardReplicationConfig, ShardReplicationEngine};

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
const RNG_TAG_REPLICATION: &str = "collective-host:replication";
const RNG_TAG_SHARD_REPLICATION: &str = "collective-host:shard-replication";
const DRAFT_ACCESS_SLOT_AD_DOMAIN: &[u8] = b"collective-draft-access-slot-v1\x00";

/// Policy governing opportunistic caching of verified remotely fetched objects
/// into [`LocalStore`] during reads (ADRs 0001, 0005, and 0008).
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
    /// [`LocalStore`] and call [`LocalStore::flush`] once the read or DAG
    /// traversal succeeds, ignoring [`LocalStoreError::CapacityExceeded`]
    /// gracefully without evicting pinned data.
    OpportunisticDurable,
}

/// Strategy controlling the order in which known peers are queried for missing
/// objects during remote reads (ADR 0005, ADR 0008).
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

/// Configuration for constructing a [`Host`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostConfig {
    /// This host's logical peer identifier (automatically excluded from
    /// outbound peer lists so the host never dials itself).
    pub local_peer_id: PeerId,
    /// Initial configured remote peers known to this host.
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
    /// Whether locally published roots (and optional [`AccessEnvelope`] roots)
    /// are pinned in [`LocalStore`] by default.
    pub pin_published_roots: bool,
    /// Normative [`ObjectBounds`] enforced across peer fetches and object
    /// encode/decode operations.
    pub bounds: ObjectBounds,
    /// Normative [`CommitBounds`] enforced across ADR 0013 `Commit` and
    /// `HistoryIndex` operations.
    pub commit_bounds: CommitBounds,
    /// Active [`FormatPolicy`] (`AllowDraft` during simulation milestones;
    /// `DurableOnly` for frozen durable formats).
    pub policy: FormatPolicy,
    /// Optional Stage 2 background Merkle DAG replication and repair
    /// configuration. `None` disables the periodic background replication loop
    /// (preserving Stage 1 behavior with zero background network traffic).
    pub replication: Option<ReplicationConfig>,
    /// Optional ADR 0014 full-copy bare-`ShardId` replication and
    /// post-departure repair configuration. Defaults to `None` so whole-DAG
    /// Stage 2 replication remains untouched unless explicitly enabled.
    pub shard_replication: Option<ShardReplicationConfig>,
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
            commit_bounds: CommitBounds::DRAFT_DEFAULT,
            policy: FormatPolicy::AllowDraft,
            replication: None,
            shard_replication: None,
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

    /// Override the normative [`CommitBounds`] enforced by this host across
    /// ADR 0013 `Commit` and `HistoryIndex` operations.
    #[must_use]
    pub const fn with_commit_bounds(mut self, commit_bounds: CommitBounds) -> Self {
        self.commit_bounds = commit_bounds;
        self
    }

    /// Override the active [`FormatPolicy`] enforced by this host.
    #[must_use]
    pub const fn with_policy(mut self, policy: FormatPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Enable and configure the Stage 2 periodic background Merkle DAG
    /// replication and repair loop.
    #[must_use]
    pub fn with_replication(mut self, mut replication: ReplicationConfig) -> Self {
        replication.max_tracked_roots = replication.effective_max_tracked_roots();
        self.replication = Some(replication);
        self
    }

    /// Enable and configure ADR 0014 opt-in full-copy shard replication and
    /// post-departure repair over explicitly supplied or peer-discovered
    /// bare-`ShardId` cuts.
    #[must_use]
    pub fn with_shard_replication(mut self, mut shard_replication: ShardReplicationConfig) -> Self {
        shard_replication.max_tracked_shards = shard_replication.effective_max_tracked_shards();
        self.shard_replication = Some(shard_replication);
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

/// Write-side encryption mode used by [`Host::encode_object`] and
/// [`Host::write_object`] (ADR 0009, ADR 0010).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ObjectEncryption {
    /// Store payload unencrypted (`encryption = none`), producing
    /// [`ObjectRef::Public`].
    #[default]
    Public,
    /// Encrypt payload with a fresh random key and nonce drawn from the host's
    /// injected [`RngSource::crypto_stream`] (`DRAFT_AEAD_V1`), producing
    /// [`ObjectRef::Keyed`].
    Keyed,
}

/// Options controlling [`Host::publish_dag`].
#[derive(Clone, Debug, Default)]
pub struct PublishOptions {
    /// Optional recipient-anonymous [`AccessEnvelope`] specification wrapping
    /// a keyed `root_ref` (ADR 0010). Rejected if `root_ref` is not keyed.
    pub access_envelope: Option<PublishAccessEnvelope>,
    /// Optional override for pinning published roots (`root_ref.cid()` and any
    /// published `AccessEnvelope` CID). When `None`, inherits
    /// [`HostConfig::pin_published_roots`].
    pub pin_roots: Option<bool>,
}

impl PublishOptions {
    /// Construct default [`PublishOptions`] (no access envelope; inherits
    /// [`HostConfig::pin_published_roots`]).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            access_envelope: None,
            pin_roots: None,
        }
    }

    /// Attach an [`AccessEnvelope`] specification wrapping the published keyed
    /// root [`ObjectRef`].
    #[must_use]
    pub fn with_access_envelope(mut self, envelope: PublishAccessEnvelope) -> Self {
        self.access_envelope = Some(envelope);
        self
    }

    /// Explicitly enable or disable pinning of published roots for this call.
    #[must_use]
    pub const fn with_pin_roots(mut self, pin: bool) -> Self {
        self.pin_roots = Some(pin);
        self
    }
}

/// Stored content-addressed [`AccessEnvelope`] object produced during
/// publishing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedAccessEnvelope {
    /// Content identifier of the stored `AccessEnvelope` object.
    pub cid: Cid,
    /// Validated [`AccessEnvelope`] entity targeting the wrapped root.
    pub envelope: AccessEnvelope,
}

/// Durable result returned by [`Host::write_object`] after
/// [`LocalStore::flush`] succeeds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedObject {
    /// Reference to the stored object ([`ObjectRef::Public`] or
    /// [`ObjectRef::Keyed`]).
    pub object_ref: ObjectRef,
    /// Raw stored byte length of the encoded object.
    pub bytes_written: u64,
}

/// Durable result returned by [`Host::write_objects`] after
/// [`LocalStore::flush`] succeeds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedBatch {
    /// Number of distinct content-addressed objects written to [`LocalStore`].
    pub objects_written: usize,
    /// Total raw stored object bytes across all distinct written objects.
    pub bytes_written: u64,
}

/// Durable result returned by [`Host::publish_dag`] after
/// [`LocalStore::flush`] succeeds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedDag {
    /// Trusted root reference ([`ObjectRef::Public`] or [`ObjectRef::Keyed`]).
    pub root_ref: ObjectRef,
    /// Optional published [`AccessEnvelope`] wrapping `root_ref`.
    pub access_envelope: Option<PublishedAccessEnvelope>,
    /// Number of distinct content-addressed objects written to [`LocalStore`]
    /// (including any published access envelope).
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
    /// Deleting a newly inserted mutable metadata entry via
    /// [`LocalStore::delete_metadata`].
    DeleteMetadata,
    /// Restoring a previously overwritten or deleted mutable metadata entry via
    /// [`LocalStore::put_metadata`].
    RestoreMetadata,
}

impl fmt::Display for RollbackOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unpin => f.write_str("unpin"),
            Self::DeleteObject => f.write_str("delete object"),
            Self::DeleteMetadata => f.write_str("delete metadata"),
            Self::RestoreMetadata => f.write_str("restore metadata"),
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
    /// Automatic root tracking (`ReplicationConfig::auto_track_published_roots`)
    /// could not accept the published root because the host's tracked-root
    /// table is already at capacity (`limit`); [`LocalStore`] was not modified.
    TrackedRootsFull {
        /// Bare root [`Cid`] (or outer [`AccessEnvelope`] CID) that could not
        /// be tracked for `OP_LIST_ROOTS` discovery.
        root_cid: Cid,
        /// Enforced tracked-root capacity ceiling (`<= MAX_TRACKED_ROOTS_LIMIT`).
        limit: usize,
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
            Self::ShutDown => f.write_str("cannot publish: host is shut down"),
            Self::Object(err) => write!(f, "failed to encode or validate object: {err}"),
            Self::LocalStore(err) => write!(f, "local store error while publishing: {err}"),
            Self::IncompleteRollback {
                source,
                cleanup_errors,
            } => write!(
                f,
                "local store error while publishing ({source}); rollback incomplete with {} cleanup failure(s)",
                cleanup_errors.len()
            ),
            Self::TrackedRootsFull { root_cid, limit } => write!(
                f,
                "cannot auto-track published root {root_cid}: tracked-root table is full (limit {limit})"
            ),
        }
    }
}

impl std::error::Error for PublishError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ShutDown | Self::TrackedRootsFull { .. } => None,
            Self::Object(err) => Some(err),
            Self::LocalStore(err) | Self::IncompleteRollback { source: err, .. } => Some(err),
        }
    }
}

/// Telemetry recorded over a local-first object fetch, read, or Merkle DAG
/// traversal.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReadTelemetry {
    /// Objects satisfied directly from [`LocalStore`] with zero peer I/O.
    pub local_hits: u64,
    /// Objects fetched and CID-verified from remote peers.
    pub remote_fetches: u64,
    /// Corrupt peer responses rejected by raw-byte CID verification
    /// ([`PeerClientError::IntegrityMismatch`]).
    pub corrupt_rejections: u64,
    /// Total verified raw object bytes fetched from remote peers.
    pub bytes_fetched: u64,
}

/// Verified raw stored object bytes and host-readable [`ObjectEnvelope`]
/// returned by [`Host::fetch_object_bytes`] (Steps 1–2 only; payload section
/// remains opaque per ADR 0003 and ADR 0009).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchedObjectBytes {
    /// Verified bare [`Cid`] of the object.
    pub cid: Cid,
    /// Exact verified raw stored object bytes.
    pub raw_bytes: Arc<[u8]>,
    /// Validated host-readable [`ObjectEnvelope`] containing canonical visible
    /// `links` and an opaque `payload_section`.
    pub envelope: ObjectEnvelope,
    /// Read telemetry (`local_hits`, `remote_fetches`, `corrupt_rejections`,
    /// `bytes_fetched`).
    pub telemetry: ReadTelemetry,
}

impl FetchedObjectBytes {
    /// Borrow the verified raw stored object bytes.
    #[must_use]
    pub fn raw_bytes(&self) -> &[u8] {
        &self.raw_bytes
    }

    /// Borrow the verified canonical visible child [`Cid`] links.
    #[must_use]
    pub fn links(&self) -> &[Cid] {
        self.envelope.links()
    }
}

/// Verified, decrypted, and decompressed object returned by
/// [`Host::read_object`] and [`Host::read_object_via_envelope`] (ADR 0009 /
/// ADR 0010 Steps 1–5; ready for caller Step 6 entity deserialization and
/// link cross-checking).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectReadOutcome {
    /// Verified bare [`Cid`] of the decoded object.
    pub cid: Cid,
    /// Verified [`DecodedObject`] carrying visible `links`, validated codec
    /// header, and decrypted/decompressed opaque entity bytes.
    pub object: DecodedObject,
    /// Read telemetry accumulated while retrieving this object (and its
    /// [`AccessEnvelope`] when invoked via [`Host::read_object_via_envelope`]).
    pub telemetry: ReadTelemetry,
}

impl ObjectReadOutcome {
    /// Borrow the verified canonical visible child [`Cid`] links.
    #[must_use]
    pub fn links(&self) -> &[Cid] {
        self.object.links()
    }

    /// Borrow the decrypted, decompressed opaque entity payload bytes.
    #[must_use]
    pub fn entity_bytes(&self) -> &[u8] {
        self.object.entity_bytes()
    }
}

/// Verified and unwrapped [`AccessEnvelope`] outcome returned by
/// [`Host::resolve_access_envelope`] (ADR 0010).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedAccessEnvelope {
    /// Verified bare [`Cid`] of the `AccessEnvelope` object.
    pub envelope_cid: Cid,
    /// Authorized reader's unwrapped [`ObjectRef::Keyed`] target capability.
    pub root_ref: ObjectRef,
    /// Validated [`AccessEnvelope`] entity.
    pub envelope: AccessEnvelope,
    /// Read telemetry accumulated while retrieving the envelope object.
    pub telemetry: ReadTelemetry,
}

/// Typed error returned by [`Host::fetch_object_bytes`], [`Host::read_object`],
/// [`Host::resolve_access_envelope`], [`Host::read_object_via_envelope`], and
/// [`Host::fetch_dag_subtree_bytes`].
///
/// Any partial failure returns an error — never partial success credit
/// (ADR 0008) — while still preserving [`ReadTelemetry`] for accounting.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadError {
    /// Required object is not held in [`LocalStore`] and no remote peers are
    /// configured or reachable (never proof that the object is missing from
    /// the DAG; ADR 0001).
    UnavailableLocally {
        /// Bare [`Cid`] of the locally unavailable object.
        cid: Cid,
        /// Telemetry accumulated prior to failure.
        telemetry: ReadTelemetry,
    },
    /// Required object is not held locally and all configured peers failed to
    /// supply a valid verified copy.
    FetchFailed {
        /// Bare [`Cid`] that could not be fetched.
        cid: Cid,
        /// Last peer error observed before exhausting candidates.
        last_error: PeerClientError,
        /// Telemetry accumulated across attempts (including any
        /// `corrupt_rejections` and prior fetches).
        telemetry: ReadTelemetry,
    },
    /// A CID-verified object failed ADR 0009/0010 decoding, key-agreement,
    /// decryption, decompression, envelope parsing, or visible-link
    /// cross-checking (or used an unverifiable CID).
    Object {
        /// Bare [`Cid`] of the failing object.
        cid: Cid,
        /// Underlying [`ObjectError`].
        source: ObjectError,
        /// Telemetry accumulated prior to failure.
        telemetry: ReadTelemetry,
    },
    /// [`LocalStore`] returned an I/O or local-corruption failure.
    LocalStore {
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

impl ReadError {
    /// Return the [`ReadTelemetry`] accumulated before this error occurred.
    #[must_use]
    pub const fn telemetry(&self) -> &ReadTelemetry {
        match self {
            Self::UnavailableLocally { telemetry, .. }
            | Self::FetchFailed { telemetry, .. }
            | Self::Object { telemetry, .. }
            | Self::LocalStore { telemetry, .. }
            | Self::Cancelled { telemetry } => telemetry,
        }
    }

    /// Return the bare [`Cid`] associated with this error, if any.
    #[must_use]
    pub const fn cid(&self) -> Option<&Cid> {
        match self {
            Self::UnavailableLocally { cid, .. }
            | Self::FetchFailed { cid, .. }
            | Self::Object { cid, .. }
            | Self::LocalStore { cid, .. } => Some(cid),
            Self::Cancelled { .. } => None,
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

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnavailableLocally { cid, .. } => write!(
                f,
                "object {cid} is unavailable locally and no peers are reachable"
            ),
            Self::FetchFailed {
                cid, last_error, ..
            } => write!(
                f,
                "failed to fetch object {cid} from known peers: {last_error}"
            ),
            Self::Object { cid, source, .. } => write!(f, "invalid object {cid}: {source}"),
            Self::LocalStore { cid, source, .. } => {
                write!(f, "local storage error at object {cid}: {source}")
            }
            Self::Cancelled { .. } => f.write_str("object read cancelled"),
        }
    }
}

impl std::error::Error for ReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::FetchFailed { last_error, .. } => Some(last_error),
            Self::Object { source, .. } => Some(source),
            Self::LocalStore { source, .. } => Some(source),
            Self::UnavailableLocally { .. } | Self::Cancelled { .. } => None,
        }
    }
}

/// Caller step decision returned on each verified DAG node during
/// [`Host::resolve_dag_path`] and [`Host::resolve_dag_path_via_envelope`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DagPathStep<T> {
    /// Continue traversal to the next required child [`ObjectRef`].
    Next(ObjectRef),
    /// Terminate traversal and return caller-decoded output `T`.
    Done(T),
}

/// Error returned by a caller-supplied node callback during
/// [`Host::resolve_dag_path`] or [`Host::traverse_dag_subtree`].
///
/// Explicitly distinguishes Step 6 object/link writer faults (which prevent
/// caching the invalid object) from application-level errors on an otherwise
/// valid object (which allow the verified object to be cached normally).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StepError<E> {
    /// Object failed Step 6 entity deserialization or visible-link
    /// cross-checking (writer fault). The object is **not** cached into
    /// [`LocalStore`] and the serving peer is **not** penalized.
    InvalidObject(ObjectError),
    /// Object passed Step 6 validation (and may be cached), but caller-defined
    /// navigation or application logic failed (for example, a requested entry
    /// does not exist in this valid node).
    Application(E),
}

impl<E> StepError<E> {
    /// Construct a Step 6 writer-fault error (`InvalidObject`).
    #[must_use]
    pub const fn invalid_object(err: ObjectError) -> Self {
        Self::InvalidObject(err)
    }

    /// Construct an application-level callback error (`Application`).
    #[must_use]
    pub const fn application(err: E) -> Self {
        Self::Application(err)
    }
}

/// Verified outcome of a complete Merkle DAG path traversal via
/// [`Host::resolve_dag_path`] or [`Host::resolve_dag_path_via_envelope`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DagPathOutcome<T> {
    /// Caller-produced output from the terminal [`DagPathStep::Done`] node.
    pub value: T,
    /// Ordered sequence of verified [`Cid`]s along the traversed path from
    /// root (`path_cids[0]`) to terminal node (inclusive).
    pub path_cids: Vec<Cid>,
    /// Verified [`AccessEnvelope`] CID when traversal started via
    /// [`Host::resolve_dag_path_via_envelope`], or `None` otherwise.
    pub envelope_cid: Option<Cid>,
    /// Aggregate read telemetry across the entire traversal.
    pub telemetry: ReadTelemetry,
}

/// Verified outcome of a reader-level Merkle DAG subtree traversal via
/// [`Host::traverse_dag_subtree`] or
/// [`Host::traverse_dag_subtree_via_envelope`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DagSubtreeOutcome {
    /// Distinct verified [`Cid`]s visited during breadth-first traversal.
    pub visited_cids: Vec<Cid>,
    /// Verified [`AccessEnvelope`] CID when traversal started via
    /// [`Host::traverse_dag_subtree_via_envelope`], or `None` otherwise.
    pub envelope_cid: Option<Cid>,
    /// Aggregate read telemetry across all visited objects.
    pub telemetry: ReadTelemetry,
}

/// Verified outcome of a blind, bare-[`Cid`] host-level subtree fetch via
/// [`Host::fetch_dag_subtree_bytes`] (ADR 0003).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DagSubtreeBytesOutcome {
    /// Distinct verified [`Cid`]s visited in breadth-first visible-link order.
    pub visited_cids: Vec<Cid>,
    /// `true` if every reachable object from the starting root was verified;
    /// `false` if traversal stopped early due to `max_objects`.
    pub complete: bool,
    /// Aggregate read telemetry across all visited objects.
    pub telemetry: ReadTelemetry,
}

/// Typed error returned by generic Merkle DAG path and subtree traversal
/// helpers ([`Host::resolve_dag_path`], [`Host::traverse_dag_subtree`], and
/// their `_via_envelope` variants).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DagTraversalError<E = ObjectError> {
    /// Resolving or unwrapping the outer [`AccessEnvelope`] failed before
    /// reaching the root DAG node.
    AccessEnvelope(ReadError),
    /// Host-level fetch, CID verification, decoding, Step 6 writer-fault
    /// validation, local storage, or cancellation failed at `depth` (0-based
    /// hop count from the root node).
    Read {
        /// 0-based hop depth from the starting root node.
        depth: usize,
        /// Underlying [`ReadError`].
        source: ReadError,
    },
    /// Caller callback returned [`StepError::Application`] on a valid,
    /// verified DAG node at `depth`.
    Callback {
        /// 0-based hop depth from the starting root node.
        depth: usize,
        /// Bare [`Cid`] of the node where the callback failed.
        cid: Cid,
        /// Caller-defined application error.
        error: E,
        /// Telemetry accumulated prior to and including this node.
        telemetry: ReadTelemetry,
    },
}

impl<E> DagTraversalError<E> {
    /// Return the [`ReadTelemetry`] accumulated before this error occurred.
    #[must_use]
    pub const fn telemetry(&self) -> &ReadTelemetry {
        match self {
            Self::AccessEnvelope(source) | Self::Read { source, .. } => source.telemetry(),
            Self::Callback { telemetry, .. } => telemetry,
        }
    }

    /// Return `true` if this failure is [`ReadError::UnavailableLocally`].
    #[must_use]
    pub const fn is_unavailable_locally(&self) -> bool {
        match self {
            Self::AccessEnvelope(source) | Self::Read { source, .. } => {
                source.is_unavailable_locally()
            }
            Self::Callback { .. } => false,
        }
    }

    /// Return `true` if this failure is [`ReadError::Cancelled`].
    #[must_use]
    pub const fn is_cancelled(&self) -> bool {
        match self {
            Self::AccessEnvelope(source) | Self::Read { source, .. } => source.is_cancelled(),
            Self::Callback { .. } => false,
        }
    }
}

impl<E: fmt::Display> fmt::Display for DagTraversalError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AccessEnvelope(source) => {
                write!(f, "access envelope resolution failed: {source}")
            }
            Self::Read { depth, source } => {
                write!(f, "DAG read failed at depth {depth}: {source}")
            }
            Self::Callback {
                depth, cid, error, ..
            } => write!(
                f,
                "DAG traversal callback failed at depth {depth} ({cid}): {error}"
            ),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for DagTraversalError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::AccessEnvelope(source) | Self::Read { source, .. } => Some(source),
            Self::Callback { error, .. } => Some(error),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LifecycleState {
    Idle,
    Starting,
    Running,
    ShutDown,
}

#[derive(Default)]
pub(crate) struct ReadState {
    pub(crate) tainted_peers: BTreeSet<PeerId>,
    pub(crate) last_taint_error: Option<PeerClientError>,
    pub(crate) telemetry: ReadTelemetry,
    pub(crate) cached_any: bool,
    pub(crate) cache_reservations: Vec<crate::retire::CacheReservation>,
}

#[derive(Clone)]
pub(crate) struct ReadCancel {
    host: CancellationToken,
    caller: Option<CancellationToken>,
}

impl ReadCancel {
    pub(crate) fn host_only(host: CancellationToken) -> Self {
        Self { host, caller: None }
    }

    pub(crate) fn combined(host: CancellationToken, caller: CancellationToken) -> Self {
        Self {
            host,
            caller: Some(caller),
        }
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.host.is_cancelled()
            || self
                .caller
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }

    pub(crate) async fn cancelled(&self) {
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

pub(crate) enum RawSource {
    Local(Arc<[u8]>),
    Remote(Bytes),
}

/// Host-local deterministic verified link-graph and subtree-completeness index
/// storing strictly bare [`Cid`]s (zero keys, zero payload bytes, zero
/// `LocalStore` metadata budget overhead).
#[derive(Default)]
pub(crate) struct ReachabilityIndex {
    verified_links: BTreeMap<Cid, Arc<[Cid]>>,
    complete_subtrees: BTreeSet<Cid>,
}

impl ReachabilityIndex {
    pub(crate) fn record_links(&mut self, cid: Cid, links: &[Cid]) {
        let all_children_complete = links.iter().all(|c| self.complete_subtrees.contains(c));
        self.verified_links
            .entry(cid.clone())
            .or_insert_with(|| Arc::from(links));
        if all_children_complete {
            self.complete_subtrees.insert(cid);
        }
    }

    pub(crate) fn record_links_batch(&mut self, entries: Vec<(Cid, Arc<[Cid]>)>) {
        if entries.is_empty() {
            return;
        }
        let mut candidates = Vec::with_capacity(entries.len());
        for (cid, links) in entries {
            self.verified_links.entry(cid.clone()).or_insert(links);
            candidates.push(cid);
        }

        // Memoized iterative post-order completeness check over candidates:
        // stops immediately at nodes already marked complete or absent from
        // `verified_links`.
        let mut incomplete_memo: BTreeSet<Cid> = BTreeSet::new();
        for start in candidates {
            if self.complete_subtrees.contains(&start) || incomplete_memo.contains(&start) {
                continue;
            }
            let mut stack: Vec<(Cid, bool)> = vec![(start, false)];
            let mut on_stack: BTreeSet<Cid> = BTreeSet::new();
            while let Some((cid, expanded)) = stack.pop() {
                if self.complete_subtrees.contains(&cid) || incomplete_memo.contains(&cid) {
                    continue;
                }
                if expanded {
                    on_stack.remove(&cid);
                    let all_complete = self.verified_links.get(&cid).is_some_and(|links| {
                        links
                            .iter()
                            .all(|child| self.complete_subtrees.contains(child))
                    });
                    if all_complete {
                        self.complete_subtrees.insert(cid);
                    } else {
                        incomplete_memo.insert(cid);
                    }
                } else {
                    let Some(links) = self.verified_links.get(&cid) else {
                        incomplete_memo.insert(cid);
                        continue;
                    };
                    if !on_stack.insert(cid.clone()) {
                        incomplete_memo.insert(cid);
                        continue;
                    }
                    stack.push((cid, true));
                    for child in links.iter() {
                        if !self.complete_subtrees.contains(child)
                            && !incomplete_memo.contains(child)
                            && !on_stack.contains(child)
                        {
                            stack.push((child.clone(), false));
                        }
                    }
                }
            }
        }
    }

    pub(crate) fn remove_cids(&mut self, cids: &[Cid]) {
        if cids.is_empty() {
            return;
        }
        for cid in cids {
            self.verified_links.remove(cid);
        }
        // Lazily re-verified strictly in memory (zero LocalStore I/O) on next
        // edit so no unpinned root whose descendant was retired can remain
        // falsely marked complete.
        self.complete_subtrees.clear();
    }

    pub(crate) fn contains_cid(&self, cid: &Cid) -> bool {
        self.verified_links.contains_key(cid)
    }

    pub(crate) fn is_complete(&self, root: &Cid) -> bool {
        self.complete_subtrees.contains(root)
    }

    pub(crate) fn links_of(&self, cid: &Cid) -> Option<&[Cid]> {
        self.verified_links.get(cid).map(Arc::as_ref)
    }

    /// Collect all CIDs reachable from `root` strictly in memory using
    /// `verified_links` plus any caller-provided `extra_links` (zero I/O).
    ///
    /// Returns `Ok(members)` when every reachable object has known verified
    /// links, or `Err((known_partial, first_missing))` when at least one
    /// reachable CID is unindexed.
    pub(crate) fn collect_members(
        &mut self,
        root: &Cid,
        extra_links: &BTreeMap<Cid, Vec<Cid>>,
    ) -> Result<BTreeSet<Cid>, (BTreeSet<Cid>, Cid)> {
        let mut known: BTreeSet<Cid> = BTreeSet::new();
        let mut queue: VecDeque<Cid> = VecDeque::new();
        let mut first_missing: Option<Cid> = None;
        let mut all_in_verified = true;

        known.insert(root.clone());
        queue.push_back(root.clone());

        while let Some(cid) = queue.pop_front() {
            if let Some(links) = self.verified_links.get(&cid) {
                for link in links.iter() {
                    if known.insert(link.clone()) {
                        queue.push_back(link.clone());
                    }
                }
            } else if let Some(links) = extra_links.get(&cid) {
                all_in_verified = false;
                for link in links {
                    if known.insert(link.clone()) {
                        queue.push_back(link.clone());
                    }
                }
            } else if first_missing.is_none() {
                first_missing = Some(cid);
            }
        }

        if let Some(missing) = first_missing {
            Err((known, missing))
        } else {
            if all_in_verified {
                for cid in &known {
                    self.complete_subtrees.insert(cid.clone());
                }
            }
            Ok(known)
        }
    }
}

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

/// Core runtime-neutral Collective host (ADRs 0001, 0002, 0003, 0005, 0006,
/// 0007, 0008, 0009, and 0010).
///
/// Orchestrates schema-agnostic local-first Merkle DAG object writing and root
/// publishing, local-first verified object fetch/decode and generic DAG
/// path/subtree traversal with deterministic peer failover and opportunistic
/// budget-aware caching, read-only inbound [`PeerHandler`] dispatch via
/// [`Host::peer_handler`], and structured background task lifecycle via
/// [`TaskGroup`].
pub struct Host {
    pub(crate) config: HostConfig,
    clock: Arc<dyn Clock>,
    rng: Arc<dyn RngSource>,
    peer_order_rng: Mutex<RngStream>,
    retry_backoff_rng: Mutex<RngStream>,
    publish_crypto_rng: Mutex<CryptoRngStream>,
    pub(crate) tasks: TaskGroup,
    pub(crate) store: Arc<dyn LocalStore>,
    pub(crate) storage_write_gate: Arc<Semaphore>,
    reconcile_gate: Arc<Semaphore>,
    shard_reconcile_gate: Arc<Semaphore>,
    pub(crate) reachability: Mutex<ReachabilityIndex>,
    pub(crate) transport: Arc<dyn PeerTransport>,
    peer_client: PeerClient<Arc<dyn PeerTransport>>,
    peer_handler: Arc<HostPeerHandler<Arc<dyn LocalStore>>>,
    pub(crate) known_peers: Arc<Mutex<Vec<PeerId>>>,
    pub(crate) control_state: Arc<HostControlState>,
    pub(crate) shard_state: Arc<ShardHostState>,
    pub(crate) shard_control: Arc<ShardControlState>,
    replication_engine: Arc<ReplicationEngine>,
    replication_wake_rx: Mutex<Option<Receiver<()>>>,
    pub(crate) shard_replication_engine: Arc<ShardReplicationEngine>,
    shard_replication_wake_rx: Mutex<Option<Receiver<()>>>,
    lifecycle: Mutex<LifecycleState>,
}

impl fmt::Debug for Host {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Host")
            .field("local_peer_id", &self.config.local_peer_id)
            .field("known_peers", &self.known_peers().len())
            .field("tracked_roots", &self.tracked_roots().len())
            .field("tracked_shards", &self.tracked_shards().len())
            .field("cache_policy", &self.config.cache_policy)
            .field("peer_order", &self.config.peer_order)
            .field("replication_enabled", &self.config.replication.is_some())
            .field(
                "shard_replication_enabled",
                &self.config.shard_replication.is_some(),
            )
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
        if let Some(ref mut rep) = config.replication {
            rep.max_tracked_roots = rep.effective_max_tracked_roots();
        }
        if let Some(ref mut srep) = config.shard_replication {
            srep.max_tracked_shards = srep.effective_max_tracked_shards();
        }

        let peer_order_rng = capabilities.rng.substream(RNG_TAG_PEER_ORDER);
        let retry_backoff_rng = capabilities.rng.substream(RNG_TAG_RETRY_BACKOFF);
        let publish_crypto_rng = capabilities.rng.crypto_stream(RNG_TAG_PUBLISH_CRYPTO);
        let replication_rng = capabilities.rng.substream(RNG_TAG_REPLICATION);
        let shard_replication_rng = capabilities.rng.substream(RNG_TAG_SHARD_REPLICATION);

        let shard_bounds = config.shard_replication.as_ref().map_or(
            collective_object::ShardBounds {
                max_raw_object_bytes: config.bounds.max_raw_object_bytes,
                ..collective_object::ShardBounds::DRAFT_DEFAULT
            },
            |cfg| {
                cfg.admission_options
                    .effective_shard_bounds(config.bounds.max_raw_object_bytes)
            },
        );

        let transport = capabilities.transport;
        let peer_client = PeerClient::new(Arc::clone(&transport))
            .with_bounds(config.bounds)
            .with_shard_bounds(shard_bounds)
            .with_policy(config.policy)
            .with_default_timeout(config.request_timeout);

        let (wake_tx, wake_rx) = if config.replication.is_some() {
            let (tx, rx) = bounded_channel(1);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };

        let (shard_wake_tx, shard_wake_rx) = if config.shard_replication.is_some() {
            let (tx, rx) = bounded_channel(1);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };

        let control_state = Arc::new(HostControlState::new(
            config.policy,
            config.replication.as_ref(),
            wake_tx,
        ));
        let shard_state = Arc::new(ShardHostState::new());
        let shard_control = Arc::new(ShardControlState::new(
            config.policy,
            config.shard_replication.as_ref(),
            shard_wake_tx,
        ));

        let initial_lifecycle = if capabilities.tasks.is_closed() {
            LifecycleState::ShutDown
        } else {
            LifecycleState::Idle
        };
        let storage_write_gate = Arc::new(Semaphore::new(1));
        let reconcile_gate = Arc::new(Semaphore::new(1));
        let shard_reconcile_gate = Arc::new(Semaphore::new(1));
        if capabilities.tasks.is_closed() {
            storage_write_gate.close();
            reconcile_gate.close();
            shard_reconcile_gate.close();
        }

        let peer_handler = Arc::new(
            HostPeerHandler::new(Arc::clone(&capabilities.store))
                .with_bounds(config.bounds)
                .with_shard_bounds(shard_bounds)
                .with_policy(config.policy)
                .with_control_state(Arc::clone(&control_state))
                .with_shard_state(Arc::clone(&shard_state))
                .with_shard_control(Arc::clone(&shard_control))
                .with_storage_write_gate(Arc::clone(&storage_write_gate)),
        );

        let known_peers = Arc::new(Mutex::new(normalized_peers));
        let replication_cfg = config.replication.clone().unwrap_or_default();
        let replication_engine = Arc::new(ReplicationEngine::new(
            replication_cfg,
            config.request_timeout,
            config.max_retries_per_peer,
            config.retry_backoff_base,
            config.retry_backoff_max,
            config.peer_order,
            config.bounds,
            config.policy,
            Arc::clone(&capabilities.clock),
            replication_rng,
            Arc::clone(&capabilities.store),
            Arc::clone(&storage_write_gate),
            Arc::clone(&reconcile_gate),
            peer_client.clone(),
            Arc::clone(&known_peers),
            Arc::clone(&control_state),
        ));

        let shard_runtime = ShardRuntime {
            store: Arc::clone(&capabilities.store),
            storage_write_gate: Arc::clone(&storage_write_gate),
            shard_state: Arc::clone(&shard_state),
            control_state: Arc::clone(&control_state),
            shard_control: Arc::clone(&shard_control),
            bounds: config.bounds,
            policy: config.policy,
            tasks: capabilities.tasks.handle(),
        };
        let shard_replication_cfg = config.shard_replication.clone().unwrap_or_default();
        let shard_replication_engine = Arc::new(ShardReplicationEngine::new(
            shard_replication_cfg,
            config.request_timeout,
            config.peer_order,
            config.policy,
            Arc::clone(&capabilities.clock),
            shard_replication_rng,
            Arc::clone(&transport),
            peer_client.clone(),
            Arc::clone(&known_peers),
            Arc::clone(&shard_reconcile_gate),
            Arc::clone(&shard_control),
            shard_runtime,
        ));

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
            reconcile_gate,
            shard_reconcile_gate,
            reachability: Mutex::new(ReachabilityIndex::default()),
            transport,
            peer_client,
            peer_handler,
            known_peers,
            control_state,
            shard_state,
            shard_control,
            replication_engine,
            replication_wake_rx: Mutex::new(wake_rx),
            shard_replication_engine,
            shard_replication_wake_rx: Mutex::new(shard_wake_rx),
            lifecycle: Mutex::new(initial_lifecycle),
        }
    }

    pub(crate) fn shard_runtime(&self) -> ShardRuntime {
        ShardRuntime {
            store: Arc::clone(&self.store),
            storage_write_gate: Arc::clone(&self.storage_write_gate),
            shard_state: Arc::clone(&self.shard_state),
            control_state: Arc::clone(&self.control_state),
            shard_control: Arc::clone(&self.shard_control),
            bounds: self.config.bounds,
            policy: self.config.policy,
            tasks: self.tasks.handle(),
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

    /// Return the complete set of bare [`Cid`]s reachable from `root_cid`
    /// (`Objects(root_cid)`) strictly from this host's maintained verified
    /// reachability index (zero [`LocalStore`] I/O, zero decryption keys), or
    /// `None` if complete reachability for `root_cid` has not been established.
    ///
    /// Useful for supplying [`crate::EditOptions::with_previous_root_members`]
    /// to shard-local or remote-assisted editors so cross-branch deduplication
    /// remains exact without fetching or reading untouched sibling subtrees.
    #[must_use]
    pub fn edition_members(&self, root_cid: &Cid) -> Option<BTreeSet<Cid>> {
        let empty = BTreeMap::new();
        self.reachability
            .lock()
            .expect("host reachability lock poisoned")
            .collect_members(root_cid, &empty)
            .ok()
    }

    pub(crate) fn record_verified_links(&self, cid: Cid, links: &[Cid]) {
        self.reachability
            .lock()
            .expect("host reachability lock poisoned")
            .record_links(cid, links);
    }

    pub(crate) fn record_verified_links_batch(&self, entries: Vec<(Cid, Arc<[Cid]>)>) {
        self.reachability
            .lock()
            .expect("host reachability lock poisoned")
            .record_links_batch(entries);
    }

    pub(crate) fn remove_reachability_cids(&self, cids: &[Cid]) {
        self.reachability
            .lock()
            .expect("host reachability lock poisoned")
            .remove_cids(cids);
    }

    /// Start the host lifecycle by spawning its structured lifecycle task
    /// (and, when [`HostConfig::replication`] is configured, the periodic
    /// background Stage 2 Merkle DAG replication and repair loop) into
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
            if *state == LifecycleState::Running || *state == LifecycleState::Starting {
                return Ok(());
            }
            *state = LifecycleState::Starting;
        }

        let wake_rx = self
            .replication_wake_rx
            .lock()
            .expect("host replication_wake_rx lock poisoned")
            .take();
        let shard_wake_rx = self
            .shard_replication_wake_rx
            .lock()
            .expect("host shard_replication_wake_rx lock poisoned")
            .take();

        let mut spawned_handles = Vec::new();
        if let Some(rx) = wake_rx {
            let engine = Arc::clone(&self.replication_engine);
            match self
                .tasks
                .spawn_with_token(move |token| async move { engine.run_loop(token, rx).await })
            {
                Ok(handle) => spawned_handles.push(handle),
                Err(err) => {
                    let mut state = self.lifecycle.lock().expect("host lifecycle lock poisoned");
                    *state = LifecycleState::ShutDown;
                    return Err(err);
                }
            }
        }
        if let Some(rx) = shard_wake_rx {
            let engine = Arc::clone(&self.shard_replication_engine);
            match self
                .tasks
                .spawn_with_token(move |token| async move { engine.run_loop(token, rx).await })
            {
                Ok(handle) => spawned_handles.push(handle),
                Err(err) => {
                    for handle in spawned_handles {
                        handle.abort();
                    }
                    let mut state = self.lifecycle.lock().expect("host lifecycle lock poisoned");
                    *state = LifecycleState::ShutDown;
                    return Err(err);
                }
            }
        }
        if spawned_handles.is_empty() {
            match self
                .tasks
                .spawn_with_token(|token| async move { token.cancelled().await })
            {
                Ok(handle) => spawned_handles.push(handle),
                Err(err) => {
                    let mut state = self.lifecycle.lock().expect("host lifecycle lock poisoned");
                    *state = LifecycleState::ShutDown;
                    return Err(err);
                }
            }
        }

        let mut state = self.lifecycle.lock().expect("host lifecycle lock poisoned");
        if self.tasks.is_closed() || *state == LifecycleState::ShutDown {
            *state = LifecycleState::ShutDown;
            drop(state);
            for handle in spawned_handles {
                handle.abort();
            }
            return Err(SpawnError::Closed);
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
        self.reconcile_gate.close();
        self.shard_reconcile_gate.close();
        self.tasks.shutdown();
    }

    /// Return a future that resolves once [`Self::active_background_tasks`]
    /// reaches zero.
    #[must_use]
    pub fn wait_idle(&self) -> WaitIdleFuture {
        self.tasks.wait_idle()
    }

    // -----------------------------------------------------------------------
    // Stage 2 generic Merkle DAG replication, root tracking, and diagnostics
    // -----------------------------------------------------------------------

    /// Explicitly track bare `root_cid` for Stage 2 replication, repair, and
    /// `OP_LIST_ROOTS` advertisement, waking the background reconciliation loop
    /// when newly added.
    ///
    /// Acts as an explicit local opt-in: when accepted, clears any prior local
    /// retirement suppression recorded for `root_cid` (leaving suppression
    /// intact if rejected due to full capacity or an unverifiable CID).
    ///
    /// Returns `true` if `root_cid` is now tracked (or was already tracked),
    /// or `false` if `root_cid` is unverifiable under the active
    /// [`FormatPolicy`] or the configured `max_tracked_roots` ceiling is full.
    pub fn track_root(&self, root_cid: Cid) -> bool {
        self.control_state.track_root(root_cid, true)
    }

    /// Stop tracking bare `root_cid` (and clear any volunteer flag for it)
    /// without adding a local retirement-suppression entry.
    ///
    /// To both release tracking and suppress automatic re-admission from peer
    /// lists and inbound announcements, retire the root via
    /// [`Self::retire_root`] / [`Self::retire_roots`].
    ///
    /// Returns `true` if `root_cid` was previously tracked.
    pub fn untrack_root(&self, root_cid: &Cid) -> bool {
        self.control_state.untrack_root(root_cid)
    }

    /// Return all currently tracked bare root [`Cid`]s in canonical sorted
    /// unsigned-byte lexicographic order.
    #[must_use]
    pub fn tracked_roots(&self) -> Vec<Cid> {
        self.control_state.tracked_roots_snapshot()
    }

    /// Return the enforced tracked-root capacity ceiling for this host
    /// (`<= MAX_TRACKED_ROOTS_LIMIT`), guaranteeing every accepted tracked
    /// root is advertised in `OP_LIST_ROOTS`.
    #[must_use]
    pub fn max_tracked_roots(&self) -> usize {
        self.control_state.max_tracked_roots()
    }

    /// Return all deliberately retired bare root [`Cid`]s currently held in
    /// this host's bounded local re-admission suppression table in canonical
    /// sorted unsigned-byte lexicographic order.
    ///
    /// Suppressed roots are ignored during peer `OP_LIST_ROOTS` discovery and
    /// rejected on inbound `OP_ANNOUNCE_ROOT` hints until an explicit local
    /// opt-in (`track_root`, `volunteer_root`, `announce_root`, or
    /// auto-tracked publication). Existing suppression entries are never
    /// silently evicted; deliberate retirement fails with
    /// [`RetireError::RetiredRootsFull`] if the configured `max_retired_roots`
    /// budget cannot accommodate the deduplicated batch.
    #[must_use]
    pub fn retired_roots(&self) -> Vec<Cid> {
        self.control_state.retired_roots_snapshot()
    }

    /// Return the enforced capacity ceiling for this host's local
    /// retirement-suppression table.
    #[must_use]
    pub fn max_retired_roots(&self) -> usize {
        self.control_state.max_retired_roots()
    }

    /// Explicitly volunteer spare local storage capacity for bare `root_cid`
    /// (also adding `root_cid` to [`Self::tracked_roots`], clearing any prior
    /// local retirement suppression when accepted, and waking the background
    /// reconciliation loop).
    ///
    /// Volunteered roots are pulled and flushed to durable storage within
    /// budget even when `>= k_target` remote peers already hold copies.
    ///
    /// Returns `true` if accepted, or `false` if unverifiable or at capacity.
    pub fn volunteer_root(&self, root_cid: Cid) -> bool {
        self.control_state.volunteer_root(root_cid, true)
    }

    /// Remove spare-capacity volunteering for `root_cid` while leaving it in
    /// [`Self::tracked_roots`].
    ///
    /// Returns `true` if `root_cid` was previously volunteered.
    pub fn unvolunteer_root(&self, root_cid: &Cid) -> bool {
        self.control_state.unvolunteer_root(root_cid)
    }

    /// Return all currently volunteered bare root [`Cid`]s in canonical sorted
    /// unsigned-byte lexicographic order.
    #[must_use]
    pub fn volunteered_roots(&self) -> Vec<Cid> {
        self.control_state.volunteered_roots_snapshot()
    }

    /// Explicitly track bare `root_cid` locally (clearing any prior local
    /// retirement suppression when accepted) and broadcast advisory
    /// `OP_ANNOUNCE_ROOT(root_cid)` notifications to all configured remote
    /// peers so online hosts promptly discover flushed new editions (e.g.
    /// `R2`, `C2`, or outer `E2`) and pull only missing objects (ADR 0006,
    /// ADR 0008, ADR 0013).
    ///
    /// # Errors
    ///
    /// Returns [`ReplicationError::ShutDown`] if the host is shut down,
    /// [`ReplicationError::Object`] if `root_cid` is unverifiable under the
    /// active [`FormatPolicy`], [`ReplicationError::TrackedRootsFull`] if the
    /// tracked-root table is full (without clearing retirement suppression or
    /// broadcasting), or [`ReplicationError::Cancelled`] on cancellation.
    pub async fn announce_root(
        &self,
        root_cid: &Cid,
    ) -> Result<AnnounceRootOutcome, ReplicationError> {
        if self.is_shut_down() {
            return Err(ReplicationError::ShutDown);
        }
        let cancel = ReplicationCancel::host_only(self.tasks.cancellation_token().child_token());
        self.replication_engine
            .announce_root(root_cid, &cancel)
            .await
    }

    /// Track and announce bare `root_cid` bound to both [`Host::shutdown`] and
    /// an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReplicationError`] variants as
    /// [`Self::announce_root`].
    pub async fn announce_root_with_cancel(
        &self,
        root_cid: &Cid,
        caller_cancel: CancellationToken,
    ) -> Result<AnnounceRootOutcome, ReplicationError> {
        if self.is_shut_down() {
            return Err(ReplicationError::ShutDown);
        }
        let cancel = ReplicationCancel::combined(
            self.tasks.cancellation_token().child_token(),
            caller_cancel,
        );
        self.replication_engine
            .announce_root(root_cid, &cancel)
            .await
    }

    /// Execute one synchronous Stage 2 blind Merkle DAG replication and repair
    /// pass across tracked roots (and peer root discovery when enabled),
    /// serialized against any running background pass.
    ///
    /// # Errors
    ///
    /// Returns [`ReplicationError::ShutDown`], [`ReplicationError::Cancelled`],
    /// [`ReplicationError::Object`], or [`ReplicationError::LocalStore`].
    pub async fn reconcile_once(&self) -> Result<ReconciliationReport, ReplicationError> {
        if self.is_shut_down() {
            return Err(ReplicationError::ShutDown);
        }
        let cancel = ReplicationCancel::host_only(self.tasks.cancellation_token().child_token());
        self.replication_engine.reconcile_once(&cancel).await
    }

    /// Execute one Stage 2 replication and repair pass bound to both
    /// [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReplicationError`] variants as
    /// [`Self::reconcile_once`].
    pub async fn reconcile_once_with_cancel(
        &self,
        caller_cancel: CancellationToken,
    ) -> Result<ReconciliationReport, ReplicationError> {
        if self.is_shut_down() {
            return Err(ReplicationError::ShutDown);
        }
        let cancel = ReplicationCancel::combined(
            self.tasks.cancellation_token().child_token(),
            caller_cancel,
        );
        self.replication_engine.reconcile_once(&cancel).await
    }

    /// Evaluate whether this host currently holds a verified, **crash-durable
    /// (flushed)** complete copy of the Merkle DAG rooted at bare `root_cid`,
    /// walking strictly visible [`ObjectEnvelope::links`] without decryption
    /// keys (ADR 0003, ADR 0005, ADR 0009).
    ///
    /// Returns [`CompletenessStatus::UnknownChildren`] whenever an intact
    /// reachable object declares an unfamiliar [`EnvelopeVersion`] (refusing
    /// to claim a complete copy per ADR 0003).
    ///
    /// # Errors
    ///
    /// Returns [`LocalStoreError`] on local I/O failure.
    pub async fn root_completeness(
        &self,
        root_cid: &Cid,
    ) -> Result<CompletenessStatus, LocalStoreError> {
        match evaluate_durable_completeness(
            &*self.store,
            root_cid,
            &self.config.bounds,
            self.config.policy,
            None,
        )
        .await
        {
            Ok(status) => Ok(status),
            Err(CompletenessCheckError::LocalStore(err)) => Err(err),
            Err(CompletenessCheckError::Cancelled) => {
                unreachable!("root_completeness does not pass a cancellation token")
            }
        }
    }

    /// Return exact deterministic per-host in-memory protocol state
    /// diagnostics (`state_bytes`, `index_entries`) for ADR 0008 Hosting Cost
    /// reporting.
    #[must_use]
    pub fn protocol_state_diagnostics(&self) -> HostProtocolStateDiagnostics {
        let known = self.known_peers();
        self.control_state.diagnostics(&known)
    }

    /// Return cumulative Stage 2 replication and repair telemetry recorded on
    /// this host.
    #[must_use]
    pub fn replication_stats(&self) -> ReplicationStats {
        self.control_state.stats_snapshot()
    }

    /// Return the most recent non-cancellation [`ReplicationError`] recorded
    /// by a manual or background reconciliation pass, or `None` if no pass has
    /// failed since the last successful pass.
    #[must_use]
    pub fn last_replication_error(&self) -> Option<ReplicationError> {
        self.control_state.last_error_snapshot()
    }

    /// Encode one schema-agnostic Merkle DAG object (canonically sorted,
    /// duplicate-free visible `links` + opaque `payload` bytes) using this
    /// host's configured [`ObjectBounds`], [`FormatPolicy`], and injected
    /// cryptographic randomness (for [`ObjectEncryption::Keyed`]).
    ///
    /// Does not write to [`LocalStore`]; pass resulting [`EncodedObject`]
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

    /// Build and encode a recipient-anonymous [`AccessEnvelope`] object
    /// wrapping a keyed `root_ref` using `spec.grant_builder` and this host's
    /// injected cryptographic randomness, [`ObjectBounds`], and
    /// [`FormatPolicy`] (ADR 0010).
    ///
    /// Does not write to [`LocalStore`].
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
        let envelope = AccessEnvelope::new(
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

    /// Local-first object write: encode one generic Merkle DAG object
    /// (sorted visible `links` + opaque `payload` bytes), write it to
    /// [`LocalStore`], optionally pin its [`Cid`], and call
    /// [`LocalStore::flush`] before returning the trusted [`ObjectRef`]
    /// (ADRs 0001, 0002, 0003, 0009, and 0010).
    ///
    /// # Errors
    ///
    /// - [`PublishError::ShutDown`] if the host has been shut down.
    /// - [`PublishError::Object`] if encoding or bounds/policy checks fail
    ///   (leaves [`LocalStore`] untouched).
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
    /// [`EncodedObject`] values against this host's [`ObjectBounds`] and
    /// [`FormatPolicy`] (keeping payloads opaque), deduplicate preserving
    /// order, write into [`LocalStore`], pin `pins`, and call
    /// [`LocalStore::flush`] atomically with transactional rollback on failure.
    ///
    /// # Errors
    ///
    /// - [`PublishError::ShutDown`] if the host has been shut down.
    /// - [`PublishError::Object`] if any object fails CID/envelope/bounds/policy
    ///   validation (leaves [`LocalStore`] untouched).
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
    /// pre-encoded DAG objects against this host's [`ObjectBounds`] and
    /// [`FormatPolicy`] (keeping non-root payloads opaque), verify that
    /// `root_ref` refers to an object either in `objects` or already retained
    /// in [`LocalStore`] (such as a previously saved offline edit or commit
    /// from [`Self::edit_dag`] / [`Self::commit_edition`]) and passes
    /// ADR 0009/0010 decoding (`decode_object_for_ref`) before building
    /// grants, optionally wrap a keyed `root_ref` in a recipient-anonymous
    /// [`AccessEnvelope`] via [`AccessGrantBuilder`], persist all distinct
    /// objects into [`LocalStore`], pin published roots if configured, and
    /// call [`LocalStore::flush`] before returning the trusted
    /// [`PublishedDag`] (ADRs 0001, 0002, 0003, 0005, 0009, 0010, and 0013).
    ///
    /// When [`ReplicationConfig::auto_track_published_roots`] is enabled,
    /// reserves a tracked-root slot for **only** the intended outer target
    /// root (the outer [`AccessEnvelope`] CID when wrapped, otherwise
    /// `root_ref.cid()`) before writing and commits it into `tracked_roots`
    /// (clearing any prior local retirement suppression for that root)
    /// strictly after `LocalStore::flush()` succeeds — never advertising
    /// unflushed state on capacity or storage failure.
    ///
    /// When `root_ref` is not included in `objects`, the [`LocalStore`] lookup
    /// is coordinated under the host's write serialization gate so a
    /// concurrent publish rollback cannot invalidate an existing root.
    ///
    /// # Errors
    ///
    /// - [`PublishError::ShutDown`] if the host has been shut down.
    /// - [`PublishError::TrackedRootsFull`] if `auto_track_published_roots` is
    ///   enabled and the tracked-root table cannot accommodate the outer
    ///   published root (leaves [`LocalStore`] and suppression state
    ///   untouched).
    /// - [`PublishError::Object`] if any object or access envelope violates
    ///   [`ObjectBounds`] or [`FormatPolicy`], if `root_ref` fails
    ///   ADR 0009/0010 decoding against the root object's bytes (such as a
    ///   public/keyed mismatch or wrong decryption key), or if
    ///   `options.access_envelope` is provided for a non-keyed `root_ref`
    ///   (leaves [`LocalStore`] completely untouched).
    /// - [`PublishError::LocalStore`] if `root_ref` is absent from both
    ///   `objects` and [`LocalStore`] ([`LocalStoreError::UnavailableLocally`]),
    ///   if a locally retained root fails integrity checks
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
            decode_object_for_ref(
                &root_ref,
                root_obj.raw_bytes(),
                &self.config.bounds,
                self.config.policy,
            )?;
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
            decode_object_for_ref(
                &root_ref,
                &existing_root_bytes,
                &self.config.bounds,
                self.config.policy,
            )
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

    /// Local control API: encode, store, optionally pin, and flush a
    /// standalone [`AccessEnvelope`] object (ADR 0010, ADR 0013).
    ///
    /// When [`ReplicationConfig::auto_track_published_roots`] is enabled,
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

    /// Host-level local-first verified raw object fetch for bare `cid`
    /// (ADR 0001, ADR 0002, ADR 0003, ADR 0009 Steps 1–2 only).
    ///
    /// Checks [`LocalStore`] first (`0` peer bytes offline), fails over across
    /// known peers with deterministic/seeded ordering, bounded retries on
    /// `TimedOut`/`Overloaded`, immediate failover and per-read quarantine on
    /// `IntegrityMismatch`/`MalformedResponse`, validates raw-byte CID and
    /// host-visible [`ObjectEnvelope`] while keeping `payload_section`
    /// strictly opaque, and opportunistically caches verified bytes within
    /// budget without evicting pinned data.
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] on offline unavailability, peer exhaustion,
    /// invalid/unfamiliar envelope or unverifiable CID, local storage failure,
    /// or cancellation.
    pub async fn fetch_object_bytes(&self, cid: &Cid) -> Result<FetchedObjectBytes, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.fetch_object_bytes_inner(cid, &cancel).await
    }

    /// Host-level local-first verified raw object fetch bound to both
    /// [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as [`Self::fetch_object_bytes`].
    pub async fn fetch_object_bytes_with_cancel(
        &self,
        cid: &Cid,
        caller_cancel: CancellationToken,
    ) -> Result<FetchedObjectBytes, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.fetch_object_bytes_inner(cid, &cancel).await
    }

    /// Reader-level local-first verified object fetch and decode for
    /// `reference` (`ObjectRef::Public` or `ObjectRef::Keyed`), executing
    /// ADR 0009 / ADR 0010 Steps 1–5 (CID verification, envelope parse,
    /// payload codec validation, `ObjectRef`/codec agreement, key-committing
    /// AEAD decryption, and bounded decompression).
    ///
    /// Callers perform Step 6 entity deserialization and
    /// [`DecodedObject::verify_required_links`] /
    /// [`DecodedObject::verify_required_refs`] on the returned
    /// [`ObjectReadOutcome::object`], or use [`Self::resolve_dag_path`] /
    /// [`Self::traverse_dag_subtree`] to reject Step 6 writer faults before
    /// opportunistic caching.
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] on offline unavailability, peer exhaustion,
    /// object/codec/decryption/permission failure, local storage failure, or
    /// cancellation.
    pub async fn read_object(&self, reference: &ObjectRef) -> Result<ObjectReadOutcome, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.read_object_inner(reference, &cancel).await
    }

    /// Reader-level local-first verified object fetch and decode bound to both
    /// [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as [`Self::read_object`].
    pub async fn read_object_with_cancel(
        &self,
        reference: &ObjectRef,
        caller_cancel: CancellationToken,
    ) -> Result<ObjectReadOutcome, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.read_object_inner(reference, &cancel).await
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

    /// Local-first verified object read starting from an [`AccessEnvelope`]
    /// CID: resolves and unwraps the envelope via `resolver` and then fetches
    /// and decodes the target root object (Steps 1–5) within one shared
    /// per-read session (sharing peer quarantine, telemetry, and durable cache
    /// flush; ADR 0010).
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] on envelope or target-object failure, missing
    /// permission, local storage error, or cancellation.
    pub async fn read_object_via_envelope(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
    ) -> Result<ObjectReadOutcome, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.read_object_via_envelope_inner(envelope_cid, resolver, &cancel)
            .await
    }

    /// Local-first verified object read via an [`AccessEnvelope`] CID bound to
    /// both [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as
    /// [`Self::read_object_via_envelope`].
    pub async fn read_object_via_envelope_with_cancel(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        caller_cancel: CancellationToken,
    ) -> Result<ObjectReadOutcome, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.read_object_via_envelope_inner(envelope_cid, resolver, &cancel)
            .await
    }

    /// Generic Merkle DAG path resolution starting from `root`: iteratively
    /// fetches and decodes (Steps 1–5) each node along a caller-guided hop
    /// sequence, invoking `step(depth, &node_ref, decoded)` to perform Step 6
    /// opaque-payload decoding and link cross-checking and either select the
    /// next child [`ObjectRef`] ([`DagPathStep::Next`]) or finish with output
    /// `T` ([`DagPathStep::Done`]).
    ///
    /// Maintains a single per-traversal session across all hops:
    /// - peers sending corrupt bytes or malformed responses are quarantined
    ///   for all subsequent hops,
    /// - [`StepError::InvalidObject`] rejects writer-fault objects **before**
    ///   opportunistic caching without penalizing the serving peer,
    /// - cycles along the path are rejected,
    /// - [`CachePolicy::OpportunisticDurable`] flushes once after the full
    ///   path succeeds, and
    /// - partial-path failures always return `Err` with exact accumulated
    ///   [`ReadTelemetry`].
    ///
    /// # Errors
    ///
    /// Returns [`DagTraversalError`] on read failure, writer-fault object
    /// error, caller application error, or cancellation.
    pub async fn resolve_dag_path<T, E, F>(
        &self,
        root: &ObjectRef,
        step: F,
    ) -> Result<DagPathOutcome<T>, DagTraversalError<E>>
    where
        F: FnMut(usize, &ObjectRef, DecodedObject) -> Result<DagPathStep<T>, StepError<E>>,
    {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        let mut state = ReadState::default();
        self.resolve_dag_path_with_state(root, None, &cancel, &mut state, step)
            .await
    }

    /// Generic Merkle DAG path resolution bound to both [`Host::shutdown`] and
    /// an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`DagTraversalError`] variants as
    /// [`Self::resolve_dag_path`].
    pub async fn resolve_dag_path_with_cancel<T, E, F>(
        &self,
        root: &ObjectRef,
        caller_cancel: CancellationToken,
        step: F,
    ) -> Result<DagPathOutcome<T>, DagTraversalError<E>>
    where
        F: FnMut(usize, &ObjectRef, DecodedObject) -> Result<DagPathStep<T>, StepError<E>>,
    {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        let mut state = ReadState::default();
        self.resolve_dag_path_with_state(root, None, &cancel, &mut state, step)
            .await
    }

    /// Generic Merkle DAG path resolution starting from an [`AccessEnvelope`]
    /// CID (`E1 -> root -> ... -> target`), sharing per-read peer quarantine,
    /// telemetry, and single durable cache flush across the envelope and all
    /// DAG hops (ADR 0010).
    ///
    /// # Errors
    ///
    /// Returns [`DagTraversalError::AccessEnvelope`] if envelope retrieval or
    /// unwrapping fails, or [`DagTraversalError::Read`] /
    /// [`DagTraversalError::Callback`] on path traversal failure.
    pub async fn resolve_dag_path_via_envelope<T, E, F>(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        step: F,
    ) -> Result<DagPathOutcome<T>, DagTraversalError<E>>
    where
        F: FnMut(usize, &ObjectRef, DecodedObject) -> Result<DagPathStep<T>, StepError<E>>,
    {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        let mut state = ReadState::default();
        let (root_ref, _envelope) = self
            .fetch_and_unwrap_envelope(envelope_cid, resolver, &cancel, &mut state)
            .await
            .map_err(DagTraversalError::AccessEnvelope)?;
        self.resolve_dag_path_with_state(
            &root_ref,
            Some(envelope_cid.clone()),
            &cancel,
            &mut state,
            step,
        )
        .await
    }

    /// Generic Merkle DAG path resolution via an [`AccessEnvelope`] CID bound
    /// to both [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`DagTraversalError`] variants as
    /// [`Self::resolve_dag_path_via_envelope`].
    pub async fn resolve_dag_path_via_envelope_with_cancel<T, E, F>(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        caller_cancel: CancellationToken,
        step: F,
    ) -> Result<DagPathOutcome<T>, DagTraversalError<E>>
    where
        F: FnMut(usize, &ObjectRef, DecodedObject) -> Result<DagPathStep<T>, StepError<E>>,
    {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        let mut state = ReadState::default();
        let (root_ref, _envelope) = self
            .fetch_and_unwrap_envelope(envelope_cid, resolver, &cancel, &mut state)
            .await
            .map_err(DagTraversalError::AccessEnvelope)?;
        self.resolve_dag_path_with_state(
            &root_ref,
            Some(envelope_cid.clone()),
            &cancel,
            &mut state,
            step,
        )
        .await
    }

    /// Generic reader-level Merkle DAG subtree traversal starting from `root`:
    /// walks reachable objects in breadth-first order, decoding each node
    /// (Steps 1–5) and invoking `visit(depth, &node_ref, decoded)` to run
    /// Step 6 validation, consume opaque entity data, and return the ordered
    /// child [`ObjectRef`]s to visit next.
    ///
    /// Shared diamond children referenced with identical [`ObjectRef`]s are
    /// verified and visited once; conflicting references to the same [`Cid`]
    /// fail with the exact ADR 0010 [`ObjectError`] (`ReferenceCodecMismatch`,
    /// `MissingPermission`, or `DecryptionFailed`).
    ///
    /// # Errors
    ///
    /// Returns [`DagTraversalError`] on read failure, writer-fault object
    /// error, caller application error, or cancellation.
    pub async fn traverse_dag_subtree<E, F>(
        &self,
        root: &ObjectRef,
        visit: F,
    ) -> Result<DagSubtreeOutcome, DagTraversalError<E>>
    where
        F: FnMut(usize, &ObjectRef, DecodedObject) -> Result<Vec<ObjectRef>, StepError<E>>,
    {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        let mut state = ReadState::default();
        self.traverse_dag_subtree_with_state(root, None, &cancel, &mut state, visit)
            .await
    }

    /// Generic reader-level Merkle DAG subtree traversal bound to both
    /// [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`DagTraversalError`] variants as
    /// [`Self::traverse_dag_subtree`].
    pub async fn traverse_dag_subtree_with_cancel<E, F>(
        &self,
        root: &ObjectRef,
        caller_cancel: CancellationToken,
        visit: F,
    ) -> Result<DagSubtreeOutcome, DagTraversalError<E>>
    where
        F: FnMut(usize, &ObjectRef, DecodedObject) -> Result<Vec<ObjectRef>, StepError<E>>,
    {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        let mut state = ReadState::default();
        self.traverse_dag_subtree_with_state(root, None, &cancel, &mut state, visit)
            .await
    }

    /// Generic reader-level Merkle DAG subtree traversal starting from an
    /// [`AccessEnvelope`] CID (ADR 0010).
    ///
    /// # Errors
    ///
    /// Returns [`DagTraversalError::AccessEnvelope`] if envelope retrieval or
    /// unwrapping fails, or [`DagTraversalError::Read`] /
    /// [`DagTraversalError::Callback`] on subtree traversal failure.
    pub async fn traverse_dag_subtree_via_envelope<E, F>(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        visit: F,
    ) -> Result<DagSubtreeOutcome, DagTraversalError<E>>
    where
        F: FnMut(usize, &ObjectRef, DecodedObject) -> Result<Vec<ObjectRef>, StepError<E>>,
    {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        let mut state = ReadState::default();
        let (root_ref, _envelope) = self
            .fetch_and_unwrap_envelope(envelope_cid, resolver, &cancel, &mut state)
            .await
            .map_err(DagTraversalError::AccessEnvelope)?;
        self.traverse_dag_subtree_with_state(
            &root_ref,
            Some(envelope_cid.clone()),
            &cancel,
            &mut state,
            visit,
        )
        .await
    }

    /// Generic reader-level Merkle DAG subtree traversal via an
    /// [`AccessEnvelope`] CID bound to both [`Host::shutdown`] and an explicit
    /// caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`DagTraversalError`] variants as
    /// [`Self::traverse_dag_subtree_via_envelope`].
    pub async fn traverse_dag_subtree_via_envelope_with_cancel<E, F>(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        caller_cancel: CancellationToken,
        visit: F,
    ) -> Result<DagSubtreeOutcome, DagTraversalError<E>>
    where
        F: FnMut(usize, &ObjectRef, DecodedObject) -> Result<Vec<ObjectRef>, StepError<E>>,
    {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        let mut state = ReadState::default();
        let (root_ref, _envelope) = self
            .fetch_and_unwrap_envelope(envelope_cid, resolver, &cancel, &mut state)
            .await
            .map_err(DagTraversalError::AccessEnvelope)?;
        self.traverse_dag_subtree_with_state(
            &root_ref,
            Some(envelope_cid.clone()),
            &cancel,
            &mut state,
            visit,
        )
        .await
    }

    /// Blind host-level Merkle DAG subtree fetch starting from bare `root_cid`
    /// following **only** visible [`ObjectEnvelope::links`] in breadth-first
    /// order without inspecting payload codecs or requiring decryption keys
    /// (ADR 0003, ADR 0009, ADR 0010).
    ///
    /// When `max_objects` is `Some(limit)`, stops after verifying at most
    /// `limit` distinct reachable objects and sets
    /// [`DagSubtreeBytesOutcome::complete`] to `false` if additional reachable
    /// objects remain unvisited (supporting bounded shard fetching).
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] on unavailability, peer exhaustion, unfamiliar or
    /// malformed envelope, local storage failure, or cancellation.
    pub async fn fetch_dag_subtree_bytes(
        &self,
        root_cid: &Cid,
        max_objects: Option<usize>,
    ) -> Result<DagSubtreeBytesOutcome, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.fetch_dag_subtree_bytes_inner(root_cid, max_objects, &cancel)
            .await
    }

    /// Blind host-level Merkle DAG subtree fetch bound to both
    /// [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as
    /// [`Self::fetch_dag_subtree_bytes`].
    pub async fn fetch_dag_subtree_bytes_with_cancel(
        &self,
        root_cid: &Cid,
        max_objects: Option<usize>,
        caller_cancel: CancellationToken,
    ) -> Result<DagSubtreeBytesOutcome, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.fetch_dag_subtree_bytes_inner(root_cid, max_objects, &cancel)
            .await
    }

    // -----------------------------------------------------------------------
    // Internal read, decode, cache, and traversal engine
    // -----------------------------------------------------------------------

    async fn fetch_object_bytes_inner(
        &self,
        cid: &Cid,
        cancel: &ReadCancel,
    ) -> Result<FetchedObjectBytes, ReadError> {
        let mut state = ReadState::default();
        let (raw_bytes, envelope) = self
            .resolve_verified_envelope_bytes(cid, cancel, &mut state)
            .await?;
        self.flush_cached_reads(cid, cancel, &state).await?;
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        Ok(FetchedObjectBytes {
            cid: cid.clone(),
            raw_bytes,
            envelope,
            telemetry: state.telemetry,
        })
    }

    async fn read_object_inner(
        &self,
        reference: &ObjectRef,
        cancel: &ReadCancel,
    ) -> Result<ObjectReadOutcome, ReadError> {
        let mut state = ReadState::default();
        let object = self
            .resolve_decoded_object(reference, cancel, &mut state)
            .await?;
        self.flush_cached_reads(reference.cid(), cancel, &state)
            .await?;
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        Ok(ObjectReadOutcome {
            cid: reference.cid().clone(),
            object,
            telemetry: state.telemetry,
        })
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

    async fn read_object_via_envelope_inner(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        cancel: &ReadCancel,
    ) -> Result<ObjectReadOutcome, ReadError> {
        let mut state = ReadState::default();
        let (root_ref, _envelope) = self
            .fetch_and_unwrap_envelope(envelope_cid, resolver, cancel, &mut state)
            .await?;
        let object = self
            .resolve_decoded_object(&root_ref, cancel, &mut state)
            .await?;
        self.flush_cached_reads(root_ref.cid(), cancel, &state)
            .await?;
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        Ok(ObjectReadOutcome {
            cid: root_ref.cid().clone(),
            object,
            telemetry: state.telemetry,
        })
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
            RawSource::Local(raw_bytes) => decode_access_envelope_object(
                envelope_cid,
                &raw_bytes,
                1,
                &self.config.bounds,
                self.config.policy,
            )
            .map(|(_, env)| env)
            .map_err(|source| map_local_decode_error(envelope_cid, source, state.telemetry))?,
            RawSource::Remote(raw_bytes) => {
                let (_, env) = decode_access_envelope_object(
                    envelope_cid,
                    &raw_bytes,
                    1,
                    &self.config.bounds,
                    self.config.policy,
                )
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

    async fn resolve_dag_path_with_state<T, E, F>(
        &self,
        root: &ObjectRef,
        envelope_cid: Option<Cid>,
        cancel: &ReadCancel,
        state: &mut ReadState,
        mut step: F,
    ) -> Result<DagPathOutcome<T>, DagTraversalError<E>>
    where
        F: FnMut(usize, &ObjectRef, DecodedObject) -> Result<DagPathStep<T>, StepError<E>>,
    {
        let mut current_ref = root.clone();
        let mut depth = 0usize;
        let mut path_cids: Vec<Cid> = Vec::new();
        let mut visited: BTreeSet<Cid> = BTreeSet::new();

        let value = loop {
            let cid = current_ref.cid().clone();
            let decision = self
                .resolve_and_run_step(depth, &current_ref, cancel, state, &mut step)
                .await?;
            visited.insert(cid.clone());
            path_cids.push(cid);

            match decision {
                DagPathStep::Next(next_ref) => {
                    let next_depth = depth.saturating_add(1);
                    if visited.contains(next_ref.cid()) {
                        return Err(DagTraversalError::Read {
                            depth: next_depth,
                            source: ReadError::Object {
                                cid: next_ref.cid().clone(),
                                source: ObjectError::MalformedEncoding {
                                    detail: "Merkle DAG path traversal encountered a cycle",
                                },
                                telemetry: state.telemetry,
                            },
                        });
                    }
                    current_ref = next_ref;
                    depth = next_depth;
                }
                DagPathStep::Done(output) => break output,
            }
        };

        let terminal_cid = path_cids.last().expect("path must visit at least root");
        self.flush_cached_reads(terminal_cid, cancel, state)
            .await
            .map_err(|source| DagTraversalError::Read { depth, source })?;

        if cancel.is_cancelled() {
            return Err(DagTraversalError::Read {
                depth,
                source: ReadError::Cancelled {
                    telemetry: state.telemetry,
                },
            });
        }

        Ok(DagPathOutcome {
            value,
            path_cids,
            envelope_cid,
            telemetry: state.telemetry,
        })
    }

    async fn traverse_dag_subtree_with_state<E, F>(
        &self,
        root: &ObjectRef,
        envelope_cid: Option<Cid>,
        cancel: &ReadCancel,
        state: &mut ReadState,
        mut visit: F,
    ) -> Result<DagSubtreeOutcome, DagTraversalError<E>>
    where
        F: FnMut(usize, &ObjectRef, DecodedObject) -> Result<Vec<ObjectRef>, StepError<E>>,
    {
        enum SeenRef {
            Pending {
                first: ObjectRef,
                conflict: Option<(usize, ObjectRef)>,
            },
            Verified(ObjectRef),
        }

        let mut queue: VecDeque<(usize, Cid)> = VecDeque::new();
        let mut seen: BTreeMap<Cid, SeenRef> = BTreeMap::new();
        let mut visited_cids: Vec<Cid> = Vec::new();
        let mut last_depth = 0usize;

        let root_cid = root.cid().clone();
        seen.insert(
            root_cid.clone(),
            SeenRef::Pending {
                first: root.clone(),
                conflict: None,
            },
        );
        queue.push_back((0, root_cid));

        while let Some((depth, cid)) = queue.pop_front() {
            let current_ref = match seen.get(&cid) {
                Some(SeenRef::Pending { first, .. }) => first.clone(),
                _ => unreachable!("queued CID must be in Pending state"),
            };

            let children = self
                .resolve_and_run_step(depth, &current_ref, cancel, state, &mut visit)
                .await?;

            let pending_conflict =
                match seen.insert(cid.clone(), SeenRef::Verified(current_ref.clone())) {
                    Some(SeenRef::Pending { conflict, .. }) => conflict,
                    _ => None,
                };
            if let Some((conflict_depth, conflicting_ref)) = pending_conflict {
                return Err(DagTraversalError::Read {
                    depth: conflict_depth,
                    source: ReadError::Object {
                        cid,
                        source: object_ref_conflict_error(&current_ref, &conflicting_ref),
                        telemetry: state.telemetry,
                    },
                });
            }

            visited_cids.push(cid);
            last_depth = depth;

            let child_depth = depth.saturating_add(1);
            for child in children {
                let child_cid = child.cid();
                match seen.get_mut(child_cid) {
                    None => {
                        let child_cid = child_cid.clone();
                        seen.insert(
                            child_cid.clone(),
                            SeenRef::Pending {
                                first: child,
                                conflict: None,
                            },
                        );
                        queue.push_back((child_depth, child_cid));
                    }
                    Some(SeenRef::Pending { first, conflict }) => {
                        if first != &child && conflict.is_none() {
                            *conflict = Some((child_depth, child));
                        }
                    }
                    Some(SeenRef::Verified(verified_ref)) => {
                        if verified_ref != &child {
                            return Err(DagTraversalError::Read {
                                depth: child_depth,
                                source: ReadError::Object {
                                    cid: child_cid.clone(),
                                    source: object_ref_conflict_error(verified_ref, &child),
                                    telemetry: state.telemetry,
                                },
                            });
                        }
                    }
                }
            }
        }

        if let Some(last_cid) = visited_cids.last() {
            self.flush_cached_reads(last_cid, cancel, state)
                .await
                .map_err(|source| DagTraversalError::Read {
                    depth: last_depth,
                    source,
                })?;
        }

        if cancel.is_cancelled() {
            return Err(DagTraversalError::Read {
                depth: last_depth,
                source: ReadError::Cancelled {
                    telemetry: state.telemetry,
                },
            });
        }

        Ok(DagSubtreeOutcome {
            visited_cids,
            envelope_cid,
            telemetry: state.telemetry,
        })
    }

    async fn fetch_dag_subtree_bytes_inner(
        &self,
        root_cid: &Cid,
        max_objects: Option<usize>,
        cancel: &ReadCancel,
    ) -> Result<DagSubtreeBytesOutcome, ReadError> {
        let mut state = ReadState::default();
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }

        if max_objects == Some(0) {
            return Ok(DagSubtreeBytesOutcome {
                visited_cids: Vec::new(),
                complete: false,
                telemetry: state.telemetry,
            });
        }

        let mut queue: VecDeque<Cid> = VecDeque::new();
        let mut discovered: BTreeSet<Cid> = BTreeSet::new();
        let mut visited_cids: Vec<Cid> = Vec::new();
        let mut complete = true;

        discovered.insert(root_cid.clone());
        queue.push_back(root_cid.clone());

        while let Some(cid) = queue.pop_front() {
            let (_raw, envelope) = self
                .resolve_verified_envelope_bytes(&cid, cancel, &mut state)
                .await?;
            visited_cids.push(cid);

            if !complete {
                continue;
            }

            for link in envelope.links() {
                if discovered.contains(link) {
                    continue;
                }
                if max_objects.is_some_and(|limit| discovered.len() >= limit) {
                    complete = false;
                    break;
                }
                discovered.insert(link.clone());
                queue.push_back(link.clone());
            }
        }

        if let Some(last_cid) = visited_cids.last() {
            self.flush_cached_reads(last_cid, cancel, &state).await?;
        }

        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }

        Ok(DagSubtreeBytesOutcome {
            visited_cids,
            complete,
            telemetry: state.telemetry,
        })
    }

    async fn resolve_verified_envelope_bytes(
        &self,
        cid: &Cid,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<(Arc<[u8]>, ObjectEnvelope), ReadError> {
        match self.resolve_raw_object(cid, cancel, state).await? {
            RawSource::Local(raw_bytes) => {
                let envelope = verify_and_decode_envelope(
                    cid,
                    &raw_bytes,
                    &self.config.bounds,
                    self.config.policy,
                )
                .map_err(|source| map_local_decode_error(cid, source, state.telemetry))?;
                self.record_verified_links(cid.clone(), envelope.links());
                Ok((raw_bytes, envelope))
            }
            RawSource::Remote(raw_bytes) => {
                let raw_arc: Arc<[u8]> = Arc::from(raw_bytes.as_ref());
                // PeerClient already verified CID and envelope under the same
                // bounds/policy; parse the validated envelope without hashing twice.
                let envelope = decode_envelope(&raw_arc, &self.config.bounds, self.config.policy)
                    .map_err(|source| ReadError::Object {
                    cid: cid.clone(),
                    source,
                    telemetry: state.telemetry,
                })?;
                self.record_verified_links(cid.clone(), envelope.links());
                self.cache_remote_arc(cid, Arc::clone(&raw_arc), cancel, state)
                    .await?;
                Ok((raw_arc, envelope))
            }
        }
    }

    async fn resolve_decoded_object(
        &self,
        reference: &ObjectRef,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<DecodedObject, ReadError> {
        let cid = reference.cid();
        match self.resolve_raw_object(cid, cancel, state).await? {
            RawSource::Local(raw_bytes) => {
                let decoded = decode_object_for_ref(
                    reference,
                    &raw_bytes,
                    &self.config.bounds,
                    self.config.policy,
                )
                .map_err(|source| map_local_decode_error(cid, source, state.telemetry))?;
                self.record_verified_links(cid.clone(), decoded.links());
                Ok(decoded)
            }
            RawSource::Remote(raw_bytes) => {
                let decoded = decode_object_for_ref(
                    reference,
                    &raw_bytes,
                    &self.config.bounds,
                    self.config.policy,
                )
                .map_err(|source| ReadError::Object {
                    cid: cid.clone(),
                    source,
                    telemetry: state.telemetry,
                })?;
                self.record_verified_links(cid.clone(), decoded.links());
                let raw_arc: Arc<[u8]> = Arc::from(raw_bytes.as_ref());
                self.cache_remote_arc(cid, raw_arc, cancel, state).await?;
                Ok(decoded)
            }
        }
    }

    pub(crate) async fn resolve_and_run_step<Out, E, F>(
        &self,
        depth: usize,
        reference: &ObjectRef,
        cancel: &ReadCancel,
        state: &mut ReadState,
        step_fn: &mut F,
    ) -> Result<Out, DagTraversalError<E>>
    where
        F: FnMut(usize, &ObjectRef, DecodedObject) -> Result<Out, StepError<E>>,
    {
        let cid = reference.cid();
        let raw = self
            .resolve_raw_object(cid, cancel, state)
            .await
            .map_err(|source| DagTraversalError::Read { depth, source })?;

        let (decoded, remote_bytes) = match raw {
            RawSource::Local(raw_bytes) => {
                let decoded = decode_object_for_ref(
                    reference,
                    &raw_bytes,
                    &self.config.bounds,
                    self.config.policy,
                )
                .map_err(|source| DagTraversalError::Read {
                    depth,
                    source: map_local_decode_error(cid, source, state.telemetry),
                })?;
                (decoded, None)
            }
            RawSource::Remote(raw_bytes) => {
                let decoded = decode_object_for_ref(
                    reference,
                    &raw_bytes,
                    &self.config.bounds,
                    self.config.policy,
                )
                .map_err(|source| DagTraversalError::Read {
                    depth,
                    source: ReadError::Object {
                        cid: cid.clone(),
                        source,
                        telemetry: state.telemetry,
                    },
                })?;
                (decoded, Some(raw_bytes))
            }
        };

        // Run caller Step 6 validation/navigation BEFORE opportunistic caching
        // so writer-fault objects (StepError::InvalidObject) are never cached.
        let verified_links: Arc<[Cid]> = Arc::from(decoded.links());
        match step_fn(depth, reference, decoded) {
            Ok(out) => {
                self.record_verified_links(cid.clone(), &verified_links);
                if let Some(raw_bytes) = remote_bytes {
                    let raw_arc: Arc<[u8]> = Arc::from(raw_bytes.as_ref());
                    self.cache_remote_arc(cid, raw_arc, cancel, state)
                        .await
                        .map_err(|source| DagTraversalError::Read { depth, source })?;
                }
                Ok(out)
            }
            Err(StepError::InvalidObject(source)) => Err(DagTraversalError::Read {
                depth,
                source: ReadError::Object {
                    cid: cid.clone(),
                    source,
                    telemetry: state.telemetry,
                },
            }),
            Err(StepError::Application(error)) => {
                self.record_verified_links(cid.clone(), &verified_links);
                if let Some(raw_bytes) = remote_bytes {
                    let raw_arc: Arc<[u8]> = Arc::from(raw_bytes.as_ref());
                    self.cache_remote_arc(cid, raw_arc, cancel, state)
                        .await
                        .map_err(|source| DagTraversalError::Read { depth, source })?;
                }
                Err(DagTraversalError::Callback {
                    depth,
                    cid: cid.clone(),
                    error,
                    telemetry: state.telemetry,
                })
            }
        }
    }

    pub(crate) async fn cache_remote_arc(
        &self,
        cid: &Cid,
        raw_bytes: Arc<[u8]>,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<(), ReadError> {
        if self.config.cache_policy == CachePolicy::Disabled {
            return Ok(());
        }
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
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
                return Err(ReadError::Cancelled {
                    telemetry: state.telemetry,
                });
            }
            Either::Second(Ok(permit)) => permit,
        };
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        // Respect active concurrent shard admission delta_bytes reservations so
        // opportunistic read caching never steals reserved headroom (ADR 0014).
        let reserved = self.shard_state.total_reserved_bytes();
        if reserved > 0 {
            let usage =
                match select_biased(pin!(cancel.cancelled()), pin!(self.store.storage_usage()))
                    .await
                {
                    Either::First(()) => {
                        return Err(ReadError::Cancelled {
                            telemetry: state.telemetry,
                        });
                    }
                    Either::Second(Ok(usage)) => usage,
                    Either::Second(Err(source)) => {
                        return Err(ReadError::LocalStore {
                            cid: cid.clone(),
                            source,
                            telemetry: state.telemetry,
                        });
                    }
                };
            let unreserved_available = usage.available_bytes().saturating_sub(reserved);
            if (raw_bytes.len() as u64) > unreserved_available {
                let already_present = match select_biased(
                    pin!(cancel.cancelled()),
                    pin!(self.store.contains_object(cid)),
                )
                .await
                {
                    Either::First(()) => {
                        return Err(ReadError::Cancelled {
                            telemetry: state.telemetry,
                        });
                    }
                    Either::Second(Ok(present)) => present,
                    Either::Second(Err(_)) => false,
                };
                if !already_present {
                    return Ok(());
                }
            }
        }
        // Track as unflushed BEFORE put_object so OP_HAS_OBJECT never claims
        // durability for an opportunistic volatile cache entry (ADR 0005).
        self.control_state.mark_unflushed(cid.clone());
        let put_result = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.store.put_object(cid, raw_bytes)),
        )
        .await
        {
            Either::First(()) => {
                return Err(ReadError::Cancelled {
                    telemetry: state.telemetry,
                });
            }
            Either::Second(res) => res,
        };
        match put_result {
            Ok(()) => {
                state.cached_any = true;
                state
                    .cache_reservations
                    .push(self.reserve_cache_cids_locked([cid.clone()]));
                Ok(())
            }
            Err(LocalStoreError::CapacityExceeded { .. }) => {
                self.control_state.unmark_unflushed(cid);
                Ok(())
            }
            Err(source) => {
                self.control_state.unmark_unflushed(cid);
                Err(ReadError::LocalStore {
                    cid: cid.clone(),
                    source,
                    telemetry: state.telemetry,
                })
            }
        }
    }

    pub(crate) async fn flush_cached_reads(
        &self,
        cid: &Cid,
        cancel: &ReadCancel,
        state: &ReadState,
    ) -> Result<(), ReadError> {
        if !(state.cached_any && self.config.cache_policy == CachePolicy::OpportunisticDurable) {
            return Ok(());
        }
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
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
                return Err(ReadError::Cancelled {
                    telemetry: state.telemetry,
                });
            }
            Either::Second(Ok(permit)) => permit,
        };
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        match select_biased(pin!(cancel.cancelled()), pin!(self.store.flush())).await {
            Either::First(()) => Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            }),
            Either::Second(Ok(())) => {
                self.control_state.clear_unflushed();
                Ok(())
            }
            Either::Second(Err(source)) => Err(ReadError::LocalStore {
                cid: cid.clone(),
                source,
                telemetry: state.telemetry,
            }),
        }
    }

    pub(crate) async fn resolve_raw_object(
        &self,
        cid: &Cid,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<RawSource, ReadError> {
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }

        // Pre-flight CID verifiability check: unknown hash algorithms or
        // policy-disallowed draft CIDs are unverifiable locally and remotely
        // (ADR 0002, ADR 0009).
        if let Err(source) = validate_cid_verifiable(cid, self.config.policy) {
            return Err(ReadError::Object {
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
                    return Err(ReadError::Cancelled {
                        telemetry: state.telemetry,
                    });
                }
                Either::Second(res) => res,
            };
        match local_lookup {
            Ok(raw_bytes) => {
                state.telemetry.local_hits = state.telemetry.local_hits.saturating_add(1);
                return Ok(RawSource::Local(raw_bytes));
            }
            Err(LocalStoreError::UnavailableLocally) => {}
            Err(source) => {
                return Err(ReadError::LocalStore {
                    cid: cid.clone(),
                    source,
                    telemetry: state.telemetry,
                });
            }
        }

        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }

        // 2. Build ordered list of eligible untainted known peers.
        let known = self.known_peers();
        if known.is_empty() {
            return Err(ReadError::UnavailableLocally {
                cid: cid.clone(),
                telemetry: state.telemetry,
            });
        }

        let candidates = self.order_candidate_peers(&known, &state.tainted_peers);
        if candidates.is_empty() {
            return Err(ReadError::FetchFailed {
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
                    return Err(ReadError::Cancelled {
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
                        return Ok(RawSource::Remote(raw_bytes));
                    }
                    Err(PeerClientError::Transport(TransportError::Cancelled)) => {
                        return Err(ReadError::Cancelled {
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
                                        return Err(ReadError::Cancelled {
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
                        return Err(ReadError::Object {
                            cid: cid.clone(),
                            source,
                            telemetry: state.telemetry,
                        });
                    }
                    Err(PeerClientError::UnknownEnvelopeVersion { version }) => {
                        return Err(ReadError::Object {
                            cid: cid.clone(),
                            source: ObjectError::UnknownEnvelopeVersion { version },
                            telemetry: state.telemetry,
                        });
                    }
                    Err(PeerClientError::InvalidEnvelope(source)) => {
                        return Err(ReadError::Object {
                            cid: cid.clone(),
                            source,
                            telemetry: state.telemetry,
                        });
                    }
                    Err(
                        err @ (PeerClientError::Transport(TransportError::Rejected)
                        | PeerClientError::IncompatibleResponseCap { .. }),
                    ) => {
                        return Err(ReadError::FetchFailed {
                            cid: cid.clone(),
                            last_error: err,
                            telemetry: state.telemetry,
                        });
                    }
                }
            }
        }

        if all_unreachable && state.tainted_peers.is_empty() {
            Err(ReadError::UnavailableLocally {
                cid: cid.clone(),
                telemetry: state.telemetry,
            })
        } else {
            Err(ReadError::FetchFailed {
                cid: cid.clone(),
                last_error: last_error
                    .or_else(|| state.last_taint_error.clone())
                    .unwrap_or(PeerClientError::Transport(TransportError::Unreachable)),
                telemetry: state.telemetry,
            })
        }
    }

    pub(crate) fn dedup_and_validate_objects(
        &self,
        objects: impl IntoIterator<Item = EncodedObject>,
    ) -> Result<Vec<EncodedObject>, ObjectError> {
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

    pub(crate) fn encode_with_mode<F>(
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
        let mut newly_inserted_objects: Vec<Cid> = Vec::new();
        let mut newly_added_pins: Vec<Cid> = Vec::new();
        let mut applied_metadata: Vec<AppliedMetadataMutation> = Vec::new();
        let mut written_cids: BTreeSet<Cid> = BTreeSet::new();

        for obj in objects {
            let cid = obj.cid();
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
            if let Err(err) = self.store.put_object(cid, Arc::from(obj.raw_bytes())).await {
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
        for obj in objects {
            if let Ok(env) =
                decode_envelope(obj.raw_bytes(), &self.config.bounds, self.config.policy)
            {
                link_entries.push((obj.cid().clone(), Arc::from(env.links())));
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

fn object_ref_conflict_error(verified_ref: &ObjectRef, conflicting_ref: &ObjectRef) -> ObjectError {
    match (verified_ref, conflicting_ref) {
        (ObjectRef::Public { .. }, ObjectRef::Keyed { .. }) => ObjectError::ReferenceCodecMismatch,
        (ObjectRef::Keyed { .. }, ObjectRef::Public { .. }) => ObjectError::MissingPermission,
        (ObjectRef::Keyed { .. }, ObjectRef::Keyed { .. }) => ObjectError::DecryptionFailed,
        (ObjectRef::Public { .. }, ObjectRef::Public { .. }) => {
            unreachable!("conflicting ObjectRefs for the same CID cannot both be Public")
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

pub(crate) fn map_local_decode_error(
    cid: &Cid,
    source: ObjectError,
    telemetry: ReadTelemetry,
) -> ReadError {
    match source {
        ObjectError::CidMismatch { expected, actual } => ReadError::LocalStore {
            cid: cid.clone(),
            source: LocalStoreError::CorruptLocalData(format!(
                "local object CID mismatch: expected {expected}, actual {actual}"
            )),
            telemetry,
        },
        other => ReadError::Object {
            cid: cid.clone(),
            source: other,
            telemetry,
        },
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
