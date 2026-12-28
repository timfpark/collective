//! Host configuration, injected capabilities, and public options, outcomes, and errors.

use std::fmt;
use std::sync::Arc;

use collective_object::{
    AccessEnvelope, Cid, CommitBounds, CoreFormat, DecodedObject, FormatPolicy, HistoryFormat,
    ObjectBounds, ObjectEnvelope, ObjectError, ObjectRef,
};
use collective_runtime::{Clock, DurationNs, RngSource, TaskGroup};
use collective_storage::{LocalStore, LocalStoreError};
use collective_transport::{DEFAULT_CALL_TIMEOUT, PeerId, PeerTransport};

use crate::peer::PeerClientError;
use crate::replication::ReplicationConfig;
use crate::shard_replication::ShardReplicationConfig;

use super::{PublishAccessEnvelope, normalize_known_peers};

/// Default maximum same-peer retries on transient
/// [`collective_transport::TransportError::TimedOut`] or
/// [`collective_transport::TransportError::Overloaded`] responses before failing over.
pub const DEFAULT_MAX_RETRIES_PER_PEER: u32 = 2;

/// Default base delay for deterministic exponential retry backoff (`50ms`).
pub const DEFAULT_RETRY_BACKOFF_BASE: DurationNs = DurationNs::from_millis(50);

/// Default maximum delay cap for deterministic retry backoff (`2s`).
pub const DEFAULT_RETRY_BACKOFF_MAX: DurationNs = DurationNs::from_secs(2);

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

/// Configuration for constructing a [`crate::Host`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostConfig {
    /// This host's logical peer identifier (automatically excluded from
    /// outbound peer lists so the host never dials itself).
    pub local_peer_id: PeerId,
    /// Initial configured remote peers known to this host.
    pub known_peers: Vec<PeerId>,
    /// Per-request deadline enforced on outbound `GetObject` calls.
    pub request_timeout: DurationNs,
    /// Maximum same-peer retries on transient [`collective_transport::TransportError::TimedOut`] or
    /// [`collective_transport::TransportError::Overloaded`] errors before failing over.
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
    /// Format for new commits and archive pages and the corresponding reader.
    /// Does not select a format for other entities or change the format policy.
    pub history_format: HistoryFormat,
    /// Format for new access envelopes and the corresponding reader.
    pub access_envelope_format: CoreFormat,
    /// Enabled policy layouts for local and peer chain verification.
    pub policy_record_format: CoreFormat,
    /// Format for new [`crate::DagNode`] values and reader support for DAG objects.
    pub dag_node_format: CoreFormat,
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
            history_format: HistoryFormat::Legacy,
            access_envelope_format: CoreFormat::Legacy,
            policy_record_format: CoreFormat::Legacy,
            dag_node_format: CoreFormat::Legacy,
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

    /// Opt into namespaced history while retaining original citations.
    /// Convenience writers use `format`; explicitly supplied commits and
    /// pages keep the layout selected at construction, including for signing.
    #[must_use]
    pub const fn with_history_format(mut self, format: HistoryFormat) -> Self {
        self.history_format = format;
        self
    }

    /// Opt into namespaced access envelopes independently of commit history.
    /// Explicitly supplied envelopes retain their original layout.
    #[must_use]
    pub const fn with_access_envelope_format(mut self, format: CoreFormat) -> Self {
        self.access_envelope_format = format;
        self
    }

    /// Opt into namespaced policy chains without changing history or access
    /// readers. Each chain retains the serialization of its verified genesis.
    #[must_use]
    pub const fn with_policy_record_format(mut self, format: CoreFormat) -> Self {
        self.policy_record_format = format;
        self
    }

    /// Opt into namespaced [`crate::DagNode`] writes and edits. DAG reads
    /// then accept either serialization; custom traversal callbacks must
    /// dispatch on the verified codec header. History, access envelopes and
    /// the opaque [`crate::Host::encode_object`] writer are unchanged.
    #[must_use]
    pub const fn with_dag_node_format(mut self, format: CoreFormat) -> Self {
        self.dag_node_format = format;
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

/// The five runtime-neutral capabilities injected into every [`crate::Host`]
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

/// Write-side encryption mode used by [`crate::Host::encode_object`] and
/// [`crate::Host::write_object`] (ADR 0009, ADR 0010).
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

/// Options controlling [`crate::Host::publish_dag`].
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

/// Durable result returned by [`crate::Host::write_object`] after
/// [`LocalStore::flush`] succeeds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedObject {
    /// Reference to the stored object ([`ObjectRef::Public`] or
    /// [`ObjectRef::Keyed`]).
    pub object_ref: ObjectRef,
    /// Raw stored byte length of the encoded object.
    pub bytes_written: u64,
}

/// Durable result returned by [`crate::Host::write_objects`] after
/// [`LocalStore::flush`] succeeds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedBatch {
    /// Number of distinct content-addressed objects written to [`LocalStore`].
    pub objects_written: usize,
    /// Total raw stored object bytes across all distinct written objects.
    pub bytes_written: u64,
}

/// Durable result returned by [`crate::Host::publish_dag`] after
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

/// Typed error returned by local [`crate::Host`] publish operations.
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

/// Telemetry recorded over a local-only or local-first fetch, read, or Merkle DAG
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
/// returned by [`crate::Host::fetch_object_bytes`] (Steps 1–2 only; payload section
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
/// [`crate::Host::read_object`] and [`crate::Host::read_object_via_envelope`] (ADR 0009 /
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
    /// [`AccessEnvelope`] when invoked via [`crate::Host::read_object_via_envelope`]).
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
/// [`crate::Host::resolve_access_envelope`] (ADR 0010).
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

/// Typed error returned by [`crate::Host::fetch_object_bytes`], [`crate::Host::read_object`],
/// [`crate::Host::resolve_access_envelope`], [`crate::Host::read_object_via_envelope`], and
/// [`crate::Host::fetch_dag_subtree_bytes`].
///
/// Any partial failure returns an error — never partial success credit
/// (ADR 0008) — while still preserving [`ReadTelemetry`] for accounting.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadError {
    /// Required object is not held in [`LocalStore`]. Remote fallback was
    /// disabled or no peers were configured or reachable. This never proves
    /// the object is missing from the DAG (ADR 0001).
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
    /// An optional archive route failed and no ordinary peer supplied the object.
    Recovery {
        cid: Cid,
        source: Box<crate::recovery::RecoveryFailure>,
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
    /// The read was cancelled by the caller or by [`crate::Host::shutdown`].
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
            | Self::Recovery { telemetry, .. }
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
            | Self::Recovery { cid, .. }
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
            Self::UnavailableLocally { cid, .. } => {
                write!(f, "object {cid} is unavailable locally")
            }
            Self::FetchFailed {
                cid, last_error, ..
            } => write!(
                f,
                "failed to fetch object {cid} from known peers: {last_error}"
            ),
            Self::Object { cid, source, .. } => write!(f, "invalid object {cid}: {source}"),
            Self::Recovery { cid, source, .. } => write!(f, "failed to recover {cid}: {source}"),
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
            Self::Recovery { source, .. } => Some(source),
            Self::Object { source, .. } => Some(source),
            Self::LocalStore { source, .. } => Some(source),
            Self::UnavailableLocally { .. } | Self::Cancelled { .. } => None,
        }
    }
}

/// Caller step decision returned on each verified DAG node during
/// [`crate::Host::resolve_dag_path`] and [`crate::Host::resolve_dag_path_via_envelope`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DagPathStep<T> {
    /// Continue traversal to the next required child [`ObjectRef`].
    Next(ObjectRef),
    /// Terminate traversal and return caller-decoded output `T`.
    Done(T),
}

/// Error returned by a caller-supplied node callback during
/// [`crate::Host::resolve_dag_path`] or [`crate::Host::traverse_dag_subtree`].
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
/// [`crate::Host::resolve_dag_path`] or [`crate::Host::resolve_dag_path_via_envelope`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DagPathOutcome<T> {
    /// Caller-produced output from the terminal [`DagPathStep::Done`] node.
    pub value: T,
    /// Ordered sequence of verified [`Cid`]s along the traversed path from
    /// root (`path_cids[0]`) to terminal node (inclusive).
    pub path_cids: Vec<Cid>,
    /// Verified [`AccessEnvelope`] CID when traversal started via
    /// [`crate::Host::resolve_dag_path_via_envelope`], or `None` otherwise.
    pub envelope_cid: Option<Cid>,
    /// Aggregate read telemetry across the entire traversal.
    pub telemetry: ReadTelemetry,
}

/// Verified outcome of a reader-level Merkle DAG subtree traversal via
/// [`crate::Host::traverse_dag_subtree`] or
/// [`crate::Host::traverse_dag_subtree_via_envelope`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DagSubtreeOutcome {
    /// Distinct verified [`Cid`]s visited during breadth-first traversal.
    pub visited_cids: Vec<Cid>,
    /// Verified [`AccessEnvelope`] CID when traversal started via
    /// [`crate::Host::traverse_dag_subtree_via_envelope`], or `None` otherwise.
    pub envelope_cid: Option<Cid>,
    /// Aggregate read telemetry across all visited objects.
    pub telemetry: ReadTelemetry,
}

/// Verified outcome of a blind, bare-[`Cid`] host-level subtree fetch via
/// [`crate::Host::fetch_dag_subtree_bytes`] (ADR 0003).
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
/// helpers ([`crate::Host::resolve_dag_path`], [`crate::Host::traverse_dag_subtree`], and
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
