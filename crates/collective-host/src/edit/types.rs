//! Generic schema-agnostic Merkle DAG edit specifications, codec trait,
//! options, diff accounting, outcome, and error types.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use collective_object::{
    Cid, CompressionCodec, DecodedObject, EncodedObject, ObjectError, ObjectRef, SerializationCodec,
};
use collective_storage::LocalStoreError;

use crate::host::{
    ObjectEncryption, PublishAccessEnvelope, PublishError, PublishedAccessEnvelope, ReadError,
    ReadTelemetry, RollbackFailure, StepError,
};

/// Canonical components needed by [`crate::Host`] to encode one Merkle DAG object
/// using its injected cryptographic randomness, [`collective_object::ObjectBounds`], and
/// [`collective_object::FormatPolicy`].
///
/// Its [`fmt::Debug`] implementation redacts [`Self::payload`] (which may
/// contain serialized [`ObjectRef::Keyed`] decryption capabilities prior to
/// encryption per ADR 0010), reporting only `payload_len`.
#[derive(Clone, PartialEq, Eq)]
pub struct EncodedNodeSpec {
    /// Canonically sorted, duplicate-free bare [`Cid`] visible links.
    pub links: Vec<Cid>,
    /// Opaque serialized entity payload bytes.
    pub payload: Vec<u8>,
    /// Layout of `payload`, independent of compression and encryption.
    pub serialization: SerializationCodec,
    /// Payload compression stage to apply.
    pub compression: CompressionCodec,
    /// Optional per-node encryption override (`None` inherits the edit's
    /// effective [`ObjectEncryption`]).
    pub encryption: Option<ObjectEncryption>,
}

impl fmt::Debug for EncodedNodeSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncodedNodeSpec")
            .field("links", &self.links)
            .field("payload_len", &self.payload.len())
            .field("serialization", &self.serialization)
            .field("compression", &self.compression)
            .field("encryption", &self.encryption)
            .finish()
    }
}

impl EncodedNodeSpec {
    /// Use the namespaced draft serialization, [`CompressionCodec::NONE`]
    /// and inherited encryption mode.
    #[must_use]
    pub fn new(links: Vec<Cid>, payload: Vec<u8>) -> Self {
        Self {
            links,
            payload,
            serialization: SerializationCodec::DRAFT_NAMESPACED_V1,
            compression: CompressionCodec::NONE,
            encryption: None,
        }
    }

    /// Declare the serialization used to produce the payload bytes.
    #[must_use]
    pub const fn with_serialization(mut self, serialization: SerializationCodec) -> Self {
        self.serialization = serialization;
        self
    }

    pub(super) fn matches(&self, decoded: &DecodedObject) -> bool {
        decoded.codec_header().serialization() == self.serialization
            && decoded.codec_header().compression() == self.compression
            && decoded.links() == self.links
            && decoded.entity_bytes() == self.payload
    }

    /// Override the payload [`CompressionCodec`].
    #[must_use]
    pub const fn with_compression(mut self, compression: CompressionCodec) -> Self {
        self.compression = compression;
        self
    }

    /// Override the [`ObjectEncryption`] mode for this node.
    #[must_use]
    pub const fn with_encryption(mut self, encryption: ObjectEncryption) -> Self {
        self.encryption = Some(encryption);
        self
    }
}

/// Schema-agnostic adapter allowing [`crate::Host::edit_dag`] to decode affected
/// ancestor nodes, navigate modified paths, update only changed child
/// [`ObjectRef`] entries while keeping all unchanged sibling references
/// verbatim, and re-encode modified ancestor nodes (ADR 0002, ADR 0003).
pub trait DagEditCodec<K> {
    /// Caller's decoded in-memory representation of an interior DAG node.
    type Node;
    /// Caller-defined application error (for example, encountering a leaf
    /// where an interior branch was expected).
    type Error;

    /// Decode a verified [`DecodedObject`] at `depth` (executing Step 6 link
    /// cross-checks) into an editable interior node.
    ///
    /// # Errors
    ///
    /// Return [`StepError::InvalidObject`] on Step 6 writer-fault decode or
    /// link-mismatch errors, or [`StepError::Application`] on caller-level
    /// navigation errors.
    fn decode_node(
        &mut self,
        depth: usize,
        node_ref: &ObjectRef,
        decoded: DecodedObject,
    ) -> Result<Self::Node, StepError<Self::Error>>;

    /// Look up the existing child [`ObjectRef`] for `key` inside `node`
    /// without inspecting or re-fetching untouched sibling children.
    fn child_ref<'a>(&self, node: &'a Self::Node, key: &K) -> Option<&'a ObjectRef>;

    /// Apply one modified child entry to `node` while leaving all untouched
    /// sibling [`ObjectRef`]s verbatim (`Some(r)` inserts/replaces `key`,
    /// `None` removes `key`).
    ///
    /// # Errors
    ///
    /// Returns caller error `Self::Error` if the mutation is invalid for
    /// `node`.
    fn set_child(
        &mut self,
        depth: usize,
        node: &mut Self::Node,
        key: K,
        new_ref: Option<ObjectRef>,
    ) -> Result<(), Self::Error>;

    /// Serialize an updated interior `node` at `depth` into its canonical
    /// visible `links`, opaque entity `payload`, serialization and compression.
    ///
    /// # Errors
    ///
    /// Return [`StepError::InvalidObject`] on object-level encoding/safety
    /// rejections (for example, an unencrypted branch carrying keyed child
    /// references) or [`StepError::Application`] on caller-level errors.
    fn encode_node(
        &mut self,
        depth: usize,
        node: &Self::Node,
    ) -> Result<EncodedNodeSpec, StepError<Self::Error>>;
}

/// Boxed transform callback used by [`DagMutation::Transform`].
pub type DagTransformFn<E> = Box<
    dyn FnOnce(
            Option<(&ObjectRef, &DecodedObject)>,
        ) -> Result<Option<EncodedNodeSpec>, StepError<E>>
        + Send,
>;

/// Target mutation applied at one path during [`crate::Host::edit_dag`].
pub enum DagMutation<E = ObjectError> {
    /// Replace or insert the target with an explicit [`ObjectRef`] plus any
    /// newly encoded [`EncodedObject`]s required for that replacement subtree.
    ReplaceRef {
        /// Target [`ObjectRef`] to install at this path.
        new_ref: ObjectRef,
        /// Newly encoded objects supporting `new_ref` (may be empty if
        /// `new_ref` already exists in `LocalStore`).
        new_objects: Vec<EncodedObject>,
    },
    /// Replace or insert the target with a newly encoded object built from
    /// [`EncodedNodeSpec`] using the host's injected crypto RNG (when keyed).
    PutSpec(EncodedNodeSpec),
    /// Transform the existing target object in place: reads and decodes the
    /// current target if present (`Some((old_ref, decoded))`) or passes `None`
    /// when inserting at a new key, returning `Some(spec)` to write/replace or
    /// `None` to remove the entry.
    Transform(DagTransformFn<E>),
    /// Remove the target entry from its parent interior node (rejected on the
    /// empty root path `[]`).
    Remove,
}

impl<E> fmt::Debug for DagMutation<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReplaceRef {
                new_ref,
                new_objects,
            } => f
                .debug_struct("ReplaceRef")
                .field("new_ref", new_ref)
                .field("new_objects_len", &new_objects.len())
                .finish(),
            Self::PutSpec(spec) => f.debug_tuple("PutSpec").field(spec).finish(),
            Self::Transform(_) => f.write_str("Transform(<fn>)"),
            Self::Remove => f.write_str("Remove"),
        }
    }
}

/// One path-targeted mutation passed to [`crate::Host::edit_dag`].
#[derive(Debug)]
pub struct DagPathEdit<K, E = ObjectError> {
    /// Ordered sequence of path keys from root (`depth = 0`) to target.
    /// An empty path targets the root itself.
    pub path: Vec<K>,
    /// Mutation to apply at `path`.
    pub mutation: DagMutation<E>,
}

impl<K, E> DagPathEdit<K, E> {
    /// Replace or insert `path` with `new_ref` and any supporting
    /// `new_objects`.
    #[must_use]
    pub fn replace_ref(
        path: impl IntoIterator<Item = K>,
        new_ref: ObjectRef,
        new_objects: Vec<EncodedObject>,
    ) -> Self {
        Self {
            path: path.into_iter().collect(),
            mutation: DagMutation::ReplaceRef {
                new_ref,
                new_objects,
            },
        }
    }

    /// Replace or insert `path` with a newly encoded object built from `spec`.
    #[must_use]
    pub fn put_spec(path: impl IntoIterator<Item = K>, spec: EncodedNodeSpec) -> Self {
        Self {
            path: path.into_iter().collect(),
            mutation: DagMutation::PutSpec(spec),
        }
    }

    /// Transform the object at `path` via callback `f`.
    #[must_use]
    pub fn transform<F>(path: impl IntoIterator<Item = K>, f: F) -> Self
    where
        F: FnOnce(
                Option<(&ObjectRef, &DecodedObject)>,
            ) -> Result<Option<EncodedNodeSpec>, StepError<E>>
            + Send
            + 'static,
    {
        Self {
            path: path.into_iter().collect(),
            mutation: DagMutation::Transform(Box::new(f)),
        }
    }

    /// Remove the child entry at `path` from its parent interior node.
    #[must_use]
    pub fn remove(path: impl IntoIterator<Item = K>) -> Self {
        Self {
            path: path.into_iter().collect(),
            mutation: DagMutation::Remove,
        }
    }
}

/// Options controlling [`crate::Host::edit_dag`], [`crate::Host::edit_dag_node`], and
/// [`crate::Host::edit_dag_nodes`].
#[derive(Clone, Debug, Default)]
pub struct EditOptions {
    /// Default encryption mode for newly written objects along the modified
    /// path. When `None`, inherits from the previous root `R1`
    /// ([`ObjectEncryption::Keyed`] if `R1.is_keyed()`,
    /// [`ObjectEncryption::Public`] otherwise).
    pub encryption: Option<ObjectEncryption>,
    /// Optional updated recipient-anonymous [`collective_object::AccessEnvelope`] (`E2`) wrapping
    /// the new keyed root `R2` (ADR 0010). Rejected if `R2` is not keyed.
    pub access_envelope: Option<PublishAccessEnvelope>,
    /// Optional override for pinning the new root `R2` (and any published
    /// `AccessEnvelope` `E2`). When `None`, inherits
    /// [`crate::HostConfig::pin_published_roots`].
    pub pin_roots: Option<bool>,
    /// When `false` (default), target mutations producing identical links,
    /// entity bytes, serialization, compression, and encryption mode reuse
    /// the existing [`ObjectRef`] so logical no-op edits fail cleanly with
    /// [`EditError::NoOpEdit`] even in [`ObjectEncryption::Keyed`] mode.
    ///
    /// Set to `true` to intentionally mint fresh random keys for an unchanged
    /// target node (ADR 0010 eager re-encryption).
    pub reencrypt_unchanged: bool,
    /// When `false` (default), edits read strictly from `LocalStore` (`0` peer
    /// bytes, returning `UnavailableLocally` if an affected ancestor is absent
    /// locally). Set to `true` to fall back to known peers for unretained
    /// ancestors.
    pub allow_remote_fetch: bool,
    /// Optional explicit complete membership set `Objects(R1)` for the
    /// previous edition root `R1` (for example, exported from
    /// [`crate::Host::edition_members`] or reachability metadata). Enables exact
    /// cross-branch deduplication (`EditDiff::Exact`) even on shard-local or
    /// remote-assisted hosts that do not retain untouched sibling subtrees.
    pub previous_root_members: Option<Arc<BTreeSet<Cid>>>,
    /// When `true`, reject the edit with
    /// [`EditError::IncompletePreviousEdition`] before mutating `LocalStore`
    /// if complete `Objects(R1)` membership cannot be established. When
    /// `false` (default), shard-local edits still succeed and return
    /// [`EditDiff::Uncertain`] rather than claiming an exact diff.
    pub require_exact_diff: bool,
}

impl EditOptions {
    /// Construct default [`EditOptions`] (offline-only, inherits root
    /// encryption and pinning policy, rejects logical no-ops).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            encryption: None,
            access_envelope: None,
            pin_roots: None,
            reencrypt_unchanged: false,
            allow_remote_fetch: false,
            previous_root_members: None,
            require_exact_diff: false,
        }
    }

    /// Explicitly override the default [`ObjectEncryption`] mode for newly
    /// created objects along the rewritten path.
    #[must_use]
    pub const fn with_encryption(mut self, encryption: ObjectEncryption) -> Self {
        self.encryption = Some(encryption);
        self
    }

    /// Publish an updated recipient-anonymous [`collective_object::AccessEnvelope`] (`E2`)
    /// wrapping the new keyed root `R2` (ADR 0010).
    #[must_use]
    pub fn with_access_envelope(mut self, envelope: PublishAccessEnvelope) -> Self {
        self.access_envelope = Some(envelope);
        self
    }

    /// Explicitly enable or disable pinning of the new root `R2` (and any
    /// published `AccessEnvelope` `E2`).
    #[must_use]
    pub const fn with_pin_roots(mut self, pin: bool) -> Self {
        self.pin_roots = Some(pin);
        self
    }

    /// Enable or disable eager re-encryption of target nodes whose plaintext
    /// and codec are unchanged (ADR 0010).
    #[must_use]
    pub const fn with_reencrypt_unchanged(mut self, reencrypt: bool) -> Self {
        self.reencrypt_unchanged = reencrypt;
        self
    }

    /// Enable or disable remote peer fallback when an affected ancestor node
    /// is not held locally.
    #[must_use]
    pub const fn with_allow_remote_fetch(mut self, allow: bool) -> Self {
        self.allow_remote_fetch = allow;
        self
    }

    /// Supply the verified complete `Objects(R1)` membership set for exact
    /// deduplication without scanning or fetching untouched sibling subtrees.
    #[must_use]
    pub fn with_previous_root_members(mut self, members: impl IntoIterator<Item = Cid>) -> Self {
        self.previous_root_members = Some(Arc::new(members.into_iter().collect()));
        self
    }

    /// Require exact `Objects(R2) \ Objects(R1)` membership accounting,
    /// failing closed with [`EditError::IncompletePreviousEdition`] before
    /// writing or pinning when complete `Objects(R1)` membership is unknown.
    #[must_use]
    pub const fn with_require_exact_diff(mut self, require: bool) -> Self {
        self.require_exact_diff = require;
        self
    }
}

/// Typed accounting of `Objects(R2) \ Objects(R1)` produced by
/// [`crate::Host::edit_dag`], [`crate::Host::edit_dag_node`], and [`crate::Host::edit_dag_nodes`]
/// (ADR 0008 Stage 2 Edit Cost).
///
/// Never presents an incomplete upper bound as an exact diff: when complete
/// `Objects(R1)` membership cannot be established (for example, on an
/// unindexed shard without [`EditOptions::previous_root_members`]), returns
/// [`Self::Uncertain`] (or fails closed with
/// [`EditError::IncompletePreviousEdition`] when
/// [`EditOptions::require_exact_diff`] is enabled).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EditDiff {
    /// Complete membership of `Objects(R1)` was established (or the new
    /// candidate set was empty), so `new_cids` and `new_bytes` are the exact
    /// set `Objects(R2) \ Objects(R1)` (excluding any outer `AccessEnvelope`).
    Exact {
        /// Exact canonically sorted changed DAG object CIDs.
        new_cids: Vec<Cid>,
        /// Exact total raw stored object bytes across `new_cids`.
        new_bytes: u64,
    },
    /// Complete membership of `Objects(R1)` could not be established without
    /// scanning unretained or unindexed subtrees of `R1`.
    ///
    /// Every CID in `candidate_new_cids` has verified raw bytes and complete
    /// subtree reachability, forming a sound upper bound on
    /// `Objects(R2) \ Objects(R1)`, but one or more entries may already belong
    /// to `R1` beneath `incomplete_at`.
    Uncertain {
        /// Verified upper-bound canonically sorted candidate new DAG CIDs.
        candidate_new_cids: Vec<Cid>,
        /// Verified total raw stored bytes across `candidate_new_cids`.
        candidate_new_bytes: u64,
        /// First unindexed or unretained `R1` CID (in deterministic BFS order)
        /// preventing exact cross-branch deduplication.
        incomplete_at: Cid,
    },
}

impl EditDiff {
    /// Return `true` if this diff is [`Self::Exact`].
    #[must_use]
    pub const fn is_exact(&self) -> bool {
        matches!(self, Self::Exact { .. })
    }

    /// Borrow exact `new_cids` if [`Self::Exact`], or `None` if uncertain.
    #[must_use]
    pub fn exact_new_cids(&self) -> Option<&[Cid]> {
        match self {
            Self::Exact { new_cids, .. } => Some(new_cids),
            Self::Uncertain { .. } => None,
        }
    }

    /// Return exact `new_bytes` if [`Self::Exact`], or `None` if uncertain.
    #[must_use]
    pub const fn exact_new_bytes(&self) -> Option<u64> {
        match self {
            Self::Exact { new_bytes, .. } => Some(*new_bytes),
            Self::Uncertain { .. } => None,
        }
    }

    /// Return exact `|Objects(R2) \ Objects(R1)|` if [`Self::Exact`], or
    /// `None` if uncertain.
    #[must_use]
    pub fn exact_changed_objects(&self) -> Option<usize> {
        self.exact_new_cids().map(<[Cid]>::len)
    }

    /// Borrow the verified CIDs (exact if [`Self::Exact`], or upper-bound
    /// candidates if [`Self::Uncertain`]).
    #[must_use]
    pub fn candidate_new_cids(&self) -> &[Cid] {
        match self {
            Self::Exact { new_cids, .. } => new_cids,
            Self::Uncertain {
                candidate_new_cids, ..
            } => candidate_new_cids,
        }
    }

    /// Return the verified byte sum (exact if [`Self::Exact`], or upper-bound
    /// candidate bytes if [`Self::Uncertain`]).
    #[must_use]
    pub const fn candidate_new_bytes(&self) -> u64 {
        match self {
            Self::Exact { new_bytes, .. } => *new_bytes,
            Self::Uncertain {
                candidate_new_bytes,
                ..
            } => *candidate_new_bytes,
        }
    }

    /// Return the first unindexed `R1` CID if [`Self::Uncertain`], or `None`
    /// if [`Self::Exact`].
    #[must_use]
    pub const fn incomplete_at(&self) -> Option<&Cid> {
        match self {
            Self::Exact { .. } => None,
            Self::Uncertain { incomplete_at, .. } => Some(incomplete_at),
        }
    }
}

/// Durable result returned by [`crate::Host::edit_dag`], [`crate::Host::edit_dag_node`], and
/// [`crate::Host::edit_dag_nodes`] after [`collective_storage::LocalStore::flush`]
/// succeeds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DagEditOutcome {
    /// Previous edition root reference (`R1`).
    pub previous_root_ref: ObjectRef,
    /// Newly published edition root reference (`R2`), guaranteed
    /// `R2.cid() != R1.cid()`.
    pub root_ref: ObjectRef,
    /// Optional updated recipient-anonymous [`collective_object::AccessEnvelope`] (`E2`) wrapping
    /// `R2` (ADR 0010).
    pub access_envelope: Option<PublishedAccessEnvelope>,
    /// Typed diff accounting for `Objects(R2) \ Objects(R1)` (excluding any
    /// outer `AccessEnvelope`).
    pub diff: EditDiff,
    /// Total distinct content-addressed objects written to `LocalStore` in
    /// this transaction (including any published `AccessEnvelope` `E2`).
    pub objects_written: usize,
    /// Total raw stored bytes across all `objects_written` (including `E2`).
    pub bytes_written: u64,
    /// Read telemetry accumulated while decoding affected ancestor and target
    /// objects (`remote_fetches == 0` and `bytes_fetched == 0` offline).
    pub read_telemetry: ReadTelemetry,
}

impl DagEditOutcome {
    /// Return `true` if [`Self::diff`] is [`EditDiff::Exact`].
    #[must_use]
    pub const fn has_exact_diff(&self) -> bool {
        self.diff.is_exact()
    }

    /// Borrow exact `new_cids` when [`Self::diff`] is [`EditDiff::Exact`].
    #[must_use]
    pub fn exact_new_cids(&self) -> Option<&[Cid]> {
        self.diff.exact_new_cids()
    }

    /// Return exact `new_bytes` when [`Self::diff`] is [`EditDiff::Exact`].
    #[must_use]
    pub const fn exact_new_bytes(&self) -> Option<u64> {
        self.diff.exact_new_bytes()
    }

    /// Return exact `|Objects(R2) \ Objects(R1)|` when [`Self::diff`] is
    /// [`EditDiff::Exact`].
    #[must_use]
    pub fn exact_changed_objects(&self) -> Option<usize> {
        self.diff.exact_changed_objects()
    }
}

/// Typed error returned by [`crate::Host::edit_dag`], [`crate::Host::edit_dag_node`], and
/// [`crate::Host::edit_dag_nodes`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EditError<E = ObjectError> {
    /// The host has been shut down and no longer accepts local edits.
    ShutDown,
    /// The edit produced zero change (`R2.cid() == R1.cid()`, or an empty edit
    /// batch), rejected per ADR 0008 Edit Cost rules without mutating
    /// `LocalStore`.
    NoOpEdit {
        /// Unchanged root [`Cid`] (`R1`).
        root_cid: Cid,
        /// Read telemetry accumulated before detecting the no-op.
        read_telemetry: ReadTelemetry,
    },
    /// Two or more edits in the same batch target the same path or one path is
    /// a strict prefix of another.
    ConflictingPaths,
    /// Caller attempted [`DagMutation::Remove`] on the empty root path `[]`.
    CannotRemoveRoot,
    /// Path descent or removal could not locate the requested child key in an
    /// interior ancestor at `depth`.
    MissingPathSegment {
        /// 0-based ancestor depth where the requested child was absent.
        depth: usize,
        /// Bare [`Cid`] of the ancestor node missing the requested child.
        cid: Cid,
        /// Read telemetry accumulated prior to failure.
        read_telemetry: ReadTelemetry,
    },
    /// Reading, decoding, or Step 6 validating an ancestor or target object
    /// failed (or was cancelled).
    Read {
        /// 0-based hop depth from the starting root node.
        depth: usize,
        /// Underlying [`ReadError`].
        source: ReadError,
    },
    /// Caller-supplied codec or transform callback returned an application
    /// error at `depth`.
    Callback {
        /// 0-based hop depth from the starting root node.
        depth: usize,
        /// Bare [`Cid`] of the node where the callback failed.
        cid: Cid,
        /// Caller-defined application error.
        error: E,
        /// Read telemetry accumulated up to this node.
        read_telemetry: ReadTelemetry,
    },
    /// Encoding or validating a newly created object or [`collective_object::AccessEnvelope`]
    /// failed.
    Object(ObjectError),
    /// A newly introduced link in `R2` references an object not supplied in
    /// the edit and absent from `LocalStore`, so its size and descendants
    /// cannot be verified; rejected before writing or pinning.
    UnavailableNewObject {
        /// Bare [`Cid`] of the missing newly referenced object.
        cid: Cid,
    },
    /// [`EditOptions::require_exact_diff`] was enabled, but complete
    /// membership of `Objects(R1)` could not be established without scanning
    /// unretained or unindexed subtrees; rejected before writing or pinning.
    IncompletePreviousEdition {
        /// First unindexed or unretained `R1` CID encountered.
        at: Cid,
    },
    /// Caller-supplied [`EditOptions::previous_root_members`] omitted `R1` or
    /// an observed ancestor/direct link of `R1`; rejected before writing or
    /// pinning.
    InvalidPreviousEditionMembers {
        /// Observed `R1` CID missing from the supplied membership set.
        missing_cid: Cid,
    },
    /// Persisting, pinning, or flushing newly created objects failed, and all
    /// volatile writes/pins were cleanly rolled back.
    LocalStore(LocalStoreError),
    /// Persisting, pinning, or flushing failed and one or more rollback
    /// cleanup steps also failed.
    IncompleteRollback {
        /// Original [`LocalStoreError`].
        source: LocalStoreError,
        /// Failed rollback cleanup steps.
        cleanup_errors: Vec<RollbackFailure>,
    },
    /// Automatic root tracking could not accept the root because the host's
    /// tracked-root table is already at capacity (`limit`).
    TrackedRootsFull {
        /// Bare root [`Cid`] that could not be tracked.
        root_cid: Cid,
        /// Enforced tracked-root capacity ceiling.
        limit: usize,
    },
}

impl<E> EditError<E> {
    /// Return `true` if this error is [`Self::NoOpEdit`].
    #[must_use]
    pub const fn is_no_op(&self) -> bool {
        matches!(self, Self::NoOpEdit { .. })
    }

    /// Return `true` if this error represents cancellation.
    #[must_use]
    pub const fn is_cancelled(&self) -> bool {
        matches!(self, Self::Read { source, .. } if source.is_cancelled())
    }

    /// Return `true` if rollback left partial writes or pins behind.
    #[must_use]
    pub const fn is_incomplete_rollback(&self) -> bool {
        matches!(self, Self::IncompleteRollback { .. })
    }

    /// Return accumulated [`ReadTelemetry`] when available.
    #[must_use]
    pub const fn read_telemetry(&self) -> Option<&ReadTelemetry> {
        match self {
            Self::NoOpEdit { read_telemetry, .. }
            | Self::MissingPathSegment { read_telemetry, .. }
            | Self::Callback { read_telemetry, .. } => Some(read_telemetry),
            Self::Read { source, .. } => Some(source.telemetry()),
            Self::ShutDown
            | Self::ConflictingPaths
            | Self::CannotRemoveRoot
            | Self::Object(_)
            | Self::UnavailableNewObject { .. }
            | Self::IncompletePreviousEdition { .. }
            | Self::InvalidPreviousEditionMembers { .. }
            | Self::LocalStore(_)
            | Self::IncompleteRollback { .. }
            | Self::TrackedRootsFull { .. } => None,
        }
    }
}

impl<E> From<PublishError> for EditError<E> {
    fn from(err: PublishError) -> Self {
        match err {
            PublishError::ShutDown => Self::ShutDown,
            PublishError::Object(e) => Self::Object(e),
            PublishError::LocalStore(e) => Self::LocalStore(e),
            PublishError::IncompleteRollback {
                source,
                cleanup_errors,
            } => Self::IncompleteRollback {
                source,
                cleanup_errors,
            },
            PublishError::TrackedRootsFull { root_cid, limit } => {
                Self::TrackedRootsFull { root_cid, limit }
            }
        }
    }
}

impl<E> From<ObjectError> for EditError<E> {
    fn from(err: ObjectError) -> Self {
        Self::Object(err)
    }
}

impl<E> From<LocalStoreError> for EditError<E> {
    fn from(err: LocalStoreError) -> Self {
        Self::LocalStore(err)
    }
}

impl<E: fmt::Display> fmt::Display for EditError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShutDown => f.write_str("cannot edit DAG: host is shut down"),
            Self::NoOpEdit { root_cid, .. } => {
                write!(f, "no-op DAG edit produced identical root CID {root_cid}")
            }
            Self::ConflictingPaths => {
                f.write_str("DAG edit batch contains duplicate or overlapping prefix paths")
            }
            Self::CannotRemoveRoot => f.write_str("cannot remove the DAG root at empty path"),
            Self::MissingPathSegment { depth, cid, .. } => {
                write!(f, "missing child key at DAG depth {depth} ({cid})")
            }
            Self::Read { depth, source } => {
                write!(f, "DAG edit read failed at depth {depth}: {source}")
            }
            Self::Callback {
                depth, cid, error, ..
            } => write!(
                f,
                "DAG edit callback failed at depth {depth} ({cid}): {error}"
            ),
            Self::Object(err) => write!(f, "DAG edit object error: {err}"),
            Self::UnavailableNewObject { cid } => write!(
                f,
                "cannot verify newly introduced DAG object {cid}: unavailable locally"
            ),
            Self::IncompletePreviousEdition { at } => write!(
                f,
                "cannot establish exact edit diff: previous edition subtree {at} is not indexed"
            ),
            Self::InvalidPreviousEditionMembers { missing_cid } => write!(
                f,
                "supplied previous edition membership set omits observed R1 object {missing_cid}"
            ),
            Self::LocalStore(err) => write!(f, "local store error while editing DAG: {err}"),
            Self::IncompleteRollback {
                source,
                cleanup_errors,
            } => write!(
                f,
                "local store error while editing DAG ({source}); rollback incomplete with {} cleanup failure(s)",
                cleanup_errors.len()
            ),
            Self::TrackedRootsFull { root_cid, limit } => write!(
                f,
                "cannot track edited root {root_cid}: tracked root table is full (limit {limit})"
            ),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for EditError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Read { source, .. } => Some(source),
            Self::Callback { error, .. } => Some(error),
            Self::Object(err) => Some(err),
            Self::LocalStore(err) | Self::IncompleteRollback { source: err, .. } => Some(err),
            Self::ShutDown
            | Self::NoOpEdit { .. }
            | Self::ConflictingPaths
            | Self::CannotRemoveRoot
            | Self::MissingPathSegment { .. }
            | Self::UnavailableNewObject { .. }
            | Self::IncompletePreviousEdition { .. }
            | Self::InvalidPreviousEditionMembers { .. }
            | Self::TrackedRootsFull { .. } => None,
        }
    }
}
