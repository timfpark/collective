//! Generic schema-agnostic Merkle DAG bottom-up path-rewrite edits, built-in
//! draft [`DagNode`] orchestration, and offline immutable [`Commit`] chaining
//! on [`Host`] (ADRs 0001, 0002, 0003, 0008, 0009, and 0010).
//!
//! All edit and commit operations stay strictly schema-agnostic (zero file,
//! directory, book, or page semantics):
//! - [`Host::edit_dag`] rewrites **only** the affected ancestor path(s) up to
//!   a new root `R2` for any caller-supplied [`DagEditCodec`], copying all
//!   unchanged sibling [`ObjectRef`] values verbatim without re-fetching or
//!   re-encoding them.
//! - [`Host::edit_dag_node`] and [`Host::edit_dag_nodes`] apply the same
//!   engine directly over canonical draft [`DagNode`] trees.
//! - No-op edits producing `R2.cid() == R1.cid()` are rejected with
//!   [`EditError::NoOpEdit`] before mutating [`collective_storage::LocalStore`]
//!   (ADR 0008).
//! - [`Host::commit_edition`] writes and flushes a minimal immutable [`Commit`]
//!   object 100% offline (`0` peer bytes) whose visible `links` contain solely
//!   `[root.cid()]`, keeping any optional historical `parent` commit mention
//!   strictly inside the payload (ADR 0003).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::pin::pin;
use std::sync::Arc;

use collective_object::{
    Cid, CompressionCodec, DecodedObject, EncodedObject, FormatPolicy, ObjectBounds, ObjectError,
    ObjectRef, decode_object_for_ref, verify_and_decode_envelope,
};
use collective_runtime::{CancellationToken, Either, select_biased};
use collective_storage::LocalStoreError;

use crate::dag::{
    Commit, DagNode, decode_commit_object, decode_dag_node_object, encode_commit_object,
    encode_dag_node, encode_dag_node_object,
};
use crate::host::{
    AccessGrantResolver, CachePolicy, DagPathOutcome, DagPathStep, DagTraversalError, Host,
    ObjectEncryption, PublishAccessEnvelope, PublishError, PublishedAccessEnvelope, RawSource,
    ReadCancel, ReadError, ReadState, ReadTelemetry, RollbackFailure, StepError, dedup_cids,
    map_local_decode_error, map_local_publish_decode_error, push_unique_object, sum_object_bytes,
};
use crate::peer::validate_cid_verifiable;

/// Canonical components needed by [`Host`] to encode one Merkle DAG object
/// using its injected cryptographic randomness, [`ObjectBounds`], and
/// [`FormatPolicy`].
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
            .field("compression", &self.compression)
            .field("encryption", &self.encryption)
            .finish()
    }
}

impl EncodedNodeSpec {
    /// Construct an [`EncodedNodeSpec`] with [`CompressionCodec::NONE`] and
    /// inherited encryption mode.
    #[must_use]
    pub fn new(links: Vec<Cid>, payload: Vec<u8>) -> Self {
        Self {
            links,
            payload,
            compression: CompressionCodec::NONE,
            encryption: None,
        }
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

/// Schema-agnostic adapter allowing [`Host::edit_dag`] to decode affected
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
    /// visible `links`, opaque entity `payload`, and [`CompressionCodec`].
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

/// Target mutation applied at one path during [`Host::edit_dag`].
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

/// One path-targeted mutation passed to [`Host::edit_dag`].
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

/// Options controlling [`Host::edit_dag`], [`Host::edit_dag_node`], and
/// [`Host::edit_dag_nodes`].
#[derive(Clone, Debug, Default)]
pub struct EditOptions {
    /// Default encryption mode for newly written objects along the modified
    /// path. When `None`, inherits from the previous root `R1`
    /// ([`ObjectEncryption::Keyed`] if `R1.is_keyed()`,
    /// [`ObjectEncryption::Public`] otherwise).
    pub encryption: Option<ObjectEncryption>,
    /// Optional updated recipient-anonymous [`AccessEnvelope`] (`E2`) wrapping
    /// the new keyed root `R2` (ADR 0010). Rejected if `R2` is not keyed.
    pub access_envelope: Option<PublishAccessEnvelope>,
    /// Optional override for pinning the new root `R2` (and any published
    /// `AccessEnvelope` `E2`). When `None`, inherits
    /// [`crate::HostConfig::pin_published_roots`].
    pub pin_roots: Option<bool>,
    /// When `false` (default), target mutations producing identical links,
    /// entity bytes, compression, and encryption mode reuse the existing
    /// [`ObjectRef`] so logical no-op edits fail cleanly with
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
    /// [`Host::edition_members`] or reachability metadata). Enables exact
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

    /// Publish an updated recipient-anonymous [`AccessEnvelope`] (`E2`)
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
/// [`Host::edit_dag`], [`Host::edit_dag_node`], and [`Host::edit_dag_nodes`]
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

/// Durable result returned by [`Host::edit_dag`], [`Host::edit_dag_node`], and
/// [`Host::edit_dag_nodes`] after [`collective_storage::LocalStore::flush`]
/// succeeds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DagEditOutcome {
    /// Previous edition root reference (`R1`).
    pub previous_root_ref: ObjectRef,
    /// Newly published edition root reference (`R2`), guaranteed
    /// `R2.cid() != R1.cid()`.
    pub root_ref: ObjectRef,
    /// Optional updated recipient-anonymous [`AccessEnvelope`] (`E2`) wrapping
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

/// Typed error returned by [`Host::edit_dag`], [`Host::edit_dag_node`], and
/// [`Host::edit_dag_nodes`].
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
    /// Encoding or validating a newly created object or [`AccessEnvelope`]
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

/// Navigation or node-kind error returned by [`DagNode`] path reads and edits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DagNodeNavError {
    /// Path expected an interior [`DagNode::Branch`] but reached a
    /// [`DagNode::Leaf`].
    UnexpectedLeaf,
    /// A leaf-only operation (such as [`DagNodeEdit::update_leaf`]) reached a
    /// [`DagNode::Branch`].
    UnexpectedBranch,
    /// Requested child key was absent from the [`DagNode::Branch`].
    MissingChild(Vec<u8>),
}

impl fmt::Display for DagNodeNavError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnexpectedLeaf => f.write_str("expected DagNode::Branch, found DagNode::Leaf"),
            Self::UnexpectedBranch => f.write_str("expected DagNode::Leaf, found DagNode::Branch"),
            Self::MissingChild(key) => {
                write!(
                    f,
                    "missing child key ({} byte(s)) in DagNode::Branch",
                    key.len()
                )
            }
        }
    }
}

impl std::error::Error for DagNodeNavError {}

/// Built-in [`DagEditCodec`] for canonical draft [`DagNode`] trees.
#[derive(Clone, Debug)]
pub struct DagNodeCodec {
    bounds: ObjectBounds,
    policy: FormatPolicy,
    branch_compression: CompressionCodec,
    encryption: ObjectEncryption,
}

impl DagNodeCodec {
    /// Construct a [`DagNodeCodec`] using `bounds`, `policy`,
    /// [`CompressionCodec::NONE`] for rewritten interior branches (ADR 0010),
    /// and effective `encryption`.
    #[must_use]
    pub const fn new(
        bounds: ObjectBounds,
        policy: FormatPolicy,
        encryption: ObjectEncryption,
    ) -> Self {
        Self {
            bounds,
            policy,
            branch_compression: CompressionCodec::NONE,
            encryption,
        }
    }

    /// Override the compression stage applied to rewritten interior branches.
    #[must_use]
    pub const fn with_branch_compression(mut self, compression: CompressionCodec) -> Self {
        self.branch_compression = compression;
        self
    }
}

impl DagEditCodec<Vec<u8>> for DagNodeCodec {
    type Node = BTreeMap<Vec<u8>, ObjectRef>;
    type Error = DagNodeNavError;

    fn decode_node(
        &mut self,
        _depth: usize,
        _node_ref: &ObjectRef,
        decoded: DecodedObject,
    ) -> Result<Self::Node, StepError<Self::Error>> {
        let node = decode_dag_node_object(&decoded, &self.bounds, self.policy)
            .map_err(StepError::InvalidObject)?;
        match node {
            DagNode::Branch(children) => Ok(children),
            DagNode::Leaf(_) => Err(StepError::Application(DagNodeNavError::UnexpectedLeaf)),
        }
    }

    fn child_ref<'a>(&self, node: &'a Self::Node, key: &Vec<u8>) -> Option<&'a ObjectRef> {
        node.get(key)
    }

    fn set_child(
        &mut self,
        _depth: usize,
        node: &mut Self::Node,
        key: Vec<u8>,
        new_ref: Option<ObjectRef>,
    ) -> Result<(), Self::Error> {
        match new_ref {
            Some(child_ref) => {
                node.insert(key, child_ref);
            }
            None => {
                node.remove(&key);
            }
        }
        Ok(())
    }

    fn encode_node(
        &mut self,
        _depth: usize,
        node: &Self::Node,
    ) -> Result<EncodedNodeSpec, StepError<Self::Error>> {
        if !self.policy.allows_draft() {
            return Err(StepError::InvalidObject(ObjectError::MalformedEncoding {
                detail: "draft DagNode entity rejected under durable format policy",
            }));
        }
        let dag_node = DagNode::Branch(node.clone());
        if self.encryption == ObjectEncryption::Public && dag_node.has_keyed_children() {
            return Err(StepError::InvalidObject(ObjectError::MalformedEncoding {
                detail: "unencrypted DagNode cannot carry keyed child ObjectRef capabilities",
            }));
        }
        let links = dag_node.required_links();
        let payload = encode_dag_node(&dag_node);
        Ok(EncodedNodeSpec::new(links, payload)
            .with_compression(self.branch_compression)
            .with_encryption(self.encryption))
    }
}

/// Boxed leaf-byte transformer used by [`DagNodeEditOp::UpdateLeaf`].
pub type LeafTransformFn = Box<dyn FnOnce(&[u8]) -> Vec<u8> + Send>;

/// Mutation operation applied to a target path in [`Host::edit_dag_node`] /
/// [`Host::edit_dag_nodes`].
pub enum DagNodeEditOp {
    /// Insert or replace a [`DagNode::Leaf`] with `data` and `compression`.
    SetLeaf {
        /// New opaque leaf bytes.
        data: Vec<u8>,
        /// Payload compression stage to apply.
        compression: CompressionCodec,
    },
    /// Insert or replace any [`DagNode`] (`Leaf` or `Branch`) with
    /// `compression`.
    SetNode {
        /// New canonical [`DagNode`].
        node: DagNode,
        /// Payload compression stage to apply.
        compression: CompressionCodec,
    },
    /// Replace or insert the target with an explicit [`ObjectRef`] and any
    /// newly encoded supporting objects.
    ReplaceRef {
        /// Replacement [`ObjectRef`].
        new_ref: ObjectRef,
        /// Newly encoded objects supporting `new_ref`.
        new_objects: Vec<EncodedObject>,
    },
    /// Read an existing [`DagNode::Leaf`], apply `transform` to its opaque
    /// bytes, and write the updated leaf with `compression`.
    UpdateLeaf {
        /// In-place leaf byte transformation function.
        transform: LeafTransformFn,
        /// Payload compression stage to apply.
        compression: CompressionCodec,
    },
    /// Remove the target child entry from its parent [`DagNode::Branch`].
    Remove,
}

impl fmt::Debug for DagNodeEditOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SetLeaf { data, compression } => f
                .debug_struct("SetLeaf")
                .field("data_len", &data.len())
                .field("compression", compression)
                .finish(),
            Self::SetNode { node, compression } => f
                .debug_struct("SetNode")
                .field("node", node)
                .field("compression", compression)
                .finish(),
            Self::ReplaceRef {
                new_ref,
                new_objects,
            } => f
                .debug_struct("ReplaceRef")
                .field("new_ref", new_ref)
                .field("new_objects_len", &new_objects.len())
                .finish(),
            Self::UpdateLeaf { compression, .. } => f
                .debug_struct("UpdateLeaf")
                .field("transform", &"<fn>")
                .field("compression", compression)
                .finish(),
            Self::Remove => f.write_str("Remove"),
        }
    }
}

/// Ergonomic path-targeted edit over canonical draft [`DagNode`] trees.
#[derive(Debug)]
pub struct DagNodeEdit {
    /// Ordered opaque byte keys from root to target (empty path targets root).
    pub path: Vec<Vec<u8>>,
    /// Operation to apply at `path`.
    pub op: DagNodeEditOp,
}

impl DagNodeEdit {
    /// Set (insert or replace) a [`DagNode::Leaf`] at `path` using
    /// [`CompressionCodec::NONE`].
    #[must_use]
    pub fn set_leaf<K, P>(path: P, data: impl Into<Vec<u8>>) -> Self
    where
        K: Into<Vec<u8>>,
        P: IntoIterator<Item = K>,
    {
        Self::set_leaf_compressed(path, data, CompressionCodec::NONE)
    }

    /// Set (insert or replace) a [`DagNode::Leaf`] at `path` with explicit
    /// `compression`.
    #[must_use]
    pub fn set_leaf_compressed<K, P>(
        path: P,
        data: impl Into<Vec<u8>>,
        compression: CompressionCodec,
    ) -> Self
    where
        K: Into<Vec<u8>>,
        P: IntoIterator<Item = K>,
    {
        Self {
            path: path.into_iter().map(Into::into).collect(),
            op: DagNodeEditOp::SetLeaf {
                data: data.into(),
                compression,
            },
        }
    }

    /// Set (insert or replace) an arbitrary [`DagNode`] at `path`.
    #[must_use]
    pub fn set_node<K, P>(path: P, node: DagNode) -> Self
    where
        K: Into<Vec<u8>>,
        P: IntoIterator<Item = K>,
    {
        Self {
            path: path.into_iter().map(Into::into).collect(),
            op: DagNodeEditOp::SetNode {
                node,
                compression: CompressionCodec::NONE,
            },
        }
    }

    /// Replace or insert `path` with an explicit [`ObjectRef`] and any
    /// supporting `new_objects`.
    #[must_use]
    pub fn replace_ref<K, P>(path: P, new_ref: ObjectRef, new_objects: Vec<EncodedObject>) -> Self
    where
        K: Into<Vec<u8>>,
        P: IntoIterator<Item = K>,
    {
        Self {
            path: path.into_iter().map(Into::into).collect(),
            op: DagNodeEditOp::ReplaceRef {
                new_ref,
                new_objects,
            },
        }
    }

    /// Transform an existing [`DagNode::Leaf`] at `path` in place using
    /// [`CompressionCodec::NONE`].
    #[must_use]
    pub fn update_leaf<K, P, F>(path: P, transform: F) -> Self
    where
        K: Into<Vec<u8>>,
        P: IntoIterator<Item = K>,
        F: FnOnce(&[u8]) -> Vec<u8> + Send + 'static,
    {
        Self::update_leaf_compressed(path, CompressionCodec::NONE, transform)
    }

    /// Transform an existing [`DagNode::Leaf`] at `path` in place with
    /// explicit `compression`.
    #[must_use]
    pub fn update_leaf_compressed<K, P, F>(
        path: P,
        compression: CompressionCodec,
        transform: F,
    ) -> Self
    where
        K: Into<Vec<u8>>,
        P: IntoIterator<Item = K>,
        F: FnOnce(&[u8]) -> Vec<u8> + Send + 'static,
    {
        Self {
            path: path.into_iter().map(Into::into).collect(),
            op: DagNodeEditOp::UpdateLeaf {
                transform: Box::new(transform),
                compression,
            },
        }
    }

    /// Remove the child entry at `path` from its parent [`DagNode::Branch`].
    #[must_use]
    pub fn remove<K, P>(path: P) -> Self
    where
        K: Into<Vec<u8>>,
        P: IntoIterator<Item = K>,
    {
        Self {
            path: path.into_iter().map(Into::into).collect(),
            op: DagNodeEditOp::Remove,
        }
    }
}

/// Verified and decoded [`DagNode`] outcome returned by [`Host::read_dag_node`]
/// and [`Host::read_dag_node_via_envelope`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DagNodeReadOutcome {
    /// Verified bare [`Cid`] of the `DagNode` object.
    pub cid: Cid,
    /// Validated [`DagNode`] entity (`Leaf` or `Branch`).
    pub node: DagNode,
    /// Verified [`AccessEnvelope`] CID when opened via an access envelope, or
    /// `None` otherwise.
    pub envelope_cid: Option<Cid>,
    /// Read telemetry accumulated while retrieving this node (and envelope).
    pub telemetry: ReadTelemetry,
}

/// Options controlling [`Host::commit_edition`].
#[derive(Clone, Debug, Default)]
pub struct CommitOptions {
    /// Encryption mode for the `Commit` object itself.
    ///
    /// When `None` (default), matches `root`: [`ObjectEncryption::Keyed`] for
    /// a keyed `root` (preventing plaintext key exposure per ADR 0010), and
    /// [`ObjectEncryption::Public`] for a public `root`. Requesting
    /// [`ObjectEncryption::Public`] for a keyed `root` is rejected.
    pub encryption: Option<ObjectEncryption>,
    /// Optional recipient-anonymous [`AccessEnvelope`] wrapping the published
    /// keyed commit [`ObjectRef`] (ADR 0010). Rejected if the commit is not
    /// keyed.
    pub access_envelope: Option<PublishAccessEnvelope>,
    /// Optional override for pinning the published commit CID (and any
    /// published `AccessEnvelope` CID). When `None`, inherits
    /// [`crate::HostConfig::pin_published_roots`].
    pub pin_roots: Option<bool>,
}

impl CommitOptions {
    /// Construct default [`CommitOptions`] (matches `root` encryption mode,
    /// no access envelope, inherits `pin_published_roots`).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            encryption: None,
            access_envelope: None,
            pin_roots: None,
        }
    }

    /// Override the commit object's [`ObjectEncryption`] mode.
    #[must_use]
    pub const fn with_encryption(mut self, encryption: ObjectEncryption) -> Self {
        self.encryption = Some(encryption);
        self
    }

    /// Attach a recipient-anonymous [`AccessEnvelope`] wrapping the keyed
    /// commit [`ObjectRef`].
    #[must_use]
    pub fn with_access_envelope(mut self, envelope: PublishAccessEnvelope) -> Self {
        self.access_envelope = Some(envelope);
        self
    }

    /// Explicitly enable or disable pinning of the published commit CID (and
    /// any published `AccessEnvelope` CID).
    #[must_use]
    pub const fn with_pin_roots(mut self, pin: bool) -> Self {
        self.pin_roots = Some(pin);
        self
    }
}

/// Durable result returned by [`Host::commit_edition`] after
/// [`collective_storage::LocalStore::flush`] succeeds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedCommit {
    /// Reference to the stored immutable [`Commit`] object
    /// ([`ObjectRef::Public`] or [`ObjectRef::Keyed`]).
    pub commit_ref: ObjectRef,
    /// Validated [`Commit`] entity (`parent` + `root`).
    pub commit: Commit,
    /// Optional published [`AccessEnvelope`] wrapping `commit_ref`.
    pub access_envelope: Option<PublishedAccessEnvelope>,
    /// Number of distinct objects written to `LocalStore` (`1`, or `2` with an
    /// `AccessEnvelope`).
    pub objects_written: usize,
    /// Total raw stored object bytes written to `LocalStore`.
    pub bytes_written: u64,
}

/// Verified and decoded [`Commit`] outcome returned by [`Host::read_commit`]
/// and [`Host::read_commit_via_envelope`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitReadOutcome {
    /// Verified bare [`Cid`] of the `Commit` object.
    pub cid: Cid,
    /// Validated [`Commit`] entity (`parent` + `root`).
    pub commit: Commit,
    /// Verified [`AccessEnvelope`] CID when opened via an access envelope, or
    /// `None` otherwise.
    pub envelope_cid: Option<Cid>,
    /// Read telemetry accumulated while retrieving this commit (and envelope).
    pub telemetry: ReadTelemetry,
}

enum EditTrieNode<K, E> {
    Target(DagMutation<E>),
    Interior(BTreeMap<K, EditTrieNode<K, E>>),
}

fn build_edit_trie<K: Ord, E>(
    edits: Vec<DagPathEdit<K, E>>,
) -> Result<EditTrieNode<K, E>, EditError<E>> {
    let mut root: Option<EditTrieNode<K, E>> = None;

    for edit in edits {
        if edit.path.is_empty() {
            if matches!(edit.mutation, DagMutation::Remove) {
                return Err(EditError::CannotRemoveRoot);
            }
            if root.is_some() {
                return Err(EditError::ConflictingPaths);
            }
            root = Some(EditTrieNode::Target(edit.mutation));
            continue;
        }

        let current_root = root.get_or_insert_with(|| EditTrieNode::Interior(BTreeMap::new()));
        let mut cursor = current_root;
        let mut segments = edit.path.into_iter().peekable();

        while let Some(seg) = segments.next() {
            let is_last = segments.peek().is_none();
            let children = match cursor {
                EditTrieNode::Interior(map) => map,
                EditTrieNode::Target(_) => return Err(EditError::ConflictingPaths),
            };

            if is_last {
                if children.contains_key(&seg) {
                    return Err(EditError::ConflictingPaths);
                }
                children.insert(seg, EditTrieNode::Target(edit.mutation));
                break;
            }

            if matches!(children.get(&seg), Some(EditTrieNode::Target(_))) {
                return Err(EditError::ConflictingPaths);
            }
            cursor = children
                .entry(seg)
                .or_insert_with(|| EditTrieNode::Interior(BTreeMap::new()));
        }
    }

    Ok(root.expect("caller checks edits is non-empty before building edit trie"))
}

struct AncestorFrame<K, N, E> {
    depth: usize,
    parent_key: Option<K>,
    old_ref: ObjectRef,
    node: N,
    remaining_children: VecDeque<(K, EditTrieNode<K, E>)>,
    changed_any: bool,
}

impl Host {
    /// Encode one canonical draft [`DagNode`] into a content-addressed
    /// [`EncodedObject`] and trusted [`ObjectRef`] using this host's injected
    /// cryptographic randomness, [`ObjectBounds`], and [`FormatPolicy`].
    ///
    /// Does not write to `LocalStore`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] on policy, key-exposure, compression, or bounds
    /// violations.
    pub fn encode_dag_node(
        &self,
        node: &DagNode,
        compression: CompressionCodec,
        encryption: ObjectEncryption,
    ) -> Result<(EncodedObject, ObjectRef), ObjectError> {
        self.encode_with_mode(encryption == ObjectEncryption::Keyed, |enc| {
            encode_dag_node_object(
                node,
                compression,
                enc,
                &self.config.bounds,
                self.config.policy,
            )
        })
    }

    /// Encode one minimal canonical draft [`Commit`] into a content-addressed
    /// [`EncodedObject`] and trusted [`ObjectRef`] whose visible `links` equal
    /// `[commit.root().cid()]` (strictly excluding `commit.parent()` per
    /// ADR 0003).
    ///
    /// Does not write to `LocalStore`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError`] on policy, key-exposure, or bounds violations.
    pub fn encode_commit(
        &self,
        commit: &Commit,
        encryption: ObjectEncryption,
    ) -> Result<(EncodedObject, ObjectRef), ObjectError> {
        self.encode_with_mode(encryption == ObjectEncryption::Keyed, |enc| {
            encode_commit_object(
                commit,
                CompressionCodec::NONE,
                enc,
                &self.config.bounds,
                self.config.policy,
            )
        })
    }

    /// Local-first verified [`DagNode`] read executing ADR 0009 / ADR 0010
    /// Steps 1–6 (validating visible links against [`DagNode::required_links`]
    /// before opportunistic caching).
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] on unavailability, peer exhaustion, Step 1–6
    /// validation failure, local storage error, or cancellation.
    pub async fn read_dag_node(
        &self,
        reference: &ObjectRef,
    ) -> Result<DagNodeReadOutcome, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.read_dag_node_inner(reference, None, &cancel, &mut ReadState::default())
            .await
    }

    /// Local-first verified [`DagNode`] read bound to both [`Host::shutdown`]
    /// and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as [`Self::read_dag_node`].
    pub async fn read_dag_node_with_cancel(
        &self,
        reference: &ObjectRef,
        caller_cancel: CancellationToken,
    ) -> Result<DagNodeReadOutcome, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.read_dag_node_inner(reference, None, &cancel, &mut ReadState::default())
            .await
    }

    /// Local-first verified [`DagNode`] read opened via an [`AccessEnvelope`]
    /// CID (ADR 0010).
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] on envelope or node failure, missing permission,
    /// local storage error, or cancellation.
    pub async fn read_dag_node_via_envelope(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
    ) -> Result<DagNodeReadOutcome, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        let mut state = ReadState::default();
        let (root_ref, _env) = self
            .fetch_and_unwrap_envelope(envelope_cid, resolver, &cancel, &mut state)
            .await?;
        self.read_dag_node_inner(&root_ref, Some(envelope_cid.clone()), &cancel, &mut state)
            .await
    }

    /// Local-first verified [`DagNode`] read via an [`AccessEnvelope`] CID
    /// bound to both [`Host::shutdown`] and an explicit caller
    /// [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as
    /// [`Self::read_dag_node_via_envelope`].
    pub async fn read_dag_node_via_envelope_with_cancel(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        caller_cancel: CancellationToken,
    ) -> Result<DagNodeReadOutcome, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        let mut state = ReadState::default();
        let (root_ref, _env) = self
            .fetch_and_unwrap_envelope(envelope_cid, resolver, &cancel, &mut state)
            .await?;
        self.read_dag_node_inner(&root_ref, Some(envelope_cid.clone()), &cancel, &mut state)
            .await
    }

    /// Resolve a sequence of opaque byte keys from a [`DagNode`] root to the
    /// verified target [`DagNode`] (`Leaf` or `Branch`).
    ///
    /// # Errors
    ///
    /// Returns [`DagTraversalError<DagNodeNavError>`] on read failure, writer
    /// fault, missing child, or unexpected leaf along an interior hop.
    pub async fn resolve_dag_node_path<K: AsRef<[u8]>>(
        &self,
        root: &ObjectRef,
        path: &[K],
    ) -> Result<DagPathOutcome<DagNode>, DagTraversalError<DagNodeNavError>> {
        let bounds = self.config.bounds;
        let policy = self.config.policy;
        self.resolve_dag_path(root, dag_node_path_step(path, bounds, policy))
            .await
    }

    /// Resolve a [`DagNode`] path bound to both [`Host::shutdown`] and an
    /// explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`DagTraversalError`] variants as
    /// [`Self::resolve_dag_node_path`].
    pub async fn resolve_dag_node_path_with_cancel<K: AsRef<[u8]>>(
        &self,
        root: &ObjectRef,
        path: &[K],
        caller_cancel: CancellationToken,
    ) -> Result<DagPathOutcome<DagNode>, DagTraversalError<DagNodeNavError>> {
        let bounds = self.config.bounds;
        let policy = self.config.policy;
        self.resolve_dag_path_with_cancel(
            root,
            caller_cancel,
            dag_node_path_step(path, bounds, policy),
        )
        .await
    }

    /// Resolve a [`DagNode`] path starting from an [`AccessEnvelope`] CID
    /// (ADR 0010).
    ///
    /// # Errors
    ///
    /// Returns [`DagTraversalError<DagNodeNavError>`] on envelope, read, or
    /// navigation failure.
    pub async fn resolve_dag_node_path_via_envelope<K: AsRef<[u8]>>(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        path: &[K],
    ) -> Result<DagPathOutcome<DagNode>, DagTraversalError<DagNodeNavError>> {
        let bounds = self.config.bounds;
        let policy = self.config.policy;
        self.resolve_dag_path_via_envelope(
            envelope_cid,
            resolver,
            dag_node_path_step(path, bounds, policy),
        )
        .await
    }

    /// Resolve a [`DagNode`] path via an [`AccessEnvelope`] CID bound to both
    /// [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`DagTraversalError`] variants as
    /// [`Self::resolve_dag_node_path_via_envelope`].
    pub async fn resolve_dag_node_path_via_envelope_with_cancel<K: AsRef<[u8]>>(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        path: &[K],
        caller_cancel: CancellationToken,
    ) -> Result<DagPathOutcome<DagNode>, DagTraversalError<DagNodeNavError>> {
        let bounds = self.config.bounds;
        let policy = self.config.policy;
        self.resolve_dag_path_via_envelope_with_cancel(
            envelope_cid,
            resolver,
            caller_cancel,
            dag_node_path_step(path, bounds, policy),
        )
        .await
    }

    /// Generic schema-agnostic bottom-up Merkle DAG path rewrite (`R1 -> R2`)
    /// (ADRs 0001, 0002, 0003, 0008, 0009, and 0010).
    ///
    /// Applies one or more non-overlapping path mutations in a single merged
    /// pass:
    /// - reads **only** the affected ancestor nodes (strictly from
    ///   `LocalStore` by default; `0` peer bytes offline),
    /// - rewrites **only** the affected ancestor path(s) up to a new root
    ///   `R2`, copying all unchanged sibling [`ObjectRef`] values verbatim
    ///   without re-fetching or re-encoding them,
    /// - uses fresh random keys and nonces for newly written objects in
    ///   [`ObjectEncryption::Keyed`] mode while preserving existing
    ///   [`ObjectRef::Keyed`] capabilities for unchanged siblings (ADR 0010
    ///   lazy revocation),
    /// - rejects no-op edits where `R2.cid() == R1.cid()` (ADR 0008) before
    ///   mutating `LocalStore`,
    /// - optionally wraps a keyed `R2` in an updated recipient-anonymous
    ///   [`AccessEnvelope`] `E2`,
    /// - writes all newly created objects to `LocalStore`, pins `R2` (and `E2`)
    ///   if configured, calls `LocalStore::flush()` atomically with rollback
    ///   on failure, and returns the exact changed-object set
    ///   (`|Objects(R2) \ Objects(R1)|`, `new_cids`, `new_bytes`).
    ///
    /// Per ADR 0013, this operation is a **strictly local save**: it never
    /// reserves a tracked-root slot, never adds `R2` or `E2` to
    /// `tracked_roots` / `OP_LIST_ROOTS`, and never advances a mutable head.
    /// Use explicit publication ([`Self::publish_dag`],
    /// [`Self::publish_access_envelope`], or [`Self::track_root`] /
    /// [`Self::announce_root`] after flush) to make only the intended outer
    /// root discoverable through replication.
    ///
    /// # Errors
    ///
    /// Returns [`EditError`] on shutdown, empty/no-op edit, conflicting paths,
    /// missing path segments, read/decode/callback failures, bounds/policy
    /// violations, or storage failures.
    pub async fn edit_dag<K, C>(
        &self,
        root_ref: &ObjectRef,
        edits: Vec<DagPathEdit<K, C::Error>>,
        codec: &mut C,
        options: &EditOptions,
    ) -> Result<DagEditOutcome, EditError<C::Error>>
    where
        K: Ord + Clone + fmt::Debug,
        C: DagEditCodec<K>,
    {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.edit_dag_inner(root_ref, edits, codec, options, &cancel)
            .await
    }

    /// Generic schema-agnostic bottom-up Merkle DAG path rewrite bound to both
    /// [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`EditError`] variants as [`Self::edit_dag`].
    pub async fn edit_dag_with_cancel<K, C>(
        &self,
        root_ref: &ObjectRef,
        edits: Vec<DagPathEdit<K, C::Error>>,
        codec: &mut C,
        options: &EditOptions,
        caller_cancel: CancellationToken,
    ) -> Result<DagEditOutcome, EditError<C::Error>>
    where
        K: Ord + Clone + fmt::Debug,
        C: DagEditCodec<K>,
    {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.edit_dag_inner(root_ref, edits, codec, options, &cancel)
            .await
    }

    /// Convenience single-edit wrapper over [`Self::edit_dag_nodes`] for
    /// canonical draft [`DagNode`] trees.
    ///
    /// # Errors
    ///
    /// Returns [`EditError<DagNodeNavError>`] on any edit, validation, or
    /// storage failure.
    pub async fn edit_dag_node(
        &self,
        root_ref: &ObjectRef,
        edit: DagNodeEdit,
        options: &EditOptions,
    ) -> Result<DagEditOutcome, EditError<DagNodeNavError>> {
        self.edit_dag_nodes(root_ref, vec![edit], options).await
    }

    /// Convenience single-edit wrapper over [`Self::edit_dag_nodes_with_cancel`]
    /// for canonical draft [`DagNode`] trees.
    ///
    /// # Errors
    ///
    /// Returns [`EditError<DagNodeNavError>`] on any edit, validation, or
    /// storage failure.
    pub async fn edit_dag_node_with_cancel(
        &self,
        root_ref: &ObjectRef,
        edit: DagNodeEdit,
        options: &EditOptions,
        caller_cancel: CancellationToken,
    ) -> Result<DagEditOutcome, EditError<DagNodeNavError>> {
        self.edit_dag_nodes_with_cancel(root_ref, vec![edit], options, caller_cancel)
            .await
    }

    /// Apply one or more path-targeted [`DagNodeEdit`] mutations to a
    /// canonical draft [`DagNode`] Merkle DAG (`R1 -> R2`) in a single merged
    /// bottom-up rewrite pass.
    ///
    /// # Errors
    ///
    /// Returns [`EditError<DagNodeNavError>`] on shutdown, no-op edit,
    /// conflicting paths, missing keys, leaf/branch kind mismatch, bounds or
    /// key-exposure violations, or storage failures.
    pub async fn edit_dag_nodes(
        &self,
        root_ref: &ObjectRef,
        edits: Vec<DagNodeEdit>,
        options: &EditOptions,
    ) -> Result<DagEditOutcome, EditError<DagNodeNavError>> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.edit_dag_nodes_inner(root_ref, edits, options, &cancel)
            .await
    }

    /// Apply one or more [`DagNodeEdit`] mutations bound to both
    /// [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`EditError<DagNodeNavError>`] variants as
    /// [`Self::edit_dag_nodes`].
    pub async fn edit_dag_nodes_with_cancel(
        &self,
        root_ref: &ObjectRef,
        edits: Vec<DagNodeEdit>,
        options: &EditOptions,
        caller_cancel: CancellationToken,
    ) -> Result<DagEditOutcome, EditError<DagNodeNavError>> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.edit_dag_nodes_inner(root_ref, edits, options, &cancel)
            .await
    }

    /// Local-first offline immutable commit save (`0` peer bytes): verifies
    /// that `root` exists locally in `LocalStore` and decodes cleanly under
    /// `root`, encodes a canonical draft [`Commit`] linking `root` (keeping
    /// any optional historical `parent` commit CID strictly outside visible
    /// `links` per ADR 0003), optionally wraps a keyed commit in a
    /// recipient-anonymous [`AccessEnvelope`], writes and optionally pins the
    /// commit in `LocalStore`, and calls `LocalStore::flush()` atomically with
    /// rollback on failure.
    ///
    /// Per ADR 0013, saving a commit locally is **distinct from publication**:
    /// this method never reserves a tracked-root slot, never adds the commit
    /// or its access envelope to `tracked_roots` / `OP_LIST_ROOTS`, and never
    /// advances a mutable head. Explicitly publish the flushed commit (or its
    /// outer access envelope) via [`Self::publish_dag`],
    /// [`Self::publish_access_envelope`], or [`Self::track_root`] /
    /// [`Self::announce_root`] when ready to advertise it to peers.
    ///
    /// # Errors
    ///
    /// - [`PublishError::ShutDown`] if the host has been shut down.
    /// - [`PublishError::Object`] on unverifiable `root`, policy/bounds
    ///   violation, public commit wrapping a keyed `root`, or access-envelope
    ///   misconfiguration.
    /// - [`PublishError::LocalStore`] / [`PublishError::IncompleteRollback`]
    ///   if `root` is absent/corrupt locally or persisting/flushing fails.
    pub async fn commit_edition(
        &self,
        parent: Option<Cid>,
        root: ObjectRef,
        options: &CommitOptions,
    ) -> Result<PublishedCommit, PublishError> {
        if self.is_shut_down() {
            return Err(PublishError::ShutDown);
        }
        validate_cid_verifiable(root.cid(), self.config.policy)?;

        let encryption = options.encryption.unwrap_or(if root.is_keyed() {
            ObjectEncryption::Keyed
        } else {
            ObjectEncryption::Public
        });
        if root.is_keyed() && encryption == ObjectEncryption::Public {
            return Err(PublishError::Object(ObjectError::MalformedEncoding {
                detail: "unencrypted Commit cannot carry a keyed root ObjectRef",
            }));
        }

        let commit = Commit::new(parent, root);

        // Coordinate local root lookup, encoding, pinning, and flushing under
        // the write gate so concurrent rollbacks or retirements cannot race
        // with committing an edition root (100% offline, 0 peer bytes).
        let _write_permit = self.acquire_storage_write_permit().await?;
        let host_cancel = self.tasks.cancellation_token();
        let existing_root_bytes = match select_biased(
            pin!(host_cancel.cancelled()),
            pin!(self.store.get_object(commit.root().cid())),
        )
        .await
        {
            Either::First(()) => return Err(PublishError::ShutDown),
            Either::Second(res) => res?,
        };
        decode_object_for_ref(
            commit.root(),
            &existing_root_bytes,
            &self.config.bounds,
            self.config.policy,
        )
        .map_err(map_local_publish_decode_error)?;

        let (encoded_commit, commit_ref) = self.encode_commit(&commit, encryption)?;
        let mut objects = vec![encoded_commit];
        let mut seen: BTreeSet<Cid> = [commit_ref.cid().clone()].into_iter().collect();

        let published_envelope = match &options.access_envelope {
            None => None,
            Some(spec) => {
                let (encoded_env, published_env) =
                    self.encode_access_envelope(&commit_ref, spec)?;
                push_unique_object(&mut objects, &mut seen, encoded_env);
                Some(published_env)
            }
        };

        let pin_roots = options.pin_roots.unwrap_or(self.config.pin_published_roots);
        let mut roots_to_pin = Vec::new();
        if pin_roots {
            roots_to_pin.push(commit_ref.cid().clone());
            if let Some(env) = &published_envelope {
                roots_to_pin.push(env.cid.clone());
            }
        }
        let roots_to_pin = dedup_cids(roots_to_pin);

        let objects_written = objects.len();
        let bytes_written = sum_object_bytes(&objects);
        self.write_pin_and_flush_locked(&objects, &roots_to_pin)
            .await?;

        Ok(PublishedCommit {
            commit_ref,
            commit,
            access_envelope: published_envelope,
            objects_written,
            bytes_written,
        })
    }

    /// Local-first verified [`Commit`] read executing ADR 0009 / ADR 0010
    /// Steps 1–6 (verifying visible `links == [commit.root().cid()]` before
    /// opportunistic caching).
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] on unavailability, peer exhaustion, Step 1–6
    /// validation failure (including `LinkMismatch` if `parent` leaked into
    /// visible `links`), local storage error, or cancellation.
    pub async fn read_commit(&self, reference: &ObjectRef) -> Result<CommitReadOutcome, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.read_commit_inner(reference, None, &cancel, &mut ReadState::default())
            .await
    }

    /// Local-first verified [`Commit`] read bound to both [`Host::shutdown`]
    /// and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as [`Self::read_commit`].
    pub async fn read_commit_with_cancel(
        &self,
        reference: &ObjectRef,
        caller_cancel: CancellationToken,
    ) -> Result<CommitReadOutcome, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.read_commit_inner(reference, None, &cancel, &mut ReadState::default())
            .await
    }

    /// Local-first verified [`Commit`] read opened via an [`AccessEnvelope`]
    /// CID (ADR 0010).
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] on envelope or commit failure, missing
    /// permission, local storage error, or cancellation.
    pub async fn read_commit_via_envelope(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
    ) -> Result<CommitReadOutcome, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        let mut state = ReadState::default();
        let (commit_ref, _env) = self
            .fetch_and_unwrap_envelope(envelope_cid, resolver, &cancel, &mut state)
            .await?;
        self.read_commit_inner(&commit_ref, Some(envelope_cid.clone()), &cancel, &mut state)
            .await
    }

    /// Local-first verified [`Commit`] read via an [`AccessEnvelope`] CID
    /// bound to both [`Host::shutdown`] and an explicit caller
    /// [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as
    /// [`Self::read_commit_via_envelope`].
    pub async fn read_commit_via_envelope_with_cancel(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        caller_cancel: CancellationToken,
    ) -> Result<CommitReadOutcome, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        let mut state = ReadState::default();
        let (commit_ref, _env) = self
            .fetch_and_unwrap_envelope(envelope_cid, resolver, &cancel, &mut state)
            .await?;
        self.read_commit_inner(&commit_ref, Some(envelope_cid.clone()), &cancel, &mut state)
            .await
    }

    // -----------------------------------------------------------------------
    // Internal edit, DagNode read, and Commit read helpers
    // -----------------------------------------------------------------------

    async fn read_dag_node_inner(
        &self,
        reference: &ObjectRef,
        envelope_cid: Option<Cid>,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<DagNodeReadOutcome, ReadError> {
        let bounds = self.config.bounds;
        let policy = self.config.policy;
        let mut step = |_depth: usize, _ref: &ObjectRef, decoded: DecodedObject| {
            decode_dag_node_object(&decoded, &bounds, policy)
                .map_err(StepError::<std::convert::Infallible>::InvalidObject)
        };
        let node = match self
            .resolve_and_run_step(0, reference, cancel, state, &mut step)
            .await
        {
            Ok(node) => node,
            Err(
                DagTraversalError::Read { source, .. } | DagTraversalError::AccessEnvelope(source),
            ) => {
                return Err(source);
            }
            Err(DagTraversalError::Callback { error, .. }) => match error {},
        };
        self.flush_cached_reads(reference.cid(), cancel, state)
            .await?;
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        Ok(DagNodeReadOutcome {
            cid: reference.cid().clone(),
            node,
            envelope_cid,
            telemetry: state.telemetry,
        })
    }

    async fn read_commit_inner(
        &self,
        reference: &ObjectRef,
        envelope_cid: Option<Cid>,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<CommitReadOutcome, ReadError> {
        let bounds = self.config.bounds;
        let policy = self.config.policy;
        let mut step = |_depth: usize, _ref: &ObjectRef, decoded: DecodedObject| {
            decode_commit_object(&decoded, &bounds, policy)
                .map_err(StepError::<std::convert::Infallible>::InvalidObject)
        };
        let commit = match self
            .resolve_and_run_step(0, reference, cancel, state, &mut step)
            .await
        {
            Ok(commit) => commit,
            Err(
                DagTraversalError::Read { source, .. } | DagTraversalError::AccessEnvelope(source),
            ) => {
                return Err(source);
            }
            Err(DagTraversalError::Callback { error, .. }) => match error {},
        };
        self.flush_cached_reads(reference.cid(), cancel, state)
            .await?;
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        Ok(CommitReadOutcome {
            cid: reference.cid().clone(),
            commit,
            envelope_cid,
            telemetry: state.telemetry,
        })
    }

    async fn edit_dag_nodes_inner(
        &self,
        root_ref: &ObjectRef,
        edits: Vec<DagNodeEdit>,
        options: &EditOptions,
        cancel: &ReadCancel,
    ) -> Result<DagEditOutcome, EditError<DagNodeNavError>> {
        if self.is_shut_down() {
            return Err(EditError::ShutDown);
        }
        let default_encryption = options.encryption.unwrap_or(if root_ref.is_keyed() {
            ObjectEncryption::Keyed
        } else {
            ObjectEncryption::Public
        });
        let bounds = self.config.bounds;
        let policy = self.config.policy;

        let mut path_edits = Vec::with_capacity(edits.len());
        for edit in edits {
            let path = edit.path;
            let mutation = match edit.op {
                DagNodeEditOp::SetLeaf { data, compression } => {
                    if !policy.allows_draft() {
                        return Err(EditError::Object(ObjectError::MalformedEncoding {
                            detail: "draft DagNode entity rejected under durable format policy",
                        }));
                    }
                    let node = DagNode::Leaf(data);
                    let spec = EncodedNodeSpec::new(Vec::new(), encode_dag_node(&node))
                        .with_compression(compression);
                    DagMutation::PutSpec(spec)
                }
                DagNodeEditOp::SetNode { node, compression } => {
                    if !policy.allows_draft() {
                        return Err(EditError::Object(ObjectError::MalformedEncoding {
                            detail: "draft DagNode entity rejected under durable format policy",
                        }));
                    }
                    if default_encryption == ObjectEncryption::Public && node.has_keyed_children() {
                        return Err(EditError::Object(ObjectError::MalformedEncoding {
                            detail: "unencrypted DagNode cannot carry keyed child ObjectRef capabilities",
                        }));
                    }
                    let spec = EncodedNodeSpec::new(node.required_links(), encode_dag_node(&node))
                        .with_compression(compression);
                    DagMutation::PutSpec(spec)
                }
                DagNodeEditOp::ReplaceRef {
                    new_ref,
                    new_objects,
                } => DagMutation::ReplaceRef {
                    new_ref,
                    new_objects,
                },
                DagNodeEditOp::UpdateLeaf {
                    transform,
                    compression,
                } => {
                    let missing_key = path.last().cloned().unwrap_or_default();
                    DagMutation::Transform(Box::new(move |existing| {
                        let Some((_old_ref, decoded)) = existing else {
                            return Err(StepError::Application(DagNodeNavError::MissingChild(
                                missing_key,
                            )));
                        };
                        let node = decode_dag_node_object(decoded, &bounds, policy)
                            .map_err(StepError::InvalidObject)?;
                        let DagNode::Leaf(old_bytes) = node else {
                            return Err(StepError::Application(DagNodeNavError::UnexpectedBranch));
                        };
                        let updated = DagNode::Leaf(transform(&old_bytes));
                        Ok(Some(
                            EncodedNodeSpec::new(Vec::new(), encode_dag_node(&updated))
                                .with_compression(compression),
                        ))
                    }))
                }
                DagNodeEditOp::Remove => DagMutation::Remove,
            };
            path_edits.push(DagPathEdit { path, mutation });
        }

        let mut codec = DagNodeCodec::new(bounds, policy, default_encryption);
        self.edit_dag_inner(root_ref, path_edits, &mut codec, options, cancel)
            .await
    }

    async fn edit_dag_inner<K, C>(
        &self,
        root_ref: &ObjectRef,
        edits: Vec<DagPathEdit<K, C::Error>>,
        codec: &mut C,
        options: &EditOptions,
        cancel: &ReadCancel,
    ) -> Result<DagEditOutcome, EditError<C::Error>>
    where
        K: Ord + Clone + fmt::Debug,
        C: DagEditCodec<K>,
    {
        if self.is_shut_down() {
            return Err(EditError::ShutDown);
        }
        validate_cid_verifiable(root_ref.cid(), self.config.policy)?;

        let mut state = ReadState::default();
        if edits.is_empty() {
            return Err(EditError::NoOpEdit {
                root_cid: root_ref.cid().clone(),
                read_telemetry: state.telemetry,
            });
        }

        let trie = build_edit_trie(edits)?;
        let default_encryption = options.encryption.unwrap_or(if root_ref.is_keyed() {
            ObjectEncryption::Keyed
        } else {
            ObjectEncryption::Public
        });

        // For offline edits (the default), serialize reading R1 together with
        // writing R2 under the storage write gate so concurrent failing
        // publishes (rollbacks) or retirements cannot invalidate R1 or delete
        // copied sibling objects mid-edit. (Remote-fetching edits cannot hold
        // the gate during network reads because `cache_remote_arc` acquires it.)
        let held_write_permit = if !options.allow_remote_fetch {
            Some(
                self.acquire_edit_write_permit(cancel, state.telemetry)
                    .await?,
            )
        } else {
            None
        };

        let mut pending_objects: Vec<EncodedObject> = Vec::new();
        let mut pending_cids: BTreeSet<Cid> = BTreeSet::new();
        let mut replacement_support: BTreeMap<Cid, BTreeSet<Cid>> = BTreeMap::new();
        let mut external_refs_to_verify: Vec<ObjectRef> = Vec::new();
        let mut observed_r1_links: BTreeMap<Cid, Vec<Cid>> = BTreeMap::new();
        let mut staged_remote = StagedRemoteObjects::default();

        let new_root_ref = match trie {
            EditTrieNode::Target(mutation) => match self
                .apply_target_mutation(
                    0,
                    root_ref.cid(),
                    Some(root_ref),
                    mutation,
                    default_encryption,
                    options,
                    cancel,
                    &mut state,
                    &mut pending_objects,
                    &mut pending_cids,
                    &mut replacement_support,
                    &mut external_refs_to_verify,
                    &mut observed_r1_links,
                    &mut staged_remote,
                )
                .await?
            {
                TargetOutcome::Unchanged => root_ref.clone(),
                TargetOutcome::Updated(r) => r,
                TargetOutcome::Removed => return Err(EditError::CannotRemoveRoot),
            },
            EditTrieNode::Interior(root_children) => {
                let root_node = self
                    .decode_edit_ancestor(
                        0,
                        root_ref,
                        codec,
                        options,
                        cancel,
                        &mut state,
                        &mut observed_r1_links,
                        &mut staged_remote,
                    )
                    .await?;
                let mut active_cids: BTreeSet<Cid> = [root_ref.cid().clone()].into_iter().collect();
                let mut stack: Vec<AncestorFrame<K, C::Node, C::Error>> = vec![AncestorFrame {
                    depth: 0,
                    parent_key: None,
                    old_ref: root_ref.clone(),
                    node: root_node,
                    remaining_children: root_children.into_iter().collect(),
                    changed_any: false,
                }];

                loop {
                    let next_child = stack
                        .last_mut()
                        .expect("ancestor stack is non-empty")
                        .remaining_children
                        .pop_front();

                    if let Some((key, child_trie)) = next_child {
                        let (parent_depth, parent_cid, old_child_ref) = {
                            let top = stack.last().expect("ancestor stack is non-empty");
                            (
                                top.depth,
                                top.old_ref.cid().clone(),
                                codec.child_ref(&top.node, &key).cloned(),
                            )
                        };
                        let child_depth = parent_depth.saturating_add(1);

                        match child_trie {
                            EditTrieNode::Interior(grand_children) => {
                                let Some(child_ref) = old_child_ref else {
                                    return Err(EditError::MissingPathSegment {
                                        depth: parent_depth,
                                        cid: parent_cid,
                                        read_telemetry: state.telemetry,
                                    });
                                };
                                if !active_cids.insert(child_ref.cid().clone()) {
                                    return Err(EditError::Read {
                                        depth: child_depth,
                                        source: ReadError::Object {
                                            cid: child_ref.cid().clone(),
                                            source: ObjectError::MalformedEncoding {
                                                detail: "Merkle DAG edit encountered a cycle",
                                            },
                                            telemetry: state.telemetry,
                                        },
                                    });
                                }
                                let child_node = self
                                    .decode_edit_ancestor(
                                        child_depth,
                                        &child_ref,
                                        codec,
                                        options,
                                        cancel,
                                        &mut state,
                                        &mut observed_r1_links,
                                        &mut staged_remote,
                                    )
                                    .await?;
                                stack.push(AncestorFrame {
                                    depth: child_depth,
                                    parent_key: Some(key),
                                    old_ref: child_ref,
                                    node: child_node,
                                    remaining_children: grand_children.into_iter().collect(),
                                    changed_any: false,
                                });
                            }
                            EditTrieNode::Target(mutation) => {
                                if matches!(mutation, DagMutation::Remove)
                                    && old_child_ref.is_none()
                                {
                                    return Err(EditError::MissingPathSegment {
                                        depth: parent_depth,
                                        cid: parent_cid,
                                        read_telemetry: state.telemetry,
                                    });
                                }
                                let outcome = self
                                    .apply_target_mutation(
                                        child_depth,
                                        &parent_cid,
                                        old_child_ref.as_ref(),
                                        mutation,
                                        default_encryption,
                                        options,
                                        cancel,
                                        &mut state,
                                        &mut pending_objects,
                                        &mut pending_cids,
                                        &mut replacement_support,
                                        &mut external_refs_to_verify,
                                        &mut observed_r1_links,
                                        &mut staged_remote,
                                    )
                                    .await?;
                                let top = stack.last_mut().expect("ancestor stack is non-empty");
                                match outcome {
                                    TargetOutcome::Unchanged => {}
                                    TargetOutcome::Updated(new_child_ref) => {
                                        codec
                                            .set_child(
                                                parent_depth,
                                                &mut top.node,
                                                key,
                                                Some(new_child_ref),
                                            )
                                            .map_err(|error| EditError::Callback {
                                                depth: parent_depth,
                                                cid: parent_cid,
                                                error,
                                                read_telemetry: state.telemetry,
                                            })?;
                                        top.changed_any = true;
                                    }
                                    TargetOutcome::Removed => {
                                        codec
                                            .set_child(parent_depth, &mut top.node, key, None)
                                            .map_err(|error| EditError::Callback {
                                                depth: parent_depth,
                                                cid: parent_cid,
                                                error,
                                                read_telemetry: state.telemetry,
                                            })?;
                                        top.changed_any = true;
                                    }
                                }
                            }
                        }
                    } else {
                        let finished = stack.pop().expect("ancestor stack is non-empty");
                        active_cids.remove(finished.old_ref.cid());

                        let finished_ref = if !finished.changed_any {
                            finished.old_ref.clone()
                        } else {
                            let spec = match codec.encode_node(finished.depth, &finished.node) {
                                Ok(spec) => spec,
                                Err(StepError::InvalidObject(err)) => {
                                    return Err(EditError::Object(err));
                                }
                                Err(StepError::Application(error)) => {
                                    return Err(EditError::Callback {
                                        depth: finished.depth,
                                        cid: finished.old_ref.cid().clone(),
                                        error,
                                        read_telemetry: state.telemetry,
                                    });
                                }
                            };
                            let node_enc = spec.encryption.unwrap_or(default_encryption);
                            let (enc, new_ref) = self.encode_object(
                                &spec.links,
                                &spec.payload,
                                spec.compression,
                                node_enc,
                            )?;
                            if new_ref == finished.old_ref {
                                finished.old_ref.clone()
                            } else {
                                push_unique_object(&mut pending_objects, &mut pending_cids, enc);
                                new_ref
                            }
                        };

                        if let Some(parent) = stack.last_mut() {
                            if finished_ref != finished.old_ref {
                                let parent_key = finished
                                    .parent_key
                                    .expect("non-root frame must have parent_key");
                                let parent_cid = parent.old_ref.cid().clone();
                                codec
                                    .set_child(
                                        parent.depth,
                                        &mut parent.node,
                                        parent_key,
                                        Some(finished_ref),
                                    )
                                    .map_err(|error| EditError::Callback {
                                        depth: parent.depth,
                                        cid: parent_cid,
                                        error,
                                        read_telemetry: state.telemetry,
                                    })?;
                                parent.changed_any = true;
                            }
                        } else {
                            break finished_ref;
                        }
                    }
                }
            }
        };

        // ADR 0008 Edit Cost: reject no-op edits where R2.cid() == R1.cid()
        // before mutating LocalStore.
        if new_root_ref.cid() == root_ref.cid() {
            return Err(EditError::NoOpEdit {
                root_cid: root_ref.cid().clone(),
                read_telemetry: state.telemetry,
            });
        }

        if cancel.is_cancelled() {
            return Err(if self.is_shut_down() {
                EditError::ShutDown
            } else {
                EditError::Read {
                    depth: 0,
                    source: ReadError::Cancelled {
                        telemetry: state.telemetry,
                    },
                }
            });
        }

        // Reuse the offline write permit or acquire it now for remote-assisted
        // edits so verification, changed-object computation, writes, pinning,
        // and flush run atomically under the storage write gate.
        let _write_permit = match held_write_permit {
            Some(permit) => permit,
            None => {
                self.acquire_edit_write_permit(cancel, state.telemetry)
                    .await?
            }
        };
        if self.is_shut_down() {
            return Err(EditError::ShutDown);
        }

        // Verify any pre-existing LocalStore or transaction-staged ObjectRefs
        // installed via ReplaceRef under the write gate (checking
        // pending_objects and staged_remote first in case another edit in the
        // same batch created or remotely fetched that object).
        for ext_ref in &external_refs_to_verify {
            if let Some(pending_obj) = pending_objects
                .iter()
                .find(|obj| obj.cid() == ext_ref.cid())
            {
                decode_object_for_ref(
                    ext_ref,
                    pending_obj.raw_bytes(),
                    &self.config.bounds,
                    self.config.policy,
                )?;
                continue;
            }
            if let Some(staged_bytes) = staged_remote.get(ext_ref.cid()) {
                decode_object_for_ref(
                    ext_ref,
                    staged_bytes,
                    &self.config.bounds,
                    self.config.policy,
                )?;
                continue;
            }
            let raw = match select_biased(
                pin!(cancel.cancelled()),
                pin!(self.store.get_object(ext_ref.cid())),
            )
            .await
            {
                Either::First(()) => {
                    return Err(if self.is_shut_down() {
                        EditError::ShutDown
                    } else {
                        EditError::Read {
                            depth: 0,
                            source: ReadError::Cancelled {
                                telemetry: state.telemetry,
                            },
                        }
                    });
                }
                Either::Second(Ok(raw)) => raw,
                Either::Second(Err(LocalStoreError::UnavailableLocally)) => {
                    return Err(EditError::UnavailableNewObject {
                        cid: ext_ref.cid().clone(),
                    });
                }
                Either::Second(Err(err)) => return Err(EditError::LocalStore(err)),
            };
            decode_object_for_ref(ext_ref, &raw, &self.config.bounds, self.config.policy)
                .map_err(map_local_publish_decode_error)?;
        }

        // Compute typed changed-object diff (`Objects(R2) \ Objects(R1)`)
        // without scanning untouched sibling subtrees in LocalStore, while
        // requiring verified size and reachability for every newly introduced
        // subtree before writing or pinning.
        let (diff, reachable_pending, newly_verified_links) = self
            .compute_changed_dag_objects(
                root_ref.cid(),
                new_root_ref.cid(),
                &pending_objects,
                &replacement_support,
                &observed_r1_links,
                &staged_remote,
                options,
                cancel,
                state.telemetry,
            )
            .await?;

        let mut objects_to_write: Vec<EncodedObject> = Vec::new();
        let mut write_seen: BTreeSet<Cid> = BTreeSet::new();
        for obj in pending_objects {
            if reachable_pending.contains(obj.cid()) {
                push_unique_object(&mut objects_to_write, &mut write_seen, obj);
            }
        }

        let published_envelope = match &options.access_envelope {
            None => None,
            Some(spec) => {
                let (encoded_env, published_env) =
                    self.encode_access_envelope(&new_root_ref, spec)?;
                push_unique_object(&mut objects_to_write, &mut write_seen, encoded_env);
                Some(published_env)
            }
        };

        let pin_roots = options.pin_roots.unwrap_or(self.config.pin_published_roots);
        let mut roots_to_pin: Vec<Cid> = Vec::new();
        if pin_roots {
            roots_to_pin.push(new_root_ref.cid().clone());
            if let Some(env) = &published_envelope {
                roots_to_pin.push(env.cid.clone());
            }
        }
        let roots_to_pin = dedup_cids(roots_to_pin);

        // Final cancellation/shutdown check before mutating LocalStore.
        if self.is_shut_down() {
            return Err(EditError::ShutDown);
        }
        if cancel.is_cancelled() {
            return Err(EditError::Read {
                depth: 0,
                source: ReadError::Cancelled {
                    telemetry: state.telemetry,
                },
            });
        }

        let objects_written = objects_to_write.len();
        let bytes_written = sum_object_bytes(&objects_to_write);
        self.write_pin_cache_and_flush_locked(
            &objects_to_write,
            &roots_to_pin,
            staged_remote.cache_entries(),
        )
        .await?;

        // Record observed R1 links and any newly verified local subtree links
        // into the host's reachability index after durable flush succeeds.
        if !observed_r1_links.is_empty() || !newly_verified_links.is_empty() {
            let mut extra_entries: Vec<(Cid, Arc<[Cid]>)> =
                Vec::with_capacity(observed_r1_links.len() + newly_verified_links.len());
            for (cid, links) in observed_r1_links {
                extra_entries.push((cid, Arc::from(links)));
            }
            extra_entries.extend(newly_verified_links);
            self.record_verified_links_batch(extra_entries);
        }

        Ok(DagEditOutcome {
            previous_root_ref: root_ref.clone(),
            root_ref: new_root_ref,
            access_envelope: published_envelope,
            diff,
            objects_written,
            bytes_written,
            read_telemetry: state.telemetry,
        })
    }

    async fn resolve_edit_raw_object(
        &self,
        cid: &Cid,
        allow_remote_fetch: bool,
        staged_remote: &StagedRemoteObjects,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<EditRawSource, ReadError> {
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        if let Err(source) = validate_cid_verifiable(cid, self.config.policy) {
            return Err(ReadError::Object {
                cid: cid.clone(),
                source,
                telemetry: state.telemetry,
            });
        }
        if let Some(raw_bytes) = staged_remote.get(cid) {
            // Reusing bytes fetched remotely earlier in this edit transaction
            // avoids a redundant peer fetch without consulting LocalStore, so
            // do not count it as a LocalStore hit.
            return Ok(EditRawSource::Staged(Arc::clone(raw_bytes)));
        }
        if allow_remote_fetch {
            return match self.resolve_raw_object(cid, cancel, state).await? {
                RawSource::Local(raw) => Ok(EditRawSource::Local(raw)),
                RawSource::Remote(raw) => Ok(EditRawSource::Remote(Arc::from(raw.as_ref()))),
            };
        }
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
                Ok(EditRawSource::Local(raw_bytes))
            }
            Err(LocalStoreError::UnavailableLocally) => Err(ReadError::UnavailableLocally {
                cid: cid.clone(),
                telemetry: state.telemetry,
            }),
            Err(source) => Err(ReadError::LocalStore {
                cid: cid.clone(),
                source,
                telemetry: state.telemetry,
            }),
        }
    }

    async fn acquire_edit_write_permit<E>(
        &self,
        cancel: &ReadCancel,
        telemetry: ReadTelemetry,
    ) -> Result<collective_runtime::SemaphorePermit<'_>, EditError<E>> {
        let permit = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.storage_write_gate.acquire()),
        )
        .await
        {
            Either::First(()) | Either::Second(Err(_)) => {
                return Err(if self.is_shut_down() {
                    EditError::ShutDown
                } else {
                    EditError::Read {
                        depth: 0,
                        source: ReadError::Cancelled { telemetry },
                    }
                });
            }
            Either::Second(Ok(permit)) => permit,
        };
        if self.is_shut_down() {
            return Err(EditError::ShutDown);
        }
        Ok(permit)
    }

    #[allow(clippy::too_many_arguments)]
    async fn decode_edit_ancestor<K, C>(
        &self,
        depth: usize,
        reference: &ObjectRef,
        codec: &mut C,
        options: &EditOptions,
        cancel: &ReadCancel,
        state: &mut ReadState,
        observed_r1_links: &mut BTreeMap<Cid, Vec<Cid>>,
        staged_remote: &mut StagedRemoteObjects,
    ) -> Result<C::Node, EditError<C::Error>>
    where
        C: DagEditCodec<K>,
    {
        let cid = reference.cid();
        let raw = self
            .resolve_edit_raw_object(
                cid,
                options.allow_remote_fetch,
                staged_remote,
                cancel,
                state,
            )
            .await
            .map_err(|source| EditError::Read { depth, source })?;
        let (decoded, remote_bytes) = match raw {
            EditRawSource::Local(raw_bytes) => {
                let decoded = decode_object_for_ref(
                    reference,
                    &raw_bytes,
                    &self.config.bounds,
                    self.config.policy,
                )
                .map_err(|source| EditError::Read {
                    depth,
                    source: map_local_decode_error(cid, source, state.telemetry),
                })?;
                (decoded, None)
            }
            EditRawSource::Remote(raw_bytes) => {
                let decoded = decode_object_for_ref(
                    reference,
                    &raw_bytes,
                    &self.config.bounds,
                    self.config.policy,
                )
                .map_err(|source| EditError::Read {
                    depth,
                    source: ReadError::Object {
                        cid: cid.clone(),
                        source,
                        telemetry: state.telemetry,
                    },
                })?;
                (decoded, Some(raw_bytes))
            }
            EditRawSource::Staged(raw_bytes) => {
                let decoded = decode_object_for_ref(
                    reference,
                    &raw_bytes,
                    &self.config.bounds,
                    self.config.policy,
                )
                .map_err(|source| EditError::Read {
                    depth,
                    source: ReadError::Object {
                        cid: cid.clone(),
                        source,
                        telemetry: state.telemetry,
                    },
                })?;
                (decoded, None)
            }
        };

        let verified_links = decoded.links().to_vec();
        match codec.decode_node(depth, reference, decoded) {
            Ok(node) => {
                observed_r1_links.insert(cid.clone(), verified_links);
                if let Some(raw_bytes) = remote_bytes {
                    staged_remote.stage(cid.clone(), raw_bytes, self.config.cache_policy);
                }
                Ok(node)
            }
            Err(StepError::InvalidObject(source)) => Err(EditError::Read {
                depth,
                source: ReadError::Object {
                    cid: cid.clone(),
                    source,
                    telemetry: state.telemetry,
                },
            }),
            Err(StepError::Application(error)) => Err(EditError::Callback {
                depth,
                cid: cid.clone(),
                error,
                read_telemetry: state.telemetry,
            }),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_target_mutation<E>(
        &self,
        depth: usize,
        context_cid: &Cid,
        old_ref: Option<&ObjectRef>,
        mutation: DagMutation<E>,
        default_encryption: ObjectEncryption,
        options: &EditOptions,
        cancel: &ReadCancel,
        state: &mut ReadState,
        pending_objects: &mut Vec<EncodedObject>,
        pending_cids: &mut BTreeSet<Cid>,
        replacement_support: &mut BTreeMap<Cid, BTreeSet<Cid>>,
        external_refs_to_verify: &mut Vec<ObjectRef>,
        observed_r1_links: &mut BTreeMap<Cid, Vec<Cid>>,
        staged_remote: &mut StagedRemoteObjects,
    ) -> Result<TargetOutcome, EditError<E>> {
        match mutation {
            DagMutation::Remove => Ok(TargetOutcome::Removed),
            DagMutation::ReplaceRef {
                new_ref,
                new_objects,
            } => {
                validate_cid_verifiable(new_ref.cid(), self.config.policy)?;
                let validated = self.dedup_and_validate_objects(new_objects)?;
                if let Some(target_obj) = validated
                    .iter()
                    .find(|obj| obj.cid() == new_ref.cid())
                    .or_else(|| {
                        pending_objects
                            .iter()
                            .find(|obj| obj.cid() == new_ref.cid())
                    })
                {
                    decode_object_for_ref(
                        &new_ref,
                        target_obj.raw_bytes(),
                        &self.config.bounds,
                        self.config.policy,
                    )?;
                } else if let Some(staged_bytes) = staged_remote.get(new_ref.cid()) {
                    decode_object_for_ref(
                        &new_ref,
                        staged_bytes,
                        &self.config.bounds,
                        self.config.policy,
                    )?;
                } else if old_ref != Some(&new_ref) {
                    external_refs_to_verify.push(new_ref.clone());
                }
                // Always retain validated supporting objects in pending_objects
                // and associate them with `new_ref.cid()` even when the
                // reference itself is unchanged: a wholly unchanged batch is
                // still rejected as NoOpEdit before writing, while a mixed
                // batch can supply missing reachable objects strictly beneath
                // `new_ref` without scanning unrelated siblings.
                if !validated.is_empty() {
                    let support_set = replacement_support
                        .entry(new_ref.cid().clone())
                        .or_default();
                    for obj in validated {
                        support_set.insert(obj.cid().clone());
                        push_unique_object(pending_objects, pending_cids, obj);
                    }
                }
                if old_ref == Some(&new_ref) {
                    return Ok(TargetOutcome::Unchanged);
                }
                Ok(TargetOutcome::Updated(new_ref))
            }
            DagMutation::PutSpec(spec) => {
                let encoded = self
                    .encode_spec_if_changed(
                        old_ref,
                        None,
                        spec,
                        default_encryption,
                        options.reencrypt_unchanged,
                        staged_remote,
                        cancel,
                        state,
                    )
                    .await?;
                match encoded {
                    None => Ok(TargetOutcome::Unchanged),
                    Some((obj, new_ref)) => {
                        push_unique_object(pending_objects, pending_cids, obj);
                        Ok(TargetOutcome::Updated(new_ref))
                    }
                }
            }
            DagMutation::Transform(transform) => {
                let (old_decoded, remote_bytes) = if let Some(existing_ref) = old_ref {
                    let cid = existing_ref.cid();
                    let raw = self
                        .resolve_edit_raw_object(
                            cid,
                            options.allow_remote_fetch,
                            staged_remote,
                            cancel,
                            state,
                        )
                        .await
                        .map_err(|source| EditError::Read { depth, source })?;
                    match raw {
                        EditRawSource::Local(raw_bytes) => {
                            let decoded = decode_object_for_ref(
                                existing_ref,
                                &raw_bytes,
                                &self.config.bounds,
                                self.config.policy,
                            )
                            .map_err(|source| EditError::Read {
                                depth,
                                source: map_local_decode_error(cid, source, state.telemetry),
                            })?;
                            (Some(decoded), None)
                        }
                        EditRawSource::Remote(raw_bytes) => {
                            let decoded = decode_object_for_ref(
                                existing_ref,
                                &raw_bytes,
                                &self.config.bounds,
                                self.config.policy,
                            )
                            .map_err(|source| EditError::Read {
                                depth,
                                source: ReadError::Object {
                                    cid: cid.clone(),
                                    source,
                                    telemetry: state.telemetry,
                                },
                            })?;
                            (Some(decoded), Some(raw_bytes))
                        }
                        EditRawSource::Staged(raw_bytes) => {
                            let decoded = decode_object_for_ref(
                                existing_ref,
                                &raw_bytes,
                                &self.config.bounds,
                                self.config.policy,
                            )
                            .map_err(|source| EditError::Read {
                                depth,
                                source: ReadError::Object {
                                    cid: cid.clone(),
                                    source,
                                    telemetry: state.telemetry,
                                },
                            })?;
                            (Some(decoded), None)
                        }
                    }
                } else {
                    (None, None)
                };

                let arg = match (old_ref, old_decoded.as_ref()) {
                    (Some(r), Some(d)) => {
                        observed_r1_links.insert(r.cid().clone(), d.links().to_vec());
                        Some((r, d))
                    }
                    _ => None,
                };
                let result = transform(arg);

                match result {
                    Ok(opt_spec) => {
                        if let (Some(existing_ref), Some(raw_bytes)) = (old_ref, remote_bytes) {
                            staged_remote.stage(
                                existing_ref.cid().clone(),
                                raw_bytes,
                                self.config.cache_policy,
                            );
                        }
                        match opt_spec {
                            None => {
                                if old_ref.is_some() {
                                    Ok(TargetOutcome::Removed)
                                } else {
                                    Ok(TargetOutcome::Unchanged)
                                }
                            }
                            Some(spec) => {
                                let encoded = self
                                    .encode_spec_if_changed(
                                        old_ref,
                                        old_decoded.as_ref(),
                                        spec,
                                        default_encryption,
                                        options.reencrypt_unchanged,
                                        staged_remote,
                                        cancel,
                                        state,
                                    )
                                    .await?;
                                match encoded {
                                    None => Ok(TargetOutcome::Unchanged),
                                    Some((obj, new_ref)) => {
                                        push_unique_object(pending_objects, pending_cids, obj);
                                        Ok(TargetOutcome::Updated(new_ref))
                                    }
                                }
                            }
                        }
                    }
                    Err(StepError::InvalidObject(source)) => {
                        let cid = old_ref.map_or_else(|| context_cid.clone(), |r| r.cid().clone());
                        Err(EditError::Read {
                            depth,
                            source: ReadError::Object {
                                cid,
                                source,
                                telemetry: state.telemetry,
                            },
                        })
                    }
                    Err(StepError::Application(error)) => {
                        let cid = old_ref.map_or_else(|| context_cid.clone(), |r| r.cid().clone());
                        Err(EditError::Callback {
                            depth,
                            cid,
                            error,
                            read_telemetry: state.telemetry,
                        })
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn encode_spec_if_changed<E>(
        &self,
        old_ref: Option<&ObjectRef>,
        old_decoded: Option<&DecodedObject>,
        spec: EncodedNodeSpec,
        default_encryption: ObjectEncryption,
        reencrypt_unchanged: bool,
        staged_remote: &StagedRemoteObjects,
        cancel: &ReadCancel,
        state: &ReadState,
    ) -> Result<Option<(EncodedObject, ObjectRef)>, EditError<E>> {
        let target_enc = spec.encryption.unwrap_or(default_encryption);
        match target_enc {
            ObjectEncryption::Public => {
                let (obj, new_ref) = self.encode_object(
                    &spec.links,
                    &spec.payload,
                    spec.compression,
                    ObjectEncryption::Public,
                )?;
                if old_ref == Some(&new_ref) {
                    Ok(None)
                } else {
                    Ok(Some((obj, new_ref)))
                }
            }
            ObjectEncryption::Keyed => {
                if !reencrypt_unchanged
                    && let Some(existing_ref) = old_ref
                    && existing_ref.is_keyed()
                {
                    if let Some(decoded) = old_decoded {
                        if decoded.links() == spec.links.as_slice()
                            && decoded.entity_bytes() == spec.payload.as_slice()
                            && decoded.codec_header().compression() == spec.compression
                        {
                            return Ok(None);
                        }
                    } else if let Some(staged_bytes) = staged_remote.get(existing_ref.cid()) {
                        // Consult verified transaction-local bytes fetched
                        // earlier in this batch (0 additional peer bytes) so
                        // shared keyed leaves detect logical no-ops without
                        // prematurely mutating LocalStore.
                        if let Ok(decoded) = decode_object_for_ref(
                            existing_ref,
                            staged_bytes,
                            &self.config.bounds,
                            self.config.policy,
                        ) && decoded.links() == spec.links.as_slice()
                            && decoded.entity_bytes() == spec.payload.as_slice()
                            && decoded.codec_header().compression() == spec.compression
                        {
                            return Ok(None);
                        }
                    } else {
                        // Strictly local check (0 peer bytes): if the existing
                        // keyed object is retained locally and matches
                        // identically, preserve its existing ObjectRef so a
                        // logical no-op is detected without re-encrypting.
                        let local = match select_biased(
                            pin!(cancel.cancelled()),
                            pin!(self.store.get_object(existing_ref.cid())),
                        )
                        .await
                        {
                            Either::First(()) => {
                                return Err(EditError::Read {
                                    depth: 0,
                                    source: ReadError::Cancelled {
                                        telemetry: state.telemetry,
                                    },
                                });
                            }
                            Either::Second(res) => res,
                        };
                        match local {
                            Ok(raw_bytes) => {
                                match decode_object_for_ref(
                                    existing_ref,
                                    &raw_bytes,
                                    &self.config.bounds,
                                    self.config.policy,
                                ) {
                                    Ok(decoded) => {
                                        if decoded.links() == spec.links.as_slice()
                                            && decoded.entity_bytes() == spec.payload.as_slice()
                                            && decoded.codec_header().compression()
                                                == spec.compression
                                        {
                                            return Ok(None);
                                        }
                                    }
                                    Err(ObjectError::CidMismatch { expected, actual }) => {
                                        return Err(EditError::LocalStore(
                                            LocalStoreError::CorruptLocalData(format!(
                                                "local object CID mismatch: expected {expected}, actual {actual}"
                                            )),
                                        ));
                                    }
                                    Err(_) => {}
                                }
                            }
                            Err(LocalStoreError::UnavailableLocally) => {}
                            Err(err) => return Err(EditError::LocalStore(err)),
                        }
                    }
                }
                let (obj, new_ref) = self.encode_object(
                    &spec.links,
                    &spec.payload,
                    spec.compression,
                    ObjectEncryption::Keyed,
                )?;
                Ok(Some((obj, new_ref)))
            }
        }
    }

    /// Compute typed diff accounting for `Objects(R2) \ Objects(R1)` using
    /// caller-supplied [`EditOptions::previous_root_members`] or the host's
    /// maintained in-memory verified reachability index (never scanning
    /// untouched sibling subtrees in `LocalStore`), strictly verify every
    /// newly introduced object's bytes and envelope, and determine all
    /// `pending_objects` reachable from `R2`.
    ///
    /// Returns `(diff, reachable_pending_cids, newly_verified_local_links)`.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    async fn compute_changed_dag_objects<E>(
        &self,
        r1_cid: &Cid,
        r2_cid: &Cid,
        pending_objects: &[EncodedObject],
        replacement_support: &BTreeMap<Cid, BTreeSet<Cid>>,
        observed_r1_links: &BTreeMap<Cid, Vec<Cid>>,
        staged_remote: &StagedRemoteObjects,
        options: &EditOptions,
        cancel: &ReadCancel,
        telemetry: ReadTelemetry,
    ) -> Result<(EditDiff, BTreeSet<Cid>, Vec<(Cid, Arc<[Cid]>)>), EditError<E>> {
        enum R1Lookup<'a> {
            Exact(Cow<'a, BTreeSet<Cid>>),
            CompleteLazy {
                observed_direct: BTreeSet<Cid>,
            },
            Partial {
                known_partial: BTreeSet<Cid>,
                incomplete_at: Cid,
            },
        }

        impl R1Lookup<'_> {
            fn contains(
                &mut self,
                cid: &Cid,
                r1_cid: &Cid,
                observed_r1_links: &BTreeMap<Cid, Vec<Cid>>,
                reachability: &std::sync::Mutex<crate::host::ReachabilityIndex>,
            ) -> bool {
                match self {
                    Self::Exact(set) => set.contains(cid),
                    Self::CompleteLazy { observed_direct } => {
                        if observed_direct.contains(cid) {
                            return true;
                        }
                        let mut idx = reachability
                            .lock()
                            .expect("host reachability lock poisoned");
                        if !idx.contains_cid(cid) {
                            // Since R1 is complete in `verified_links`
                            // (`Objects(R1) ⊆ verified_links`), any CID absent
                            // from `verified_links` cannot belong to Objects(R1).
                            return false;
                        }
                        match idx.collect_members(r1_cid, observed_r1_links) {
                            Ok(full_set) => {
                                let present = full_set.contains(cid);
                                *self = Self::Exact(Cow::Owned(full_set));
                                present
                            }
                            Err((known_partial, incomplete_at)) => {
                                let present = known_partial.contains(cid);
                                *self = Self::Partial {
                                    known_partial,
                                    incomplete_at,
                                };
                                present
                            }
                        }
                    }
                    Self::Partial { known_partial, .. } => known_partial.contains(cid),
                }
            }

            fn incomplete_at(&self) -> Option<&Cid> {
                match self {
                    Self::Exact(_) | Self::CompleteLazy { .. } => None,
                    Self::Partial { incomplete_at, .. } => Some(incomplete_at),
                }
            }
        }

        let pending_by_cid: BTreeMap<Cid, &EncodedObject> = pending_objects
            .iter()
            .map(|obj| (obj.cid().clone(), obj))
            .collect();

        // If the edit targeted the root directly (`path = []`) without
        // decoding R1, inspect R1's own local envelope (strictly R1 itself,
        // never any sibling) when R1 is not yet indexed so direct-child root
        // promotions (e.g. R1 -> branch_b) are recognized as belonging to R1.
        let mut r1_links_view: Cow<'_, BTreeMap<Cid, Vec<Cid>>> = Cow::Borrowed(observed_r1_links);
        if options.previous_root_members.is_none() && !observed_r1_links.contains_key(r1_cid) {
            let r1_already_indexed = self
                .reachability
                .lock()
                .expect("host reachability lock poisoned")
                .contains_cid(r1_cid);
            if !r1_already_indexed {
                if let Some(staged_raw) = staged_remote.get(r1_cid) {
                    if let Ok(env) = verify_and_decode_envelope(
                        r1_cid,
                        staged_raw,
                        &self.config.bounds,
                        self.config.policy,
                    ) {
                        r1_links_view
                            .to_mut()
                            .insert(r1_cid.clone(), env.links().to_vec());
                    }
                } else {
                    match select_biased(
                        pin!(cancel.cancelled()),
                        pin!(self.store.get_object(r1_cid)),
                    )
                    .await
                    {
                        Either::First(()) => {
                            return Err(if self.is_shut_down() {
                                EditError::ShutDown
                            } else {
                                EditError::Read {
                                    depth: 0,
                                    source: ReadError::Cancelled { telemetry },
                                }
                            });
                        }
                        Either::Second(Ok(raw)) => match verify_and_decode_envelope(
                            r1_cid,
                            &raw,
                            &self.config.bounds,
                            self.config.policy,
                        ) {
                            Ok(env) => {
                                r1_links_view
                                    .to_mut()
                                    .insert(r1_cid.clone(), env.links().to_vec());
                            }
                            Err(ObjectError::CidMismatch { expected, actual }) => {
                                return Err(EditError::LocalStore(
                                    LocalStoreError::CorruptLocalData(format!(
                                        "local object CID mismatch: expected {expected}, actual {actual}"
                                    )),
                                ));
                            }
                            Err(_) => {}
                        },
                        Either::Second(Err(LocalStoreError::UnavailableLocally)) => {}
                        Either::Second(Err(err)) => return Err(EditError::LocalStore(err)),
                    }
                }
            }
        }
        let observed_r1_links = r1_links_view.as_ref();

        // 1. Establish Objects(R1) membership strictly without scanning
        //    untouched sibling subtrees in LocalStore.
        let mut r1_lookup = if let Some(supplied) = options.previous_root_members.as_deref() {
            if !supplied.contains(r1_cid) {
                return Err(EditError::InvalidPreviousEditionMembers {
                    missing_cid: r1_cid.clone(),
                });
            }
            for (anc_cid, links) in observed_r1_links {
                if !supplied.contains(anc_cid) {
                    return Err(EditError::InvalidPreviousEditionMembers {
                        missing_cid: anc_cid.clone(),
                    });
                }
                for link in links {
                    if !supplied.contains(link) {
                        return Err(EditError::InvalidPreviousEditionMembers {
                            missing_cid: link.clone(),
                        });
                    }
                }
            }
            R1Lookup::Exact(Cow::Borrowed(supplied))
        } else {
            let mut idx = self
                .reachability
                .lock()
                .expect("host reachability lock poisoned");
            if idx.is_complete(r1_cid) {
                let mut observed_direct: BTreeSet<Cid> = BTreeSet::new();
                observed_direct.insert(r1_cid.clone());
                for (anc_cid, links) in observed_r1_links {
                    observed_direct.insert(anc_cid.clone());
                    for link in links {
                        observed_direct.insert(link.clone());
                    }
                }
                R1Lookup::CompleteLazy { observed_direct }
            } else {
                match idx.collect_members(r1_cid, observed_r1_links) {
                    Ok(full_set) => R1Lookup::Exact(Cow::Owned(full_set)),
                    Err((known_partial, incomplete_at)) => R1Lookup::Partial {
                        known_partial,
                        incomplete_at,
                    },
                }
            }
        };

        // 2. Walk R2 stopping strictly at any CID in Objects(R1) (since by
        //    Merkle immutability every descendant of c ∈ Objects(R1) is also
        //    in Objects(R1)). Every newly introduced CID must have verified
        //    size and supported envelope; unavailable, unverifiable, unknown,
        //    or malformed newly introduced objects fail closed before writing.
        let mut new_cids_set: BTreeSet<Cid> = BTreeSet::new();
        let mut new_bytes: u64 = 0;
        let mut r2_queue: VecDeque<Cid> = VecDeque::new();
        let mut newly_verified_links: Vec<(Cid, Arc<[Cid]>)> = Vec::new();

        if !r1_lookup.contains(r2_cid, r1_cid, observed_r1_links, &self.reachability) {
            new_cids_set.insert(r2_cid.clone());
            r2_queue.push_back(r2_cid.clone());
        }

        while let Some(cid) = r2_queue.pop_front() {
            if let Some(pending_obj) = pending_by_cid.get(&cid) {
                new_bytes = new_bytes.saturating_add(pending_obj.raw_bytes().len() as u64);
                let envelope = verify_and_decode_envelope(
                    &cid,
                    pending_obj.raw_bytes(),
                    &self.config.bounds,
                    self.config.policy,
                )?;
                for link in envelope.links() {
                    if !r1_lookup.contains(link, r1_cid, observed_r1_links, &self.reachability)
                        && new_cids_set.insert(link.clone())
                    {
                        r2_queue.push_back(link.clone());
                    }
                }
            } else if let Some(staged_raw) = staged_remote.get(&cid) {
                validate_cid_verifiable(&cid, self.config.policy)?;
                let envelope = verify_and_decode_envelope(
                    &cid,
                    staged_raw,
                    &self.config.bounds,
                    self.config.policy,
                )?;
                new_bytes = new_bytes.saturating_add(staged_raw.len() as u64);
                newly_verified_links.push((cid.clone(), Arc::from(envelope.links())));
                for link in envelope.links() {
                    if !r1_lookup.contains(link, r1_cid, observed_r1_links, &self.reachability)
                        && new_cids_set.insert(link.clone())
                    {
                        r2_queue.push_back(link.clone());
                    }
                }
            } else {
                validate_cid_verifiable(&cid, self.config.policy)?;
                let raw = match select_biased(
                    pin!(cancel.cancelled()),
                    pin!(self.store.get_object(&cid)),
                )
                .await
                {
                    Either::First(()) => {
                        return Err(if self.is_shut_down() {
                            EditError::ShutDown
                        } else {
                            EditError::Read {
                                depth: 0,
                                source: ReadError::Cancelled { telemetry },
                            }
                        });
                    }
                    Either::Second(Ok(bytes)) => bytes,
                    Either::Second(Err(LocalStoreError::UnavailableLocally)) => {
                        return Err(EditError::UnavailableNewObject { cid: cid.clone() });
                    }
                    Either::Second(Err(err)) => return Err(EditError::LocalStore(err)),
                };
                let envelope = match verify_and_decode_envelope(
                    &cid,
                    &raw,
                    &self.config.bounds,
                    self.config.policy,
                ) {
                    Ok(envelope) => envelope,
                    Err(ObjectError::CidMismatch { expected, actual }) => {
                        return Err(EditError::LocalStore(LocalStoreError::CorruptLocalData(
                            format!(
                                "local object CID mismatch: expected {expected}, actual {actual}"
                            ),
                        )));
                    }
                    Err(source) => return Err(EditError::Object(source)),
                };
                new_bytes = new_bytes.saturating_add(raw.len() as u64);
                newly_verified_links.push((cid.clone(), Arc::from(envelope.links())));
                for link in envelope.links() {
                    if !r1_lookup.contains(link, r1_cid, observed_r1_links, &self.reachability)
                        && new_cids_set.insert(link.clone())
                    {
                        r2_queue.push_back(link.clone());
                    }
                }
            }
        }

        let diff = match r1_lookup.incomplete_at() {
            None => EditDiff::Exact {
                new_cids: new_cids_set.iter().cloned().collect(),
                new_bytes,
            },
            Some(_) if new_cids_set.is_empty() => EditDiff::Exact {
                new_cids: Vec::new(),
                new_bytes: 0,
            },
            Some(incomplete_at) => {
                if options.require_exact_diff {
                    return Err(EditError::IncompletePreviousEdition {
                        at: incomplete_at.clone(),
                    });
                }
                EditDiff::Uncertain {
                    candidate_new_cids: new_cids_set.iter().cloned().collect(),
                    candidate_new_bytes: new_bytes,
                    incomplete_at: incomplete_at.clone(),
                }
            }
        };

        // 3. Determine all objects in `pending_by_cid` reachable from `r2_cid`
        //    without stopping at `r1_cids` (so shard `ReplaceRef::new_objects`
        //    or cross-branch deduplicated leaves absent from LocalStore are
        //    still persisted), while NEVER reading unrelated unchanged
        //    subtrees from `LocalStore`.
        //
        //    Phase 1 walks strictly path-local in-memory edges from `r2_cid`
        //    (`pending_by_cid ∪ observed_r1_links ∪ newly_verified_links`),
        //    discovering all direct edit objects and confirming which
        //    `ReplaceRef` roots are reachable from `r2_cid`.
        //
        //    Phase 2 runs only for reached `ReplaceRef` roots that still have
        //    unfound supporting objects, constraining any fallback
        //    `LocalStore` reads strictly to those replacement subtrees.
        let reachable_pending = if pending_by_cid.keys().all(|cid| new_cids_set.contains(cid)) {
            pending_by_cid.keys().cloned().collect()
        } else {
            let mut verified_links_map: BTreeMap<Cid, Arc<[Cid]>> = newly_verified_links
                .iter()
                .map(|(cid, links)| (cid.clone(), Arc::clone(links)))
                .collect();

            let mut found: BTreeSet<Cid> = BTreeSet::new();
            let mut visited_paths: BTreeSet<Cid> = BTreeSet::new();
            let mut path_queue: VecDeque<Cid> = VecDeque::new();
            visited_paths.insert(r2_cid.clone());
            path_queue.push_back(r2_cid.clone());

            // Phase 1: strictly path-local in-memory traversal (zero
            // LocalStore reads and zero expansion of untouched siblings).
            while let Some(cid) = path_queue.pop_front() {
                if let Some(pending_obj) = pending_by_cid.get(&cid) {
                    found.insert(cid.clone());
                    let envelope = verify_and_decode_envelope(
                        &cid,
                        pending_obj.raw_bytes(),
                        &self.config.bounds,
                        self.config.policy,
                    )?;
                    for link in envelope.links() {
                        if visited_paths.insert(link.clone()) {
                            path_queue.push_back(link.clone());
                        }
                    }
                } else if let Some(links) = observed_r1_links.get(&cid) {
                    for link in links {
                        if visited_paths.insert(link.clone()) {
                            path_queue.push_back(link.clone());
                        }
                    }
                } else if let Some(links) = verified_links_map.get(&cid) {
                    for link in links.iter() {
                        if visited_paths.insert(link.clone()) {
                            path_queue.push_back(link.clone());
                        }
                    }
                }
            }

            // Phase 2: scoped discovery strictly beneath reached ReplaceRef
            // roots whose supplied supporting objects were not already found
            // in Phase 1. Always exhausts in-memory edges before reading an
            // unindexed node from LocalStore, and never touches unrelated
            // unchanged siblings of R2.
            if found.len() < pending_by_cid.len() {
                for (rep_root_cid, rep_supporting) in replacement_support {
                    if !visited_paths.contains(rep_root_cid)
                        || rep_supporting.iter().all(|cid| found.contains(cid))
                    {
                        continue;
                    }

                    let mut sub_visited: BTreeSet<Cid> = BTreeSet::new();
                    let mut sub_mem_queue: VecDeque<Cid> = VecDeque::new();
                    let mut sub_store_frontier: VecDeque<Cid> = VecDeque::new();
                    sub_visited.insert(rep_root_cid.clone());
                    sub_mem_queue.push_back(rep_root_cid.clone());

                    loop {
                        while let Some(cid) = sub_mem_queue.pop_front() {
                            if let Some(pending_obj) = pending_by_cid.get(&cid) {
                                found.insert(cid.clone());
                                if rep_supporting.iter().all(|c| found.contains(c)) {
                                    break;
                                }
                                let envelope = verify_and_decode_envelope(
                                    &cid,
                                    pending_obj.raw_bytes(),
                                    &self.config.bounds,
                                    self.config.policy,
                                )?;
                                for link in envelope.links() {
                                    if sub_visited.insert(link.clone()) {
                                        sub_mem_queue.push_back(link.clone());
                                    }
                                }
                            } else if let Some(links) = observed_r1_links.get(&cid) {
                                for link in links {
                                    if sub_visited.insert(link.clone()) {
                                        sub_mem_queue.push_back(link.clone());
                                    }
                                }
                            } else if let Some(links) = verified_links_map.get(&cid) {
                                for link in links.iter() {
                                    if sub_visited.insert(link.clone()) {
                                        sub_mem_queue.push_back(link.clone());
                                    }
                                }
                            } else if let Some(staged_raw) = staged_remote.get(&cid) {
                                if let Ok(envelope) = verify_and_decode_envelope(
                                    &cid,
                                    staged_raw,
                                    &self.config.bounds,
                                    self.config.policy,
                                ) {
                                    for link in envelope.links() {
                                        if sub_visited.insert(link.clone()) {
                                            sub_mem_queue.push_back(link.clone());
                                        }
                                    }
                                }
                            } else {
                                let cached_links = self
                                    .reachability
                                    .lock()
                                    .expect("host reachability lock poisoned")
                                    .links_of(&cid)
                                    .map(|links| links.to_vec());
                                if let Some(links) = cached_links {
                                    for link in links {
                                        if sub_visited.insert(link.clone()) {
                                            sub_mem_queue.push_back(link);
                                        }
                                    }
                                } else {
                                    sub_store_frontier.push_back(cid);
                                }
                            }
                        }

                        if rep_supporting.iter().all(|c| found.contains(c)) {
                            break;
                        }

                        let Some(cid) = sub_store_frontier.pop_front() else {
                            break;
                        };
                        if validate_cid_verifiable(&cid, self.config.policy).is_err() {
                            continue;
                        }
                        let raw = match select_biased(
                            pin!(cancel.cancelled()),
                            pin!(self.store.get_object(&cid)),
                        )
                        .await
                        {
                            Either::First(()) => {
                                return Err(if self.is_shut_down() {
                                    EditError::ShutDown
                                } else {
                                    EditError::Read {
                                        depth: 0,
                                        source: ReadError::Cancelled { telemetry },
                                    }
                                });
                            }
                            Either::Second(Ok(bytes)) => bytes,
                            Either::Second(Err(LocalStoreError::UnavailableLocally)) => continue,
                            Either::Second(Err(err)) => return Err(EditError::LocalStore(err)),
                        };
                        match verify_and_decode_envelope(
                            &cid,
                            &raw,
                            &self.config.bounds,
                            self.config.policy,
                        ) {
                            Ok(envelope) => {
                                let links_arc: Arc<[Cid]> = Arc::from(envelope.links());
                                newly_verified_links.push((cid.clone(), Arc::clone(&links_arc)));
                                verified_links_map.insert(cid.clone(), Arc::clone(&links_arc));
                                for link in links_arc.iter() {
                                    if sub_visited.insert(link.clone()) {
                                        sub_mem_queue.push_back(link.clone());
                                    }
                                }
                            }
                            Err(ObjectError::CidMismatch { expected, actual }) => {
                                return Err(EditError::LocalStore(
                                    LocalStoreError::CorruptLocalData(format!(
                                        "local object CID mismatch: expected {expected}, actual {actual}"
                                    )),
                                ));
                            }
                            Err(_) => {}
                        }
                    }
                }
            }
            found
        };

        Ok((diff, reachable_pending, newly_verified_links))
    }
}

enum EditRawSource {
    Local(Arc<[u8]>),
    Remote(Arc<[u8]>),
    Staged(Arc<[u8]>),
}

#[derive(Default)]
struct StagedRemoteObjects {
    by_cid: BTreeMap<Cid, Arc<[u8]>>,
    cache_entries: Vec<(Cid, Arc<[u8]>)>,
}

impl StagedRemoteObjects {
    fn get(&self, cid: &Cid) -> Option<&Arc<[u8]>> {
        self.by_cid.get(cid)
    }

    fn stage(&mut self, cid: Cid, raw_bytes: Arc<[u8]>, cache_policy: CachePolicy) {
        if self.by_cid.contains_key(&cid) {
            return;
        }
        if cache_policy != CachePolicy::Disabled {
            self.cache_entries
                .push((cid.clone(), Arc::clone(&raw_bytes)));
        }
        self.by_cid.insert(cid, raw_bytes);
    }

    fn cache_entries(&self) -> &[(Cid, Arc<[u8]>)] {
        &self.cache_entries
    }
}

enum TargetOutcome {
    Unchanged,
    Updated(ObjectRef),
    Removed,
}

fn dag_node_path_step<'a, K: AsRef<[u8]>>(
    path: &'a [K],
    bounds: ObjectBounds,
    policy: FormatPolicy,
) -> impl FnMut(
    usize,
    &ObjectRef,
    DecodedObject,
) -> Result<DagPathStep<DagNode>, StepError<DagNodeNavError>>
+ 'a {
    move |depth, _obj_ref, decoded| {
        let node =
            decode_dag_node_object(&decoded, &bounds, policy).map_err(StepError::InvalidObject)?;
        if depth < path.len() {
            let wanted = path[depth].as_ref();
            match node {
                DagNode::Branch(children) => {
                    let child = children
                        .get(wanted)
                        .ok_or_else(|| {
                            StepError::Application(DagNodeNavError::MissingChild(wanted.to_vec()))
                        })?
                        .clone();
                    Ok(DagPathStep::Next(child))
                }
                DagNode::Leaf(_) => Err(StepError::Application(DagNodeNavError::UnexpectedLeaf)),
            }
        } else {
            Ok(DagPathStep::Done(node))
        }
    }
}
