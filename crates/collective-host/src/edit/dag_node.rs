//! Built-in canonical draft [`DagNode`] edit codec, mutation types, and
//! [`Host`] `DagNode` encode, read, path-resolution, and edit helpers.

use std::collections::BTreeMap;
use std::fmt;

use collective_object::{
    Cid, CompressionCodec, DecodedObject, EncodedObject, FormatPolicy, ObjectBounds, ObjectError,
    ObjectRef,
};
use collective_runtime::CancellationToken;

use crate::dag::{DagNode, decode_dag_node_object, encode_dag_node, encode_dag_node_object};
use crate::host::{
    AccessGrantResolver, DagPathOutcome, DagPathStep, DagTraversalError, Host, ObjectEncryption,
    ReadCancel, ReadError, ReadState, ReadTelemetry, StepError,
};

use super::types::{
    DagEditCodec, DagEditOutcome, DagMutation, DagPathEdit, EditError, EditOptions, EncodedNodeSpec,
};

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
    /// Verified [`collective_object::AccessEnvelope`] CID when opened via an access envelope, or
    /// `None` otherwise.
    pub envelope_cid: Option<Cid>,
    /// Read telemetry accumulated while retrieving this node (and envelope).
    pub telemetry: ReadTelemetry,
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

    /// Local-first verified [`DagNode`] read opened via an [`collective_object::AccessEnvelope`]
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

    /// Local-first verified [`DagNode`] read via an [`collective_object::AccessEnvelope`] CID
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

    /// Resolve a [`DagNode`] path starting from an [`collective_object::AccessEnvelope`] CID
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

    /// Resolve a [`DagNode`] path via an [`collective_object::AccessEnvelope`] CID bound to both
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

    // -----------------------------------------------------------------------
    // Internal edit and DagNode read helpers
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
