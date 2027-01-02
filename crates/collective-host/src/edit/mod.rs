//! Generic schema-agnostic Merkle DAG bottom-up path-rewrite edits and
//! built-in draft [`crate::DagNode`] orchestration on [`Host`] (ADRs 0001, 0002,
//! 0003, 0008, 0009, and 0010).
//!
//! All edit operations stay strictly schema-agnostic (zero file, directory,
//! book, or page semantics):
//! - [`Host::edit_dag`] rewrites **only** the affected ancestor path(s) up to
//!   a new root `R2` for any caller-supplied [`DagEditCodec`], copying all
//!   unchanged sibling [`ObjectRef`] values verbatim without re-fetching or
//!   re-encoding them.
//! - [`Host::edit_dag_node`] and [`Host::edit_dag_nodes`] apply the same
//!   engine directly over canonical draft [`crate::DagNode`] trees.
//! - No-op edits producing `R2.cid() == R1.cid()` are rejected with
//!   [`EditError::NoOpEdit`] before mutating [`collective_storage::LocalStore`]
//!   (ADR 0008).
//!
//! Immutable commit history orchestration lives in [`crate::commit`] per
//! ADR 0013.
//!
//! Submodules:
//! - `types`: generic edit specifications, [`DagEditCodec`], options,
//!   [`EditDiff`], [`DagEditOutcome`], and [`EditError`].
//! - `dag_node`: built-in canonical draft [`crate::DagNode`] codec, edit/read
//!   types, and [`Host`] `DagNode` read/path/edit helpers.
//! - `engine`: bottom-up merged path-rewrite trie, ancestor decode/re-encode
//!   loop, target mutation application, and remote-fetch staging.
//! - `diff`: exact and uncertain `Objects(R2) \ Objects(R1)` reachability
//!   diff accounting and newly-introduced subtree verification.

mod dag_node;
mod diff;
mod engine;
mod types;

use std::fmt;

use collective_object::ObjectRef;
use collective_runtime::CancellationToken;

use crate::host::{Host, ReadCancel};

pub use self::dag_node::{
    DagNodeCodec, DagNodeEdit, DagNodeEditOp, DagNodeNavError, DagNodeReadOutcome, LeafTransformFn,
};
pub use self::types::{
    DagEditCodec, DagEditOutcome, DagMutation, DagPathEdit, DagTransformFn, EditDiff, EditError,
    EditOptions, EncodedNodeSpec,
};

impl Host {
    /// Generic schema-agnostic bottom-up Merkle DAG path rewrite (`R1 -> R2`)
    /// (ADRs 0001, 0002, 0003, 0008, 0009, and 0010).
    ///
    /// Applies one or more non-overlapping path mutations in a single merged
    /// pass:
    /// - reads locally by default; with [`EditOptions::allow_remote_fetch`],
    ///   stages remote cache candidates until the final write transaction,
    /// - rewrites **only** the affected ancestor path(s) up to a new root
    ///   `R2`, copying all unchanged sibling [`ObjectRef`] values verbatim
    ///   without reading or re-encoding untouched sibling subtrees,
    /// - uses fresh random keys and nonces for newly written objects in
    ///   [`crate::ObjectEncryption::Keyed`] mode while preserving existing
    ///   [`ObjectRef::Keyed`] capabilities for unchanged siblings (ADR 0010
    ///   lazy revocation),
    /// - rejects no-op edits where `R2.cid() == R1.cid()` (ADR 0008) before
    ///   mutating `LocalStore`,
    /// - optionally wraps a keyed `R2` in an updated recipient-anonymous
    ///   [`collective_object::AccessEnvelope`] `E2`,
    /// - verifies newly introduced subtrees before writing, persists reachable
    ///   objects, pins `R2` (and `E2`) if configured, and calls
    ///   `LocalStore::flush()` with rollback on failure.
    ///
    /// [`DagEditOutcome::diff`] counts `Objects(R2) \ Objects(R1)`, not
    /// writes. In a mixed batch, even an unchanged [`DagMutation::ReplaceRef`]
    /// can supply missing reachable objects already belonging to `R1`.
    /// The host uses [`EditOptions::previous_root_members`] when supplied,
    /// otherwise combining its verified index (see [`Self::edition_members`])
    /// with links observed during the edit. If the difference cannot be
    /// determined exactly, the result is [`EditDiff::Uncertain`]. Set
    /// [`EditOptions::require_exact_diff`] to fail before writing instead.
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
}
