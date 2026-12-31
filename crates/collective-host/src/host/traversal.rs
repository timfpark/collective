//! Verified link reachability, reader-guided DAG traversal, and blind subtree fetches.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use collective_object::{Cid, DecodedObject, ObjectError, ObjectRef};
use collective_runtime::CancellationToken;

use super::{
    AccessGrantResolver, DagPathOutcome, DagPathStep, DagSubtreeBytesOutcome, DagSubtreeOutcome,
    DagTraversalError, Host, ReadCancel, ReadError, ReadState, StepError,
};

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

impl Host {
    /// Return the complete set of bare [`Cid`]s reachable from `root_cid`
    /// (`Objects(root_cid)`) strictly from this host's maintained verified
    /// reachability index (zero [`collective_storage::LocalStore`] I/O, zero decryption keys), or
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
    /// - [`crate::CachePolicy::OpportunisticDurable`] flushes once after the full
    ///   path succeeds, and
    /// - partial-path failures always return `Err` with exact accumulated
    ///   [`crate::ReadTelemetry`].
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

    /// Generic Merkle DAG path resolution starting from an [`collective_object::AccessEnvelope`]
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

    /// Generic Merkle DAG path resolution via an [`collective_object::AccessEnvelope`] CID bound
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
    /// [`collective_object::AccessEnvelope`] CID (ADR 0010).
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
    /// [`collective_object::AccessEnvelope`] CID bound to both [`Host::shutdown`] and an explicit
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
    /// following **only** visible [`collective_object::ObjectEnvelope::links`] in breadth-first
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
