//! Deterministic, bounded, cycle-safe (`BTreeSet<Cid>`) commit-history
//! traversal on [`Host`] (ADR 0003, ADR 0010, ADR 0013).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::pin::pin;

use collective_object::{
    Cid, Commit, CommitParentRef, DecodedObject, ObjectError, ObjectKey, ObjectRef,
    decode_access_envelope_object, decode_commit, decode_commit_object_for_ref,
    verify_commit_codec, verify_commit_links,
};
use collective_runtime::{BoxFuture, CancellationToken, Either, select_biased};
use collective_storage::LocalStoreError;

use crate::host::{
    AccessGrantResolver, DagTraversalError, Host, ReadCancel, ReadError, ReadState, ReadTelemetry,
    StepError, map_local_decode_error,
};
use crate::peer::{PeerClientError, validate_cid_verifiable};

/// Default hard upper bound on verified commits visited by
/// [`Host::walk_commit_history`].
pub const DEFAULT_MAX_HISTORY_WALK_COMMITS: usize = 1_024;

/// Options controlling [`Host::walk_commit_history`] and
/// [`walk_commit_history_with_loader`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryWalkOptions {
    /// Hard upper bound on verified commits visited during one walk
    /// (defaults to [`DEFAULT_MAX_HISTORY_WALK_COMMITS`]).
    pub max_commits: usize,
    /// Optional hard upper bound on parent-hop depth from the starting commit
    /// (`0` visits only the starting commit; `None` imposes no separate depth
    /// ceiling beyond `max_commits`).
    pub max_depth: Option<usize>,
    /// When `false` (default), traverse strictly from `LocalStore` (`0` peer
    /// traffic) and report unretained historical parents as
    /// [`HistoryParentStopReason::UnavailableLocally`]. When `true`, fall back
    /// to known remote peers for unretained commits.
    pub allow_remote_fetch: bool,
    /// Optional caller-supplied decryption keys for [`CommitParentRef::Bare`]
    /// ancestors (for example, keys previously unwrapped from older
    /// `AccessEnvelope`s) so an authorized reader can walk across bare
    /// ancestry links into retained encrypted commits.
    pub extra_commit_keys: BTreeMap<Cid, ObjectKey>,
}

impl Default for HistoryWalkOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl HistoryWalkOptions {
    /// Construct default [`HistoryWalkOptions`] (bounded to
    /// [`DEFAULT_MAX_HISTORY_WALK_COMMITS`], local-only with `0` peer traffic,
    /// no depth cap, no extra commit keys).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_commits: DEFAULT_MAX_HISTORY_WALK_COMMITS,
            max_depth: None,
            allow_remote_fetch: false,
            extra_commit_keys: BTreeMap::new(),
        }
    }

    /// Set the hard upper bound on verified commits visited during this walk.
    #[must_use]
    pub const fn with_max_commits(mut self, max_commits: usize) -> Self {
        self.max_commits = max_commits;
        self
    }

    /// Set an optional maximum parent-hop depth from the starting commit.
    #[must_use]
    pub const fn with_max_depth(mut self, max_depth: usize) -> Self {
        self.max_depth = Some(max_depth);
        self
    }

    /// Enable or disable remote peer fallback during history traversal.
    #[must_use]
    pub const fn with_allow_remote_fetch(mut self, allow: bool) -> Self {
        self.allow_remote_fetch = allow;
        self
    }

    /// Register a caller-held decryption key for an encrypted ancestor commit
    /// referenced via [`CommitParentRef::Bare`].
    #[must_use]
    pub fn with_extra_commit_key(mut self, cid: Cid, key: ObjectKey) -> Self {
        self.extra_commit_keys.insert(cid, key);
        self
    }

    /// Register multiple caller-held decryption keys for encrypted ancestor
    /// commits referenced via [`CommitParentRef::Bare`].
    #[must_use]
    pub fn with_extra_commit_keys(
        mut self,
        keys: impl IntoIterator<Item = (Cid, ObjectKey)>,
    ) -> Self {
        self.extra_commit_keys.extend(keys);
        self
    }
}

/// Verified commit returned by an injected commit loader during
/// [`walk_commit_history_with_loader`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadedCommit {
    /// `true` if the commit object was stored encrypted (`encryption != none`).
    pub encrypted: bool,
    /// Validated ADR 0013 [`Commit`] entity.
    pub commit: Commit,
}

/// One verified commit visited during [`Host::walk_commit_history`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitHistoryEntry {
    /// Verified bare [`Cid`] of this commit object.
    pub cid: Cid,
    /// 0-based minimum parent-hop depth from the starting commit (`0` for the
    /// starting commit).
    pub depth: usize,
    /// `true` if this commit object was stored encrypted (`encryption != none`).
    pub encrypted: bool,
    /// Validated ADR 0013 [`Commit`] entity.
    pub commit: Commit,
}

/// Non-fatal boundary reason why commit-history or history-index traversal
/// stopped at an ancestor without marking the current commit incomplete or
/// corrupt (ADR 0003, ADR 0013).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HistoryParentStopReason {
    /// Historical commit (or index page) is not retained locally (for example,
    /// retired and garbage-collected on a space-constrained host).
    UnavailableLocally,
    /// Historical commit is retained locally as an encrypted object, but its
    /// descendant referenced it via [`CommitParentRef::Bare`] and no
    /// decryption key was supplied (for example, pre-join history withheld or
    /// eager revocation).
    MissingPermission,
    /// Remote peer fallback was enabled (`allow_remote_fetch = true`) and all
    /// known peers failed to serve the historical object (for example,
    /// `NotFound` after retirement).
    FetchFailed(PeerClientError),
}

/// Historical parent commit where [`Host::walk_commit_history`] stopped
/// cleanly without marking the current commit incomplete or corrupt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoppedParentCommit {
    /// Bare [`Cid`] of the historical parent commit.
    pub cid: Cid,
    /// Minimum parent-hop depth at which this parent was referenced.
    pub depth: usize,
    /// Bare [`Cid`] of the child commit that referenced this parent.
    pub referenced_by: Cid,
    /// Non-fatal reason traversal stopped at this parent.
    pub reason: HistoryParentStopReason,
}

/// Deterministic, bounded, cycle-safe outcome returned by
/// [`Host::walk_commit_history`] and [`Host::walk_commit_history_via_envelope`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitHistoryWalk {
    /// Verified commits visited in deterministic breadth-first writer-parent
    /// order starting from the requested tip (`entries[0]`).
    pub entries: Vec<CommitHistoryEntry>,
    /// Historical parent commits where traversal stopped cleanly (retired
    /// `UnavailableLocally`, withheld `MissingPermission`, or unfetchable
    /// remote parents), in deterministic discovery order.
    pub stopped_parents: Vec<StoppedParentCommit>,
    /// `true` if traversal stopped early because `max_commits` or `max_depth`
    /// was reached while additional unvisited parents remained.
    pub truncated: bool,
    /// Verified `AccessEnvelope` CID when started via
    /// [`Host::walk_commit_history_via_envelope`], or `None` otherwise.
    pub envelope_cid: Option<Cid>,
    /// Aggregate read telemetry across the entire walk.
    pub telemetry: ReadTelemetry,
}

impl CommitHistoryWalk {
    /// Return the bare [`Cid`]s of all verified commits in deterministic
    /// traversal order.
    #[must_use]
    pub fn visited_cids(&self) -> Vec<Cid> {
        self.entries.iter().map(|e| e.cid.clone()).collect()
    }

    /// Return the bare [`Cid`]s of all parents reported as
    /// [`HistoryParentStopReason::UnavailableLocally`].
    #[must_use]
    pub fn unavailable_parents(&self) -> Vec<&Cid> {
        self.stopped_parents
            .iter()
            .filter(|s| matches!(s.reason, HistoryParentStopReason::UnavailableLocally))
            .map(|s| &s.cid)
            .collect()
    }

    /// Return the bare [`Cid`]s of all parents reported as
    /// [`HistoryParentStopReason::MissingPermission`].
    #[must_use]
    pub fn missing_permission_parents(&self) -> Vec<&Cid> {
        self.stopped_parents
            .iter()
            .filter(|s| matches!(s.reason, HistoryParentStopReason::MissingPermission))
            .map(|s| &s.cid)
            .collect()
    }

    /// Return `true` if `cid` was visited and verified during this walk.
    #[must_use]
    pub fn contains_commit(&self, cid: &Cid) -> bool {
        self.entries.iter().any(|e| &e.cid == cid)
    }
}

struct VerifiedCommitMeta {
    entry_idx: usize,
    encrypted: bool,
    key: Option<ObjectKey>,
}

struct QueuedCommitItem {
    cid: Cid,
    depth: usize,
    referenced_by: Option<Cid>,
}

fn enqueue_by_depth(queue: &mut VecDeque<QueuedCommitItem>, item: QueuedCommitItem) {
    if queue.back().is_none_or(|back| back.depth <= item.depth) {
        queue.push_back(item);
        return;
    }
    let insert_pos = queue
        .iter()
        .position(|queued| queued.depth > item.depth)
        .unwrap_or(queue.len());
    queue.insert(insert_pos, item);
}

fn check_verified_parent_consistency(
    effective_ref: &ObjectRef,
    meta: &VerifiedCommitMeta,
) -> Result<(), ObjectError> {
    if !meta.encrypted && effective_ref.is_keyed() {
        return Err(ObjectError::ReferenceCodecMismatch);
    }
    if meta.encrypted
        && let (Some(new_key), Some(existing_key)) = (effective_ref.key(), meta.key.as_ref())
        && new_key != existing_key
    {
        return Err(ObjectError::DecryptionFailed);
    }
    Ok(())
}

struct CommitWalkState<'a> {
    options: &'a HistoryWalkOptions,
    visited_cids: BTreeSet<Cid>,
    verified_meta: BTreeMap<Cid, VerifiedCommitMeta>,
    discovered_keys: BTreeMap<Cid, ObjectKey>,
    queued_refs: BTreeMap<Cid, ObjectRef>,
    queue: VecDeque<QueuedCommitItem>,
    stopped_map: BTreeMap<Cid, (usize, StoppedParentCommit)>,
    next_stop_order: usize,
    entries: Vec<CommitHistoryEntry>,
}

impl<'a> CommitWalkState<'a> {
    fn new(start: &ObjectRef, options: &'a HistoryWalkOptions) -> Self {
        let start_cid = start.cid().clone();
        let mut discovered_keys = BTreeMap::new();
        if let Some(key) = start.key() {
            discovered_keys.insert(start_cid.clone(), key.clone());
        }
        let mut queued_refs = BTreeMap::new();
        queued_refs.insert(start_cid.clone(), start.clone());
        let mut queue = VecDeque::new();
        queue.push_back(QueuedCommitItem {
            cid: start_cid,
            depth: 0,
            referenced_by: None,
        });
        Self {
            options,
            visited_cids: BTreeSet::new(),
            verified_meta: BTreeMap::new(),
            discovered_keys,
            queued_refs,
            queue,
            stopped_map: BTreeMap::new(),
            next_stop_order: 0,
            entries: Vec::new(),
        }
    }

    fn expand_and_propagate_parents(&mut self, initial_entry_idx: usize) -> Result<(), ReadError> {
        let mut prop_queue: VecDeque<usize> = VecDeque::new();
        prop_queue.push_back(initial_entry_idx);

        while let Some(entry_idx) = prop_queue.pop_front() {
            let child_cid = self.entries[entry_idx].cid.clone();
            let next_depth = self.entries[entry_idx].depth.saturating_add(1);
            let parent_count = self.entries[entry_idx].commit.parents().len();

            // Preserve exact writer parent order (first-parent mainline semantics).
            for parent_idx in 0..parent_count {
                let parent = self.entries[entry_idx].commit.parents()[parent_idx].clone();
                let parent_cid = parent.cid();
                let effective_ref = match &parent {
                    CommitParentRef::Keyed { cid, key } => {
                        if let Some(prev_key) = self.discovered_keys.get(cid) {
                            if prev_key != key {
                                return Err(ReadError::Object {
                                    cid: cid.clone(),
                                    source: ObjectError::DecryptionFailed,
                                    telemetry: ReadTelemetry::default(),
                                });
                            }
                        } else {
                            self.discovered_keys.insert(cid.clone(), key.clone());
                        }
                        ObjectRef::keyed(cid.clone(), key.clone())
                    }
                    CommitParentRef::Bare { cid } => match self
                        .options
                        .extra_commit_keys
                        .get(cid)
                        .or_else(|| self.discovered_keys.get(cid))
                    {
                        Some(key) => ObjectRef::keyed(cid.clone(), key.clone()),
                        None => ObjectRef::public(cid.clone()),
                    },
                };

                // 1. Already visited & verified (diamond or synthetic cycle):
                //    verify consistency and propagate strictly shorter paths
                //    through already-decoded parent lists without reloading or
                //    recounting the verified commit.
                if self.visited_cids.contains(parent_cid) {
                    if let Some(meta) = self.verified_meta.get(parent_cid) {
                        check_verified_parent_consistency(&effective_ref, meta).map_err(
                            |source| ReadError::Object {
                                cid: parent_cid.clone(),
                                source,
                                telemetry: ReadTelemetry::default(),
                            },
                        )?;
                        let parent_entry_idx = meta.entry_idx;
                        if next_depth < self.entries[parent_entry_idx].depth {
                            self.entries[parent_entry_idx].depth = next_depth;
                            prop_queue.push_back(parent_entry_idx);
                        }
                    }
                    continue;
                }

                // 2. Already queued: check key consistency, upgrade Bare -> Keyed,
                //    and preserve minimum discovered depth if a shorter path arrived.
                if let Some(existing_ref) = self.queued_refs.get_mut(parent_cid) {
                    match (&*existing_ref, &effective_ref) {
                        (ObjectRef::Keyed { key: k1, .. }, ObjectRef::Keyed { key: k2, .. })
                            if k1 != k2 =>
                        {
                            return Err(ReadError::Object {
                                cid: parent_cid.clone(),
                                source: ObjectError::DecryptionFailed,
                                telemetry: ReadTelemetry::default(),
                            });
                        }
                        (ObjectRef::Public { .. }, ObjectRef::Keyed { .. }) => {
                            *existing_ref = effective_ref;
                        }
                        _ => {}
                    }
                    if let Some(pos) = self
                        .queue
                        .iter()
                        .position(|queued| &queued.cid == parent_cid)
                        && self.queue[pos].depth > next_depth
                    {
                        let mut existing_item = self
                            .queue
                            .remove(pos)
                            .expect("queued index came from position search");
                        existing_item.depth = next_depth;
                        existing_item.referenced_by = Some(child_cid.clone());
                        enqueue_by_depth(&mut self.queue, existing_item);
                    }
                    continue;
                }

                // 3. Previously stopped: if a later branch delivers a Keyed ref
                //    for a parent that stopped with MissingPermission, upgrade it
                //    while preserving its minimum discovered depth.
                if let Some((_, stopped)) = self.stopped_map.get_mut(parent_cid) {
                    if matches!(stopped.reason, HistoryParentStopReason::MissingPermission)
                        && effective_ref.is_keyed()
                    {
                        let upgraded_depth = stopped.depth.min(next_depth);
                        let referenced_by = if stopped.depth <= next_depth {
                            stopped.referenced_by.clone()
                        } else {
                            child_cid.clone()
                        };
                        self.stopped_map.remove(parent_cid);
                        if self
                            .options
                            .max_depth
                            .is_some_and(|limit| upgraded_depth > limit)
                            || self.entries.len() >= self.options.max_commits
                        {
                            continue;
                        }
                        self.queued_refs.insert(parent_cid.clone(), effective_ref);
                        enqueue_by_depth(
                            &mut self.queue,
                            QueuedCommitItem {
                                cid: parent_cid.clone(),
                                depth: upgraded_depth,
                                referenced_by: Some(referenced_by),
                            },
                        );
                    } else if next_depth < stopped.depth {
                        stopped.depth = next_depth;
                        stopped.referenced_by = child_cid.clone();
                    }
                    continue;
                }

                // 4. Brand-new parent: enforce max_depth and max_commits bounds.
                if self
                    .options
                    .max_depth
                    .is_some_and(|limit| next_depth > limit)
                    || self.entries.len() >= self.options.max_commits
                {
                    continue;
                }

                self.queued_refs.insert(parent_cid.clone(), effective_ref);
                enqueue_by_depth(
                    &mut self.queue,
                    QueuedCommitItem {
                        cid: parent_cid.clone(),
                        depth: next_depth,
                        referenced_by: Some(child_cid.clone()),
                    },
                );
            }
        }
        Ok(())
    }

    fn has_unexplored_history(&self) -> bool {
        self.entries.iter().any(|entry| {
            entry.commit.parents().iter().any(|parent| {
                let cid = parent.cid();
                !self.visited_cids.contains(cid) && !self.stopped_map.contains_key(cid)
            })
        })
    }
}

/// Async commit-loading seam consumed by [`walk_commit_history_with_loader`]
/// (analogous to [`collective_storage::EnvelopeLookup`]).
pub trait CommitLoader: Send {
    /// Load and verify the commit referenced by `reference` at `depth`.
    fn load_commit<'a>(
        &'a mut self,
        depth: usize,
        reference: &'a ObjectRef,
    ) -> BoxFuture<'a, Result<LoadedCommit, ReadError>>;
}

/// Synchronous closure adapter implementing [`CommitLoader`] for lightweight
/// deterministic tests (for example, synthetic parent cycles).
pub struct FnCommitLoader<F>(F);

impl<F> FnCommitLoader<F>
where
    F: FnMut(usize, &ObjectRef) -> Result<LoadedCommit, ReadError> + Send,
{
    /// Wrap a synchronous lookup closure as a [`CommitLoader`].
    #[must_use]
    pub const fn new(f: F) -> Self {
        Self(f)
    }
}

impl<F> CommitLoader for FnCommitLoader<F>
where
    F: FnMut(usize, &ObjectRef) -> Result<LoadedCommit, ReadError> + Send,
{
    fn load_commit<'a>(
        &'a mut self,
        depth: usize,
        reference: &'a ObjectRef,
    ) -> BoxFuture<'a, Result<LoadedCommit, ReadError>> {
        let result = (self.0)(depth, reference);
        Box::pin(async move { result })
    }
}

/// Deterministic, bounded, cycle-safe (`BTreeSet<Cid>`) commit-history graph
/// traversal engine over an injected [`CommitLoader`] (ADR 0003, ADR 0010,
/// ADR 0013).
///
/// Used directly by [`Host::walk_commit_history`] and also callable with
/// lightweight deterministic mock loaders (for example, [`FnCommitLoader`] to
/// test synthetic parent cycles independently of cryptographic hash preimage
/// resistance).
///
/// # Errors
///
/// - Propagates any [`ReadError`] on the starting commit (`depth == 0`).
/// - Propagates hard integrity, confidentiality-downgrade
///   (`ReferenceCodecMismatch`), key-in-plaintext (`KeyInPlaintext`),
///   key-mismatch (`DecryptionFailed`), writer-fault (`LinkMismatch`,
///   `MalformedEncoding`, `BoundsExceeded`), storage, and cancellation errors
///   on any ancestor commit.
/// - Cleanly records retired/unretained (`UnavailableLocally`), bare-linked
///   encrypted (`MissingPermission`), and unfetchable remote (`FetchFailed`)
///   ancestor commits in [`CommitHistoryWalk::stopped_parents`].
pub async fn walk_commit_history_with_loader<L: CommitLoader + ?Sized>(
    start: &ObjectRef,
    options: &HistoryWalkOptions,
    loader: &mut L,
) -> Result<CommitHistoryWalk, ReadError> {
    if options.max_commits == 0 {
        return Ok(CommitHistoryWalk {
            entries: Vec::new(),
            stopped_parents: Vec::new(),
            truncated: true,
            envelope_cid: None,
            telemetry: ReadTelemetry::default(),
        });
    }

    let mut state = CommitWalkState::new(start, options);

    while let Some(item) = state.queue.pop_front() {
        let current_ref = state
            .queued_refs
            .remove(&item.cid)
            .expect("queued CID must have an active ObjectRef");

        if state.entries.len() >= options.max_commits {
            break;
        }

        let loaded = match loader.load_commit(item.depth, &current_ref).await {
            Ok(loaded) => loaded,
            Err(err) => {
                let Some(referenced_by) = item.referenced_by else {
                    return Err(err);
                };
                let stop_reason = match err {
                    ReadError::UnavailableLocally { .. } => {
                        Some(HistoryParentStopReason::UnavailableLocally)
                    }
                    ReadError::Object {
                        source: ObjectError::MissingPermission,
                        ..
                    } if !current_ref.is_keyed() => {
                        Some(HistoryParentStopReason::MissingPermission)
                    }
                    ReadError::FetchFailed { last_error, .. } => {
                        Some(HistoryParentStopReason::FetchFailed(last_error))
                    }
                    other => return Err(other),
                };
                if let Some(reason) = stop_reason {
                    state
                        .stopped_map
                        .entry(item.cid.clone())
                        .or_insert_with(|| {
                            let order = state.next_stop_order;
                            state.next_stop_order = state.next_stop_order.saturating_add(1);
                            (
                                order,
                                StoppedParentCommit {
                                    cid: item.cid.clone(),
                                    depth: item.depth,
                                    referenced_by,
                                    reason,
                                },
                            )
                        });
                    continue;
                }
                unreachable!("non-stopped errors return early");
            }
        };

        let entry_idx = state.entries.len();
        state.visited_cids.insert(item.cid.clone());
        state.verified_meta.insert(
            item.cid.clone(),
            VerifiedCommitMeta {
                entry_idx,
                encrypted: loaded.encrypted,
                key: current_ref.key().cloned(),
            },
        );
        state.entries.push(CommitHistoryEntry {
            cid: item.cid,
            depth: item.depth,
            encrypted: loaded.encrypted,
            commit: loaded.commit,
        });
        state.expand_and_propagate_parents(entry_idx)?;
    }

    let truncated = state.has_unexplored_history();
    let mut ordered_stops: Vec<(usize, StoppedParentCommit)> =
        state.stopped_map.into_values().collect();
    ordered_stops.sort_by_key(|(order, _)| *order);
    let stopped_parents = ordered_stops.into_iter().map(|(_, stop)| stop).collect();

    Ok(CommitHistoryWalk {
        entries: state.entries,
        stopped_parents,
        truncated,
        envelope_cid: None,
        telemetry: ReadTelemetry::default(),
    })
}

impl Host {
    /// Deterministic, bounded, cycle-safe (`BTreeSet<Cid>`) commit-history
    /// walk starting at `start` (ADR 0003, ADR 0010, ADR 0013).
    ///
    /// Traverses payload-only [`Commit::parents`] in breadth-first writer
    /// parent order (supporting genesis, linear chains, and multi-parent
    /// merges). Cleanly reports retired/unretained parents as
    /// [`HistoryParentStopReason::UnavailableLocally`] and bare-linked
    /// encrypted parents without keys as
    /// [`HistoryParentStopReason::MissingPermission`] without marking the
    /// current commit incomplete or corrupt, while hard-failing on
    /// confidentiality downgrades (`ReferenceCodecMismatch`), key-in-plaintext
    /// (`KeyInPlaintext`), link mismatches, or corruption.
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] if `start` cannot be read/verified or any hard
    /// integrity, confidentiality-downgrade, writer-fault, storage, or
    /// cancellation error occurs.
    pub async fn walk_commit_history(
        &self,
        start: &ObjectRef,
        options: &HistoryWalkOptions,
    ) -> Result<CommitHistoryWalk, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.walk_commit_history_inner(start, None, options, &cancel, &mut ReadState::default())
            .await
    }

    /// Bounded, cycle-safe commit-history walk bound to both
    /// [`Host::shutdown`] and an explicit caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as
    /// [`Self::walk_commit_history`].
    pub async fn walk_commit_history_with_cancel(
        &self,
        start: &ObjectRef,
        options: &HistoryWalkOptions,
        caller_cancel: CancellationToken,
    ) -> Result<CommitHistoryWalk, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.walk_commit_history_inner(start, None, options, &cancel, &mut ReadState::default())
            .await
    }

    /// Bounded, cycle-safe commit-history walk starting from an
    /// `AccessEnvelope` (`E_i -> C_i -> ...`, ADR 0010, ADR 0013).
    ///
    /// Respects [`HistoryWalkOptions::allow_remote_fetch`] for both the outer
    /// envelope and traversed commits (issuing `0` peer traffic when `false`).
    ///
    /// # Errors
    ///
    /// Returns [`ReadError`] on envelope, permission, downgrade, integrity,
    /// storage, or cancellation failures.
    pub async fn walk_commit_history_via_envelope(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        options: &HistoryWalkOptions,
    ) -> Result<CommitHistoryWalk, ReadError> {
        let cancel = ReadCancel::host_only(self.tasks.cancellation_token().child_token());
        self.walk_commit_history_via_envelope_inner(envelope_cid, resolver, options, &cancel)
            .await
    }

    /// Bounded, cycle-safe commit-history walk starting from an
    /// `AccessEnvelope`, bound to both [`Host::shutdown`] and an explicit
    /// caller [`CancellationToken`].
    ///
    /// # Errors
    ///
    /// Returns the same [`ReadError`] variants as
    /// [`Self::walk_commit_history_via_envelope`].
    pub async fn walk_commit_history_via_envelope_with_cancel(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        options: &HistoryWalkOptions,
        caller_cancel: CancellationToken,
    ) -> Result<CommitHistoryWalk, ReadError> {
        let cancel =
            ReadCancel::combined(self.tasks.cancellation_token().child_token(), caller_cancel);
        self.walk_commit_history_via_envelope_inner(envelope_cid, resolver, options, &cancel)
            .await
    }

    async fn walk_commit_history_via_envelope_inner(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        options: &HistoryWalkOptions,
        cancel: &ReadCancel,
    ) -> Result<CommitHistoryWalk, ReadError> {
        let mut state = ReadState::default();
        let commit_ref = if options.allow_remote_fetch {
            let (commit_ref, _env) = self
                .fetch_and_unwrap_envelope(envelope_cid, resolver, cancel, &mut state)
                .await?;
            commit_ref
        } else {
            self.unwrap_envelope_local_only(envelope_cid, resolver, cancel, &mut state)
                .await?
        };
        self.walk_commit_history_inner(
            &commit_ref,
            Some(envelope_cid.clone()),
            options,
            cancel,
            &mut state,
        )
        .await
    }

    async fn unwrap_envelope_local_only(
        &self,
        envelope_cid: &Cid,
        resolver: &dyn AccessGrantResolver,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<ObjectRef, ReadError> {
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        if let Err(source) = validate_cid_verifiable(envelope_cid, self.config.policy) {
            return Err(ReadError::Object {
                cid: envelope_cid.clone(),
                source,
                telemetry: state.telemetry,
            });
        }
        let raw_bytes = match select_biased(
            pin!(cancel.cancelled()),
            pin!(self.store.get_object(envelope_cid)),
        )
        .await
        {
            Either::First(()) => {
                return Err(ReadError::Cancelled {
                    telemetry: state.telemetry,
                });
            }
            Either::Second(Ok(bytes)) => {
                state.telemetry.local_hits = state.telemetry.local_hits.saturating_add(1);
                bytes
            }
            Either::Second(Err(LocalStoreError::UnavailableLocally)) => {
                return Err(ReadError::UnavailableLocally {
                    cid: envelope_cid.clone(),
                    telemetry: state.telemetry,
                });
            }
            Either::Second(Err(source)) => {
                return Err(ReadError::LocalStore {
                    cid: envelope_cid.clone(),
                    source,
                    telemetry: state.telemetry,
                });
            }
        };

        let (_, envelope) = decode_access_envelope_object(
            envelope_cid,
            &raw_bytes,
            1,
            &self.config.bounds,
            self.config.policy,
        )
        .map_err(|source| map_local_decode_error(envelope_cid, source, state.telemetry))?;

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
                Ok(root_ref)
            }
            None => Err(ReadError::Object {
                cid: envelope_cid.clone(),
                source: ObjectError::MissingPermission,
                telemetry: state.telemetry,
            }),
        }
    }

    async fn walk_commit_history_inner(
        &self,
        start: &ObjectRef,
        envelope_cid: Option<Cid>,
        options: &HistoryWalkOptions,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<CommitHistoryWalk, ReadError> {
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        if let Err(source) = self.config.commit_bounds.validate() {
            return Err(ReadError::Object {
                cid: start.cid().clone(),
                source,
                telemetry: state.telemetry,
            });
        }

        let mut loader = HostCommitLoader {
            host: self,
            allow_remote_fetch: options.allow_remote_fetch,
            cancel,
            state,
        };
        let walk_result = walk_commit_history_with_loader(start, options, &mut loader).await;
        let state = loader.state;
        let mut walk = match walk_result {
            Ok(walk) => walk,
            Err(err) => return Err(attach_telemetry(err, state.telemetry)),
        };

        if let Some(last) = walk.entries.last() {
            self.flush_cached_reads(&last.cid, cancel, state).await?;
        }
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }

        walk.envelope_cid = envelope_cid;
        walk.telemetry = state.telemetry;
        Ok(walk)
    }

    async fn load_commit_for_walk(
        &self,
        depth: usize,
        reference: &ObjectRef,
        allow_remote_fetch: bool,
        cancel: &ReadCancel,
        state: &mut ReadState,
    ) -> Result<LoadedCommit, ReadError> {
        if cancel.is_cancelled() {
            return Err(ReadError::Cancelled {
                telemetry: state.telemetry,
            });
        }
        if let Err(source) = validate_cid_verifiable(reference.cid(), self.config.policy) {
            return Err(ReadError::Object {
                cid: reference.cid().clone(),
                source,
                telemetry: state.telemetry,
            });
        }

        if !allow_remote_fetch {
            let raw_bytes = match select_biased(
                pin!(cancel.cancelled()),
                pin!(self.store.get_object(reference.cid())),
            )
            .await
            {
                Either::First(()) => {
                    return Err(ReadError::Cancelled {
                        telemetry: state.telemetry,
                    });
                }
                Either::Second(Ok(bytes)) => {
                    state.telemetry.local_hits = state.telemetry.local_hits.saturating_add(1);
                    bytes
                }
                Either::Second(Err(LocalStoreError::UnavailableLocally)) => {
                    return Err(ReadError::UnavailableLocally {
                        cid: reference.cid().clone(),
                        telemetry: state.telemetry,
                    });
                }
                Either::Second(Err(source)) => {
                    return Err(ReadError::LocalStore {
                        cid: reference.cid().clone(),
                        source,
                        telemetry: state.telemetry,
                    });
                }
            };

            let (decoded, commit) = decode_commit_object_for_ref(
                reference,
                &raw_bytes,
                &self.config.bounds,
                &self.config.commit_bounds,
                self.config.policy,
            )
            .map_err(|source| map_local_decode_error(reference.cid(), source, state.telemetry))?;
            self.record_verified_links(reference.cid().clone(), decoded.links());
            return Ok(LoadedCommit {
                encrypted: decoded.codec_header().is_encrypted(),
                commit,
            });
        }

        let bounds = self.config.bounds;
        let commit_bounds = self.config.commit_bounds;
        let policy = self.config.policy;
        let mut step = |_depth: usize, _ref: &ObjectRef, decoded: DecodedObject| {
            let encrypted = decoded.codec_header().is_encrypted();
            let commit = decode_commit(decoded.entity_bytes(), &bounds, &commit_bounds, policy)
                .map_err(StepError::<std::convert::Infallible>::InvalidObject)?;
            verify_commit_codec(&decoded.codec_header(), &commit)
                .map_err(StepError::<std::convert::Infallible>::InvalidObject)?;
            verify_commit_links(decoded.envelope(), &commit)
                .map_err(StepError::<std::convert::Infallible>::InvalidObject)?;
            Ok(LoadedCommit { encrypted, commit })
        };

        match self
            .resolve_and_run_step(depth, reference, cancel, state, &mut step)
            .await
        {
            Ok(loaded) => Ok(loaded),
            Err(
                DagTraversalError::Read { source, .. } | DagTraversalError::AccessEnvelope(source),
            ) => Err(source),
            Err(DagTraversalError::Callback { error, .. }) => match error {},
        }
    }
}

struct HostCommitLoader<'a> {
    host: &'a Host,
    allow_remote_fetch: bool,
    cancel: &'a ReadCancel,
    state: &'a mut ReadState,
}

impl CommitLoader for HostCommitLoader<'_> {
    fn load_commit<'a>(
        &'a mut self,
        depth: usize,
        reference: &'a ObjectRef,
    ) -> BoxFuture<'a, Result<LoadedCommit, ReadError>> {
        Box::pin(async move {
            self.host
                .load_commit_for_walk(
                    depth,
                    reference,
                    self.allow_remote_fetch,
                    self.cancel,
                    self.state,
                )
                .await
        })
    }
}

fn attach_telemetry(err: ReadError, telemetry: ReadTelemetry) -> ReadError {
    match err {
        ReadError::UnavailableLocally { cid, .. } => {
            ReadError::UnavailableLocally { cid, telemetry }
        }
        ReadError::FetchFailed {
            cid, last_error, ..
        } => ReadError::FetchFailed {
            cid,
            last_error,
            telemetry,
        },
        ReadError::Object { cid, source, .. } => ReadError::Object {
            cid,
            source,
            telemetry,
        },
        ReadError::Recovery { cid, source, .. } => ReadError::Recovery {
            cid,
            source,
            telemetry,
        },
        ReadError::LocalStore { cid, source, .. } => ReadError::LocalStore {
            cid,
            source,
            telemetry,
        },
        ReadError::Cancelled { .. } => ReadError::Cancelled { telemetry },
    }
}
