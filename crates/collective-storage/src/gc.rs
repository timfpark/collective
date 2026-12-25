//! Pure deterministic, blind-host mark-and-sweep garbage-collection
//! reachability and sweep planner (ADRs 0001, 0002, 0003, 0008, 0009, 0010,
//! 0013, and 0014).
//!
//! Operates strictly over bare [`Cid`] values and host-visible
//! [`ObjectEnvelope::links`] — never decryption keys, `ObjectRef`
//! capabilities, payload-only commit parents, or application entity schemas.
//!
//! Key safety invariants:
//! - **Per-retention stop boundaries:** each [`GcRetention::BoundedGraph`]
//!   evaluates its own traversal with isolated visited state so a stop
//!   boundary on one path can never hide a separate retention of that CID (or
//!   its descendants) on another path.
//! - **Verified exact retained sets:** [`GcRetention::ExactCids`] protects
//!   pre-verified bare CID sets (such as verified shard `M(S)` inventories,
//!   active read-cache reservations, or surviving in-flight writes) without
//!   requiring external stop targets or uncached descendants to exist locally.
//! - **Fail closed before sweeping:** whenever any retained graph traversal
//!   cannot be completely established (unavailable retained object, unfamiliar
//!   `envelope_version` / `UnknownChildren`, or unverifiable CID under active
//!   [`FormatPolicy`]), [`GcSweepPlan::sweep_cids`] is guaranteed empty and
//!   unverified candidates are placed in [`GcSweepPlan::uncertain_cids`].
//! - **Zero pinned evictions (`pinned_eviction_count == 0`):** every CID in
//!   `pinned_cids` is marked live and strictly excluded from both
//!   `sweep_cids` and `uncertain_cids`.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use collective_object::{
    Cid, EnvelopeVersion, FormatPolicy, ObjectBounds, ObjectEnvelope, ObjectError, ShardDescriptor,
    VerifiedManifest, verify_and_decode_envelope,
};

use crate::completeness::EnvelopeLookup;
use crate::contract::LocalStore;
use crate::error::LocalStoreError;
use crate::shard::{ShardInventoryReport, ShardStructuralReport};

/// One blind, bare-[`Cid`] retention source protecting locally stored objects
/// from mark-and-sweep garbage collection (ADRs 0003, 0010, 0013, 0014).
///
/// Every variant uses strictly bare [`Cid`] values and host-visible
/// [`ObjectEnvelope::links`] — never decryption keys or entity schemas.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GcRetention {
    /// Retain every object reachable via host-visible `links` from `root`
    /// without stop boundaries (for example: a pinned edition root, pending
    /// local commit tip, explicitly archived `HistoryIndex` or history pin,
    /// governance `PolicyRecord` chain head, or retained subtree).
    Root(Cid),
    /// Retain every object reachable via host-visible `links` from
    /// `entry_roots`, stopping at `stop_boundaries` without requiring external
    /// stop targets to exist locally or marking stopped CIDs live through this
    /// retention (ADR 0003, ADR 0014).
    ///
    /// Each bounded retention runs with its own isolated visited state so a
    /// stop boundary on one retention never hides a separate retention of that
    /// CID (or its descendants) on another retention.
    BoundedGraph {
        /// Bare entry root [`Cid`]s owned by this partial retention.
        entry_roots: Vec<Cid>,
        /// External bare [`Cid`]s where this retention's traversal stops.
        stop_boundaries: BTreeSet<Cid>,
    },
    /// Retain an exact set of bare [`Cid`]s without traversing their outgoing
    /// links (for example: a verified ADR 0014 shard inventory `M(S)`, active
    /// read-cache reservations, or in-flight writes for surviving roots).
    ExactCids(BTreeSet<Cid>),
}

impl GcRetention {
    /// Retain the full locally reachable visible-link subgraph from `root`.
    #[must_use]
    pub const fn root(root: Cid) -> Self {
        Self::Root(root)
    }

    /// Retain the visible-link subgraph from a single `root`, stopping at
    /// `stop_boundaries`.
    #[must_use]
    pub fn bounded_root(root: Cid, stop_boundaries: impl IntoIterator<Item = Cid>) -> Self {
        Self::BoundedGraph {
            entry_roots: vec![root],
            stop_boundaries: stop_boundaries.into_iter().collect(),
        }
    }

    /// Retain the visible-link subgraph from `entry_roots`, stopping at
    /// `stop_boundaries`.
    #[must_use]
    pub fn bounded_graph(
        entry_roots: impl IntoIterator<Item = Cid>,
        stop_boundaries: impl IntoIterator<Item = Cid>,
    ) -> Self {
        Self::BoundedGraph {
            entry_roots: entry_roots.into_iter().collect(),
            stop_boundaries: stop_boundaries.into_iter().collect(),
        }
    }

    /// Retain an exact set of bare [`Cid`]s without traversing outgoing links.
    #[must_use]
    pub fn exact_cids(cids: impl IntoIterator<Item = Cid>) -> Self {
        Self::ExactCids(cids.into_iter().collect())
    }

    /// Construct a bounded-graph retention matching an ADR 0014
    /// [`ShardDescriptor`]'s `(entry_roots, stop_boundaries)` cut.
    #[must_use]
    pub fn from_shard_descriptor(descriptor: &ShardDescriptor) -> Self {
        Self::BoundedGraph {
            entry_roots: descriptor.entry_roots().to_vec(),
            stop_boundaries: descriptor.stop_boundaries().iter().cloned().collect(),
        }
    }

    /// Construct an exact-CID retention protecting every owned object in a
    /// verified ADR 0014 [`VerifiedManifest`] without traversing external
    /// boundaries.
    #[must_use]
    pub fn from_verified_manifest(manifest: &VerifiedManifest) -> Self {
        Self::ExactCids(
            manifest
                .entries()
                .iter()
                .map(|entry| entry.object_cid().clone())
                .collect(),
        )
    }

    /// Construct an exact-CID retention protecting every locally verified
    /// owned object in an ADR 0014 [`ShardInventoryReport`].
    #[must_use]
    pub fn from_shard_inventory(report: &ShardInventoryReport) -> Self {
        Self::ExactCids(report.verified_objects().clone())
    }

    /// Construct an exact-CID retention protecting every verified owned object
    /// in an ADR 0014 [`ShardStructuralReport`].
    #[must_use]
    pub fn from_shard_structural(report: &ShardStructuralReport) -> Self {
        Self::from_shard_inventory(&report.inventory)
    }
}

/// Reachability blocker preventing safe sweeping because a surviving retained
/// traversal could not be completely established (ADRs 0003, 0009, 0013, 0014).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GcReachabilityBlocker {
    /// A retained root or non-stopped required child is absent locally
    /// (`UnavailableLocally`), so its descendants cannot be proven safe to
    /// delete.
    UnavailableObject {
        /// First encountered unavailable retained CID.
        at: Cid,
    },
    /// A retained object carries an unfamiliar `envelope_version` under the
    /// active [`FormatPolicy`], so its required child links cannot be
    /// determined — never assumed empty (ADR 0003, ADR 0009).
    UnknownChildren {
        /// First encountered retained CID with an unfamiliar envelope version.
        at: Cid,
        /// Unfamiliar [`EnvelopeVersion`] observed.
        version: EnvelopeVersion,
    },
    /// A retained CID (root or non-stopped required child) uses an unsupported
    /// CID version or hash algorithm under the active [`FormatPolicy`], so its
    /// envelope cannot be verified locally (ADR 0009).
    UnverifiableCid {
        /// First encountered unverifiable retained CID.
        at: Cid,
        /// Underlying [`ObjectError`] explaining why the CID is unverifiable.
        source: ObjectError,
    },
}

impl fmt::Display for GcReachabilityBlocker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnavailableObject { at } => write!(
                f,
                "retained object {at} is unavailable locally; cannot establish reachability"
            ),
            Self::UnknownChildren { at, version } => write!(
                f,
                "retained object {at} has unfamiliar envelope version 0x{:02x}; cannot establish reachability",
                version.as_u8()
            ),
            Self::UnverifiableCid { at, source } => write!(
                f,
                "retained CID {at} is unverifiable under active format policy: {source}"
            ),
        }
    }
}

/// Hard integrity, bounds, or canonical-envelope failure encountered while
/// planning mark-and-sweep garbage collection (ADR 0003, ADR 0009).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcPlanError {
    /// Retained CID at which the hard failure occurred.
    pub at: Cid,
    /// Underlying [`ObjectError`].
    pub error: ObjectError,
}

impl fmt::Display for GcPlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "invalid retained object at {} during GC planning: {}",
            self.at, self.error
        )
    }
}

impl std::error::Error for GcPlanError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

impl From<GcPlanError> for LocalStoreError {
    fn from(err: GcPlanError) -> Self {
        Self::CorruptLocalData(err.to_string())
    }
}

/// Error returned by [`plan_gc_sweep_in_store`] and
/// [`plan_gc_sweep_in_store_with_policy`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GcStorePlanError {
    /// A retained object failed canonical envelope, bounds, or policy
    /// validation.
    Object(GcPlanError),
    /// An underlying [`LocalStore`] operation failed (such as I/O error or
    /// local bit-rot [`LocalStoreError::CorruptLocalData`]).
    LocalStore(LocalStoreError),
}

impl fmt::Display for GcStorePlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Object(err) => err.fmt(f),
            Self::LocalStore(err) => write!(f, "local store error during GC planning: {err}"),
        }
    }
}

impl std::error::Error for GcStorePlanError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Object(err) => Some(err),
            Self::LocalStore(err) => Some(err),
        }
    }
}

impl From<GcPlanError> for GcStorePlanError {
    fn from(err: GcPlanError) -> Self {
        Self::Object(err)
    }
}

impl From<LocalStoreError> for GcStorePlanError {
    fn from(err: LocalStoreError) -> Self {
        Self::LocalStore(err)
    }
}

/// Deterministic mark-and-sweep garbage-collection plan computed strictly from
/// bare [`Cid`]s and host-visible [`ObjectEnvelope::links`] (ADRs 0003, 0008,
/// 0009, 0013, and 0014).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcSweepPlan {
    /// All CIDs confirmed live across `pinned_cids` and all [`GcRetention`]
    /// entries, in canonical unsigned-byte lexicographic order.
    pub live_cids: BTreeSet<Cid>,
    /// External stop-boundary CIDs actually reached during bounded-graph
    /// retention traversals (never marked live solely by being stopped on).
    pub encountered_stops: BTreeSet<Cid>,
    /// First reachability blocker encountered during retained traversal, or
    /// `None` when no reachability blocker was observed.
    ///
    /// Whenever `Some(_)` — or whenever [`Self::traversal_complete`] is
    /// `false` or [`Self::hard_error`] is `Some(_)` — [`Self::sweep_cids`] is
    /// guaranteed empty (fail closed) and unreferenced stored candidates are
    /// reported in [`Self::uncertain_cids`] instead.
    pub first_blocker: Option<GcReachabilityBlocker>,
    /// `true` iff every retained graph pass in [`GcSweepPlanner`] was drained
    /// to completion with no pending lookup and no hard lookup/validation
    /// error.
    pub traversal_complete: bool,
    /// First hard envelope lookup or validation error encountered during
    /// retained traversal, if any. Sticky once recorded so callers cannot
    /// accidentally obtain an authorized sweep after ignoring a hard error.
    pub hard_error: Option<GcPlanError>,
    /// All unavailable retained CIDs encountered outside per-retention stop
    /// boundaries.
    pub missing_retained: BTreeSet<Cid>,
    /// All unverifiable retained CIDs encountered outside per-retention stop
    /// boundaries.
    pub unverifiable_retained: BTreeSet<Cid>,
    /// All retained CIDs with unfamiliar envelope versions encountered outside
    /// per-retention stop boundaries.
    pub unknown_children: BTreeSet<Cid>,
    /// Canonically sorted, duplicate-free stored CIDs proven unreferenced and
    /// safe to delete (`stored_cids \ (live_cids ∪ pinned_cids)` when
    /// [`Self::can_sweep`] is `true`; always empty when [`Self::can_sweep`] is
    /// `false` or for any pinned CID).
    pub sweep_cids: Vec<Cid>,
    /// Canonically sorted, duplicate-free stored CIDs outside
    /// `live_cids ∪ pinned_cids` whose orphan status could not be proven
    /// because [`Self::is_reachability_complete`] is `false` (always empty
    /// when [`Self::is_reachability_complete`] is `true`).
    pub uncertain_cids: Vec<Cid>,
}

impl GcSweepPlan {
    /// Return `true` if every retained traversal drained cleanly with zero
    /// reachability blockers and zero hard errors so [`Self::sweep_cids`] may
    /// be swept safely.
    #[must_use]
    pub const fn can_sweep(&self) -> bool {
        self.traversal_complete && self.first_blocker.is_none() && self.hard_error.is_none()
    }

    /// Return `true` if retained reachability was completely established with
    /// zero pending lookups, zero blockers, and zero hard errors.
    #[must_use]
    pub const fn is_reachability_complete(&self) -> bool {
        self.traversal_complete && self.first_blocker.is_none() && self.hard_error.is_none()
    }

    /// Return the first [`GcReachabilityBlocker`], if any.
    #[must_use]
    pub const fn blocker(&self) -> Option<&GcReachabilityBlocker> {
        self.first_blocker.as_ref()
    }

    /// Return the first hard [`GcPlanError`] observed during traversal, if any.
    #[must_use]
    pub const fn hard_error(&self) -> Option<&GcPlanError> {
        self.hard_error.as_ref()
    }
}

fn check_cid_verifiable(cid: &Cid, policy: FormatPolicy) -> Result<(), ObjectError> {
    let version = cid.version();
    if !version.is_supported() || (!policy.allows_draft() && version.is_draft()) {
        return Err(ObjectError::UnsupportedCidVersion { version });
    }
    let algorithm = cid.hash_algorithm();
    if !algorithm.is_supported() || (!policy.allows_draft() && algorithm.is_draft()) {
        return Err(ObjectError::UnsupportedHashAlgorithm { algorithm });
    }
    Ok(())
}

enum CachedEnvelope {
    Links(Vec<Cid>),
    Absent,
    UnknownVersion(EnvelopeVersion),
    Unverifiable(ObjectError),
}

enum PassKind {
    Unbounded,
    Bounded {
        stop_boundaries: BTreeSet<Cid>,
        visited: BTreeSet<Cid>,
    },
}

struct ActivePass {
    kind: PassKind,
    queue: VecDeque<Cid>,
}

struct PendingPass {
    roots: Vec<Cid>,
    stop_boundaries: Option<BTreeSet<Cid>>,
}

/// Pull-driven, zero-I/O deterministic mark-and-sweep GC planner state machine.
///
/// Shared by the pure synchronous [`plan_gc_sweep_with_policy`], the async
/// [`plan_gc_sweep_in_store_with_policy`], and host-level cancellable GC
/// orchestration (`collective-host`) so every caller executes the exact same
/// single mark-and-sweep algorithm.
pub struct GcSweepPlanner {
    bounds: ObjectBounds,
    policy: FormatPolicy,
    pinned_cids: BTreeSet<Cid>,
    pending_passes: VecDeque<PendingPass>,
    active_pass: Option<ActivePass>,
    pending_lookup: Option<Cid>,
    unbounded_visited: BTreeSet<Cid>,
    envelope_cache: BTreeMap<Cid, CachedEnvelope>,
    live_cids: BTreeSet<Cid>,
    encountered_stops: BTreeSet<Cid>,
    first_blocker: Option<GcReachabilityBlocker>,
    hard_error: Option<GcPlanError>,
    missing_retained: BTreeSet<Cid>,
    unverifiable_retained: BTreeSet<Cid>,
    unknown_children: BTreeSet<Cid>,
}

impl GcSweepPlanner {
    /// Construct a new [`GcSweepPlanner`] for `pinned_cids` and `retentions`
    /// under explicit [`ObjectBounds`] and [`FormatPolicy`].
    #[must_use]
    pub fn new(
        pinned_cids: &BTreeSet<Cid>,
        retentions: &[GcRetention],
        bounds: ObjectBounds,
        policy: FormatPolicy,
    ) -> Self {
        let mut live_cids = BTreeSet::new();
        let mut pending_passes = VecDeque::new();

        if !pinned_cids.is_empty() {
            for pin in pinned_cids {
                live_cids.insert(pin.clone());
            }
            pending_passes.push_back(PendingPass {
                roots: pinned_cids.iter().cloned().collect(),
                stop_boundaries: None,
            });
        }

        for retention in retentions {
            match retention {
                GcRetention::Root(cid) => {
                    pending_passes.push_back(PendingPass {
                        roots: vec![cid.clone()],
                        stop_boundaries: None,
                    });
                }
                GcRetention::BoundedGraph {
                    entry_roots,
                    stop_boundaries,
                } => {
                    if !entry_roots.is_empty() {
                        pending_passes.push_back(PendingPass {
                            roots: entry_roots.clone(),
                            stop_boundaries: if stop_boundaries.is_empty() {
                                None
                            } else {
                                Some(stop_boundaries.clone())
                            },
                        });
                    }
                }
                GcRetention::ExactCids(cids) => {
                    for cid in cids {
                        live_cids.insert(cid.clone());
                    }
                }
            }
        }

        Self {
            bounds,
            policy,
            pinned_cids: pinned_cids.clone(),
            pending_passes,
            active_pass: None,
            pending_lookup: None,
            unbounded_visited: BTreeSet::new(),
            envelope_cache: BTreeMap::new(),
            live_cids,
            encountered_stops: BTreeSet::new(),
            first_blocker: None,
            hard_error: None,
            missing_retained: BTreeSet::new(),
            unverifiable_retained: BTreeSet::new(),
            unknown_children: BTreeSet::new(),
        }
    }

    /// Return the first [`GcReachabilityBlocker`] observed so far, if any.
    ///
    /// Fail-closed callers (such as `CollectUnreferenced`) may inspect this
    /// after each [`Self::record_envelope`] call to abort early without
    /// reading remaining objects once a blocker is already proven.
    #[must_use]
    pub const fn first_blocker(&self) -> Option<&GcReachabilityBlocker> {
        self.first_blocker.as_ref()
    }

    /// Return the first hard [`GcPlanError`] observed so far, if any.
    #[must_use]
    pub const fn hard_error(&self) -> Option<&GcPlanError> {
        self.hard_error.as_ref()
    }

    /// Return `true` when all retained graph passes have been fully drained
    /// with no pending lookup and no hard lookup/validation error.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.hard_error.is_none()
            && self.pending_lookup.is_none()
            && self
                .active_pass
                .as_ref()
                .is_none_or(|pass| pass.queue.is_empty())
            && self.pending_passes.is_empty()
    }

    /// Advance the planner until either another envelope lookup is required
    /// (`Some(cid)`) or all retained traversals have completed or halted on a
    /// hard error (`None`).
    ///
    /// Calling `next_lookup` repeatedly before [`Self::record_envelope`]
    /// returns the same pending [`Cid`]. Once a hard validation error is
    /// recorded via [`Self::record_envelope`], `next_lookup` returns `None`
    /// and [`Self::is_complete`] remains `false`.
    pub fn next_lookup(&mut self) -> Option<Cid> {
        if self.hard_error.is_some() {
            return None;
        }
        if let Some(ref pending) = self.pending_lookup {
            return Some(pending.clone());
        }

        loop {
            if self.active_pass.is_none() {
                let next_pending = self.pending_passes.pop_front()?;
                let mut queue = VecDeque::new();
                let kind = match next_pending.stop_boundaries {
                    None => {
                        for root in next_pending.roots {
                            if self.unbounded_visited.insert(root.clone()) {
                                queue.push_back(root);
                            }
                        }
                        PassKind::Unbounded
                    }
                    Some(stop_boundaries) => {
                        let mut visited = BTreeSet::new();
                        for root in next_pending.roots {
                            if visited.insert(root.clone()) {
                                queue.push_back(root);
                            }
                        }
                        PassKind::Bounded {
                            stop_boundaries,
                            visited,
                        }
                    }
                };
                if queue.is_empty() {
                    continue;
                }
                self.active_pass = Some(ActivePass { kind, queue });
            }

            let cid = {
                let pass = self
                    .active_pass
                    .as_mut()
                    .expect("active pass checked above");
                match pass.queue.pop_front() {
                    Some(cid) => cid,
                    None => {
                        self.active_pass = None;
                        continue;
                    }
                }
            };

            // Per-retention stop check MUST happen before verifiability, lookup,
            // or live-set insertion so an allowed external stop boundary is
            // never fetched, never causes a missing-object error, and never
            // marks an unowned external object live.
            if let Some(ActivePass {
                kind: PassKind::Bounded {
                    stop_boundaries, ..
                },
                ..
            }) = &self.active_pass
                && stop_boundaries.contains(&cid)
            {
                self.encountered_stops.insert(cid);
                continue;
            }

            if let Err(source) = check_cid_verifiable(&cid, self.policy) {
                self.record_unverifiable(cid, source);
                continue;
            }

            if let Some(cached) = self.envelope_cache.get(&cid) {
                match cached {
                    CachedEnvelope::Links(links) => {
                        let links = links.clone();
                        self.live_cids.insert(cid);
                        self.enqueue_children(&links);
                    }
                    CachedEnvelope::Absent => {
                        self.record_missing(cid);
                    }
                    CachedEnvelope::UnknownVersion(version) => {
                        let version = *version;
                        self.record_unknown_version(cid, version);
                    }
                    CachedEnvelope::Unverifiable(source) => {
                        let source = source.clone();
                        self.record_unverifiable(cid, source);
                    }
                }
                continue;
            }

            self.pending_lookup = Some(cid.clone());
            return Some(cid);
        }
    }

    /// Record the envelope lookup result for the [`Cid`] yielded by
    /// [`Self::next_lookup`].
    ///
    /// # Errors
    ///
    /// Returns [`GcPlanError`] if `cid` does not match the pending lookup or
    /// if the looked-up object fails canonical envelope, bounds, or integrity
    /// validation (other than `UnknownEnvelopeVersion` or unsupported
    /// CID/hash, which are classified as fail-closed reachability blockers).
    pub fn record_envelope(
        &mut self,
        cid: &Cid,
        outcome: Result<Option<Cow<'_, ObjectEnvelope>>, ObjectError>,
    ) -> Result<(), GcPlanError> {
        if let Some(ref err) = self.hard_error {
            return Err(err.clone());
        }
        let expected = self.pending_lookup.take();
        if expected.as_ref() != Some(cid) {
            self.pending_lookup = expected;
            return Err(GcPlanError {
                at: cid.clone(),
                error: ObjectError::MalformedEncoding {
                    detail: "GC planner received envelope for unexpected CID",
                },
            });
        }

        match outcome {
            Ok(Some(envelope)) => match envelope.validate_with_policy(&self.bounds, self.policy) {
                Ok(()) => {
                    let links = envelope.links().to_vec();
                    self.envelope_cache
                        .insert(cid.clone(), CachedEnvelope::Links(links.clone()));
                    self.live_cids.insert(cid.clone());
                    self.enqueue_children(&links);
                    Ok(())
                }
                Err(ObjectError::UnknownEnvelopeVersion { version }) => {
                    self.envelope_cache
                        .insert(cid.clone(), CachedEnvelope::UnknownVersion(version));
                    self.record_unknown_version(cid.clone(), version);
                    Ok(())
                }
                Err(error) => Err(self.record_hard_error(cid.clone(), error)),
            },
            Ok(None) => {
                self.envelope_cache
                    .insert(cid.clone(), CachedEnvelope::Absent);
                self.record_missing(cid.clone());
                Ok(())
            }
            Err(ObjectError::UnknownEnvelopeVersion { version }) => {
                self.envelope_cache
                    .insert(cid.clone(), CachedEnvelope::UnknownVersion(version));
                self.record_unknown_version(cid.clone(), version);
                Ok(())
            }
            Err(
                source @ (ObjectError::UnsupportedHashAlgorithm { .. }
                | ObjectError::UnsupportedCidVersion { .. }),
            ) => {
                self.envelope_cache
                    .insert(cid.clone(), CachedEnvelope::Unverifiable(source.clone()));
                self.record_unverifiable(cid.clone(), source);
                Ok(())
            }
            Err(error) => Err(self.record_hard_error(cid.clone(), error)),
        }
    }

    /// Finalize the deterministic [`GcSweepPlan`] against `stored_cids`
    /// (deduplicated and sorted canonically).
    ///
    /// Fails closed whenever any [`GcReachabilityBlocker`] or hard
    /// lookup/validation error was observed or if the planner was not drained
    /// to completion ([`GcSweepPlan::can_sweep`] and
    /// [`GcSweepPlan::is_reachability_complete`] return `false`, `sweep_cids`
    /// is guaranteed empty, and unverified candidates are placed in
    /// `uncertain_cids`).
    #[must_use]
    pub fn finish(self, stored_cids: &[Cid]) -> GcSweepPlan {
        let traversal_complete = self.is_complete();
        let canonical_stored: BTreeSet<Cid> = stored_cids.iter().cloned().collect();

        let unreferenced: Vec<Cid> = canonical_stored
            .into_iter()
            .filter(|cid| !self.live_cids.contains(cid) && !self.pinned_cids.contains(cid))
            .collect();

        let safe_to_sweep =
            traversal_complete && self.first_blocker.is_none() && self.hard_error.is_none();
        let (sweep_cids, uncertain_cids) = if safe_to_sweep {
            (unreferenced, Vec::new())
        } else {
            (Vec::new(), unreferenced)
        };

        GcSweepPlan {
            live_cids: self.live_cids,
            encountered_stops: self.encountered_stops,
            first_blocker: self.first_blocker,
            traversal_complete,
            hard_error: self.hard_error,
            missing_retained: self.missing_retained,
            unverifiable_retained: self.unverifiable_retained,
            unknown_children: self.unknown_children,
            sweep_cids,
            uncertain_cids,
        }
    }

    fn record_hard_error(&mut self, cid: Cid, error: ObjectError) -> GcPlanError {
        self.live_cids.insert(cid.clone());
        let plan_err = GcPlanError { at: cid, error };
        if self.hard_error.is_none() {
            self.hard_error = Some(plan_err.clone());
        }
        plan_err
    }

    fn enqueue_children(&mut self, links: &[Cid]) {
        let Some(pass) = self.active_pass.as_mut() else {
            return;
        };
        match &mut pass.kind {
            PassKind::Unbounded => {
                for child in links {
                    if self.unbounded_visited.insert(child.clone()) {
                        pass.queue.push_back(child.clone());
                    }
                }
            }
            PassKind::Bounded { visited, .. } => {
                for child in links {
                    if visited.insert(child.clone()) {
                        pass.queue.push_back(child.clone());
                    }
                }
            }
        }
    }

    fn record_missing(&mut self, cid: Cid) {
        self.missing_retained.insert(cid.clone());
        if self.first_blocker.is_none() {
            self.first_blocker = Some(GcReachabilityBlocker::UnavailableObject { at: cid });
        }
    }

    fn record_unknown_version(&mut self, cid: Cid, version: EnvelopeVersion) {
        self.live_cids.insert(cid.clone());
        self.unknown_children.insert(cid.clone());
        if self.first_blocker.is_none() {
            self.first_blocker = Some(GcReachabilityBlocker::UnknownChildren { at: cid, version });
        }
    }

    fn record_unverifiable(&mut self, cid: Cid, source: ObjectError) {
        self.live_cids.insert(cid.clone());
        self.unverifiable_retained.insert(cid.clone());
        if self.first_blocker.is_none() {
            self.first_blocker = Some(GcReachabilityBlocker::UnverifiableCid { at: cid, source });
        }
    }
}

/// Pure, zero-I/O mark-and-sweep GC planner over `stored_cids`, `pinned_cids`,
/// and `retentions` under [`ObjectBounds::DRAFT_DEFAULT`] and
/// [`FormatPolicy::AllowDraft`] (ADRs 0003, 0008, 0009, 0013, 0014).
///
/// # Errors
///
/// Returns [`GcPlanError`] if any reachable retained object fails canonical
/// envelope, bounds, or integrity validation.
pub fn plan_gc_sweep<L: EnvelopeLookup + ?Sized>(
    stored_cids: &[Cid],
    pinned_cids: &BTreeSet<Cid>,
    retentions: &[GcRetention],
    lookup: &L,
) -> Result<GcSweepPlan, GcPlanError> {
    plan_gc_sweep_with_policy(
        stored_cids,
        pinned_cids,
        retentions,
        lookup,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
}

/// Pure, zero-I/O mark-and-sweep GC planner under explicit [`ObjectBounds`]
/// and [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`GcPlanError`] if any reachable retained object fails canonical
/// envelope, bounds, or integrity validation.
pub fn plan_gc_sweep_with_policy<L: EnvelopeLookup + ?Sized>(
    stored_cids: &[Cid],
    pinned_cids: &BTreeSet<Cid>,
    retentions: &[GcRetention],
    lookup: &L,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<GcSweepPlan, GcPlanError> {
    let mut planner = GcSweepPlanner::new(pinned_cids, retentions, *bounds, policy);
    while let Some(cid) = planner.next_lookup() {
        let outcome = lookup.lookup_envelope(&cid);
        planner.record_envelope(&cid, outcome)?;
    }
    Ok(planner.finish(stored_cids))
}

/// Plan a full-store deterministic mark-and-sweep GC pass against a live
/// [`LocalStore`] under [`ObjectBounds::DRAFT_DEFAULT`] and
/// [`FormatPolicy::AllowDraft`].
///
/// Enumerates all stored CIDs via [`LocalStore::list_object_cids`], marks
/// `pinned_cids` and `retentions` strictly over CID-verified host-visible
/// envelopes, performs zero mutations, and fails closed whenever retained
/// reachability cannot be established.
///
/// # Errors
///
/// Returns [`GcStorePlanError`] on local storage I/O or bit-rot errors, or on
/// malformed/non-canonical retained envelopes.
pub async fn plan_gc_sweep_in_store<S: LocalStore + ?Sized>(
    store: &S,
    pinned_cids: &BTreeSet<Cid>,
    retentions: &[GcRetention],
) -> Result<GcSweepPlan, GcStorePlanError> {
    plan_gc_sweep_in_store_with_policy(
        store,
        pinned_cids,
        retentions,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .await
}

/// Plan a full-store deterministic mark-and-sweep GC pass against a live
/// [`LocalStore`] under explicit [`ObjectBounds`] and [`FormatPolicy`].
///
/// # Errors
///
/// Returns [`GcStorePlanError`] on local storage I/O or bit-rot errors, or on
/// malformed/non-canonical retained envelopes.
pub async fn plan_gc_sweep_in_store_with_policy<S: LocalStore + ?Sized>(
    store: &S,
    pinned_cids: &BTreeSet<Cid>,
    retentions: &[GcRetention],
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<GcSweepPlan, GcStorePlanError> {
    let mut planner = GcSweepPlanner::new(pinned_cids, retentions, *bounds, policy);
    while let Some(cid) = planner.next_lookup() {
        let outcome = match store.get_object(&cid).await {
            Ok(raw_bytes) => match verify_and_decode_envelope(&cid, &raw_bytes, bounds, policy) {
                Ok(envelope) => Ok(Some(Cow::Owned(envelope))),
                Err(ObjectError::CidMismatch { expected, actual }) => {
                    return Err(GcStorePlanError::LocalStore(
                        LocalStoreError::CorruptLocalData(format!(
                            "local object CID mismatch: expected {expected}, actual {actual}"
                        )),
                    ));
                }
                Err(err) => Err(err),
            },
            Err(LocalStoreError::UnavailableLocally) => Ok(None),
            Err(err) => return Err(GcStorePlanError::LocalStore(err)),
        };
        planner.record_envelope(&cid, outcome)?;
    }

    let stored_cids = store.list_object_cids().await?;
    Ok(planner.finish(&stored_cids))
}
