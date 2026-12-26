//! Pure deterministic link-graph completeness evaluation (ADR 0003, ADR 0009).
//!
//! Given a starting bare [`Cid`], an optional shard stop-set (boundary CIDs
//! explicitly left to other hosts), and a zero-I/O [`EnvelopeLookup`] view,
//! [`evaluate_completeness`] traverses host-visible [`ObjectEnvelope`] `links`
//! without decryption keys and classifies local state into one of four
//! outcomes:
//!
//! - [`CompletenessStatus::CompleteCopy`]
//! - [`CompletenessStatus::WholeShard`]
//! - [`CompletenessStatus::Incomplete`]
//! - [`CompletenessStatus::UnknownChildren`]

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use collective_object::{Cid, FormatPolicy, ObjectBounds, ObjectEnvelope, ObjectError};

use crate::error::LocalStoreError;

/// Zero-I/O synchronous lookup view supplying host-visible [`ObjectEnvelope`]s
/// for bare [`Cid`]s during link-graph completeness evaluation (ADR 0003).
///
/// Implementations never require decryption keys or application entity schemas:
/// - `Ok(Some(envelope))`: object is held locally, passed CID verification,
///   and has a parsed host-visible [`ObjectEnvelope`].
/// - `Ok(None)`: object is not held locally (`UnavailableLocally`).
/// - `Err(ObjectError::UnknownEnvelopeVersion { version })`: object bytes
///   passed CID verification, but its `envelope_version` is unfamiliar to this
///   build (intact bytes with unknown children — never assumed to have zero
///   links).
/// - `Err(other)`: local object failed CID verification, uses an unsupported
///   hash algorithm/CID version, or has a malformed/non-canonical envelope.
pub trait EnvelopeLookup {
    /// Look up the host-visible envelope for bare `cid`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectError::UnknownEnvelopeVersion`] for intact objects with
    /// unfamiliar envelope versions, or another [`ObjectError`] if verification
    /// or canonical envelope parsing failed.
    fn lookup_envelope(&self, cid: &Cid) -> Result<Option<Cow<'_, ObjectEnvelope>>, ObjectError>;
}

impl<T: EnvelopeLookup + ?Sized> EnvelopeLookup for &T {
    fn lookup_envelope(&self, cid: &Cid) -> Result<Option<Cow<'_, ObjectEnvelope>>, ObjectError> {
        (**self).lookup_envelope(cid)
    }
}

impl EnvelopeLookup for BTreeMap<Cid, ObjectEnvelope> {
    fn lookup_envelope(&self, cid: &Cid) -> Result<Option<Cow<'_, ObjectEnvelope>>, ObjectError> {
        Ok(self.get(cid).map(Cow::Borrowed))
    }
}

impl EnvelopeLookup for BTreeMap<Cid, Result<ObjectEnvelope, ObjectError>> {
    fn lookup_envelope(&self, cid: &Cid) -> Result<Option<Cow<'_, ObjectEnvelope>>, ObjectError> {
        match self.get(cid) {
            None => Ok(None),
            Some(Ok(envelope)) => Ok(Some(Cow::Borrowed(envelope))),
            Some(Err(err)) => Err(err.clone()),
        }
    }
}

/// Adapter turning any closure into an [`EnvelopeLookup`] view.
pub struct FnEnvelopeLookup<F>(pub F);

impl<F> EnvelopeLookup for FnEnvelopeLookup<F>
where
    F: Fn(&Cid) -> Result<Option<ObjectEnvelope>, ObjectError>,
{
    fn lookup_envelope(&self, cid: &Cid) -> Result<Option<Cow<'_, ObjectEnvelope>>, ObjectError> {
        (self.0)(cid).map(|opt| opt.map(Cow::Owned))
    }
}

/// Classification of local link-graph completeness from a starting root CID
/// and optional shard stop-set (ADR 0003).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompletenessStatus {
    /// Every object reachable from the starting root CID is present locally
    /// with a valid, supported envelope and no shard boundary was encountered.
    CompleteCopy,
    /// Every object reachable from the starting root CID up to the encountered
    /// shard boundaries is present locally, and every omitted subtree is
    /// explicitly accounted for in `boundaries` (canonically sorted,
    /// duplicate-free).
    WholeShard {
        /// Stop-set boundary CIDs actually encountered during traversal and
        /// intentionally left to other hosts.
        boundaries: Vec<Cid>,
    },
    /// One or more required reachable objects (outside the shard stop-set) are
    /// absent locally (`UnavailableLocally`) or carry an unverifiable child CID
    /// whose CID version or hash algorithm is unsupported under the active
    /// [`FormatPolicy`] (ADR 0009).
    Incomplete {
        /// Canonically sorted, duplicate-free list of missing or unverifiable
        /// reachable CIDs.
        missing: Vec<Cid>,
    },
    /// Traversal reached an intact object whose envelope version is unfamiliar
    /// (or disallowed by the active [`FormatPolicy`]), so its required child
    /// links cannot be determined — never assumed empty (ADR 0003, ADR 0009).
    UnknownChildren {
        /// First encountered CID (in deterministic breadth-first canonical
        /// link order) with an unfamiliar envelope version.
        at: Cid,
    },
}

impl CompletenessStatus {
    /// Return `true` if this status is [`Self::CompleteCopy`].
    #[must_use]
    pub const fn is_complete_copy(&self) -> bool {
        matches!(self, Self::CompleteCopy)
    }

    /// Return `true` if this status is [`Self::WholeShard`].
    #[must_use]
    pub const fn is_whole_shard(&self) -> bool {
        matches!(self, Self::WholeShard { .. })
    }

    /// Return `true` if local retention is complete for either a full copy
    /// ([`Self::CompleteCopy`]) or a whole shard ([`Self::WholeShard`]).
    #[must_use]
    pub const fn is_complete_for_retention(&self) -> bool {
        matches!(self, Self::CompleteCopy | Self::WholeShard { .. })
    }

    /// Return encountered shard boundaries for [`Self::WholeShard`], or an
    /// empty slice otherwise.
    #[must_use]
    pub fn boundaries(&self) -> &[Cid] {
        match self {
            Self::WholeShard { boundaries } => boundaries,
            _ => &[],
        }
    }

    /// Return missing CIDs for [`Self::Incomplete`], or an empty slice
    /// otherwise.
    #[must_use]
    pub fn missing_cids(&self) -> &[Cid] {
        match self {
            Self::Incomplete { missing } => missing,
            _ => &[],
        }
    }

    /// Return the offending CID for [`Self::UnknownChildren`], or `None`
    /// otherwise.
    #[must_use]
    pub const fn unknown_at(&self) -> Option<&Cid> {
        match self {
            Self::UnknownChildren { at } => Some(at),
            _ => None,
        }
    }
}

/// Hard integrity, verifiability, or canonical-envelope failure encountered
/// while evaluating link-graph completeness (ADR 0003).
///
/// Unlike [`CompletenessStatus::UnknownChildren`] (intact bytes with an
/// unfamiliar envelope version), a [`CompletenessError`] indicates a corrupt,
/// unverifiable, oversized, or non-canonical object that must be rejected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletenessError {
    /// Reachable CID at which the hard failure occurred.
    pub at: Cid,
    /// Underlying [`collective_object::ObjectError`] describing the rejection.
    pub error: ObjectError,
}

impl fmt::Display for CompletenessError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid object at {}: {}", self.at, self.error)
    }
}

impl std::error::Error for CompletenessError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

impl From<CompletenessError> for LocalStoreError {
    fn from(err: CompletenessError) -> Self {
        Self::CorruptLocalData(err.to_string())
    }
}

/// Detailed deterministic traversal report returned by
/// [`inspect_link_graph`] and [`inspect_link_graph_with_policy`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinkGraphReport {
    /// Overall completeness classification for the evaluated root and stop-set.
    pub status: CompletenessStatus,
    /// All reachable CIDs held locally with valid supported envelopes (in
    /// canonical unsigned-byte lexicographic order).
    pub reachable_present: BTreeSet<Cid>,
    /// Stop-set CIDs actually reached during traversal.
    pub boundaries: BTreeSet<Cid>,
    /// Reachable required CIDs absent locally (`UnavailableLocally`).
    pub missing: BTreeSet<Cid>,
    /// Reachable non-boundary child CIDs whose CID version or hash algorithm
    /// is unsupported under the active [`FormatPolicy`] (unverifiable per
    /// ADR 0009; skipped so sibling traversal continues and reported under
    /// [`CompletenessStatus::Incomplete`]).
    pub unverifiable: BTreeSet<Cid>,
    /// Reachable CIDs whose envelope versions were unfamiliar.
    pub unknown_children: BTreeSet<Cid>,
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

/// Evaluate local link-graph completeness starting at `root` with an optional
/// shard `stop_set` under [`ObjectBounds::DRAFT_DEFAULT`] and
/// [`FormatPolicy::AllowDraft`] (ADR 0003, ADR 0009).
///
/// Performs zero I/O and requires no decryption keys.
///
/// # Precedence
///
/// 1. If `root` itself (when not in `stop_set`) has an unsupported CID version
///    or hash algorithm under `policy`, or if any reachable object fails
///    integrity, bounds, or canonical-envelope validation, fails immediately
///    with `Err(CompletenessError)`.
/// 2. Non-boundary required child CIDs with an unsupported CID version or hash
///    algorithm under `policy` are skipped so sibling traversal continues and
///    are recorded as unverifiable/incomplete (ADR 0009).
/// 3. If any reachable object (outside `stop_set`) has an unfamiliar envelope
///    version, returns `Ok(CompletenessStatus::UnknownChildren { at })`, where
///    `at` is the first encountered unknown-version CID in deterministic
///    breadth-first canonical-link order.
/// 4. Else if any reachable required object is absent locally or has an
///    unverifiable child CID, returns
///    `Ok(CompletenessStatus::Incomplete { missing })` listing all missing and
///    unverifiable reachable CIDs in canonical sorted order.
/// 5. Else if one or more `stop_set` CIDs were reached during traversal,
///    returns `Ok(CompletenessStatus::WholeShard { boundaries })` listing the
///    reached boundaries in canonical sorted order.
/// 6. Otherwise returns `Ok(CompletenessStatus::CompleteCopy)`.
///
/// # Errors
///
/// Returns [`CompletenessError`] if `root` (outside `stop_set`) is
/// unverifiable under `policy`, or if any reachable object fails integrity,
/// bounds, or canonical-envelope validation.
pub fn evaluate_completeness<L: EnvelopeLookup + ?Sized>(
    root: &Cid,
    stop_set: Option<&BTreeSet<Cid>>,
    lookup: &L,
) -> Result<CompletenessStatus, CompletenessError> {
    inspect_link_graph(root, stop_set, lookup).map(|report| report.status)
}

/// Evaluate local link-graph completeness under explicit [`ObjectBounds`] and
/// [`FormatPolicy`] (ADR 0003, ADR 0009).
///
/// # Errors
///
/// Returns [`CompletenessError`] if `root` (outside `stop_set`) is
/// unverifiable under `policy`, or on any integrity, bounds, or
/// canonical-envelope failure.
pub fn evaluate_completeness_with_policy<L: EnvelopeLookup + ?Sized>(
    root: &Cid,
    stop_set: Option<&BTreeSet<Cid>>,
    lookup: &L,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<CompletenessStatus, CompletenessError> {
    inspect_link_graph_with_policy(root, stop_set, lookup, bounds, policy)
        .map(|report| report.status)
}

/// Inspect the reachable link graph starting at `root` under
/// [`ObjectBounds::DRAFT_DEFAULT`] and [`FormatPolicy::AllowDraft`], returning
/// both the [`CompletenessStatus`] and the exact sets of present, boundary,
/// missing, unverifiable, and unknown-version CIDs.
///
/// # Errors
///
/// Returns [`CompletenessError`] if `root` (outside `stop_set`) is
/// unverifiable, or on any integrity, bounds, or canonical-envelope failure.
pub fn inspect_link_graph<L: EnvelopeLookup + ?Sized>(
    root: &Cid,
    stop_set: Option<&BTreeSet<Cid>>,
    lookup: &L,
) -> Result<LinkGraphReport, CompletenessError> {
    inspect_link_graph_with_policy(
        root,
        stop_set,
        lookup,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
}

/// Inspect the reachable link graph starting at `root` under explicit
/// [`ObjectBounds`] and [`FormatPolicy`].
///
/// Traversal is iterative (breadth-first via `VecDeque`) and tracks visited
/// CIDs in a `BTreeSet` so shared DAG children are visited once and synthetic
/// cycles terminate safely in `O(V + E)`.
///
/// # Errors
///
/// Returns [`CompletenessError`] if `root` (outside `stop_set`) is
/// unverifiable under `policy`, or on any integrity, bounds, or
/// canonical-envelope failure.
pub fn inspect_link_graph_with_policy<L: EnvelopeLookup + ?Sized>(
    root: &Cid,
    stop_set: Option<&BTreeSet<Cid>>,
    lookup: &L,
    bounds: &ObjectBounds,
    policy: FormatPolicy,
) -> Result<LinkGraphReport, CompletenessError> {
    let mut queue = VecDeque::new();
    let mut visited = BTreeSet::new();
    let mut reachable_present = BTreeSet::new();
    let mut boundaries = BTreeSet::new();
    let mut missing = BTreeSet::new();
    let mut unverifiable = BTreeSet::new();
    let mut unknown_children = BTreeSet::new();
    let mut first_unknown: Option<Cid> = None;

    visited.insert(root.clone());
    queue.push_back(root.clone());

    while let Some(cid) = queue.pop_front() {
        if stop_set.is_some_and(|stops| stops.contains(&cid)) {
            boundaries.insert(cid);
            continue;
        }

        let is_root = cid == *root;
        if let Err(error) = check_cid_verifiable(&cid, policy) {
            if is_root {
                return Err(CompletenessError { at: cid, error });
            }
            unverifiable.insert(cid);
            continue;
        }

        match lookup.lookup_envelope(&cid) {
            Ok(Some(envelope)) => {
                match envelope.validate_with_policy(bounds, policy) {
                    Ok(()) => {}
                    Err(ObjectError::UnknownEnvelopeVersion { .. }) => {
                        if first_unknown.is_none() {
                            first_unknown = Some(cid.clone());
                        }
                        unknown_children.insert(cid);
                        continue;
                    }
                    Err(error) => {
                        return Err(CompletenessError { at: cid, error });
                    }
                }

                for child in envelope.links() {
                    if visited.insert(child.clone()) {
                        queue.push_back(child.clone());
                    }
                }
                reachable_present.insert(cid);
            }
            Ok(None) => {
                missing.insert(cid);
            }
            Err(ObjectError::UnknownEnvelopeVersion { .. }) => {
                if first_unknown.is_none() {
                    first_unknown = Some(cid.clone());
                }
                unknown_children.insert(cid);
            }
            Err(
                error @ (ObjectError::UnsupportedHashAlgorithm { .. }
                | ObjectError::UnsupportedCidVersion { .. }),
            ) => {
                if is_root {
                    return Err(CompletenessError { at: cid, error });
                }
                unverifiable.insert(cid);
            }
            Err(error) => {
                return Err(CompletenessError { at: cid, error });
            }
        }
    }

    let status = if let Some(at) = first_unknown {
        CompletenessStatus::UnknownChildren { at }
    } else if !missing.is_empty() || !unverifiable.is_empty() {
        CompletenessStatus::Incomplete {
            missing: missing.union(&unverifiable).cloned().collect(),
        }
    } else if !boundaries.is_empty() {
        CompletenessStatus::WholeShard {
            boundaries: boundaries.iter().cloned().collect(),
        }
    } else {
        CompletenessStatus::CompleteCopy
    };

    Ok(LinkGraphReport {
        status,
        reachable_present,
        boundaries,
        missing,
        unverifiable,
        unknown_children,
    })
}
