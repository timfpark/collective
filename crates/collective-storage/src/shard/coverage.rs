//! Header-only edition coverage verification over shard descriptors
//! (ADR 0014 claim 3).
//!
//! Verifies that a finite set of valid [`ShardDescriptor`] headers
//! `C = {S_1, ..., S_m}` completely covers edition root `R` without
//! downloading manifest pages or object bytes:
//!
//! 1. `R` is verifiable under active [`FormatPolicy`] and every descriptor in
//!    `C` passes `ShardDescriptor::validate_with_policy`.
//! 2. `R` appears in `union(S.entry_roots)` for `S in C`.
//! 3. `union(S.entry_roots) == {R} union union(S.stop_boundaries)`.
//! 4. Every shard in `C` is reachable from the shard(s) containing `R` in the
//!    directed shard-handoff graph (`S_i -> S_j` whenever
//!    `S_i.stop_boundaries` intersects `S_j.entry_roots`).
//! 5. The directed shard-handoff graph is explicitly verified acyclic
//!    (multi-root shards can induce handoff cycles even over an acyclic object
//!    DAG).
//!
//! Header-only coverage checks descriptor boundaries only: it does **not**
//! verify manifests, local object bytes, structural completeness, or durable
//! retention across `LocalStore::flush()`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use collective_object::{
    Cid, FormatPolicy, ShardBounds, ShardDescriptor, ShardDescriptorVersion, ShardLayout,
};

use crate::shard::error::{EditionCoverageError, check_cid_verifiable};

type DescriptorKey<'a> = (
    ShardDescriptorVersion,
    &'a Cid,
    &'a [Cid],
    &'a [Cid],
    u64,
    u64,
);

/// Verified header-only edition coverage report returned by
/// [`verify_edition_coverage`] and [`verify_edition_coverage_with_policy`]
/// (ADR 0014 claim 3).
///
/// Certifies boundary-handoff closure and acyclicity across descriptor headers
/// only; does **not** assert manifest verification, object presence,
/// structural completeness, or durable retention across `LocalStore::flush()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditionCoverageReport {
    /// Covered edition root bare [`Cid`].
    pub edition_root: Cid,
    /// Number of distinct descriptors in the verified covering set `C`.
    pub shard_count: usize,
    /// Indices (within the deduplicated covering sequence) of shard(s) whose
    /// `entry_roots` contain [`Self::edition_root`].
    pub root_shard_indices: Vec<usize>,
    /// Union of all `entry_roots` across `C` (guaranteed equal to
    /// `{edition_root} union stop_boundaries`).
    pub entry_roots: BTreeSet<Cid>,
    /// Union of all `stop_boundaries` handed off across `C`.
    pub stop_boundaries: BTreeSet<Cid>,
    /// Deterministic topological ordering of shard indices `0..shard_count`
    /// proving the directed shard-handoff graph is acyclic.
    pub topological_order: Vec<usize>,
    /// Directed shard-handoff adjacency map (`S_i -> {S_j}`) where
    /// `S_i.stop_boundaries` intersects `S_j.entry_roots`.
    pub handoff_edges: BTreeMap<usize, BTreeSet<usize>>,
}

/// Verifies header-only edition coverage (ADR 0014 claim 3) for `edition_root`
/// across `descriptors` under [`ShardBounds::DRAFT_DEFAULT`] and
/// [`FormatPolicy::AllowDraft`].
///
/// Exact duplicate descriptors in `descriptors` are deduplicated into the
/// finite covering set `C`.
///
/// # Errors
///
/// Returns [`EditionCoverageError`] classifying:
/// - `PolicyGap`: unverifiable `edition_root` or descriptor policy rejection;
/// - `InvalidShard`: a constituent descriptor failed validation with a
///   publisher fault (only that descriptor warrants quarantine);
/// - `CoveringRejected`: all constituent descriptors are individually valid,
///   but the covering set itself is incomplete, extraneous, unreachable, or
///   cyclic (valid constituent shards remain eligible for reuse and must not
///   be quarantined).
pub fn verify_edition_coverage<'a, I>(
    edition_root: &Cid,
    descriptors: I,
) -> Result<EditionCoverageReport, EditionCoverageError>
where
    I: IntoIterator<Item = &'a ShardDescriptor>,
{
    verify_edition_coverage_with_policy(
        edition_root,
        descriptors,
        &ShardBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
}

/// Verifies header-only edition coverage (ADR 0014 claim 3) for `edition_root`
/// across `descriptors` under explicit [`ShardBounds`] and [`FormatPolicy`].
///
/// Exact duplicate descriptors in `descriptors` are deduplicated into the
/// finite covering set `C`.
///
/// # Errors
///
/// Returns [`EditionCoverageError`] classifying `PolicyGap`, `InvalidShard`,
/// or `CoveringRejected` (never recommending shard quarantine for
/// covering-only rejections).
pub fn verify_edition_coverage_with_policy<'a, I>(
    edition_root: &Cid,
    descriptors: I,
    bounds: &ShardBounds,
    policy: FormatPolicy,
) -> Result<EditionCoverageReport, EditionCoverageError>
where
    I: IntoIterator<Item = &'a ShardDescriptor>,
{
    verify_edition_coverage_with_layout(
        edition_root,
        descriptors,
        bounds,
        policy,
        ShardLayout::DRAFT_V1,
    )
}

/// Simulator-only coverage audit. Each header must pass traversal bounds for
/// the supplied layout before any handoff is trusted.
pub fn verify_edition_coverage_with_layout<'a, I>(
    edition_root: &Cid,
    descriptors: I,
    bounds: &ShardBounds,
    policy: FormatPolicy,
    layout: ShardLayout,
) -> Result<EditionCoverageReport, EditionCoverageError>
where
    I: IntoIterator<Item = &'a ShardDescriptor>,
{
    check_edition_root(edition_root, policy)?;
    let mut seen: BTreeSet<DescriptorKey<'a>> = BTreeSet::new();
    let mut unique = Vec::new();
    for (index, descriptor) in descriptors.into_iter().enumerate() {
        descriptor
            .validate_with_layout(bounds, policy, layout)
            .map_err(|error| EditionCoverageError::InvalidDescriptor {
                index,
                manifest_root: descriptor.manifest_root().clone(),
                error,
            })?;
        let key: DescriptorKey<'a> = (
            descriptor.descriptor_version(),
            descriptor.manifest_root(),
            descriptor.entry_roots(),
            descriptor.stop_boundaries(),
            descriptor.total_objects(),
            descriptor.total_bytes(),
        );
        if seen.insert(key) {
            unique.push(BoundaryHeader {
                entry_roots: descriptor.entry_roots(),
                stop_boundaries: descriptor.stop_boundaries(),
                manifest_root: Some(descriptor.manifest_root()),
            });
        }
    }
    verify_handoffs(edition_root, &unique)
}

pub(crate) fn check_edition_root(
    edition_root: &Cid,
    policy: FormatPolicy,
) -> Result<(), EditionCoverageError> {
    check_cid_verifiable(edition_root, policy).map_err(|error| {
        EditionCoverageError::UnverifiableEditionRoot {
            edition_root: edition_root.clone(),
            error,
        }
    })
}

pub(crate) struct BoundaryHeader<'a> {
    pub entry_roots: &'a [Cid],
    pub stop_boundaries: &'a [Cid],
    // Only for diagnostics; implicit comparison cuts have no manifest.
    pub manifest_root: Option<&'a Cid>,
}

pub(crate) fn verify_handoffs(
    edition_root: &Cid,
    unique: &[BoundaryHeader<'_>],
) -> Result<EditionCoverageReport, EditionCoverageError> {
    let mut root_shard_indices = Vec::new();
    let mut all_entry_roots = BTreeSet::new();
    let mut all_stop_boundaries = BTreeSet::new();
    let mut entry_to_shards: BTreeMap<&Cid, Vec<usize>> = BTreeMap::new();

    for (idx, descriptor) in unique.iter().enumerate() {
        if descriptor.entry_roots.binary_search(edition_root).is_ok() {
            root_shard_indices.push(idx);
        }
        for root in descriptor.entry_roots {
            all_entry_roots.insert(root.clone());
            entry_to_shards.entry(root).or_default().push(idx);
        }
        for boundary in descriptor.stop_boundaries {
            all_stop_boundaries.insert(boundary.clone());
        }
    }

    if root_shard_indices.is_empty() {
        return Err(EditionCoverageError::MissingEditionRoot {
            edition_root: edition_root.clone(),
        });
    }

    let missing: Vec<Cid> = all_stop_boundaries
        .difference(&all_entry_roots)
        .cloned()
        .collect();
    if !missing.is_empty() {
        return Err(EditionCoverageError::MissingBoundaryHandoffs { missing });
    }

    let extra: Vec<Cid> = all_entry_roots
        .iter()
        .filter(|cid| *cid != edition_root && !all_stop_boundaries.contains(*cid))
        .cloned()
        .collect();
    if !extra.is_empty() {
        return Err(EditionCoverageError::ExtraneousEntryRoots { extra });
    }

    // Build directed shard-handoff graph: S_i -> S_j when S_i.stop_boundaries
    // intersects S_j.entry_roots. Each valid descriptor keeps entry_roots and
    // stop_boundaries disjoint, so i != j holds for every handoff edge.
    let mut handoff_edges: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
    for (idx, descriptor) in unique.iter().enumerate() {
        for boundary in descriptor.stop_boundaries {
            if let Some(targets) = entry_to_shards.get(boundary) {
                let adj = handoff_edges.entry(idx).or_default();
                for &target in targets {
                    adj.insert(target);
                }
            }
        }
    }

    // Iterative BFS reachability from all root shard(s) containing edition_root.
    let mut reachable = BTreeSet::new();
    let mut queue = VecDeque::new();
    for &root_idx in &root_shard_indices {
        if reachable.insert(root_idx) {
            queue.push_back(root_idx);
        }
    }
    while let Some(u) = queue.pop_front() {
        if let Some(targets) = handoff_edges.get(&u) {
            for &v in targets {
                if reachable.insert(v) {
                    queue.push_back(v);
                }
            }
        }
    }

    if reachable.len() < unique.len() {
        let manifest_roots: BTreeSet<Cid> = (0..unique.len())
            .filter(|idx| !reachable.contains(idx))
            .filter_map(|idx| unique[idx].manifest_root.cloned())
            .collect();
        return Err(EditionCoverageError::UnreachableShards {
            manifest_roots: manifest_roots.into_iter().collect(),
        });
    }

    // Explicit acyclicity verification via iterative Kahn's topological sort.
    let mut in_degree = vec![0usize; unique.len()];
    for targets in handoff_edges.values() {
        for &target in targets {
            in_degree[target] += 1;
        }
    }

    let mut topo_queue: VecDeque<usize> = (0..unique.len())
        .filter(|&idx| in_degree[idx] == 0)
        .collect();
    let mut topological_order = Vec::with_capacity(unique.len());

    while let Some(u) = topo_queue.pop_front() {
        topological_order.push(u);
        if let Some(targets) = handoff_edges.get(&u) {
            for &v in targets {
                in_degree[v] -= 1;
                if in_degree[v] == 0 {
                    topo_queue.push_back(v);
                }
            }
        }
    }

    if topological_order.len() < unique.len() {
        let manifest_roots: BTreeSet<Cid> = (0..unique.len())
            .filter(|&idx| in_degree[idx] > 0)
            .filter_map(|idx| unique[idx].manifest_root.cloned())
            .collect();
        return Err(EditionCoverageError::CyclicHandoff {
            manifest_roots: manifest_roots.into_iter().collect(),
        });
    }

    Ok(EditionCoverageReport {
        edition_root: edition_root.clone(),
        shard_count: unique.len(),
        root_shard_indices,
        entry_roots: all_entry_roots,
        stop_boundaries: all_stop_boundaries,
        topological_order,
        handoff_edges,
    })
}
