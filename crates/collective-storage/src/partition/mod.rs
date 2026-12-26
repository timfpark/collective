//! Opt-in, local DAG partition experiments for ADR 0014. The only graph
//! inputs are bare CIDs, verified raw lengths and visible envelope links.
//! Nothing here admits, retains, advertises or transfers a replica.

mod graph;
mod implicit;
mod plan;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use collective_object::{
    BuiltShard, Cid, FormatPolicy, ManifestEntry, ObjectBounds, ShardBounds, ShardError,
    ShardFormat, ShardId, ShardLayout, build_shard_with_layout, verify_manifest_with_layout,
};

use crate::{
    CompletenessError, EditionCoverageError, EditionCoverageReport, LocalStoreError,
    RawObjectLookup, verify_edition_coverage_with_layout,
};
use graph::{Graph, Node};
pub use implicit::{ImplicitCut, verify_implicit_coverage};
use plan::{CutPlan, Fragment};

/// How to choose a boundary between two open subtrees.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CutHeuristic {
    /// Prefer whole subtrees whose combined distinct byte weight fits the target.
    SubtreeWeight,
    /// Anchor cuts on the child CID, with density scaled by marginal bytes.
    ContentDefined,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RootPolicy {
    /// One entry per shard.
    Single,
    /// Pack small sibling branches up to `shard_bounds.max_entry_roots`.
    PackSiblings,
}

/// Caller-selected experiment parameters, not production recommendations.
/// Sizes count raw owned objects once per cut, excluding manifest metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartitionConfig {
    pub heuristic: CutHeuristic,
    pub root_policy: RootPolicy,
    /// Minimum weight before a voluntary cut. Root remainders, fixed handoffs,
    /// indivisible branches and hard limits can leave smaller shards.
    pub min_bytes: u64,
    pub target_bytes: u64,
    /// Hard cap. A single larger object makes the request impossible.
    pub max_bytes: u64,
    /// Shared subgraphs larger than this many distinct bytes get a dedicated
    /// single-root cut. Zero forbids all overlap.
    pub max_overlap_bytes: u64,
    /// Also split when the number of direct parents exceeds this limit.
    pub max_overlap_parents: usize,
    pub layout: ShardLayout,
    pub shard_bounds: ShardBounds,
    pub object_bounds: ObjectBounds,
}

impl PartitionConfig {
    /// Single-root, weight-based control with disjoint ownership and the
    /// unchanged draft layout. Sizes must satisfy `0 < min <= target <= max`.
    #[must_use]
    pub const fn new(min_bytes: u64, target_bytes: u64, max_bytes: u64) -> Self {
        Self {
            heuristic: CutHeuristic::SubtreeWeight,
            root_policy: RootPolicy::Single,
            min_bytes,
            target_bytes,
            max_bytes,
            max_overlap_bytes: 0,
            max_overlap_parents: usize::MAX,
            layout: ShardLayout::DRAFT_V1,
            shard_bounds: ShardBounds::DRAFT_DEFAULT,
            object_bounds: ObjectBounds::DRAFT_DEFAULT,
        }
    }

    fn validate(&self) -> Result<(), PartitionError> {
        if self.min_bytes == 0
            || self.min_bytes > self.target_bytes
            || self.target_bytes > self.max_bytes
        {
            return Err(PartitionError::InvalidConfig(
                "expected 0 < min_bytes <= target_bytes <= max_bytes",
            ));
        }
        if self.shard_bounds.max_entry_roots == 0
            || (self.root_policy == RootPolicy::PackSiblings
                && self.shard_bounds.max_entry_roots < 2)
        {
            return Err(PartitionError::InvalidConfig(
                "max_entry_roots cannot support the selected root policy",
            ));
        }
        self.layout.validate()?;
        Ok(())
    }
}

/// Two representations of exactly one ownership set. `owned` is a local
/// comparison witness, not part of the implicit descriptor.
#[derive(Debug, PartialEq, Eq)]
pub struct PartitionCut {
    pub shard: BuiltShard,
    pub implicit: ImplicitCut,
    pub owned: BTreeSet<Cid>,
}

impl PartitionCut {
    fn build(
        graph: &Graph,
        fragment: Fragment,
        config: &PartitionConfig,
    ) -> Result<Self, PartitionError> {
        let implicit = ImplicitCut::derive(graph, &fragment.members, fragment.stops);
        if config.root_policy == RootPolicy::Single && implicit.entry_roots().len() != 1 {
            return Err(PartitionError::CutMismatch);
        }
        let entries = fragment
            .members
            .iter()
            .map(|cid| ManifestEntry::new(cid.clone(), graph.nodes[cid].bytes))
            .collect::<Result<Vec<_>, _>>()?;
        let shard = build_shard_with_layout(
            ShardFormat::DRAFT_V1,
            entries,
            implicit.entry_roots().iter().cloned(),
            implicit.stop_boundaries().iter().cloned(),
            &config.shard_bounds,
            FormatPolicy::AllowDraft,
            config.layout,
        )?;
        let manifest = verify_manifest_with_layout(
            shard.descriptor(),
            shard.manifest().pages(),
            &config.shard_bounds,
            FormatPolicy::AllowDraft,
            config.layout,
        )?;
        let owned = implicit.walk(|cid| Ok(graph.nodes[cid].links.clone()))?;
        if !manifest.as_complete().is_some_and(|m| {
            m.total_bytes() == fragment.bytes
                && m.entries()
                    .iter()
                    .map(ManifestEntry::object_cid)
                    .eq(owned.iter())
        }) {
            return Err(PartitionError::CutMismatch);
        }
        Ok(Self {
            shard,
            implicit,
            owned,
        })
    }
}

/// A verified covering and its immutable, payload-free cache for the next edit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Partition {
    config: PartitionConfig,
    nodes: BTreeMap<Cid, Node>,
    cuts: Vec<Arc<PartitionCut>>,
    reused: BTreeSet<ShardId>,
    coverage: EditionCoverageReport,
}

/// Partition a complete local edition. Missing, corrupt or unparseable
/// objects are errors, never treated as leaves or silently dropped.
pub fn partition_dag(
    root: &Cid,
    objects: &(impl RawObjectLookup + ?Sized),
    config: PartitionConfig,
) -> Result<Partition, PartitionError> {
    config.validate()?;
    Partition::build(root, objects, config, None)
}

impl Partition {
    /// Reuse the same configuration, fetching only CIDs absent from this
    /// verified snapshot. `changes` need not contain unchanged objects. The
    /// result makes no assertion about their continued presence in a store.
    ///
    /// Prior cuts stay intact when their entry roots remain reachable, packed
    /// siblings stay together and no newly dedicated diamond lies inside.
    /// Wrapping a partitioned root therefore creates a separate outer cut,
    /// without needing to recognize a commit or access envelope.
    pub fn repartition(
        &self,
        root: &Cid,
        changes: &(impl RawObjectLookup + ?Sized),
    ) -> Result<Self, PartitionError> {
        Self::build(root, changes, self.config, Some(self))
    }

    fn build(
        root: &Cid,
        objects: &(impl RawObjectLookup + ?Sized),
        config: PartitionConfig,
        previous: Option<&Self>,
    ) -> Result<Self, PartitionError> {
        let graph = Graph::load(root, objects, &config, previous.map(|p| &p.nodes))?;
        let plan = CutPlan::make(root, &graph, &config, previous.map_or(&[], Self::cuts))?;
        let mut cuts = plan.reused;
        let reused = cuts
            .iter()
            .map(|cut| cut.shard.shard_id().clone())
            .collect();
        for fragment in plan.fresh {
            cuts.push(Arc::new(PartitionCut::build(&graph, fragment, &config)?));
        }
        cuts.sort_unstable_by(|a, b| a.shard.shard_id().cmp(b.shard.shard_id()));
        let coverage = verify_edition_coverage_with_layout(
            root,
            cuts.iter().map(|cut| cut.shard.descriptor()),
            &config.shard_bounds,
            FormatPolicy::AllowDraft,
            config.layout,
        )?;
        let implicit = verify_implicit_coverage(root, cuts.iter().map(|cut| &cut.implicit))?;
        if coverage != implicit || coverage.shard_count != cuts.len() {
            return Err(PartitionError::CutMismatch);
        }
        Ok(Self {
            config,
            nodes: graph.nodes,
            cuts,
            reused,
            coverage,
        })
    }

    /// Canonical `ShardId` order, also used for coverage report indices.
    #[must_use]
    pub fn cuts(&self) -> &[Arc<PartitionCut>] {
        &self.cuts
    }

    #[must_use]
    pub fn reused_shard_ids(&self) -> &BTreeSet<ShardId> {
        &self.reused
    }

    #[must_use]
    pub fn coverage(&self) -> &EditionCoverageReport {
        &self.coverage
    }

    /// Total encoded control metadata, excluding all manifests.
    #[must_use]
    pub fn implicit_descriptor_bytes(&self) -> usize {
        self.cuts
            .iter()
            .map(|cut| cut.implicit.descriptor_bytes().len())
            .sum()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PartitionError {
    InvalidConfig(&'static str),
    Lookup { cid: Cid, error: LocalStoreError },
    Object(CompletenessError),
    OversizeObject { cid: Cid, bytes: u64, limit: u64 },
    Cycle(Cid),
    Shard(ShardError),
    Coverage(EditionCoverageError),
    CutMismatch,
}

impl From<ShardError> for PartitionError {
    fn from(error: ShardError) -> Self {
        Self::Shard(error)
    }
}

impl From<EditionCoverageError> for PartitionError {
    fn from(error: EditionCoverageError) -> Self {
        Self::Coverage(error)
    }
}

impl fmt::Display for PartitionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(reason) => write!(f, "invalid partition parameters: {reason}"),
            Self::Lookup { cid, error } => write!(f, "cannot partition {cid}: {error}"),
            Self::Object(error) => error.fmt(f),
            Self::OversizeObject { cid, bytes, limit } => write!(
                f,
                "object {cid} exceeds shard byte limit: {bytes} > {limit}"
            ),
            Self::Cycle(cid) => write!(f, "visible-link cycle at {cid}"),
            Self::Shard(error) => error.fmt(f),
            Self::Coverage(error) => error.fmt(f),
            Self::CutMismatch => {
                f.write_str("partition disagrees with manifest ownership or handoffs")
            }
        }
    }
}

impl std::error::Error for PartitionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Lookup { error, .. } => Some(error),
            Self::Object(error) => Some(error),
            Self::Shard(error) => Some(error),
            Self::Coverage(error) => Some(error),
            _ => None,
        }
    }
}
