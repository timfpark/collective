//! Fold open subtrees bottom-up. Sealed cuts never carry ancestor paths.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_object::Cid;

use super::graph::Graph;
use super::{CutHeuristic, PartitionConfig, PartitionCut, PartitionError, RootPolicy};

/// The frontier is exactly the union of outgoing links minus the members.
#[derive(Clone)]
pub(super) struct Fragment {
    pub members: BTreeSet<Cid>,
    pub stops: BTreeSet<Cid>,
    pub bytes: u64,
}

impl Fragment {
    fn single(cid: &Cid, graph: &Graph) -> Self {
        let node = &graph.nodes[cid];
        Self {
            members: BTreeSet::from([cid.clone()]),
            stops: node.links.iter().cloned().collect(),
            bytes: node.bytes,
        }
    }

    /// Charge the exact union, including when siblings share an inline diamond.
    fn combined_bytes(
        &self,
        other: &Self,
        graph: &Graph,
        config: &PartitionConfig,
    ) -> Result<Option<u64>, PartitionError> {
        let (large, small) = if self.members.len() >= other.members.len() {
            (self, other)
        } else {
            (other, self)
        };
        let mut bytes = large.bytes;
        let mut count = large.members.len();
        for cid in small.members.difference(&large.members) {
            let extra = graph.nodes[cid].bytes;
            if extra > config.max_bytes - bytes {
                return Ok(None);
            }
            bytes += extra;
            count += 1;
        }
        let bounds = &config.shard_bounds;
        let plan = config.layout.plan_for(count as u64)?;
        if plan.depth() > bounds.max_manifest_depth
            || plan.total_pages() > bounds.max_manifest_pages as u64
            || plan.min_total_metadata_bytes() > bounds.max_manifest_metadata_bytes as u128
        {
            return Ok(None);
        }
        if self.stops.len() + other.stops.len() > bounds.max_stop_boundaries {
            let stops = self
                .stops
                .union(&other.stops)
                .filter(|cid| !self.members.contains(*cid) && !other.members.contains(*cid))
                .count();
            // A wide parent may need several merges to reduce its frontier.
            if stops > bounds.max_stop_boundaries && stops >= self.stops.len() {
                return Ok(None);
            }
        }
        Ok(Some(bytes))
    }

    fn prefers_cut(
        &self,
        other: &Self,
        bytes: u64,
        anchor: &Cid,
        config: &PartitionConfig,
    ) -> bool {
        let base = self.bytes.max(other.bytes);
        if base < config.min_bytes || self.stops.len() > config.shard_bounds.max_stop_boundaries {
            return false;
        }
        match config.heuristic {
            CutHeuristic::SubtreeWeight => {
                bytes > config.target_bytes
                    && bytes - config.target_bytes >= config.target_bytes.saturating_sub(base)
            }
            CutHeuristic::ContentDefined => {
                // The suffix avoids the prefix bias of CID-sorted siblings.
                // After the minimum, cut with probability marginal / (target - min).
                let rank = anchor
                    .digest()
                    .iter()
                    .rev()
                    .take(8)
                    .fold(0u64, |acc, &byte| (acc << 8) | u64::from(byte));
                u128::from(rank) * u128::from(config.target_bytes - config.min_bytes)
                    < u128::from(bytes - base) << 64
            }
        }
    }

    fn absorb(&mut self, mut other: Self, bytes: u64) {
        // Move the smaller set, including on very deep single-child paths.
        if self.members.len() < other.members.len() {
            std::mem::swap(self, &mut other);
        }
        for cid in other.members {
            self.stops.remove(&cid);
            self.members.insert(cid);
        }
        self.stops.extend(
            other
                .stops
                .into_iter()
                .filter(|cid| !self.members.contains(cid)),
        );
        self.bytes = bytes;
    }
}

#[derive(Default)]
pub(super) struct CutPlan {
    pub reused: Vec<Arc<PartitionCut>>,
    pub fresh: Vec<Fragment>,
}

impl CutPlan {
    pub fn make(
        root: &Cid,
        graph: &Graph,
        config: &PartitionConfig,
        previous: &[Arc<PartitionCut>],
    ) -> Result<Self, PartitionError> {
        let mut plan = Self::default();
        let mut fixed = graph.dedicated_roots(config);
        let active = plan.mark_changes(root, graph, previous, &mut fixed);
        let mut open = BTreeMap::new();
        for cid in graph.postorder.iter().filter(|cid| active.contains(*cid)) {
            let mut parent = open
                .remove(cid)
                .unwrap_or_else(|| Fragment::single(cid, graph));
            let mut closed = false;
            let mut pack: Option<(usize, Fragment)> = None;
            for child in graph.nodes[cid].links.iter() {
                // Only single-parent children are left open. Shared children
                // have already been absorbed by all parents or cut separately.
                let Some(branch) = open.remove(child) else {
                    continue;
                };
                // Do not voluntarily strand an undersized branch that cannot
                // be packed, or a fixed root that cannot grow into its parent.
                let needs_merge = (config.root_policy == RootPolicy::Single
                    && branch.bytes < config.min_bytes)
                    || (fixed.contains(cid) && parent.bytes < config.min_bytes);
                if (!closed || needs_merge)
                    && let Some(bytes) = parent.combined_bytes(&branch, graph, config)?
                {
                    if needs_merge || !parent.prefers_cut(&branch, bytes, child, config) {
                        parent.absorb(branch, bytes);
                        continue;
                    }
                    closed = parent.bytes >= branch.bytes;
                }
                if config.root_policy == RootPolicy::Single {
                    plan.fresh.push(branch);
                    continue;
                }
                if let Some((count, mut siblings)) = pack.take() {
                    if count < config.shard_bounds.max_entry_roots
                        && let Some(bytes) = siblings.combined_bytes(&branch, graph, config)?
                        && (siblings.bytes < config.min_bytes
                            || !siblings.prefers_cut(&branch, bytes, child, config))
                    {
                        siblings.absorb(branch, bytes);
                        pack = Some((count + 1, siblings));
                        continue;
                    }
                    plan.fresh.push(siblings);
                }
                pack = Some((1, branch));
            }
            if let Some((_, siblings)) = pack {
                plan.fresh.push(siblings);
            }

            if fixed.contains(cid) {
                plan.fresh.push(parent);
            } else if graph.parents_of(cid).len() == 1 {
                open.insert(cid.clone(), parent);
            } else {
                // Reserve the same small diamond in every open parent before
                // filling any of them with exclusive children.
                let mut reservations = Vec::new();
                for owner in graph.parents_of(cid).iter().filter(|p| active.contains(*p)) {
                    let seed = open
                        .entry(owner.clone())
                        .or_insert_with(|| Fragment::single(owner, graph));
                    let Some(bytes) = seed.combined_bytes(&parent, graph, config)? else {
                        reservations.clear();
                        break;
                    };
                    reservations.push((owner, bytes));
                }
                if reservations.is_empty() {
                    plan.fresh.push(parent);
                } else {
                    for (owner, bytes) in reservations {
                        open.get_mut(owner)
                            .expect("reserved parent")
                            .absorb(parent.clone(), bytes);
                    }
                }
            }
        }
        Ok(plan)
    }

    /// A fixed entry authenticates everything down to its old stops. Jump
    /// directly to those handoffs, even if a different sibling changed size
    /// or moved in CID order. Reconsider packs that lost their common parent
    /// and cuts that now contain a diamond above the configured threshold.
    fn mark_changes(
        &mut self,
        root: &Cid,
        graph: &Graph,
        previous: &[Arc<PartitionCut>],
        fixed: &mut BTreeSet<Cid>,
    ) -> BTreeSet<Cid> {
        let mut reusable = BTreeMap::new();
        for cut in previous {
            let entries = cut.implicit.entry_roots();
            if !entries.iter().all(|cid| graph.nodes.contains_key(cid))
                || (entries.len() > 1 && !graph.siblings(entries))
                || cut
                    .owned
                    .intersection(fixed)
                    .any(|cid| entries.binary_search(cid).is_err())
            {
                continue;
            }
            for cid in entries {
                reusable.insert(cid, cut);
            }
        }
        let mut active = BTreeSet::new();
        let mut seen = BTreeSet::new();
        let mut stack = vec![root];
        fixed.insert(root.clone());
        while let Some(cid) = stack.pop() {
            if let Some(cut) = reusable.get(cid) {
                if seen.insert(cut.shard.shard_id()) {
                    self.reused.push(Arc::clone(cut));
                    fixed.extend(cut.implicit.stop_boundaries().iter().cloned());
                    stack.extend(cut.implicit.stop_boundaries());
                }
            } else if active.insert(cid.clone()) {
                stack.extend(graph.nodes[cid].links.iter());
            }
        }
        active
    }
}
