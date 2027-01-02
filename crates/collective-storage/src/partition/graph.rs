//! Immutable facts cached across edits, and fan-in recomputed per edition.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_object::{Cid, FormatPolicy, ObjectBounds, verify_and_decode_envelope};

use super::{PartitionConfig, PartitionError};
use crate::{CompletenessError, LocalStoreError, RawObjectLookup};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Node {
    pub bytes: u64,
    pub links: Arc<[Cid]>,
}

impl Node {
    pub fn read(
        cid: &Cid,
        objects: &(impl RawObjectLookup + ?Sized),
        bounds: &ObjectBounds,
    ) -> Result<Self, PartitionError> {
        let raw = objects
            .lookup_raw_object(cid)
            .and_then(|bytes| bytes.ok_or(LocalStoreError::UnavailableLocally))
            .map_err(|error| PartitionError::Lookup {
                cid: cid.clone(),
                error,
            })?;
        let envelope = verify_and_decode_envelope(cid, &raw, bounds, FormatPolicy::AllowDraft)
            .map_err(|error| {
                PartitionError::Object(CompletenessError {
                    at: cid.clone(),
                    error,
                })
            })?;
        let (_, links, _) = envelope.into_parts();
        Ok(Self {
            bytes: raw.len() as u64,
            links: links.into(),
        })
    }
}

#[derive(Default)]
pub(super) struct Graph {
    pub nodes: BTreeMap<Cid, Node>,
    pub parents: BTreeMap<Cid, Vec<Cid>>,
    pub postorder: Vec<Cid>,
}

impl Graph {
    pub fn load(
        root: &Cid,
        objects: &(impl RawObjectLookup + ?Sized),
        config: &PartitionConfig,
        cache: Option<&BTreeMap<Cid, Node>>,
    ) -> Result<Self, PartitionError> {
        let mut bounds = config.object_bounds;
        bounds.max_raw_object_bytes = bounds
            .max_raw_object_bytes
            .min(config.shard_bounds.max_raw_object_bytes);
        let mut graph = Self::default();
        let mut path = BTreeSet::new();
        let mut stack = vec![(root.clone(), false)];
        while let Some((cid, exiting)) = stack.pop() {
            if exiting {
                path.remove(&cid);
                graph.postorder.push(cid);
                continue;
            }
            if path.contains(&cid) {
                return Err(PartitionError::Cycle(cid));
            }
            if graph.nodes.contains_key(&cid) {
                continue;
            }
            let node = match cache.and_then(|old| old.get(&cid)) {
                Some(verified) => verified.clone(),
                None => Node::read(&cid, objects, &bounds)?,
            };
            if node.bytes > config.max_bytes {
                return Err(PartitionError::OversizeObject {
                    cid,
                    bytes: node.bytes,
                    limit: config.max_bytes,
                });
            }
            path.insert(cid.clone());
            stack.push((cid.clone(), true));
            for child in node.links.iter().rev() {
                graph
                    .parents
                    .entry(child.clone())
                    .or_default()
                    .push(cid.clone());
                stack.push((child.clone(), false));
            }
            graph.nodes.insert(cid, node);
        }
        Ok(graph)
    }

    pub fn parents_of(&self, cid: &Cid) -> &[Cid] {
        self.parents.get(cid).map_or(&[], Vec::as_slice)
    }

    /// Multi-root packs are restricted to exclusive children of one parent.
    /// Every handoff then increases longest-path depth, even across diamonds.
    pub fn siblings(&self, roots: &[Cid]) -> bool {
        let [parent] = self.parents_of(&roots[0]) else {
            return false;
        };
        roots
            .iter()
            .all(|cid| self.parents_of(cid) == std::slice::from_ref(parent))
    }

    pub fn dedicated_roots(&self, config: &PartitionConfig) -> BTreeSet<Cid> {
        let all_fit = self
            .nodes
            .values()
            .try_fold(config.max_overlap_bytes, |remaining, node| {
                remaining.checked_sub(node.bytes)
            })
            .is_some();
        self.parents
            .iter()
            .filter(|(cid, parents)| {
                parents.len() > 1
                    && (parents.len() > config.max_overlap_parents
                        || config.max_overlap_bytes == 0
                        || (!all_fit && !self.subtree_fits(cid, config.max_overlap_bytes)))
            })
            .map(|(cid, _)| cid.clone())
            .collect()
    }

    // Count distinct reachable bytes, not paths through nested diamonds.
    fn subtree_fits(&self, root: &Cid, mut remaining: u64) -> bool {
        let mut stack = vec![root];
        let mut seen = BTreeSet::new();
        while let Some(cid) = stack.pop() {
            if seen.insert(cid) {
                let node = &self.nodes[cid];
                let Some(left) = remaining.checked_sub(node.bytes) else {
                    return false;
                };
                remaining = left;
                stack.extend(node.links.iter());
            }
        }
        true
    }
}
