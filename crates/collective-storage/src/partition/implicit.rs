//! Local graph-cut comparison control. These bytes are not a peer record.

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;

use collective_object::{Cid, FormatPolicy, ObjectBounds, encode_uvarint};

use super::PartitionError;
use super::graph::{Graph, Node};
use crate::shard::coverage::{BoundaryHeader, check_edition_root, verify_handoffs};
use crate::{EditionCoverageError, EditionCoverageReport, RawObjectLookup};

/// A canonical pair of CID lists. It commits no manifest, totals or object
/// lengths; recovering ownership requires a separate visible-link walk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImplicitCut {
    entries: Vec<Cid>,
    stops: Vec<Cid>,
    bytes: Vec<u8>,
}

impl ImplicitCut {
    pub(super) fn derive(graph: &Graph, members: &BTreeSet<Cid>, stops: BTreeSet<Cid>) -> Self {
        let mut roots: BTreeSet<_> = members.iter().collect();
        for cid in members {
            for child in graph.nodes[cid].links.iter() {
                roots.remove(child);
            }
        }
        let entries: Vec<_> = roots.into_iter().cloned().collect();
        let stops: Vec<_> = stops.into_iter().collect();
        let mut bytes = Vec::new();
        for list in [&entries, &stops] {
            encode_uvarint(list.len() as u64, &mut bytes);
            for cid in list {
                bytes.extend_from_slice(cid.as_canonical_bytes());
            }
        }
        Self {
            entries,
            stops,
            bytes,
        }
    }

    #[must_use]
    pub fn entry_roots(&self) -> &[Cid] {
        &self.entries
    }

    #[must_use]
    pub fn stop_boundaries(&self) -> &[Cid] {
        &self.stops
    }

    /// Exact local control bytes: two consecutive lists, each a minimal
    /// unsigned LEB128 count followed by that many self-delimiting bare CIDs.
    #[must_use]
    pub fn descriptor_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Resolve ownership from raw objects alone, verifying each CID before
    /// parsing links. Boundary objects are neither requested nor counted.
    pub fn resolve(
        &self,
        objects: &(impl RawObjectLookup + ?Sized),
        bounds: &ObjectBounds,
    ) -> Result<BTreeSet<Cid>, PartitionError> {
        self.walk(|cid| Ok(Node::read(cid, objects, bounds)?.links))
    }

    pub(super) fn walk(
        &self,
        mut links: impl FnMut(&Cid) -> Result<Arc<[Cid]>, PartitionError>,
    ) -> Result<BTreeSet<Cid>, PartitionError> {
        let mut queue = VecDeque::from(self.entries.clone());
        let mut owned = BTreeSet::new();
        let mut encountered = BTreeSet::new();
        while let Some(cid) = queue.pop_front() {
            if !owned.insert(cid.clone()) {
                continue;
            }
            for child in links(&cid)?.iter() {
                if self.stops.binary_search(child).is_ok() {
                    encountered.insert(child.clone());
                } else {
                    queue.push_back(child.clone());
                }
            }
        }
        if encountered.len() != self.stops.len() {
            return Err(PartitionError::CutMismatch);
        }
        Ok(owned)
    }
}

/// Check root membership, closure, reachability and acyclicity using only
/// implicit cut headers, without creating placeholder manifests.
pub fn verify_implicit_coverage<'a>(
    root: &Cid,
    cuts: impl IntoIterator<Item = &'a ImplicitCut>,
) -> Result<EditionCoverageReport, EditionCoverageError> {
    check_edition_root(root, FormatPolicy::AllowDraft)?;
    let mut seen = BTreeSet::new();
    let headers: Vec<_> = cuts
        .into_iter()
        .filter(|cut| seen.insert(cut.descriptor_bytes()))
        .map(|cut| BoundaryHeader {
            entry_roots: cut.entry_roots(),
            stop_boundaries: cut.stop_boundaries(),
            manifest_root: None,
        })
        .collect();
    verify_handoffs(root, &headers)
}
