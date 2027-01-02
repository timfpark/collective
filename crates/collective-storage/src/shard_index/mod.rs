//! External edition directories for local ADR 0014 experiments. Only a
//! verified [`Partition`] can supply rows. Neither an index nor a query hint
//! is a membership proof, a retention claim, or part of a shard descriptor.

mod hints;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_object::{Cid, ShardId, encode_uvarint};

use crate::{Partition, PartitionCut, PartitionError, RawObjectLookup};
pub use hints::HintKind;
use hints::Hints;

/// Flat entry-to-shard pairs, or a directory of independently reusable
/// pages selected by the high nibble of an entry CID's digest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexLayout {
    Flat,
    Paged,
}

/// A content-addressed simulation metadata block, not an edition object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexBlock {
    cid: Cid,
    bytes: Arc<[u8]>,
}

impl IndexBlock {
    fn new(bytes: Vec<u8>) -> Self {
        Self {
            cid: Cid::from_draft_sha256(&bytes),
            bytes: bytes.into(),
        }
    }

    #[must_use]
    pub fn cid(&self) -> &Cid {
        &self.cid
    }

    #[must_use]
    pub fn bytes(&self) -> &Arc<[u8]> {
        &self.bytes
    }
}

type Rows = BTreeMap<Cid, BTreeSet<ShardId>>;

/// One snapshot. Retain the old snapshot to keep serving old citations.
/// All shards (including wrapper shards) have exactly the same representation
/// here: the index knows nothing about commits, envelopes or their payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardIndex {
    partition: Partition,
    entries: Directory,
    hints: Hints,
    added: BTreeSet<ShardId>,
    removed: BTreeSet<ShardId>,
}

impl ShardIndex {
    #[must_use]
    pub fn new(partition: Partition, layout: IndexLayout, hints: HintKind) -> Self {
        Self::build(partition, layout, hints, None)
    }

    /// Repartition with only the changed objects. Apply the exact set
    /// difference, preserving untouched pages even if shard order changed.
    /// To isolate wrappers, advance from the data root outwards one at a time.
    pub fn advance(
        &self,
        root: &Cid,
        changes: &(impl RawObjectLookup + ?Sized),
    ) -> Result<Self, PartitionError> {
        let next = self.partition.repartition(root, changes)?;
        Ok(Self::build(
            next,
            self.entries.layout,
            self.hints.kind(),
            Some(self),
        ))
    }

    fn build(
        partition: Partition,
        layout: IndexLayout,
        hint: HintKind,
        old: Option<&Self>,
    ) -> Self {
        let before: BTreeSet<_> = old.into_iter().flat_map(Self::shard_ids).collect();
        let after: BTreeSet<_> = partition
            .cuts()
            .iter()
            .map(|c| c.shard.shard_id())
            .collect();
        let removed: Vec<_> = old
            .into_iter()
            .flat_map(|i| i.partition.cuts())
            .filter(|c| !after.contains(c.shard.shard_id()))
            .collect();
        let added: Vec<_> = partition
            .cuts()
            .iter()
            .filter(|c| !before.contains(c.shard.shard_id()))
            .collect();
        let delta = Delta { removed, added };
        let root = &partition.coverage().edition_root;
        let entries = Directory::update(old.map(|i| &i.entries), root, layout, &delta, false);
        let hints = Hints::update(old.map(|i| &i.hints), root, hint, &delta);
        Self {
            entries,
            hints,
            added: delta
                .added
                .iter()
                .map(|c| c.shard.shard_id().clone())
                .collect(),
            removed: delta
                .removed
                .iter()
                .map(|c| c.shard.shard_id().clone())
                .collect(),
            partition,
        }
    }

    #[must_use]
    pub fn edition_root(&self) -> &Cid {
        &self.partition.coverage().edition_root
    }

    #[must_use]
    pub fn partition(&self) -> &Partition {
        &self.partition
    }

    pub fn shard_ids(&self) -> impl Iterator<Item = &ShardId> {
        self.partition.cuts().iter().map(|c| c.shard.shard_id())
    }

    #[must_use]
    pub fn added(&self) -> &BTreeSet<ShardId> {
        &self.added
    }

    #[must_use]
    pub fn removed(&self) -> &BTreeSet<ShardId> {
        &self.removed
    }

    /// The first block is the external index root, not the edition CID.
    pub fn index_blocks(&self) -> impl Iterator<Item = &IndexBlock> {
        self.entries.blocks()
    }

    pub fn hint_blocks(&self) -> impl Iterator<Item = &IndexBlock> {
        self.hints.blocks()
    }

    /// Exact handoffs take precedence. Between boundaries a reader can stay
    /// with the last provider or try a hint. Bloom positives may be spurious;
    /// a miss never rules out a provider or changes the covering set.
    #[must_use]
    pub fn query(&self, cid: &Cid) -> IndexQuery<'_> {
        let (handoffs, index_blocks) = self.entries.lookup(cid);
        let (candidates, hint_blocks) = if handoffs.is_empty() {
            self.hints.lookup(cid)
        } else {
            (handoffs, Vec::new())
        };
        IndexQuery {
            candidates,
            index_blocks,
            hint_blocks,
        }
    }
}

/// Candidate shard IDs and the exact metadata needed for a cold lookup.
/// Consumers must authenticate the indicated blocks before using candidates
/// and independently CID-verify the object returned by a provider.
pub struct IndexQuery<'a> {
    pub candidates: Vec<&'a ShardId>,
    pub index_blocks: Vec<&'a IndexBlock>,
    pub hint_blocks: Vec<&'a IndexBlock>,
}

struct Delta<'a> {
    removed: Vec<&'a Arc<PartitionCut>>,
    added: Vec<&'a Arc<PartitionCut>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Page {
    rows: Rows,
    block: IndexBlock,
}

/// The prefix hint uses the same two-level radix tree as the paged index,
/// but indexes all owned CIDs instead of just the boundary handoffs.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Directory {
    layout: IndexLayout,
    root: IndexBlock,
    pages: BTreeMap<u8, Arc<Page>>,
}

fn bucket(layout: IndexLayout, cid: &Cid) -> u8 {
    match layout {
        IndexLayout::Flat => 0,
        IndexLayout::Paged => cid.digest()[0] >> 4,
    }
}

impl Directory {
    fn update(
        old: Option<&Self>,
        edition: &Cid,
        layout: IndexLayout,
        delta: &Delta<'_>,
        all_objects: bool,
    ) -> Self {
        let mut pages = old.map(|d| d.pages.clone()).unwrap_or_default();
        let mut touched = BTreeMap::new();
        for (cuts, insert) in [(&delta.removed, false), (&delta.added, true)] {
            for cut in cuts {
                let apply = |cid: &Cid| {
                    let prefix = bucket(layout, cid);
                    let rows = touched.entry(prefix).or_insert_with(|| {
                        pages
                            .get(&prefix)
                            .map(|page| page.rows.clone())
                            .unwrap_or_default()
                    });
                    let ids = rows.entry(cid.clone()).or_default();
                    if insert {
                        ids.insert(cut.shard.shard_id().clone());
                    } else if ids.remove(cut.shard.shard_id()) && ids.is_empty() {
                        rows.remove(cid);
                    }
                };
                if all_objects {
                    cut.owned.iter().for_each(apply);
                } else {
                    cut.shard.descriptor().entry_roots().iter().for_each(apply);
                }
            }
        }
        let mut header = vec![match (layout, all_objects) {
            (IndexLayout::Flat, _) => 0x80,
            (IndexLayout::Paged, false) => 0x81,
            (IndexLayout::Paged, true) => 0x82,
        }];
        header.extend_from_slice(edition.as_canonical_bytes());
        for (prefix, rows) in touched {
            if rows.is_empty() {
                pages.remove(&prefix);
                continue;
            }
            let mut bytes = match layout {
                IndexLayout::Flat => header.clone(),
                IndexLayout::Paged => vec![0x83, prefix],
            };
            encode_uvarint(rows.len() as u64, &mut bytes);
            for (cid, ids) in &rows {
                bytes.extend_from_slice(cid.as_canonical_bytes());
                encode_uvarint(ids.len() as u64, &mut bytes);
                for id in ids {
                    bytes.extend_from_slice(id.as_canonical_bytes());
                }
            }
            pages.insert(
                prefix,
                Arc::new(Page {
                    rows,
                    block: IndexBlock::new(bytes),
                }),
            );
        }
        let root = match layout {
            IndexLayout::Flat => pages[&0].block.clone(),
            IndexLayout::Paged => {
                encode_uvarint(pages.len() as u64, &mut header);
                for (&prefix, page) in &pages {
                    header.push(prefix);
                    header.extend_from_slice(page.block.cid().as_canonical_bytes());
                }
                IndexBlock::new(header)
            }
        };
        Self {
            layout,
            root,
            pages,
        }
    }

    fn blocks(&self) -> impl Iterator<Item = &IndexBlock> {
        std::iter::once(&self.root).chain(
            self.pages
                .values()
                .filter(|_| self.layout == IndexLayout::Paged)
                .map(|p| &p.block),
        )
    }

    fn lookup(&self, cid: &Cid) -> (Vec<&ShardId>, Vec<&IndexBlock>) {
        let mut blocks = vec![&self.root];
        let mut ids = Vec::new();
        if let Some(page) = self.pages.get(&bucket(self.layout, cid)) {
            if self.layout == IndexLayout::Paged {
                blocks.push(&page.block);
            }
            if let Some(owners) = page.rows.get(cid) {
                ids.extend(owners);
            }
        }
        (ids, blocks)
    }
}
