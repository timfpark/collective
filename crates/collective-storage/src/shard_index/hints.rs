use std::collections::BTreeMap;

use collective_object::{Cid, ShardId, encode_uvarint};

use super::{Delta, Directory, IndexBlock, IndexLayout};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HintKind {
    #[default]
    None,
    Bloom,
    MerklePrefix,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Hints {
    None,
    Bloom(BTreeMap<ShardId, [u8; 32]>, IndexBlock),
    Prefix(Directory),
}

// Three independent byte positions in the hash of the canonical bare CID.
fn positions(cid: &Cid) -> [(usize, u8); 3] {
    let hash = Cid::from_draft_sha256(cid.as_canonical_bytes());
    [0, 1, 2].map(|i| {
        let position = hash.digest()[i];
        (usize::from(position / 8), 1 << (position % 8))
    })
}

impl Hints {
    pub(super) fn kind(&self) -> HintKind {
        match self {
            Self::None => HintKind::None,
            Self::Bloom(..) => HintKind::Bloom,
            Self::Prefix(_) => HintKind::MerklePrefix,
        }
    }

    pub(super) fn update(
        old: Option<&Self>,
        edition: &Cid,
        kind: HintKind,
        delta: &Delta<'_>,
    ) -> Self {
        match kind {
            HintKind::None => Self::None,
            HintKind::Bloom => {
                let mut filters = match old {
                    Some(Self::Bloom(filters, _)) => filters.clone(),
                    _ => BTreeMap::new(),
                };
                for cut in &delta.removed {
                    filters.remove(cut.shard.shard_id());
                }
                for cut in &delta.added {
                    let mut bits = [0u8; 32];
                    for cid in &cut.owned {
                        for (offset, mask) in positions(cid) {
                            bits[offset] |= mask;
                        }
                    }
                    filters.insert(cut.shard.shard_id().clone(), bits);
                }
                let mut bytes = vec![0x84];
                bytes.extend_from_slice(edition.as_canonical_bytes());
                encode_uvarint(filters.len() as u64, &mut bytes);
                for (id, bits) in &filters {
                    bytes.extend_from_slice(id.as_canonical_bytes());
                    bytes.extend_from_slice(bits);
                }
                Self::Bloom(filters, IndexBlock::new(bytes))
            }
            HintKind::MerklePrefix => {
                let previous = match old {
                    Some(Self::Prefix(tree)) => Some(tree),
                    _ => None,
                };
                Self::Prefix(Directory::update(
                    previous,
                    edition,
                    IndexLayout::Paged,
                    delta,
                    true,
                ))
            }
        }
    }

    pub(super) fn blocks(&self) -> impl Iterator<Item = &IndexBlock> {
        let bloom = match self {
            Self::Bloom(_, block) => Some(block),
            _ => None,
        };
        let tree = match self {
            Self::Prefix(tree) => Some(tree),
            _ => None,
        };
        bloom
            .into_iter()
            .chain(tree.into_iter().flat_map(Directory::blocks))
    }

    pub(super) fn lookup(&self, cid: &Cid) -> (Vec<&ShardId>, Vec<&IndexBlock>) {
        match self {
            Self::None => (Vec::new(), Vec::new()),
            Self::Prefix(tree) => tree.lookup(cid),
            Self::Bloom(filters, block) => {
                let bits = positions(cid);
                let candidates = filters
                    .iter()
                    .filter(|(_, f)| bits.iter().all(|&(offset, mask)| f[offset] & mask != 0))
                    .map(|(id, _)| id)
                    .collect();
                (candidates, vec![block])
            }
        }
    }
}
