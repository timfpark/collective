//! Synthetic inputs only. A key is SHA-256 of a whole opaque buffer, not a
//! Collective CID. The engine never obtains the graph or the expected answers.

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_runtime::{ChaCha20Rng, DeterministicRng, DeterministicRngExt};
use sha2::{Digest, Sha256};

use crate::schedule::Case;

pub type Key = [u8; 32];
pub type Buffer = Arc<[u8]>;
pub type Entry = [u8; 256];
pub const FANOUT: usize = 64;
pub const PATHS: usize = 1024;
pub const EDITS: usize = 100;
pub const LAST: u32 = EDITS as u32 + 1;

pub fn digest(bytes: &[u8]) -> Key {
    Sha256::digest(bytes).into()
}

pub struct Node {
    pub bytes: Buffer,
    pub links: Vec<Key>,
}

pub struct Save {
    pub label: u32,
    pub puts: Vec<Key>,
    pub commit: Key,
    pub entry: Entry,
}

pub struct Workload {
    pub nodes: BTreeMap<Key, Node>,
    pub saves: Vec<Save>,
    pub leaf_count: usize,
    pub height: u32,
    pub paths: Vec<usize>,
    pub absent: Vec<Key>,
    pub input_sha256: Key,
}

impl Workload {
    /// Prepare all reviewed changes before timing. Keep one immutable copy
    /// per buffer (including for the memory double), not 101 full trees.
    pub fn generate(case: Case, seed: u8) -> Self {
        let (name, leaf_count, leaf_bytes) = match case {
            Case::Blog => ("blog", 256, 4096),
            Case::Small => ("small", 4096, 4096),
            Case::Media => ("media", 256, 1 << 20),
        };
        Self::build(name, seed, leaf_count, leaf_bytes, LAST, PATHS, 128)
    }

    #[cfg(test)]
    pub fn tiny() -> Self {
        Self::build("test", 7, 8, 4096, 5, 12, 4)
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub fn recovery() -> Self {
        // ADR 0025: one changing post and one shared photo, three editions.
        Self::build("recovery", 1, 2, 4096, 3, 0, 1)
    }

    fn build(
        name: &str,
        seed: u8,
        leaf_count: usize,
        leaf_bytes: usize,
        last: u32,
        path_count: usize,
        misses_count: usize,
    ) -> Self {
        let rng = ChaCha20Rng::from_seed_u64(seed.into()).derive_substream(name);
        let mut data = rng.derive_substream("buffers");
        let mut access = rng.derive_substream("paths");
        let mut misses = rng.derive_substream("absent");
        let mut nodes = BTreeMap::new();
        let mut saves = Vec::new();
        let mut levels: Vec<Vec<Key>> = Vec::new();
        let mut parent = None;
        let mut fingerprint = Sha256::new();
        for label in 1..=last {
            let mut puts = Vec::new();
            let mut add = |size, links: &[Key], mention: Option<Key>| {
                let mut raw = vec![0; size];
                data.fill_bytes(&mut raw);
                for (dst, src) in raw
                    .as_chunks_mut::<32>()
                    .0
                    .iter_mut()
                    .zip(links.iter().chain(mention.iter()))
                {
                    *dst = *src;
                }
                let key = digest(&raw);
                let node = Node {
                    bytes: raw.into(),
                    links: links.to_vec(),
                };
                assert!(
                    nodes.insert(key, node).is_none(),
                    "duplicate synthetic buffer"
                );
                fingerprint.update(key);
                puts.push(key);
                key
            };
            if label == 1 {
                levels.push(
                    (0..leaf_count)
                        .map(|_| add(leaf_bytes, &[], None))
                        .collect(),
                );
                while levels.last().unwrap().len() > 1 {
                    let next = levels
                        .last()
                        .unwrap()
                        .chunks(FANOUT)
                        .map(|children| add(4096, children, None))
                        .collect();
                    levels.push(next);
                }
            } else {
                levels[0][0] = add(leaf_bytes, &[], None);
                for level in 1..levels.len() {
                    let children = &levels[level - 1];
                    levels[level][0] = add(4096, &children[..children.len().min(FANOUT)], None);
                }
            }
            // The previous commit is mentioned after the sole required root.
            let commit = add(1024, levels.last().unwrap(), parent);
            parent = Some(commit);
            let mut entry: Entry = data.fill_array();
            entry[..32].copy_from_slice(&commit);
            entry[32..36].copy_from_slice(&label.to_be_bytes());
            if name == "recovery" {
                let note = b"trial-folder/post.txt\0trial correction note";
                entry[36..36 + note.len()].copy_from_slice(note);
            }
            fingerprint.update(entry);
            saves.push(Save {
                label,
                puts,
                commit,
                entry,
            });
        }
        let paths = (0..path_count)
            .map(|_| {
                let i = access.gen_range_usize(0, leaf_count);
                fingerprint.update((i as u32).to_be_bytes());
                i
            })
            .collect();
        let mut absent = Vec::new();
        while absent.len() < misses_count {
            let key: Key = misses.fill_array();
            if !nodes.contains_key(&key) && !absent.contains(&key) {
                fingerprint.update(key);
                absent.push(key);
            }
        }
        Self {
            nodes,
            saves,
            leaf_count,
            height: levels.len() as u32 - 1,
            paths,
            absent,
            input_sha256: fingerprint.finalize().into(),
        }
    }

    pub fn save(&self, label: u32) -> &Save {
        &self.saves[label as usize - 1]
    }

    pub fn last(&self) -> u32 {
        self.saves.last().unwrap().label
    }

    pub fn leaf(&self, label: u32, index: usize) -> Key {
        if index == 0 {
            self.save(label).puts[0]
        } else {
            self.saves[0].puts[index]
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seeded_trace_is_stable_and_only_the_left_path_changes() {
        let trace = Workload::generate(Case::Blog, 7);
        let repeat = Workload::generate(Case::Blog, 7);
        let other = Workload::generate(Case::Blog, 8);
        assert_eq!(trace.input_sha256, repeat.input_sha256);
        assert_eq!(trace.paths, repeat.paths);
        assert_ne!(trace.paths, other.paths);
        assert_ne!(trace.leaf(1, 1), other.leaf(1, 1));
        assert_eq!(trace.paths.len(), 1024);
        assert_eq!(trace.absent.len(), 128);
        assert!(trace.absent.iter().all(|k| !trace.nodes.contains_key(k)));
        assert_eq!(trace.nodes.len(), 256 + 4 + 1 + 1 + 4 * 100);
        for save in &trace.saves {
            let commit = &trace.nodes[&save.commit];
            assert_eq!(commit.bytes.len(), 1024);
            assert_eq!(commit.links.len(), 1);
            let root = &trace.nodes[&commit.links[0]];
            assert_eq!(root.links.len(), 4);
            for (i, child) in root.links.iter().enumerate() {
                let index = &trace.nodes[child];
                assert_eq!(index.bytes.len(), 4096);
                assert_eq!(index.links.len(), 64);
                for (j, key) in index.links.iter().enumerate() {
                    assert_eq!(*key, trace.leaf(save.label, 64 * i + j));
                }
            }
        }
    }
}
