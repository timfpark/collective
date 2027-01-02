//! Regroup references from the left, bottom up. A memo hit skips an
//! encoding, never a boundary decision, even for a shifted suffix.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::ops::Range;
use std::sync::Arc;

use collective_object::{
    Cid, CompressionCodec, EncodedObject, FormatPolicy, ObjectError, ObjectRef, WriteEncryption,
};

use super::{
    DEPTH, FANOUT, Grouping, IndexEntry, IndexNode, MAX_HEIGHT, MAX_NODE_BYTES, malformed,
};
use crate::draft::file::FilePart;
use crate::draft::{encode_entity, require_draft};

const MAX_PARTS: usize = FANOUT.pow(MAX_HEIGHT as u32);

/// Work for this construction only. Counts include the file root. Scanning
/// the references at every level is not a constant-time local edit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BuildWork {
    pub references_scanned: u64,
    pub groups: u64,
    pub nodes_reused: u64,
    pub nodes_encoded: u64,
    pub bytes_encoded: u64,
}

// Within one public policy, height and all ordered child fields determine
// the exact object. Never reuse a node based on the first or last CID alone.
type Groups = BTreeMap<(u8, Vec<(Cid, u64, u8)>), Arc<EncodedObject>>;

/// Immutable working state over supplied whole data leaves. The caller owns
/// those data objects. No file content is loaded or rechunked here.
pub struct FileIndex {
    grouping: Grouping,
    parts: Vec<FilePart>,
    root: ObjectRef,
    nodes: Groups,
    work: BuildWork,
}

impl FileIndex {
    pub fn build(
        grouping: Grouping,
        parts: &[FilePart],
        policy: FormatPolicy,
    ) -> Result<Self, ObjectError> {
        require_draft(policy)?;
        if parts.len() > MAX_PARTS {
            return Err(DEPTH);
        }
        Self::assemble(grouping, parts.to_vec(), None, policy)
    }

    /// Replace a half-open interval of **occurrences**, not bytes or unique
    /// CIDs. Preserve the previous root and reuse unchanged groups at all
    /// heights. Empty input produces a height-one root with no children.
    pub fn splice(
        &self,
        range: Range<usize>,
        insert: &[FilePart],
        policy: FormatPolicy,
    ) -> Result<Self, ObjectError> {
        require_draft(policy)?;
        if range.start > range.end || range.end > self.parts.len() {
            return Err(malformed("splice outside file index"));
        }
        let kept = self.parts.len() - range.len();
        if insert.len() > MAX_PARTS - kept {
            return Err(DEPTH);
        }
        let mut parts = Vec::with_capacity(kept + insert.len());
        parts.extend_from_slice(&self.parts[..range.start]);
        parts.extend_from_slice(insert);
        parts.extend_from_slice(&self.parts[range.end..]);
        Self::assemble(self.grouping, parts, Some(&self.nodes), policy)
    }

    #[must_use]
    pub fn root(&self) -> &ObjectRef {
        &self.root
    }

    /// The complete distinct index inventory, excluding data and old nodes.
    pub fn nodes(&self) -> impl Iterator<Item = &EncodedObject> {
        self.nodes.values().map(AsRef::as_ref)
    }

    #[must_use]
    pub fn work(&self) -> BuildWork {
        self.work
    }

    fn assemble(
        grouping: Grouping,
        parts: Vec<FilePart>,
        previous: Option<&Groups>,
        policy: FormatPolicy,
    ) -> Result<Self, ObjectError> {
        let mut lengths = BTreeMap::new();
        let mut level = Vec::with_capacity(parts.len());
        for part in &parts {
            if !part.child.is_public() {
                return Err(ObjectError::KeyInPlaintext);
            }
            if let Some(length) = lengths.insert(part.child.cid(), part.length)
                && length != part.length
            {
                return Err(malformed("inconsistent data lengths in file index"));
            }
            level.push(IndexEntry {
                child: part.child.clone(),
                length: part.length,
                width: 0,
            });
        }

        let mut work = BuildWork::default();
        let mut nodes = Groups::new();
        for height in 1..=MAX_HEIGHT {
            let root = level.len() <= FANOUT;
            let mut next = Vec::new();
            let mut remaining = level.as_slice();
            loop {
                let count = if root {
                    remaining.len()
                } else {
                    remaining
                        .iter()
                        .enumerate()
                        .position(|(i, entry)| grouping.cut(i + 1, entry))
                        .map_or(remaining.len(), |i| i + 1)
                };
                let (group, tail) = remaining.split_at(count);
                work.references_scanned += count as u64;
                work.groups += 1;
                let node = IndexNode::new(grouping, height, group.to_vec())?;
                let key = group
                    .iter()
                    .map(|e| (e.child.cid().clone(), e.length, e.width))
                    .collect();
                let object = match nodes.entry((height, key)) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => {
                        let object = if let Some(old) = previous.and_then(|p| p.get(entry.key())) {
                            work.nodes_reused += 1;
                            Arc::clone(old)
                        } else {
                            let encoded = encode_entity(
                                &node,
                                CompressionCodec::NONE,
                                WriteEncryption::None,
                                policy,
                            )?;
                            if encoded.raw_bytes().len() > MAX_NODE_BYTES {
                                return Err(malformed("file index exceeds 2048 stored bytes"));
                            }
                            work.nodes_encoded += 1;
                            work.bytes_encoded += encoded.raw_bytes().len() as u64;
                            Arc::new(encoded)
                        };
                        entry.insert(object)
                    }
                };
                let child = object.public_ref();
                if root {
                    return Ok(Self {
                        grouping,
                        parts,
                        root: child,
                        nodes,
                        work,
                    });
                }
                next.push(IndexEntry {
                    child,
                    length: node.byte_len,
                    width: count as u8,
                });
                if tail.is_empty() {
                    break;
                }
                remaining = tail;
            }
            level = next;
        }
        Err(DEPTH)
    }
}
