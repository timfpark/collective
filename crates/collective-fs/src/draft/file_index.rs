//! Experimental public `draft-file-index-v0` nodes, not `file` v1.
//! Start with [`FileIndex::build`] or [`IndexNode::decode_root`]. Only
//! [`super::reader::Reader::read_indexed`] opts into this path format.

mod build;

use std::collections::BTreeMap;

use collective_object::{
    CidVersion, FormatPolicy, HashAlgorithm, MIN_CID_WIRE_LEN, ObjectBounds, ObjectError,
    ObjectRef, decode_object_ref_prefix, decode_uvarint, encode_object_ref_into, encode_uvarint,
};

use super::file::{DATA_V1, FILE_V1, MAX_DATA_BYTES};
use super::{Decoder, EncodeEntity, FS_NAMESPACE_UUID, decode_bounded, directory, wrong_kind};
use crate::{EntityError, RequiredRefs, Schema};
pub use build::{BuildWork, FileIndex};

pub const SCHEMA: Schema<'static> = Schema {
    namespace_uuid: FS_NAMESPACE_UUID,
    entity_type: "file-index",
    schema_version: 1,
};
pub const FANOUT: usize = 16;
pub const MAX_HEIGHT: u8 = 4;
pub const MAX_NODE_BYTES: usize = 2048;
pub const MAX_TREE_BYTES: u64 = 1 << 30;
const MIN_ANCHOR: usize = 8;
const TOO_LARGE: ObjectError = malformed("file index exceeds 1 GiB");
const DEPTH: ObjectError = malformed("file index height must be 1 through 4");

const fn malformed(detail: &'static str) -> ObjectError {
    ObjectError::MalformedEncoding { detail }
}

/// A cut depends only on the current group, never on a previous edition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Grouping {
    Fixed,
    Anchored,
}

impl Grouping {
    fn cut(self, count: usize, entry: &IndexEntry) -> bool {
        count == FANOUT
            || (self == Self::Anchored
                && count >= MIN_ANCHOR
                && entry.child.cid().digest()[0] & 3 == 0)
    }
}

/// One occurrence in logical order. Width is the number of immediate
/// children of the referenced index, or zero for a data leaf.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexEntry {
    pub length: u64,
    pub width: u8,
    pub child: ObjectRef,
}

/// A checked node. The right edge is inherited from the path, not stored:
/// only the last group of a level can end early.
#[derive(Clone, Debug)]
pub struct IndexNode {
    grouping: Grouping,
    height: u8,
    byte_len: u64,
    entries: Vec<IndexEntry>,
    right_edge: bool,
}

impl IndexNode {
    fn new(grouping: Grouping, height: u8, entries: Vec<IndexEntry>) -> Result<Self, ObjectError> {
        if !(1..=MAX_HEIGHT).contains(&height) {
            return Err(DEPTH);
        }
        if entries.len() > FANOUT || (entries.is_empty() && height != 1) {
            return Err(malformed("invalid file index fanout"));
        }
        let byte_len = entries.iter().try_fold(0_u64, |sum, entry| {
            sum.checked_add(entry.length)
                .ok_or(malformed("file index lengths overflow u64"))
        })?;
        if byte_len > MAX_TREE_BYTES {
            return Err(TOO_LARGE);
        }
        let mut seen = BTreeMap::new();
        for entry in &entries {
            let cid = entry.child.cid();
            if cid.version() != CidVersion::DRAFT_V1
                || cid.hash_algorithm() != HashAlgorithm::DRAFT_SHA256
            {
                return Err(malformed("file index requires draft SHA-256 children"));
            }
            let width = u64::from(entry.width);
            let maximum = if height == 1 {
                MAX_DATA_BYTES as u64
            } else {
                if !(1..=FANOUT as u64).contains(&width) {
                    return Err(malformed("invalid child index width"));
                }
                width * (FANOUT as u64).pow(u32::from(height - 2)) * MAX_DATA_BYTES as u64
            };
            if !(width.max(1)..=maximum).contains(&entry.length) {
                return Err(malformed("invalid file index child length"));
            }
            if let Some(previous) = seen.insert(cid, entry)
                && previous != entry
            {
                return Err(malformed("inconsistent repeated file index reference"));
            }
        }
        Ok(Self {
            grouping,
            height,
            byte_len,
            entries,
            right_edge: false,
        })
    }

    fn decode(
        reference: &ObjectRef,
        raw: &[u8],
        policy: FormatPolicy,
    ) -> Result<Self, EntityError> {
        // The tighter index limit is an application constraint, not evidence
        // of a corrupt reply from a peer serving a valid larger object.
        if raw.len() > MAX_NODE_BYTES {
            reference.cid().verify_raw_bytes_within_bounds(
                raw,
                &ObjectBounds::DRAFT_DEFAULT,
                policy,
            )?;
            return Err(malformed("file index exceeds 2048 stored bytes").into());
        }
        let bounds = ObjectBounds {
            max_decompressed_bytes: MAX_NODE_BYTES,
            ..ObjectBounds::DRAFT_DEFAULT
        };
        let node = decode_bounded(
            reference,
            raw,
            &[
                Decoder {
                    schema: SCHEMA,
                    decode_fields,
                },
                wrong_kind(FILE_V1.schema),
                wrong_kind(DATA_V1.schema),
                wrong_kind(directory::SCHEMA),
            ],
            &bounds,
            policy,
        )?;
        if !reference.is_public() || reference.cid().hash_algorithm() != HashAlgorithm::DRAFT_SHA256
        {
            return Err(malformed("file index must be public draft SHA-256").into());
        }
        Ok(node)
    }

    /// Require a single minimal root. Child widths prove that the level
    /// immediately below a multi-level root did not fit in one node.
    pub fn decode_root(
        reference: &ObjectRef,
        raw: &[u8],
        grouping: Grouping,
        policy: FormatPolicy,
    ) -> Result<Self, EntityError> {
        let mut root = Self::decode(reference, raw, policy)?;
        if root.grouping != grouping {
            return Err(malformed("unexpected file index grouping").into());
        }
        if root.height > 1
            && root
                .entries
                .iter()
                .map(|e| usize::from(e.width))
                .sum::<usize>()
                <= FANOUT
        {
            return Err(malformed("redundant file index root").into());
        }
        root.right_edge = true;
        root.check_widths()?;
        Ok(root)
    }

    /// Open just one index child, checking its parent claims, including
    /// whether a short group is legal at this position in the whole level.
    pub fn decode_child(
        &self,
        index: usize,
        raw: &[u8],
        policy: FormatPolicy,
    ) -> Result<Self, EntityError> {
        let entry = self
            .entries
            .get(index)
            .filter(|_| self.height > 1)
            .ok_or(malformed("expected an index child"))?;
        let mut node = Self::decode(&entry.child, raw, policy)?;
        if node.height + 1 != self.height
            || node.grouping != self.grouping
            || node.byte_len != entry.length
            || node.entries.len() != usize::from(entry.width)
        {
            return Err(malformed("file index child contradicts parent").into());
        }
        node.right_edge = self.right_edge && index + 1 == self.entries.len();
        for (i, child) in node.entries.iter().enumerate() {
            let last = i + 1 == node.entries.len();
            if (!last || !node.right_edge) && node.grouping.cut(i + 1, child) != last {
                return Err(malformed("noncanonical file index cut").into());
            }
        }
        node.check_widths()?;
        Ok(node)
    }

    fn check_widths(&self) -> Result<(), ObjectError> {
        if self.height > 1 {
            let minimum = match self.grouping {
                Grouping::Fixed => FANOUT,
                Grouping::Anchored => MIN_ANCHOR,
            };
            for (i, entry) in self.entries.iter().enumerate() {
                if (!self.right_edge || i + 1 < self.entries.len())
                    && usize::from(entry.width) < minimum
                {
                    return Err(malformed("short file index child before the tail"));
                }
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn height(&self) -> u8 {
        self.height
    }

    #[must_use]
    pub fn byte_len(&self) -> u64 {
        self.byte_len
    }

    #[must_use]
    pub fn entries(&self) -> &[IndexEntry] {
        &self.entries
    }
}

impl RequiredRefs for IndexNode {
    fn required_refs(&self) -> impl Iterator<Item = &ObjectRef> {
        self.entries.iter().map(|e| &e.child)
    }
}

impl EncodeEntity for IndexNode {
    fn schema(&self) -> Schema<'_> {
        SCHEMA
    }

    fn encode_fields(&self, out: &mut Vec<u8>) -> Result<(), ObjectError> {
        out.push(match self.grouping {
            Grouping::Fixed => 0,
            Grouping::Anchored => 1,
        });
        out.push(self.height);
        encode_uvarint(self.byte_len, out);
        encode_uvarint(self.entries.len() as u64, out);
        for entry in &self.entries {
            encode_uvarint(entry.length, out);
            if self.height > 1 {
                out.push(entry.width);
            }
            encode_object_ref_into(&entry.child, out);
        }
        Ok(())
    }
}

fn decode_fields(fields: &[u8]) -> Result<(IndexNode, &[u8]), ObjectError> {
    let (&[tag, height], rest) = fields
        .split_first_chunk()
        .ok_or(malformed("truncated file index"))?;
    let grouping = match tag {
        0 => Grouping::Fixed,
        1 => Grouping::Anchored,
        _ => return Err(malformed("unknown file index grouping")),
    };
    if !(1..=MAX_HEIGHT).contains(&height) {
        return Err(DEPTH);
    }
    let (length, rest) = decode_uvarint(rest)?;
    let (count, mut rest) = decode_uvarint(rest)?;
    let minimum = 2 + MIN_CID_WIRE_LEN + usize::from(height > 1);
    if count > FANOUT as u64 || count > (rest.len() / minimum) as u64 {
        return Err(malformed("invalid or truncated file index child list"));
    }
    let mut entries = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let (length, tail) = decode_uvarint(rest)?;
        let (width, tail) = if height > 1 {
            let (&width, tail) = tail.split_first().ok_or(malformed("missing child width"))?;
            (width, tail)
        } else {
            (0, tail)
        };
        let (child, tail) = decode_object_ref_prefix(tail)?;
        entries.push(IndexEntry {
            length,
            width,
            child,
        });
        rest = tail;
    }
    let node = IndexNode::new(grouping, height, entries)?;
    if node.byte_len != length {
        return Err(malformed(
            "file index lengths do not sum to declared length",
        ));
    }
    Ok((node, rest))
}
