//! Separate opt-in traversal. Finish the intersecting metadata at each
//! height before requesting data. No sibling lookup is needed for an offset.

use std::collections::BTreeMap;
use std::ops::Range;

use collective_object::{Cid, ObjectError, ObjectRef};

use super::{EntryKind, FilePart, PageSource, ReadError, Reader};
use crate::EntityError;
use crate::draft::file_index::{Grouping, IndexNode, SCHEMA};

// The ordinary directory and data decoders deliberately don't register
// this schema. Only the experiment knows it is a misplaced index.
fn check_kind<E>(error: ReadError<E>) -> ReadError<E> {
    match error {
        ReadError::Entity {
            cid,
            source:
                EntityError::UnsupportedSchema {
                    namespace_uuid,
                    entity_type,
                    schema_version,
                    ..
                },
        } if namespace_uuid == SCHEMA.namespace_uuid
            && entity_type == SCHEMA.entity_type
            && schema_version == SCHEMA.schema_version =>
        {
            ReadError::Entity {
                cid,
                source: ObjectError::MalformedEncoding {
                    detail: "file index in place of a directory or data leaf",
                }
                .into(),
            }
        }
        other => other,
    }
}

impl<F, B, E> Reader<F>
where
    F: PageSource<Bytes = B, Error = E>,
    B: AsRef<[u8]>,
{
    /// Read a public experimental file index, not a `file` v1 object.
    /// `None` reads the whole file. An empty range still verifies the path,
    /// root and bounds. Other reads verify only intersecting subtrees.
    pub async fn read_indexed(
        &mut self,
        path: &str,
        grouping: Grouping,
        range: Option<Range<u64>>,
    ) -> Result<Vec<u8>, ReadError<E>> {
        let target = self.locate(path).await.map_err(check_kind)?;
        let reference = target.require(EntryKind::File)?;
        let root = self
            .load(reference, |r, raw, policy| {
                IndexNode::decode_root(r, raw, grouping, policy)
            })
            .await?;
        self.read_indexed_root(reference, root, range).await
    }

    /// Read from a root already verified by [`IndexNode::decode_root`], including
    /// one reached through an experimental catalog. Supply the same reference
    /// for error attribution. The root itself is not fetched again.
    pub async fn read_indexed_root(
        &mut self,
        reference: &ObjectRef,
        root: IndexNode,
        range: Option<Range<u64>>,
    ) -> Result<Vec<u8>, ReadError<E>> {
        let length = root.byte_len();
        let range = range.unwrap_or(0..length);
        if range.start > range.end || range.end > length {
            return Err(ReadError::InvalidRange { range, length });
        }
        if range.is_empty() {
            return Ok(Vec::new());
        }

        let mut level = vec![(reference.cid().clone(), 0, root)];
        let mut claims = BTreeMap::new();
        let mut parts = Vec::new();
        let mut base = 0;
        while !level.is_empty() {
            let mut next = Vec::new();
            let mut cached = BTreeMap::<Cid, B>::new();
            for (parent, mut offset, node) in level {
                for (i, entry) in node.entries().iter().enumerate() {
                    let cid = entry.child.cid();
                    let claim = (node.height(), entry.length, entry.width);
                    if let Some(prior) = claims.insert(cid.clone(), claim)
                        && prior != claim
                    {
                        return Err(ReadError::Entity {
                            cid: parent,
                            source: ObjectError::MalformedEncoding {
                                detail: "conflicting file index claims for one CID",
                            }
                            .into(),
                        });
                    }
                    // Each node's checked sum equals its parent's length.
                    let start = offset;
                    offset += entry.length;
                    if start >= range.end || offset <= range.start {
                        continue;
                    }
                    if node.height() == 1 {
                        if parts.is_empty() {
                            base = start;
                        }
                        parts.push(FilePart {
                            length: entry.length,
                            child: entry.child.clone(),
                        });
                    } else {
                        if !cached.contains_key(cid) {
                            // The current child intersects the range. Subsequent
                            // siblings are needed only until its exclusive end.
                            let mut ready = Vec::new();
                            if F::OFFER_SIBLINGS {
                                let mut pos = offset;
                                for sibling in &node.entries()[i + 1..] {
                                    if pos >= range.end {
                                        break;
                                    }
                                    if !cached.contains_key(sibling.child.cid()) {
                                        ready.push(sibling.child.cid().clone());
                                    }
                                    pos += sibling.length;
                                }
                            }
                            let raw = self.fetch.fetch_page(cid, &ready).await?;
                            cached.insert(cid.clone(), raw);
                        }
                        // Recheck each occurrence, even on a cache hit: the
                        // same bytes may also occur off the right edge.
                        let child = node
                            .decode_child(i, cached[cid].as_ref(), self.policy)
                            .map_err(|source| ReadError::Entity {
                                cid: cid.clone(),
                                source,
                            })?;
                        next.push((cid.clone(), start, child));
                    }
                }
            }
            level = next;
        }
        self.read_parts(&parts, range.start - base..range.end - base)
            .await
            .map_err(check_kind)
    }
}
