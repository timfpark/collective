//! Public history conformance only. No draft layout, timestamp or author
//! assertion can be selected when constructing a candidate.

use alloc::collections::BTreeSet;
use alloc::vec;
use alloc::vec::Vec;
use core::iter;

use super::{
    Entity, Error, Failure, WireResult, append_reference, bounded, check_cid_header, cid_prefix,
    decode, encode, malformed, reference_prefix,
};
use crate::{
    BoundKind, COMMIT_AUTHOR_TAG_NONE, COMMIT_PARENT_REF_TAG_BARE, COMMIT_PARENT_REF_TAG_KEYED,
    COMMITTED_AT_ABSENT, Cid, CommitBounds, CommitParentRef, HISTORY_INDEX_PREV_ABSENT,
    HISTORY_INDEX_PREV_PRESENT, MIN_CID_WIRE_LEN, ObjectError, ObjectRef, Schema, decode_uvarint,
    encode_commit_parent_ref_into, encode_uvarint,
};

pub(super) const COMMIT: Schema<'static> = Schema {
    namespace_uuid: 0xddc03f6c_4575_411b_a99f_9e0804c2d27d_u128.to_be_bytes(),
    entity_type: "commit",
    schema_version: 1,
};
pub(super) const INDEX: Schema<'static> = Schema {
    entity_type: "history-index",
    ..COMMIT
};
pub(super) const LIMITS: CommitBounds = CommitBounds::DRAFT_DEFAULT;

#[derive(PartialEq, Eq)]
pub(super) enum History<'a> {
    Commit {
        data_root: ObjectRef,
        parents: Vec<CommitParentRef>,
        message: &'a str,
    },
    Index {
        entries: Vec<ObjectRef>,
        prev_index: Option<ObjectRef>,
    },
}

fn list_count(bytes: &[u8], kind: BoundKind, limit: usize) -> WireResult<(usize, &[u8])> {
    let (n, rest) = decode_uvarint(bytes)?;
    let count = bounded(n, kind, limit)?;
    if count > rest.len() / (1 + MIN_CID_WIRE_LEN) {
        return Err(malformed("truncated history references"));
    }
    Ok((count, rest))
}

fn distinct<'a>(cids: impl Iterator<Item = &'a Cid>) -> WireResult<()> {
    let mut seen = BTreeSet::new();
    for cid in cids {
        if !seen.insert(cid) {
            return Err(malformed("duplicate or overlapping history CIDs"));
        }
    }
    Ok(())
}

impl<'a> History<'a> {
    /// Decode by the object's own identity, then check the requested role.
    pub(super) fn read(
        reference: &ObjectRef,
        raw: &'a [u8],
        limit: usize,
        expected: Schema<'_>,
    ) -> Result<Self, Failure> {
        let entity = decode(reference, raw, limit)?;
        let value = Self::read_fields(reference.cid(), &entity).map_err(|e| Failure(6, e))?;
        if entity.schema != expected {
            return Err(Failure(6, Error::WrongEntityType));
        }
        Ok(value)
    }

    fn read_fields(cid: &Cid, entity: &Entity<'a>) -> WireResult<Self> {
        let (value, rest) = match entity.schema {
            COMMIT => Self::commit(entity.fields)?,
            INDEX => Self::index(entity.fields)?,
            unknown => return Err(unknown.unsupported(cid).into()),
        };
        entity.finish(rest, &value.checked_children()?)?;
        Ok(value)
    }

    fn commit(fields: &'a [u8]) -> WireResult<(Self, &'a [u8])> {
        let (data_root, rest) = reference_prefix(fields)?;
        let (count, mut rest) =
            list_count(rest, BoundKind::CommitParents, LIMITS.max_commit_parents)?;
        let mut parents = Vec::with_capacity(count);
        for _ in 0..count {
            let bytes = match rest {
                [COMMIT_PARENT_REF_TAG_BARE, tail @ ..] => tail,
                [COMMIT_PARENT_REF_TAG_KEYED, ..] => return Err(ObjectError::KeyInPlaintext.into()),
                _ => return Err(malformed("invalid bare parent tag")),
            };
            let (cid, tail) = cid_prefix(bytes)?;
            parents.push(CommitParentRef::bare(cid));
            rest = tail;
        }
        let rest = rest
            .strip_prefix(&[COMMITTED_AT_ABSENT])
            .ok_or(malformed("commit time must be absent"))?;
        let (len, rest) = decode_uvarint(rest)?;
        let len = bounded(
            len,
            BoundKind::CommitMessageBytes,
            LIMITS.max_commit_message_bytes,
        )?;
        let (message, rest) = rest
            .split_at_checked(len)
            .ok_or(malformed("truncated message"))?;
        let message = str::from_utf8(message).map_err(|_| malformed("invalid UTF-8 message"))?;
        let rest = rest
            .strip_prefix(&[COMMIT_AUTHOR_TAG_NONE])
            .ok_or(malformed("commit author must be absent"))?;
        Ok((
            Self::Commit {
                data_root,
                parents,
                message,
            },
            rest,
        ))
    }

    fn index(fields: &'a [u8]) -> WireResult<(Self, &'a [u8])> {
        let (count, mut rest) = list_count(
            fields,
            BoundKind::HistoryIndexEntries,
            LIMITS.max_history_index_entries,
        )?;
        if count == 0 {
            return Err(malformed("empty history index"));
        }
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            let (entry, tail) = reference_prefix(rest)?;
            entries.push(entry);
            rest = tail;
        }
        let (prev_index, rest) = match rest {
            [HISTORY_INDEX_PREV_ABSENT, tail @ ..] => (None, tail),
            [HISTORY_INDEX_PREV_PRESENT, bytes @ ..] => {
                let (previous, tail) = reference_prefix(bytes)?;
                (Some(previous), tail)
            }
            _ => return Err(malformed("missing or invalid previous page flag")),
        };
        Ok((
            Self::Index {
                entries,
                prev_index,
            },
            rest,
        ))
    }

    fn checked_children(&self) -> WireResult<Vec<ObjectRef>> {
        match self {
            Self::Commit {
                data_root,
                parents,
                message,
            } => {
                bounded(
                    parents.len() as u64,
                    BoundKind::CommitParents,
                    LIMITS.max_commit_parents,
                )?;
                bounded(
                    message.len() as u64,
                    BoundKind::CommitMessageBytes,
                    LIMITS.max_commit_message_bytes,
                )?;
                distinct(
                    iter::once(data_root.cid()).chain(parents.iter().map(CommitParentRef::cid)),
                )?;
                Ok(vec![data_root.clone()])
            }
            Self::Index {
                entries,
                prev_index,
            } => {
                if entries.is_empty() {
                    return Err(malformed("empty history index"));
                }
                bounded(
                    entries.len() as u64,
                    BoundKind::HistoryIndexEntries,
                    LIMITS.max_history_index_entries,
                )?;
                let children = entries.iter().chain(prev_index);
                distinct(children.clone().map(ObjectRef::cid))?;
                Ok(children.cloned().collect())
            }
        }
    }

    pub(super) fn write(&self) -> WireResult<(Cid, Vec<u8>)> {
        let children = self.checked_children()?;
        let mut fields = Vec::new();
        let schema = match self {
            Self::Commit {
                data_root,
                parents,
                message,
            } => {
                append_reference(data_root, &mut fields)?;
                encode_uvarint(parents.len() as u64, &mut fields);
                for parent in parents {
                    if parent.is_keyed() {
                        return Err(ObjectError::KeyInPlaintext.into());
                    }
                    check_cid_header(parent.cid().as_canonical_bytes())?;
                    encode_commit_parent_ref_into(parent, &mut fields);
                }
                fields.push(COMMITTED_AT_ABSENT);
                encode_uvarint(message.len() as u64, &mut fields);
                fields.extend_from_slice(message.as_bytes());
                fields.push(COMMIT_AUTHOR_TAG_NONE);
                COMMIT
            }
            Self::Index {
                entries,
                prev_index,
            } => {
                encode_uvarint(entries.len() as u64, &mut fields);
                for entry in entries {
                    append_reference(entry, &mut fields)?;
                }
                if let Some(previous) = prev_index {
                    fields.push(HISTORY_INDEX_PREV_PRESENT);
                    append_reference(previous, &mut fields)?;
                } else {
                    fields.push(HISTORY_INDEX_PREV_ABSENT);
                }
                INDEX
            }
        };
        encode(schema, &fields, &children)
    }
}
