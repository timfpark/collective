//! `draft-ordered-directory-v0`: full left siblings, one possibly short
//! right edge. The root has the least height that fits the name count.

use std::collections::BTreeSet;

use collective_object::{
    CompressionCodec, EncodedObject, FormatPolicy, MIN_CID_WIRE_LEN, ObjectError, ObjectRef,
    WriteEncryption, decode_object_ref_prefix, decode_uvarint, encode_object_ref_into,
    encode_uvarint,
};

use super::{FANOUT, Layout, MAX_HEIGHT, PAGE_SIZE};
use crate::draft::directory::{
    self, Directory, DirectoryEntry, MAX_ENTRIES, check_collision, decode_name, encode_name,
    validate_name,
};
use crate::draft::{Decoder, EncodeEntity, FS_NAMESPACE_UUID, decode_entity, encode_entity};
use crate::{EntityError, RequiredRefs, Schema};

const LEAF: Schema<'static> = Schema {
    namespace_uuid: FS_NAMESPACE_UUID,
    entity_type: "ordered-leaf",
    schema_version: 1,
};
const INDEX: Schema<'static> = Schema {
    entity_type: "ordered-index",
    ..LEAF
};
const BAD_RANGE: ObjectError = ObjectError::MalformedEncoding {
    detail: "invalid ordered directory range or page shape",
};

pub(super) struct Span {
    height: usize,
    count: usize,
    first: String,
    last: String,
}

pub(super) struct Child {
    pub reference: ObjectRef,
    pub span: Span,
}

pub(super) enum Page {
    Leaf(Directory),
    Index { height: usize, children: Vec<Child> },
}

impl RequiredRefs for Page {
    fn required_refs(&self) -> impl Iterator<Item = &ObjectRef> {
        let (entries, pages): (&[_], &[_]) = match self {
            Self::Leaf(dir) => (dir.entries(), &[]),
            Self::Index { children, .. } => (&[], children),
        };
        entries
            .iter()
            .map(|e| &e.child)
            .chain(pages.iter().map(|p| &p.reference))
    }
}

impl EncodeEntity for Page {
    fn schema(&self) -> Schema<'_> {
        match self {
            Self::Leaf(_) => LEAF,
            Self::Index { .. } => INDEX,
        }
    }

    fn encode_fields(&self, out: &mut Vec<u8>) -> Result<(), ObjectError> {
        match self {
            Self::Leaf(dir) => dir.encode_fields(out),
            Self::Index { height, children } => {
                encode_uvarint(*height as u64, out);
                encode_uvarint(children.len() as u64, out);
                for child in children {
                    encode_uvarint(child.span.count as u64, out);
                    encode_name(&child.span.first, out);
                    encode_name(&child.span.last, out);
                    encode_object_ref_into(&child.reference, out);
                }
                Ok(())
            }
        }
    }
}

fn leaf(bytes: &[u8]) -> Result<(Page, &[u8]), ObjectError> {
    let (count, rest) = decode_uvarint(bytes)?;
    if count > PAGE_SIZE as u64 {
        return Err(BAD_RANGE);
    }
    let (dir, rest) = directory::decode_entries(count as usize, rest)?;
    Ok((Page::Leaf(dir), rest))
}

fn index(bytes: &[u8]) -> Result<(Page, &[u8]), ObjectError> {
    let (height, rest) = decode_uvarint(bytes)?;
    let (width, mut rest) = decode_uvarint(rest)?;
    if !(1..=MAX_HEIGHT as u64).contains(&height)
        || !(1..=FANOUT as u64).contains(&width)
        || width as usize > rest.len() / (6 + MIN_CID_WIRE_LEN)
    {
        return Err(BAD_RANGE);
    }
    let height = height as usize;
    let capacity = PAGE_SIZE * FANOUT.pow((height - 1) as u32);
    let mut children: Vec<Child> = Vec::with_capacity(width as usize);
    let mut fences = BTreeSet::new();
    for i in 0..width {
        let (count, tail) = decode_uvarint(rest)?;
        let (first, tail) = decode_name(tail)?;
        let (last, tail) = decode_name(tail)?;
        let (reference, tail) = decode_object_ref_prefix(tail)?;
        validate_name(first)?;
        validate_name(last)?;
        if !(1..=capacity as u64).contains(&count)
            || (i + 1 < width && count != capacity as u64)
            || first > last
            || (count == 1) != (first == last)
            || children
                .last()
                .is_some_and(|c| c.span.last.as_str() >= first)
            || children
                .iter()
                .any(|c| c.reference.cid() == reference.cid())
        {
            return Err(BAD_RANGE);
        }
        check_collision(&mut fences, first)?;
        if first != last {
            check_collision(&mut fences, last)?;
        }
        children.push(Child {
            reference,
            span: Span {
                height: height - 1,
                count: count as usize,
                first: first.into(),
                last: last.into(),
            },
        });
        rest = tail;
    }
    Ok((Page::Index { height, children }, rest))
}

impl Page {
    fn extent(&self) -> (usize, usize, &str, &str) {
        match self {
            Self::Leaf(dir) => {
                let entries = dir.entries();
                (
                    0,
                    entries.len(),
                    entries.first().map_or("", |e| e.name.as_str()),
                    entries.last().map_or("", |e| e.name.as_str()),
                )
            }
            Self::Index { height, children } => (
                *height,
                children.iter().map(|c| c.span.count).sum(),
                &children[0].span.first,
                &children[children.len() - 1].span.last,
            ),
        }
    }

    pub fn decode(
        layout: Layout,
        reference: &ObjectRef,
        raw: &[u8],
        expected: Option<&Span>,
        policy: FormatPolicy,
    ) -> Result<Self, EntityError> {
        if layout == Layout::Flat {
            return Directory::decode(reference, raw, policy).map(Self::Leaf);
        }
        // A directory root starts a new choice. An authenticated span, on
        // the other hand, can only point to another ordered page.
        let terminal = if layout == Layout::Adaptive && expected.is_none() {
            Decoder {
                schema: directory::SCHEMA,
                decode_fields: |bytes| {
                    let (dir, rest) = directory::decode_fields(bytes)?;
                    Ok((Self::Leaf(dir), rest))
                },
            }
        } else {
            Decoder {
                schema: LEAF,
                decode_fields: leaf,
            }
        };
        let page = decode_entity(
            reference,
            raw,
            &[
                terminal,
                Decoder {
                    schema: INDEX,
                    decode_fields: index,
                },
            ],
            policy,
        )?;
        if let Some(span) = expected {
            if page.extent()
                != (
                    span.height,
                    span.count,
                    span.first.as_str(),
                    span.last.as_str(),
                )
            {
                return Err(BAD_RANGE.into());
            }
        } else if let Self::Index { children, .. } = &page
            && (children.len() == 1
                || (layout == Layout::Adaptive && page.extent().1 <= MAX_ENTRIES))
        {
            return Err(BAD_RANGE.into());
        }
        Ok(page)
    }

    fn write(
        &self,
        batch: &mut Vec<EncodedObject>,
        policy: FormatPolicy,
    ) -> Result<Child, ObjectError> {
        let object = encode_entity(self, CompressionCodec::NONE, WriteEncryption::None, policy)?;
        let reference = object.public_ref();
        batch.push(object);
        let (height, count, first, last) = self.extent();
        Ok(Child {
            reference,
            span: Span {
                height,
                count,
                first: first.into(),
                last: last.into(),
            },
        })
    }
}

/// Visit both authenticated edge leaves if the key falls in a gap.
pub(super) fn select(mut children: Vec<Child>, name: &str) -> Vec<Child> {
    let i = children.partition_point(|c| c.span.last.as_str() < name);
    let start = if i == children.len() || children[i].span.first.as_str() > name {
        i.saturating_sub(1)
    } else {
        i
    };
    children.truncate(i + 1);
    children.drain(..start);
    children
}

pub(super) fn pack(
    layout: Layout,
    mut entries: Vec<DirectoryEntry>,
    policy: FormatPolicy,
) -> Result<Vec<EncodedObject>, ObjectError> {
    directory::validate_entries(&entries)?;
    if layout == Layout::Adaptive && entries.iter().any(|entry| entry.child.is_keyed()) {
        return Err(ObjectError::KeyInPlaintext);
    }
    entries.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    // Even 256 maximum-length names with a 258-byte public CID twice
    // (field and link) fit below 200 KiB with at most 256 links. The codec still
    // enforces the object bounds; an encoding error never triggers paging.
    if layout == Layout::Adaptive && entries.len() <= MAX_ENTRIES {
        return Layout::Flat.encode(entries, policy);
    }
    let mut batch = Vec::new();
    if entries.is_empty() {
        Page::Leaf(Directory::new(entries)?).write(&mut batch, policy)?;
        return Ok(batch);
    }
    let mut level = Vec::new();
    for chunk in entries.chunks(PAGE_SIZE) {
        let page = Page::Leaf(Directory::new(chunk.to_vec())?);
        level.push(page.write(&mut batch, policy)?);
    }
    let mut height = 0;
    while level.len() > 1 {
        height += 1;
        let mut previous = level.into_iter();
        level = Vec::new();
        while previous.len() > 0 {
            let children = previous.by_ref().take(FANOUT).collect();
            let page = Page::Index { height, children };
            level.push(page.write(&mut batch, policy)?);
        }
    }
    Ok(batch)
}
