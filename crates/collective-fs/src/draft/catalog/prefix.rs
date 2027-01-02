//! `draft-prefix-directory-v0`: sparse, five-bit SHA-256 routes. A hash
//! selects a bucket, never an entry. Only exact name bytes decide a match.

use collective_object::{
    Cid, CompressionCodec, EncodedObject, FormatPolicy, MIN_CID_WIRE_LEN, ObjectError, ObjectRef,
    WriteEncryption, decode_object_ref_prefix, decode_uvarint, encode_object_ref_into,
    encode_uvarint,
};

use super::{MAX_NAMES, PAGE_SIZE};
use crate::draft::directory::{self, Directory, DirectoryEntry, MAX_ENTRIES};
use crate::draft::{Decoder, EncodeEntity, FS_NAMESPACE_UUID, decode_entity, encode_entity};
use crate::{EntityError, RequiredRefs, Schema};

const BITS: usize = 5;
const WIDTH: usize = 1 << BITS;
const LEVELS: usize = 3;
const LEAF: Schema<'static> = Schema {
    namespace_uuid: FS_NAMESPACE_UUID,
    entity_type: "prefix-leaf",
    schema_version: 1,
};
const INDEX: Schema<'static> = Schema {
    entity_type: "prefix-index",
    ..LEAF
};
const BAD_BUCKET: ObjectError = ObjectError::MalformedEncoding {
    detail: "invalid prefix directory route, occupancy or count",
};

fn route(name: &str, depth: usize) -> usize {
    let hash = Cid::from_draft_sha256(name.as_bytes());
    let high = u16::from_be_bytes([hash.digest()[0], hash.digest()[1]]);
    usize::from(high) >> (16 - depth * BITS)
}

pub(super) struct Bucket {
    depth: usize,
    prefix: usize,
    count: usize,
}

pub(super) struct Child {
    pub reference: ObjectRef,
    pub bucket: Bucket,
}

pub(super) enum Page {
    Leaf(Directory),
    Index {
        depth: usize,
        prefix: usize,
        children: Vec<Child>,
    },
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
            Self::Index {
                depth,
                prefix,
                children,
            } => {
                encode_uvarint(*depth as u64, out);
                encode_uvarint(*prefix as u64, out);
                encode_uvarint(children.len() as u64, out);
                for child in children {
                    out.push((child.bucket.prefix % WIDTH) as u8);
                    encode_uvarint(child.bucket.count as u64, out);
                    encode_object_ref_into(&child.reference, out);
                }
                Ok(())
            }
        }
    }
}

fn leaf(bytes: &[u8]) -> Result<(Page, &[u8]), ObjectError> {
    let (count, rest) = decode_uvarint(bytes)?;
    if count > MAX_ENTRIES as u64 {
        return Err(BAD_BUCKET);
    }
    let (dir, rest) = directory::decode_entries(count as usize, rest)?;
    Ok((Page::Leaf(dir), rest))
}

fn index(bytes: &[u8]) -> Result<(Page, &[u8]), ObjectError> {
    let (depth, rest) = decode_uvarint(bytes)?;
    let (prefix, rest) = decode_uvarint(rest)?;
    let (width, mut rest) = decode_uvarint(rest)?;
    if depth >= LEVELS as u64
        || prefix >= 1 << (BITS * depth as usize)
        || !(1..=WIDTH as u64).contains(&width)
        || width as usize > rest.len() / (3 + MIN_CID_WIRE_LEN)
    {
        return Err(BAD_BUCKET);
    }
    let depth = depth as usize;
    let prefix = prefix as usize;
    let capacity = MAX_ENTRIES * WIDTH.pow((LEVELS - depth - 1) as u32);
    let mut children: Vec<Child> = Vec::with_capacity(width as usize);
    let mut total = 0;
    for _ in 0..width {
        let (&slot, tail) = rest.split_first().ok_or(BAD_BUCKET)?;
        let (count, tail) = decode_uvarint(tail)?;
        let (reference, tail) = decode_object_ref_prefix(tail)?;
        let slot = usize::from(slot);
        let next = prefix * WIDTH + slot;
        if slot >= WIDTH
            || !(1..=capacity as u64).contains(&count)
            || children.last().is_some_and(|c| c.bucket.prefix >= next)
            || children
                .iter()
                .any(|c| c.reference.cid() == reference.cid())
        {
            return Err(BAD_BUCKET);
        }
        total += count as usize;
        children.push(Child {
            reference,
            bucket: Bucket {
                depth: depth + 1,
                prefix: next,
                count: count as usize,
            },
        });
        rest = tail;
    }
    if !(PAGE_SIZE + 1..=MAX_NAMES).contains(&total) {
        return Err(BAD_BUCKET);
    }
    Ok((
        Page::Index {
            depth,
            prefix,
            children,
        },
        rest,
    ))
}

impl Page {
    pub fn decode(
        reference: &ObjectRef,
        raw: &[u8],
        expected: Option<&Bucket>,
        policy: FormatPolicy,
    ) -> Result<Self, EntityError> {
        let page = decode_entity(
            reference,
            raw,
            &[
                Decoder {
                    schema: LEAF,
                    decode_fields: leaf,
                },
                Decoder {
                    schema: INDEX,
                    decode_fields: index,
                },
            ],
            policy,
        )?;
        let (depth, prefix) = expected.map_or((0, 0), |b| (b.depth, b.prefix));
        match &page {
            Self::Leaf(dir) => {
                let entries = dir.entries();
                if (depth < LEVELS && entries.len() > PAGE_SIZE)
                    || expected.is_some_and(|b| {
                        b.count != entries.len()
                            || entries.iter().any(|e| route(&e.name, depth) != prefix)
                    })
                {
                    return Err(BAD_BUCKET.into());
                }
            }
            Self::Index {
                depth: actual_depth,
                prefix: actual_prefix,
                children,
            } => {
                if (*actual_depth, *actual_prefix) != (depth, prefix)
                    || expected.is_some_and(|b| {
                        b.count != children.iter().map(|c| c.bucket.count).sum::<usize>()
                    })
                {
                    return Err(BAD_BUCKET.into());
                }
            }
        }
        Ok(page)
    }
}

/// A checked index is nonempty. Only an absent slot needs no child proof.
pub(super) fn select(mut children: Vec<Child>, name: &str) -> Vec<Child> {
    let next = route(name, children[0].bucket.depth);
    children.retain(|child| child.bucket.prefix == next);
    children
}

fn write(
    entries: Vec<DirectoryEntry>,
    depth: usize,
    prefix: usize,
    batch: &mut Vec<EncodedObject>,
    policy: FormatPolicy,
) -> Result<ObjectRef, ObjectError> {
    let page = if entries.len() <= PAGE_SIZE || depth == LEVELS {
        if entries.len() > MAX_ENTRIES {
            return Err(ObjectError::MalformedEncoding {
                detail: "prefix directory exceeds 256 names in one terminal bucket",
            });
        }
        Page::Leaf(Directory::new(entries)?)
    } else {
        let mut slots: [Vec<_>; WIDTH] = std::array::from_fn(|_| Vec::new());
        for entry in entries {
            let slot = route(&entry.name, depth + 1) % WIDTH;
            slots[slot].push(entry);
        }
        let mut children = Vec::new();
        for (slot, group) in slots.into_iter().enumerate() {
            if group.is_empty() {
                continue;
            }
            let bucket = Bucket {
                depth: depth + 1,
                prefix: prefix * WIDTH + slot,
                count: group.len(),
            };
            children.push(Child {
                reference: write(group, bucket.depth, bucket.prefix, batch, policy)?,
                bucket,
            });
        }
        Page::Index {
            depth,
            prefix,
            children,
        }
    };
    let object = encode_entity(&page, CompressionCodec::NONE, WriteEncryption::None, policy)?;
    let reference = object.public_ref();
    batch.push(object);
    Ok(reference)
}

pub(super) fn pack(
    entries: Vec<DirectoryEntry>,
    policy: FormatPolicy,
) -> Result<Vec<EncodedObject>, ObjectError> {
    if entries.len() > MAX_NAMES {
        return Err(BAD_BUCKET);
    }
    if entries.len() > PAGE_SIZE {
        directory::validate_entries(&entries)?;
    }
    let mut batch = Vec::new();
    write(entries, 0, 0, &mut batch, policy)?;
    Ok(batch)
}
