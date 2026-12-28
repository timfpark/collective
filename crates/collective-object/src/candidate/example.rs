//! Synthetic schemas from the vector guide, not part of the object format.

use alloc::vec::Vec;

use super::{
    Failure, WireResult, append_reference, check_cid_header, checked_raw_len, cid_prefix, decode,
    encode, malformed,
};
use crate::{Cid, MIN_CID_WIRE_LEN, ObjectRef, Schema, decode_uvarint, encode_uvarint};

pub(super) const LEAF: Schema<'static> = Schema {
    namespace_uuid: 0x81df50e3_dc28_4ad9_80d2_9836cdb86a6a_u128.to_be_bytes(),
    entity_type: "x",
    schema_version: 1,
};
pub(super) const TEXT: Schema<'static> = Schema {
    schema_version: 127,
    ..LEAF
};
pub(super) const BRANCH: Schema<'static> = Schema {
    schema_version: 128,
    ..LEAF
};
pub(super) const WIDEST: Schema<'static> = Schema {
    entity_type: "x-012345678901234567890123456789012345678901234567890123456789ab",
    schema_version: u64::MAX,
    ..LEAF
};

#[derive(PartialEq, Eq)]
pub(super) enum Example<'a> {
    Leaf,
    Text(&'a str),
    Branch {
        mention: Cid,
        children: Vec<ObjectRef>,
    },
    Widest,
}

impl<'a> Example<'a> {
    pub(super) fn read(
        reference: &ObjectRef,
        raw: &'a [u8],
        limit: usize,
    ) -> Result<Self, Failure> {
        let entity = decode(reference, raw, limit)?;
        Self::read_fields(reference.cid(), entity).map_err(|e| Failure(6, e))
    }

    fn read_fields(cid: &Cid, entity: super::Entity<'a>) -> WireResult<Self> {
        let fields = entity.fields;
        let (value, rest) = match entity.schema {
            LEAF => (Self::Leaf, fields),
            WIDEST => (Self::Widest, fields),
            TEXT => {
                let (len, rest) = decode_uvarint(fields)?;
                if len > rest.len() as u64 {
                    return Err(malformed("truncated text"));
                }
                let (text, rest) = rest.split_at(len as usize);
                let text = str::from_utf8(text).map_err(|_| malformed("invalid UTF-8"))?;
                (Self::Text(text), rest)
            }
            BRANCH => {
                let (mention, rest) = cid_prefix(fields)?;
                let (count, mut rest) = decode_uvarint(rest)?;
                if count > (rest.len() / (1 + MIN_CID_WIRE_LEN)) as u64 {
                    return Err(malformed("truncated references"));
                }
                let mut children = Vec::new();
                for _ in 0..count {
                    let (reference, tail) = super::reference_prefix(rest)?;
                    children.push(reference);
                    rest = tail;
                }
                (Self::Branch { mention, children }, rest)
            }
            unknown => return Err(unknown.unsupported(cid).into()),
        };
        entity.finish(rest, value.children())?;
        Ok(value)
    }

    fn children(&self) -> &[ObjectRef] {
        match self {
            Self::Branch { children, .. } => children,
            _ => &[],
        }
    }

    pub(super) fn write(&self) -> WireResult<(Cid, Vec<u8>)> {
        let mut fields = Vec::new();
        let schema = match self {
            Self::Leaf => LEAF,
            Self::Widest => WIDEST,
            Self::Text(text) => {
                encode_uvarint(text.len() as u64, &mut fields);
                checked_raw_len(&[], fields.len().saturating_add(text.len()))?;
                fields.extend_from_slice(text.as_bytes());
                TEXT
            }
            Self::Branch { mention, children } => {
                check_cid_header(mention.as_canonical_bytes())?;
                checked_raw_len(&[], children.len().saturating_mul(1 + MIN_CID_WIRE_LEN))?;
                fields.extend_from_slice(mention.as_canonical_bytes());
                encode_uvarint(children.len() as u64, &mut fields);
                for reference in children {
                    append_reference(reference, &mut fields)?;
                }
                BRANCH
            }
        };
        encode(schema, &fields, self.children())
    }
}
