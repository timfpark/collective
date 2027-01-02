//! The synthetic schemas in the vector guide are not production entity types.

use super::*;
use collective_object::{
    MIN_CID_WIRE_LEN, canonical_links_from_refs, decode_uvarint, encode_object_ref_into,
    encode_uvarint,
};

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
    pub(super) fn read(cid: &Cid, decoded: &'a DecodedObject) -> Result<Self, ObjectError> {
        let (schema, fields) = Schema::decode_public_prefix(decoded.entity_bytes())?;
        let malformed = ObjectError::MalformedEncoding {
            detail: "invalid example fields",
        };
        let (value, rest) = match schema {
            LEAF => (Self::Leaf, fields),
            WIDEST => (Self::Widest, fields),
            TEXT => {
                let (len, rest) = decode_uvarint(fields)?;
                if len > rest.len() as u64 {
                    return Err(malformed);
                }
                let (text, rest) = rest.split_at(len as usize);
                let text = str::from_utf8(text).map_err(|_| malformed.clone())?;
                (Self::Text(text), rest)
            }
            BRANCH => {
                let (mention, rest) = Cid::decode_public_prefix(fields)?;
                let (count, mut rest) = decode_uvarint(rest)?;
                if count > (rest.len() / (1 + MIN_CID_WIRE_LEN)) as u64 {
                    return Err(malformed);
                }
                let mut children = Vec::new();
                for _ in 0..count {
                    let (reference, tail) = decode_public_ref_prefix(rest)?;
                    children.push(reference);
                    rest = tail;
                }
                (Self::Branch { mention, children }, rest)
            }
            unknown => return Err(unknown.unsupported(cid)),
        };
        if !rest.is_empty() {
            return Err(malformed);
        }
        decoded.verify_required_refs(value.children())?;
        Ok(value)
    }

    fn children(&self) -> &[ObjectRef] {
        match self {
            Self::Branch { children, .. } => children,
            _ => &[],
        }
    }

    pub(super) fn write(&self) -> Result<EncodedObject, ObjectError> {
        let mut bytes = Vec::new();
        match self {
            Self::Leaf => LEAF.encode_prefix(&mut bytes)?,
            Self::Widest => WIDEST.encode_prefix(&mut bytes)?,
            Self::Text(text) => {
                TEXT.encode_prefix(&mut bytes)?;
                encode_uvarint(text.len() as u64, &mut bytes);
                bytes.extend_from_slice(text.as_bytes());
            }
            Self::Branch { mention, children } => {
                BRANCH.encode_prefix(&mut bytes)?;
                mention.validate_public_reference()?;
                bytes.extend_from_slice(mention.as_canonical_bytes());
                encode_uvarint(children.len() as u64, &mut bytes);
                for reference in children {
                    reference.validate_public()?;
                    encode_object_ref_into(reference, &mut bytes);
                }
            }
        }
        write(&canonical_links_from_refs(self.children()), &bytes)
    }
}

fn write(links: &[Cid], bytes: &[u8]) -> Result<EncodedObject, ObjectError> {
    encode_object(
        links,
        bytes,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &BOUNDS,
        POLICY,
    )
}

pub(super) fn check(
    row: &Value,
    raw: &[u8],
    cid: &Cid,
    decoded: &DecodedObject,
) -> Result<(), ObjectError> {
    let id = row["id"].as_str().unwrap();
    let value = Example::read(cid, decoded)?;
    let text;
    let logical = match row["schema"].as_str().unwrap() {
        "leaf" => Example::Leaf,
        "widest" => Example::Widest,
        "text" => {
            let n = row["repeat"].as_u64().unwrap_or(1);
            text = row["text"]
                .as_str()
                .unwrap()
                .repeat(usize::try_from(n).unwrap());
            Example::Text(&text)
        }
        "branch" => Example::Branch {
            mention: text_cid(&row["mention"]),
            children: cids(&row["required_refs"])
                .into_iter()
                .map(ObjectRef::public)
                .collect(),
        },
        unknown => panic!("unknown example {unknown}"),
    };
    assert!(logical == value, "{id}: fields differ");
    for entity in [logical, value] {
        let encoded = entity.write().expect(id);
        assert!(encoded.raw_bytes() == raw, "{id}: non-identical encoding");
        assert_eq!(encoded.cid(), cid, "{id}");
    }
    Ok(())
}

#[test]
fn writer_counts_prefix_and_links_and_cannot_relax_the_frozen_limits() {
    let raw = fixture("boundary/max-raw.bin");
    let link = hash_object(&raw);
    let decoded =
        decode_object_for_ref(&ObjectRef::public(link.clone()), &raw, &BOUNDS, POLICY).unwrap();
    let mut bytes = decoded.into_entity_bytes();
    bytes.push(0);
    let relaxed = ObjectBounds {
        max_raw_object_bytes: usize::MAX,
        max_decompressed_bytes: usize::MAX,
        max_links: usize::MAX,
    };
    for links in [vec![], vec![link.clone()]] {
        let limit = BOUNDS.max_decompressed_bytes - links.len() * link.as_canonical_bytes().len();
        assert_eq!(
            encode_object(
                &links,
                &bytes[..=limit],
                CompressionCodec::NONE,
                WriteEncryption::None,
                &relaxed,
                POLICY
            ),
            Err(ObjectError::BoundsExceeded {
                kind: BoundKind::DecompressedBytes,
                actual: limit + 1,
                limit
            })
        );
    }
    let over = fixture("malformed/raw-over-limit.bin");
    assert!(matches!(
        link.verify_raw_bytes_within_bounds(&over, &relaxed, POLICY),
        Err(ObjectError::RawObjectTooLarge {
            limit: 4_194_304,
            ..
        })
    ));
    let raw = fixture("boundary/max-links.bin");
    let cid = hash_object(&raw);
    let decoded =
        decode_object_for_ref(&ObjectRef::public(cid.clone()), &raw, &BOUNDS, POLICY).unwrap();
    let mut links = decoded.links().to_vec();
    links.push(cid);
    assert!(matches!(
        encode_object(
            &links,
            decoded.entity_bytes(),
            CompressionCodec::NONE,
            WriteEncryption::None,
            &relaxed,
            POLICY
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::LinkCount,
            actual: 4097,
            ..
        })
    ));
}

#[test]
fn writers_reject_draft_links_keyed_children_and_non_v4_namespaces() {
    let mut entity = vec![];
    LEAF.encode_prefix(&mut entity).unwrap();
    let draft = Cid::from_draft_sha256(b"draft");
    assert_eq!(
        write(&[draft], &entity),
        Err(ObjectError::DraftNotAllowed { id: 0x81 })
    );
    let target = hash_object(&fixture("valid/leaf.bin"));
    let keyed = ObjectRef::keyed(target.clone(), ObjectKey::from_array([0; 32]));
    assert_eq!(
        Example::Branch {
            mention: target,
            children: vec![keyed]
        }
        .write(),
        Err(ObjectError::KeyInPlaintext)
    );
    entity[6] = 0;
    assert!(matches!(
        write(&[], &entity),
        Err(ObjectError::MalformedEncoding { .. })
    ));
}
