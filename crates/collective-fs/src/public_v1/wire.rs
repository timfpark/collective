//! Object-local checks. Role, global position and right-edge checks require
//! a verified parent and are deliberately separate from this codec.

use collective_object::{
    BoundKind, CompressionCodec, EncodedObject, ObjectBounds, ObjectError, ObjectRef, Schema,
    WriteEncryption, canonical_links_from_refs, decode_envelope, decode_payload_codec_header,
    decode_public_ref_prefix, decode_uvarint, encode_object, encode_object_ref_into,
    encode_uvarint,
};

use super::{
    Bound, Child, DATA_BYTES, DIRECTORY_ENTRIES, DIRECTORY_HEIGHT, DIRECTORY_NAMES,
    DIRECTORY_WIDTH, DirectoryEntry, Entity, EntryKind, Error, FILE_BYTES, FILE_HEIGHT, FILE_PARTS,
    FILE_WIDTH, FLAT_BYTES, FLAT_PARTS, FS_NS, INDEX_ENTITY, INDEX_RAW, INLINE_BYTES, LEAF_ENTRIES,
    Manifest, NAME_BYTES, POLICY, SchemaSet, Span, add, malformed, validate_name,
};
use crate::RequiredRefs;

const BOUNDS: ObjectBounds = ObjectBounds::PUBLIC_V1;

impl RequiredRefs for Entity {
    fn required_refs(&self) -> impl Iterator<Item = &ObjectRef> {
        let (entries, spans, parts): (&[_], &[_], &[_]) = match self {
            Self::Directory(entries) | Self::Leaf(entries) => (entries, &[], &[]),
            Self::DirectoryIndex { spans, .. } => (&[], spans, &[]),
            Self::Manifest(file) => (&[], &[], &file.children),
            Self::Inline(_) | Self::Data(_) => (&[], &[], &[]),
        };
        entries
            .iter()
            .map(|e| &e.child)
            .chain(spans.iter().map(|s| &s.child))
            .chain(parts.iter().map(|p| &p.child))
    }
}

impl Entity {
    fn schema(&self) -> Schema<'static> {
        Schema {
            namespace_uuid: FS_NS,
            entity_type: match self {
                Self::Directory(_) => "directory",
                Self::Leaf(_) => "directory-leaf",
                Self::DirectoryIndex { .. } => "directory-index",
                Self::Inline(_) => "inline-file",
                Self::Data(_) => "data",
                Self::Manifest(file) if file.height == 0 => "flat-file",
                Self::Manifest(_) => "file-index",
            },
            schema_version: 1,
        }
    }

    pub(super) fn decode(
        reference: &ObjectRef,
        raw: &[u8],
        schemas: SchemaSet,
    ) -> Result<Self, Error> {
        let cid = reference.cid();
        cid.verify_raw_bytes_within_bounds(raw, &BOUNDS, POLICY)
            .map_err(|source| Error::Object { step: 1, source })?;
        let envelope = decode_envelope(raw, &BOUNDS, POLICY)
            .map_err(|source| Error::Object { step: 2, source })?;
        let (header, bytes) = decode_payload_codec_header(envelope.payload_section())
            .and_then(|(header, bytes)| {
                header.validate(POLICY)?;
                Ok((header, bytes))
            })
            .map_err(|source| Error::Object { step: 3, source })?;
        header
            .check_key_agreement(reference.is_keyed())
            .map_err(|source| Error::Object { step: 4, source })?;
        // Public v1 has identity transforms. Subtract the actual framing.
        let limit = BOUNDS.max_raw_object_bytes - (raw.len() - bytes.len());
        if bytes.len() > limit {
            return Err(Error::Object {
                step: 5,
                source: ObjectError::BoundsExceeded {
                    kind: BoundKind::DecompressedBytes,
                    actual: bytes.len(),
                    limit,
                },
            });
        }
        let (schema, fields) = Schema::decode_public_prefix(bytes)?;
        if schema.namespace_uuid != FS_NS {
            return Err(schema.unsupported(cid).into());
        }
        let fields = match (schema.entity_type, schema.schema_version, schemas) {
            (_, 1, _) => fields,
            #[cfg(test)]
            ("inline-file", 2, SchemaSet::UpgradeFixture) => fields
                .strip_prefix(&[0])
                .ok_or_else(|| malformed("missing upgrade fixture flag"))?,
            _ => return Err(schema.unsupported(cid).into()),
        };
        let mut input = Fields(fields);
        let entity = match schema.entity_type {
            "directory" => Self::Directory(input.entries(false)?),
            "directory-leaf" => Self::Leaf(input.entries(true)?),
            "directory-index" => input.directory_index()?,
            "inline-file" => Self::Inline(input.bytes(INLINE_BYTES, 0)?.to_vec()),
            "data" => Self::Data(input.bytes(DATA_BYTES, 1)?.to_vec()),
            "flat-file" => Self::Manifest(input.manifest(0)?),
            "file-index" => {
                INDEX_RAW.check(raw.len() as u64)?;
                INDEX_ENTITY.check(bytes.len() as u64)?;
                let height = input.number(FILE_HEIGHT, 1)?;
                Self::Manifest(input.manifest(height)?)
            }
            _ => return Err(schema.unsupported(cid).into()),
        };
        if !input.0.is_empty() {
            return Err(malformed("trailing filesystem fields"));
        }
        envelope.verify_required_refs(entity.required_refs())?;
        Ok(entity)
    }

    pub(super) fn encode(&self) -> Result<EncodedObject, Error> {
        let mut out = Vec::new();
        self.schema().encode_prefix(&mut out)?;
        match self {
            Self::Directory(entries) | Self::Leaf(entries) => {
                let (bound, min) = entry_bounds(matches!(self, Self::Leaf(_)));
                put_number(entries.len() as u64, bound, min, &mut out)?;
                for (i, entry) in entries.iter().enumerate() {
                    put_name(&entry.name, &mut out)?;
                    check_entry(&entries[..i], entry)?;
                    out.push(match entry.kind {
                        EntryKind::File => 0,
                        EntryKind::Directory => 1,
                    });
                    put_ref(&entry.child, &mut out)?;
                }
            }
            Self::DirectoryIndex { height, spans } => {
                put_number(*height, DIRECTORY_HEIGHT, 1, &mut out)?;
                put_number(spans.len() as u64, DIRECTORY_WIDTH, 1, &mut out)?;
                let capacity = span_capacity(*height);
                for (i, span) in spans.iter().enumerate() {
                    put_number(span.names, capacity, 1, &mut out)?;
                    put_name(&span.first, &mut out)?;
                    put_name(&span.last, &mut out)?;
                    put_ref(&span.child, &mut out)?;
                    check_span(&spans[..i], span, capacity, i + 1 == spans.len())?;
                }
            }
            Self::Inline(bytes) | Self::Data(bytes) => {
                let (bound, min) = if matches!(self, Self::Data(_)) {
                    (DATA_BYTES, 1)
                } else {
                    (INLINE_BYTES, 0)
                };
                put_number(bytes.len() as u64, bound, min, &mut out)?;
                out.extend_from_slice(bytes);
            }
            Self::Manifest(file) => {
                if file.height != 0 {
                    put_number(file.height, FILE_HEIGHT, 1, &mut out)?;
                }
                let (bytes, min, width) = file_bounds(file.height);
                put_number(file.total, bytes, min, &mut out)?;
                put_number(file.children.len() as u64, width, 1, &mut out)?;
                let mut sums = Sums::default();
                for (i, part) in file.children.iter().enumerate() {
                    sums.check(
                        file.height,
                        &file.children[..i],
                        part,
                        i + 1 == file.children.len(),
                    )?;
                    encode_uvarint(part.length, &mut out);
                    if file.height > 1 {
                        encode_uvarint(part.width, &mut out);
                        encode_uvarint(part.parts, &mut out);
                    }
                    put_ref(&part.child, &mut out)?;
                }
                sums.finish(file.total)?;
            }
        }
        let object = encode_object(
            &canonical_links_from_refs(self.required_refs()),
            &out,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &BOUNDS,
            POLICY,
        )?;
        if matches!(self, Self::Manifest(file) if file.height > 0) {
            INDEX_RAW.check(object.raw_bytes().len() as u64)?;
            INDEX_ENTITY.check(out.len() as u64)?;
        }
        Ok(object)
    }
}

fn number(value: u64, bound: Bound, min: u64) -> Result<u64, Error> {
    if bound.check(value)? < min {
        return Err(malformed("filesystem field below minimum"));
    }
    Ok(value)
}

fn put_number(value: u64, bound: Bound, min: u64, out: &mut Vec<u8>) -> Result<(), Error> {
    encode_uvarint(number(value, bound, min)?, out);
    Ok(())
}

fn put_name(name: &str, out: &mut Vec<u8>) -> Result<(), Error> {
    put_number(name.len() as u64, NAME_BYTES, 1, out)?;
    validate_name(name)?;
    out.extend_from_slice(name.as_bytes());
    Ok(())
}

fn put_ref(reference: &ObjectRef, out: &mut Vec<u8>) -> Result<(), Error> {
    if reference.is_keyed() {
        return Err(ObjectError::KeyInPlaintext.into());
    }
    reference.cid().validate_public_reference()?;
    encode_object_ref_into(reference, out);
    Ok(())
}

struct Fields<'a>(&'a [u8]);

impl<'a> Fields<'a> {
    fn number(&mut self, bound: Bound, min: u64) -> Result<u64, Error> {
        let (value, tail) = decode_uvarint(self.0)?;
        self.0 = tail;
        number(value, bound, min)
    }

    fn count(&mut self, bound: Bound, min: u64, item_bytes: usize) -> Result<usize, Error> {
        let n = self.number(bound, min)? as usize;
        if n > self.0.len() / item_bytes {
            return Err(malformed("truncated filesystem list"));
        }
        Ok(n)
    }

    fn bytes(&mut self, bound: Bound, min: u64) -> Result<&'a [u8], Error> {
        let n = self.number(bound, min)? as usize;
        let (bytes, rest) = self
            .0
            .split_at_checked(n)
            .ok_or_else(|| malformed("truncated filesystem bytes"))?;
        self.0 = rest;
        Ok(bytes)
    }

    fn name(&mut self) -> Result<String, Error> {
        let name = str::from_utf8(self.bytes(NAME_BYTES, 1)?)
            .map_err(|_| malformed("non-ASCII directory name"))?;
        validate_name(name)?;
        Ok(name.to_owned())
    }

    fn reference(&mut self) -> Result<ObjectRef, Error> {
        let (reference, rest) = decode_public_ref_prefix(self.0)?;
        self.0 = rest;
        Ok(reference)
    }

    fn entries(&mut self, leaf: bool) -> Result<Vec<DirectoryEntry>, Error> {
        let (bound, min) = entry_bounds(leaf);
        let n = self.count(bound, min, 8)?;
        let mut entries = Vec::with_capacity(n);
        for _ in 0..n {
            let name = self.name()?;
            let (kind, rest) = match self.0 {
                [0, rest @ ..] => (EntryKind::File, rest),
                [1, rest @ ..] => (EntryKind::Directory, rest),
                _ => return Err(malformed("missing or unknown entry kind")),
            };
            self.0 = rest;
            let entry = DirectoryEntry {
                name,
                kind,
                child: self.reference()?,
            };
            check_entry(&entries, &entry)?;
            entries.push(entry);
        }
        Ok(entries)
    }

    fn directory_index(&mut self) -> Result<Entity, Error> {
        let height = self.number(DIRECTORY_HEIGHT, 1)?;
        let n = self.count(DIRECTORY_WIDTH, 1, 10)?;
        let capacity = span_capacity(height);
        let mut spans = Vec::with_capacity(n);
        for i in 0..n {
            let span = Span {
                names: self.number(capacity, 1)?,
                first: self.name()?,
                last: self.name()?,
                child: self.reference()?,
            };
            check_span(&spans, &span, capacity, i + 1 == n)?;
            spans.push(span);
        }
        Ok(Entity::DirectoryIndex { height, spans })
    }

    fn manifest(&mut self, height: u64) -> Result<Manifest, Error> {
        let (bytes, min, width) = file_bounds(height);
        let total = self.number(bytes, min)?;
        let n = self.count(width, 1, if height > 1 { 8 } else { 6 })?;
        let mut children = Vec::with_capacity(n);
        let mut sums = Sums::default();
        for i in 0..n {
            let length = self.number(if height > 1 { FILE_BYTES } else { DATA_BYTES }, 1)?;
            let (width, parts) = if height > 1 {
                (self.number(FILE_WIDTH, 1)?, self.number(FILE_PARTS, 1)?)
            } else {
                (0, 1)
            };
            let part = Child {
                length,
                width,
                parts,
                child: self.reference()?,
            };
            sums.check(height, &children, &part, i + 1 == n)?;
            children.push(part);
        }
        sums.finish(total)?;
        Ok(Manifest {
            height,
            total,
            children,
        })
    }
}

fn entry_bounds(leaf: bool) -> (Bound, u64) {
    if leaf {
        (LEAF_ENTRIES, 1)
    } else {
        (DIRECTORY_ENTRIES, 0)
    }
}

fn check_entry(previous: &[DirectoryEntry], entry: &DirectoryEntry) -> Result<(), Error> {
    if previous.last().is_some_and(|p| p.name >= entry.name)
        || previous.iter().any(|p| {
            p.name.eq_ignore_ascii_case(&entry.name)
                || (p.child == entry.child && p.kind != entry.kind)
        })
    {
        return Err(malformed("unordered, colliding or inconsistent entry"));
    }
    Ok(())
}

fn span_capacity(height: u64) -> Bound {
    // height has already been checked in 1..=5.
    Bound {
        max: LEAF_ENTRIES.max * DIRECTORY_WIDTH.max.pow((height - 1) as u32),
        ..DIRECTORY_NAMES
    }
}

fn check_span(previous: &[Span], span: &Span, capacity: Bound, last: bool) -> Result<(), Error> {
    if (!last && span.names != capacity.max)
        || span.first > span.last
        || (span.names == 1) != (span.first == span.last)
        || (span.names != 1 && span.first.eq_ignore_ascii_case(&span.last))
        || previous.last().is_some_and(|p| p.last >= span.first)
        || previous.iter().any(|p| {
            p.child == span.child
                || [&p.first, &p.last].iter().any(|name| {
                    name.eq_ignore_ascii_case(&span.first) || name.eq_ignore_ascii_case(&span.last)
                })
        })
    {
        return Err(malformed("invalid directory span"));
    }
    Ok(())
}

fn file_bounds(height: u64) -> (Bound, u64, Bound) {
    if height == 0 {
        (FLAT_BYTES, INLINE_BYTES.max + 1, FLAT_PARTS)
    } else {
        (FILE_BYTES, 1, FILE_WIDTH)
    }
}

#[derive(Default)]
struct Sums {
    bytes: u64,
    parts: u64,
}

impl Sums {
    fn check(
        &mut self,
        height: u64,
        previous: &[Child],
        part: &Child,
        last: bool,
    ) -> Result<(), Error> {
        part.check_extent(height, last)?;
        if previous.iter().any(|p| p.child == part.child && p != part) {
            return Err(malformed("contradictory file children"));
        }
        self.bytes = file_bounds(height).0.check(add(self.bytes, part.length)?)?;
        self.parts = FILE_PARTS.check(add(self.parts, part.parts)?)?;
        Ok(())
    }

    fn finish(self, total: u64) -> Result<(), Error> {
        if self.bytes != total {
            return Err(malformed("manifest total disagrees with children"));
        }
        Ok(())
    }
}
