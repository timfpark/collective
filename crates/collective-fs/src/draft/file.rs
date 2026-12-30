//! Bounded `draft-file-v0` files and data leaves (ADR 0018).
//!
//! Use [`super::encode_entity`] to write either value. [`File::decode`]
//! checks all file references without opening children. Use
//! [`FilePart::decode_data`] to verify a referenced child and its length.

use std::collections::BTreeMap;
use std::fmt;

use collective_object::{
    FormatPolicy, MIN_CID_WIRE_LEN, ObjectError, ObjectRef, decode_object_ref_prefix,
    decode_uvarint, encode_object_ref_into, encode_uvarint,
};
use zeroize::Zeroizing;

use super::{Decoder, EncodeEntity, FS_NAMESPACE_UUID, decode_entity, directory, wrong_kind};
use crate::{EntityError, RequiredRefs, Schema};

pub const MAX_INLINE_BYTES: usize = 4_096;
pub const MAX_DATA_BYTES: usize = 1_048_576;
pub const MAX_FILE_PARTS: usize = 256;
pub const MAX_FILE_BYTES: u64 = MAX_DATA_BYTES as u64 * MAX_FILE_PARTS as u64;

const INLINE: u8 = 0;
const PARTS: u8 = 1;
const MIN_PART_BYTES: usize = 1 + 1 + MIN_CID_WIRE_LEN; // length, reference tag, CID

/// Exact decoder for the ordinary draft, independent of its children's schemas.
pub const FILE_V1: Decoder<File> = FileSchema::V1.decoder();

/// Only `V1` is used by the preview. The sizing experiment pins a separate
/// version for each alternate cutoff, never a caller-supplied bound on v1.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileSchema {
    V1,
    Inline1KiB,
    Inline16KiB,
}

/// Exact decoder for a standalone data leaf. For a file read, use
/// [`FilePart::decode_data`] to also check the parent's length claim.
pub const DATA_V1: Decoder<Data> = Decoder {
    schema: Schema {
        namespace_uuid: FS_NAMESPACE_UUID,
        entity_type: "data",
        schema_version: 1,
    },
    decode_fields: decode_data_fields,
};

/// One occurrence of a whole data object in logical file order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilePart {
    /// Decoded content bytes, not the size of the stored object.
    pub length: u64,
    pub child: ObjectRef,
}

impl FilePart {
    /// Verify the exact bytes supplied for `child.cid()` before exposing
    /// any content. A known file or directory in this position is a wrong-kind
    /// writer error, not an unsupported schema.
    pub fn decode_data(&self, raw: &[u8], policy: FormatPolicy) -> Result<Data, EntityError> {
        let decoders = [
            DATA_V1,
            wrong_kind(FILE_V1.schema),
            wrong_kind(directory::SCHEMA),
        ];
        let data = decode_entity(&self.child, raw, &decoders, policy)?;
        self.check_length(data)
    }

    /// Apply the parent length constraint to an independently verified leaf.
    pub fn check_length(&self, data: Data) -> Result<Data, EntityError> {
        if data.as_bytes().len() as u64 != self.length {
            return Err(ObjectError::MalformedEncoding {
                detail: "data length does not match file part length",
            }
            .into());
        }
        Ok(data)
    }
}

/// A file with exactly one representation. The length is derived on write
/// and checked against the stored length on read.
#[derive(Clone, PartialEq, Eq)]
pub struct File {
    schema: FileSchema,
    byte_len: u64,
    contents: Contents,
}

#[derive(Clone, PartialEq, Eq)]
enum Contents {
    Inline(Zeroizing<Vec<u8>>),
    Parts(Vec<FilePart>),
}

impl FileSchema {
    #[must_use]
    pub const fn version(self) -> u64 {
        match self {
            Self::V1 => 1,
            Self::Inline1KiB => 2,
            Self::Inline16KiB => 3,
        }
    }

    #[must_use]
    pub const fn inline_limit(self) -> usize {
        match self {
            Self::V1 => MAX_INLINE_BYTES,
            Self::Inline1KiB => 1024,
            Self::Inline16KiB => 16 * 1024,
        }
    }

    const fn decoder(self) -> Decoder<File> {
        Decoder {
            schema: Schema {
                namespace_uuid: FS_NAMESPACE_UUID,
                entity_type: "file",
                schema_version: self.version(),
            },
            decode_fields: match self {
                Self::V1 => |fields| decode_file_fields(Self::V1, fields),
                Self::Inline1KiB => |fields| decode_file_fields(Self::Inline1KiB, fields),
                Self::Inline16KiB => |fields| decode_file_fields(Self::Inline16KiB, fields),
            },
        }
    }

    /// Accept only this exact version, even if another version would allow
    /// the same representation at this length.
    pub fn decode(
        self,
        reference: &ObjectRef,
        raw_bytes: &[u8],
        policy: FormatPolicy,
    ) -> Result<File, EntityError> {
        let decoders = [
            self.decoder(),
            wrong_kind(directory::SCHEMA),
            wrong_kind(DATA_V1.schema),
        ];
        decode_entity(reference, raw_bytes, &decoders, policy)
    }

    pub fn inline(self, bytes: &[u8]) -> Result<File, ObjectError> {
        if bytes.len() > self.inline_limit() {
            return Err(ObjectError::MalformedEncoding {
                detail: match self {
                    Self::V1 => "inline file exceeds 4096 bytes",
                    Self::Inline1KiB => "inline file exceeds 1024 bytes",
                    Self::Inline16KiB => "inline file exceeds 16384 bytes",
                },
            });
        }
        Ok(File {
            schema: self,
            byte_len: bytes.len() as u64,
            contents: Contents::Inline(Zeroizing::new(bytes.to_vec())),
        })
    }

    pub fn multipart(self, parts: Vec<FilePart>) -> Result<File, ObjectError> {
        check_part_count(parts.len() as u64)?;
        let mut byte_len = 0_u64;
        let mut seen = BTreeMap::new();
        for part in &parts {
            check_data_length(part.length)?;
            byte_len = byte_len
                .checked_add(part.length)
                .ok_or(ObjectError::MalformedEncoding {
                    detail: "file part lengths overflow u64",
                })?;
            if let Some(previous) = seen.insert(part.child.cid(), part)
                && previous != part
            {
                return Err(ObjectError::MalformedEncoding {
                    detail: "file parts with the same CID disagree on length, tag or key",
                });
            }
        }
        self.check_parts_length(byte_len)?;
        Ok(File {
            schema: self,
            byte_len,
            contents: Contents::Parts(parts),
        })
    }

    fn check_parts_length(self, length: u64) -> Result<(), ObjectError> {
        if length <= self.inline_limit() as u64 || length > MAX_FILE_BYTES {
            return Err(ObjectError::MalformedEncoding {
                detail: match self {
                    Self::V1 => "file with parts must exceed 4096 bytes and fit in 256 MiB",
                    _ => "file with parts must exceed its inline limit and fit in 256 MiB",
                },
            });
        }
        Ok(())
    }
}

impl File {
    /// Verify a v1 file and all its required links without reading data
    /// objects. Reject a known directory or data leaf in place of a file.
    pub fn decode(
        reference: &ObjectRef,
        raw_bytes: &[u8],
        policy: FormatPolicy,
    ) -> Result<Self, EntityError> {
        FileSchema::V1.decode(reference, raw_bytes, policy)
    }

    /// Store zero through [`MAX_INLINE_BYTES`] bytes in the v1 file itself.
    pub fn inline(bytes: &[u8]) -> Result<Self, ObjectError> {
        FileSchema::V1.inline(bytes)
    }

    /// Keep caller-selected v1 part boundaries. Repetitions count toward
    /// both limits and must agree on the length, reference tag and key.
    pub fn from_parts(parts: Vec<FilePart>) -> Result<Self, ObjectError> {
        FileSchema::V1.multipart(parts)
    }

    /// Total decoded byte length, including every occurrence of a part.
    #[must_use]
    pub fn byte_len(&self) -> u64 {
        self.byte_len
    }

    /// `Some(&[])` for an empty file; `None` only for a file with parts.
    #[must_use]
    pub fn inline_bytes(&self) -> Option<&[u8]> {
        match &self.contents {
            Contents::Inline(bytes) => Some(bytes),
            Contents::Parts(_) => None,
        }
    }

    /// In file order, including repeats. Empty for inline files.
    #[must_use]
    pub fn parts(&self) -> &[FilePart] {
        match &self.contents {
            Contents::Inline(_) => &[],
            Contents::Parts(parts) => parts,
        }
    }
}

impl fmt::Debug for File {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("File")
            .field("byte_len", &self.byte_len)
            .field("part_count", &self.parts().len())
            .finish_non_exhaustive()
    }
}

impl RequiredRefs for File {
    fn required_refs(&self) -> impl Iterator<Item = &ObjectRef> {
        self.parts().iter().map(|part| &part.child)
    }
}

impl EncodeEntity for File {
    fn schema(&self) -> Schema<'_> {
        self.schema.decoder().schema
    }

    fn encode_fields(&self, out: &mut Vec<u8>) -> Result<(), ObjectError> {
        encode_uvarint(self.byte_len, out);
        match &self.contents {
            Contents::Inline(bytes) => {
                out.push(INLINE);
                out.extend_from_slice(bytes);
            }
            Contents::Parts(parts) => {
                out.push(PARTS);
                encode_uvarint(parts.len() as u64, out);
                for part in parts {
                    encode_uvarint(part.length, out);
                    encode_object_ref_into(&part.child, out);
                }
            }
        }
        Ok(())
    }
}

fn decode_file_fields(schema: FileSchema, fields: &[u8]) -> Result<(File, &[u8]), ObjectError> {
    let (length, rest) = decode_uvarint(fields)?;
    let (&form, rest) = rest.split_first().ok_or(ObjectError::MalformedEncoding {
        detail: "missing file representation",
    })?;
    match form {
        INLINE => Ok((schema.inline(exact_content(length, rest)?)?, &[])),
        PARTS => {
            schema.check_parts_length(length)?;
            let (count, mut rest) = decode_uvarint(rest)?;
            check_part_count(count)?;
            if count > (rest.len() / MIN_PART_BYTES) as u64 {
                return Err(ObjectError::MalformedEncoding {
                    detail: "truncated file part list",
                });
            }
            let mut parts = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let (part_length, after_length) = decode_uvarint(rest)?;
                check_data_length(part_length)?;
                let (child, tail) = decode_object_ref_prefix(after_length)?;
                parts.push(FilePart {
                    length: part_length,
                    child,
                });
                rest = tail;
            }
            let file = schema.multipart(parts)?;
            if file.byte_len != length {
                return Err(ObjectError::MalformedEncoding {
                    detail: "sum of part lengths does not match file length",
                });
            }
            Ok((file, rest))
        }
        _ => Err(ObjectError::MalformedEncoding {
            detail: "unknown file representation",
        }),
    }
}

fn check_part_count(count: u64) -> Result<(), ObjectError> {
    if !(1..=MAX_FILE_PARTS as u64).contains(&count) {
        return Err(ObjectError::MalformedEncoding {
            detail: "file must contain 1 to 256 parts",
        });
    }
    Ok(())
}

/// A nonempty, bounded byte string with no children.
#[derive(Clone, PartialEq, Eq)]
pub struct Data(Zeroizing<Vec<u8>>);

impl Data {
    /// Copy one whole part, rejecting empty or oversized content.
    pub fn new(bytes: &[u8]) -> Result<Self, ObjectError> {
        check_data_length(bytes.len() as u64)?;
        Ok(Self(Zeroizing::new(bytes.to_vec())))
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for Data {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Data")
            .field("byte_len", &self.0.len())
            .finish_non_exhaustive()
    }
}

impl RequiredRefs for Data {
    fn required_refs(&self) -> impl Iterator<Item = &ObjectRef> {
        std::iter::empty()
    }
}

impl EncodeEntity for Data {
    fn schema(&self) -> Schema<'_> {
        DATA_V1.schema
    }

    fn encode_fields(&self, out: &mut Vec<u8>) -> Result<(), ObjectError> {
        encode_uvarint(self.0.len() as u64, out);
        out.extend_from_slice(&self.0);
        Ok(())
    }
}

fn decode_data_fields(fields: &[u8]) -> Result<(Data, &[u8]), ObjectError> {
    let (length, rest) = decode_uvarint(fields)?;
    Ok((Data::new(exact_content(length, rest)?)?, &[]))
}

fn check_data_length(length: u64) -> Result<(), ObjectError> {
    if !(1..=MAX_DATA_BYTES as u64).contains(&length) {
        return Err(ObjectError::MalformedEncoding {
            detail: "data or file part length must be 1 byte to 1 MiB",
        });
    }
    Ok(())
}

fn exact_content(length: u64, bytes: &[u8]) -> Result<&[u8], ObjectError> {
    if length != bytes.len() as u64 {
        return Err(ObjectError::MalformedEncoding {
            detail: "content length does not match remaining bytes",
        });
    }
    Ok(bytes)
}
