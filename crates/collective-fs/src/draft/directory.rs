//! A single bounded `draft-directory-v0` object (ADR 0018). Listing and
//! looking up a name never open a child or interpret an operating system path.

use std::collections::{BTreeMap, BTreeSet};

use collective_object::{
    FormatPolicy, MIN_CID_WIRE_LEN, ObjectError, ObjectRef, decode_object_ref_prefix,
    decode_uvarint, encode_object_ref_into, encode_uvarint,
};

use super::file::{DATA_V1, FILE_V1};
use super::{Decoder, EncodeEntity, FS_NAMESPACE_UUID, decode_entity, wrong_kind};
use crate::{EntityError, RequiredRefs, Schema};

pub const SCHEMA: Schema<'static> = Schema {
    namespace_uuid: FS_NAMESPACE_UUID,
    entity_type: "directory",
    schema_version: 1,
};
/// Field decoder for a verified v1 directory, like `FILE_V1` and `DATA_V1`.
/// The caller must also check the schema, trailing bytes and required links.
pub const DIRECTORY_V1: Decoder<Directory> = Decoder {
    schema: SCHEMA,
    decode_fields,
};
pub const MAX_ENTRIES: usize = 256;
pub const MAX_NAME_BYTES: usize = 255;

const FILE: u8 = 0x00;
const DIRECTORY: u8 = 0x01;
// Length, one name byte, kind, reference tag and the shortest framed CID.
const MIN_ENTRY_BYTES: usize = 4 + MIN_CID_WIRE_LEN;
pub(super) const TOO_MANY_ENTRIES: ObjectError = ObjectError::MalformedEncoding {
    detail: "directory exceeds 256 entries",
};
const INVALID_NAME_LENGTH: ObjectError = ObjectError::MalformedEncoding {
    detail: "directory name must be 1 to 255 bytes",
};

/// Require 1 to 255 ASCII letters, digits, dots, underscores or hyphens.
/// Reject trailing dots and device names (ignoring case and extensions).
/// Never rewrite a stored or requested component.
pub fn validate_name(name: &str) -> Result<(), ObjectError> {
    if !(1..=MAX_NAME_BYTES).contains(&name.len()) {
        return Err(INVALID_NAME_LENGTH);
    }
    if name.ends_with('.')
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(ObjectError::MalformedEncoding {
            detail: "invalid directory name character or trailing dot",
        });
    }

    let stem = name.split_once('.').map_or(name, |(stem, _)| stem);
    let numbered_device = matches!(stem.as_bytes(), [prefix @ .., b'0'..=b'9']
        if prefix.eq_ignore_ascii_case(b"com") || prefix.eq_ignore_ascii_case(b"lpt"));
    if numbered_device
        || ["con", "prn", "aux", "nul"]
            .iter()
            .any(|device| stem.eq_ignore_ascii_case(device))
    {
        return Err(ObjectError::MalformedEncoding {
            detail: "reserved device name in directory",
        });
    }
    Ok(())
}

/// The parent's declaration. Check it against the child's own schema on open.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryKind {
    File,
    Directory,
}

/// One name and a required reference. [`Directory::new`] validates these
/// together so distinct entries can share a child but cannot contradict it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectoryEntry {
    pub name: String,
    pub kind: EntryKind,
    pub child: ObjectRef,
}

/// An immutable, validated list in unsigned name-byte order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Directory {
    entries: Vec<DirectoryEntry>,
}

impl Directory {
    /// Build a directory for [`super::encode_entity`] from any enumeration
    /// order. Count names, not distinct children. Never discard duplicates.
    pub fn new(mut entries: Vec<DirectoryEntry>) -> Result<Self, ObjectError> {
        if entries.len() > MAX_ENTRIES {
            return Err(TOO_MANY_ENTRIES);
        }
        validate_entries(&entries)?;
        entries.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        Ok(Self { entries })
    }

    /// Verify one stored directory, including all entries and visible links,
    /// before exposing any names. Unknown schemas are not empty directories.
    pub fn decode(
        reference: &ObjectRef,
        raw_bytes: &[u8],
        policy: FormatPolicy,
    ) -> Result<Self, EntityError> {
        let decoders = [
            DIRECTORY_V1,
            wrong_kind(FILE_V1.schema),
            wrong_kind(DATA_V1.schema),
        ];
        decode_entity(reference, raw_bytes, &decoders, policy)
    }

    /// List names and declared kinds in canonical order. Child capabilities
    /// stay in the application, not in host requests.
    #[must_use]
    pub fn entries(&self) -> &[DirectoryEntry] {
        &self.entries
    }

    pub(super) fn into_entries(self) -> Vec<DirectoryEntry> {
        self.entries
    }

    /// Match one name exactly. Only `Ok(None)` establishes absence; an
    /// invalid component is an error, not a miss or a path to traverse.
    pub fn lookup(&self, name: &str) -> Result<Option<&DirectoryEntry>, ObjectError> {
        validate_name(name)?;
        Ok(self
            .entries
            .binary_search_by(|entry| entry.name.as_str().cmp(name))
            .ok()
            .map(|index| &self.entries[index]))
    }
}

pub(super) fn check_collision(names: &mut BTreeSet<String>, name: &str) -> Result<(), ObjectError> {
    // Case variants need not be adjacent in byte order.
    if !names.insert(name.to_ascii_lowercase()) {
        return Err(ObjectError::MalformedEncoding {
            detail: "duplicate or case-colliding directory names",
        });
    }
    Ok(())
}

pub(super) fn validate_entries(entries: &[DirectoryEntry]) -> Result<(), ObjectError> {
    let mut names = BTreeSet::new();
    let mut children = BTreeMap::new();
    for entry in entries {
        validate_name(&entry.name)?;
        check_collision(&mut names, &entry.name)?;
        let child = (entry.kind, &entry.child);
        if let Some(previous) = children.insert(entry.child.cid(), child)
            && previous != child
        {
            return Err(ObjectError::MalformedEncoding {
                detail: "entries for one CID disagree on kind, tag or key",
            });
        }
    }
    Ok(())
}

impl RequiredRefs for Directory {
    fn required_refs(&self) -> impl Iterator<Item = &ObjectRef> {
        self.entries.iter().map(|entry| &entry.child)
    }
}

impl EncodeEntity for Directory {
    fn schema(&self) -> Schema<'_> {
        SCHEMA
    }

    fn encode_fields(&self, out: &mut Vec<u8>) -> Result<(), ObjectError> {
        encode_uvarint(self.entries.len() as u64, out);
        for entry in &self.entries {
            encode_name(&entry.name, out);
            out.push(match entry.kind {
                EntryKind::File => FILE,
                EntryKind::Directory => DIRECTORY,
            });
            encode_object_ref_into(&entry.child, out);
        }
        Ok(())
    }
}

pub(super) fn encode_name(name: &str, out: &mut Vec<u8>) {
    encode_uvarint(name.len() as u64, out);
    out.extend_from_slice(name.as_bytes());
}

pub(super) fn decode_name(bytes: &[u8]) -> Result<(&str, &[u8]), ObjectError> {
    let (len, tail) = decode_uvarint(bytes)?;
    if !(1..=MAX_NAME_BYTES as u64).contains(&len) {
        return Err(INVALID_NAME_LENGTH);
    }
    let (name, tail) =
        tail.split_at_checked(len as usize)
            .ok_or(ObjectError::MalformedEncoding {
                detail: "truncated directory name",
            })?;
    let name = str::from_utf8(name).map_err(|_| ObjectError::MalformedEncoding {
        detail: "directory name is not UTF-8",
    })?;
    Ok((name, tail))
}

pub(super) fn decode_fields(bytes: &[u8]) -> Result<(Directory, &[u8]), ObjectError> {
    let (count, rest) = decode_uvarint(bytes)?;
    if count > MAX_ENTRIES as u64 {
        return Err(TOO_MANY_ENTRIES);
    }
    decode_entries(count as usize, rest)
}

pub(super) fn decode_entries(
    count: usize,
    mut rest: &[u8],
) -> Result<(Directory, &[u8]), ObjectError> {
    if count > rest.len() / MIN_ENTRY_BYTES {
        return Err(ObjectError::MalformedEncoding {
            detail: "truncated directory entries",
        });
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let (name, tail) = decode_name(rest)?;
        let (kind, tail) = match tail {
            [FILE, tail @ ..] => (EntryKind::File, tail),
            [DIRECTORY, tail @ ..] => (EntryKind::Directory, tail),
            _ => {
                return Err(ObjectError::MalformedEncoding {
                    detail: "missing or unknown directory entry kind",
                });
            }
        };
        let (child, tail) = decode_object_ref_prefix(tail)?;
        entries.push(DirectoryEntry {
            name: name.to_owned(),
            kind,
            child,
        });
        rest = tail;
    }
    if !entries.is_sorted_by(|a, b| a.name < b.name) {
        return Err(ObjectError::MalformedEncoding {
            detail: "directory names are not strictly increasing",
        });
    }
    validate_entries(&entries)?;
    Ok((Directory { entries }, rest))
}
