//! Deterministic public snapshots for in-memory use only (ADR 0018).
//! Construction does no file or network I/O and never publishes objects.

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};
use std::fmt;

use collective_object::{
    Cid, CompressionCodec, EncodedObject, FormatPolicy, ObjectError, ObjectRef, WriteEncryption,
};

use super::directory::{
    Directory, DirectoryEntry, EntryKind, MAX_ENTRIES, TOO_MANY_ENTRIES, validate_name,
};
use super::file::{Data, File, FilePart, MAX_DATA_BYTES, MAX_FILE_BYTES, MAX_INLINE_BYTES};
use super::{EncodeEntity, encode_entity, require_draft};

pub const MAX_PATH_BYTES: usize = 4_096;
pub const MAX_PATH_COMPONENTS: usize = 64;

const PATH_CONFLICT: ObjectError = ObjectError::MalformedEncoding {
    detail: "duplicate snapshot path or file/directory conflict",
};
const ENTRY_LIMIT: ObjectError = ObjectError::MalformedEncoding {
    detail: "snapshot exceeds entry budget",
};
const CONTENT_LIMIT: ObjectError = ObjectError::MalformedEncoding {
    detail: "snapshot exceeds content byte budget",
};

/// One nonempty relative path. Parents are implicit; a directory can also
/// be named explicitly once, including when it has no children.
#[derive(Clone, Copy)]
pub enum SnapshotEntry<'a> {
    Directory { path: &'a str },
    File { path: &'a str, bytes: &'a [u8] },
}

/// Caller-selected input budgets, independent of the draft format limits.
/// Neither limit affects the bytes of an accepted snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotLimits {
    /// Count every file and directory, including implicit parents but not the root.
    pub max_entries: usize,
    /// Sum file lengths before deduplication, excluding object framing.
    pub max_content_bytes: u64,
}

/// A complete public directory tree and its exact stored objects.
#[derive(Clone, PartialEq, Eq)]
pub struct Snapshot {
    root: ObjectRef,
    objects: Vec<EncodedObject>,
}

impl Snapshot {
    #[must_use]
    pub fn root(&self) -> &ObjectRef {
        &self.root
    }

    /// One object per CID, children before parents, ending with the root.
    #[must_use]
    pub fn objects(&self) -> &[EncodedObject] {
        &self.objects
    }

    /// Hand the batch to a publisher without copying the stored bytes.
    #[must_use]
    pub fn into_parts(self) -> (ObjectRef, Vec<EncodedObject>) {
        (self.root, self.objects)
    }
}

impl fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Snapshot")
            .field("root", &self.root)
            .field("object_count", &self.objects.len())
            .finish_non_exhaustive()
    }
}

/// Build a plaintext, uncompressed draft without exposing a partial result.
/// Empty input produces an empty root directory. Split paths only on `/`,
/// counting separators toward [`MAX_PATH_BYTES`]. Validate each of at most
/// [`MAX_PATH_COMPONENTS`] components with [`validate_name`]; never normalize.
///
/// Inline files through [`MAX_INLINE_BYTES`]. Split larger files from offset
/// zero into [`MAX_DATA_BYTES`]-byte parts, with a possibly shorter last part.
/// This is a writer choice, not a requirement on other draft files.
///
/// Reject duplicate paths, case collisions, files used as directories, and
/// input or format limit violations. Requires [`FormatPolicy::AllowDraft`].
pub fn build_snapshot(
    entries: &[SnapshotEntry<'_>],
    limits: SnapshotLimits,
    policy: FormatPolicy,
) -> Result<Snapshot, ObjectError> {
    require_draft(policy)?;
    let mut tree = Node::default();
    let mut entries_left = limits.max_entries;
    let mut bytes_left = limits.max_content_bytes;
    for &entry in entries {
        let path = match entry {
            SnapshotEntry::Directory { path } => path,
            SnapshotEntry::File { path, bytes } => {
                let length = bytes.len() as u64;
                if length > MAX_FILE_BYTES {
                    return Err(ObjectError::MalformedEncoding {
                        detail: "snapshot file exceeds 256 MiB",
                    });
                }
                bytes_left = bytes_left.checked_sub(length).ok_or(CONTENT_LIMIT)?;
                path
            }
        };
        tree.insert(path, entry, &mut entries_left)?;
    }

    let mut writer = Writer {
        policy,
        seen: BTreeSet::new(),
        objects: Vec::new(),
    };
    let root = writer.directory(tree)?;
    Ok(Snapshot {
        root,
        objects: writer.objects,
    })
}

#[derive(Default)]
struct Node<'a> {
    // None distinguishes an inferred parent from a directory named twice.
    explicit: Option<SnapshotEntry<'a>>,
    children: BTreeMap<&'a str, Node<'a>>,
}

impl<'a> Node<'a> {
    fn insert(
        &mut self,
        path: &'a str,
        entry: SnapshotEntry<'a>,
        entries_left: &mut usize,
    ) -> Result<(), ObjectError> {
        if path.len() > MAX_PATH_BYTES {
            return Err(ObjectError::MalformedEncoding {
                detail: "snapshot path exceeds 4096 bytes",
            });
        }
        let mut node = self;
        for (depth, name) in path.split('/').enumerate() {
            if depth >= MAX_PATH_COMPONENTS {
                return Err(ObjectError::MalformedEncoding {
                    detail: "snapshot path exceeds 64 components",
                });
            }
            validate_name(name)?;
            if matches!(node.explicit, Some(SnapshotEntry::File { .. })) {
                return Err(PATH_CONFLICT);
            }
            let full = node.children.len() == MAX_ENTRIES;
            node = match node.children.entry(name) {
                Entry::Occupied(child) => child.into_mut(),
                Entry::Vacant(_) if full => return Err(TOO_MANY_ENTRIES),
                Entry::Vacant(child) => {
                    *entries_left = entries_left.checked_sub(1).ok_or(ENTRY_LIMIT)?;
                    child.insert(Node::default())
                }
            };
        }
        if node.explicit.is_some()
            || (!node.children.is_empty() && matches!(entry, SnapshotEntry::File { .. }))
        {
            return Err(PATH_CONFLICT);
        }
        node.explicit = Some(entry);
        Ok(())
    }
}

struct Writer {
    policy: FormatPolicy,
    seen: BTreeSet<Cid>,
    objects: Vec<EncodedObject>,
}

impl Writer {
    fn directory(&mut self, node: Node<'_>) -> Result<ObjectRef, ObjectError> {
        let mut entries = Vec::with_capacity(node.children.len());
        for (name, child) in node.children {
            let (kind, child) = match child.explicit {
                Some(SnapshotEntry::File { bytes, .. }) => (EntryKind::File, self.file(bytes)?),
                _ => (EntryKind::Directory, self.directory(child)?),
            };
            entries.push(DirectoryEntry {
                name: name.to_owned(),
                kind,
                child,
            });
        }
        self.store(&Directory::new(entries)?)
    }

    fn file(&mut self, bytes: &[u8]) -> Result<ObjectRef, ObjectError> {
        if bytes.len() <= MAX_INLINE_BYTES {
            return self.store(&File::inline(bytes)?);
        }
        let chunks = bytes.chunks(MAX_DATA_BYTES);
        let mut parts = Vec::with_capacity(chunks.len());
        for chunk in chunks {
            parts.push(FilePart {
                length: chunk.len() as u64,
                child: self.store(&Data::new(chunk)?)?,
            });
        }
        self.store(&File::from_parts(parts)?)
    }

    fn store(&mut self, entity: &impl EncodeEntity) -> Result<ObjectRef, ObjectError> {
        let object = encode_entity(
            entity,
            CompressionCodec::NONE,
            WriteEncryption::None,
            self.policy,
        )?;
        let reference = object.public_ref();
        if self.seen.insert(object.cid().clone()) {
            self.objects.push(object);
        }
        Ok(reference)
    }
}
