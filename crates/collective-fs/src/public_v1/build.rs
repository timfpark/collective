//! In-memory import and bottom-up packing. No unchecked scan of an OS
//! directory, draft object or previous cut is an input to this writer.

use std::collections::{BTreeMap, btree_map::Entry};

use collective_object::{Cid, ObjectRef};

use super::file::FileBuilder;
use super::{
    DIRECTORY_ENTRIES, DIRECTORY_HEIGHT, DIRECTORY_NAMES, DIRECTORY_WIDTH, DirectoryEntry, Entity,
    EntryKind, Error, FILE_BYTES, LEAF_ENTRIES, Span, add, malformed, path_components,
};
use crate::draft::directory::validate_entries;
pub use crate::draft::snapshot::SnapshotLimits;

/// A nonempty relative path. Name an empty directory explicitly. Buffer
/// boundaries have no effect on the resulting file.
#[derive(Clone, Copy)]
pub enum Input<'a> {
    Directory {
        path: &'a str,
    },
    File {
        path: &'a str,
        buffers: &'a [&'a [u8]],
    },
}

/// A clean import contains every reachable object. An edit contains
/// the new file and repacked directories, referring into the old tree.
#[derive(PartialEq, Eq)]
pub struct Batch {
    pub root: Cid,
    pub(super) objects: BTreeMap<Cid, Vec<u8>>,
    order: Vec<Cid>,
}

impl Batch {
    /// Distinct objects in construction order, children before parents.
    /// An edit can also refer to objects retained from the original tree.
    pub fn objects(&self) -> impl ExactSizeIterator<Item = (&Cid, &[u8])> {
        self.order
            .iter()
            .map(|cid| (cid, self.objects[cid].as_slice()))
    }
}

/// Count implicit directories and repeated content before deduplication.
/// A failed import never hands out a partial batch.
pub fn build_snapshot(entries: &[Input<'_>], mut limits: SnapshotLimits) -> Result<Batch, Error> {
    let mut tree = Node::default();
    for &entry in entries {
        let path = match entry {
            Input::Directory { path } => path,
            Input::File { path, buffers } => {
                let mut size = 0;
                for bytes in buffers {
                    size = FILE_BYTES.check(add(size, bytes.len() as u64)?)?;
                }
                limits.max_content_bytes = limits
                    .max_content_bytes
                    .checked_sub(size)
                    .ok_or(Error::ResourceLimit)?;
                path
            }
        };
        let mut node = &mut tree;
        for name in path_components(path)? {
            if matches!(node.explicit, Some(Input::File { .. })) {
                return Err(malformed("file used as parent"));
            }
            let count = node.children.len() as u64;
            node = match node.children.entry(name) {
                Entry::Occupied(child) => child.into_mut(),
                Entry::Vacant(child) => {
                    DIRECTORY_NAMES.check(count + 1)?;
                    limits.max_entries = limits
                        .max_entries
                        .checked_sub(1)
                        .ok_or(Error::ResourceLimit)?;
                    child.insert(Node::default())
                }
            };
        }
        if node.explicit.is_some()
            || (!node.children.is_empty() && matches!(entry, Input::File { .. }))
        {
            return Err(malformed("conflicting import paths"));
        }
        node.explicit = Some(entry);
    }
    let mut writer = Writer::default();
    let root = writer.import(tree)?;
    Ok(writer.finish(root))
}

#[derive(Default)]
struct Node<'a> {
    explicit: Option<Input<'a>>,
    children: BTreeMap<&'a str, Node<'a>>,
}

#[derive(Default)]
pub(super) struct Writer {
    objects: BTreeMap<Cid, Vec<u8>>,
    order: Vec<Cid>,
}

impl Writer {
    pub(super) fn store(&mut self, value: &Entity) -> Result<Cid, Error> {
        let (cid, bytes) = value.encode()?.into_parts();
        if let Entry::Vacant(slot) = self.objects.entry(cid.clone()) {
            self.order.push(cid.clone());
            slot.insert(bytes);
        }
        Ok(cid)
    }

    pub(super) fn finish(self, root: Cid) -> Batch {
        Batch {
            root,
            objects: self.objects,
            order: self.order,
        }
    }

    fn import(&mut self, node: Node<'_>) -> Result<Cid, Error> {
        let mut entries = Vec::with_capacity(node.children.len());
        for (name, child) in node.children {
            let (kind, cid) = match child.explicit {
                Some(Input::File { buffers, .. }) => (EntryKind::File, self.file(buffers)?),
                _ => (EntryKind::Directory, self.import(child)?),
            };
            entries.push(DirectoryEntry {
                name: name.to_owned(),
                kind,
                child: ObjectRef::public(cid),
            });
        }
        self.directory(entries)
    }

    pub(super) fn file(&mut self, buffers: &[&[u8]]) -> Result<Cid, Error> {
        let mut file = FileBuilder::new(self);
        for bytes in buffers {
            file.push(bytes)?;
        }
        file.finish()
    }

    pub(super) fn directory(
        &mut self,
        entries: impl IntoIterator<Item = DirectoryEntry, IntoIter: ExactSizeIterator>,
    ) -> Result<Cid, Error> {
        let entries = entries.into_iter();
        DIRECTORY_NAMES.check(entries.len() as u64)?;
        let mut entries: Vec<_> = entries.collect();
        entries.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        if entries.len() as u64 <= DIRECTORY_ENTRIES.max {
            return self.store(&Entity::Directory(entries));
        }
        // Case variants and contradictory references may be many pages apart.
        validate_entries(&entries)?;
        let mut level = Vec::new();
        let mut entries = entries.into_iter();
        while entries.len() != 0 {
            let leaf: Vec<_> = entries.by_ref().take(LEAF_ENTRIES.max as usize).collect();
            level.push(Span {
                names: leaf.len() as u64,
                first: leaf[0].name.clone(),
                last: leaf.last().expect("nonempty leaf").name.clone(),
                child: ObjectRef::public(self.store(&Entity::Leaf(leaf))?),
            });
        }
        let mut height = 0;
        while level.len() > 1 {
            height = DIRECTORY_HEIGHT.check(height + 1)?;
            let mut pages = level.into_iter();
            level = Vec::new();
            while pages.len() != 0 {
                let spans: Vec<_> = pages.by_ref().take(DIRECTORY_WIDTH.max as usize).collect();
                level.push(Span {
                    names: spans.iter().try_fold(0, |sum, s| add(sum, s.names))?,
                    first: spans[0].first.clone(),
                    last: spans.last().expect("nonempty index").last.clone(),
                    child: ObjectRef::public(
                        self.store(&Entity::DirectoryIndex { height, spans })?,
                    ),
                });
            }
        }
        Ok(level.pop().expect("paged directory").child.into_cid())
    }
}
