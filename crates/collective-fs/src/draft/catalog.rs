//! Opt-in public directory comparison, not a decoder used by the preview.
//! Both layouts operate on the same entries and never open a named file.
//! A point proof checks just the selected ranges; only traversal to the end
//! verifies all ranges and rules out collisions across the entire directory.

mod page;

use std::collections::{BTreeMap, BTreeSet};

use collective_object::{
    Cid, CompressionCodec, EncodedObject, FormatPolicy, ObjectError, ObjectRef, WriteEncryption,
};

use super::directory::{Directory, DirectoryEntry, EntryKind, check_collision, validate_name};
use super::reader::ReadError;
use super::{encode_entity, path_components, require_draft};
use page::{Page, Span};

/// Logical listing window for both layouts, also the ordered leaf capacity.
pub const PAGE_SIZE: usize = 32;
pub const FANOUT: usize = 8;
pub const MAX_HEIGHT: usize = 5;
pub const MAX_NAMES: usize = PAGE_SIZE * FANOUT.pow(MAX_HEIGHT as u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layout {
    Flat,
    Ordered,
}

impl Layout {
    /// Encode one directory, children before parents, root last. Empty input
    /// produces one object. No old page boundaries affect the result.
    pub fn encode(
        self,
        entries: Vec<DirectoryEntry>,
        policy: FormatPolicy,
    ) -> Result<Vec<EncodedObject>, ObjectError> {
        require_draft(policy)?;
        match self {
            Self::Flat => Ok(vec![encode_entity(
                &Directory::new(entries)?,
                CompressionCodec::NONE,
                WriteEncryption::None,
                policy,
            )?]),
            Self::Ordered if entries.len() > MAX_NAMES => Err(ObjectError::MalformedEncoding {
                detail: "ordered directory exceeds maximum height",
            }),
            Self::Ordered => page::pack(entries, policy),
        }
    }
}

/// Reader high-water counts, not allocator or process memory measurements.
/// The collision tables span leaves, not directories. An edit also buffers
/// the entries of the directories on its path, excluding unrelated subtrees.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Work {
    pub pages_read: usize,
    pub metadata_bytes: usize,
    pub peak_page_bytes: usize,
    pub peak_leaf_entries: usize,
    pub peak_pending_pages: usize,
    pub peak_collision_names: usize,
    pub peak_child_cids: usize,
    pub peak_edit_entries: usize,
}

pub struct Reader<F> {
    layout: Layout,
    root: ObjectRef,
    policy: FormatPolicy,
    fetch: F,
    work: Work,
}

/// One operation in one directory. Inserting an entry does not write its
/// child. Renaming never changes the child's identity or overwrites a name.
#[derive(Clone)]
pub enum Edit {
    Insert(DirectoryEntry),
    Remove(String),
    Rename { from: String, to: String },
}

impl<F, B, E> Reader<F>
where
    F: AsyncFnMut(&Cid) -> Result<B, E>,
    B: AsRef<[u8]>,
{
    pub fn new(
        layout: Layout,
        root: ObjectRef,
        policy: FormatPolicy,
        fetch: F,
    ) -> Result<Self, ObjectError> {
        require_draft(policy)?;
        if !root.is_public() {
            return Err(ObjectError::MalformedEncoding {
                detail: "catalog trials require a public root",
            });
        }
        Ok(Self {
            layout,
            root,
            policy,
            fetch,
            work: Work::default(),
        })
    }

    /// Cumulative for this reader, including intermediate path lookups.
    pub fn work(&self) -> Work {
        self.work
    }

    /// Look up a nonempty relative path. Only a checked final-component
    /// miss returns `None`; an absent ancestor is a `NameAbsent` error.
    pub async fn lookup(&mut self, path: &str) -> Result<Option<DirectoryEntry>, ReadError<E>> {
        let mut names = path_components(path)
            .map_err(ReadError::InvalidPath)?
            .peekable();
        let mut directory = self.root.clone();
        while let Some(name) = names.next() {
            let found = self.find(&directory, name).await?;
            if names.peek().is_none() {
                return Ok(found);
            }
            directory = subdirectory(&directory, name, found.as_ref())?;
        }
        unreachable!("validated paths have at least one component")
    }

    async fn find(
        &mut self,
        directory: &ObjectRef,
        name: &str,
    ) -> Result<Option<DirectoryEntry>, ReadError<E>> {
        let mut cursor = Cursor::new(self, directory.clone());
        while let Some(leaf) = cursor.leaf(Some(name)).await? {
            if let Some(entry) = leaf.lookup(name).map_err(ReadError::InvalidPath)? {
                return Ok(Some(entry.clone()));
            }
        }
        Ok(None)
    }

    /// Start a forward-only traversal of the directory at `path` ("" for
    /// root). The first call to `next` checks even an empty directory.
    pub async fn list(&mut self, path: &str) -> Result<Cursor<'_, F>, ReadError<E>> {
        let mut directory = self.root.clone();
        if !path.is_empty() {
            for name in path_components(path).map_err(ReadError::InvalidPath)? {
                let entry = self.find(&directory, name).await?;
                directory = subdirectory(&directory, name, entry.as_ref())?;
            }
        }
        Ok(Cursor::new(self, directory))
    }

    async fn entries(
        &mut self,
        directory: &ObjectRef,
    ) -> Result<Vec<DirectoryEntry>, ReadError<E>> {
        let mut entries = Vec::new();
        let mut cursor = Cursor::new(self, directory.clone());
        while let Some(window) = cursor.next().await? {
            entries.extend_from_slice(window);
        }
        Ok(entries)
    }

    /// Read the previous edition, repack the changed directory and replace
    /// its reference in each ancestor. Returns every encode, including pages
    /// with reusable CIDs. A caller can deduplicate against the prior edition.
    pub async fn edit(
        &mut self,
        directory: &str,
        edit: Edit,
    ) -> Result<Vec<EncodedObject>, ReadError<E>> {
        let parents = if directory.is_empty() {
            Vec::new()
        } else {
            path_components(directory)
                .map_err(ReadError::InvalidPath)?
                .collect()
        };
        let check = |name: &str| {
            validate_name(name)?;
            if !directory.is_empty() {
                let _ = path_components(&format!("{directory}/{name}"))?;
            }
            Ok(())
        };
        match &edit {
            Edit::Insert(entry) => check(&entry.name),
            Edit::Remove(name) => check(name),
            Edit::Rename { from, to } => check(from).and_then(|()| check(to)),
        }
        .map_err(ReadError::InvalidPath)?;

        let mut ancestors = Vec::new();
        let mut current = self.root.clone();
        let mut buffered = 0;
        for name in parents {
            let entries = self.entries(&current).await?;
            let i = position(&current, &entries, name)?;
            current = subdirectory(&current, name, Some(&entries[i]))?;
            buffered += entries.len();
            ancestors.push((entries, i));
        }
        let mut entries = self.entries(&current).await?;
        self.work.peak_edit_entries = self.work.peak_edit_entries.max(buffered + entries.len());
        match edit {
            Edit::Insert(entry) => entries.push(entry),
            Edit::Remove(name) => {
                entries.remove(position(&current, &entries, &name)?);
            }
            Edit::Rename { from, to } => {
                let i = position(&current, &entries, &from)?;
                entries[i].name = to;
            }
        }
        self.work.peak_edit_entries = self.work.peak_edit_entries.max(buffered + entries.len());
        let mut batch = self
            .layout
            .encode(entries, self.policy)
            .map_err(ReadError::InvalidPath)?;
        while let Some((mut parent, i)) = ancestors.pop() {
            parent[i].child = batch.last().expect("directory root").public_ref();
            batch.extend(
                self.layout
                    .encode(parent, self.policy)
                    .map_err(ReadError::InvalidPath)?,
            );
        }
        Ok(batch)
    }
}

fn position<E>(
    dir: &ObjectRef,
    entries: &[DirectoryEntry],
    name: &str,
) -> Result<usize, ReadError<E>> {
    entries
        .binary_search_by(|e| e.name.as_str().cmp(name))
        .map_err(|_| ReadError::NameAbsent {
            directory: dir.cid().clone(),
            name: name.into(),
        })
}

fn subdirectory<E>(
    dir: &ObjectRef,
    name: &str,
    entry: Option<&DirectoryEntry>,
) -> Result<ObjectRef, ReadError<E>> {
    let entry = entry.ok_or_else(|| ReadError::NameAbsent {
        directory: dir.cid().clone(),
        name: name.into(),
    })?;
    if entry.kind != EntryKind::Directory {
        return Err(ReadError::WrongKind {
            cid: entry.child.cid().clone(),
            expected: EntryKind::Directory,
            declared: entry.kind,
        });
    }
    Ok(entry.child.clone())
}

/// A cursor is bound to its reader and edition. It retains a frontier of
/// authenticated child ranges, one decoded leaf and cross-leaf checks.
pub struct Cursor<'a, F> {
    reader: &'a mut Reader<F>,
    pending: Vec<(ObjectRef, Option<Span>)>,
    current: Option<Directory>,
    offset: usize,
    names: BTreeSet<String>,
    kinds: BTreeMap<Cid, EntryKind>,
}

impl<'a, F, B, E> Cursor<'a, F>
where
    F: AsyncFnMut(&Cid) -> Result<B, E>,
    B: AsRef<[u8]>,
{
    fn new(reader: &'a mut Reader<F>, root: ObjectRef) -> Self {
        Self {
            reader,
            pending: vec![(root, None)],
            current: None,
            offset: 0,
            names: BTreeSet::new(),
            kinds: BTreeMap::new(),
        }
    }

    /// Return at most `PAGE_SIZE` entries. An error invalidates the listing;
    /// earlier windows alone never certify a complete result.
    pub async fn next(&mut self) -> Result<Option<&[DirectoryEntry]>, ReadError<E>> {
        if self
            .current
            .as_ref()
            .is_none_or(|dir| self.offset == dir.entries().len())
        {
            self.current = None;
            self.current = self.leaf(None).await?;
            self.offset = 0;
        }
        let Some(dir) = &self.current else {
            return Ok(None);
        };
        let start = self.offset;
        self.offset = (start + PAGE_SIZE).min(dir.entries().len());
        Ok((start != self.offset).then(|| &dir.entries()[start..self.offset]))
    }

    async fn leaf(&mut self, key: Option<&str>) -> Result<Option<Directory>, ReadError<E>> {
        while let Some((reference, expected)) = self.pending.last() {
            let cid = reference.cid();
            let raw = (self.reader.fetch)(cid)
                .await
                .map_err(|source| ReadError::Fetch {
                    cid: cid.clone(),
                    source,
                })?;
            let invalid = |source| ReadError::Entity {
                cid: cid.clone(),
                source,
            };
            let page = Page::decode(
                self.reader.layout,
                reference,
                raw.as_ref(),
                expected.as_ref(),
                self.reader.policy,
            )
            .map_err(invalid)?;
            let work = &mut self.reader.work;
            work.pages_read += 1;
            work.metadata_bytes += raw.as_ref().len();
            work.peak_page_bytes = work.peak_page_bytes.max(raw.as_ref().len());
            work.peak_pending_pages = work.peak_pending_pages.max(self.pending.len());
            match page {
                Page::Index { children, .. } => {
                    let children = match key {
                        Some(name) => page::select(children, name),
                        None => children,
                    };
                    self.pending.pop();
                    self.pending.extend(
                        children
                            .into_iter()
                            .rev()
                            .map(|c| (c.reference, Some(c.span))),
                    );
                }
                Page::Leaf(dir) => {
                    work.peak_leaf_entries = work.peak_leaf_entries.max(dir.entries().len());
                    if expected.is_some() {
                        for entry in dir.entries() {
                            check_collision(&mut self.names, &entry.name)
                                .map_err(|e| invalid(e.into()))?;
                            if let Some(kind) =
                                self.kinds.insert(entry.child.cid().clone(), entry.kind)
                                && kind != entry.kind
                            {
                                return Err(invalid(
                                    ObjectError::MalformedEncoding {
                                        detail: "conflicting kinds across directory pages",
                                    }
                                    .into(),
                                ));
                            }
                        }
                        work.peak_collision_names = work.peak_collision_names.max(self.names.len());
                        work.peak_child_cids = work.peak_child_cids.max(self.kinds.len());
                    }
                    self.pending.pop();
                    return Ok(Some(dir));
                }
            }
        }
        Ok(None)
    }
}
