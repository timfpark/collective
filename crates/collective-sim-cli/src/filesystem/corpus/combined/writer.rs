//! Keep each branch's prior publication. Only the import takes logical rows;
//! splices take verified old bytes and one patch, never the clean cut list.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use collective_fs::draft::catalog::{Edit as CatalogEdit, Reader, Work as ReadWork};
use collective_fs::draft::directory::{DirectoryEntry, EntryKind};
use collective_fs::draft::file::FilePart;
use collective_fs::draft::file_index::{BuildWork, FileIndex, Grouping};
use collective_object::{Cid, EncodedObject, ObjectRef};
use collective_storage::LocalStoreError;

use super::super::Answer;
#[cfg(feature = "compression-trial")]
use super::super::compression::Leaf;
use super::super::directories::history::{build_with, store_batch};
use super::super::fill::layout::{Work, incremental_window, resume_cuts};
use super::super::graph::{Objects, part};
use super::super::logical::{Content, split};
use super::{
    Algorithm, Edit, Error, GEAR, Graph, Image, Layout, MIB, Node, Op, Policy, Profile, WINDOW,
};
use crate::filesystem::DRAFT;

pub(in crate::filesystem::corpus) struct Edition {
    pub graph: Graph,
    indexes: BTreeMap<Cid, Arc<FileIndex>>,
    pub work: Work,
    pub(super) directories: DirectoryWork,
    pub groups: BuildWork,
    pub peak_buffer_bytes: usize,
    pub peak_parts: usize,
}

#[derive(Default)]
pub(super) struct DirectoryWork {
    pub read: ReadWork,
    pub encodes: u64,
    pub bytes: u64,
    pub peak_batch_bytes: u64,
    pub peak_page_bytes: u64,
}

impl DirectoryWork {
    fn store(
        &mut self,
        store: &mut Objects,
        batch: Vec<EncodedObject>,
    ) -> Result<ObjectRef, Error> {
        let mut bytes = 0;
        for page in &batch {
            let size = page.raw_bytes().len() as u64;
            self.peak_page_bytes = self.peak_page_bytes.max(size);
            bytes += size;
        }
        self.encodes += batch.len() as u64;
        self.bytes += bytes;
        self.peak_batch_bytes = self.peak_batch_bytes.max(bytes);
        store_batch(store, batch)
    }
}

struct Writer {
    profile: Profile,
    layout: Layout,
    cuts: Policy,
    indexes: BTreeMap<Cid, Arc<FileIndex>>,
    work: Work,
    directories: DirectoryWork,
    groups: BuildWork,
    peak_buffer_bytes: usize,
    peak_parts: usize,
}

impl Writer {
    fn new(profile: Profile) -> Result<Self, Error> {
        let fixed = || Policy::new(Algorithm::Fixed, WINDOW, MIB, MIB);
        let (layout, cuts) = match profile {
            Profile::Flat => (Layout::Flat, fixed()?),
            #[cfg(feature = "compression-trial")]
            Profile::Compression(_) => (Layout::Flat, fixed()?),
            Profile::Catalog(layout) => (layout, fixed()?),
            Profile::Combined(layout @ (Layout::Ordered | Layout::Adaptive), _) => (layout, GEAR),
            _ => return Err("unexpected composition policy".into()),
        };
        Ok(Self {
            profile,
            layout,
            cuts,
            indexes: BTreeMap::new(),
            work: Work::default(),
            directories: DirectoryWork::default(),
            groups: BuildWork::default(),
            peak_buffer_bytes: 0,
            peak_parts: 0,
        })
    }

    fn finish(mut self, graph: Graph) -> Edition {
        self.indexes
            .retain(|cid, _| graph.objects.contains_key(cid));
        self.work.ancestors_touched += self.directories.encodes;
        self.work.metadata_bytes_encoded += self.directories.bytes;
        Edition {
            graph,
            indexes: self.indexes,
            work: self.work,
            directories: self.directories,
            groups: self.groups,
            peak_buffer_bytes: self.peak_buffer_bytes,
            peak_parts: self.peak_parts,
        }
    }

    fn leaf(&mut self, store: &mut Objects, bytes: &[u8]) -> Result<FilePart, Error> {
        let leaf = match self.profile {
            #[cfg(feature = "compression-trial")]
            Profile::Compression(codec) => FilePart {
                length: bytes.len() as u64,
                child: codec.write(store, Leaf::Data(bytes))?,
            },
            _ => part(store, bytes)?,
        };
        self.peak_buffer_bytes = self.peak_buffer_bytes.max(bytes.len());
        self.work.parts_encoded += 1;
        self.work.bytes_scanned += leaf.length;
        self.work.data_bytes_encoded += store[leaf.child.cid()].len() as u64;
        Ok(leaf)
    }

    fn index(&mut self, store: &mut Objects, index: FileIndex) -> ObjectRef {
        let root = index.root().clone();
        for node in index.nodes() {
            store
                .entry(node.cid().clone())
                .or_insert_with(|| node.raw_bytes().into());
        }
        let work = index.work();
        self.groups.references_scanned += work.references_scanned;
        self.groups.groups += work.groups;
        self.groups.nodes_reused += work.nodes_reused;
        self.groups.nodes_encoded += work.nodes_encoded;
        self.groups.bytes_encoded += work.bytes_encoded;
        self.work.ancestors_touched += work.nodes_encoded;
        self.work.metadata_bytes_encoded += work.bytes_encoded;
        self.indexes.insert(root.cid().clone(), Arc::new(index));
        root
    }

    fn indexed(&self, length: usize, count: usize) -> bool {
        matches!(self.profile, Profile::Combined(_, policy) if policy.indexed(length as u64, count))
    }

    fn multipart(
        &mut self,
        store: &mut Objects,
        length: usize,
        parts: Vec<FilePart>,
    ) -> Result<ObjectRef, Error> {
        self.peak_parts = self.peak_parts.max(parts.len());
        if self.indexed(length, parts.len()) {
            return Ok(self.index(store, FileIndex::build(Grouping::Anchored, &parts, DRAFT)?));
        }
        self.groups.references_scanned += parts.len() as u64;
        self.work
            .ancestor(store, &self.profile.file_schema().multipart(parts)?)
    }

    fn file(&mut self, store: &mut Objects, content: &Content) -> Result<ObjectRef, Error> {
        let schema = self.profile.file_schema();
        if content.len() <= schema.inline_limit() {
            self.peak_buffer_bytes = self.peak_buffer_bytes.max(content.len());
            let bytes = content.range(0..content.len());
            #[cfg(feature = "compression-trial")]
            if let Profile::Compression(codec) = self.profile {
                let reference = codec.write(store, Leaf::Inline(&bytes))?;
                self.work.ancestors_touched += 1;
                self.work.metadata_bytes_encoded += store[reference.cid()].len() as u64;
                return Ok(reference);
            }
            let file = schema.inline(&bytes)?;
            return self.work.ancestor(store, &file);
        }
        let mut parts = Vec::new();
        let mut offset = 0;
        for length in self.cuts.scan(content.batches()).lengths {
            parts.push(self.leaf(store, &content.range(offset..offset + length))?);
            offset += length;
        }
        if offset != content.len() {
            return Err("incomplete combined file cuts".into());
        }
        self.multipart(store, offset, parts)
    }

    fn entry(
        &mut self,
        store: &mut Objects,
        name: String,
        node: Node,
    ) -> Result<DirectoryEntry, Error> {
        let (kind, child) = match node {
            Node::File(content) => (EntryKind::File, self.file(store, &content)?),
            Node::Directory => (
                EntryKind::Directory,
                self.directories
                    .store(store, self.layout.encode(vec![], DRAFT)?)?,
            ),
        };
        Ok(DirectoryEntry { name, kind, child })
    }

    async fn splice(
        &mut self,
        store: &mut Objects,
        old: &Graph,
        path: &str,
        child: &ObjectRef,
        edit: Range<usize>,
        patch: Vec<u8>,
    ) -> Result<ObjectRef, Error> {
        let file = old.file_layout(child)?;
        self.peak_parts = self.peak_parts.max(file.parts.len());
        let length = usize::try_from(file.length)?;
        if edit.end > length {
            return Err("combined splice outside file".into());
        }
        let new_length = (length - edit.len())
            .checked_add(patch.len())
            .ok_or("splice overflow")?;
        if file.parts.is_empty() || new_length <= self.profile.file_schema().inline_limit() {
            let Answer::Bytes(mut bytes) = old.answer(path, &Op::Read).await? else {
                return Err("expected old file contents".into());
            };
            self.work.prior_bytes_decoded += file.length;
            self.peak_buffer_bytes = length.max(new_length);
            bytes.splice(edit, patch);
            return self.file(store, &Content::Bytes(Arc::new(bytes)));
        }

        let mut cuts = vec![0];
        let mut offset = 0;
        for part in &file.parts {
            offset += usize::try_from(part.length)?;
            cuts.push(offset);
        }
        let mut window = incremental_window(&cuts, &edit);
        let start = cuts[window.start];
        let span = Op::Range(start..cuts[window.end], "splice");
        let Answer::Bytes(mut bytes) = old.answer(path, &span).await? else {
            return Err("expected old splice window".into());
        };
        self.work.prior_bytes_decoded += bytes.len() as u64;
        self.peak_buffer_bytes = bytes.len();
        bytes.splice(edit.start - start..edit.end - start, patch);
        let scan = resume_cuts(
            self.cuts,
            old,
            &file.parts,
            &mut window.end,
            &mut bytes,
            &mut self.work,
        )?;
        self.peak_buffer_bytes = self.peak_buffer_bytes.max(bytes.len());
        let mut insert = Vec::new();
        let mut rest = bytes.as_slice();
        for length in scan.lengths {
            let (chunk, tail) = rest.split_at_checked(length).ok_or("cut beyond splice")?;
            insert.push(self.leaf(store, chunk)?);
            rest = tail;
        }
        if !rest.is_empty() || scan.bytes_scanned != bytes.len() {
            return Err("incomplete combined splice scan".into());
        }
        // Only after choosing from the final occurrence count may we reuse
        // a prior index. Crossing either way rewraps the same ordered leaves.
        let count = file.parts.len() - window.len() + insert.len();
        if self.indexed(new_length, count) && self.indexed(length, file.parts.len()) {
            self.peak_parts = self.peak_parts.max(count);
            let index = self
                .indexes
                .get(child.cid())
                .ok_or("missing prior combined index")?;
            return Ok(self.index(store, index.splice(window, &insert, DRAFT)?));
        }
        let mut parts = file.parts;
        parts.splice(window, insert);
        self.multipart(store, new_length, parts)
    }
}

impl Edition {
    pub fn reopen_flat(graph: Graph) -> Result<Self, Error> {
        if graph.profile != Profile::Flat {
            return Err("expected a flat publication without index state".into());
        }
        Ok(Writer::new(graph.profile)?.finish(graph))
    }

    pub fn import(profile: Profile, image: &Image, reverse: bool) -> Result<Self, Error> {
        let mut writer = Writer::new(profile)?;
        let mut directories = DirectoryWork::default();
        let graph = build_with(
            profile,
            writer.layout,
            image.entries(),
            reverse,
            |store, name, node| writer.entry(store, name, node),
            |store, pages| directories.store(store, pages),
        )?;
        writer.directories = directories;
        Ok(writer.finish(graph))
    }

    pub async fn edit(&self, edit: Edit, seed: u64) -> Result<Self, Error> {
        let old = &self.graph;
        let mut writer = Writer::new(old.profile)?;
        writer.indexes.clone_from(&self.indexes);
        let mut store = old.objects.clone();
        let mut reader = Reader::new(writer.layout, old.root.clone(), DRAFT, async |cid| {
            old.objects
                .get(cid)
                .cloned()
                .ok_or(LocalStoreError::UnavailableLocally)
        })?;
        let (parent, change) = match edit {
            Edit::Create(path, source) => {
                let (parent, name) = split(path);
                let entry = writer.entry(&mut store, name.into(), source.node_with_seed(seed))?;
                (parent, CatalogEdit::Insert(entry))
            }
            Edit::Remove(path) => {
                let (parent, name) = split(path);
                (parent, CatalogEdit::Remove(name.into()))
            }
            Edit::Rename(path, to) => {
                let (parent, name) = split(path);
                let (dest, new) = split(to);
                if parent != dest {
                    return Err("combined rename cannot change directories".into());
                }
                (
                    parent,
                    CatalogEdit::Rename {
                        from: name.into(),
                        to: new.into(),
                    },
                )
            }
            Edit::Splice {
                path,
                offset,
                remove,
                insert,
                copies,
            } => {
                let entry = reader
                    .lookup(path)
                    .await?
                    .filter(|e| e.kind == EntryKind::File)
                    .ok_or("missing combined splice target")?;
                let end = offset.checked_add(remove).ok_or("splice overflow")?;
                let child = writer
                    .splice(
                        &mut store,
                        old,
                        path,
                        &entry.child,
                        offset..end,
                        insert.as_bytes().repeat(copies),
                    )
                    .await?;
                (
                    split(path).0,
                    CatalogEdit::ReplaceFile {
                        name: entry.name,
                        child,
                    },
                )
            }
        };
        let batch = reader.edit(parent, change).await?;
        writer.directories.read = reader.work();
        let root = writer.directories.store(&mut store, batch)?;
        Ok(writer.finish(Graph::reachable(old.profile, root, store)?))
    }
}
