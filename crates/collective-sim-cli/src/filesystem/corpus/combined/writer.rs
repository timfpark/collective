//! Keep each branch's prior publication. Only the import takes logical rows;
//! splices take verified old bytes and one patch, never the clean cut list.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use collective_fs::draft::catalog::{Edit as CatalogEdit, Reader};
use collective_fs::draft::directory::{DirectoryEntry, EntryKind};
use collective_fs::draft::file::FilePart;
use collective_fs::draft::file_index::{BuildWork, FileIndex, Grouping};
use collective_object::{Cid, EncodedObject, ObjectRef};
use collective_storage::LocalStoreError;

use super::super::Answer;
use super::super::directories::history::{build_with, store_batch};
use super::super::fill::layout::{Work, incremental_window, resume_cuts};
use super::super::graph::{Objects, part};
use super::super::logical::{Content, split};
use super::{
    Algorithm, Edit, Error, GEAR, Graph, Image, Layout, MIB, Node, Op, Policy, Profile, WINDOW,
};
use crate::filesystem::DRAFT;

pub(super) struct Edition {
    pub graph: Graph,
    indexes: BTreeMap<Cid, Arc<FileIndex>>,
    pub work: Work,
    pub groups: BuildWork,
}

struct Writer {
    profile: Profile,
    layout: Layout,
    cuts: Policy,
    indexes: BTreeMap<Cid, Arc<FileIndex>>,
    work: Work,
    groups: BuildWork,
}

impl Writer {
    fn new(profile: Profile) -> Result<Self, Error> {
        let (layout, cuts) = match profile {
            Profile::Flat => (
                Layout::Flat,
                Policy::new(Algorithm::Fixed, WINDOW, MIB, MIB)?,
            ),
            Profile::Combined => (Layout::Ordered, GEAR),
            _ => return Err("unexpected composition policy".into()),
        };
        Ok(Self {
            profile,
            layout,
            cuts,
            indexes: BTreeMap::new(),
            work: Work::default(),
            groups: BuildWork::default(),
        })
    }

    fn finish(mut self, graph: Graph) -> Edition {
        self.indexes
            .retain(|cid, _| graph.objects.contains_key(cid));
        Edition {
            graph,
            indexes: self.indexes,
            work: self.work,
            groups: self.groups,
        }
    }

    fn leaf(&mut self, store: &mut Objects, bytes: &[u8]) -> Result<FilePart, Error> {
        let leaf = part(store, bytes)?;
        self.work.parts_encoded += 1;
        self.work.bytes_scanned += leaf.length;
        self.work.data_bytes_encoded += store[leaf.child.cid()].len() as u64;
        Ok(leaf)
    }

    fn pages(
        &mut self,
        store: &mut Objects,
        batch: Vec<EncodedObject>,
    ) -> Result<ObjectRef, Error> {
        self.work.ancestors_touched += batch.len() as u64;
        self.work.metadata_bytes_encoded += batch
            .iter()
            .map(|o| o.raw_bytes().len() as u64)
            .sum::<u64>();
        store_batch(store, batch)
    }

    fn index(&mut self, store: &mut Objects, index: FileIndex) -> ObjectRef {
        let root = index.root().clone();
        for node in index.nodes() {
            store
                .entry(node.cid().clone())
                .or_insert_with(|| node.raw_bytes().into());
        }
        self.groups = index.work();
        self.work.ancestors_touched += self.groups.nodes_encoded;
        self.work.metadata_bytes_encoded += self.groups.bytes_encoded;
        self.indexes.insert(root.cid().clone(), Arc::new(index));
        root
    }

    fn file(&mut self, store: &mut Objects, content: &Content) -> Result<ObjectRef, Error> {
        let schema = self.profile.file_schema();
        let file = if content.len() <= schema.inline_limit() {
            schema.inline(&content.range(0..content.len()))?
        } else {
            let mut parts = Vec::new();
            let mut offset = 0;
            for length in self.cuts.scan(content.batches()).lengths {
                parts.push(self.leaf(store, &content.range(offset..offset + length))?);
                offset += length;
            }
            if offset != content.len() {
                return Err("incomplete combined file cuts".into());
            }
            if self.profile == Profile::Combined {
                return Ok(self.index(store, FileIndex::build(Grouping::Anchored, &parts, DRAFT)?));
            }
            self.groups.references_scanned += parts.len() as u64;
            schema.multipart(parts)?
        };
        self.work.ancestor(store, &file)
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
                self.pages(store, self.layout.encode(vec![], DRAFT)?)?,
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
        bytes.splice(edit.start - start..edit.end - start, patch);
        let scan = resume_cuts(
            self.cuts,
            old,
            &file.parts,
            &mut window.end,
            &mut bytes,
            &mut self.work,
        )?;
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
        if self.profile == Profile::Combined {
            let index = self
                .indexes
                .get(child.cid())
                .ok_or("missing prior combined index")?;
            return Ok(self.index(store, index.splice(window, &insert, DRAFT)?));
        }
        let mut parts = file.parts;
        parts.splice(window, insert);
        self.groups.references_scanned += parts.len() as u64;
        self.work
            .ancestor(store, &self.profile.file_schema().multipart(parts)?)
    }
}

impl Edition {
    pub fn import(profile: Profile, image: &Image, reverse: bool) -> Result<Self, Error> {
        let mut writer = Writer::new(profile)?;
        let graph = build_with(
            profile,
            writer.layout,
            image.entries(),
            reverse,
            |store, name, node| writer.entry(store, name, node),
        )?;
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
        let root = writer.pages(&mut store, batch)?;
        Ok(writer.finish(Graph::reachable(old.profile, root, store)?))
    }
}
