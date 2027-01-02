//! Closed public snapshots. The import path sees only logical rows; an edit
//! gets the prior encoded edition and one operation, never the final image.

mod pages;

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_fs::EntityError;
use collective_fs::draft::catalog::Layout;
use collective_fs::draft::directory::{Directory, DirectoryEntry, EntryKind};
use collective_fs::draft::file::{Data, File, FilePart, FileSchema, MAX_DATA_BYTES};
use collective_fs::draft::file_index::{Grouping, IndexEntry, IndexNode};
use collective_fs::draft::reader::{ReadError, Reader, Resolved};
use collective_fs::draft::{EncodeEntity, encode_entity};
use collective_object::{
    Cid, CidVersion, CompressionCodec, EncryptionCodec, EnvelopeVersion, HashAlgorithm,
    ObjectBounds, ObjectRef, PayloadCodecHeader, PayloadCodecVersion, SerializationCodec,
    WriteEncryption, decode_payload_codec_header, verify_and_decode_envelope,
};
use collective_storage::LocalStoreError;
use sha2::{Digest, Sha256};

use super::manifests::Manifest;
use super::{Answer, Edit, Error, Node, Op, chunks, combined, directories, flat, trees};
use crate::filesystem::DRAFT;

pub(super) type Objects = BTreeMap<Cid, Arc<[u8]>>;
type Fetch = Result<Arc<[u8]>, LocalStoreError>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Profile {
    Flat,
    Packed,
    GrowPart,
    SplitPage,
    Fixed(u8),
    Local(u8),
    Chunks(chunks::Policy),
    Sizes(chunks::Policy, FileSchema),
    Trees(Option<Grouping>),
    Combined(Layout, Manifest),
    Catalog(Layout),
    #[cfg(feature = "compression-trial")]
    Compression(super::compression::Codec),
}

impl From<Layout> for Profile {
    fn from(layout: Layout) -> Self {
        Self::Catalog(layout)
    }
}

impl Profile {
    pub fn id(self) -> String {
        match self {
            Self::Flat => "public-flat-v0-fixed-1mib-v1".into(),
            Self::Packed => "public-pages3-fixed-768kib-v1".into(),
            Self::GrowPart => "public-pages3-grow-part-768kib-v1".into(),
            Self::SplitPage => "public-pages3-local-split-768kib-v1".into(),
            Self::Fixed(p) => format!("public-flat-v0-fixed-{p}pct-v1"),
            Self::Local(p) => format!("public-flat-v0-local-{p}pct-recut-v1"),
            Self::Chunks(policy) | Self::Sizes(policy, FileSchema::V1) => policy.id(),
            Self::Sizes(policy, schema) => format!("{}-file-v{}", policy.id(), schema.version()),
            Self::Trees(None) => "public-flat-v0-fixed-64kib-v1".into(),
            Self::Trees(Some(Grouping::Fixed)) => "public-file-index-fixed16-64kib-v1".into(),
            Self::Trees(Some(Grouping::Anchored)) => {
                "public-file-index-anchored8-16-64kib-v1".into()
            }
            Self::Combined(layout, manifest) => manifest.id(layout),
            Self::Catalog(layout) => directories::history::policy(layout),
            #[cfg(feature = "compression-trial")]
            Self::Compression(codec) => format!("dpc2-flat-4k-fixed-1mib-{}-v1", codec.name()),
        }
    }

    pub fn target(self) -> usize {
        match self {
            Self::Flat | Self::Catalog(_) => MAX_DATA_BYTES,
            #[cfg(feature = "compression-trial")]
            Self::Compression(_) => MAX_DATA_BYTES,
            Self::Fixed(p) | Self::Local(p) => MAX_DATA_BYTES * usize::from(p) / 100,
            Self::Chunks(policy) | Self::Sizes(policy, _) => policy.target(),
            Self::Trees(_) => trees::LEAF_BYTES,
            Self::Combined(..) => combined::GEAR.target(),
            _ => pages::TARGET,
        }
    }

    pub fn file_schema(self) -> FileSchema {
        match self {
            Self::Sizes(_, schema) => schema,
            Self::Combined(..) => FileSchema::Inline16KiB,
            _ => FileSchema::V1,
        }
    }

    pub fn catalog_layout(self) -> Option<Layout> {
        match self {
            Self::Combined(layout, _) | Self::Catalog(layout) => Some(layout),
            #[cfg(feature = "compression-trial")]
            Self::Compression(_) => Some(Layout::Flat),
            _ => None,
        }
    }

    pub fn decode_file(self, child: &ObjectRef, raw: &[u8]) -> Result<File, EntityError> {
        #[cfg(feature = "compression-trial")]
        if let Self::Compression(codec) = self {
            return codec.file(child, raw);
        }
        self.file_schema().decode(child, raw, DRAFT)
    }

    pub fn decode_part(self, part: &FilePart, raw: &[u8]) -> Result<Data, EntityError> {
        #[cfg(feature = "compression-trial")]
        if let Self::Compression(codec) = self {
            let data = codec.data(&part.child, raw)?;
            return part.check_length(data);
        }
        part.decode_data(raw, DRAFT)
    }

    pub fn stored_body(self, cid: &Cid, raw: &[u8], logical: u64) -> Result<u64, Error> {
        #[cfg(feature = "compression-trial")]
        if let Self::Compression(codec) = self {
            return codec.stored_body(cid, raw, logical);
        }
        if logical > raw.len() as u64 {
            return Err(format!("payload exceeds uncompressed object {cid}").into());
        }
        Ok(logical)
    }

    pub fn chunk_policy(self) -> Option<chunks::Policy> {
        match self {
            Self::Chunks(policy) | Self::Sizes(policy, _) => Some(policy),
            Self::Combined(..) => Some(combined::GEAR),
            _ => None,
        }
    }

    pub fn page_capacity(self) -> Option<usize> {
        match self {
            Self::Packed | Self::GrowPart | Self::SplitPage => Some(pages::CAPACITY),
            _ => None,
        }
    }

    /// Count at the fixed stride only. Content-defined capacity requires a scan.
    pub fn fixed_parts(self, length: usize) -> usize {
        if length <= self.file_schema().inline_limit() {
            0
        } else {
            length.div_ceil(self.target())
        }
    }

    pub fn import(self, rows: impl Iterator<Item = (String, Node)>) -> Result<Graph, Error> {
        if self == Self::Flat {
            return flat::build(rows);
        }
        if matches!(self, Self::Trees(_)) {
            return Err("tree comparisons require the shared ordered leaf input".into());
        }
        if self.catalog_layout().is_some() {
            return Err("catalog imports require the recursive directory writer".into());
        }
        let mut store = Objects::new();
        let entries = rows
            .map(|(name, node)| self.entry(&mut store, name, node))
            .collect::<Result<_, _>>()?;
        self.finish(Directory::new(entries)?, store, None)
    }

    pub(super) fn entry(
        self,
        store: &mut Objects,
        name: String,
        node: Node,
    ) -> Result<DirectoryEntry, Error> {
        let (kind, child) = match node {
            Node::Directory => (
                EntryKind::Directory,
                write(store, &Directory::new(vec![])?)?,
            ),
            Node::File(content) => {
                let bytes = content.range(0..content.len());
                let schema = self.file_schema();
                let file = if bytes.len() <= schema.inline_limit() {
                    schema.inline(&bytes)?
                } else if let Some(policy) = self.chunk_policy() {
                    chunks::encode(policy, schema, store, &bytes)?
                } else {
                    let parts = bytes
                        .chunks(self.target())
                        .map(|b| part(store, b))
                        .collect::<Result<_, _>>()?;
                    File::from_parts(parts)?
                };
                (EntryKind::File, write(store, &file)?)
            }
        };
        Ok(DirectoryEntry { name, kind, child })
    }

    fn finish(
        self,
        directory: Directory,
        mut store: Objects,
        previous_width: Option<usize>,
    ) -> Result<Graph, Error> {
        let root = if self.page_capacity().is_none() {
            directory
        } else {
            pages::index(&mut store, self, directory.entries(), previous_width)?
        };
        let reference = write(&mut store, &root)?;
        Graph::reachable(self, reference, store)
    }
}

pub(super) fn part(store: &mut Objects, bytes: &[u8]) -> Result<FilePart, Error> {
    Ok(FilePart {
        length: bytes.len() as u64,
        child: write(store, &Data::new(bytes)?)?,
    })
}

pub(super) fn write(store: &mut Objects, value: &impl EncodeEntity) -> Result<ObjectRef, Error> {
    let object = encode_entity(value, CompressionCodec::NONE, WriteEncryption::None, DRAFT)?;
    let reference = object.public_ref();
    let (cid, bytes) = object.into_parts();
    store.entry(cid).or_insert_with(|| bytes.into());
    Ok(reference)
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Graph<P = Profile> {
    pub profile: P,
    pub root: ObjectRef,
    pub objects: Objects,
}

pub(super) enum FileRoot {
    File(File),
    Index(IndexNode),
}

/// Reconstruct the ordered occurrences from stored bytes, not the editor's
/// memo table. `levels[0]` holds height-one nodes below the file root.
#[derive(Default)]
pub(super) struct FileLayout {
    pub length: u64,
    pub inline_bytes: usize,
    pub parts: Vec<FilePart>,
    pub levels: Vec<Vec<IndexEntry>>,
}

impl FileLayout {
    fn visit(&mut self, graph: &Graph, node: IndexNode) -> Result<(), Error> {
        for (i, entry) in node.entries().iter().enumerate() {
            if node.height() == 1 {
                self.parts.push(FilePart {
                    child: entry.child.clone(),
                    length: entry.length,
                });
            } else {
                self.levels[usize::from(node.height() - 2)].push(entry.clone());
                self.visit(
                    graph,
                    node.decode_child(i, graph.raw(&entry.child)?, DRAFT)?,
                )?;
            }
        }
        Ok(())
    }
}

impl<P> Graph<P> {
    /// Follow only verified links, not the writer's allocation list. Old roots
    /// and temporary batches can share the store without entering the comparison.
    pub fn reachable(profile: P, root: ObjectRef, mut store: Objects) -> Result<Self, Error>
    where
        P: Copy + Into<Profile>,
    {
        if !root.is_public() {
            return Err("the public corpus requires a plaintext root".into());
        }
        let expected = PayloadCodecHeader::new(
            PayloadCodecVersion::DRAFT_V1,
            SerializationCodec::DRAFT_NAMESPACED_V1,
            CompressionCodec::NONE,
            EncryptionCodec::NONE,
        )?;
        let bounds = match profile.into() {
            #[cfg(feature = "compression-trial")]
            Profile::Compression(_) => super::compression::BOUNDS,
            _ => ObjectBounds::DRAFT_DEFAULT,
        };
        let mut objects = Objects::new();
        let mut pending = vec![root.cid().clone()];
        while let Some(cid) = pending.pop() {
            if objects.contains_key(&cid) {
                continue;
            }
            let bytes = store
                .remove(&cid)
                .ok_or_else(|| format!("missing reachable object {cid}"))?;
            let envelope = verify_and_decode_envelope(&cid, &bytes, &bounds, DRAFT)?;
            let (header, _) = decode_payload_codec_header(envelope.payload_section())?;
            let supported = match profile.into() {
                #[cfg(feature = "compression-trial")]
                Profile::Compression(codec) if envelope.links().is_empty() => {
                    header == expected || header == codec.header()
                }
                _ => header == expected,
            };
            if cid.version() != CidVersion::DRAFT_V1
                || cid.hash_algorithm() != HashAlgorithm::DRAFT_SHA256
                || envelope.version() != EnvelopeVersion::DRAFT_V1
                || !supported
            {
                return Err(format!("{cid}: outside the pinned public encoding").into());
            }
            pending.extend_from_slice(envelope.links());
            objects.insert(cid, bytes);
        }
        Ok(Self {
            profile,
            root,
            objects,
        })
    }

    pub fn digest(&self) -> String {
        let mut hash = Sha256::new();
        for (cid, raw) in &self.objects {
            hash.update(cid.as_canonical_bytes());
            hash.update((raw.len() as u64).to_be_bytes());
            hash.update(raw);
        }
        format!("{:x}", hash.finalize())
    }
}

impl Graph {
    pub fn raw(&self, reference: &ObjectRef) -> Result<&[u8], Error> {
        let cid = reference.cid();
        self.objects
            .get(cid)
            .map(AsRef::as_ref)
            .ok_or_else(|| format!("missing reachable object {cid}").into())
    }

    pub fn directory(&self, reference: &ObjectRef) -> Result<Directory, Error> {
        Ok(Directory::decode(reference, self.raw(reference)?, DRAFT)?)
    }

    pub fn file(&self, reference: &ObjectRef) -> Result<File, Error> {
        Ok(self.profile.decode_file(reference, self.raw(reference)?)?)
    }

    pub fn file_layout(&self, reference: &ObjectRef) -> Result<FileLayout, Error> {
        let root = match self.profile {
            Profile::Combined(_, policy) => {
                FileRoot::decode_ordered(policy, reference, self.raw(reference)?)?
            }
            Profile::Trees(Some(grouping)) => FileRoot::Index(IndexNode::decode_root(
                reference,
                self.raw(reference)?,
                grouping,
                DRAFT,
            )?),
            _ => FileRoot::File(self.file(reference)?),
        };
        match root {
            FileRoot::Index(root) => {
                let mut layout = FileLayout {
                    length: root.byte_len(),
                    levels: vec![Vec::new(); usize::from(root.height() - 1)],
                    ..FileLayout::default()
                };
                layout.visit(self, root)?;
                if let Profile::Combined(_, policy) = self.profile
                    && !policy.indexed(layout.length, layout.parts.len())
                {
                    return Err("noncanonical index for a representable flat file".into());
                }
                Ok(layout)
            }
            FileRoot::File(file) => Ok(FileLayout {
                length: file.byte_len(),
                inline_bytes: file.inline_bytes().map_or(0, <[u8]>::len),
                parts: file.parts().to_vec(),
                levels: Vec::new(),
            }),
        }
    }

    pub fn listing(&self) -> Result<Directory, Error> {
        let root = self.directory(&self.root)?;
        if self.profile.page_capacity().is_none() {
            Ok(root)
        } else {
            pages::listing(self, &root)
        }
    }

    fn reader(&self, path: &str) -> Result<Reader<impl AsyncFnMut(&Cid) -> Fetch>, Error> {
        let mut start = self.root.clone();
        if self.profile.page_capacity().is_some() && !path.is_empty() {
            let index = self.directory(&self.root)?;
            let name = path.split_once('/').map_or(path, |(first, _)| first);
            let pos = index.entries().partition_point(|e| e.name.as_str() <= name);
            if let Some(page) = index.entries().get(pos.saturating_sub(1)) {
                start = page.child.clone();
            }
        }
        Ok(Reader::new(start, DRAFT, async |cid| {
            self.objects
                .get(cid)
                .cloned()
                .ok_or(LocalStoreError::UnavailableLocally)
        })?
        .with_file_schema(self.profile.file_schema()))
    }

    /// Combine separately encoded batches of root entries, preserving the
    /// already written children and discarding both temporary roots.
    pub fn append(&self, batch: Self) -> Result<Self, Error> {
        if self.profile != batch.profile {
            return Err("cannot mix batch policies".into());
        }
        let mut entries = self.listing()?.entries().to_vec();
        let width = entries.len();
        entries.extend_from_slice(batch.listing()?.entries());
        let mut store = self.objects.clone();
        store.extend(batch.objects);
        self.profile
            .finish(Directory::new(entries)?, store, Some(width))
    }

    pub async fn apply(&self, edit: Edit) -> Result<Self, Error> {
        let mut entries = self.listing()?.entries().to_vec();
        let width = entries.len();
        let position = |name: &str| {
            entries
                .iter()
                .position(|e| e.name == name)
                .ok_or_else(|| format!("missing edit target {name}"))
        };
        let mut store = self.objects.clone();
        let addition = match edit {
            Edit::Create(name, source) => Some((name, source.node())),
            Edit::Remove(name) => {
                entries.remove(position(name)?);
                None
            }
            Edit::Rename(old, new) => {
                let index = position(old)?;
                entries[index].name = new.into();
                None
            }
            Edit::Splice {
                path,
                offset,
                remove,
                insert,
                copies,
            } => {
                let index = position(path)?;
                let end = offset.checked_add(remove).ok_or("splice offset overflow")?;
                let patch = insert.as_bytes().repeat(copies);
                if self.profile == Profile::GrowPart {
                    let file = &mut entries[index].child;
                    *file = pages::splice_part(self, &mut store, file, offset..end, patch)?;
                    None
                } else {
                    let mut bytes = self.reader(path)?.read_file(path).await?;
                    if end > bytes.len() {
                        return Err("splice outside draft file".into());
                    }
                    bytes.splice(offset..end, patch);
                    entries.remove(index);
                    Some((path, Node::file(bytes)))
                }
            }
        };
        if let Some((name, node)) = addition {
            let changed = self.profile.import(std::iter::once((name.into(), node)))?;
            entries.extend_from_slice(changed.listing()?.entries());
            store.extend(changed.objects);
        }
        self.profile
            .finish(Directory::new(entries)?, store, Some(width))
    }

    pub async fn answer(&self, path: &str, op: &Op) -> Result<Answer, Error> {
        if self.profile.catalog_layout().is_some() {
            return combined::answer(self.profile, self.root.clone(), path, op, async |cid| {
                self.objects
                    .get(cid)
                    .cloned()
                    .ok_or(LocalStoreError::UnavailableLocally)
            })
            .await;
        }
        let mut reader = self.reader(path)?;
        if matches!(self.profile, Profile::Trees(_) | Profile::Sizes(..)) {
            return reader_answer(&mut reader, self.profile, path, op).await;
        }
        Ok(match op {
            Op::Lookup => match reader.resolve(path).await {
                Ok(Resolved::File(file)) => {
                    if !matches!(
                        self.profile,
                        Profile::GrowPart | Profile::Local(_) | Profile::Chunks(_)
                    ) && file.parts().len()
                        != self.profile.fixed_parts(usize::try_from(file.byte_len())?)
                    {
                        return Err(format!("unexpected part count at {path}").into());
                    }
                    Answer::File(file.byte_len())
                }
                Ok(Resolved::Directory(_)) => Answer::Directory,
                Err(ReadError::NameAbsent { .. }) => Answer::Absent,
                Err(error) => return Err(error.into()),
            },
            Op::List(limit) => {
                let listing = if path.is_empty() && self.profile.page_capacity().is_some() {
                    self.listing()?
                } else {
                    reader.list(path).await?
                };
                let names = listing
                    .entries()
                    .iter()
                    .map(|e| (&e.name, e.kind == EntryKind::Directory));
                Answer::listing(names, *limit)
            }
            Op::Read => Answer::Bytes(reader.read_file(path).await?),
            Op::Range(r, _) => Answer::Bytes(
                reader
                    .read_range(path, r.start as u64..r.end as u64)
                    .await?,
            ),
        })
    }
}

/// Use exactly the same application reader locally and over simulated links.
pub(super) async fn reader_answer<F, E>(
    reader: &mut Reader<F>,
    profile: Profile,
    path: &str,
    op: &Op,
) -> Result<Answer, Error>
where
    F: AsyncFnMut(&Cid) -> Result<Arc<[u8]>, E>,
    E: std::error::Error + Send + Sync + 'static,
{
    if let Profile::Trees(Some(grouping)) = profile
        && matches!(op, Op::Read | Op::Range(..))
    {
        let range = if let Op::Range(r, _) = op {
            Some(r.start as u64..r.end as u64)
        } else {
            None
        };
        return Ok(Answer::Bytes(
            reader.read_indexed(path, grouping, range).await?,
        ));
    }
    flat::answer(reader, profile, path, op).await
}
