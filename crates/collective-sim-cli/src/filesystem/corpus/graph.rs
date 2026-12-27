//! Closed public snapshots. The import path sees only logical rows; an edit
//! gets the prior encoded edition and one operation, never the final image.

mod pages;

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_fs::draft::directory::{Directory, DirectoryEntry, EntryKind};
use collective_fs::draft::file::{Data, File, FilePart, MAX_DATA_BYTES, MAX_INLINE_BYTES};
use collective_fs::draft::reader::{ReadError, Reader, Resolved};
use collective_fs::draft::{EncodeEntity, encode_entity};
use collective_object::{
    Cid, CidVersion, CompressionCodec, EncryptionCodec, EnvelopeVersion, HashAlgorithm,
    ObjectBounds, ObjectRef, PayloadCodecHeader, PayloadCodecVersion, SerializationCodec,
    WriteEncryption, decode_payload_codec_header, verify_and_decode_envelope,
};
use collective_storage::LocalStoreError;
use sha2::{Digest, Sha256};

use super::{Answer, Edit, Error, Node, Op, chunks, flat};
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
            Self::Chunks(policy) => policy.id(),
        }
    }

    pub fn target(self) -> usize {
        match self {
            Self::Flat => MAX_DATA_BYTES,
            Self::Fixed(p) | Self::Local(p) => MAX_DATA_BYTES * usize::from(p) / 100,
            Self::Chunks(policy) => policy.target(),
            _ => pages::TARGET,
        }
    }

    pub fn page_capacity(self) -> Option<usize> {
        match self {
            Self::Flat | Self::Fixed(_) | Self::Local(_) | Self::Chunks(_) => None,
            Self::Packed | Self::GrowPart | Self::SplitPage => Some(pages::CAPACITY),
        }
    }

    /// Count at the fixed stride only. Content-defined capacity requires a scan.
    pub fn fixed_parts(self, length: usize) -> usize {
        if length <= MAX_INLINE_BYTES {
            0
        } else {
            length.div_ceil(self.target())
        }
    }

    pub fn import(self, rows: impl Iterator<Item = (String, Node)>) -> Result<Graph, Error> {
        if self == Self::Flat {
            return flat::build(rows);
        }
        let mut store = Objects::new();
        let entries = rows
            .map(|(name, node)| self.entry(&mut store, name, node))
            .collect::<Result<_, _>>()?;
        self.finish(Directory::new(entries)?, store, None)
    }

    fn entry(self, store: &mut Objects, name: String, node: Node) -> Result<DirectoryEntry, Error> {
        let (kind, child) = match node {
            Node::Directory => (
                EntryKind::Directory,
                write(store, &Directory::new(vec![])?)?,
            ),
            Node::File(content) => {
                let bytes = content.range(0..content.len());
                let file = if bytes.len() <= MAX_INLINE_BYTES {
                    File::inline(&bytes)?
                } else if let Self::Chunks(policy) = self {
                    chunks::encode(policy, store, &bytes)?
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

#[derive(PartialEq, Eq)]
pub(super) struct Graph {
    pub profile: Profile,
    pub root: ObjectRef,
    pub objects: Objects,
}

impl Graph {
    /// Follow only verified links, not the writer's allocation list. Old roots
    /// and temporary batches can share the store without entering the comparison.
    pub fn reachable(profile: Profile, root: ObjectRef, mut store: Objects) -> Result<Self, Error> {
        if !root.is_public() {
            return Err("the public corpus requires a plaintext root".into());
        }
        let expected = PayloadCodecHeader::new(
            PayloadCodecVersion::DRAFT_V1,
            SerializationCodec::DRAFT_NAMESPACED_V1,
            CompressionCodec::NONE,
            EncryptionCodec::NONE,
        )?;
        let mut objects = Objects::new();
        let mut pending = vec![root.cid().clone()];
        while let Some(cid) = pending.pop() {
            if objects.contains_key(&cid) {
                continue;
            }
            let bytes = store
                .remove(&cid)
                .ok_or_else(|| format!("missing reachable object {cid}"))?;
            let envelope =
                verify_and_decode_envelope(&cid, &bytes, &ObjectBounds::DRAFT_DEFAULT, DRAFT)?;
            let (header, _) = decode_payload_codec_header(envelope.payload_section())?;
            if cid.version() != CidVersion::DRAFT_V1
                || cid.hash_algorithm() != HashAlgorithm::DRAFT_SHA256
                || envelope.version() != EnvelopeVersion::DRAFT_V1
                || header != expected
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
        Ok(File::decode(reference, self.raw(reference)?, DRAFT)?)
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
        })?)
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

    pub fn digest(&self) -> String {
        let mut hash = Sha256::new();
        for (cid, raw) in &self.objects {
            hash.update(cid.as_canonical_bytes());
            hash.update((raw.len() as u64).to_be_bytes());
            hash.update(raw);
        }
        format!("{:x}", hash.finalize())
    }

    pub async fn answer(&self, path: &str, op: &Op) -> Result<Answer, Error> {
        let mut reader = self.reader(path)?;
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
