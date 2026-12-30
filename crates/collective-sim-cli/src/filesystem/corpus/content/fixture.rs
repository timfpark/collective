//! In-memory application fixture, not a filesystem format. Only the unmodified
//! public v1 object codec is admitted. Two names share the untouched file.

use std::sync::Arc;

use collective_object::{
    Cid, CompressionCodec, FormatPolicy, ObjectBounds, ObjectRef, PayloadCodecHeader, Schema,
    WriteEncryption, canonical_links_from_refs, decode_object_for_ref, decode_public_ref_prefix,
    decode_uvarint, encode_object, encode_object_ref_into, encode_uvarint,
    verify_and_decode_envelope,
};
use collective_runtime::{ChaCha20Rng, DeterministicRng};

use super::super::{DATA_SEED, graph::Objects, ready};
use super::{Error, Json, object, sha256_hex};

pub const PUBLIC: FormatPolicy = FormatPolicy::DurableOnly;
pub const BOUNDS: ObjectBounds = ObjectBounds {
    max_links: 3,
    ..ObjectBounds::PUBLIC_V1
};
pub const STAGES: [&str; 3] = ["initial", "replace", "insert"];
const WINDOW: std::ops::Range<usize> = 32..96;
const TAIL: &[u8] = b"unchanged last part";
const OTHER: &[u8] = b"untouched sibling file";

fn schema(name: &'static str) -> Schema<'static> {
    Schema {
        namespace_uuid: 0x76dbb347_1235_443c_9787_d2cfc27d115b_u128.to_be_bytes(),
        entity_type: name,
        schema_version: 1,
    }
}

#[derive(PartialEq)]
struct Entry {
    length: usize,
    child: ObjectRef,
}

#[derive(Default, PartialEq)]
pub struct Batch {
    pub objects: Objects,
    references: usize,
    links: usize,
    entity_bytes: usize,
}

impl Batch {
    fn put(
        &mut self,
        kind: &'static str,
        fields: &[u8],
        children: &[&Entry],
    ) -> Result<Entry, Error> {
        let mut entity = Vec::new();
        schema(kind).encode_prefix(&mut entity)?;
        if fields.len() > BOUNDS.max_decompressed_bytes - entity.len() {
            return Err("content fixture exceeds the leaf bound".into());
        }
        entity.extend_from_slice(fields);
        let mut length = if children.is_empty() { fields.len() } else { 0 };
        for entry in children {
            entry.child.validate_public()?;
            encode_uvarint(entry.length as u64, &mut entity);
            encode_object_ref_into(&entry.child, &mut entity);
            length += entry.length;
        }
        let links = canonical_links_from_refs(children.iter().map(|e| &e.child));
        let encoded = encode_object(
            &links,
            &entity,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &BOUNDS,
            PUBLIC,
        )?;
        let (cid, raw) = encoded.into_parts();
        if self.objects.insert(cid.clone(), raw.into()).is_some() {
            return Err("unexpected duplicate object in write batch".into());
        }
        self.references += children.len();
        self.links += links.len();
        self.entity_bytes += entity.len();
        Ok(Entry {
            length,
            child: ObjectRef::public(cid),
        })
    }
}

fn inventory(batches: &[&Batch]) -> Json {
    let raw = || {
        batches
            .iter()
            .flat_map(|b| b.objects.values())
            .map(|b| b.len())
    };
    let total = raw().sum::<usize>();
    let entities = batches.iter().map(|b| b.entity_bytes).sum::<usize>();
    let codec = raw().count() * PayloadCodecHeader::WIRE_LEN;
    object([
        ("objects", Json::uint(raw().count() as u64)),
        ("raw_bytes", Json::uint(total as u64)),
        (
            "largest_object_bytes",
            Json::opt_uint(raw().max().map(|n| n as u64)),
        ),
        (
            "envelope_bytes",
            Json::uint((total - entities - codec) as u64),
        ),
        ("codec_bytes", Json::uint(codec as u64)),
        ("entity_bytes", Json::uint(entities as u64)),
        (
            "visible_links",
            Json::uint(batches.iter().map(|b| b.links as u64).sum()),
        ),
        (
            "reference_occurrences",
            Json::uint(batches.iter().map(|b| b.references as u64).sum()),
        ),
    ])
}

// Fixed name slots, then one logical length and tagged reference per slot.
// File slots are ordered parts. Never allocate from an on-wire count.
struct Index<const N: usize>(&'static str, &'static [u8]);
const ROOT: Index<3> = Index("root", b"album\0copy\0other\0");
const FOLDER: Index<1> = Index("folder", b"item\0");
const FILE: Index<2> = Index("file", b"");
const SIBLING: Index<1> = Index("sibling", b"");

impl<const N: usize> Index<N> {
    fn put(&self, batch: &mut Batch, entries: [&Entry; N]) -> Result<Entry, Error> {
        batch.put(self.0, self.1, &entries)
    }

    fn open(&self, reference: &ObjectRef, raw: &[u8]) -> Result<[Entry; N], Error> {
        let decoded = decode_object_for_ref(reference, raw, &BOUNDS, PUBLIC)?;
        let mut fields = schema(self.0)
            .fields(reference.cid(), decoded.entity_bytes())?
            .strip_prefix(self.1)
            .ok_or("unexpected fixture names")?;
        let mut entries = Vec::with_capacity(N);
        let mut remaining = BOUNDS.max_raw_object_bytes;
        for _ in 0..N {
            let (length, rest) = decode_uvarint(fields)?;
            let length = usize::try_from(length)?;
            remaining = remaining
                .checked_sub(length)
                .ok_or("oversized fixture index")?;
            let (child, rest) = decode_public_ref_prefix(rest)?;
            entries.push(Entry { length, child });
            fields = rest;
        }
        if !fields.is_empty() {
            return Err("trailing fixture fields".into());
        }
        decoded.verify_required_refs(entries.iter().map(|e| &e.child))?;
        entries
            .try_into()
            .map_err(|_| "incomplete fixture index".into())
    }
}

#[derive(PartialEq)]
pub struct Shared {
    pub batch: Batch,
    tail: Entry,
    sibling: Entry,
}

#[derive(PartialEq)]
pub struct Edition {
    pub root: ObjectRef,
    pub path: Batch,
}

impl Shared {
    pub fn import(head: &[u8]) -> Result<(Self, Edition), Error> {
        let mut batch = Batch::default();
        let tail = batch.put("data", TAIL, &[])?;
        let other = batch.put("data", OTHER, &[])?;
        let sibling = SIBLING.put(&mut batch, [&other])?;
        let shared = Self {
            batch,
            tail,
            sibling,
        };
        let first = shared.save(head)?;
        Ok((shared, first))
    }

    /// The editor supplies the replacement first part, not a fresh tree.
    pub fn save(&self, head: &[u8]) -> Result<Edition, Error> {
        let mut path = Batch::default();
        let data = path.put("data", head, &[])?;
        let file = FILE.put(&mut path, [&data, &self.tail])?;
        let folder = FOLDER.put(&mut path, [&file])?;
        let root = ROOT.put(&mut path, [&folder, &self.sibling, &self.sibling])?;
        Ok(Edition {
            root: root.child,
            path,
        })
    }
}

#[derive(Clone, Copy)]
pub enum Read {
    Whole,
    Range,
    Sibling,
}

pub trait Source {
    fn load(&mut self, cid: &Cid) -> impl Future<Output = Result<Arc<[u8]>, Error>> + Send;
}

impl Source for &Objects {
    async fn load(&mut self, cid: &Cid) -> Result<Arc<[u8]>, Error> {
        self.get(cid)
            .cloned()
            .ok_or_else(|| "missing retained object".into())
    }
}

/// Derive the path from verified objects, never from the expected inventory.
pub async fn read(
    root: &ObjectRef,
    query: Read,
    mut source: impl Source,
) -> Result<Vec<u8>, Error> {
    let raw = source.load(root.cid()).await?;
    let [album, copy, sibling] = ROOT.open(root, &raw)?;
    if copy != sibling {
        return Err("fixture alias disagrees with sibling".into());
    }
    let (file, parts) = match query {
        Read::Sibling => {
            let raw = source.load(sibling.child.cid()).await?;
            let parts = SIBLING.open(&sibling.child, &raw)?;
            (sibling, Vec::from(parts))
        }
        Read::Whole | Read::Range => {
            let raw = source.load(album.child.cid()).await?;
            let [file] = FOLDER.open(&album.child, &raw)?;
            if file.length != album.length {
                return Err("fixture folder length mismatch".into());
            }
            let raw = source.load(file.child.cid()).await?;
            let parts = FILE.open(&file.child, &raw)?;
            (file, Vec::from(parts))
        }
    };
    let range = match query {
        Read::Range => WINDOW,
        _ => 0..file.length,
    };
    if parts.iter().map(|p| p.length).sum::<usize>() != file.length || range.end > file.length {
        return Err("fixture file length mismatch".into());
    }
    let mut result = Vec::new();
    let mut offset = 0;
    for part in parts {
        let end = offset + part.length;
        if offset < range.end && end > range.start {
            let raw = source.load(part.child.cid()).await?;
            let decoded = decode_object_for_ref(&part.child, &raw, &BOUNDS, PUBLIC)?;
            decoded.verify_required_links([])?;
            let data = schema("data").fields(part.child.cid(), decoded.entity_bytes())?;
            if data.len() != part.length {
                return Err("fixture part length mismatch".into());
            }
            result.extend_from_slice(
                &data[range.start.saturating_sub(offset)..range.end.min(end) - offset],
            );
        }
        offset = end;
    }
    Ok(result)
}

pub struct Trial {
    files: [Vec<u8>; 3],
    pub shared: Shared,
    pub editions: [Edition; 3],
    pub objects: Objects,
}

impl Trial {
    pub fn new(size: usize) -> Result<Self, Error> {
        if !(WINDOW.end..=BOUNDS.max_raw_object_bytes - 256).contains(&size) {
            return Err("invalid content workload size".into());
        }
        let mut initial = vec![0; size];
        ChaCha20Rng::from_seed_u64(DATA_SEED)
            .derive_substream("dpc-3-content")
            .fill_bytes(&mut initial);
        initial.extend_from_slice(TAIL);
        let mut replace = initial.clone();
        replace[WINDOW.start] ^= 1;
        let mut insert = replace.clone();
        insert.insert(1, 0);
        let files = [initial, replace, insert];
        let [original, replaced, inserted] = files
            .each_ref()
            .map(|file| &file[..file.len() - TAIL.len()]);
        let (shared, first) = Shared::import(original)?;
        let editions = [first, shared.save(replaced)?, shared.save(inserted)?];
        let mut objects = Objects::new();
        for batch in std::iter::once(&shared.batch).chain(editions.iter().map(|e| &e.path)) {
            for (cid, raw) in &batch.objects {
                verify_and_decode_envelope(cid, raw, &BOUNDS, PUBLIC)?;
                if objects.insert(cid.clone(), raw.clone()).is_some() {
                    return Err("changed path reused an old object".into());
                }
            }
        }
        let trial = Self {
            files,
            shared,
            editions,
            objects,
        };
        trial.verify_retained(&trial.objects)?;
        Ok(trial)
    }

    pub fn head(&self, i: usize) -> &[u8] {
        &self.files[i][..self.files[i].len() - TAIL.len()]
    }

    pub fn useful_write_bytes(&self, i: usize) -> usize {
        if i == 0 {
            self.files[0].len() + OTHER.len()
        } else {
            1
        }
    }

    pub fn expected(&self, i: usize, query: Read) -> &[u8] {
        match query {
            Read::Whole => &self.files[i],
            Read::Range => &self.files[i][WINDOW],
            Read::Sibling => OTHER,
        }
    }

    pub fn local_read(&self, objects: &Objects, i: usize, query: Read) -> Result<Vec<u8>, Error> {
        ready(read(&self.editions[i].root, query, objects))
    }

    pub fn verify_retained(&self, objects: &Objects) -> Result<(), Error> {
        for i in 0..self.editions.len() {
            for query in [Read::Whole, Read::Range, Read::Sibling] {
                if self.local_read(objects, i, query)? != self.expected(i, query) {
                    return Err("incorrect retained content".into());
                }
            }
        }
        Ok(())
    }

    pub fn tail(&self) -> &Cid {
        self.shared.tail.child.cid()
    }

    pub fn inputs(&self) -> Json {
        object([
            ("fixture", Json::string("dpc-3-content-v1")),
            ("data_seed", Json::uint(DATA_SEED)),
            ("head_bytes", Json::uint(self.head(0).len() as u64)),
            ("tail_bytes", Json::uint(TAIL.len() as u64)),
            ("range_start", Json::uint(WINDOW.start as u64)),
            ("range_end", Json::uint(WINDOW.end as u64)),
            ("sibling_bytes", Json::uint(OTHER.len() as u64)),
            ("sibling_sha256", Json::string(sha256_hex(OTHER))),
            (
                "file_sha256",
                object(std::array::from_fn::<_, 3, _>(|i| {
                    (STAGES[i], Json::string(sha256_hex(&self.files[i])))
                })),
            ),
        ])
    }

    pub fn storage(&self) -> Json {
        let [initial, replace, insert] = self.editions.each_ref().map(|e| &e.path);
        let reused = &self.shared.batch;
        object([
            ("initial", inventory(&[initial, reused])),
            ("replace_written", inventory(&[replace])),
            ("insert_written", inventory(&[insert])),
            ("reused_each_edit", inventory(&[reused])),
            ("retained", inventory(&[initial, reused, replace, insert])),
        ])
    }
}
