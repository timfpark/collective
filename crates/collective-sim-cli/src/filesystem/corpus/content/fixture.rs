//! One in-memory application fixture for every arm, not a filesystem format.
//! Two names share the untouched file.

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_host::GetObjectRequest;
use collective_object::{
    Cid, FormatPolicy, ObjectBounds, ObjectKey, ObjectRef, PayloadCodecHeader, Schema,
    canonical_links_from_refs, decode_uvarint, encode_object_ref_into, encode_uvarint,
    uvarint_encoded_len, verify_and_decode_envelope,
};
use collective_runtime::{ChaCha20Rng, DeterministicRng};
use zeroize::Zeroizing;

use super::super::{DATA_SEED, graph::Objects, ready};
use super::codec::{Arm, Suite, TAG_BYTES, Writer};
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
        writer: &mut Writer,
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
            writer.arm.validate_child(&entry.child)?;
            encode_uvarint(entry.length as u64, &mut entity);
            encode_object_ref_into(&entry.child, &mut entity);
            length += entry.length;
        }
        let links = canonical_links_from_refs(children.iter().map(|e| &e.child));
        let link_count = links.len();
        let entity_len = entity.len();
        let (child, raw) = writer.encode(links, entity)?;
        if self
            .objects
            .insert(child.cid().clone(), raw.into())
            .is_some()
        {
            return Err("unexpected duplicate object in write batch".into());
        }
        self.references += children.len();
        self.links += link_count;
        self.entity_bytes += entity_len;
        Ok(Entry { length, child })
    }
}

fn inventory(arm: Arm, batches: &[&Batch]) -> Result<Json, Error> {
    let raw = || {
        batches
            .iter()
            .flat_map(|b| b.objects.values())
            .map(|b| b.len())
    };
    let total = raw().sum::<usize>();
    let entities = batches.iter().map(|b| b.entity_bytes).sum::<usize>();
    let references = batches.iter().map(|b| b.references).sum::<usize>();
    let count = raw().count();
    let codec = count * PayloadCodecHeader::WIRE_LEN;
    let mut fields = BTreeMap::from([
        ("objects", count),
        ("raw_bytes", total),
        (
            "largest_object_bytes",
            raw().max().ok_or("empty content inventory")?,
        ),
        ("codec_bytes", codec),
        ("entity_bytes", entities),
        ("visible_links", batches.iter().map(|b| b.links).sum()),
        ("reference_occurrences", references),
    ]);
    let mut framing = codec;
    if let Arm::Private(suite) = arm {
        let keys = ObjectKey::RECOMMENDED_LEN;
        let nonces = count * suite.nonce_bytes();
        let tags = count * TAG_BYTES;
        // CTX replaces the underlying tag with one authenticating commitment.
        let commitment = if suite == Suite::OrionCtx { tags } else { 0 };
        fields.extend([
            ("reference_key_bytes", references * keys),
            (
                "key_length_bytes",
                references * uvarint_encoded_len(keys as u64),
            ),
            ("nonce_bytes", nonces),
            ("authentication_tag_bytes", tags - commitment),
            ("commitment_tag_bytes", commitment),
        ]);
        framing += nonces + tags;
    }
    let envelope = total
        .checked_sub(entities + framing)
        .ok_or("inconsistent content framing")?;
    fields.insert("envelope_bytes", envelope);
    Ok(Json::Object(
        fields
            .into_iter()
            .map(|(k, v)| (k.to_owned(), Json::uint(v as u64)))
            .collect(),
    ))
}

// Fixed name slots, then one logical length and tagged reference per slot.
// File slots are ordered parts. Never allocate from an on-wire count.
struct Index<const N: usize>(&'static str, &'static [u8]);
const ROOT: Index<3> = Index("root", b"album\0copy\0other\0");
const FOLDER: Index<1> = Index("folder", b"item\0");
const FILE: Index<2> = Index("file", b"");
const SIBLING: Index<1> = Index("sibling", b"");

impl<const N: usize> Index<N> {
    fn put(
        &self,
        writer: &mut Writer,
        batch: &mut Batch,
        entries: [&Entry; N],
    ) -> Result<Entry, Error> {
        batch.put(writer, self.0, self.1, &entries)
    }

    fn open(&self, arm: Arm, reference: &ObjectRef, raw: &[u8]) -> Result<[Entry; N], Error> {
        let decoded = arm.open(reference, raw)?;
        let (envelope, entity) = decoded.parts();
        let mut fields = schema(self.0)
            .fields(reference.cid(), entity)?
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
            let (child, rest) = arm.child(rest)?;
            entries.push(Entry { length, child });
            fields = rest;
        }
        if !fields.is_empty() {
            return Err("trailing fixture fields".into());
        }
        envelope.verify_required_refs(entries.iter().map(|e| &e.child))?;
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
    pub fn import(writer: &mut Writer, head: &[u8]) -> Result<(Self, Edition), Error> {
        let mut batch = Batch::default();
        let tail = batch.put(writer, "data", TAIL, &[])?;
        let other = batch.put(writer, "data", OTHER, &[])?;
        let sibling = SIBLING.put(writer, &mut batch, [&other])?;
        let shared = Self {
            batch,
            tail,
            sibling,
        };
        let first = shared.save(writer, head)?;
        Ok((shared, first))
    }

    /// The editor supplies the replacement first part, not a fresh tree.
    pub fn save(&self, writer: &mut Writer, head: &[u8]) -> Result<Edition, Error> {
        let mut path = Batch::default();
        let data = path.put(writer, "data", head, &[])?;
        let file = FILE.put(writer, &mut path, [&data, &self.tail])?;
        let folder = FOLDER.put(writer, &mut path, [&file])?;
        let root = ROOT.put(writer, &mut path, [&folder, &self.sibling, &self.sibling])?;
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
    arm: Arm,
    root: &ObjectRef,
    query: Read,
    mut source: impl Source,
) -> Result<Vec<u8>, Error> {
    let raw = source.load(root.cid()).await?;
    let [album, copy, sibling] = ROOT.open(arm, root, &raw)?;
    if copy != sibling {
        return Err("fixture alias disagrees with sibling".into());
    }
    let (file, parts) = match query {
        Read::Sibling => {
            let raw = source.load(sibling.child.cid()).await?;
            let parts = SIBLING.open(arm, &sibling.child, &raw)?;
            (sibling, Vec::from(parts))
        }
        Read::Whole | Read::Range => {
            let raw = source.load(album.child.cid()).await?;
            let [file] = FOLDER.open(arm, &album.child, &raw)?;
            if file.length != album.length {
                return Err("fixture folder length mismatch".into());
            }
            let raw = source.load(file.child.cid()).await?;
            let parts = FILE.open(arm, &file.child, &raw)?;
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
            let decoded = arm.open(&part.child, &raw)?;
            let (envelope, entity) = decoded.parts();
            envelope.verify_required_links([])?;
            let data = schema("data").fields(part.child.cid(), entity)?;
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

pub struct Workload {
    files: [Vec<u8>; 3],
}

impl Workload {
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
        Ok(Self {
            files: [initial, replace, insert],
        })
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
}

pub struct Trial {
    pub arm: Arm,
    pub workload: Arc<Workload>,
    pub shared: Shared,
    pub editions: [Edition; 3],
    pub objects: Objects,
}

impl Trial {
    pub fn new(arm: Arm, workload: Arc<Workload>) -> Result<Self, Error> {
        let mut writer = Writer::new(arm, workload.head(0).len(), "retained");
        let (shared, first) = Shared::import(&mut writer, workload.head(0))?;
        let editions = [
            first,
            shared.save(&mut writer, workload.head(1))?,
            shared.save(&mut writer, workload.head(2))?,
        ];
        let mut objects = Objects::new();
        for batch in std::iter::once(&shared.batch).chain(editions.iter().map(|e| &e.path)) {
            for (cid, raw) in &batch.objects {
                verify_and_decode_envelope(cid, raw, &BOUNDS, arm.policy())?;
                if objects.insert(cid.clone(), raw.clone()).is_some() {
                    return Err("changed path reused an old object".into());
                }
            }
        }
        let trial = Self {
            arm,
            workload,
            shared,
            editions,
            objects,
        };
        trial.verify_retained(&trial.objects)?;
        Ok(trial)
    }

    pub fn local_read(&self, objects: &Objects, i: usize, query: Read) -> Result<Vec<u8>, Error> {
        ready(read(self.arm, &self.editions[i].root, query, objects))
    }

    fn verify_edition(&self, i: usize, root: &ObjectRef, objects: &Objects) -> Result<(), Error> {
        for query in [Read::Whole, Read::Range, Read::Sibling] {
            if ready(read(self.arm, root, query, objects))? != self.workload.expected(i, query) {
                return Err("incorrect retained content".into());
            }
        }
        Ok(())
    }

    pub fn verify_retained(&self, objects: &Objects) -> Result<(), Error> {
        for (i, edition) in self.editions.iter().enumerate() {
            self.verify_edition(i, &edition.root, objects)?;
        }
        Ok(())
    }

    /// A timed private write draws new keys. Read its actual outputs instead
    /// of requiring randomized ciphertext to equal the retained fixture.
    pub fn verify_write(&self, i: usize, shared: &Shared, saved: &Edition) -> Result<(), Error> {
        if self.arm == Arm::PublicV1 {
            if shared != &self.shared || saved != &self.editions[i] {
                return Err("public write disagrees with control".into());
            }
            return Ok(());
        }
        let mut objects = shared.batch.objects.clone();
        objects.extend(saved.path.objects.clone());
        self.verify_edition(i, &saved.root, &objects)
    }

    /// Recover the capabilities from authenticated indexes, not a writer log.
    /// Only the driver sees them. The network checks the exact request set
    /// and byte-for-byte equality of the helper's union with this inventory.
    pub fn audit_private(&self) -> Result<Json, Error> {
        let raw = |r: &ObjectRef| {
            self.objects
                .get(r.cid())
                .map(AsRef::as_ref)
                .ok_or("missing private index")
        };
        let mut keys = BTreeMap::new();
        for edition in &self.editions {
            let root = &edition.root;
            let [album, copy, sibling] = ROOT.open(self.arm, root, raw(root)?)?;
            let [file] = FOLDER.open(self.arm, &album.child, raw(&album.child)?)?;
            let [head, tail] = FILE.open(self.arm, &file.child, raw(&file.child)?)?;
            let [other] = SIBLING.open(self.arm, &sibling.child, raw(&sibling.child)?)?;
            if sibling != self.shared.sibling || copy != sibling || tail != self.shared.tail {
                return Err("unchanged object or key was not reused".into());
            }
            for r in [
                root,
                &album.child,
                &file.child,
                &head.child,
                &tail.child,
                &sibling.child,
                &other.child,
            ] {
                let key = r.key().ok_or("unkeyed private object")?;
                if let Some(previous) = keys.get(r.cid()) {
                    if previous != key {
                        return Err("inconsistent key for shared object".into());
                    }
                } else {
                    if keys.values().any(|previous| previous == key) {
                        return Err("object key reused on a new object".into());
                    }
                    keys.insert(r.cid().clone(), key.clone());
                }
            }
        }
        if keys.keys().ne(self.objects.keys()) {
            return Err("private key audit did not cover the retained graph".into());
        }
        let leaks = |bytes: &[u8]| {
            keys.values()
                .any(|key| bytes.windows(key.len()).any(|w| w == key.as_bytes()))
        };
        for (cid, bytes) in &self.objects {
            let request = GetObjectRequest::new(cid.clone()).encode();
            if leaks(&request) || leaks(bytes) {
                return Err("private object key visible to host".into());
            }
        }
        let mut control = Zeroizing::new(b"synthetic leak".to_vec());
        control.extend_from_slice(keys.values().next().ok_or("empty key audit")?.as_bytes());
        if !leaks(&control) {
            return Err("missed deliberate key leak".into());
        }
        Ok(object([
            ("distinct_object_keys", Json::uint(keys.len() as u64)),
            ("editions_verified", Json::uint(self.editions.len() as u64)),
            ("host_key_leaks", Json::uint(0)),
            ("synthetic_leak_detected", Json::Bool(true)),
        ]))
    }

    pub fn tail(&self) -> &Cid {
        self.shared.tail.child.cid()
    }

    pub fn storage(&self) -> Result<Json, Error> {
        let [initial, replace, insert] = self.editions.each_ref().map(|e| &e.path);
        let reused = &self.shared.batch;
        Ok(object([
            ("initial", inventory(self.arm, &[initial, reused])?),
            ("replace_written", inventory(self.arm, &[replace])?),
            ("insert_written", inventory(self.arm, &[insert])?),
            ("reused_each_edit", inventory(self.arm, &[reused])?),
            (
                "retained",
                inventory(self.arm, &[initial, reused, replace, insert])?,
            ),
        ]))
    }
}
