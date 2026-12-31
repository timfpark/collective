//! Price complete reachable maps, not a sum of compression ratios. The
//! hypothetical forced encodes are diagnostics outside the adaptive writer.

use std::collections::{BTreeMap, BTreeSet};

use collective_fs::draft::EncodeEntity;
use collective_fs::draft::directory::{Directory, DirectoryEntry, EntryKind};
use collective_fs::draft::file::{Data, File, FilePart, MAX_INLINE_BYTES};
use collective_object::{
    Cid, CompressionCodec, FormatPolicy, ObjectBounds, ObjectRef, Schema, WriteEncryption,
    canonical_links_from_refs, decode_object, encode_object,
};

use super::super::directories::history::assemble;
use super::super::graph::Graph;
use super::super::identity::Nodes;
use super::super::logical::Content;
use super::super::{Checkpoint, Image, Node};
use super::codec::{BOUNDS, LEAF_HEADER, SIZE};
use super::{Codec, Error, Json, Leaf, MIB, Objects, Workload, object};
use crate::scorecard::RatioPair;

// The simulator's MemoryLocalStore accepts draft CIDs only. Independently
// price public-object-v1 from the logical rows in a test-only namespace.
// Never import a draft object, reuse its identifiers or compare root CIDs.
pub(in crate::filesystem::corpus) fn public_v1(
    c: &Checkpoint,
    graph: &Graph,
) -> Result<u64, Error> {
    fn write(store: &mut Objects, value: impl EncodeEntity) -> Result<ObjectRef, Error> {
        let mut entity = Vec::new();
        Schema {
            namespace_uuid: 0xb5611c9e_7567_41eb_a198_bf3c3713a676_u128.to_be_bytes(),
            ..value.schema()
        }
        .encode_prefix(&mut entity)?;
        value.encode_fields(&mut entity)?;
        let links = canonical_links_from_refs(value.required_refs());
        let (cid, raw) = encode_object(
            &links,
            &entity,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &ObjectBounds::PUBLIC_V1,
            FormatPolicy::DurableOnly,
        )?
        .into_parts();
        let checked = decode_object(
            &cid,
            &raw,
            None,
            &ObjectBounds::PUBLIC_V1,
            FormatPolicy::DurableOnly,
        )?;
        checked.verify_required_refs(value.required_refs())?;
        if checked.entity_bytes() != entity {
            return Err("public-v1 reference round trip failed".into());
        }
        store.entry(cid.clone()).or_insert_with(|| raw.into());
        Ok(ObjectRef::public(cid))
    }
    let mut store = Objects::new();
    assemble(
        &mut store,
        c.image.entries(),
        false,
        |store, name, node| {
            let Node::File(content) = node else {
                return Err("expected file".into());
            };
            let file = if content.len() <= MAX_INLINE_BYTES {
                File::inline(&content.range(0..content.len()))?
            } else {
                let mut parts = Vec::new();
                for start in (0..content.len()).step_by(MIB) {
                    let bytes = content.range(start..(start + MIB).min(content.len()));
                    parts.push(FilePart {
                        length: bytes.len() as u64,
                        child: write(store, Data::new(&bytes)?)?,
                    });
                }
                File::from_parts(parts)?
            };
            Ok(DirectoryEntry {
                name,
                kind: EntryKind::File,
                child: write(store, file)?,
            })
        },
        |store, entries| write(store, Directory::new(entries)?),
    )?;
    let sizes = |objects: &Objects| {
        let mut lengths: Vec<_> = objects.values().map(|raw| raw.len() as u64).collect();
        lengths.sort_unstable();
        lengths
    };
    let lengths = sizes(&store);
    if lengths != sizes(&graph.objects) {
        return Err("uncompressed framing differs from public-v1 costs".into());
    }
    Ok(lengths.iter().sum())
}

pub(in crate::filesystem::corpus) struct Item<'a> {
    pub path: &'a str,
    pub cid: Cid,
    pub leaf: Leaf<'a>,
}

/// Match each logical occurrence to its actual stored object. Check cuts
/// independently of the writer, including short final parts.
pub(in crate::filesystem::corpus) fn items<'a>(
    c: &'a Checkpoint,
    graph: &Graph,
) -> Result<Vec<Item<'a>>, Error> {
    let Image::Tree(rows) = &c.image else {
        return Err("expected personal web files".into());
    };
    let nodes = Nodes::read(graph)?;
    let mut items = Vec::new();
    for (path, node) in rows {
        let Node::File(content) = node else { continue };
        let Content::Bytes(bytes) = content else {
            return Err("capacity probe reached writer".into());
        };
        let parts = nodes.parts.get(path).ok_or("missing file")?;
        if bytes.len() <= MAX_INLINE_BYTES && parts.is_empty() {
            items.push(Item {
                path,
                cid: nodes.files[path].clone(),
                leaf: Leaf::Inline(bytes),
            });
        } else {
            if bytes.len() <= MAX_INLINE_BYTES || bytes.len().div_ceil(MIB) != parts.len() {
                return Err("file representation changed".into());
            }
            for (part, bytes) in parts.iter().zip(bytes.chunks(MIB)) {
                if part.length != bytes.len() as u64 {
                    return Err("fixed file boundary changed".into());
                }
                items.push(Item {
                    path,
                    cid: part.child.cid().clone(),
                    leaf: Leaf::Data(bytes),
                });
            }
        }
    }
    Ok(items)
}

struct Probe {
    decision: &'static str,
    attempted: Option<u64>,
    forced: Option<u64>,
    original: u64,
    body: u64,
}

impl Probe {
    fn check(codec: Codec, item: &Item<'_>, raw: &[u8]) -> Result<Self, Error> {
        let leaf = item.leaf;
        let encoded = codec.encode(leaf)?;
        let input = leaf.serialize()?;
        let original = (LEAF_HEADER + input.len()) as u64;
        if encoded.raw != raw || raw.len() as u64 > original {
            return Err("non-reproducible or expanded content object".into());
        }
        let forced = if codec == Codec::None {
            None
        } else {
            let frame = codec.compress(&input)?;
            if codec.expand(&frame, input.len())? != input {
                return Err("forced compression failed exact round trip".into());
            }
            Some((LEAF_HEADER + SIZE + frame.len()) as u64)
        };
        Ok(Self {
            decision: encoded.decision,
            attempted: encoded.attempted_bytes.map(|n| n as u64),
            forced,
            original,
            body: codec.stored_body(&item.cid, raw, leaf.bytes().len() as u64)?,
        })
    }
}

pub(super) fn measure(w: &Workload, codec: Codec, graphs: &[Option<Graph>]) -> Result<Json, Error> {
    if graphs.len() != w.checkpoints.len() {
        return Err("missing compression checkpoints".into());
    }
    let mut retained = BTreeSet::new();
    let mut probes = BTreeMap::new();
    let mut bytes = 0;
    let mut rows = Vec::new();
    for (c, graph) in w.checkpoints.iter().zip(graphs) {
        let Some(graph) = graph else {
            rows.push(object([
                ("id", Json::string(c.id)),
                ("status", Json::string("unsupported")),
            ]));
            continue;
        };
        let mut stored = 0;
        let before = bytes;
        for (cid, raw) in &graph.objects {
            if raw.len() > BOUNDS.max_raw_object_bytes {
                return Err("object exceeds trial budget".into());
            }
            stored += raw.len() as u64;
            if retained.insert(cid) {
                bytes += raw.len() as u64;
            }
        }
        let mut unique = BTreeSet::new();
        let (mut body, mut duplicate_bytes, mut expanded, mut expansion) = (0, 0, 0, 0);
        let mut leaves = Vec::new();
        for item in items(c, graph)? {
            let raw = &graph.objects[&item.cid];
            if !unique.insert(item.cid.clone()) {
                duplicate_bytes += raw.len() as u64;
                continue;
            }
            let probe = match probes.entry(item.cid.clone()) {
                std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::btree_map::Entry::Vacant(e) => {
                    e.insert(Probe::check(codec, &item, raw)?)
                }
            };
            body += probe.body;
            if let Some(trial) = probe.forced
                && trial > probe.original
            {
                expanded += 1;
                expansion += trial - probe.original;
            }
            leaves.push(object([
                ("path", Json::string(item.path)),
                ("cid", Json::string(item.cid.to_text())),
                ("decision", Json::string(probe.decision)),
                ("content_bytes", Json::uint(item.leaf.bytes().len() as u64)),
                ("identity_bytes", Json::uint(probe.original)),
                ("attempted_bytes", Json::opt_uint(probe.attempted)),
                ("forced_bytes", Json::opt_uint(probe.forced)),
                ("stored_bytes", Json::uint(raw.len() as u64)),
                ("framing_bytes", Json::uint(raw.len() as u64 - probe.body)),
            ]));
        }
        let reference = (codec == Codec::None)
            .then(|| public_v1(c, graph))
            .transpose()?;
        let useful = c.inventory.bytes;
        rows.push(object([
            ("id", Json::string(c.id)),
            ("status", Json::string("verified")),
            ("stored_bytes", Json::uint(stored)),
            ("public_v1_reference_bytes", Json::opt_uint(reference)),
            ("useful_bytes", Json::uint(useful)),
            (
                "stored_bytes_per_useful_byte",
                Json::opt_float(RatioPair::new(stored, useful).as_f64()),
            ),
            ("metadata_and_framing_bytes", Json::uint(stored - body)),
            ("duplicate_content_bytes_saved", Json::uint(duplicate_bytes)),
            ("new_retained_bytes", Json::uint(bytes - before)),
            ("retained_history_bytes", Json::uint(bytes)),
            ("forced_expanded_objects", Json::uint(expanded)),
            ("forced_expansion_bytes", Json::uint(expansion)),
            ("unique_content", Json::Array(leaves)),
        ]));
    }
    if bytes > super::super::PUBLISHER_BUDGET {
        return Err("retained history exceeds publisher budget".into());
    }
    Ok(object([
        ("retained_objects", Json::uint(retained.len() as u64)),
        ("retained_history_bytes", Json::uint(bytes)),
        ("checkpoints", Json::Array(rows)),
    ]))
}
