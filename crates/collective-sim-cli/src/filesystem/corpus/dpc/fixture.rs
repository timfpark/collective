//! Keep the public history gate and the independent path oracle. Private
//! references are reusable only from the immediate authorized parent, not
//! from an earlier occurrence of the same plaintext (in particular an undo).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_fs::draft::directory::{DIRECTORY_V1, Directory};
use collective_fs::draft::file::{FILE_V1, File, FilePart};
use collective_fs::draft::{Decoder, EncodeEntity};
use collective_object::{Cid, ObjectRef};
use collective_runtime::ChaCha20Rng;

use super::super::compression::{self, Codec, storage};
use super::super::graph::{Graph, Objects, Profile};
use super::super::identity::Nodes;
use super::super::{
    Case, Checkpoint, Draw, Edit, Node, Op, Origin, Request, Source, Workload, combined, hash,
    ready, splice,
};
use super::codec::{Policy, metadata};
use super::{Json, Result, count, object};
use crate::filesystem::DRAFT;

pub(super) const ALBUM: &str = "photos/coast";
pub(super) const PHOTO: &str = "photos/coast/photo-000.jpg";
pub(super) const SIBLING: &str = "notes.txt";
pub(super) const FAMILY: &str = "family";
pub(super) const REVOKED: &str = "revoked-edit";

pub(super) struct Inputs {
    pub case: Case,
    pub w: Workload,
    pub fingerprint: Json,
    pub listings: Vec<usize>,
}

impl Inputs {
    pub fn new(tiny: bool, draw: Draw) -> Result<Self> {
        let case = Case::PersonalWeb { tiny };
        let (mut w, original) = compression::inputs_with(case, draw)?;
        let mixed = hash(&w.json(case))?;
        let album = w
            .checkpoints
            .iter()
            .position(|c| c.id == "album")
            .ok_or("missing album")?;
        let family = w.add(
            FAMILY,
            Origin::Change(
                album,
                Edit::Create(
                    SIBLING,
                    Source::Text("Private notes outside the album.\n", 1),
                ),
            ),
        )?;
        let edited = w.add(REVOKED, Origin::Change(family, splice(PHOTO, 1, 0, "!")))?;
        for target in [family, edited] {
            for (path, op) in [
                ("", Op::List(None)),
                ("photos", Op::List(None)),
                (ALBUM, Op::List(None)),
                (PHOTO, Op::Read),
                (SIBLING, Op::Read),
            ] {
                w.requests.push(Request {
                    target,
                    path: path.into(),
                    expected: w.checkpoints[target].image.answer(path, &op)?,
                    op,
                    fault: None,
                });
            }
        }
        let listings = w
            .requests
            .iter()
            .map(|r| {
                let parent = r.path.rsplit_once('/').map_or("", |(path, _)| path);
                w.requests
                    .iter()
                    .position(|p| {
                        r.target == p.target && p.path == parent && matches!(p.op, Op::List(None))
                    })
                    .ok_or("missing oracle for parent listing")
            })
            .collect::<std::result::Result<_, _>>()?;
        let fingerprint = object([
            ("personal_web_sha256", Json::string(original)),
            ("mixed_sha256", Json::string(mixed)),
            ("workload_sha256", Json::string(hash(&w.json(case))?)),
            ("data_seed", Json::uint(w.draw.data)),
            ("request_seed", Json::uint(w.draw.request)),
            ("requests", count(w.requests.len())),
        ]);
        Ok(Self {
            case,
            w,
            fingerprint,
            listings,
        })
    }

    pub fn public(&self, codec: Codec) -> Result<Vec<Option<Graph>>> {
        let control = ready(combined::replayed(
            self.case,
            Profile::Compression(codec),
            &self.w,
        ))?;
        if !control.report.passed || control.graphs.len() != self.w.checkpoints.len() {
            return Err("DPC-5 public history or writer replay failed".into());
        }
        for (checkpoint, graph) in self.w.checkpoints.iter().zip(&control.graphs) {
            if graph.is_none() != matches!(checkpoint.id, "album-257" | "video-overflow") {
                return Err("support differs from the flat control".into());
            }
            if codec == Codec::None
                && let Some(graph) = graph
            {
                storage::public_v1(checkpoint, graph)?;
            }
        }
        Ok(control.graphs)
    }
}

pub(super) fn parent(c: &Checkpoint) -> Option<usize> {
    match c.origin {
        Origin::Change(i, _) => Some(i),
        _ => None,
    }
}

pub(super) fn group(id: &str) -> &'static str {
    match id {
        "mixed" => "mixed",
        FAMILY | REVOKED => "access",
        "album" | "rename" | "undo-rename" | "media" | "music" | "video" => "dense",
        _ => "blog",
    }
}

pub(super) struct Frame {
    pub root: ObjectRef,
    pub refs: BTreeMap<Cid, ObjectRef>,
    pub useful: u64,
}

#[derive(Default)]
pub(super) struct Files {
    pub objects: Objects,
    pub frames: Vec<Option<Frame>>,
    pub body: BTreeMap<Cid, u64>,
    pub paths: Vec<Option<Vec<Cid>>>,
    pub useful_by_group: BTreeMap<&'static str, u64>,
    pub references: usize,
    pub compressed: usize,
    pub dense: usize,
}

impl Files {
    pub fn build(input: &Inputs, graphs: &[Option<Graph>], policy: Policy) -> Result<Self> {
        let mut files = Self::default();
        let mut rng = ChaCha20Rng::from_seed_u64(input.w.draw.data).derive_crypto_stream(&format!(
            "dpc-5/{}/{}/content",
            input.case.name(),
            policy.codec.name()
        ));
        let mut positions = BTreeSet::new();
        let mut grouped = BTreeSet::new();
        for (c, graph) in input.w.checkpoints.iter().zip(graphs) {
            let Some(g) = graph else {
                files.frames.push(None);
                continue;
            };
            let mut refs = BTreeMap::new();
            if let Some(i) = parent(c) {
                let prior = files.frames[i].as_ref().ok_or("unsupported parent")?;
                for cid in g.objects.keys() {
                    if let Some(reference) = prior.refs.get(cid) {
                        refs.insert(cid.clone(), reference.clone());
                    }
                }
            }
            let nodes = Nodes::read(g)?;
            let mut useful = 0;
            for (path, node) in c.image.entries() {
                if let Node::File(content) = node {
                    let position = (path.clone(), nodes.files[&path].clone());
                    if grouped.insert((group(c.id), position.clone())) {
                        *files.useful_by_group.entry(group(c.id)).or_default() +=
                            content.len() as u64;
                    }
                    if positions.insert(position) {
                        useful += content.len() as u64;
                    }
                }
            }
            for item in storage::items(c, g)? {
                if refs.contains_key(&item.cid) {
                    continue;
                }
                let leaf = policy.encode(item.leaf, &mut rng)?;
                if !policy.private
                    && (leaf.reference.cid() != &item.cid || leaf.raw != *g.objects[&item.cid])
                {
                    return Err("content differs from history-gated public writer".into());
                }
                if policy.content(&leaf.reference, &leaf.raw, item.leaf)? != item.leaf.bytes() {
                    return Err("lossy or misbound DPC-5 leaf".into());
                }
                if leaf.decision == "dense" {
                    let plain = Codec::None.encode(item.leaf)?.raw.len();
                    if leaf.raw.len() != plain + policy.overhead() {
                        return Err("skipped dense object changed size".into());
                    }
                    files.dense += 1;
                }
                files.compressed += usize::from(leaf.decision == "compressed");
                let cid = leaf.reference.cid().clone();
                files.body.insert(cid.clone(), leaf.body);
                files.objects.insert(cid, leaf.raw.into());
                refs.insert(item.cid, leaf.reference);
            }
            if policy.private {
                for (path, cid) in &nodes.files {
                    if refs.contains_key(cid) {
                        continue;
                    }
                    let parts = nodes.parts[path]
                        .iter()
                        .map(|p| FilePart {
                            child: refs[p.child.cid()].clone(),
                            length: p.length,
                        })
                        .collect();
                    let file = File::from_parts(parts)?;
                    let reference = files.write(&mut rng, policy, &file, &FILE_V1)?;
                    refs.insert(cid.clone(), reference);
                }
                // Reverse path order puts every child before its parent.
                for cid in nodes.directories.values().rev().chain([g.root.cid()]) {
                    if refs.contains_key(cid) {
                        continue;
                    }
                    let dir =
                        Directory::decode(&ObjectRef::public(cid.clone()), &g.objects[cid], DRAFT)?;
                    let mut entries = dir.entries().to_vec();
                    for entry in &mut entries {
                        entry.child = refs[entry.child.cid()].clone();
                    }
                    let reference =
                        files.write(&mut rng, policy, &Directory::new(entries)?, &DIRECTORY_V1)?;
                    refs.insert(cid.clone(), reference);
                }
            } else {
                for (cid, raw) in &g.objects {
                    refs.insert(cid.clone(), ObjectRef::public(cid.clone()));
                    files.objects.insert(cid.clone(), Arc::clone(raw));
                }
            }
            let root = refs.get(g.root.cid()).ok_or("missing root")?.clone();
            if refs.len() != g.objects.len() || root.is_keyed() != policy.private {
                return Err("changed layout or root protection".into());
            }
            if let Some(i) = c.same_as {
                let prior = files.frames[i]
                    .as_ref()
                    .ok_or("missing alternate history")?;
                if (root.cid() == prior.root.cid()) == policy.private {
                    return Err("unexpected same-policy citation identity".into());
                }
            }
            files.frames.push(Some(Frame { root, refs, useful }));
        }
        for r in &input.w.requests {
            let path = if let Some(g) = &graphs[r.target] {
                let frame = files.frames[r.target]
                    .as_ref()
                    .ok_or("missing request frame")?;
                Some(
                    r.planned_lookups(g)?
                        .iter()
                        .map(|cid| frame.refs[cid].cid().clone())
                        .collect(),
                )
            } else {
                None
            };
            files.paths.push(path);
        }
        Ok(files)
    }

    fn write<T: EncodeEntity + PartialEq>(
        &mut self,
        rng: &mut ChaCha20Rng,
        policy: Policy,
        entity: &T,
        decoder: &Decoder<T>,
    ) -> Result<ObjectRef> {
        let (reference, raw) = metadata(rng, entity)?;
        if policy.decode(&reference, &raw, decoder)? != *entity {
            return Err("private metadata round trip failed".into());
        }
        self.references += entity.required_refs().count();
        self.objects.insert(reference.cid().clone(), raw.into());
        Ok(reference)
    }
}
