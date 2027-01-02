//! Reuse the sizing, file tree and catalog editors. Only the first four
//! checkpoints go on the wire. Other histories are mandatory identity
//! witnesses, not extra objects at the publisher or free remote copies.

use std::collections::BTreeMap;

use collective_fs::draft::catalog::Layout;
use collective_fs::draft::directory::EntryKind;
use collective_fs::draft::file::{File, FileSchema};
use collective_fs::draft::file_index::Grouping;
use collective_object::{Cid, ObjectRef};

use super::{Error, Factor, Json, object};
use crate::filesystem::DRAFT;
use crate::filesystem::corpus::chunks::{Algorithm, Policy};
use crate::filesystem::corpus::directories::history::{self, Change, History};
use crate::filesystem::corpus::flat::Control;
use crate::filesystem::corpus::graph::{Graph, Objects, Profile};
use crate::filesystem::corpus::logical::split;
use crate::filesystem::corpus::{
    Answer, Case, DATA_SEED, Edit, Image, Inventory, MIB, Op, Origin, PATCH, SCAN, Source, WINDOW,
    Workload, identity, sizes, trees,
};

#[derive(Clone, Copy)]
pub(super) enum Reader {
    Files(Profile),
    Directory(Layout),
}

impl Reader {
    fn policy(self) -> String {
        match self {
            Self::Files(profile) => profile.id(),
            Self::Directory(layout) => history::policy(layout),
        }
    }
}

#[derive(Clone)]
pub(super) struct Probe {
    pub path: &'static str,
    pub op: Op,
    pub expected: Answer,
}

pub(super) struct Step {
    pub id: &'static str,
    pub probes: Vec<Probe>,
    edit: Option<Edit>,
    inventory: Inventory,
}

impl Step {
    fn new(
        id: &'static str,
        image: &Image,
        edit: Option<Edit>,
        questions: Vec<(&'static str, Op)>,
    ) -> Result<Self, Error> {
        let mut probes = Vec::new();
        for (path, op) in questions {
            let expected = image.answer(path, &op)?;
            probes.push(Probe { path, op, expected });
        }
        Ok(Self {
            id,
            probes,
            edit,
            inventory: image.inventory(),
        })
    }

    fn json(&self, prior_bytes: u64) -> Json {
        let written = match self.edit {
            None | Some(Edit::Create(..)) => self.inventory.bytes - prior_bytes,
            Some(Edit::Splice { insert, copies, .. }) => (insert.len() * copies) as u64,
            Some(Edit::Remove(_) | Edit::Rename(..)) => 0,
        };
        let reads = self.probes.iter().map(|probe| {
            object([
                ("path", Json::string(probe.path)),
                ("op", probe.op.json()),
                ("expected", probe.expected.json()),
            ])
        });
        object([
            ("id", Json::string(self.id)),
            ("edit", self.edit.map_or(Json::Null, Edit::json)),
            ("logical_bytes_written", Json::uint(written)),
            (
                "logical_bytes_removed",
                Json::uint(prior_bytes + written - self.inventory.bytes),
            ),
            ("logical_content_bytes", Json::uint(self.inventory.bytes)),
            ("logical_sha256", Json::string(&self.inventory.sha256)),
            ("entries", Json::uint(self.inventory.entries as u64)),
            ("reads", Json::Array(reads.collect())),
        ])
    }
}

pub(super) struct Snapshot {
    pub root: ObjectRef,
    pub objects: Objects,
    delta: Json,
}

pub(super) struct Publication {
    pub reader: Reader,
    pub snapshots: Vec<Snapshot>,
    history: Json,
}

enum Role {
    Data(u64),
    File(usize),
    FileIndex,
    Directory,
}

impl Publication {
    /// Charge each newly reachable CID once against the immediate parent.
    /// Inline data belongs to its file object, but not to its metadata cost.
    fn push<P>(&mut self, graph: Graph<P>, roles: BTreeMap<Cid, Role>) -> Result<(), Error> {
        let previous = self.snapshots.last();
        let mut changed = 0;
        let mut data_objects = 0;
        let mut raw_data = 0;
        let mut content = 0;
        let mut inline = 0;
        let mut files = 0;
        let mut interiors = 0;
        let mut directories = 0;
        for (cid, raw) in &graph.objects {
            if previous.is_some_and(|old| old.objects.contains_key(cid)) {
                continue;
            }
            changed += 1;
            let bytes = raw.len() as u64;
            match roles.get(cid).ok_or("unclassified filesystem object")? {
                Role::Data(length) => {
                    data_objects += 1;
                    raw_data += bytes;
                    content += length;
                }
                Role::File(length) => {
                    inline += *length as u64;
                    files += bytes - *length as u64;
                }
                Role::FileIndex => interiors += bytes,
                Role::Directory => directories += bytes,
            }
        }
        if changed == 0 {
            return Err("empty filesystem change".into());
        }
        let delta = object([
            ("root_cid", Json::string(graph.root.cid().to_text())),
            ("reachable_sha256", Json::string(graph.digest())),
            ("objects_changed", Json::uint(changed)),
            (
                "new_object_bytes",
                Json::uint(raw_data + inline + files + interiors + directories),
            ),
            ("new_unique_data_objects", Json::uint(data_objects)),
            ("new_unique_data_bytes", Json::uint(raw_data)),
            ("new_unique_content_bytes", Json::uint(content + inline)),
            ("new_inline_bytes", Json::uint(inline)),
            ("new_file_metadata_bytes", Json::uint(files + interiors)),
            ("new_file_interior_bytes", Json::uint(interiors)),
            ("new_directory_metadata_bytes", Json::uint(directories)),
        ]);
        self.snapshots.push(Snapshot {
            root: graph.root,
            objects: graph.objects,
            delta,
        });
        Ok(())
    }

    pub fn json(&self) -> Json {
        object([
            ("policy", Json::string(self.reader.policy())),
            ("history_independent", Json::Bool(true)),
            ("history", self.history.clone()),
            (
                "editions",
                Json::Array(self.snapshots.iter().map(|s| s.delta.clone()).collect()),
            ),
        ])
    }
}

pub(super) struct Fixture {
    generator: Json,
    pub steps: Vec<Step>,
    pub arms: [Publication; 2],
}

impl Fixture {
    pub fn workload(&self) -> Json {
        let mut prior = 0;
        let checkpoints = self.steps.iter().map(|step| {
            let row = step.json(prior);
            prior = step.inventory.bytes;
            row
        });
        object([
            ("version", Json::string("public-archive-shards-v1")),
            ("generator", self.generator.clone()),
            ("checkpoints", Json::Array(checkpoints.collect())),
        ])
    }
}

fn file_roles(graph: &Graph) -> Result<BTreeMap<Cid, Role>, Error> {
    let mut roles = BTreeMap::new();
    let mut pending = vec![graph.root.clone()];
    while let Some(dir) = pending.pop() {
        roles.insert(dir.cid().clone(), Role::Directory);
        for entry in graph.directory(&dir)?.entries() {
            if entry.kind == EntryKind::Directory {
                pending.push(entry.child.clone());
                continue;
            }
            let file = graph.file_layout(&entry.child)?;
            roles.insert(entry.child.cid().clone(), Role::File(file.inline_bytes));
            for index in file.levels.into_iter().flatten() {
                roles.insert(index.child.cid().clone(), Role::FileIndex);
            }
            for part in file.parts {
                roles.insert(part.child.cid().clone(), Role::Data(part.length));
            }
        }
    }
    Ok(roles)
}

fn accept_files(control: Control, count: usize) -> Result<Publication, Error> {
    if !control.report.passed {
        return Err(control.report.summary.into());
    }
    let mut graphs = control
        .graphs
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or("unsupported paired file checkpoint")?;
    let alternate = graphs.pop().ok_or("missing alternate file history")?;
    let last = graphs.last().ok_or("missing final file history")?;
    if graphs.len() != count || identity::exact(last, &alternate)? != (true, true) {
        return Err("alternate splice changed the reachable public edition".into());
    }
    let mut publication = Publication {
        reader: Reader::Files(last.profile),
        history: control
            .report
            .json
            .as_object()
            .and_then(|fields| fields.get("comparisons"))
            .ok_or("missing history evidence")?
            .clone(),
        snapshots: Vec::new(),
    };
    for graph in graphs {
        let roles = file_roles(&graph)?;
        publication.push(graph, roles)?;
    }
    Ok(publication)
}

async fn files(factor: Factor) -> Result<Fixture, Error> {
    let (case, path, source, unit, patch) = match factor {
        Factor::FileIndex => (
            Case::Trees,
            "shelf/scan.bin",
            Source::Binary(255 * trees::LEAF_BYTES),
            trees::LEAF_BYTES,
            "X",
        ),
        Factor::InlineCutoff => (Case::Sizes, SCAN, Source::Fill(b'p', 4096), 64, PATCH),
        _ => (Case::Sizes, SCAN, Source::Binary(8 * MIB), 64, PATCH),
    };
    let mut w = Workload::default();
    let mut rows = vec![(path, source)];
    if case == Case::Sizes {
        rows.extend([
            ("sibling.txt", Source::Text("another page", 1)),
            ("index", Source::Directory),
        ]);
    }
    let splice = |at, remove, insert| Edit::Splice {
        path,
        offset: at * unit,
        remove: remove * unit,
        insert: patch,
        copies: insert * (unit / patch.len()),
    };
    let direct = splice(1, 1, 3);
    let generator = object([
        ("corpus_case", Json::string(case.name())),
        ("data_seed", Json::uint(DATA_SEED)),
        ("alternate_from_original", Json::Array(vec![direct.json()])),
        (
            "import",
            Json::Array(rows.iter().map(|(p, s)| s.json(p)).collect()),
        ),
    ]);
    let base = w.add("original", Origin::Import(rows))?;
    let overwrite = w.add("overwrite", Origin::Change(base, splice(1, 1, 1)))?;
    let insert = w.add("early-insert", Origin::Change(overwrite, splice(1, 0, 1)))?;
    let repeated = w.add("repeat", Origin::Change(insert, splice(2, 0, 1)))?;
    let alternate = w.add("single-splice", Origin::Change(base, direct))?;
    if w.checkpoints[alternate].same_as != Some(repeated) {
        return Err("file histories do not reach the same logical image".into());
    }
    w.schedule(case)?;
    let mut steps = Vec::new();
    for c in &w.checkpoints[..alternate] {
        let edit = match c.origin {
            Origin::Change(_, edit) => Some(edit),
            _ => None,
        };
        let op = match factor {
            Factor::InlineCutoff => Op::Read,
            Factor::FileIndex => Op::Range(2 * unit - 32..2 * unit - 32 + WINDOW, "splice"),
            _ => Op::Range(0..WINDOW, "prefix"),
        };
        steps.push(Step::new(c.id, &c.image, edit, vec![(path, op)])?);
    }
    let [control, candidate]: [Control; 2] = if case == Case::Trees {
        trees::evaluate(&w, [Some(Grouping::Fixed), Some(Grouping::Anchored)])
            .await?
            .try_into()
            .map_err(|_| "missing file index control")?
    } else {
        let fixed = |target| Policy::new(Algorithm::Fixed, WINDOW, target, MIB);
        let base = Profile::Sizes(fixed(MIB)?, FileSchema::V1);
        let small = Profile::Sizes(fixed(MIB / 4)?, FileSchema::V1);
        let (a, b) = match factor {
            Factor::ChunkTarget => (base, small),
            Factor::Chunker => (
                small,
                Profile::Sizes(
                    Policy::new(Algorithm::Gear, WINDOW, MIB / 4, MIB)?,
                    FileSchema::V1,
                ),
            ),
            Factor::InlineCutoff => (base, Profile::Sizes(fixed(MIB)?, FileSchema::Inline16KiB)),
            _ => return Err("not a sizing factor".into()),
        };
        [sizes::evaluate(a, &w).await?, sizes::evaluate(b, &w).await?]
    };
    let arms = [
        accept_files(control, steps.len())?,
        accept_files(candidate, steps.len())?,
    ];
    Ok(Fixture {
        generator,
        steps,
        arms,
    })
}

const SHELF: &str = "library/county/shelf-00";
const OLD: &str = "library/county/shelf-00/item-000";
const NEW: &str = "library/county/shelf-00/added";
const MOVED: &str = "library/county/shelf-00/moved";
const PAGE: Source = Source::Text("corrected page\n", 1);
const SHELVES: usize = 16;
const WIDTH: usize = 64;

async fn directory_arm(
    layout: Layout,
    initial: &Image,
    edits: &[(Edit, &Image)],
) -> Result<Publication, Error> {
    let base = history::build(layout, initial.entries(), false)?;
    let reversed = history::build(layout, initial.entries(), true)?;
    if identity::exact(&base, &reversed)? != (true, true) {
        return Err("reversed import changed the directory tree".into());
    }
    let mut history = History::new(SHELF);
    let mut graphs = vec![base];
    for &(edit, image) in edits {
        let fresh = history::build(layout, image.entries(), false)?;
        let node;
        let change = match edit {
            Edit::Create(name, source) => {
                node = source.node();
                Change::Insert(split(name).1, &node)
            }
            Edit::Remove(name) => Change::Delete(split(name).1),
            Edit::Rename(old, new) => Change::Rename(split(old).1, split(new).1),
            Edit::Splice { .. } => return Err("unexpected directory splice".into()),
        };
        let prior = graphs.last().ok_or("missing catalog parent")?;
        graphs.push(history.apply(prior, change, &fresh).await?);
    }
    // Delete first and add under the final name, without any rename.
    let reduced = initial.edit(Edit::Remove(OLD))?;
    let clean = history::build(layout, reduced.entries(), false)?;
    let removed = history
        .apply(&graphs[0], Change::Delete(split(OLD).1), &clean)
        .await?;
    let final_image = reduced.edit(Edit::Create(MOVED, PAGE))?;
    let final_graph = graphs.last().ok_or("missing final catalog")?;
    let clean = history::build(layout, final_image.entries(), false)?;
    let alternate = history
        .apply(
            &removed,
            Change::Insert(split(MOVED).1, &PAGE.node()),
            &clean,
        )
        .await?;
    if !edits
        .last()
        .ok_or("missing directory edits")?
        .1
        .entries()
        .eq(final_image.entries())
        || identity::exact(final_graph, &alternate)? != (true, true)
    {
        return Err("alternate directory history changed the reachable public edition".into());
    }
    let mut publication = Publication {
        reader: Reader::Directory(layout),
        history: object([
            ("reversed_import_equal", Json::Bool(true)),
            ("edits", Json::Array(history.edits)),
        ]),
        snapshots: Vec::new(),
    };
    let images = std::iter::once(initial).chain(edits.iter().map(|(_, image)| *image));
    for (image, graph) in images.zip(graphs) {
        let pages = history::metadata(image, &graph).await?;
        let mut roles = BTreeMap::new();
        for (cid, raw) in &graph.objects {
            let role = if pages.contains_key(cid) {
                Role::Directory
            } else {
                let file = File::decode(&ObjectRef::public(cid.clone()), raw, DRAFT)?;
                Role::File(
                    file.inline_bytes()
                        .ok_or("expected an inline catalog file")?
                        .len(),
                )
            };
            roles.insert(cid.clone(), role);
        }
        publication.push(graph, roles)?;
    }
    Ok(publication)
}

async fn directories() -> Result<Fixture, Error> {
    let mut rows = Vec::new();
    for i in 0..SHELVES * WIDTH {
        rows.push((
            format!(
                "library/county/shelf-{:02}/item-{:03}",
                i / WIDTH,
                i % WIDTH
            ),
            Source::Fill((i % 256) as u8, 1024 + i / 256),
        ));
    }
    let paths: Vec<_> = rows
        .iter()
        .map(|(name, source)| (name.as_str(), *source))
        .collect();
    let initial = Image::import(&paths)?;
    let add = Edit::Create(NEW, PAGE);
    let rename = Edit::Rename(NEW, MOVED);
    let delete = Edit::Remove(OLD);
    let added = initial.edit(add)?;
    let renamed = added.edit(rename)?;
    let deleted = renamed.edit(delete)?;
    let steps = vec![
        Step::new("original", &initial, None, vec![(OLD, Op::Read)])?,
        Step::new("add", &added, Some(add), vec![(NEW, Op::Read)])?,
        Step::new(
            "rename",
            &renamed,
            Some(rename),
            vec![(MOVED, Op::Read), (NEW, Op::Lookup)],
        )?,
        Step::new(
            "delete",
            &deleted,
            Some(delete),
            vec![(MOVED, Op::Read), (OLD, Op::Lookup)],
        )?,
    ];
    let edits = [(add, &added), (rename, &renamed), (delete, &deleted)];
    Ok(Fixture {
        generator: object([
            ("corpus_case", Json::string("shelves-v1")),
            ("shelves", Json::uint(SHELVES as u64)),
            ("files_per_shelf", Json::uint(WIDTH as u64)),
            (
                "alternate_from_original",
                Json::Array(vec![delete.json(), Edit::Create(MOVED, PAGE).json()]),
            ),
        ]),
        steps,
        arms: [
            directory_arm(Layout::Ordered, &initial, &edits).await?,
            directory_arm(Layout::Prefix, &initial, &edits).await?,
        ],
    })
}

pub(super) async fn build(factor: Factor) -> Result<Fixture, Error> {
    if factor == Factor::Directory {
        directories().await
    } else {
        files(factor).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filesystem::corpus::ready;

    #[test]
    fn same_root_does_not_admit_a_different_reachable_map_for_replication() {
        let mut w = Workload::default();
        let file = (SCAN, Source::Fill(b'x', 4097));
        w.add("original", Origin::Import(vec![file])).unwrap();
        w.add("alternate", Origin::Import(vec![file])).unwrap();
        w.schedule(Case::Sizes).unwrap();
        let policy = Policy::new(Algorithm::Fixed, WINDOW, MIB, MIB).unwrap();
        let mut control =
            ready(sizes::evaluate(Profile::Sizes(policy, FileSchema::V1), &w)).unwrap();
        assert!(control.report.passed);
        let other = control.graphs[1].as_mut().unwrap();
        let child = other.listing().unwrap().entries()[0].child.cid().clone();
        other.objects.remove(&child);
        assert!(
            matches!(accept_files(control, 1), Err(e) if e.to_string().contains("alternate splice"))
        );
    }
}
