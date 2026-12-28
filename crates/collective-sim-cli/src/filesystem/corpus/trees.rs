//! FSX-08: vary the grouping of identical ordered public leaves. The
//! editing path receives the previous state and a whole-leaf splice;
//! the independent import receives only the final logical image.

mod measure;
#[cfg(test)]
mod tests;

use std::fmt::Write as _;
use std::ops::Range;

use collective_fs::draft::directory::{Directory, DirectoryEntry, EntryKind};
use collective_fs::draft::file::{File, FilePart, MAX_FILE_PARTS};
use collective_fs::draft::file_index::{FileIndex, Grouping};
use collective_object::ObjectRef;
use collective_runtime::{ChaCha20Rng, DeterministicRng};

use super::flat::{Control, Limit};
use super::graph::{Graph, Objects, Profile, part, write};
use super::identity::compare_with_seed;
use super::{
    Case, Edit, Error, Image, Json, MIB, Node, Op, Origin, Report, Source, WINDOW, Workload, object,
};
use crate::filesystem::DRAFT;

pub(super) const LEAF_BYTES: usize = 64 * 1024;
const PATH: &str = "shelf/scan.bin";

pub(super) fn populate(w: &mut Workload) -> Result<(), Error> {
    let initial = Origin::Import(vec![(PATH, Source::Binary(255 * LEAF_BYTES))]);
    let base = w.add("original", initial)?;
    let change = |parent, at, remove, insert: &'static str| {
        Origin::Change(
            parent,
            Edit::Splice {
                path: PATH,
                offset: at * LEAF_BYTES,
                remove: remove * LEAF_BYTES,
                insert,
                copies: if insert.is_empty() { 1 } else { LEAF_BYTES },
            },
        )
    };
    w.add("overwrite", change(base, 1, 1, "X"))?;
    let inserted = w.add("insert", change(base, 1, 0, "X"))?;
    w.add("overwrite-via-delete", change(inserted, 2, 1, ""))?;
    w.add("undo", change(inserted, 1, 1, ""))?;
    let grown = w.add("grow", change(inserted, 1, 0, "Y"))?;
    w.add("collapse", change(grown, 1, 1, ""))?;
    w.add(
        "large",
        Origin::Import(vec![(PATH, Source::Fill(0x5a, 257 * MIB))]),
    )?;
    Ok(())
}

pub(super) fn requests(length: usize, rng: &mut ChaCha20Rng) -> Vec<Op> {
    // Do not pool above-limit requests with those having a flat comparison.
    let (first, random, last) = if length > 256 * MIB {
        ("large_prefix", "large_random", "large_tail")
    } else if length > MAX_FILE_PARTS * LEAF_BYTES {
        ("wide_prefix", "wide_random", "wide_tail")
    } else {
        ("first_64_kib", "random_range", "tail_range")
    };
    let tail = length - WINDOW;
    let start = rng.gen_range_usize(0, tail + 1);
    let mut ops = vec![
        Op::Range(0..WINDOW, first),
        Op::Range(start..start + WINDOW, random),
        Op::Range(tail..length, last),
    ];
    if length == 257 * LEAF_BYTES {
        ops.push(Op::Range(0..length, "wide_sequential_read"));
    }
    ops
}

#[derive(Default)]
struct Leaves {
    parts: Vec<FilePart>,
    objects: Objects,
    encoded: u64,
    encoded_bytes: u64,
    scanned: u64,
}

struct Splice {
    remove: Range<usize>,
    insert: Vec<FilePart>,
}

impl Leaves {
    fn encode(&mut self, bytes: &[u8]) -> Result<FilePart, Error> {
        let leaf = part(&mut self.objects, bytes)?;
        self.encoded += 1;
        self.encoded_bytes += self.objects[leaf.child.cid()].len() as u64;
        self.scanned += leaf.length;
        Ok(leaf)
    }

    fn import(image: &Image) -> Result<Self, Error> {
        let mut rows = image.entries();
        let (Some((dir, Node::Directory)), Some((path, Node::File(content))), None) =
            (rows.next(), rows.next(), rows.next())
        else {
            return Err("expected a single public scan and its parent".into());
        };
        if dir != "shelf" || path != PATH {
            return Err("unexpected file tree paths".into());
        }
        let mut leaves = Self::default();
        for start in (0..content.len()).step_by(LEAF_BYTES) {
            let end = (start + LEAF_BYTES).min(content.len());
            let leaf = leaves.encode(&content.range(start..end))?;
            leaves.parts.push(leaf);
        }
        Ok(leaves)
    }

    fn apply(&self, edit: Edit) -> Result<(Self, Splice), Error> {
        let Edit::Splice {
            path: PATH,
            offset,
            remove,
            insert,
            copies,
        } = edit
        else {
            return Err("expected a scan splice".into());
        };
        let bytes = insert.as_bytes().repeat(copies);
        let end = offset.checked_add(remove).ok_or("splice overflow")?;
        if ![offset, end, bytes.len()]
            .iter()
            .all(|n| n.is_multiple_of(LEAF_BYTES))
            || end / LEAF_BYTES > self.parts.len()
        {
            return Err("expected an in-bounds whole-leaf edit".into());
        }
        let mut output = Self {
            parts: self.parts.clone(),
            objects: self.objects.clone(),
            ..Self::default()
        };
        let splice = Splice {
            remove: offset / LEAF_BYTES..end / LEAF_BYTES,
            insert: bytes
                .chunks(LEAF_BYTES)
                .map(|b| output.encode(b))
                .collect::<Result<_, _>>()?,
        };
        output
            .parts
            .splice(splice.remove.clone(), splice.insert.iter().cloned());
        Ok((output, splice))
    }
}

struct Edition {
    graph: Graph,
    file: ObjectRef,
    index: Option<FileIndex>,
}

impl Edition {
    fn build(
        grouping: Option<Grouping>,
        leaves: &Leaves,
        change: Option<(&FileIndex, &Splice)>,
    ) -> Result<Self, Error> {
        let mut store = leaves.objects.clone();
        let index = match (grouping, change) {
            (Some(_), Some((old, splice))) => {
                Some(old.splice(splice.remove.clone(), &splice.insert, DRAFT)?)
            }
            (Some(policy), None) => Some(FileIndex::build(policy, &leaves.parts, DRAFT)?),
            (None, _) => None,
        };
        let file = if let Some(index) = &index {
            for node in index.nodes() {
                store.insert(node.cid().clone(), node.raw_bytes().into());
            }
            index.root().clone()
        } else {
            write(&mut store, &File::from_parts(leaves.parts.clone())?)?
        };
        let mut root = file.clone();
        for (name, kind) in [
            ("scan.bin", EntryKind::File),
            ("shelf", EntryKind::Directory),
        ] {
            let directory = Directory::new(vec![DirectoryEntry {
                name: name.into(),
                kind,
                child: root,
            }])?;
            root = write(&mut store, &directory)?;
        }
        let graph = Graph::reachable(Profile::Trees(grouping), root, store)?;
        if graph.file_layout(&file)?.parts != leaves.parts {
            return Err("file index changed ordered leaves; comparison-only, ineligible".into());
        }
        Ok(Self { graph, file, index })
    }
}

/// A single policy replay retains its own leaves and prior index, just as
/// `evaluate` does across the paired arms. Never recut from the final image.
pub(super) struct Writer {
    grouping: Option<Grouping>,
    leaves: Leaves,
    index: Option<FileIndex>,
}

impl Writer {
    pub fn import(grouping: Option<Grouping>, image: &Image) -> Result<(Graph, Self), Error> {
        let leaves = Leaves::import(image)?;
        let edition = Edition::build(grouping, &leaves, None)?;
        Ok((
            edition.graph,
            Self {
                grouping,
                leaves,
                index: edition.index,
            },
        ))
    }

    pub fn edit(&self, edit: Edit) -> Result<(Graph, Self), Error> {
        let (leaves, splice) = self.leaves.apply(edit)?;
        let change = self.index.as_ref().map(|index| (index, &splice));
        let edition = Edition::build(self.grouping, &leaves, change)?;
        Ok((
            edition.graph,
            Self {
                grouping: self.grouping,
                leaves,
                index: edition.index,
            },
        ))
    }
}

struct Arm {
    grouping: Option<Grouping>,
    editions: Vec<Option<Edition>>,
    checkpoints: Vec<Json>,
    comparisons: Vec<Json>,
    failures: Vec<String>,
    summary: String,
}

impl Arm {
    fn new(grouping: Option<Grouping>) -> Self {
        Self {
            grouping,
            editions: Vec::new(),
            checkpoints: Vec::new(),
            comparisons: Vec::new(),
            failures: Vec::new(),
            summary: format!("{}\n", Profile::Trees(grouping).id()),
        }
    }

    fn add(
        &mut self,
        workload: &Workload,
        fresh: &Leaves,
        actual: &Leaves,
        edit: Option<&Splice>,
    ) -> Result<(), Error> {
        let c = &workload.checkpoints[self.editions.len()];
        let id = c.id;
        if self.grouping.is_none() && fresh.parts.len() > MAX_FILE_PARTS {
            self.checkpoints
                .push(Limit::parts(PATH, fresh.parts.len()).report(id, &mut self.summary)?);
            self.editions.push(None);
            return Ok(());
        }
        let parent = match c.origin {
            Origin::Change(i, _) => self.editions[i].as_ref(),
            _ => None,
        };
        let change = match (self.grouping, edit) {
            (Some(_), Some(edit)) => {
                let old = parent
                    .and_then(|p| p.index.as_ref())
                    .ok_or("missing prior file index")?;
                Some((old, edit))
            }
            _ => None,
        };
        let edition = Edition::build(self.grouping, actual, change)?;
        let clean = Edition::build(self.grouping, fresh, None)?;
        let mut references = vec![(format!("fresh:{id}"), &clean.graph)];
        if let Some(i) = c.same_as {
            let other = self.editions[i]
                .as_ref()
                .ok_or("missing equivalent tree history")?;
            references.push((workload.checkpoints[i].id.into(), &other.graph));
        }
        for (name, graph) in references {
            let comparison = compare_with_seed(
                Case::Trees,
                workload.draw.data,
                (&name, graph),
                (id, &edition.graph),
            )?;
            if let Some((_, reason)) = comparison.failure {
                self.failures.push(reason);
            }
            self.comparisons.push(comparison.evidence);
        }
        self.checkpoints.push(edition.measure(
            id,
            actual,
            parent,
            (&clean, fresh),
            &mut self.summary,
        )?);
        self.editions.push(Some(edition));
        Ok(())
    }

    async fn finish(mut self, workload: &Workload) -> Result<Control, Error> {
        if self.editions.len() != workload.checkpoints.len() || self.comparisons.is_empty() {
            return Err("missing required tree comparisons".into());
        }
        let mut checked = vec![0_u64; self.editions.len()];
        for request in &workload.requests {
            if let Some(edition) = &self.editions[request.target] {
                if edition.graph.answer(&request.path, &request.op).await? != request.expected {
                    return Err(
                        format!("wrong tree answer for {} {:?}", request.path, request.op).into(),
                    );
                }
                checked[request.target] += 1;
            }
        }
        if self
            .editions
            .iter()
            .zip(&checked)
            .any(|(edition, n)| edition.is_some() && *n == 0)
        {
            return Err("unverified retained tree root".into());
        }
        for reason in &self.failures {
            writeln!(self.summary, "{reason}; comparison-only, ineligible")?;
        }
        let passed = self.failures.is_empty();
        let json = object([
            ("policy", Json::string(Profile::Trees(self.grouping).id())),
            ("part_target_bytes", Json::uint(LEAF_BYTES as u64)),
            ("history_independent", Json::Bool(passed)),
            ("eligible", Json::Bool(passed)),
            ("comparisons", Json::Array(self.comparisons)),
            ("requests_checked", Json::uint(checked.iter().sum())),
            ("checkpoints", Json::Array(self.checkpoints)),
        ]);
        Ok(Control {
            report: Report {
                summary: self.summary,
                json,
                passed,
            },
            graphs: self
                .editions
                .into_iter()
                .map(|e| e.map(|e| e.graph))
                .collect(),
        })
    }
}

pub(super) async fn check(workload: &Workload) -> Result<Vec<Control>, Error> {
    evaluate(
        workload,
        [None, Some(Grouping::Fixed), Some(Grouping::Anchored)],
    )
    .await
}

pub(super) async fn evaluate<const N: usize>(
    workload: &Workload,
    groupings: [Option<Grouping>; N],
) -> Result<Vec<Control>, Error> {
    let mut arms = groupings.map(Arm::new);
    let mut histories = Vec::<Leaves>::new();
    for c in &workload.checkpoints {
        let (actual, edit) = match &c.origin {
            Origin::Import(rows) => (
                Leaves::import(&Image::import_with_seed(rows, workload.draw.data)?)?,
                None,
            ),
            Origin::Change(i, op) => {
                let (leaves, splice) = histories[*i].apply(*op)?;
                (leaves, Some(splice))
            }
            Origin::Catalog(_) => return Err("expected file inputs".into()),
        };
        let fresh = Leaves::import(&c.image)?;
        if actual.parts != fresh.parts {
            return Err(format!(
                "{}: edit changed leaf inputs; comparison-only, ineligible",
                c.id
            )
            .into());
        }
        for arm in &mut arms {
            arm.add(workload, &fresh, &actual, edit.as_ref())?;
        }
        histories.push(actual);
    }
    let mut controls = Vec::new();
    for arm in arms {
        controls.push(arm.finish(workload).await?);
    }
    Ok(controls)
}
