//! Control using the production public snapshot builder, with explicit
//! unsupported results for corpus inputs above the flat draft limits.

use std::fmt::Write as _;
use std::sync::Arc;

use collective_fs::draft::directory::{EntryKind, MAX_ENTRIES};
use collective_fs::draft::file::MAX_FILE_PARTS;
use collective_fs::draft::reader::{ReadError, Reader, Resolved};
use collective_fs::draft::snapshot::{SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_object::Cid;

use super::graph::{Graph, Profile};
use super::identity::compare;
use super::{
    Answer, Case, Error, FIXTURE_ID, Inventory, Json, Node, Op, Origin, Report, Workload, object,
};
use crate::filesystem::{DRAFT, PATH_CIDS};

#[derive(PartialEq, Eq)]
pub(super) struct Limit {
    path: String,
    unit: &'static str,
    required: usize,
    maximum: usize,
}

impl Limit {
    pub fn parts(path: &str, required: usize) -> Self {
        Self {
            path: path.into(),
            unit: "file_parts",
            required,
            maximum: MAX_FILE_PARTS,
        }
    }

    pub fn report(&self, id: &str, summary: &mut String) -> Result<Json, Error> {
        let Self {
            path,
            unit,
            required,
            maximum,
        } = self;
        let location = if path.is_empty() { "root" } else { path };
        writeln!(
            summary,
            "{id}: unsupported {unit} {required} > {maximum} at {location}"
        )?;
        Ok(object([
            ("id", Json::string(id)),
            ("status", Json::string("unsupported")),
            ("path", Json::string(path)),
            ("limit", Json::string(*unit)),
            ("required", Json::uint(*required as u64)),
            ("maximum", Json::uint(*maximum as u64)),
        ]))
    }
}

pub(super) fn unsupported(profile: Profile, inventory: &Inventory) -> Option<Limit> {
    let (directory, width) = &inventory.widest;
    let (file, length) = &inventory.largest;
    if *width > MAX_ENTRIES {
        Some(Limit {
            path: directory.clone(),
            unit: "directory_entries",
            required: *width,
            maximum: MAX_ENTRIES,
        })
    } else if profile.fixed_parts(*length) > MAX_FILE_PARTS {
        Some(Limit::parts(file, profile.fixed_parts(*length)))
    } else {
        None
    }
}

pub(super) async fn answer<F, E>(
    reader: &mut Reader<F>,
    profile: Profile,
    path: &str,
    op: &Op,
) -> Result<Answer, Error>
where
    F: AsyncFnMut(&Cid) -> Result<Arc<[u8]>, E>,
    E: std::error::Error + Send + Sync + 'static,
{
    Ok(match op {
        Op::Lookup => match reader.resolve(path).await {
            Ok(Resolved::File(file)) => {
                if profile.chunk_policy().is_none()
                    && file.parts().len() != profile.fixed_parts(usize::try_from(file.byte_len())?)
                {
                    return Err(format!("unexpected flat part count at {path}").into());
                }
                Answer::File(file.byte_len())
            }
            Ok(Resolved::Directory(_)) => Answer::Directory,
            Err(ReadError::NameAbsent { name, .. }) if path.rsplit('/').next() == Some(&name) => {
                Answer::Absent
            }
            Err(error) => return Err(error.into()),
        },
        Op::List(limit) => {
            let listing = reader.list(path).await?;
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

pub(super) fn build(rows: impl Iterator<Item = (String, Node)>) -> Result<Graph, Error> {
    let rows: Vec<_> = rows.collect();
    // The flat writer needs contiguous slices. Expand only a supported
    // checkpoint, releasing its input before building the next one.
    let data: Vec<_> = rows
        .iter()
        .map(|(_, node)| match node {
            Node::Directory => None,
            Node::File(file) => Some(file.range(0..file.len())),
        })
        .collect();
    let limits = SnapshotLimits {
        max_entries: rows.len(),
        max_content_bytes: data.iter().flatten().map(|d| d.len() as u64).sum(),
    };
    let inputs: Vec<_> = rows
        .iter()
        .zip(&data)
        .map(|((path, _), content)| match content {
            None => SnapshotEntry::Directory { path },
            Some(bytes) => SnapshotEntry::File { path, bytes },
        })
        .collect();
    let (root, batch) = build_snapshot(&inputs, limits, DRAFT)?.into_parts();
    let objects = batch
        .into_iter()
        .map(|o| {
            let (cid, raw) = o.into_parts();
            (cid, raw.into())
        })
        .collect();
    Graph::reachable(Profile::Flat, root, objects)
}

#[derive(Clone)]
pub(super) struct Control {
    pub report: Report,
    pub graphs: Vec<Option<Graph>>,
}

pub(super) async fn check(case: Case, workload: &Workload) -> Result<Control, Error> {
    if matches!(case, Case::PersonalWeb { .. }) {
        // Nested edits need the recursive editor, still checked against `build`.
        return super::combined::replayed(case, Profile::Flat, workload).await;
    }
    let mut editions: Vec<Result<Graph, Limit>> = Vec::new();
    for checkpoint in &workload.checkpoints {
        if let Some(limit) = unsupported(Profile::Flat, &checkpoint.inventory) {
            editions.push(Err(limit));
            continue;
        }
        let id = checkpoint.id;
        let prior = |index: usize| {
            editions[index]
                .as_ref()
                .map_err(|_| format!("{id}: unsupported history dependency"))
        };
        let fresh = build(checkpoint.image.entries())?;
        if id == FIXTURE_ID
            && (fresh.root.cid().to_text() != PATH_CIDS[0] || fresh.objects.len() != 7)
        {
            return Err(format!("{id}: known snapshot drift").into());
        }
        let graph = if let Origin::Change(parent, edit) = checkpoint.origin {
            let incremental = prior(parent)?.apply(edit).await?;
            compare(case, ("fresh", &fresh), (id, &incremental))?.require_match()?;
            incremental
        } else {
            fresh
        };
        if let Some(index) = checkpoint.same_as {
            let other = workload.checkpoints[index].id;
            compare(case, (other, prior(index)?), (id, &graph))?.require_match()?;
        }
        editions.push(Ok(graph));
    }

    let mut checked = vec![0; editions.len()];
    for request in &workload.requests {
        if let Ok(graph) = &editions[request.target] {
            let actual = graph.answer(&request.path, &request.op).await?;
            if actual != request.expected {
                let id = workload.checkpoints[request.target].id;
                return Err(
                    format!("{id}: incorrect {:?} at '{}'", request.op, request.path).into(),
                );
            }
            checked[request.target] += 1;
        }
    }
    let mut summary = String::new();
    let mut rows = Vec::new();
    let mut graphs = Vec::new();
    for ((checkpoint, edition), count) in workload.checkpoints.iter().zip(editions).zip(checked) {
        let id = checkpoint.id;
        rows.push(match &edition {
            Err(limit) => limit.report(id, &mut summary)?,
            Ok(graph) => {
                let root = graph.root.cid().to_text();
                write!(summary, "{id}: {count} requests verified")?;
                if let Some(prior) = checkpoint.same_as {
                    write!(summary, ", matches {}", workload.checkpoints[prior].id)?;
                }
                writeln!(summary, ", root {root}")?;
                object([
                    ("id", Json::string(id)),
                    ("status", Json::string("verified")),
                    (
                        "build",
                        Json::string(if matches!(checkpoint.origin, Origin::Change(..)) {
                            "incremental_matches_fresh"
                        } else {
                            "fresh"
                        }),
                    ),
                    ("requests_checked", Json::uint(count)),
                    ("root_cid", Json::string(root)),
                    ("objects", Json::uint(graph.objects.len() as u64)),
                    ("reachable_sha256", Json::string(graph.digest())),
                ])
            }
        });
        graphs.push(edition.ok());
    }
    let json = object([
        ("policy", Json::string(Profile::Flat.id())),
        ("checkpoints", Json::Array(rows)),
    ]);
    Ok(Control {
        report: Report {
            summary,
            json,
            passed: true,
        },
        graphs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filesystem::corpus::{Answer, Edit, Image, Source, ready};
    use collective_fs::draft::directory::Directory;
    use std::sync::Arc;

    #[test]
    fn history_gate_checks_the_root_and_all_reachable_bytes() {
        let image = Image::import(&[("pages/one", Source::Fill(1, 4097))]).unwrap();
        let fresh = build(image.entries()).unwrap();
        let root = &fresh.root;
        let directory = Directory::decode(root, &fresh.objects[root.cid()], DRAFT).unwrap();
        let pages = &directory.entries()[0].child;
        let mut other = Graph {
            profile: Profile::Flat,
            root: pages.clone(),
            objects: fresh.objects.clone(),
        };
        let check = |graph: &Graph| {
            compare(Case::Quick, ("fresh", &fresh), ("edited", graph))?.require_match()
        };
        let error = check(&other).unwrap_err();
        assert!(error.to_string().contains("comparison-only, ineligible"));
        other.root = root.clone();
        for cid in fresh.objects.keys().filter(|&cid| cid != root.cid()) {
            let original = other.objects.insert(cid.clone(), Arc::from([0])).unwrap();
            assert!(check(&other).is_err());
            other.objects.insert(cid.clone(), original);
        }
        other.objects.remove(pages.cid());
        assert!(Graph::reachable(Profile::Flat, other.root, other.objects).is_err());
    }

    #[test]
    fn the_gate_ignores_unreachable_history_and_refuses_cross_policy_pairs() {
        let image = Image::import(&[("notes", Source::Text("final", 1))]).unwrap();
        let fresh = build(image.entries()).unwrap();
        let old = Image::import(&[("notes", Source::Text("earlier", 1))]).unwrap();
        let mut store = build(old.entries()).unwrap().objects;
        store.extend(fresh.objects.clone());
        let retained = Graph::reachable(Profile::Flat, fresh.root.clone(), store).unwrap();
        compare(Case::History, ("clean", &fresh), ("retained", &retained))
            .unwrap()
            .require_match()
            .unwrap();
        let other = Profile::Packed.import(image.entries()).unwrap();
        assert!(compare(Case::History, ("flat", &fresh), ("packed", &other)).is_err());
    }

    #[test]
    fn an_edit_that_disagrees_with_the_fresh_tree_fails_before_reads() {
        let mut workload = Workload::default();
        let base = workload.add("base", Origin::Import(vec![])).unwrap();
        let add = |name| Origin::Change(base, Edit::Create(name, Source::Directory));
        let child = workload.add("child", add("intended")).unwrap();
        workload.checkpoints[child].origin = add("different");
        let error = ready(check(Case::Quick, &workload))
            .err()
            .expect("divergent replay");
        assert!(error.to_string().contains("comparison-only, ineligible"));
    }

    #[test]
    fn a_wrong_expected_answer_is_not_a_verified_request() {
        let mut workload = Workload::default();
        workload.add("small", Origin::Catalog(3)).unwrap();
        workload.schedule(Case::Quick).unwrap();
        workload.requests[0].expected = Answer::Absent;
        assert!(ready(check(Case::Quick, &workload)).is_err());
    }
}
