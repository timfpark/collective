//! FSX-09/10. Freeze directory-only questions and their answers before choosing
//! a layout. A hit asks for a named reference, not the file's length or body.

pub(super) mod benchmark;
pub(super) mod history;
mod network;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;

use collective_fs::draft::catalog::{Edit, FANOUT, Layout, MAX_HEIGHT, PAGE_SIZE, Reader, Work};
use collective_fs::draft::directory::{DirectoryEntry, EntryKind};
use collective_object::{Cid, EncodedObject, ObjectRef};
use collective_transport::DEFAULT_CALL_TIMEOUT;
use sha2::{Digest, Sha256};

use super::graph::{Graph, Objects, Profile};
use super::logical::{hash_name, split};
use super::{
    Answer, Case, Error, Image, Json, Node, Op, PUBLISHER_BUDGET, READER_BUDGET, Report, Source,
    Workload, flat, hash, identity, object, ready,
};
use crate::filesystem::{COHORT, DRAFT, Links};
use crate::scorecard::SIMULATOR_VERSION;

pub(super) const DEEP: &str = "a/b/c/d/e/f/g/h/i/j/k/l/m/n/o/p";
const SKEWED: &str = "library/county/titles";
pub(crate) const ALL_LAYOUTS: &[Layout] = &[Layout::Flat, Layout::Ordered, Layout::Prefix];

pub(super) fn layout_name(layout: Layout) -> &'static str {
    match layout {
        Layout::Flat => "flat",
        Layout::Ordered => "ordered",
        Layout::Prefix => "prefix",
        Layout::Adaptive => "adaptive",
    }
}

fn skewed() -> Result<Image, Error> {
    let mut rows = vec![(format!("{SKEWED}/A"), Source::Directory)];
    for i in 0..64 {
        rows.push((
            format!("{SKEWED}/{}{i:03}", "s".repeat(252)),
            Source::Fill(i % 3, 4097),
        ));
    }
    let inputs: Vec<_> = rows.iter().map(|(p, s)| (p.as_str(), *s)).collect();
    Image::import(&inputs)
}

fn join(directory: &str, name: &str) -> String {
    if directory.is_empty() {
        name.into()
    } else {
        format!("{directory}/{name}")
    }
}

#[derive(Clone)]
struct Update {
    index: usize,
    before: ObjectRef,
    edit: Edit,
    encoded: Vec<Cid>,
    rewritten_objects: u64,
    rewritten_bytes: u64,
}

#[derive(Clone)]
enum Goal {
    Lookup(Option<DirectoryEntry>),
    List { first: bool, expected: Answer },
    Edit(Update),
}

#[derive(Clone)]
struct Probe {
    path: String,
    goal: Goal,
}

enum Reply {
    Lookup(Option<DirectoryEntry>),
    List(Answer),
    Edit(Vec<EncodedObject>),
}

impl Probe {
    fn root(&self, data: &Publication) -> ObjectRef {
        match &self.goal {
            Goal::Edit(update) => update.before.clone(),
            _ => data.root.clone(),
        }
    }

    async fn run<F, E>(&self, reader: &mut Reader<F>) -> Result<Reply, Error>
    where
        F: AsyncFnMut(&Cid) -> Result<Arc<[u8]>, E>,
        E: std::error::Error + Send + Sync + 'static,
    {
        Ok(match &self.goal {
            Goal::Lookup(_) => Reply::Lookup(reader.lookup(&self.path).await?),
            Goal::List { first, .. } => {
                let mut cursor = reader.list(&self.path).await?;
                let mut count = 0;
                let mut hash = Sha256::new();
                while let Some(window) = cursor.next().await? {
                    for entry in window {
                        hash_name(&mut hash, &entry.name, entry.kind == EntryKind::Directory);
                        count += 1;
                    }
                    if *first {
                        break;
                    }
                }
                Reply::List(Answer::Listing(count, format!("{:x}", hash.finalize())))
            }
            Goal::Edit(update) => Reply::Edit(reader.edit(&self.path, update.edit.clone()).await?),
        })
    }

    fn verify(&self, data: &Publication, reply: &Reply) -> Result<(), Error> {
        let verified = match (&self.goal, reply) {
            (Goal::Lookup(expected), Reply::Lookup(actual)) => expected == actual,
            (Goal::List { expected, .. }, Reply::List(actual)) => expected == actual,
            (Goal::Edit(update), Reply::Edit(batch)) => {
                batch.len() == update.encoded.len()
                    && batch.iter().zip(&update.encoded).all(|(page, cid)| {
                        page.cid() == cid
                            && data.pages.get(cid).map(AsRef::as_ref) == Some(page.raw_bytes())
                    })
            }
            _ => false,
        };
        if !verified {
            return Err(format!("incorrect {} at '{}'", self.operation(), self.path).into());
        }
        Ok(())
    }

    fn operation(&self) -> &'static str {
        match &self.goal {
            Goal::Lookup(Some(_)) => "hit",
            Goal::Lookup(None) => "proven_miss",
            Goal::List { first: true, .. } => "first_page",
            Goal::List { first: false, .. } => "complete_listing",
            Goal::Edit(update) => match update.edit {
                Edit::Insert(_) => "insert",
                Edit::Remove(_) => "delete",
                Edit::Rename { .. } => "rename",
                Edit::ReplaceFile { .. } => "replace_file",
            },
        }
    }

    fn rewrites(&self) -> (Option<u64>, u64, u64) {
        match &self.goal {
            Goal::Edit(u) => (Some(u.index as u64), u.rewritten_objects, u.rewritten_bytes),
            _ => (None, 0, 0),
        }
    }

    fn json(&self) -> Json {
        let expected = match &self.goal {
            Goal::Lookup(Some(e)) => object([
                ("name", Json::string(&e.name)),
                ("kind", Json::string("file")),
                ("child_cid", Json::string(e.child.cid().to_text())),
            ]),
            Goal::Lookup(None) => Answer::Absent.json(),
            Goal::List { expected, .. } => expected.json(),
            Goal::Edit(update) => object([("edit_index", Json::uint(update.index as u64))]),
        };
        object([
            ("operation", Json::string(self.operation())),
            ("path", Json::string(&self.path)),
            ("expected", expected),
        ])
    }
}

struct Catalog<'a> {
    id: &'static str,
    directory: &'static str,
    image: &'a Image,
    probes: Vec<Probe>,
}

impl<'a> Catalog<'a> {
    fn new(
        id: &'static str,
        directory: &'static str,
        image: &'a Image,
        hit: Option<&str>,
        miss: &str,
    ) -> Result<Self, Error> {
        let mut probes = Vec::new();
        if let Some(name) = hit {
            let path = join(directory, name);
            let (_, node @ Node::File(_)) = image
                .entries()
                .find(|(p, _)| p == &path)
                .ok_or("missing hit")?
            else {
                return Err("catalog hit must name a file".into());
            };
            let entry = Profile::Flat.entry(&mut Objects::new(), name.into(), node)?;
            probes.push(Probe {
                path,
                goal: Goal::Lookup(Some(entry)),
            });
        }
        let path = join(directory, miss);
        if image.answer(&path, &Op::Lookup)? != Answer::Absent {
            return Err(format!("{id}: expected an absent name").into());
        }
        probes.push(Probe {
            path,
            goal: Goal::Lookup(None),
        });
        for first in [true, false] {
            let expected = image.answer(directory, &Op::List(first.then_some(PAGE_SIZE)))?;
            probes.push(Probe {
                path: directory.into(),
                goal: Goal::List { first, expected },
            });
        }
        Ok(Self {
            id,
            directory,
            image,
            probes,
        })
    }

    fn report(
        &self,
        selected: &[Layout],
        seeds: &[u64],
        links: &Links,
        text: &mut String,
    ) -> Result<Json, Error> {
        let inventory = self.image.inventory();
        let mut layouts = BTreeMap::new();
        for &layout in selected {
            let name = layout_name(layout);
            writeln!(text, "{} {name}", self.id)?;
            if layout == Layout::Flat
                && let Some(limit) = flat::unsupported(Profile::Flat, &inventory)
            {
                layouts.insert(name.into(), limit.report(self.id, text)?);
                continue;
            }
            let (publication, gate, _) = ready(history::check(self, layout))
                .map_err(|e| format!("{} {name}: {e}; comparison-only, ineligible", self.id))?;
            let profiles = network::measure(Arc::new(publication), seeds, links, text)?;
            layouts.insert(
                name.into(),
                object([
                    ("status", Json::string("verified")),
                    ("history", gate),
                    ("profiles", profiles),
                ]),
            );
        }
        Ok(object([
            ("id", Json::string(self.id)),
            ("directory", Json::string(self.directory)),
            ("logical_sha256", Json::string(inventory.sha256)),
            (
                "probes",
                Json::Array(self.probes.iter().map(Probe::json).collect()),
            ),
            ("layouts", Json::Object(layouts)),
        ]))
    }
}

/// Only directory metadata crosses the experiment's simulated peer seam.
struct Publication {
    layout: Layout,
    root: ObjectRef,
    pages: Objects,
    probes: Vec<Probe>,
}

pub(super) fn work_json(layout: Layout, w: Work) -> Json {
    let mut counts = vec![
        ("metadata_objects", w.pages_read as u64),
        ("metadata_bytes", w.metadata_bytes as u64),
        ("peak_page_bytes", w.peak_page_bytes as u64),
        ("peak_leaf_entries", w.peak_leaf_entries as u64),
        ("peak_pending_pages", w.peak_pending_pages as u64),
        ("peak_collision_names", w.peak_collision_names as u64),
        ("peak_child_cids", w.peak_child_cids as u64),
        ("peak_edit_entries", w.peak_edit_entries as u64),
    ];
    if layout == Layout::Prefix {
        counts.extend([
            ("entries_checked", w.entries_checked as u64),
            ("sort_entries", w.sort_entries as u64),
            ("sort_comparisons", w.sort_comparisons),
            ("peak_sort_entries", w.peak_sort_entries as u64),
        ]);
    }
    Json::Object(
        counts
            .into_iter()
            .map(|(k, v)| (k.to_owned(), Json::uint(v)))
            .collect(),
    )
}

fn catalogs(
    case: Case,
    workload: &Workload,
    mut visit: impl FnMut(Catalog<'_>) -> Result<Json, Error>,
) -> Result<Vec<Json>, Error> {
    let mut catalogs = Vec::new();
    for (i, checkpoint) in workload.checkpoints.iter().enumerate() {
        let image = &checkpoint.image;
        if matches!(image, Image::Catalog(_)) {
            let hit = workload
                .requests
                .iter()
                .find(|r| r.target == i && matches!(r.expected, Answer::File(_)))
                .ok_or("catalog lacks a seeded hit")?;
            catalogs.push(visit(Catalog::new(
                checkpoint.id,
                "",
                image,
                Some(&hit.path),
                "item-missing",
            )?)?);
        } else if checkpoint.id == "pages" {
            for (id, path, hit) in [("empty", "empty", None), ("deep", DEEP, Some("leaf.txt"))] {
                catalogs.push(visit(Catalog::new(id, path, image, hit, "missing")?)?);
            }
        }
    }
    if case == Case::Quick {
        let image = skewed()?;
        let last = format!("{}063", "s".repeat(252));
        catalogs.push(visit(Catalog::new(
            "skewed",
            SKEWED,
            &image,
            Some(&last),
            "a",
        )?)?);
    }
    Ok(catalogs)
}

pub(crate) fn execute(
    case: Case,
    layouts: &[Layout],
    seeds: &[u64],
    output: Option<&Path>,
) -> Result<(), Error> {
    let workload = Workload::generate(case)?;
    measure(case, layouts, seeds, &workload, &Links::load()?)?.finish(output)
}

pub(super) fn measure(
    case: Case,
    layouts: &[Layout],
    seeds: &[u64],
    workload: &Workload,
    links: &Links,
) -> Result<Report, Error> {
    let inputs = workload.json(case);
    let fingerprint = hash(&inputs)?;
    let mut text = format!(
        "Directory comparison {} {fingerprint} (replay checked, not scored)\n\
        profile operation phase p50_ms p95_ms round_trips wire_bytes metadata_bytes rewritten_objects rewritten_bytes\n",
        case.name()
    );
    let catalogs = catalogs(case, workload, |c| {
        c.report(layouts, seeds, links, &mut text)
    })?;
    Ok(Report {
        summary: text,
        passed: true,
        json: object([
            ("schema_version", Json::uint(1)),
            ("kind", Json::string("directory_experiment")),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("fixture_sha256", Json::string(fingerprint)),
            ("workload", inputs),
            ("cohort", Json::string(COHORT)),
            (
                "seeds",
                Json::Array(seeds.iter().copied().map(Json::uint).collect()),
            ),
            ("cache_policy", Json::string("opportunistic")),
            ("providers", Json::uint(1)),
            ("max_retries_per_peer", Json::uint(0)),
            ("request_timeout_ns", Json::uint(DEFAULT_CALL_TIMEOUT.0)),
            ("duplicate_seed_trace_check", Json::Bool(true)),
            ("listing_window", Json::uint(PAGE_SIZE as u64)),
            ("ordered_fanout", Json::uint(FANOUT as u64)),
            ("ordered_max_height", Json::uint(MAX_HEIGHT as u64)),
            ("catalogs", Json::Array(catalogs)),
        ]),
    })
}
