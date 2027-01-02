//! Freeze the public workload and its answers before running any writer.
//! The flat control, history checks and edit measurements are local, not scorecards.

pub(crate) mod benchmark;
pub(crate) mod browsing;
mod catalogs;
mod chunks;
mod combined;
#[cfg(feature = "compression-trial")]
pub(crate) mod compression;
pub(crate) mod content;
pub(crate) mod directories;
#[cfg(feature = "dpc-trial")]
pub(crate) mod dpc;
mod fill;
mod flat;
pub(crate) mod gate;
mod graph;
mod history;
pub(crate) mod homes;
mod hybrid;
mod identity;
mod logical;
mod manifests;
pub(crate) mod membership;
mod parallel;
mod personal_web;
pub(crate) mod publication;
pub(crate) mod reads;
pub(crate) mod shards;
pub(crate) mod shares;
mod sizes;
mod trees;

use std::fs;
use std::path::Path;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use collective_runtime::{ChaCha20Rng, DeterministicRng};

use super::{Error, FIXTURE_ID, INPUTS};
use crate::config::sha256_hex;
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::suite::DEFAULT_PR_SMOKE_SEEDS;
use logical::{Answer, Edit, Image, Inventory, Node, Op, Source};

const VERSION: &str = "public-archive-v1";
const DATA_SEED: u64 = 205;
const REQUEST_SEED: u64 = 285;
const MIB: usize = 1 << 20;
const WINDOW: usize = 64 * 1024;
const PUBLISHER_BUDGET: u64 = 1 << 30;
const READER_BUDGET: u64 = 64 << 20;
const SCAN: &str = "scan.bin";
const PATCH: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

struct Draw {
    data: u64,
    request: u64,
    paired: Vec<u64>,
}

impl Default for Draw {
    fn default() -> Self {
        Self {
            data: DATA_SEED,
            request: REQUEST_SEED,
            paired: DEFAULT_PR_SMOKE_SEEDS.to_vec(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Case {
    Quick,
    PersonalWeb { tiny: bool },
    Edits,
    Parts,
    Million,
    History,
    Fill,
    Chunks,
    Hybrid,
    Sizes,
    Trees,
    Combined,
    Catalogs,
    Manifests,
    Parallel,
    Batch,
}

impl Case {
    fn operation(self, request: &Request) -> &'static str {
        match self {
            Self::PersonalWeb { .. } => personal_web::operation(request),
            _ => request.kind(),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Quick => "quick",
            Self::PersonalWeb { tiny: true } => "personal-web-tiny",
            Self::PersonalWeb { tiny: false } => "personal-web",
            Self::Edits => "edits",
            Self::Parts => "parts",
            Self::Million => "million",
            Self::History => "history",
            Self::Fill => "fill",
            Self::Chunks => "chunks",
            Self::Hybrid => "hybrid",
            Self::Sizes => "sizes",
            Self::Trees => "trees",
            Self::Combined => "combined",
            Self::Catalogs => "catalogs",
            Self::Manifests => "manifests",
            Self::Parallel => "parallel",
            Self::Batch => "batch",
        }
    }
}

enum Origin {
    Import(Vec<(&'static str, Source)>),
    #[cfg(feature = "compression-trial")]
    EncodedMedia {
        tiny: bool,
    },
    Catalog(u32),
    Change(usize, Edit),
}

fn splice(path: &'static str, offset: usize, remove: usize, insert: &'static str) -> Edit {
    Edit::Splice {
        path,
        offset,
        remove,
        insert,
        copies: 1,
    }
}

struct Checkpoint {
    id: &'static str,
    origin: Origin,
    image: Image,
    inventory: Inventory,
    same_as: Option<usize>,
}

#[derive(Clone)]
struct Request {
    target: usize,
    path: String,
    op: Op,
    expected: Answer,
    fault: Option<Fault>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    Missing,
    Corrupt,
    DropOnce,
    Interrupt,
}

#[derive(Default)]
struct Workload {
    draw: Draw,
    checkpoints: Vec<Checkpoint>,
    requests: Vec<Request>,
}

impl Workload {
    fn add(&mut self, id: &'static str, origin: Origin) -> Result<usize, Error> {
        let image = match &origin {
            Origin::Import(inputs) => Image::import_with_seed(inputs, self.draw.data)?,
            #[cfg(feature = "compression-trial")]
            Origin::EncodedMedia { tiny } => compression::media::generate(*tiny, self.draw.data)?,
            Origin::Catalog(count) => Image::Catalog(*count),
            Origin::Change(parent, edit) => self.checkpoints[*parent]
                .image
                .edit_with_seed(*edit, self.draw.data)?,
        };
        let inventory = image.inventory();
        // Neither matching hashes nor matching file lists establish equality.
        let same_as = self.checkpoints.iter().position(|old| {
            old.inventory.entries == inventory.entries
                && old.inventory.bytes == inventory.bytes
                && old.image.entries().eq(image.entries())
        });
        let index = self.checkpoints.len();
        self.checkpoints.push(Checkpoint {
            id,
            origin,
            image,
            inventory,
            same_as,
        });
        Ok(index)
    }

    fn generate(case: Case) -> Result<Self, Error> {
        Self::generate_with(case, Draw::default())
    }

    fn generate_with(case: Case, draw: Draw) -> Result<Self, Error> {
        Self::generate_trial(case, draw, false)
    }

    fn generate_trial(case: Case, draw: Draw, adaptive: bool) -> Result<Self, Error> {
        use Edit::{Create, Remove, Rename};
        use Origin::{Catalog, Change, Import};
        use Source::{Binary, Directory, Fill, Text};

        let mut w = Self {
            draw,
            ..Self::default()
        };
        match case {
            Case::PersonalWeb { tiny } => return personal_web::generate(w, tiny),
            Case::Quick => {
                let town = INPUTS.map(|(path, text, copies)| (path, Text(text, copies)));
                w.add(FIXTURE_ID, Import(town.into()))?;
                w.add(
                    "pages",
                    Import(vec![
                        ("blank.txt", Text("", 1)),
                        ("tiny.txt", Text("A", 1)),
                        ("empty", Directory),
                        ("pages/short.txt", Fill(b'a', 4095)),
                        ("pages/exact.txt", Fill(b'b', 4096)),
                        ("pages/long.txt", Fill(b'c', 4097)),
                        ("copies/long.txt", Fill(b'c', 4097)),
                        (
                            "a/b/c/d/e/f/g/h/i/j/k/l/m/n/o/p/leaf.txt",
                            Text("leaf\n", 1),
                        ),
                        ("ledger.txt", Text("Reading room 42\n", 131_073)),
                        ("photo.bin", Binary(MIB + 17)),
                    ]),
                )?;
                let start = w.add(
                    "shelf",
                    Import(vec![
                        ("vacant", Directory),
                        ("folio.txt", Fill(b'A', 4096)),
                        ("copies/folio.txt", Fill(b'A', 4096)),
                    ]),
                )?;
                let note = w.add("note", Change(start, splice("folio.txt", 64, 0, PATCH)))?;
                w.add("note-undone", Change(note, splice("folio.txt", 64, 64, "")))?;
                let a = Text("first\n", 1);
                let b = Text("second\n", 1);
                let first = w.add("a-first", Change(start, Create("a.txt", a)))?;
                w.add("ordered", Change(first, Create("b.txt", b)))?;
                let reverse = w.add("b-first", Change(start, Create("b.txt", b)))?;
                let staged = w.add("staged", Change(reverse, Create("draft.txt", a)))?;
                let renamed = w.add("renamed", Change(staged, Rename("draft.txt", "a.txt")))?;
                let removed = w.add("without-empty", Change(renamed, Remove("vacant")))?;
                w.add("restored", Change(removed, Create("vacant", Directory)))?;
                w.add("names-255", Catalog(255))?;
                w.add("names-256", Catalog(256))?;
                w.add("names-257", Catalog(257))?;
            }
            Case::Edits => {
                let base = w.add(
                    "original",
                    Import(vec![(SCAN, Binary(8 * MIB)), ("index/empty", Directory)]),
                )?;
                w.add("overwrite", Change(base, splice(SCAN, 64, 64, PATCH)))?;
                let inserted = w.add("insert", Change(base, splice(SCAN, 64, 0, PATCH)))?;
                w.add(
                    "overwrite-via-insert",
                    Change(inserted, splice(SCAN, 128, 64, "")),
                )?;
                let undo = w.add("undo", Change(inserted, splice(SCAN, 64, 64, "")))?;
                let again = w.add("insert-again", Change(undo, splice(SCAN, 64, 0, PATCH)))?;
                w.add("undo-again", Change(again, splice(SCAN, 64, 64, "")))?;
                w.add("middle", Change(base, splice(SCAN, 4 * MIB, 64, PATCH)))?;
                w.add("end", Change(base, splice(SCAN, 8 * MIB - 64, 64, PATCH)))?;
            }
            Case::Parts => {
                for (id, size) in [("parts-255", 255), ("parts-256", 256), ("parts-257", 257)] {
                    w.add(id, Import(vec![("reel.bin", Fill(0x5a, size * MIB))]))?;
                }
            }
            Case::Million => {
                w.add("names-1000000", Catalog(1_000_000))?;
            }
            Case::History => history::populate(&mut w)?,
            Case::Fill => fill::populate(&mut w)?,
            Case::Chunks => chunks::populate(&mut w)?,
            Case::Hybrid => hybrid::populate(&mut w)?,
            Case::Sizes => sizes::populate(&mut w)?,
            Case::Trees => trees::populate(&mut w)?,
            Case::Combined => combined::populate(&mut w)?,
            Case::Catalogs => catalogs::populate(&mut w)?,
            Case::Manifests => manifests::populate(&mut w, adaptive)?,
            Case::Parallel | Case::Batch => parallel::populate(&mut w, adaptive)?,
        }
        w.schedule(case)?;
        Ok(w)
    }

    fn schedule(&mut self, case: Case) -> Result<(), Error> {
        let mut rng = ChaCha20Rng::from_seed_u64(self.draw.request);
        if case == Case::Combined {
            return combined::schedule(self, &mut rng);
        }
        if case == Case::Catalogs {
            return catalogs::schedule(self, &mut rng);
        }
        if case == Case::Manifests {
            return manifests::schedule(self, &mut rng);
        }
        if matches!(case, Case::Parallel | Case::Batch) {
            return parallel::schedule(self);
        }
        for (target, checkpoint) in self.checkpoints.iter().enumerate() {
            let mut ask = |path: &str, op: Op| -> Result<(), Error> {
                let expected = checkpoint.image.answer(path, &op)?;
                self.requests.push(Request {
                    target,
                    path: path.into(),
                    op,
                    expected,
                    fault: None,
                });
                Ok(())
            };
            match &checkpoint.image {
                Image::Catalog(count) => {
                    let hit = rng.gen_range_u64(0, u64::from(*count));
                    ask(&format!("item-{hit:06}"), Op::Lookup)?;
                    ask("item-missing", Op::Lookup)?;
                    ask("", Op::List(Some(32)))?;
                    ask("", Op::List(None))?;
                    ask(&format!("item-{:06}", count - 1), Op::Read)?;
                }
                Image::Tree(rows) => {
                    ask("", Op::List(None))?;
                    for (path, node) in rows {
                        match node {
                            Node::Directory => ask(path, Op::List(None))?,
                            Node::File(file) if case == Case::Sizes => {
                                if path == SCAN {
                                    for op in sizes::requests(checkpoint.id, file.len(), &mut rng) {
                                        ask(path, op)?;
                                    }
                                }
                            }
                            Node::File(file) if case == Case::Trees => {
                                for op in trees::requests(file.len(), &mut rng) {
                                    ask(path, op)?;
                                }
                            }
                            Node::File(file) if file.len() >= 8 * MIB => {
                                ask(path, Op::Lookup)?;
                                if matches!(case, Case::Fill | Case::Chunks | Case::Hybrid)
                                    && path == SCAN
                                {
                                    ask(path, Op::Read)?;
                                }
                                let tail = file.len() - WINDOW;
                                for (label, start) in [
                                    ("first_64_kib", 0),
                                    ("aligned_range", MIB),
                                    ("cross_boundary_range", MIB - WINDOW / 2),
                                    ("aligned_range", 4 * MIB),
                                    ("tail_range", tail),
                                    ("random_range", rng.gen_range_usize(0, tail + 1)),
                                ] {
                                    ask(path, Op::Range(start..start + WINDOW, label))?;
                                }
                            }
                            Node::File(file) => {
                                ask(path, Op::Read)?;
                                if matches!(case, Case::History | Case::Fill)
                                    && path == SCAN
                                    && file.len() >= MIB
                                {
                                    for range in history::ranges(file.len()) {
                                        ask(path, Op::Range(range, "history_range"))?;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        // Cite the original again after visiting all descendants.
        let original = &self.checkpoints[0];
        if original.id == "original" {
            let path = &original.inventory.largest.0;
            self.requests.push(Request {
                target: 0,
                path: path.clone(),
                op: Op::Read,
                expected: original.image.answer(path, &Op::Read)?,
                fault: None,
            });
        }
        Ok(())
    }

    fn json(&self, case: Case) -> Json {
        let id = |index: usize| Json::string(self.checkpoints[index].id);
        let checkpoints = self.checkpoints.iter().map(|c| {
            let input = match &c.origin {
                Origin::Import(paths) => object([(
                    "import",
                    Json::Array(
                        paths
                            .iter()
                            .map(|(path, source)| source.json(path))
                            .collect(),
                    ),
                )]),
                Origin::Catalog(count) => object([("catalog", Json::uint((*count).into()))]),
                #[cfg(feature = "compression-trial")]
                Origin::EncodedMedia { tiny } => compression::media::description(*tiny, &c.image),
                Origin::Change(parent, edit) => {
                    object([("from", id(*parent)), ("edit", edit.json())])
                }
            };
            object([
                ("id", Json::string(c.id)),
                ("input", input),
                ("entries", Json::uint(c.inventory.entries as u64)),
                ("content_bytes", Json::uint(c.inventory.bytes)),
                ("logical_sha256", Json::string(&c.inventory.sha256)),
                ("same_as", c.same_as.map_or(Json::Null, id)),
            ])
        });
        let requests = self.requests.iter().map(|r| {
            let mut request = object([
                ("checkpoint", id(r.target)),
                ("path", Json::string(&r.path)),
                ("op", r.op.json()),
                ("expected", r.expected.json()),
            ]);
            if matches!(case, Case::PersonalWeb { .. })
                && let Json::Object(fields) = &mut request
            {
                fields.insert("operation".into(), Json::string(case.operation(r)));
            }
            request
        });
        let faults = self.requests.iter().enumerate().filter_map(|(i, r)| {
            let fault = match r.fault? {
                Fault::Missing => "not_found",
                Fault::Corrupt => "corrupt_bytes",
                Fault::DropOnce => "drop_first_attempt",
                Fault::Interrupt => "cancel_after_1ms",
            };
            Some(object([
                ("target_index", Json::uint(i as u64)),
                ("phase", Json::string("one_shot")),
                ("object", Json::string(r.fault_point(case).name())),
                ("fault", Json::string(fault)),
            ]))
        });
        let mut workload = object([
            ("corpus", Json::string(VERSION)),
            ("case", Json::string(case.name())),
            ("data_seed", Json::uint(self.draw.data)),
            ("request_seed", Json::uint(self.draw.request)),
            (
                "paired_seeds",
                Json::Array(self.draw.paired.iter().copied().map(Json::uint).collect()),
            ),
            (
                "host_budgets_bytes",
                object([
                    ("publisher", Json::uint(PUBLISHER_BUDGET)),
                    ("reader", Json::uint(READER_BUDGET)),
                ]),
            ),
            ("failure_schedule", Json::Array(faults.collect())),
            ("checkpoints", Json::Array(checkpoints.collect())),
            ("requests", Json::Array(requests.collect())),
        ]);
        if let Case::PersonalWeb { tiny } = case
            && let Json::Object(fields) = &mut workload
        {
            fields.insert("access_schedule".into(), personal_web::schedule(tiny));
        }
        workload
    }
}

#[derive(Clone)]
struct Report {
    summary: String,
    json: Json,
    passed: bool,
}

impl Report {
    fn finish(self, output: Option<&Path>) -> Result<(), Error> {
        if let Some(path) = output {
            fs::write(path, self.json.to_canonical_pretty()?)
                .map_err(|e| format!("failed to write '{}': {e}", path.display()))?;
        }
        print!("{}", self.summary);
        if !self.passed {
            return Err(
                "filesystem identity gate failed; failing layouts are comparison-only".into(),
            );
        }
        Ok(())
    }
}

fn hash(value: &Json) -> Result<String, Error> {
    Ok(sha256_hex(value.to_canonical_compact()?.as_bytes()))
}

fn build_fingerprint() -> Result<Json, Error> {
    Ok(object([
        (
            "simulator_version",
            Json::string(crate::scorecard::SIMULATOR_VERSION),
        ),
        ("os", Json::string(std::env::consts::OS)),
        ("arch", Json::string(std::env::consts::ARCH)),
        ("debug_assertions", Json::Bool(cfg!(debug_assertions))),
        (
            "executable_sha256",
            Json::string(sha256_hex(&fs::read(std::env::current_exe()?)?)),
        ),
        (
            "cargo_lock_sha256",
            Json::string(sha256_hex(include_bytes!("../../../../Cargo.lock"))),
        ),
        (
            "toolchain_sha256",
            Json::string(sha256_hex(include_bytes!(
                "../../../../rust-toolchain.toml"
            ))),
        ),
    ]))
}

fn ready<T>(run: impl Future<Output = Result<T, Error>>) -> Result<T, Error> {
    let Poll::Ready(result) = pin!(run).poll(&mut Context::from_waker(Waker::noop())) else {
        return Err("in-memory corpus reader unexpectedly blocked".into());
    };
    result
}

#[derive(Clone)]
struct Corpus {
    inputs: Json,
    fingerprint: String,
    requests: Vec<Request>,
    controls: Vec<flat::Control>,
}

impl Corpus {
    fn adaptive(case: Case, draw: Draw) -> Result<Self, Error> {
        let workload = Workload::generate_trial(case, draw, true)?;
        if !matches!(
            case,
            Case::Combined | Case::Batch | Case::PersonalWeb { .. }
        ) {
            return Self::checked(case, workload);
        }
        let inputs = workload.json(case);
        let fingerprint = hash(&inputs)?;
        let controls = ready(combined::matrix(case, &workload))?;
        Ok(Self {
            inputs,
            fingerprint,
            requests: workload.requests,
            controls,
        })
    }

    fn checked(case: Case, workload: Workload) -> Result<Self, Error> {
        if matches!(
            case,
            Case::History | Case::Fill | Case::Chunks | Case::Hybrid
        ) {
            return Err(format!(
                "{} is a local corpus case; run filesystem-corpus --case {}",
                case.name(),
                case.name()
            )
            .into());
        }
        let inputs = workload.json(case);
        let fingerprint = hash(&inputs)?;
        let controls = match case {
            Case::Combined => ready(combined::check(&workload))?,
            Case::Catalogs => ready(catalogs::check(&workload))?,
            Case::Manifests => ready(manifests::check(&workload))?,
            Case::Parallel | Case::Batch => vec![ready(combined::replayed(
                case,
                combined::REFERENCE,
                &workload,
            ))?],
            Case::Trees => ready(trees::check(&workload))?,
            Case::Sizes => ready(sizes::check(&workload))?,
            _ => vec![ready(flat::check(case, &workload))?],
        };
        Ok(Self {
            inputs,
            fingerprint,
            requests: workload.requests,
            controls,
        })
    }
}

fn layout_report(controls: Vec<flat::Control>) -> Report {
    let passed = controls.iter().all(|c| c.report.passed);
    let summary = controls.iter().map(|c| c.report.summary.as_str()).collect();
    let layouts = controls.into_iter().map(|c| c.report.json).collect();
    Report {
        summary,
        passed,
        json: object([("layouts", Json::Array(layouts))]),
    }
}

pub(crate) fn execute(case: Case, output: Option<&Path>) -> Result<(), Error> {
    let workload = Workload::generate(case)?;
    let inputs = workload.json(case);
    let fingerprint = hash(&inputs)?;
    let (section, control) = match case {
        Case::History => ("history_independence", ready(history::check(&workload))?),
        Case::Fill => ("fill_factors", ready(fill::check(&workload))?),
        Case::Chunks => ("chunking", ready(chunks::check(&workload))?),
        Case::Hybrid => ("rechunking", ready(hybrid::check(&workload))?),
        Case::Sizes => ("file_sizes", layout_report(ready(sizes::check(&workload))?)),
        Case::Trees => ("file_trees", layout_report(ready(trees::check(&workload))?)),
        Case::Combined => (
            "combined",
            layout_report(ready(combined::check(&workload))?),
        ),
        Case::Catalogs => (
            "directory_layouts",
            layout_report(ready(catalogs::check(&workload))?),
        ),
        Case::Manifests => (
            "file_manifests",
            layout_report(ready(manifests::check(&workload))?),
        ),
        _ => ("control", ready(flat::check(case, &workload))?.report),
    };
    if let Some(path) = output {
        let report = object([
            ("schema_version", Json::uint(1)),
            ("kind", Json::string("filesystem_corpus")),
            ("fixture_sha256", Json::string(&fingerprint)),
            ("workload", inputs),
            (section, control.json),
        ]);
        fs::write(path, report.to_canonical_pretty()?)
            .map_err(|e| format!("failed to write '{}': {e}", path.display()))?;
    }
    println!(
        "{VERSION} {} {fingerprint} (local control only, not scored)",
        case.name()
    );
    print!("{}", control.summary);
    if !control.passed {
        return Err("filesystem identity gate failed; see history comparison diagnostics".into());
    }
    Ok(())
}
