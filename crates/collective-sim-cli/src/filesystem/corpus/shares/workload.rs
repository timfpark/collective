//! PW E3. Freeze one sequence of approvals, requests and faults for the
//! simulator and the installed preview. Only the driver has this oracle.

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_fs::draft::snapshot::{SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_object::{Cid, FormatPolicy};

use super::super::graph::{Graph, Objects};
use super::super::membership::Population;
use super::super::{Answer, Draw, MIB, Op, ready};
use super::{Arm, Error, Json, SLOTS, check, hash, object};
use crate::config::sha256_hex;

pub(super) const PAGE: &str = "page-07.txt";
pub(super) const NOTES: &str = "archive/notes.txt";
pub(super) const NAMES: [&str; SLOTS + 1] = ["offer0", "offer1", "offer2", "offer3", "extra"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Layout {
    Overlap,
    Identical,
    Disjoint,
}

impl Layout {
    pub fn name(self) -> &'static str {
        match self {
            Self::Overlap => "overlapping",
            Self::Identical => "identical",
            Self::Disjoint => "disjoint",
        }
    }
}

#[derive(Clone)]
pub(super) struct Tree {
    pub root: Cid,
    pub objects: Objects,
    pub page: Arc<[u8]>,
    pub notes: Arc<[u8]>,
}

fn file(graph: &Graph, path: &str) -> Result<Vec<u8>, Error> {
    let Answer::Bytes(bytes) = ready(graph.answer(path, &Op::Read))? else {
        return Err("missing SCM-2 file".into());
    };
    Ok(bytes)
}

impl Tree {
    /// Keep SCM-2's page and shared archive, sizing them to exactly 1 MiB
    /// before encoding. Vary the notes only for disjoint and replacement trees.
    fn new(graph: &Graph, distinct: Option<usize>, seed: u64) -> Result<Self, Error> {
        let mut page = file(graph, PAGE)?;
        page.resize(4096, b' ');
        let mut notes = file(graph, NOTES)?;
        notes.truncate(MIB - page.len());
        notes[..8].copy_from_slice(&seed.to_le_bytes());
        if let Some(id) = distinct {
            notes[8..16].copy_from_slice(&(id as u64).to_le_bytes());
        }
        let snapshot = build_snapshot(
            &[
                SnapshotEntry::File {
                    path: PAGE,
                    bytes: &page,
                },
                SnapshotEntry::File {
                    path: NOTES,
                    bytes: &notes,
                },
            ],
            SnapshotLimits {
                max_entries: 3,
                max_content_bytes: MIB as u64,
            },
            FormatPolicy::AllowDraft,
        )?;
        Ok(Self {
            root: snapshot.root().cid().clone(),
            objects: snapshot
                .objects()
                .iter()
                .map(|o| (o.cid().clone(), Arc::from(o.raw_bytes())))
                .collect(),
            page: page.into(),
            notes: notes.into(),
        })
    }

    pub fn bytes(&self) -> u64 {
        self.objects.values().map(|raw| raw.len() as u64).sum()
    }

    pub fn large(&self) -> &Cid {
        self.objects
            .iter()
            .max_by_key(|(_, raw)| raw.len())
            .expect("nonempty tree")
            .0
    }

    pub fn ordered(&self) -> impl Iterator<Item = &Cid> {
        std::iter::once(&self.root).chain(self.objects.keys().filter(|c| *c != &self.root))
    }

    fn manifest(&self) -> Json {
        object([
            ("root", Json::string(self.root.to_text())),
            ("encoded_bytes", Json::uint(self.bytes())),
            ("page_sha256", Json::string(sha256_hex(&self.page))),
            ("notes_sha256", Json::string(sha256_hex(&self.notes))),
            (
                "get_in_order",
                Json::Array(
                    self.ordered()
                        .map(|cid| Json::string(cid.to_text()))
                        .collect(),
                ),
            ),
        ])
    }
}

pub(super) struct Workload {
    pub seed: u64,
    pub layout: Layout,
    pub offers: Vec<Tree>,
    pub extra: Tree,
    pub music: Tree,
    pub steps: Vec<Step>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Review {
    Approve,
    Decline,
    Full,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Read {
    Join,
    Corrupt,
    Cold,
    Warm,
    Leave,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Expect {
    Exact,
    Absent,
    Busy,
    Closed,
}

pub(super) enum Step {
    Sample(&'static str),
    Offer(usize, Review, bool),
    Idle,
    Transfer,
    Reader(Read),
    Get(usize, Cid, Expect),
    Stall,
    Withdraw(usize, bool),
    Stop,
}

impl Step {
    pub fn json(&self) -> Json {
        let name = |n: usize| Json::string(NAMES[n]);
        Json::Array(match self {
            Self::Sample(label) => vec![Json::string("sample"), Json::string(*label)],
            Self::Offer(slot, decision, extra) => vec![
                Json::string("offer"),
                name(*slot),
                if *extra {
                    Json::string("extra")
                } else {
                    name(*slot)
                },
                Json::string(format!("{decision:?}")),
            ],
            Self::Idle => vec![Json::string("disconnected")],
            Self::Transfer => vec![Json::string("concurrent_get_in_order")],
            Self::Reader(op) => vec![Json::string("music"), Json::string(format!("{op:?}"))],
            Self::Get(slot, cid, expect) => vec![
                Json::string("get"),
                name(*slot),
                Json::string(cid.to_text()),
                Json::string(format!("{expect:?}")),
            ],
            Self::Stall => vec![Json::string("block_two_large_replies"), name(0)],
            Self::Withdraw(slot, stalled) => {
                vec![Json::string("withdraw"), name(*slot), Json::Bool(*stalled)]
            }
            Self::Stop => vec![Json::string("stop_and_check_release_with_any_live_route")],
        })
    }
}

impl Workload {
    pub fn new(count: usize, layout: Layout, seed: u64) -> Result<Self, Error> {
        check(count <= SLOTS, "fifth is a refusal, not a size")?;
        let population = Population::new(
            6,
            Draw {
                data: seed,
                ..Draw::default()
            },
        )?;
        let mut offers = Vec::<Tree>::new();
        for (i, ordinal) in [0, 2, 3, 4].into_iter().take(count).enumerate() {
            let tree = if i != 0 && layout == Layout::Identical {
                offers[0].clone()
            } else {
                Tree::new(
                    &population.member(ordinal)?.materialize()?,
                    (layout == Layout::Disjoint).then_some(i),
                    seed,
                )?
            };
            offers.push(tree);
        }
        let graph = population.member(1)?.materialize()?;
        let music = Tree {
            root: graph.root.cid().clone(),
            page: file(&graph, PAGE)?.into(),
            notes: Arc::from([]),
            objects: graph.objects,
        };
        let extra = Tree::new(&population.member(5)?.materialize()?, Some(SLOTS), seed)?;
        let mut work = Self {
            seed,
            layout,
            offers,
            music,
            extra,
            steps: Vec::new(),
        };
        work.steps = work.schedule();
        Ok(work)
    }

    fn schedule(&self) -> Vec<Step> {
        use Expect::*;
        use Review::*;
        use Step::*;
        let count = self.offers.len();
        let mut steps = vec![Sample("empty")];
        for (slot, &name) in NAMES.iter().take(count).enumerate() {
            steps.push(Offer(slot, Approve, false));
            steps.push(Sample(name));
        }
        steps.extend([Sample("before_idle"), Idle, Sample("idle")]);
        if count == 0 {
            steps.push(Stop);
            return steps;
        }
        if count == SLOTS {
            steps.extend([Offer(SLOTS, Full, true), Sample("after_refusal")]);
        }
        steps.extend([
            Transfer,
            Reader(Read::Join),
            Reader(Read::Corrupt),
            Reader(Read::Cold),
        ]);
        for (i, tree) in self.offers.iter().enumerate() {
            steps.push(Get(i, self.music.root.clone(), Absent));
            steps.push(Get(i, self.extra.root.clone(), Absent));
            let other = &self.offers[(i + 1) % count];
            if other.root != tree.root {
                steps.push(Get(i, other.root.clone(), Absent));
            }
            if !tree.objects.contains_key(other.large()) {
                steps.push(Get(i, other.large().clone(), Absent));
            }
        }
        let first = &self.offers[0];
        steps.extend([Stall, Sample("stalled"), Get(0, first.root.clone(), Busy)]);
        if count > 1 {
            steps.push(Get(1, self.offers[1].root.clone(), Exact));
        }
        steps.extend([
            Get(0, first.root.clone(), Busy),
            Withdraw(0, true),
            Sample("withdrawn"),
            Reader(Read::Warm),
            Offer(0, Decline, true),
            Sample("declined"),
        ]);
        if count > 1 {
            steps.push(Get(1, self.offers[1].large().clone(), Exact));
        }
        steps.extend([
            Offer(0, Approve, true),
            Get(0, self.extra.root.clone(), Closed),
            Get(0, first.root.clone(), Absent),
            Get(0, self.extra.root.clone(), Exact),
            Reader(Read::Leave),
            Sample("reused"),
            Withdraw(0, false),
            Offer(0, Approve, false),
            Sample("reattached"),
            Get(0, first.root.clone(), Exact),
        ]);
        for slot in 0..count {
            steps.push(Withdraw(slot, false));
        }
        steps.extend([
            Sample("drained"),
            Offer(0, Approve, false),
            Reader(Read::Join),
            Reader(Read::Cold),
            Sample("before_stop"),
            Stop,
        ]);
        steps
    }

    pub fn identity(&self) -> Result<Json, Error> {
        let union = distinct(self.offers.iter());
        let steps = Json::Array(self.steps.iter().map(Step::json).collect());
        Ok(object([
            ("seed", Json::uint(self.seed)),
            ("layout", Json::string(self.layout.name())),
            (
                "offers",
                Json::Array(self.offers.iter().map(Tree::manifest).collect()),
            ),
            ("extra", self.extra.manifest()),
            ("music", self.music.manifest()),
            ("unique_object_bytes", Json::uint(union)),
            (
                "authorized_set_bytes",
                Json::uint(self.offers.iter().map(Tree::bytes).sum()),
            ),
            ("operations_sha256", Json::string(hash(&steps)?)),
            ("operations", steps),
        ]))
    }
}

pub(super) fn distinct<'a>(trees: impl Iterator<Item = &'a Tree>) -> u64 {
    trees
        .flat_map(|t| t.objects.iter().map(|(cid, raw)| (cid, raw.len() as u64)))
        .collect::<BTreeMap<_, _>>()
        .values()
        .sum()
}

/// Expected live state is driver-only. Never route or answer a request from it.
#[derive(Default)]
pub(super) struct State<'a> {
    pub live: BTreeMap<usize, &'a Tree>,
    pub reader: Option<&'a Tree>,
}

impl<'a> State<'a> {
    pub fn apply(&mut self, work: &'a Workload, step: &Step) {
        match step {
            Step::Offer(i, Review::Approve, extra) => {
                self.live.insert(
                    *i,
                    if *extra {
                        &work.extra
                    } else {
                        &work.offers[*i]
                    },
                );
            }
            Step::Withdraw(i, _) => {
                self.live.remove(i);
            }
            Step::Reader(Read::Join) => self.reader = Some(&work.music),
            Step::Reader(Read::Leave) => self.reader = None,
            _ => {}
        }
    }

    pub fn on(&self, arm: Arm, owner: usize) -> impl Iterator<Item = (usize, &'a Tree)> {
        self.live
            .iter()
            .filter(move |(i, _)| arm.owner(**i) == owner)
            .map(|(&i, &t)| (i, t))
    }
}
