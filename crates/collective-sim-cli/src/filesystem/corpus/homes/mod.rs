//! SCX W2: W1 citations on HE-11's physical disks. Only the driver sees
//! the placement, the independently planned proofs and the answer bytes.

mod network;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use collective_object::Cid;
use collective_storage::pin_record_bytes;

use super::graph::{Graph, Objects, Profile};
use super::{
    Answer, Case, Draw, Edit, Error, Json, MIB, Origin, Request, Workload, flat, hash, object,
    ready,
};
use crate::config::LinkProfileConfig;
use crate::hosting::personal_web::workload::{
    DESKTOP, DEVICES, Disks, HOMES, LAPTOP, N, PARTNER_A, PARTNER_B, SERVER, TARGETS, WINDOWS,
    disk_names, partner,
};
use crate::hosting::personal_web::{bounded, coverage::domains};
use crate::scorecard::NANOS_PER_SEC;
use crate::suite::SuiteTier;

pub(crate) use network::run;

pub(crate) const SLEEP: u64 = 10 * NANOS_PER_SEC;
pub(crate) const WAKE: u64 = 40 * NANOS_PER_SEC;
pub(crate) const LOSS_NS: u64 = 120 * NANOS_PER_SEC;
pub(crate) const DEADLINE: u64 = LOSS_NS + NANOS_PER_SEC;
pub(crate) const REREAD: u64 = 150 * NANOS_PER_SEC;
pub(crate) const CUT: u64 = 180 * NANOS_PER_SEC;
pub(crate) const PHASES: [&str; 3] = ["offline", "reconnected", "after_loss"];
pub(crate) const GAP: &str = "[INVARIANT_FAIL] inconsistent personal web evidence";

#[derive(Clone, Copy)]
pub(crate) struct Arm {
    pub name: &'static str,
    pub disks: usize,
    pub lost: Disks,
    pub backup: usize,
}

pub(crate) const ARMS: [Arm; 3] = [
    Arm {
        name: "sam_device_loss",
        disks: PARTNER_A,
        lost: 1 << LAPTOP,
        backup: DESKTOP,
    },
    Arm {
        name: "two_homes_device_loss",
        disks: N,
        lost: 1 << LAPTOP,
        backup: partner(0),
    },
    Arm {
        name: "two_homes_home_loss",
        disks: N,
        lost: WINDOWS[3].lost,
        backup: partner(0),
    },
];

impl Arm {
    pub(crate) fn named(name: Option<&str>) -> Result<Self, Error> {
        ARMS.into_iter()
            .find(|a| Some(a.name) == name)
            .ok_or_else(|| GAP.into())
    }

    pub(crate) fn home_loss(self) -> bool {
        self.lost == WINDOWS[3].lost
    }

    pub(crate) fn sites(self) -> u32 {
        domains((1 << self.disks) - 1)
    }

    fn reader(self, phase: usize, question: &Question) -> usize {
        if phase != 2 {
            LAPTOP
        } else if self.home_loss() {
            PARTNER_B
        } else if question.checkpoint == "album" {
            DESKTOP
        } else {
            SERVER
        }
    }
}

struct Question {
    checkpoint: &'static str,
    index: usize,
    request: Request,
    graph: Graph,
    proof: Vec<Cid>,
}

impl Question {
    fn description(&self) -> Json {
        object([
            ("request_index", Json::uint(self.index as u64)),
            (
                "operation",
                Json::string(super::personal_web::operation(&self.request)),
            ),
            ("checkpoint", Json::string(self.checkpoint)),
            ("root_cid", Json::string(self.graph.root.cid().to_text())),
            (
                "edition_objects",
                Json::uint(self.graph.objects.len() as u64),
            ),
            ("reachable_sha256", Json::string(self.graph.digest())),
            ("path", Json::string(&self.request.path)),
            ("op", self.request.op.json()),
            ("answer", self.request.expected.json()),
            (
                "proof",
                Json::Array(
                    self.proof
                        .iter()
                        .map(|c| Json::string(c.to_text()))
                        .collect(),
                ),
            ),
        ])
    }
}

/// The cut is at a flush, never at a request or a peer's claim.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Cut {
    Initial,
    Sleeping,
    Edited,
    Synced,
    Lost,
    Repaired,
}

#[derive(Default, PartialEq, Eq)]
struct Inventory {
    objects: BTreeMap<Cid, Disks>,
    pins: BTreeMap<Cid, Disks>,
}

impl Inventory {
    fn access(
        &self,
        fixture: &Fixture,
        arm: Arm,
        links: &LinkProfileConfig,
        i: usize,
    ) -> Result<Access, Error> {
        let phase = fixture.phase(i);
        let q = &fixture.questions[i % fixture.questions.len()];
        let caller = arm.reader(phase, q);
        let cohort = DEVICES[caller].cohort(&links.name);
        let (line, _) = links.resolve_cohort(Some(cohort), None)?;
        let mut routes = 1 << caller;
        if phase != 0 {
            for (slot, device) in DEVICES[..arm.disks].iter().enumerate() {
                let (dest, mode) = links.resolve_cohort(Some(device.cohort(&links.name)), None)?;
                if line.can_dial_direct() && dest.accepts_direct_inbound(mode)
                    || line.can_dial_tor() && dest.accepts_tor_inbound(mode)
                {
                    routes |= 1 << slot;
                }
            }
        }
        let missing = q
            .proof
            .iter()
            .position(|cid| self.holders(cid) & routes == 0);
        let found = missing.unwrap_or(q.proof.len());
        let local_hits = q.proof[..found]
            .iter()
            .filter(|cid| self.holders(cid) & (1 << caller) != 0)
            .count() as u64;
        let result = if missing.is_some() {
            "unavailable"
        } else if q.request.expected == Answer::Absent {
            "proven_absent"
        } else {
            "verified"
        };
        Ok(Access {
            key: object([
                ("phase", Json::string(PHASES[phase])),
                ("request_index", Json::uint(q.index as u64)),
                ("reader", Json::string(DEVICES[caller].name)),
                ("cohort", Json::string(cohort)),
                ("holdings", self.proof(q, routes)),
                (
                    "unavailable_cid",
                    missing.map_or(Json::Null, |at| Json::string(q.proof[at].to_text())),
                ),
                (
                    "unavailable_reason",
                    missing.map_or(Json::Null, |at| {
                        Json::string(if phase == 0 {
                            "not_retained_offline"
                        } else if self.holders(&q.proof[at]) == 0 {
                            "missing_object"
                        } else {
                            "no_route"
                        })
                    }),
                ),
            ]),
            answer: if missing.is_some() {
                Json::Null
            } else {
                q.request.expected.json()
            },
            result,
            lookups: found + usize::from(missing.is_some()),
            local_hits,
            remote: found as u64 - local_hits,
            caller,
            file_bytes: match &q.request.expected {
                Answer::Bytes(b) => Some(b.len() as u64),
                _ => None,
            },
        })
    }

    fn add(&mut self, disk: usize, cid: &Cid) {
        *self.objects.entry(cid.clone()).or_default() |= 1 << disk;
    }

    fn pin(&mut self, disk: usize, graph: &Graph) {
        for cid in graph.objects.keys() {
            self.add(disk, cid);
        }
        *self.pins.entry(graph.root.cid().clone()).or_default() |= 1 << disk;
    }

    fn on(&self, disk: usize) -> impl Iterator<Item = &Cid> {
        self.objects
            .iter()
            .filter_map(move |(cid, mask)| (mask & (1 << disk) != 0).then_some(cid))
    }

    fn pinned(&self, disk: usize) -> BTreeSet<Cid> {
        self.pins
            .iter()
            .filter_map(|(cid, mask)| (mask & (1 << disk) != 0).then_some(cid.clone()))
            .collect()
    }

    fn holders(&self, cid: &Cid) -> Disks {
        self.objects.get(cid).copied().unwrap_or(0)
    }

    fn complete(&self, graph: &Graph) -> Disks {
        graph
            .objects
            .keys()
            .fold(Disks::MAX, |all, cid| all & self.holders(cid))
    }

    fn snapshot(&self, fixture: &Fixture, arm: Arm, cut: Cut, at: u64) -> Result<Json, Error> {
        let old = self.complete(&fixture.questions[0].graph);
        let new = self.complete(&fixture.questions[1].graph);
        let protected = (old & new).count_ones() >= TARGETS[0] && domains(old & new) == arm.sites();
        if protected != matches!(cut, Cut::Synced | Cut::Repaired) {
            return Err("[INVARIANT_FAIL] unexpected blog protection at replica cut".into());
        }
        let objects = self.objects.iter().map(|(cid, &mask)| {
            Json::Array(vec![
                Json::string(cid.to_text()),
                Json::uint(mask.into()),
                Json::uint(self.pins.get(cid).copied().unwrap_or(0).into()),
            ])
        });
        Ok(object([
            ("at_ns", Json::uint(at)),
            (
                "event",
                Json::string(match cut {
                    Cut::Initial => "initial",
                    Cut::Sleeping => "laptop_asleep",
                    Cut::Edited => "offline_correction",
                    Cut::Synced => "reconnected",
                    Cut::Lost => "loss",
                    Cut::Repaired => "repair_flushed",
                }),
            ),
            (
                "flushed_inventory_sha256",
                Json::string(hash(&Json::Array(objects.collect()))?),
            ),
            ("old_blog", disk_names(old)),
            ("corrected_blog", disk_names(new)),
            ("both_editions", disk_names(old & new)),
            ("independent_sites", Json::uint(domains(old & new).into())),
            ("blog_target_met", Json::Bool(protected)),
        ]))
    }

    fn proof(&self, question: &Question, routes: Disks) -> Json {
        let masks: Vec<_> = question.proof.iter().map(|cid| self.holders(cid)).collect();
        let whole = self.complete(&question.graph);
        let other = whole & !WINDOWS[3].lost;
        object([
            (
                "holders_by_lookup",
                Json::Array(masks.iter().copied().map(disk_names).collect()),
            ),
            ("path_in_union", Json::Bool(masks.iter().all(|&m| m != 0))),
            (
                "path_reachable",
                Json::Bool(masks.iter().all(|&m| m & routes != 0)),
            ),
            (
                "whole_path_disks",
                disk_names(masks.iter().fold(Disks::MAX, |a, m| a & m)),
            ),
            (
                "edition_in_union",
                Json::Bool(
                    question
                        .graph
                        .objects
                        .keys()
                        .all(|cid| self.holders(cid) != 0),
                ),
            ),
            ("complete_edition_disks", disk_names(whole)),
            ("independent_sites", Json::uint(domains(whole).into())),
            ("complete_at_other_home", disk_names(other)),
        ])
    }
}

pub(crate) struct Access {
    pub key: Json,
    pub answer: Json,
    pub result: &'static str,
    pub lookups: usize,
    pub local_hits: u64,
    pub remote: u64,
    pub caller: usize,
    pub file_bytes: Option<u64>,
}

pub(crate) struct Fixture {
    tiny: bool,
    pub workload: String,
    pub description: Json,
    questions: Vec<Question>,
    objects: Objects,
    correction: Edit,
}

// Only immutable generated inputs are shared. Every seed and replay gets
// new hosts, stores, links, counters and a fresh offline edit.
pub(crate) fn fixture(tiny: bool) -> Result<&'static Fixture, Error> {
    static SMALL: OnceLock<Result<Fixture, String>> = OnceLock::new();
    static LARGE: OnceLock<Result<Fixture, String>> = OnceLock::new();
    let cell = if tiny { &SMALL } else { &LARGE };
    cell.get_or_init(|| Fixture::new(tiny).map_err(|e| e.to_string()))
        .as_ref()
        .map_err(|e| e.clone().into())
}

impl Fixture {
    fn new(tiny: bool) -> Result<Self, Error> {
        let case = Case::PersonalWeb { tiny };
        let tier = if tiny {
            SuiteTier::Smoke
        } else {
            SuiteTier::Full
        };
        let work = Workload::generate_with(
            case,
            Draw {
                paired: tier.default_seeds().to_vec(),
                ..Draw::default()
            },
        )?;
        let workload = hash(&work.json(case))?;
        let control = ready(flat::check(case, &work))?;
        if !control.report.passed {
            return Err("[INVARIANT_FAIL] personal web public history mismatch".into());
        }
        let select = |checkpoint, kind, last| -> Result<Question, Error> {
            let mut rows = work.requests.iter().enumerate().filter(|(_, r)| {
                work.checkpoints[r.target].id == checkpoint
                    && case.operation(r) == kind
                    && r.fault.is_none()
            });
            let (index, request) = if last { rows.next_back() } else { rows.next() }.ok_or(GAP)?;
            let graph = control.graphs[request.target].as_ref().ok_or(GAP)?.clone();
            let proof = request.planned_lookups(&graph)?;
            Ok(Question {
                checkpoint,
                index,
                request: request.clone(),
                graph,
                proof,
            })
        };
        let mut questions = vec![
            select("blog", "blog_post", false)?,
            select("correction", "blog_post", false)?,
            select("album", "lookup_miss", false)?,
            select("album", "photo_read", false)?,
            select("video", "video_boundary", false)?,
        ];
        if !tiny {
            questions.push(select("video", "video_boundary", true)?);
        }
        let Origin::Change(parent, correction) =
            work.checkpoints[questions[1].request.target].origin
        else {
            return Err(GAP.into());
        };
        if parent != questions[0].request.target
            || questions[0].request.expected == questions[1].request.expected
            || questions[4].proof.len() != 5
        {
            return Err(GAP.into());
        }
        let mut objects = Objects::new();
        for q in &questions {
            objects.extend(q.graph.objects.clone());
        }
        let description = object([
            ("case", Json::string(case.name())),
            ("corpus_sha256", Json::string(&workload)),
            ("encoding", Json::string(Profile::Flat.id())),
            ("history_checked", Json::Bool(true)),
            (
                "questions",
                Json::Array(questions.iter().map(Question::description).collect()),
            ),
            ("phases", Json::Array(PHASES.map(Json::string).into())),
            ("sleep_ns", Json::uint(SLEEP)),
            ("wake_ns", Json::uint(WAKE)),
            ("loss_ns", Json::uint(LOSS_NS)),
            ("repair_deadline_ns", Json::uint(DEADLINE)),
            ("reread_ns", Json::uint(REREAD)),
            ("end_ns", Json::uint(CUT)),
        ]);
        Ok(Self {
            tiny,
            workload,
            description,
            questions,
            objects,
            correction,
        })
    }

    pub(crate) fn attempts(&self) -> usize {
        self.questions.len() * PHASES.len()
    }

    pub(crate) fn budget(&self, disk: usize) -> u64 {
        match disk {
            SERVER | PARTNER_A | PARTNER_B => {
                if self.tiny {
                    4 * MIB as u64
                } else {
                    32 * MIB as u64
                }
            }
            _ => bounded::BUDGET,
        }
    }

    pub(crate) fn placement(&self, arm: Arm) -> Result<Json, Error> {
        let devices = DEVICES[..arm.disks].iter().enumerate().map(|(i, d)| {
            object([
                ("device", Json::string(d.name)),
                ("home", Json::string(HOMES[d.home])),
                ("budget_bytes", Json::uint(self.budget(i))),
            ])
        });
        Ok(object([
            ("devices", Json::Array(devices.collect())),
            ("blog_copies", Json::uint(TARGETS[0].into())),
            ("blog_sites", Json::uint(arm.sites().into())),
            ("blog_backup", Json::string(DEVICES[arm.backup].name)),
            ("lost", disk_names(arm.lost)),
            ("initial", self.snapshot(arm, Cut::Initial, 0)?),
        ]))
    }

    pub(crate) fn file_attempts(&self) -> u64 {
        (self
            .questions
            .iter()
            .filter(|q| matches!(q.request.expected, Answer::Bytes(_)))
            .count()
            * PHASES.len()) as u64
    }

    pub(crate) fn missing_for_copy(&self, arm: Arm, repair: bool) -> u64 {
        let (before, after, disk) = if repair {
            (Cut::Lost, Cut::Repaired, SERVER)
        } else {
            (Cut::Edited, Cut::Synced, arm.backup)
        };
        let prior = self.inventory(arm, before);
        self.inventory(arm, after)
            .on(disk)
            .filter(|cid| prior.holders(cid) & (1 << disk) == 0)
            .count() as u64
    }

    pub(crate) fn snapshot(&self, arm: Arm, cut: Cut, at: u64) -> Result<Json, Error> {
        self.inventory(arm, cut).snapshot(self, arm, cut, at)
    }

    pub(crate) fn phase(&self, i: usize) -> usize {
        i / self.questions.len()
    }

    pub(crate) fn access(
        &self,
        arm: Arm,
        links: &LinkProfileConfig,
        i: usize,
    ) -> Result<Access, Error> {
        let phase = self.phase(i);
        let cut = [Cut::Edited, Cut::Synced, Cut::Repaired][phase];
        self.inventory(arm, cut).access(self, arm, links, i)
    }

    fn inventory(&self, arm: Arm, cut: Cut) -> Inventory {
        let mut inv = Inventory::default();
        let [old, corrected, miss, photo, video, ..] = self.questions.as_slice() else {
            unreachable!()
        };
        for disk in [LAPTOP, arm.backup] {
            inv.pin(disk, &old.graph);
        }
        if cut >= Cut::Edited {
            inv.pin(LAPTOP, &corrected.graph);
        }
        if cut >= Cut::Synced {
            inv.pin(arm.backup, &corrected.graph);
        }
        for cid in &photo.proof {
            inv.add(DESKTOP, cid);
        }
        for cid in &miss.proof {
            inv.add(LAPTOP, cid);
            if arm.disks == N {
                inv.add(PARTNER_B, cid);
            }
        }

        inv.pin(SERVER, &video.graph);
        // The laptop has the manifest but not the two crossing parts. Maya
        // has the entire graph in union, never a second complete disk.
        for cid in &video.proof[..video.proof.len() - 2] {
            inv.add(LAPTOP, cid);
        }
        if arm.disks == N {
            for cid in video.graph.objects.keys() {
                inv.add(
                    if Some(cid) == video.proof.last() {
                        PARTNER_B
                    } else {
                        PARTNER_A
                    },
                    cid,
                );
            }
        }
        if cut >= Cut::Lost {
            for map in [&mut inv.objects, &mut inv.pins] {
                map.retain(|_, mask| {
                    *mask &= !arm.lost;
                    *mask != 0
                });
            }
        }
        if cut == Cut::Repaired && !arm.home_loss() {
            for q in [old, corrected] {
                inv.pin(SERVER, &q.graph);
            }
        }
        inv
    }

    pub(crate) fn storage(&self, arm: Arm, cut: Cut, disk: usize) -> (u64, u64) {
        let inv = self.inventory(arm, cut);
        let pins = inv.pinned(disk);
        let bytes = inv
            .on(disk)
            .map(|cid| self.objects[cid].len() as u64)
            .sum::<u64>()
            + pins.iter().map(pin_record_bytes).sum::<u64>();
        (bytes, pins.len() as u64)
    }

    pub(crate) fn budget_example(&self, arm: Arm) -> Json {
        let video = &self.questions[4];
        let bytes = self.objects[video.proof.last().expect("nonempty range proof")].len() as u64;
        object([
            ("device", Json::string(DEVICES[LAPTOP].name)),
            ("budget_bytes", Json::uint(bounded::BUDGET)),
            (
                "free_bytes",
                Json::uint(bounded::BUDGET - self.storage(arm, Cut::Initial, LAPTOP).0),
            ),
            ("one_missing_object_bytes", Json::uint(bytes)),
            ("outcome", Json::string("infeasible_capacity")),
        ])
    }
}
