//! Bind the published SCM-2 identities and answers before either arm runs.
//! Fixed two-reader faults and ninth-admission probes run once per seed,
//! not as independent samples at every larger population.

use std::sync::Arc;

use collective_fs::draft::file::MAX_DATA_BYTES;
use collective_fs::draft::link::PublicLink;
use collective_fs::draft::membership::Limits;

use super::super::operations::{self, Phase, Step, join, page, step};
use super::super::{Archive, Draw, GENERATOR, Generation, Member, NOTES, PAGE, Population};
use super::network::{Providers, address};
use super::{CONTROL, Error, Json, STRESS, STRESS_CAP, check, hash, object};
use crate::config::sha256_hex;
use crate::filesystem::corpus::{Answer, Op, Request};

pub(super) struct Workload {
    pub requested: u32,
    pub bindings: Vec<(String, PublicLink)>,
    pub phases: Vec<Arc<Phase>>,
    pub sources: Providers,
    pub identity: Json,
    root_bytes: usize,
}

pub(super) fn link(member: &Member) -> Result<PublicLink, Error> {
    let hint = PublicLink::new(
        member.root.clone(),
        member.suggestion(),
        address(member.source),
    )
    .map_err(|e| format!("bad public link: {e:?}"))?;
    hint.to_string()
        .parse()
        .map_err(|e| format!("owner rejected link: {e:?}").into())
}

impl Workload {
    pub fn new(requested: u32, seeds: &[u64]) -> Result<Self, Error> {
        let stress = STRESS.contains(&requested);
        let population = Population::new(
            requested,
            Draw {
                paired: seeds.to_vec(),
                ..Draw::default()
            },
        )?;
        let Generation::Complete(fixture) = population.generate(requested)? else {
            return Err("truncated membership generator".into());
        };
        let fields = fixture.as_object().ok_or("missing SCM workload")?;
        let mut phases = phases(&population)?;
        if stress {
            phases.retain(|p| p.name == "catalog");
            phases[0]
                .steps
                .retain(|s| matches!(s.action, "idle_seconds" | "status"));
        }
        let schedule = Json::Array(phases.iter().cloned().map(Phase::json).collect());
        let sources = Providers::new();
        let notices = population.make(Archive::Notices)?;
        sources.put(notices.source, notices.inline)?;
        let count = requested.min(STRESS_CAP);
        let mut bindings = Vec::with_capacity(count as usize);
        let mut root_bytes = 0;
        let extra = match count {
            2 => 2, // revision and the busy joining neighbor
            CONTROL => 1,
            _ => 0,
        };
        for i in 0..count + extra {
            let mut member = population.make(Archive::at(i))?;
            if i == 0 {
                root_bytes = member.inline[&member.root].len();
            }
            if i < count {
                bindings.push((member.alias.clone(), link(&member)?));
            }
            if stress {
                // Only root admission and local controls are scheduled.
                member.inline.remove(&member.page);
            }
            let objects = if count == 2 && matches!(i, 0 | 2) {
                member.materialize()?.objects
            } else {
                member.inline
            };
            sources.put(member.source, objects)?;
        }
        let identity = object([
            ("generator", Json::string(GENERATOR)),
            ("synthetic_metadata", Json::uint(population.count.into())),
            ("data_seed", Json::uint(population.draw.data)),
            ("request_seed", Json::uint(population.draw.request)),
            ("fixture_sha256", Json::string(hash(&fixture)?)),
            ("input_sha256", fields["input_sha256"].clone()),
            ("operations_sha256", fields["operations_sha256"].clone()),
            ("schedule_sha256", Json::string(hash(&schedule)?)),
            (
                "pressure_cache_bytes",
                Json::opt_uint((count == 2).then_some(root_bytes as u64)),
            ),
        ]);
        Ok(Self {
            requested,
            bindings,
            phases: phases.into_iter().map(Arc::new).collect(),
            sources,
            identity,
            root_bytes,
        })
    }

    pub fn limits(&self, phase: &Phase) -> Limits {
        let mut limits = Limits::default();
        if phase.name == "pressure" {
            limits.cache_bytes = self.root_bytes;
        }
        limits
    }
}

pub(super) fn phases(population: &Population) -> Result<Vec<Phase>, Error> {
    let mut phases = operations::schedule(population)?;
    phases.retain(|phase| match phase.initial {
        "first_eight" => population.count == CONTROL,
        "empty" | "town_music_roots_only" => population.count == 2,
        _ => true,
    });
    if population.count == 2 {
        phases.extend(pressure(population)?);
    }
    Ok(phases)
}

pub(super) fn content(bytes: &[u8]) -> Json {
    object([
        ("bytes", Json::uint(bytes.len() as u64)),
        ("sha256", Json::string(sha256_hex(bytes))),
    ])
}

/// Extra matched cache checkpoints, hashed separately from public-membership-v1.
/// First deny an admission with the only root pinned, then let real LRU
/// pressure evict it. Finally drop a shared data leaf with two live claims.
fn pressure(population: &Population) -> Result<[Phase; 2], Error> {
    let town = population.member(0)?;
    let music = population.member(1)?;
    let revision = population.make(Archive::Revision)?;
    let notices = population.make(Archive::Notices)?;
    let mut blocked = join(&music);
    blocked.outcome = "busy";
    let pinned = Phase {
        name: "pressure",
        initial: "empty",
        steps: vec![
            // Establish both routes before the pin race. A fresh Tor
            // circuit plus two round trips can exceed the fetch deadline.
            step("join_file_as_root", "extra", "not_directory")
                .at(&music, std::slice::from_ref(&music.page)),
            join(&town),
            step("delay_open", &format!("town/{PAGE}"), "pending")
                .at(&town, std::slice::from_ref(&town.page)),
            blocked,
            step("release_open", "town", "verified")
                .at(&town, &[])
                .printing(&town.text),
            join(&music),
            page(&town, &[town.root.clone(), town.page.clone()]),
            page(&music, &[music.root.clone(), music.page.clone()]),
        ],
    };
    let bytes = vec![b'N'; MAX_DATA_BYTES + 1];
    let expected = content(&bytes);
    let request = Request {
        target: 0,
        path: NOTES.into(),
        op: Op::Read,
        expected: Answer::Bytes(bytes),
        fault: None,
    };
    let path = request.planned_lookups(&town.materialize()?)?;
    check(
        path.len() == 5 && request.planned_lookups(&revision.materialize()?)?[1..] == path[1..],
        "shared file layout changed",
    )?;
    let notes = |member: &Member, calls: &[_]| -> Step {
        let mut read =
            step("open", &format!("{}/{NOTES}", member.alias), "verified").at(member, calls);
        read.output = expected.clone();
        read
    };
    let shared = Phase {
        name: "shared",
        initial: "empty",
        steps: vec![
            join(&town),
            join(&revision),
            notes(&town, &path[1..]),
            notes(&revision, &[]),
            step("evict_shared", &path[3].to_text(), "still_joined").at(&town, &[]),
            notes(&revision, &path[3..4]),
            notes(&town, &[]),
            step("probe_share", "town", "not_held").at(&notices, std::slice::from_ref(&town.root)),
            step("read_share", "hours.txt", "verified")
                .at(&notices, &[notices.root.clone(), notices.page.clone()])
                .printing(&notices.text),
        ],
    };
    Ok([pinned, shared])
}
