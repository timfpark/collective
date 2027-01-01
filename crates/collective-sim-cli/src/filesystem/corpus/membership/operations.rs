//! Ordered, driver-side checkpoints. Each phase starts independently, with
//! the same confirmed notices share outside the reader cache.

use std::collections::BTreeSet;

use collective_object::Cid;
use collective_runtime::{ChaCha20Rng, DeterministicRng};
use sha2::{Digest, Sha256};

use super::super::Request;
use super::{
    Answer, Archive, BAND, BAND_TEXT, CONTROL, Error, HOURS, Image, Json, Member, NOTES, Op, PAGE,
    Population, object, ready,
};

const READS: u32 = 16;
pub(super) const ALIAS_PAGE: usize = 128;

#[derive(Clone)]
pub struct Phase {
    pub name: &'static str,
    pub initial: &'static str,
    pub steps: Vec<Step>,
}

impl Phase {
    pub(super) fn json(self) -> Json {
        object([
            ("phase", Json::string(self.name)),
            ("initial", Json::string(self.initial)),
            (
                "steps",
                Json::Array(self.steps.into_iter().map(Step::json).collect()),
            ),
        ])
    }
}

/// The target is the caller input. The binding identifies the exact snapshot
/// for the driver, even after leave, cancellation or reuse of a spelling.
/// Requests are ordered, all to that binding's source; empty means no contact.
#[derive(Clone)]
pub struct Step {
    pub action: &'static str,
    pub target: String,
    pub binding: Option<Member>,
    pub outcome: &'static str,
    pub output: Json,
    pub requests: Vec<Cid>,
}

pub(super) fn step(action: &'static str, target: &str, outcome: &'static str) -> Step {
    Step {
        action,
        target: target.into(),
        outcome,
        binding: None,
        output: Json::string(""),
        requests: Vec::new(),
    }
}

impl Step {
    pub(super) fn at(mut self, member: &Member, requests: &[Cid]) -> Self {
        self.binding = Some(member.clone());
        self.requests = requests.to_vec();
        self
    }

    pub(super) fn printing(mut self, text: &str) -> Self {
        self.output = Json::string(text);
        self
    }

    fn json(self) -> Json {
        object([
            ("action", Json::string(self.action)),
            ("target", Json::string(self.target)),
            (
                "binding",
                self.binding.as_ref().map_or(Json::Null, Member::json),
            ),
            (
                "expected",
                object([
                    ("outcome", Json::string(self.outcome)),
                    ("output", self.output),
                    (
                        "peer_requests",
                        Json::Array(
                            self.requests
                                .iter()
                                .map(|cid| Json::string(cid.to_text()))
                                .collect(),
                        ),
                    ),
                ]),
            ),
        ])
    }
}

pub(super) fn join(member: &Member) -> Step {
    step("join", member.suggestion(), "joined").at(member, std::slice::from_ref(&member.root))
}

pub(super) fn page(member: &Member, requests: &[Cid]) -> Step {
    step("open", &format!("{}/{PAGE}", member.alias), "verified")
        .at(member, requests)
        .printing(&member.text)
}

pub(super) fn listing(names: impl Iterator<Item = String>) -> Json {
    let mut hash = Sha256::new();
    let mut count = 0;
    for alias in names {
        hash.update(alias);
        hash.update(b"\n");
        count += 1;
    }
    object([
        ("names", Json::uint(count)),
        ("sha256", Json::string(format!("{:x}", hash.finalize()))),
    ])
}

fn local(population: &Population) -> Result<Vec<Step>, Error> {
    let mut all = step("list_aliases", "", "complete");
    all.output = listing(population.aliases());
    let mut prefix = step("list_aliases", "town", "complete");
    prefix.output = listing(population.aliases().filter(|name| name.starts_with("town")));
    let mut steps = vec![
        step("idle_seconds", "60", "idle"),
        step("status", "", "unchanged"),
        all,
        prefix,
        step("lookup", "Town", "not_joined"),
    ];
    if population.count > 0 {
        let last = population.member(population.count - 1)?;
        steps.push(step("lookup", &last.alias, "joined").at(&last, &[]));
        let town = population.member(0)?;
        steps.push(step("repeat_root_via_music", "other", "already_joined").at(&town, &[]));
    }
    if population.count > ALIAS_PAGE as u32 {
        let first = listing(population.aliases().take(ALIAS_PAGE));
        for fault in ["slow_client", "disconnect", "revision_change"] {
            let mut interrupted = step("interrupt_after_first_page", fault, "incomplete");
            interrupted.output = first.clone();
            steps.push(interrupted);
        }
    }
    Ok(steps)
}

/// Start cold for every pattern. Even 16 disjoint pages and their roots
/// fit in the cache; the expected misses depend only on this bounded trace.
fn access(population: &Population, pattern: &str) -> Result<Vec<Step>, Error> {
    let mut rng = ChaCha20Rng::from_seed_u64(population.draw.request).derive_substream(pattern);
    let hot = population.count.min(2);
    let mut held = BTreeSet::new();
    let mut steps = Vec::new();
    for i in 0..READS {
        let index = match pattern {
            "switch" => i % hot,
            "uniform" => rng.next_u64_below(population.count.into()) as u32,
            "skewed" if i % 4 == 3 && hot < population.count => {
                rng.gen_range_u64(hot.into(), population.count.into()) as u32
            }
            "skewed" => rng.next_u64_below(hot.into()) as u32,
            _ => return Err(format!("unknown membership access pattern {pattern}").into()),
        };
        let member = population.member(index)?;
        let mut missing = vec![member.root.clone(), member.page.clone()];
        missing.retain(|cid| held.insert(cid.clone()));
        steps.push(page(&member, &missing));
        if i + 1 == READS / 2 {
            steps.push(step("idle_seconds", "86400", "idle"));
        }
    }
    Ok(steps)
}

fn burst(population: &Population) -> Result<Phase, Error> {
    let town = population.member(0)?;
    let music = population.member(1)?;
    let hold = |member: &Member| {
        step("delay_open", &format!("{}/{PAGE}", member.alias), "pending")
            .at(member, &[member.root.clone(), member.page.clone()])
    };
    Ok(Phase {
        name: "burst",
        initial: "populated_cache_empty",
        steps: vec![
            hold(&town),
            hold(&music),
            step("open", "town/page-07.txt", "busy").at(&town, &[]),
            step("status", "", "unchanged"),
            step("release_open", "music", "verified")
                .at(&music, &[])
                .printing(&music.text),
            step("release_open", "town", "verified")
                .at(&town, &[])
                .printing(&town.text),
            page(&town, &[]),
        ],
    })
}

/// Use the installed #431 walkthrough's exact inputs, including failure on
/// the second data part. Only verified prefixes enter the reader cache.
fn walkthrough(population: &Population) -> Result<[Phase; 2], Error> {
    let town = population.member(0)?;
    let music = population.member(1)?;
    let notices = population.make(Archive::Notices)?;
    let graph = town.materialize()?;
    music.materialize()?;
    notices.materialize()?;
    let image = Image::import(Archive::Town.branches())?;
    let path = |name: &str, op: Op| -> Result<Vec<Cid>, Error> {
        let expected = image.answer(name, &op)?;
        if ready(graph.answer(name, &op))? != expected {
            return Err(format!("town: wrong answer at {name}").into());
        }
        Request {
            target: 0,
            path: name.into(),
            op,
            expected,
            fault: None,
        }
        .planned_lookups(&graph)
    };
    let band = path(BAND, Op::Read)?;
    let archive = path("archive", Op::List(None))?;
    let notes = path(NOTES, Op::Read)?;
    if band.len() != 3 || archive.len() != 2 || notes.len() != 5 || !notes.starts_with(&archive) {
        return Err("unexpected town directory or file layout".into());
    }
    if ready(graph.answer("archive/music/page-07.txt", &Op::Lookup))? != Answer::Absent {
        return Err("town/archive unexpectedly contains music".into());
    }
    let read_share = || {
        step("read_share", HOURS, "verified")
            .at(&notices, &[notices.root.clone(), notices.page.clone()])
            .printing(&notices.text)
    };
    let visit = vec![
        join(&town),
        join(&music),
        step("list_aliases", "", "complete").printing("music\ntown\n"),
        step("status", "", "unchanged"),
        step("join_file_as_root", "extra", "not_directory")
            .at(&music, std::slice::from_ref(&music.page)),
        page(&town, std::slice::from_ref(&town.page)),
        step("open", "town/music/page-07.txt", "verified")
            .at(&town, &band[1..])
            .printing(BAND_TEXT),
        page(&music, std::slice::from_ref(&music.page)),
        step("list_directory", "town/archive", "verified")
            .at(&town, &archive[1..])
            .printing("notes.txt\n"),
        step(
            "corrupt_last_reply",
            "town/archive/notes.txt",
            "integrity_failure",
        )
        .at(&town, &notes[2..]),
        step("lose_source", "town", "still_joined").at(&town, &[]),
        step("open", "town/archive/notes.txt", "unavailable").at(&town, &notes[4..]),
        step("open", "town/archive/music/page-07.txt", "absent").at(&town, &[]),
        page(&town, &[]),
        step("evict_root", "town", "still_joined").at(&town, &[]),
        step("lookup", "town", "joined").at(&town, &[]),
        step("open", "town/page-07.txt", "unavailable").at(&town, std::slice::from_ref(&town.root)),
        step("leave", "town", "left").at(&town, &[]),
        step("list_aliases", "", "complete").printing("music\n"),
        step("open", "town/page-07.txt", "not_joined"),
        page(&music, &[]),
        read_share(),
    ];
    let revision = population.make(Archive::Revision)?;
    let next = population.make(Archive::Numbered(3))?;
    let mut reused = revision.clone();
    reused.alias = town.alias.clone();
    let churn = vec![
        step("delay_join", "town", "pending").at(&revision, std::slice::from_ref(&revision.root)),
        step("join", &next.alias, "busy").at(&next, &[]),
        step("release_join", "town-2", "joined").at(&revision, &[]),
        page(&revision, std::slice::from_ref(&revision.page)),
        step("open", "town/music/page-07.txt", "verified")
            .at(&town, &band[1..])
            .printing(BAND_TEXT),
        step("open", "town-2/music/page-07.txt", "verified")
            .at(&revision, &[])
            .printing(BAND_TEXT),
        step("leave", "town-2", "left").at(&revision, &[]),
        step("delay_open", "town/page-07.txt", "pending")
            .at(&town, std::slice::from_ref(&town.page)),
        step("delay_open", "music/page-07.txt", "pending")
            .at(&music, std::slice::from_ref(&music.page)),
        step("open", "town/page-07.txt", "busy").at(&town, &[]),
        step("status", "", "unchanged"),
        step("leave", "town", "cancelled_and_drained").at(&town, &[]),
        join(&reused),
        step("release_late_reply", "town", "discarded").at(&town, &[]),
        step("release_open", "music", "verified")
            .at(&music, &[])
            .printing(&music.text),
        step("delay_open", "town/page-07.txt", "pending")
            .at(&reused, std::slice::from_ref(&reused.page)),
        step("cancel_open", "town", "cancelled").at(&reused, &[]),
        page(&reused, std::slice::from_ref(&reused.page)),
        page(&music, &[]),
        step("leave", "town", "left").at(&reused, &[]),
        join(&town),
        page(&town, std::slice::from_ref(&town.page)),
        read_share(),
    ];
    Ok([
        Phase {
            name: "walkthrough",
            initial: "empty",
            steps: visit,
        },
        Phase {
            name: "churn",
            initial: "town_music_roots_only",
            steps: churn,
        },
    ])
}

pub fn schedule(population: &Population) -> Result<Vec<Phase>, Error> {
    let mut phases = vec![Phase {
        name: "catalog",
        initial: "populated",
        steps: local(population)?,
    }];
    if population.count >= CONTROL {
        let ninth = population.make(Archive::at(CONTROL))?;
        phases.push(Phase {
            name: "control",
            initial: "first_eight",
            steps: vec![step("join", &ninth.alias, "reader_limit").at(&ninth, &[])],
        });
        phases.push(Phase {
            name: "catalog_with_space",
            initial: "first_eight",
            steps: vec![join(&ninth)],
        });
    }
    if population.count > 0 {
        for pattern in ["switch", "uniform", "skewed"] {
            phases.push(Phase {
                name: pattern,
                initial: "populated_cache_empty",
                steps: access(population, pattern)?,
            });
        }
    }
    if population.count >= 2 {
        phases.push(burst(population)?);
        phases.extend(walkthrough(population)?);
    }
    Ok(phases)
}
