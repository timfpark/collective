//! Independent D7 companions. A serving name is local to one pool. Only
//! the post-run scorer can join it to a machine or the author of a commit.

mod fixture;
mod observer;
#[cfg(test)]
mod tests;
mod transport;

use std::collections::{BTreeMap, BTreeSet};

use collective_object::Cid;
use collective_runtime::{ChaCha20RngSource, DeterministicRng, DeterministicRngExt};
use collective_sim::{HostId, TraceFingerprint};
use collective_transport::{PeerId, ScopedPeer};

use super::Error;
pub(crate) use super::passive::{PEERS, SAMPLED};
use crate::config::{LinkProfileConfig, sha256_hex};
use observer::{Predictions, Transcript};

pub(crate) const GAP: &str = "[INVARIANT_FAIL] incomplete role privacy evidence";
const GROUP: usize = PEERS / SAMPLED;
// Each group has one observer, seven shared machines and one additional
// provider unique to each of the two monitored scopes.
const SHARED: usize = GROUP - 3;
const ROUNDS: usize = 5;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Study {
    Holder,
    Publisher,
}

#[derive(Clone, Copy)]
enum Publication {
    First,
    Second { late: bool },
}

impl Publication {
    /// Reference read, edition hint, then membership-only hint, in seconds.
    fn times(self) -> [u8; 3] {
        match self {
            Self::First => [2, 3, 7],
            Self::Second { late } => [10, if late { 13 } else { 11 }, 16],
        }
    }
}

struct VisitPlan {
    client: usize,
    provider: usize,
    collection: usize,
    publication: Option<Publication>,
}

/// All clients, sampled or not, follow the same workload. The transport
/// mapping is the only part selected later by the profile.
struct Schedule {
    groups: [[usize; GROUP]; SAMPLED],
    load: [[u8; ROUNDS]; PEERS],
    late: [bool; PEERS],
}

impl Schedule {
    fn new(seed: u64) -> Self {
        let source = ChaCha20RngSource::new(seed);
        let mut sample = source.derive_chacha("role-privacy-v1/peers");
        let mut workload = source.derive_chacha("role-privacy-v1/workload");
        Self {
            groups: std::array::from_fn(|g| {
                let mut peers = std::array::from_fn(|i| g * GROUP + i);
                sample.shuffle(&mut peers);
                peers
            }),
            load: std::array::from_fn(|_| {
                std::array::from_fn(|_| workload.next_u64_below(3) as u8)
            }),
            late: std::array::from_fn(|_| workload.gen_bool_ratio(1, 2)),
        }
    }

    fn sampled(&self, site: usize) -> bool {
        self.groups[site / GROUP][0] == site
    }

    fn visits(&self, study: Study) -> Vec<VisitPlan> {
        let mut visits = Vec::new();
        for client in 0..PEERS {
            let group = client / GROUP;
            let providers = &self.groups[1 - group][1..];
            match study {
                Study::Holder => {
                    for collection in 0..2 {
                        for i in [client % SHARED, (client + 1) % SHARED, SHARED + collection] {
                            visits.push(VisitPlan {
                                client,
                                provider: providers[i],
                                collection,
                                publication: None,
                            });
                        }
                    }
                }
                Study::Publisher => {
                    let second = Publication::Second {
                        late: self.late[client],
                    };
                    for (i, action) in [Publication::First, second].into_iter().enumerate() {
                        visits.push(VisitPlan {
                            client,
                            provider: providers[(client + i) % providers.len()],
                            collection: group,
                            publication: Some(action),
                        });
                    }
                }
            }
        }
        visits
    }
}

pub(crate) fn input_digest(study: Study, seed: u64) -> String {
    let plan = Schedule::new(seed);
    let mut bytes = seed.to_le_bytes().to_vec();
    bytes.extend(plan.groups.map(|g| g[0] as u8));
    for visit in plan.visits(study) {
        bytes.extend([
            visit.client as u8,
            visit.provider as u8,
            visit.collection as u8,
        ]);
        match visit.publication {
            None => bytes.extend(plan.load[visit.provider]),
            Some(action) => bytes.extend(action.times()),
        }
    }
    sha256_hex(&bytes)
}

#[derive(Default, PartialEq, Eq)]
struct Truth {
    // Populated only by successful service and emitted publications,
    // respectively, never by listener registration or by an observation.
    active: BTreeMap<ScopedPeer, HostId>,
    authors: BTreeMap<Cid, ScopedPeer>,
}

#[derive(Default, PartialEq, Eq)]
pub(crate) struct Traffic {
    pub sent: u64,
    pub dispatched: u64,
    pub unavailable: u64,
    pub timed_out: u64,
    pub circuits: u64,
    pub active_identities: u64,
    pub sampled_replies: u64,
    pub sampled_hints: u64,
}

#[derive(PartialEq, Eq)]
struct Run {
    tapes: Vec<Transcript>,
    truth: Truth,
    traffic: Traffic,
    trace: TraceFingerprint,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Counts {
    pub eligible: u64,
    pub observed: u64,
    pub candidates: u64,
    pub predictions: u64,
    pub correct: u64,
}

/// Only a predicted *eligible pair* earns credit. An extraneous link can
/// be wrong without consuming any eligible pair's abstention. In contrast,
/// a wrong publisher guess uses the single prediction for that event.
fn score(study: Study, truth: &Truth, guesses: &Predictions) -> Result<Counts, Error> {
    let mut c = Counts::default();
    match study {
        Study::Holder => {
            if !guesses.seen.iter().all(|id| truth.active.contains_key(id)) {
                return Err(GAP.into());
            }
            let mut eligible = BTreeSet::new();
            for (a, host) in &truth.active {
                for (b, other) in &truth.active {
                    if a >= b || a.scope == b.scope {
                        continue;
                    }
                    let observed = guesses.seen.contains(a) && guesses.seen.contains(b);
                    c.candidates += u64::from(observed);
                    if host == other {
                        eligible.insert((a.clone(), b.clone()));
                        c.observed += u64::from(observed);
                    }
                }
            }
            c.eligible = eligible.len() as u64;
            c.predictions = guesses.links.len() as u64;
            c.correct = guesses.links.intersection(&eligible).count() as u64;
        }
        Study::Publisher => {
            c.eligible = truth.authors.len() as u64;
            for (entry, guess) in &guesses.origins {
                let author = truth.authors.get(entry).ok_or(GAP)?;
                c.observed += 1;
                if let Some(id) = guess {
                    c.predictions += 1;
                    c.correct += u64::from(id == author);
                }
            }
            c.candidates = c.observed;
        }
    }
    Ok(c)
}

impl Study {
    pub(crate) fn checks(self) -> u64 {
        PEERS as u64
            * match self {
                Self::Holder => 6 * (ROUNDS as u64 + 2),
                Self::Publisher => 2 + 5,
            }
    }

    pub(crate) fn expected_traffic(self, profile: &str) -> Result<Traffic, Error> {
        let n = PEERS as u64;
        let circuits = match profile {
            "direct" if self == Self::Publisher => 0,
            "tor" => n * 6,
            "dual" => n * 3,
            _ => return Err(GAP.into()),
        };
        let sampled = SAMPLED as u64;
        let sent = self.checks();
        Ok(match self {
            Self::Holder => Traffic {
                sent,
                dispatched: sent - 6 * n,
                unavailable: 6 * n,
                timed_out: 6 * n,
                circuits,
                active_identities: 2 * (SHARED + 1) as u64 * sampled,
                sampled_replies: sampled * 6 * ROUNDS as u64,
                sampled_hints: 0,
            },
            Self::Publisher => Traffic {
                sent,
                dispatched: sent - n,
                unavailable: 0,
                timed_out: 2 * n,
                circuits,
                active_identities: n - sampled,
                sampled_replies: sampled * 2,
                sampled_hints: sampled * 4,
            },
        })
    }

    /// The registered schedule fixes the populations, not the model's
    /// answers. Check the same bounds on collection and read-back.
    pub(crate) fn check(self, c: Counts) -> Result<(), Error> {
        let (eligible, observed, candidates, max_guesses) = match self {
            Self::Holder => {
                let per_scope = 3 * SAMPLED as u64;
                (
                    (SHARED * SAMPLED) as u64,
                    2 * SAMPLED as u64,
                    per_scope * per_scope,
                    per_scope,
                )
            }
            Self::Publisher => {
                let seen = 3 * SAMPLED as u64;
                (4 * PEERS as u64, seen, seen, seen)
            }
        };
        if (c.eligible, c.observed, c.candidates) != (eligible, observed, candidates)
            || c.predictions > max_guesses
            || c.correct > c.predictions.min(c.observed)
        {
            return Err(GAP.into());
        }
        Ok(())
    }

    /// Relabelling machines does not remove a hint. Removing the serving
    /// evidence does not remove an eligible case or a received publication.
    pub(crate) fn expected_controls(self, c: Counts) -> [Counts; 2] {
        let mut unrelated = Counts { correct: 0, ..c };
        let mut without_evidence = Counts {
            predictions: 0,
            correct: 0,
            ..c
        };
        if self == Self::Holder {
            unrelated.eligible = 0;
            unrelated.observed = 0;
            without_evidence.observed = 0;
            without_evidence.candidates = 0;
        }
        [unrelated, without_evidence]
    }
}

/// Two counterfactual calibration controls, never evaluation samples.
/// Withhold one scope (or all server contacts) from the predictor. Then
/// keep the original predictions fixed but score against unrelated owners.
fn controls(
    study: Study,
    run: &Run,
    predictions: &Predictions,
    counts: Counts,
) -> Result<(), Error> {
    let mut muted = run.tapes.clone();
    let first = muted
        .iter()
        .flat_map(|t| &t.replies)
        .next()
        .map(|r| r.server.scope);
    for tape in &mut muted {
        tape.replies
            .retain(|r| study == Study::Holder && Some(r.server.scope) == first);
    }
    let empty = observer::predict(study, &muted)?;
    let mut unrelated = Truth::default();
    for (i, id) in run.truth.active.keys().enumerate() {
        unrelated.active.insert(id.clone(), HostId::new(i as u64));
    }
    for (entry, author) in &run.truth.authors {
        let mut other = author.clone();
        other.peer_id = PeerId::from_static(b"unobserved-control");
        unrelated.authors.insert(entry.clone(), other);
    }
    let actual = [
        score(study, &unrelated, predictions)?,
        score(study, &run.truth, &empty)?,
    ];
    if actual != study.expected_controls(counts) {
        return Err("[INVARIANT_FAIL] role privacy calibration control".into());
    }
    Ok(())
}

fn checked_replay(study: Study, run: &Run, replay: &Run) -> Result<Predictions, Error> {
    let guesses = observer::predict(study, &run.tapes)?;
    if run != replay || guesses != observer::predict(study, &replay.tapes)? {
        return Err("[INVARIANT_FAIL] role privacy replay mismatch".into());
    }
    Ok(guesses)
}

pub(crate) fn measure(
    study: Study,
    profile: &LinkProfileConfig,
    seed: u64,
) -> Result<(Counts, Traffic, String), Error> {
    let plan = Schedule::new(seed);
    let run = fixture::run(study, profile, seed, &plan)?;
    let replay = fixture::run(study, profile, seed, &plan)?;
    let guesses = checked_replay(study, &run, &replay)?;
    let counts = score(study, &run.truth, &guesses)?;
    study.check(counts)?;
    controls(study, &run, &guesses, counts)?;
    Ok((counts, run.traffic, run.trace.to_hex()))
}
