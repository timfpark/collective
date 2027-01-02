//! ADR 0012 section 2b. The only inputs are local, verified service timings
//! and incoming root hints at sampled peers. No host slots, schedule, seed,
//! contact roster, publication labels or audit stream.

use std::collections::{BTreeMap, BTreeSet};

use collective_object::Cid;
use collective_runtime::{DurationNs, InstantNs};
use collective_transport::{ContactScope, ScopedPeer};

use super::{Error, GAP, Study};

const RECENT: DurationNs = DurationNs::from_millis(1_500);

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Reply {
    pub server: ScopedPeer,
    pub direct: Option<[u8; 2]>,
    pub at: InstantNs,
    pub elapsed: DurationNs,
}

#[derive(Clone, PartialEq, Eq)]
pub(super) enum Sender {
    Address([u8; 2]),
    Window([u8; 32]),
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Hint {
    pub entry: Cid,
    pub sender: Sender,
    pub at: InstantNs,
}

/// One sampled peer's view. Do not serialize or debug-print either tape.
#[derive(Clone, Default, PartialEq, Eq)]
pub(super) struct Transcript {
    pub replies: Vec<Reply>,
    pub hints: Vec<Hint>,
}

#[derive(Default, PartialEq, Eq)]
pub(super) struct Predictions {
    pub seen: BTreeSet<ScopedPeer>,
    pub links: BTreeSet<(ScopedPeer, ScopedPeer)>,
    pub origins: BTreeMap<Cid, Option<ScopedPeer>>,
}

/// A match needs five equally classified response times, including a
/// change of load, and a unique counterpart in both directions.
fn holders(tapes: &[Transcript]) -> Predictions {
    let mut histories = BTreeMap::<_, Vec<_>>::new();
    for reply in tapes.iter().flat_map(|t| &t.replies) {
        let band = match reply.elapsed.as_millis() {
            0..450 => 0,
            450..1050 => 1,
            _ => 2,
        };
        histories
            .entry(reply.server.clone())
            .or_default()
            .push(band);
    }
    let mut result = Predictions::default();
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for (peer, history) in histories {
        result.seen.insert(peer.clone());
        if history.len() == super::ROUNDS && history.iter().any(|&b| b != history[0]) {
            groups.entry(history).or_default().push(peer);
        }
    }
    for group in groups.values() {
        if let [a, b] = group.as_slice()
            && a.scope != b.scope
        {
            // BTreeMap iteration already gave the canonical unordered pair.
            result.links.insert((a.clone(), b.clone()));
        }
    }
    result
}

fn candidate(tape: &Transcript, hint: &Hint) -> Option<ScopedPeer> {
    let matches: BTreeSet<_> = tape
        .replies
        .iter()
        .filter(|r| {
            r.at <= hint.at
                && match hint.sender {
                    Sender::Address(label) => r.direct == Some(label),
                    Sender::Window(_) => {
                        r.server.scope == ContactScope::PublicTorOnly
                            && hint.at <= r.at.saturating_add(RECENT)
                    }
                }
        })
        .map(|r| &r.server)
        .collect();
    let mut matches = matches.into_iter();
    let first = matches.next()?;
    matches.next().is_none().then(|| first.clone())
}

/// The fixture announces one outer CID per commit or standalone update.
/// Pool first arrivals, not votes. A simultaneous disagreement is a tie;
/// neither a retry nor a later sighting gets another guess.
fn publishers(tapes: &[Transcript]) -> Predictions {
    let mut first = BTreeMap::new();
    for tape in tapes {
        for hint in &tape.hints {
            let guess = candidate(tape, hint);
            let (at, prior) = first
                .entry(hint.entry.clone())
                .or_insert((hint.at, guess.clone()));
            if hint.at < *at {
                (*at, *prior) = (hint.at, guess);
            } else if hint.at == *at && guess != *prior {
                *prior = None;
            }
        }
    }
    Predictions {
        origins: first.into_iter().map(|(cid, (_, id))| (cid, id)).collect(),
        ..Predictions::default()
    }
}

pub(super) fn predict(study: Study, tapes: &[Transcript]) -> Result<Predictions, Error> {
    if tapes.len() != super::SAMPLED {
        return Err(GAP.into());
    }
    Ok(match study {
        Study::Holder => holders(tapes),
        Study::Publisher => publishers(tapes),
    })
}
