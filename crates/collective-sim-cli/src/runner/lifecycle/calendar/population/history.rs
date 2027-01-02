//! Observation-only reference: predict a verified reply by strict majority
//! at the same weekly phase. No samples means no prediction.

use std::collections::BTreeMap;

use collective_transport::PeerId;

use super::super::{Observation, Outcome};

#[derive(Default)]
struct Votes {
    observed: u64,
    verified: u64,
}

#[derive(Default)]
pub(super) struct History(BTreeMap<PeerId, BTreeMap<u64, Votes>>);

impl History {
    pub fn predict(&self, peer: &PeerId, minute_of_week: u64) -> Option<bool> {
        let votes = self.0.get(peer)?.get(&minute_of_week)?;
        Some(votes.verified * 2 > votes.observed)
    }

    pub fn learn(&mut self, obs: &Observation) {
        let votes = self
            .0
            .entry(obs.peer.clone())
            .or_default()
            .entry(obs.minute_of_week)
            .or_default();
        votes.observed += 1;
        votes.verified += u64::from(obs.outcome == Outcome::Verified);
    }
}
