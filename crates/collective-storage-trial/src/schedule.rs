//! The same seed drives the input and access trace for all three engines and
//! both protection treatments. The memory double is not a candidate.

use serde::{Deserialize, Serialize};

pub const REPETITIONS: u8 = 30;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Candidate {
    Sqlite,
    Redb,
    Files,
}

impl Candidate {
    pub const ALL: [Self; 3] = [Self::Sqlite, Self::Redb, Self::Files];
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Case {
    Blog,
    Small,
    Media,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheState {
    Cold,
    Warm,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Import,
    Read,
    Edit,
    ReleaseGc,
}

impl Phase {
    pub const ALL: [Self; 4] = [Self::Import, Self::Read, Self::Edit, Self::ReleaseGc];
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Condition {
    pub case: Case,
    pub cache_state: CacheState,
    pub phase: Phase,
}

impl Condition {
    pub fn all() -> impl Iterator<Item = Self> {
        [Case::Blog, Case::Small, Case::Media]
            .into_iter()
            .flat_map(|case| {
                [CacheState::Cold, CacheState::Warm]
                    .into_iter()
                    .flat_map(move |cache_state| {
                        Phase::ALL.into_iter().map(move |phase| Self {
                            case,
                            cache_state,
                            phase,
                        })
                    })
            })
    }
}

#[derive(Serialize)]
pub struct Repetition {
    pub seed: u8,
    pub order: [Candidate; 3],
}

pub fn repetitions() -> Vec<Repetition> {
    let [a, b, c] = Candidate::ALL;
    let orders = [
        [a, b, c],
        [a, c, b],
        [b, a, c],
        [b, c, a],
        [c, a, b],
        [c, b, a],
    ];
    (1..=REPETITIONS)
        .zip(orders.into_iter().cycle())
        .map(|(seed, order)| Repetition { seed, order })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;

    #[test]
    fn every_six_seeds_balance_all_positions_and_orders() {
        let schedule = repetitions();
        assert!(schedule.iter().map(|r| r.seed).eq(1..=30));
        let all: BTreeSet<_> = Candidate::ALL.into_iter().collect();
        let mut counts = BTreeMap::new();
        for cycle in schedule.chunks(6) {
            let mut seen = BTreeSet::new();
            for r in cycle {
                assert_eq!(r.order.into_iter().collect::<BTreeSet<_>>(), all);
                assert!(seen.insert(r.order));
                *counts.entry(r.order).or_insert(0) += 1;
            }
        }
        assert_eq!(counts.len(), 6);
        assert!(counts.values().all(|&n| n == 5));
    }
}
