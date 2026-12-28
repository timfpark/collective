//! The same seed drives the input and access trace for all three engines and
//! both protection treatments. The memory double is not a candidate.

use serde::{Deserialize, Serialize};

pub const REPETITIONS: u8 = 30;

pub fn seed(word: &str) -> Option<u8> {
    word.parse().ok().filter(|s| (1..=REPETITIONS).contains(s))
}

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

impl Case {
    pub fn parse(word: &str) -> Option<Self> {
        match word {
            "blog" => Some(Self::Blog),
            "small" => Some(Self::Small),
            "media" => Some(Self::Media),
            _ => None,
        }
    }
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

/// One complete block in the published schedule. Only public tokens can
/// enter the command log; never accept paths, shell text or hook arguments.
pub struct Run<'a> {
    pub machine: u32,
    pub condition: Condition,
    pub seed: u8,
    pub eviction: Option<&'a str>,
}

impl<'a> Run<'a> {
    pub fn parse(words: &[&'a str]) -> Option<Self> {
        let ["run", machine, case, repetition, phase, cache @ ..] = words else {
            return None;
        };
        let phase = match *phase {
            "import" => Phase::Import,
            "read" => Phase::Read,
            "edit" => Phase::Edit,
            "release_gc" => Phase::ReleaseGc,
            _ => return None,
        };
        let (cache_state, eviction) = match cache {
            ["warm"] => (CacheState::Warm, None),
            ["cold", "--cold-cache-cmd", cmd]
                if cmd.len() <= 64
                    && cmd.starts_with(|c: char| c.is_ascii_alphabetic())
                    && cmd
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')) =>
            {
                (CacheState::Cold, Some(*cmd))
            }
            _ => return None,
        };
        Some(Self {
            machine: machine.parse().ok().filter(|&n| n > 0)?,
            condition: Condition {
                case: Case::parse(case)?,
                cache_state,
                phase,
            },
            seed: seed(repetition)?,
            eviction,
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
