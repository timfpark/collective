//! The HE-06 screen chooses whether to run an arm. The HE-19 decision
//! instead prices the entire control plane, including initial discovery.

use std::collections::BTreeMap;

use super::fixture::CASES;
use super::report::Row;
use super::{Error, Json, SEEDS, count, object};

pub(super) const REDUCTION: u128 = 30;

#[derive(Default)]
pub(super) struct Comparison {
    pairs: usize,
    control: [u128; 2],
    incomplete: usize,
    regressed: usize,
    a_cheaper: usize,
    ties: usize,
    reasons: BTreeMap<&'static str, usize>,
}

impl Comparison {
    pub fn compare(&mut self, a: &[Row], exact: &[Row]) -> Result<Json, Error> {
        if !a.iter().map(|r| r.seed).eq(SEEDS) || !exact.iter().map(|r| r.seed).eq(SEEDS) {
            return Err("cannot pair incomplete inventory cells".into());
        }
        let mut pairs = Vec::new();
        for (old, new) in a.iter().zip(exact) {
            if old.inputs != new.inputs
                || !old.detection.keys().eq(new.detection.keys())
                || !old.outcomes.keys().eq(new.outcomes.keys())
            {
                return Err("unmatched inventory objects, demand or loss".into());
            }
            self.pairs += 1;
            let complete = old.eligible && new.eligible;
            self.incomplete += usize::from(!complete);
            let (before, after) = (old.wire(), new.wire());
            // Keep even failed or ambiguous pairs in the two sums.
            self.control[0] += u128::from(before.control_total_bytes());
            self.control[1] += u128::from(after.control_total_bytes());
            self.a_cheaper +=
                usize::from(before.control_total_bytes() < after.control_total_bytes());
            self.ties += usize::from(before.control_total_bytes() == after.control_total_bytes());
            let mut worse = Vec::new();
            let mut flag = |regressed, label| {
                if regressed {
                    *self.reasons.entry(label).or_default() += 1;
                    worse.push(Json::string(label));
                }
            };
            for (&name, &value) in &new.outcomes {
                flag(
                    old.outcomes[name].is_some_and(|v| value.is_none_or(|n| n > v)),
                    name,
                );
            }
            flag(
                new.detection.iter().any(|(cid, new_ns)| {
                    old.detection[cid].is_some_and(|v| new_ns.is_none_or(|n| n > v))
                }),
                "slower_detection",
            );
            flag(
                after.payload_total_bytes() > before.payload_total_bytes(),
                "payload",
            );
            flag(
                after.total_wire_bytes() > before.total_wire_bytes(),
                "total_traffic",
            );
            self.regressed += usize::from(!worse.is_empty());
            pairs.push(object([
                ("seed", Json::uint(old.seed)),
                ("complete", Json::Bool(complete)),
                ("regressions", Json::Array(worse)),
            ]));
        }
        Ok(Json::Array(pairs))
    }

    fn safe(&self) -> bool {
        self.pairs == CASES.len() * SEEDS.len() && self.incomplete == 0 && self.regressed == 0
    }

    fn clears_cost(&self) -> bool {
        self.pairs == CASES.len() * SEEDS.len()
            && self.control[0] > 0
            && 100 * self.control[1] <= (100 - REDUCTION) * self.control[0]
    }

    fn json(&self) -> Json {
        let [a, b] = self.control;
        let defined = self.pairs == CASES.len() * SEEDS.len() && a != 0;
        object([
            ("pairs", count(self.pairs)),
            ("a_control_bytes", Json::uint128(a)),
            ("exact_control_bytes", Json::uint128(b)),
            ("a_cheaper_pairs", count(self.a_cheaper)),
            ("tied_pairs", count(self.ties)),
            (
                "reduction",
                Json::opt_float(defined.then(|| 1.0 - b as f64 / a as f64)),
            ),
            (
                "lower_control_cost",
                if !defined {
                    Json::Null
                } else if a < b {
                    Json::string("a")
                } else if a > b {
                    Json::string("exact")
                } else {
                    Json::string("tie")
                },
            ),
            ("incomplete_pairs", count(self.incomplete)),
            ("regressed_pairs", count(self.regressed)),
            (
                "regressions",
                Json::Object(
                    self.reasons
                        .iter()
                        .map(|(&k, &n)| (k.into(), count(n)))
                        .collect(),
                ),
            ),
        ])
    }
}

#[derive(Default)]
pub(super) struct Profile {
    pub tiny: Comparison,
    pub matched: Comparison,
}

impl Profile {
    pub fn passes(&self) -> bool {
        self.matched.clears_cost() && self.matched.safe() && self.tiny.safe()
    }

    pub fn json(&self) -> Json {
        object([
            ("tiny", self.tiny.json()),
            ("matched", self.matched.json()),
            ("clears_cost", Json::Bool(self.matched.clears_cost())),
            ("passes", Json::Bool(self.passes())),
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::traffic::repair::inventory::report::Phase;

    fn rows(large: u64) -> Vec<Row> {
        SEEDS
            .into_iter()
            .map(|seed| {
                let mut phases = [Phase::default(), Phase::default()];
                phases[0].split.control_tx_bytes = 100;
                if seed.is_multiple_of(2) {
                    phases[1].split.control_rx_bytes = large;
                }
                Row {
                    seed,
                    phases,
                    eligible: true,
                    details: Json::Null,
                    cpu: Vec::new(),
                    inputs: Json::uint(seed),
                    outcomes: BTreeMap::from([("read_p95_ns", Some(10))]),
                    detection: BTreeMap::new(),
                }
            })
            .collect()
    }

    #[test]
    fn whole_bill_threshold_is_weighted_and_no_savings_can_hide_a_bad_pair() -> Result<(), Error> {
        let old = rows(300);
        let mut new = rows(150);
        let mut profile = Profile::default();
        for _ in CASES {
            profile.matched.compare(&old, &new)?;
            profile.tiny.compare(&old, &old)?;
        }
        // Alternating 400 -> 250 and 100 -> 100 is exactly 30%, not 18.75%.
        assert!(profile.passes());
        profile.matched.control[1] += 1;
        assert!(!profile.passes());
        profile.matched = Comparison::default();
        new[0].eligible = false;
        new[1].outcomes.insert("read_p95_ns", Some(11));
        for _ in CASES {
            profile.matched.compare(&old, &new)?;
        }
        assert_eq!(profile.matched.control, [25_000, 17_500]);
        assert_eq!(profile.matched.incomplete, CASES.len());
        assert_eq!(profile.matched.regressed, CASES.len());
        assert!(!profile.passes());
        assert!(profile.matched.compare(&old, &new[1..]).is_err());
        new.swap(0, 1);
        assert!(profile.matched.compare(&old, &new).is_err());
        Ok(())
    }
}
