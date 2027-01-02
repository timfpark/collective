//! Paired estimates use exact within-seed ratios, not ratios of sums.
//! The screen selects questions to investigate, not a replication policy.

use std::collections::BTreeMap;

use super::charges::{self, Sample, Totals};
use super::fixture::{CASES, WINDOW};
use super::{Error, Json, PROFILES, SEEDS, count, digest, object};
use crate::compare::{
    DEFAULT_BOOTSTRAP_RESAMPLES, DEFAULT_BOOTSTRAP_SEED, MetricDirection, MetricUnit,
    PairedDeltaSummary, PairedTest, RawMetricKind, RawPerSeedValues, paired_raw_statistics,
};
use crate::scorecard::{NANOS_PER_DAY, RatioPairU128 as Ratio, nearest_rank_index};
use crate::stage2::replicas::hours;

pub(super) type Matrix = BTreeMap<(&'static str, &'static str), Vec<Sample>>;

const MIN_PERCENT: u128 = 10;
const NO_GO_PERCENT: u128 = 5;
const FAILURES: [&str; 6] = [
    "failed_reads",
    "missed_waves",
    "missed_edits",
    "lost_objects",
    "retirement_failures",
    "unresolved_pulls",
];

struct Screen {
    family: &'static str,
    metric: &'static str,
    bill: &'static str,
    ceiling: &'static str,
    supported: &'static str,
}

const SCREENS: [Screen; 5] = [
    Screen {
        family: "timing",
        metric: "timing_wire",
        bill: "interface_bytes",
        ceiling: "return_bytes",
        supported: "timing_get_bytes",
    },
    Screen {
        family: "timing",
        metric: "timing_disk",
        bill: "durable_byte_ns",
        ceiling: "return_surplus_byte_ns",
        supported: "post_return_byte_ns",
    },
    Screen {
        family: "coordination",
        metric: "coordination_wire",
        bill: "interface_bytes",
        ceiling: "overlap_bytes",
        supported: "coordination_get_bytes",
    },
    Screen {
        family: "coordination",
        metric: "coordination_disk",
        bill: "durable_byte_ns",
        ceiling: "overlap_surplus_byte_ns",
        supported: "redundant_overlap_byte_ns",
    },
    Screen {
        family: "inventory",
        metric: "inventory_wire",
        bill: "interface_bytes",
        ceiling: "inventory_bytes",
        supported: "repeated_cid_bytes",
    },
];

pub(super) fn rules() -> Json {
    let mapping = SCREENS.iter().map(|s| {
        (
            s.metric.into(),
            object([
                ("family", Json::string(s.family)),
                ("denominator", Json::string(s.bill)),
                ("ceiling", Json::string(s.ceiling)),
                ("subset", Json::string(s.supported)),
            ]),
        )
    });
    object([
        ("mapping", Json::Object(mapping.collect())),
        ("minimum_percent", Json::uint128(MIN_PERCENT)),
        ("no_go_below_percent", Json::uint128(NO_GO_PERCENT)),
        (
            "exclude_if_nonzero",
            Json::Array(FAILURES.map(Json::string).into()),
        ),
        ("resamples", count(DEFAULT_BOOTSTRAP_RESAMPLES)),
        ("bootstrap_seed", Json::uint(DEFAULT_BOOTSTRAP_SEED)),
        ("net_savings", Json::Null),
    ])
}

fn paired(
    case: &str,
    profile: &str,
    metric: &str,
    before: Vec<Ratio>,
    after: Vec<Ratio>,
) -> Result<PairedDeltaSummary, Error> {
    let (delta, _, _) = paired_raw_statistics(
        &RawPerSeedValues::RatioU128(before),
        &RawPerSeedValues::RatioU128(after),
        PairedTest {
            raw_kind: RawMetricKind::WideRatioByteNs,
            unit: MetricUnit::Ratio,
            direction: MetricDirection::LowerIsBetter,
            min_abs: None,
            min_rel: None,
            resamples: DEFAULT_BOOTSTRAP_RESAMPLES,
            bootstrap_seed: DEFAULT_BOOTSTRAP_SEED,
            scenario: case,
            profile,
            dimension: "he-06",
            metric,
        },
    );
    delta.ok_or_else(|| "undefined HE-06 pair".into())
}

fn interval(d: PairedDeltaSummary) -> Json {
    Json::Array(
        [d.median_delta, d.ci95_low, d.ci95_high]
            .map(Json::float)
            .into(),
    )
}

#[derive(Default)]
struct Decision {
    qualifying: Vec<Json>,
    material_ceiling: bool,
    incomplete: bool,
}

impl Decision {
    fn verdict(&self) -> &'static str {
        if !self.qualifying.is_empty() {
            "proceed"
        } else if self.incomplete || self.material_ceiling {
            "inconclusive"
        } else {
            "no-go"
        }
    }

    fn observe(
        &mut self,
        screen: &Screen,
        case: &str,
        profile: &str,
        samples: &[Sample],
        valid: bool,
    ) -> Result<Json, Error> {
        let charges = samples.iter().map(|row| {
            let t = &row.totals;
            (t[screen.bill], t[screen.ceiling], t[screen.supported])
        });
        self.shares(screen.metric, case, profile, charges, valid)
    }

    fn shares(
        &mut self,
        metric: &str,
        case: &str,
        profile: &str,
        charges: impl Iterator<Item = (u128, u128, u128)>,
        valid: bool,
    ) -> Result<Json, Error> {
        let mut upper = Vec::new();
        let mut subset = Vec::new();
        for (den, ceiling, supported) in charges {
            if supported > ceiling || ceiling > den {
                return Err(format!("unreconciled {metric} charge").into());
            }
            if den == 0 {
                self.incomplete = true;
                return Ok(Json::Null);
            }
            upper.push(Ratio::new(ceiling, den));
            subset.push(Ratio::new(supported, den));
        }
        let delta = paired(
            case,
            profile,
            metric,
            vec![Ratio::new(0, 1); subset.len()],
            subset.clone(),
        )?;
        let sort = |r: &mut Vec<Ratio>| r.sort_by(|a, b| a.cmp_valid(*b));
        sort(&mut upper);
        sort(&mut subset);
        let median = nearest_rank_index(subset.len(), 50);
        let max = upper[subset.len() - 1];
        self.incomplete |= !valid;
        self.material_ceiling |= max.cmp_valid(Ratio::new(NO_GO_PERCENT, 100)).is_ge();
        if valid
            && subset[median]
                .cmp_valid(Ratio::new(MIN_PERCENT, 100))
                .is_ge()
            && delta.ci95_low > 0.0
        {
            self.qualifying
                .push(Json::string(format!("{case}/{profile}/{metric}")));
        }
        Ok(object([
            ("ceiling_p50", Json::opt_float(upper[median].as_f64())),
            ("ceiling_max", Json::opt_float(max.as_f64())),
            ("subset", interval(delta)),
        ]))
    }
}

/// Apply the same inventory thresholds and paired interval to a new cell.
pub(in crate::traffic::repair) fn inventory_screen(
    case: &str,
    profile: &str,
    charges: impl ExactSizeIterator<Item = (u128, u128, u128)>,
    valid: bool,
) -> Result<(&'static str, Json), Error> {
    if charges.len() != SEEDS.len() {
        return Ok(("inconclusive", Json::Null));
    }
    let mut decision = Decision::default();
    let shares = decision.shares("inventory_wire", case, profile, charges, valid)?;
    Ok((decision.verdict(), shares))
}

fn effects(
    case: &str,
    profile: &str,
    baseline: &[Sample],
    samples: &[Sample],
) -> Result<Json, Error> {
    let mut effects = BTreeMap::new();
    for (metric, cost, multiplier) in [
        ("storage_gb_per_gb", "durable_byte_ns", 1),
        ("traffic_gb_per_gb", "interface_bytes", WINDOW),
    ] {
        let series = |rows: &[Sample]| {
            rows.iter()
                .map(|row| {
                    Ratio::new(
                        row.totals[cost] * u128::from(multiplier),
                        row.totals["useful_byte_ns"],
                    )
                })
                .collect()
        };
        let delta = paired(case, profile, metric, series(baseline), series(samples))?;
        effects.insert(metric.into(), interval(delta));
    }
    Ok(Json::Object(effects))
}

fn means(t: &Totals) -> Json {
    let n = SEEDS.len() as f64;
    let useful = t["useful_byte_ns"] as f64;
    let traffic = t["interface_bytes"] as f64;
    let floor = (t["read_floor_bytes"] + t["edit_floor_bytes"]) as f64;
    let disk = t["durable_byte_ns"] as f64;
    let each = |value: f64| Json::float(value / n);
    object([
        ("durable_bytes", each(disk / WINDOW as f64)),
        ("durable_byte_hours", each(hours(t["durable_byte_ns"]))),
        ("useful_bytes", each(useful / WINDOW as f64)),
        ("interface_bytes", each(traffic)),
        ("storage_gb_per_gb", Json::float(disk / useful)),
        (
            "traffic_gb_per_gb",
            Json::float(traffic * WINDOW as f64 / useful),
        ),
        (
            "traffic_gb_per_gb_day",
            Json::float(traffic * NANOS_PER_DAY as f64 / useful),
        ),
        (
            "storage_floor_gb_per_gb",
            Json::float((t["target_byte_ns"] + t["pin_surplus_byte_ns"]) as f64 / useful),
        ),
        (
            "traffic_floor_gb_per_gb",
            Json::float(floor * WINDOW as f64 / useful),
        ),
        (
            "traffic_floor_gb_per_gb_day",
            Json::float(floor * NANOS_PER_DAY as f64 / useful),
        ),
    ])
}

fn validate(matrix: &Matrix) -> Result<(), Error> {
    if matrix.len() != CASES.len() * PROFILES.len() {
        return Err("incomplete HE-06 matrix".into());
    }
    for (case, _) in CASES {
        for profile in PROFILES {
            let rows = matrix.get(&(case, profile)).ok_or("missing HE-06 cell")?;
            if !rows.iter().map(|r| r.seed).eq(SEEDS) {
                return Err(format!("missing or mispaired seed in {case}/{profile}").into());
            }
            for (i, row) in rows.iter().enumerate() {
                let reference = if case == "small-objects" {
                    case
                } else {
                    "no-event"
                };
                if row.root != matrix[&(reference, "direct")][i].root
                    || row.totals["useful_byte_ns"] == 0
                    || row.totals["useful_byte_ns"] != rows[0].totals["useful_byte_ns"]
                {
                    return Err("unmatched initial content or useful window".into());
                }
            }
        }
    }
    Ok(())
}

pub(super) fn reduce(matrix: &Matrix) -> Result<Json, Error> {
    validate(matrix)?;
    let columns: Vec<_> = ["interface_bytes", "durable_byte_ns"]
        .into_iter()
        .chain(FAILURES)
        .chain(SCREENS.iter().flat_map(|s| [s.ceiling, s.supported]))
        .collect();
    let mut cells = BTreeMap::new();
    let mut decisions = BTreeMap::<_, Decision>::new();
    for (case, control) in CASES {
        for profile in PROFILES {
            let rows = &matrix[&(case, profile)];
            let mut t = Totals::new();
            let mut observations = Vec::new();
            let mut series = Vec::new();
            for row in rows {
                for (&key, value) in &row.totals {
                    *t.entry(key).or_default() += value;
                }
                observations.push(row.observation.clone());
                series.push(Json::Array(
                    columns
                        .iter()
                        .map(|c| Json::uint128(row.totals[c]))
                        .collect(),
                ));
            }
            charges::reconcile(&t)?;
            let valid = FAILURES.iter().all(|k| t[k] == 0);
            let mut shares = BTreeMap::new();
            for s in &SCREENS {
                let decision = decisions.entry(s.family).or_default();
                shares.insert(
                    s.metric.into(),
                    decision.observe(s, case, profile, rows, valid)?,
                );
            }
            cells.insert(
                format!("{case}/{profile}"),
                object([
                    ("n", count(rows.len())),
                    ("eligible", Json::Bool(valid)),
                    ("observations_sha256", digest(&Json::Array(observations))?),
                    ("totals", charges::json(&t)),
                    ("series", Json::Array(series)),
                    ("means", means(&t)),
                    (
                        "paired_change",
                        effects(case, profile, &matrix[&(control, profile)], rows)?,
                    ),
                    ("shares", Json::Object(shares)),
                ]),
            );
        }
    }
    let results = decisions.into_iter().map(|(family, decision)| {
        let verdict = decision.verdict();
        println!(
            "{family}: {verdict} ({} qualifying cells/bills)",
            decision.qualifying.len()
        );
        (
            family.into(),
            object([
                ("verdict", Json::string(verdict)),
                ("qualifying", Json::Array(decision.qualifying)),
            ]),
        )
    });
    Ok(object([
        (
            "columns",
            Json::Array(columns.into_iter().map(Json::string).collect()),
        ),
        ("cells", Json::Object(cells)),
        ("decisions", Json::Object(results.collect())),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use collective_object::Cid;

    #[test]
    fn a_ceiling_alone_or_a_zero_lower_bound_cannot_qualify() -> Result<(), Error> {
        let screen = &SCREENS[0];
        let verdict = |bill, ceiling, subset, zeros, valid| -> Result<_, Error> {
            let mut decision = Decision::default();
            let rows: Vec<_> = SEEDS
                .iter()
                .enumerate()
                .map(|(i, &seed)| Sample {
                    seed,
                    root: Cid::from_draft_sha256(b"example"),
                    observation: Json::Null,
                    totals: Totals::from([
                        (screen.bill, bill),
                        (screen.ceiling, ceiling),
                        (screen.supported, if i < zeros { 0 } else { subset }),
                    ]),
                })
                .collect();
            decision.observe(screen, "sleep", "direct", &rows, valid)?;
            Ok(decision.verdict())
        };
        assert_eq!(verdict(100, 4, 0, 0, true)?, "no-go");
        assert_eq!(verdict(100, 5, 0, 0, true)?, "inconclusive");
        assert_eq!(verdict(100, 65, 9, 0, true)?, "inconclusive");
        assert_eq!(verdict(100, 65, 10, 9, true)?, "inconclusive");
        assert_eq!(verdict(100, 65, 10, 0, false)?, "inconclusive");
        assert_eq!(verdict(0, 0, 0, 0, true)?, "inconclusive");
        assert_eq!(verdict(100, 65, 10, 0, true)?, "proceed");
        assert!(verdict(100, 5, 10, 0, true).is_err());
        Ok(())
    }
}
