//! Score the sealed observations only. Capacity is not a speed claim;
//! scheduling cannot repair a serial metadata violation.

use super::archive::Evidence;
use super::{
    BTreeMap, Batch, Error, Factor, Json, LAYOUTS, MINIMUM, PROFILES, Trial, combined, fresh,
    object, seed_list,
};
use crate::compare::{
    DEFAULT_BOOTSTRAP_RESAMPLES, DEFAULT_BOOTSTRAP_SEED, DecimalBound, MetricDirection, MetricUnit,
    PairedTest, RawMetricKind, RawPerSeedValues, StatisticalClassification as Class,
    paired_raw_statistics,
};
use crate::scorecard::nearest_rank_u64;

struct Primary {
    name: &'static str,
    trial: &'static str,
    probe: &'static str,
    arms: [&'static str; 2],
    raw: RawMetricKind,
    unit: MetricUnit,
}

const PRIMARIES: [Primary; 5] = [
    Primary {
        name: "chunk-target",
        trial: "sizes",
        probe: "one_shot/first_64_kib/p95",
        arms: ["fixed-1024", "fixed-256"],
        raw: RawMetricKind::DurationNsMs,
        unit: MetricUnit::Milliseconds,
    },
    Primary {
        name: "inline-cutoff",
        trial: "sizes",
        probe: "one_shot/page_4097/p95",
        arms: ["fixed-1024", "inline-16"],
        raw: RawMetricKind::DurationNsMs,
        unit: MetricUnit::Milliseconds,
    },
    Primary {
        name: "chunker",
        trial: "shards-chunker",
        probe: "repeat/bytes_sent_per_edit",
        arms: ["fixed-256", "fastcdc-gear-256"],
        raw: RawMetricKind::ScalarBytes,
        unit: MetricUnit::Bytes,
    },
    Primary {
        name: "parallel",
        trial: "batch",
        probe: "one_shot/listing_257/latency_ns",
        arms: ["serial", "parallel"],
        raw: RawMetricKind::DurationNsMs,
        unit: MetricUnit::Milliseconds,
    },
    Primary {
        name: "batch",
        trial: "batch",
        probe: "one_shot/listing_257/network_calls",
        arms: ["parallel", "batch"],
        raw: RawMetricKind::ScalarCounts,
        unit: MetricUnit::Count,
    },
];

pub(super) fn primaries() -> Json {
    Json::Object(
        PRIMARIES
            .iter()
            .map(|p| {
                (
                    p.name.into(),
                    object([
                        ("case", Json::string(p.trial)),
                        ("probe", Json::string(p.probe)),
                        ("arms", Json::Array(p.arms.map(Json::string).into())),
                        (
                            "raw_unit",
                            Json::string(if p.unit == MetricUnit::Milliseconds {
                                "ns"
                            } else {
                                p.unit.as_str()
                            }),
                        ),
                    ]),
                )
            })
            .collect(),
    )
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Status {
    Eligible,
    Rejected,
    Inconclusive,
}

impl Status {
    fn name(self) -> &'static str {
        match self {
            Self::Eligible => "eligible",
            Self::Rejected => "rejected",
            Self::Inconclusive => "inconclusive",
        }
    }
}

struct Decision(Status, &'static str);

impl Decision {
    fn json(&self) -> Json {
        object([
            ("status", Json::string(self.0.name())),
            ("reason", Json::string(self.1)),
        ])
    }
}

struct Cell {
    class: Class,
    median: f64,
    json: Json,
}

impl Primary {
    fn compare(&self, network: &str, pairs: &[[Option<u64>; 2]]) -> Result<Option<Cell>, Error> {
        let Some(control) = pairs.iter().map(|v| v[0]).collect::<Option<Vec<_>>>() else {
            return Ok(None);
        };
        let Some(candidate) = pairs.iter().map(|v| v[1]).collect::<Option<Vec<_>>>() else {
            return Ok(None);
        };
        let minimum = DecimalBound::from_f64(MINIMUM)?;
        let raw = |v: &[u64]| RawPerSeedValues::U64(v.iter().copied().map(Some).collect());
        let (Some(delta), Some(checks), class) = paired_raw_statistics(
            &raw(&control),
            &raw(&candidate),
            PairedTest {
                raw_kind: self.raw,
                unit: self.unit,
                direction: MetricDirection::LowerIsBetter,
                min_abs: None,
                min_rel: Some(&minimum),
                resamples: DEFAULT_BOOTSTRAP_RESAMPLES,
                bootstrap_seed: DEFAULT_BOOTSTRAP_SEED,
                scenario: self.trial,
                profile: network,
                dimension: "filesystem",
                metric: self.probe,
            },
        ) else {
            return Ok(None);
        };
        let median = checks.median_delta_raw;
        let baseline = nearest_rank_u64(&control, 50).ok_or("empty primary")?;
        let scaled_baseline = match self.raw {
            RawMetricKind::DurationNsMs => baseline as f64 / 1_000_000.0,
            RawMetricKind::DurationNsSecs => baseline as f64 / 1_000_000_000.0,
            _ => baseline as f64,
        };
        Ok(Some(Cell {
            class,
            median,
            json: object([
                ("n", Json::uint(checks.paired_seed_count as u64)),
                ("control_raw", seed_list(&control)),
                ("candidate_raw", seed_list(&candidate)),
                ("median_delta_raw", Json::float(median)),
                (
                    "relative_reduction",
                    Json::opt_float((baseline != 0).then(|| -median / scaled_baseline)),
                ),
                (
                    "ci95",
                    Json::Array(vec![
                        Json::float(delta.ci95_low),
                        Json::float(delta.ci95_high),
                    ]),
                ),
                ("ci_unit", Json::string(self.unit.as_str())),
                ("wilcoxon_p", Json::float(checks.wilcoxon.p_value)),
                ("w_plus", Json::float(checks.wilcoxon.w_plus)),
                ("w_minus", Json::float(checks.wilcoxon.w_minus)),
                ("class", Json::string(class.as_str())),
            ]),
        }))
    }

    fn score(&self, batches: &[Evidence], serial: &Decision) -> Result<(Json, bool), Error> {
        let mut cells = BTreeMap::new();
        let mut improved = batches.len() == 3;
        let mut reversed = false;
        let mut missing = false;
        let mut history_failure = false;
        let policies = match Factor::parse(self.name) {
            Some(factor) => Trial::Shards(factor).policies()?,
            None => vec![combined::ADAPTIVE],
        };
        for batch in batches {
            let mut profiles = BTreeMap::new();
            for (network, _) in PROFILES {
                let samples = &batch.networks[network];
                history_failure |= policies
                    .iter()
                    .any(|p| samples.disqualified.contains(&p.id()));
                let pairs = samples.pairs.get(self.name);
                let cell = match pairs {
                    Some(pairs) if pairs.len() == batch.seeds.len() => {
                        self.compare(network, pairs)?
                    }
                    _ => None,
                };
                let observation = if let Some(cell) = cell {
                    match batch.tier {
                        "full" => {
                            improved &= cell.class == Class::Improved;
                            reversed |= cell.class == Class::Regressed;
                        }
                        "locked" | "unseen" => {
                            improved &= cell.median < 0.0;
                            reversed |= cell.median > 0.0;
                        }
                        _ => {}
                    }
                    cell.json
                } else {
                    missing = true;
                    Json::Null
                };
                profiles.insert(network.into(), observation);
            }
            cells.insert(batch.tier.into(), Json::Object(profiles));
        }
        let decision = if history_failure {
            Decision(Status::Rejected, "policy failed exact history comparison")
        } else if self.trial == "batch" && serial.0 == Status::Rejected {
            Decision(Status::Rejected, "fixed graph failed the serial gate")
        } else if missing {
            Decision(
                Status::Inconclusive,
                "missing or censored primary; no subset test",
            )
        } else if reversed {
            Decision(Status::Rejected, "Full regression or protected reversal")
        } else if improved && (self.trial != "batch" || serial.0 == Status::Eligible) {
            Decision(
                Status::Eligible,
                "both Full gains confirmed in direction on both protected batches",
            )
        } else {
            Decision(
                Status::Inconclusive,
                "no qualified gain on both networks and both protected batches",
            )
        };
        Ok((
            object([
                ("status", Json::string(decision.0.name())),
                ("reason", Json::string(decision.1)),
                ("batches", Json::Object(cells)),
            ]),
            !missing,
        ))
    }
}

fn serial(index: usize, batches: &[Evidence]) -> Decision {
    let policy = combined::MATRIX[index].id();
    let mut complete = batches.len() == 3;
    for batch in batches {
        for samples in batch.networks.values() {
            let limits = &samples.layouts[index];
            if samples.disqualified.contains(&policy) {
                return Decision(
                    Status::Rejected,
                    "different root or reachable bytes within one policy",
                );
            }
            if limits.directory_violations != 0 || limits.file_violations != 0 {
                return Decision(
                    Status::Rejected,
                    "serial directory or file metadata request budget exceeded",
                );
            }
            if limits.capacity < limits.seeds {
                return Decision(
                    Status::Rejected,
                    "cannot verify 257 names and 257 parts above 256 MiB",
                );
            }
            complete &= limits.seeds == batch.seeds.len() && limits.matched > 0;
        }
    }
    if complete {
        Decision(
            Status::Eligible,
            "verified capacity and serial budgets; no speedup implied",
        )
    } else {
        Decision(
            Status::Inconclusive,
            "requires matched Full, locked and unseen serial evidence",
        )
    }
}

pub(super) fn render(plan: &Json, batches: &[Evidence], ordinary: Json) -> Result<Json, Error> {
    let tiers = batches.iter().map(|b| b.tier).collect::<Vec<_>>();
    if !matches!(&tiers[..], ["smoke"] | ["full", "locked", "unseen"]) {
        return Err("incomplete filesystem evaluation".into());
    }
    let mut details = BTreeMap::new();
    for batch in batches {
        let expected = match batch.tier {
            "smoke" => Batch::Smoke,
            "full" => Batch::Full,
            "locked" => Batch::Locked,
            _ => {
                fresh(&batch.seeds)?;
                Batch::Unseen(&batch.seeds)
            }
        };
        if batch.networks.len() != PROFILES.len()
            || PROFILES
                .iter()
                .any(|(name, _)| !batch.networks.contains_key(name))
            || batch.seeds != expected.seeds()
        {
            return Err("incomplete filesystem profiles or seed set".into());
        }
        let profiles = batch
            .networks
            .iter()
            .map(|(&network, samples)| (network.into(), samples.diagnostics()))
            .collect();
        details.insert(
            batch.tier.into(),
            object([
                ("seeds", seed_list(&batch.seeds)),
                ("manifest_sha256", Json::string(&batch.digest)),
                ("profiles", Json::Object(profiles)),
            ]),
        );
    }
    let layouts = LAYOUTS
        .iter()
        .enumerate()
        .map(|(i, &name)| (name.into(), serial(i, batches).json()))
        .collect();
    let mut integration = serial(LAYOUTS.len() - 1, batches);
    let mut scores = BTreeMap::new();
    let mut complete = true;
    for primary in PRIMARIES {
        let (score, measured) = primary.score(batches, &integration)?;
        complete &= measured;
        scores.insert(primary.name.into(), score);
    }
    if !complete && integration.0 == Status::Eligible {
        integration = Decision(
            Status::Inconclusive,
            "missing primary evidence alongside serial capacity",
        );
    }
    Ok(object([
        ("kind", Json::string("filesystem_adaptive_verdict")),
        ("schema_version", Json::uint(1)),
        ("plan", plan.clone()),
        ("ordinary", ordinary),
        ("batches", Json::Object(details)),
        ("layouts", Json::Object(layouts)),
        ("primaries", Json::Object(scores)),
        ("integration", integration.json()),
    ]))
}
