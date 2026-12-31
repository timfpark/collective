//! Reduce the same in-memory reports that are hashed and optionally saved.
//! Pair one value per seed on shared, representable probes only. Missing
//! completions keep their slots; never run a test on a successful subset.

use std::collections::BTreeMap;

use super::{Error, Json, PROFILES, Trial, hash, object, seed_list};
use crate::compare::{
    DEFAULT_BOOTSTRAP_RESAMPLES, DEFAULT_BOOTSTRAP_SEED, MetricDirection, MetricUnit, PairedTest,
    RawMetricKind, RawPerSeedValues, paired_raw_statistics,
};
use crate::filesystem::corpus::{Case, MIB, chunks, combined, graph::Profile, sizes};
use crate::scorecard::LatencyMetricSummary;

pub(in crate::filesystem::corpus) fn field<'a>(
    value: &'a Json,
    key: &str,
) -> Result<&'a Json, Error> {
    value
        .as_object()
        .and_then(|o| o.get(key))
        .ok_or_else(|| format!("missing filesystem evidence field '{key}'").into())
}

pub(in crate::filesystem::corpus) fn text<'a>(
    value: &'a Json,
    key: &str,
) -> Result<&'a str, Error> {
    field(value, key)?
        .as_str()
        .ok_or_else(|| format!("expected string '{key}'").into())
}

pub(in crate::filesystem::corpus) fn list<'a>(
    value: &'a Json,
    key: &str,
) -> Result<&'a [Json], Error> {
    field(value, key)?
        .as_array()
        .ok_or_else(|| format!("expected array '{key}'").into())
}

pub(in crate::filesystem::corpus) fn number(value: &Json, key: &str) -> Result<u64, Error> {
    field(value, key)?
        .as_u64()
        .ok_or_else(|| format!("expected integer '{key}'").into())
}

type Key = (&'static str, String, String); // network, layout, probe

#[derive(Default)]
struct Sample {
    controls: BTreeMap<String, String>,
    times: BTreeMap<Key, Option<u64>>,
    failures: Vec<Json>,
    unsupported: Vec<Json>,
}

impl Sample {
    fn time(
        &mut self,
        network: &'static str,
        policy: &str,
        probe: String,
        ns: Option<u64>,
    ) -> Result<(), Error> {
        if self
            .times
            .insert((network, policy.into(), probe), ns)
            .is_some()
        {
            return Err("duplicate observation within one filesystem seed".into());
        }
        Ok(())
    }

    fn files(
        &mut self,
        case: Case,
        report: &Json,
        seed: u64,
        profiles: &Json,
    ) -> Result<(), Error> {
        let layouts = list(report, "layouts")?;
        let policies = if case == Case::Sizes {
            sizes::profiles()?
        } else {
            Vec::new()
        };
        for (index, layout) in layouts.iter().enumerate() {
            let control = field(layout, "control")?;
            let (policy, reference) = match case {
                Case::Sizes => {
                    let policy = text(control, "profile")?;
                    let Some(Profile::Sizes(cuts, _)) = policies.get(index) else {
                        return Err("missing sizing policy".into());
                    };
                    if policies[index].id() != policy {
                        return Err("sizing policy drift".into());
                    }
                    // Same cutter at 1 MiB; the inline variants use fixed cuts.
                    (
                        policy,
                        chunks::Policy {
                            target: MIB,
                            ..*cuts
                        }
                        .id(),
                    )
                }
                Case::Trees => (text(control, "policy")?, Profile::Trees(None).id()),
                Case::Combined => {
                    let policy = text(control, "policy")?;
                    if layouts.len() != combined::ARMS.len() || combined::ARMS[index].id() != policy
                    {
                        return Err("combined policy drift".into());
                    }
                    (policy, Profile::Flat.id())
                }
                _ => return Err("unexpected filesystem evidence case".into()),
            };
            self.controls.insert(policy.into(), reference);
            for checkpoint in list(control, "checkpoints")? {
                if text(checkpoint, "status")? == "unsupported" {
                    self.unsupported.push(object([
                        ("layout", Json::string(policy)),
                        ("limit", checkpoint.clone()),
                    ]));
                }
            }
            for (network, _) in PROFILES {
                let run = single_run(layout, network, seed, profiles)?;
                for op in list(run, "operations")? {
                    let outcome = text(op, "outcome")?;
                    if !matches!(outcome, "verified" | "proven_miss" | "unsupported") {
                        self.failures.push(object([
                            ("layout", Json::string(policy)),
                            ("profile", Json::string(network)),
                            ("target_index", field(op, "target_index")?.clone()),
                            ("phase", field(op, "phase")?.clone()),
                            ("outcome", Json::string(outcome)),
                        ]));
                    }
                }
                for group in list(run, "summary")? {
                    let phase = text(group, "phase")?;
                    let op = text(group, "operation")?;
                    if matches!(phase, "one_shot" | "after_listing")
                        && matches!(
                            op,
                            "first_64_kib" | "random_range" | "page_1025" | "page_4097"
                        )
                    {
                        let complete =
                            number(group, "scheduled")? == number(group, "verified_successes")?;
                        let time = complete.then(|| number(group, "p50_ns")).transpose()?;
                        self.time(network, policy, format!("{phase}/{op}/p50"), time)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn catalogs(
        &mut self,
        report: &Json,
        seed: u64,
        profiles: &Json,
        diagnostic: bool,
    ) -> Result<Json, Error> {
        let mut questions = Vec::new();
        for catalog in list(report, "catalogs")? {
            let id = text(catalog, "id")?;
            questions.push(object([
                ("id", Json::string(id)),
                ("logical_sha256", field(catalog, "logical_sha256")?.clone()),
                ("probes", field(catalog, "probes")?.clone()),
            ]));
            let layouts = field(catalog, "layouts")?
                .as_object()
                .ok_or("missing directory layouts")?;
            for (name, layout) in layouts {
                if text(layout, "status")? == "unsupported" {
                    self.unsupported.push(object([
                        ("layout", Json::string(name)),
                        ("limit", layout.clone()),
                    ]));
                    continue;
                }
                let policy = text(field(layout, "history")?, "policy")?;
                self.controls.insert(policy.into(), Profile::Flat.id());
                for (network, _) in PROFILES {
                    let run = single_run(layout, network, seed, profiles)?;
                    if id == "names-256" || diagnostic {
                        for op in list(run, "operations")? {
                            if field(op, "edit_index")?.is_null() {
                                let probe = format!(
                                    "{id}/{}/{}",
                                    text(op, "phase")?,
                                    text(op, "operation")?
                                );
                                self.time(network, policy, probe, Some(number(op, "latency_ns")?))?;
                            }
                        }
                    }
                }
            }
        }
        Ok(Json::string(hash(&Json::Array(questions))?))
    }

    fn shards(&mut self, report: &Json, seed: u64, profiles: &Json) -> Result<(), Error> {
        let pairs = list(report, "pairs")?;
        if field(report, "link_profiles_sha256")? != profiles || pairs.len() != PROFILES.len() {
            return Err("filesystem shard profile drift".into());
        }
        let reference = text(field(report, "control")?, "policy")?;
        for (pair, (network, _)) in pairs.iter().zip(PROFILES) {
            if text(pair, "profile")? != network || number(pair, "seed")? != seed {
                return Err("unpaired filesystem shard observation".into());
            }
            for arm in ["control", "candidate"] {
                let policy = text(field(report, arm)?, "policy")?;
                self.controls.insert(policy.into(), reference.into());
                let run = field(pair, arm)?;
                let failed = field(run, "failed_at")?;
                if !failed.is_null() {
                    self.failures.push(object([
                        ("layout", Json::string(policy)),
                        ("profile", Json::string(network)),
                        ("failed_at", failed.clone()),
                    ]));
                }
                let times = field(field(run, "edit_summary")?, "edit_propagation_time_ns")?;
                let ns = (!times.is_null())
                    .then(|| number(times, "p50"))
                    .transpose()?;
                self.time(network, policy, "edit_propagation/p50".into(), ns)?;
            }
        }
        Ok(())
    }
}

fn single_run<'a>(
    layout: &'a Json,
    network: &str,
    seed: u64,
    profiles: &Json,
) -> Result<&'a Json, Error> {
    let actual = field(layout, "profiles")?;
    let entry = field(actual, network)?;
    let [run] = list(entry, "runs")? else {
        return Err("expected one replay-checked run per filesystem seed".into());
    };
    if actual
        .as_object()
        .is_none_or(|map| map.len() != PROFILES.len())
        || field(entry, "link_profile_sha256")? != field(profiles, network)?
        || number(run, "seed")? != seed
    {
        return Err(format!("filesystem profile or seed drift: {network}/{seed}").into());
    }
    Ok(run)
}

#[derive(Default)]
pub(super) struct Observations {
    runs: Vec<Json>,
    controls: BTreeMap<String, String>,
    series: BTreeMap<Key, Vec<Option<u64>>>,
}

impl Observations {
    pub(super) fn record(
        &mut self,
        trial: Trial,
        seed: u64,
        profiles: &Json,
        report: &Json,
        digest: String,
    ) -> Result<(), Error> {
        let workload = field(report, "workload")?;
        if field(report, "seeds")? != &seed_list(&[seed])
            || field(report, "duplicate_seed_trace_check")? != &Json::Bool(true)
            || text(report, "fixture_sha256")? != hash(workload)?
        {
            return Err("filesystem fixture or replay provenance mismatch".into());
        }
        let mut sample = Sample::default();
        let mut row = BTreeMap::from([
            ("seed".into(), Json::uint(seed)),
            (
                "fixture_sha256".into(),
                field(report, "fixture_sha256")?.clone(),
            ),
            ("output_sha256".into(), Json::string(digest)),
        ]);
        match trial {
            Trial::Files(case) => sample.files(case, report, seed, profiles)?,
            Trial::Directory(_) => {
                row.insert(
                    "catalogs_sha256".into(),
                    sample.catalogs(report, seed, profiles, trial.diagnostic())?,
                );
            }
            Trial::Shards(_) => sample.shards(report, seed, profiles)?,
        }
        if !matches!(trial, Trial::Shards(_)) {
            for key in ["data_seed", "request_seed"] {
                row.insert(key.into(), field(workload, key)?.clone());
            }
            for key in ["checkpoints", "requests"] {
                row.insert(
                    format!("{key}_sha256"),
                    Json::string(hash(field(workload, key)?)?),
                );
            }
        }
        if !self.runs.is_empty()
            && (self.controls != sample.controls || self.series.keys().ne(sample.times.keys()))
        {
            return Err("filesystem layouts or probes changed between seeds".into());
        }
        self.controls = sample.controls;
        for (key, time) in sample.times {
            self.series.entry(key).or_default().push(time);
        }
        row.insert("failures".into(), Json::Array(sample.failures));
        row.insert("unsupported".into(), Json::Array(sample.unsupported));
        self.runs.push(Json::Object(row));
        Ok(())
    }

    pub(super) fn finish(self, trial: Trial, seeds: &[u64]) -> Result<Json, Error> {
        if self.runs.len() != seeds.len()
            || seeds.is_empty()
            || self.controls.is_empty()
            || self.series.is_empty()
            || (trial.diagnostic() && seeds.len() != 1)
        {
            return Err("incomplete filesystem trial".into());
        }
        for (row, &seed) in self.runs.iter().zip(seeds) {
            if number(row, "seed")? != seed {
                return Err("filesystem seed order drift".into());
            }
        }
        let mut profiles = BTreeMap::new();
        for (name, _) in PROFILES {
            let mut cells = Vec::new();
            for ((network, layout, probe), values) in &self.series {
                if name != *network {
                    continue;
                }
                if trial.diagnostic() {
                    cells.push(object([
                        ("layout", Json::string(layout)),
                        ("probe", Json::string(probe)),
                        ("latency_ns", Json::opt_uint(values[0])),
                    ]));
                    continue;
                }
                let control = &self.controls[layout];
                let baseline = self
                    .series
                    .get(&(name, control.clone(), probe.clone()))
                    .ok_or("missing matched filesystem control")?;
                let summary = LatencyMetricSummary::from_per_seed(
                    values.clone(),
                    values.iter().map(Option::is_none).collect(),
                );
                let comparison =
                    if control == layout || baseline.contains(&None) || values.contains(&None) {
                        Json::Null
                    } else {
                        paired(&trial.name(), network, probe, baseline, values)?
                    };
                cells.push(object([
                    ("layout", Json::string(layout)),
                    ("control", Json::string(control)),
                    ("probe", Json::string(probe)),
                    ("latency_ms", summary.to_json()),
                    ("paired_delta_ms", comparison),
                ]));
            }
            profiles.insert(name.into(), Json::Array(cells));
        }
        Ok(object([
            ("diagnostic_only", Json::Bool(trial.diagnostic())),
            ("seeds", seed_list(seeds)),
            (
                "layouts",
                Json::Array(self.controls.keys().map(Json::string).collect()),
            ),
            ("runs", Json::Array(self.runs)),
            ("profiles", Json::Object(profiles)),
        ]))
    }
}

fn paired(
    scenario: &str,
    profile: &str,
    metric: &str,
    control: &[Option<u64>],
    candidate: &[Option<u64>],
) -> Result<Json, Error> {
    let (Some(delta), Some(checks), _) = paired_raw_statistics(
        &RawPerSeedValues::U64(control.to_vec()),
        &RawPerSeedValues::U64(candidate.to_vec()),
        PairedTest {
            raw_kind: RawMetricKind::DurationNsMs,
            unit: MetricUnit::Milliseconds,
            direction: MetricDirection::LowerIsBetter,
            min_abs: None,
            min_rel: None,
            resamples: DEFAULT_BOOTSTRAP_RESAMPLES,
            bootstrap_seed: DEFAULT_BOOTSTRAP_SEED,
            scenario,
            profile,
            dimension: "filesystem",
            metric,
        },
    ) else {
        return Err("incomplete filesystem pairs".into());
    };
    Ok(object([
        ("seed_count", Json::uint(checks.paired_seed_count as u64)),
        ("median", Json::float(delta.median_delta)),
        ("ci95_low", Json::float(delta.ci95_low)),
        ("ci95_high", Json::float(delta.ci95_high)),
        ("wilcoxon_p_two_sided", Json::float(checks.wilcoxon.p_value)),
    ]))
}
