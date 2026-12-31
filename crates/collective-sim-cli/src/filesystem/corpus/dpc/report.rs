//! A network seed contributes exactly one value per endpoint. Neither
//! repeated reads nor replay passes are independent statistical samples.

use std::collections::{BTreeMap, BTreeSet};

use super::super::gate::observations::{field, list, number, text};
use super::super::reads::PHASES;
use super::super::{Answer, Fault};
use super::{
    Arm, COPIES, Codec, EDIT_S, GROUPS, INITIAL_S, Json, P95_NS, P95_PERCENT, REPAIR_S, Recipients,
    Result, Trial, USEFUL_PERCENT, count, group, hash, object,
};
use crate::compare::{
    DEFAULT_BOOTSTRAP_RESAMPLES, DEFAULT_BOOTSTRAP_SEED, DecimalBound, FULL_ADR_MIN_SEEDS,
    MetricDirection, MetricUnit, PairedTest, RawMetricKind, RawPerSeedValues,
    StatisticalClassification as Class, paired_raw_statistics,
};
use crate::read_sim::PROFILES;
use crate::scorecard::{is_percentile_censored, nearest_rank_u64};

pub(super) type Panels = BTreeMap<(String, &'static str), Vec<Observation>>;

#[derive(Default)]
struct Timing {
    first: Vec<u64>,
    complete: Vec<u64>,
    failed: usize,
    calls: u64,
    bytes: u64,
    useful: u64,
}

impl Timing {
    fn json(&self) -> Json {
        let n = self.complete.len() as u64;
        let censored = is_percentile_censored(n, n + self.failed as u64, 95);
        let tail = |v: &[u64]| {
            Json::opt_uint(if censored {
                None
            } else {
                nearest_rank_u64(v, 95)
            })
        };
        let elapsed: u64 = self.complete.iter().sum();
        object([
            ("requests", Json::uint(self.calls)),
            ("wire_bytes", Json::uint(self.bytes)),
            ("failures", count(self.failed)),
            ("first_verified_p95_ns", tail(&self.first)),
            ("complete_p95_ns", tail(&self.complete)),
            (
                "useful_bytes_s",
                Json::opt_float(
                    (elapsed != 0 && self.useful != 0)
                        .then(|| self.useful as f64 * 1e9 / elapsed as f64),
                ),
            ),
        ])
    }
}

pub(super) struct Observation {
    seed: u64,
    fixture: String,
    stored: BTreeMap<&'static str, u64>,
    cold: BTreeMap<&'static str, u64>,
    calls: Vec<u64>,
    timings: BTreeMap<String, Timing>,
    imports: Vec<u64>,
    edits: Vec<u64>,
    repair: u64,
    missed: usize,
    archive: String,
    graph_bytes: u64,
    access: u64,
    keys: u64,
    tx: u64,
    requests: u64,
    edit_tx: u64,
    repair_tx: u64,
}

impl Observation {
    pub fn read(trial: &Trial, seed: u64, row: &Json) -> Result<Self> {
        let supported = trial.paths.iter().flatten().count();
        let reads = list(row, "reads")?;
        if reads.len() != PHASES.len() * supported
            || number(row, "copies")? != COPIES as u64
            || number(row, "recovered_requests")? != supported as u64
            || number(row, "recovery_wire_bytes")? != 0
            || text(row, "trace_fingerprint")?.is_empty()
            || number(field(row, "custody")?, "unknown_byte_ns")? != 0
        {
            return Err("incomplete DPC-5 safety evidence".into());
        }
        let mut cold = BTreeMap::from(GROUPS.map(|g| (g, 0)));
        let mut timings = BTreeMap::<String, Timing>::new();
        let mut calls = Vec::new();
        let mut rows = reads.iter();
        for (target, path) in trial.paths.iter().enumerate() {
            if path.is_none() {
                continue;
            }
            for (phase, _) in PHASES {
                let sample = rows.next().ok_or("missing DPC-5 phase")?;
                let index = if phase == "cold_list" {
                    trial.input.listings[target]
                } else {
                    target
                };
                let r = &trial.input.w.requests[index];
                let op = trial.input.case.operation(r);
                let outcome = match (phase, r.fault) {
                    ("one_shot", Some(Fault::Missing)) => "unavailable",
                    ("one_shot", Some(Fault::Corrupt)) => "corrupt_rejected",
                    _ => "verified",
                };
                let useful = match &r.expected {
                    Answer::Bytes(b) if outcome == "verified" => b.len() as u64,
                    _ => 0,
                };
                let bytes = number(sample, "wire_bytes")?;
                let requests = number(sample, "requests")?;
                if number(sample, "target_index")? != target as u64
                    || number(sample, "request_index")? != index as u64
                    || text(sample, "phase")? != phase
                    || text(sample, "operation")? != op
                    || text(sample, "status")? != outcome
                    || number(sample, "useful_bytes")? != useful
                    || (phase == "repeat" && (requests != 0 || bytes != 0))
                {
                    return Err("changed DPC-5 request, cache or outcome".into());
                }
                calls.push(requests);
                if phase == "one_shot" {
                    let label = group(trial.input.w.checkpoints[r.target].id);
                    for key in [label, "all"] {
                        *cold.entry(key).or_default() += bytes;
                    }
                }
                let timing = timings.entry(format!("{phase}/{op}")).or_default();
                timing.calls += requests;
                timing.bytes += bytes;
                if outcome != "verified" {
                    timing.failed += 1;
                } else if requests > 0 {
                    timing.useful += useful;
                    timing.first.push(number(sample, "first_verified_ns")?);
                    timing.complete.push(number(sample, "elapsed_ns")?);
                }
            }
        }
        let mut missed = 0;
        let mut duration = |window: &Json, limit: u64| -> Result<u64> {
            let ns = number(window, "observed_ns")?;
            let met = ns <= limit * 1_000_000_000;
            if number(window, "deadline_s")? != limit
                || field(window, "met")? != &Json::Bool(met)
                || field(window, "converged_ns")? != &Json::opt_uint(met.then_some(ns))
            {
                return Err("inconsistent convergence evidence".into());
            }
            missed += usize::from(!met);
            Ok(ns)
        };
        let mut imports = Vec::new();
        let mut edits = Vec::new();
        for step in &trial.steps {
            let ns = duration(
                field(field(row, "placement")?, step.id)?,
                if step.edit { EDIT_S } else { INITIAL_S },
            )?;
            if step.edit {
                edits.push(ns);
            } else {
                imports.push(ns);
            }
        }
        let repair = duration(field(row, "repair")?, REPAIR_S)?;
        let tx = field(row, "category_tx")?;
        let wire = field(row, "wire")?;
        let attempts = field(wire, "attempts")?;
        let sent = number(field(wire, "total")?, "sender_only_bytes")?;
        let attributed = [
            "initial_placement",
            "incremental_edit",
            "user_read",
            "maintenance_repair",
        ]
        .into_iter()
        .try_fold(0u64, |sum, key| -> Result<_> {
            sum.checked_add(number(tx, key)?)
                .ok_or_else(|| "overflowed traffic batch".into())
        })?;
        if sent != attributed
            || number(tx, "unattributed")? != 0
            || number(attempts, "retry")? != 2
            || timings.values().map(|t| t.bytes).sum::<u64>() != number(tx, "user_read")?
        {
            return Err("unreconciled DPC-5 traffic".into());
        }
        let storage = &trial.storage;
        let mut stored = BTreeMap::new();
        for group in GROUPS {
            stored.insert(
                group,
                number(field(field(storage, "retained")?, group)?, "retained_bytes")?,
            );
        }
        Ok(Self {
            seed,
            fixture: hash(&trial.input.fingerprint)?,
            stored,
            cold,
            calls,
            timings,
            imports,
            edits,
            repair,
            missed,
            archive: hash(storage)?,
            graph_bytes: number(storage, "file_graph_bytes")?,
            access: number(storage, "access_bytes")?,
            keys: number(storage, "new_card_bytes")? + number(storage, "private_credential_bytes")?,
            tx: sent,
            requests: number(attempts, "total")?,
            edit_tx: number(tx, "incremental_edit")?,
            repair_tx: number(tx, "maintenance_repair")?,
        })
    }
}

fn median(v: &[u64]) -> u64 {
    nearest_rank_u64(v, 50).expect("validated nonempty seed panel")
}

pub(super) fn paired(
    profile: &str,
    metric: &str,
    base: &[u64],
    candidate: &[u64],
) -> Result<(Json, bool)> {
    if base.is_empty() || base.len() != candidate.len() || base.contains(&0) {
        return Err("incomplete DPC-5 comparison".into());
    }
    let raw = |series: &[u64]| RawPerSeedValues::U64(series.iter().copied().map(Some).collect());
    let minimum = DecimalBound::from_f64(USEFUL_PERCENT as f64 / 100.0)?;
    let (Some(delta), Some(check), class) = paired_raw_statistics(
        &raw(base),
        &raw(candidate),
        PairedTest {
            raw_kind: RawMetricKind::ScalarBytes,
            unit: MetricUnit::Bytes,
            direction: MetricDirection::LowerIsBetter,
            min_abs: None,
            min_rel: Some(&minimum),
            resamples: DEFAULT_BOOTSTRAP_RESAMPLES,
            bootstrap_seed: DEFAULT_BOOTSTRAP_SEED,
            scenario: "dpc-5",
            profile,
            dimension: "filesystem",
            metric,
        },
    ) else {
        return Err("missing DPC-5 pairs".into());
    };
    Ok((
        object([
            ("n", count(check.paired_seed_count)),
            ("control_bytes", Json::uint(median(base))),
            ("candidate_bytes", Json::uint(median(candidate))),
            ("median_delta_bytes", Json::float(delta.median_delta)),
            (
                "reduction",
                Json::float(-check.median_delta_raw / median(base) as f64),
            ),
            (
                "ci95_bytes",
                Json::Array(vec![
                    Json::float(delta.ci95_low),
                    Json::float(delta.ci95_high),
                ]),
            ),
            ("wilcoxon_p_two_sided", Json::float(check.wilcoxon.p_value)),
            ("class", Json::string(class.as_str())),
        ]),
        class == Class::Improved,
    ))
}

fn screen(base: &[Observation], trial: &[Observation]) -> Result<BTreeSet<String>> {
    let mut vetoes = BTreeSet::new();
    for (a, b) in base.iter().zip(trial) {
        if a.seed != b.seed
            || a.fixture != b.fixture
            || a.calls.len() != b.calls.len()
            || a.timings.keys().ne(b.timings.keys())
        {
            return Err("unmatched DPC-5 evidence".into());
        }
        if a.missed + b.missed != 0 {
            vetoes.insert("convergence_deadline".into());
        }
        if b.requests > a.requests || b.calls.iter().zip(&a.calls).any(|(y, x)| y > x) {
            vetoes.insert("extra_requests".into());
        }
        if b.stored["dense"] > a.stored["dense"] || b.cold["dense"] > a.cold["dense"] {
            vetoes.insert("dense_expansion".into());
        }
        for (label, t) in &a.timings {
            let u = &b.timings[label];
            for (left, right) in [(&t.first, &u.first), (&t.complete, &u.complete)] {
                if left.len() != right.len() {
                    return Err("unmatched latency coverage".into());
                }
                if let (Some(x), Some(y)) =
                    (nearest_rank_u64(left, 95), nearest_rank_u64(right, 95))
                    && y > x + (x * P95_PERCENT).div_ceil(100) + P95_NS
                {
                    vetoes.insert(format!("p95:{label}"));
                }
            }
        }
    }
    Ok(vetoes)
}

fn panel(
    arm: Arm,
    profile: &str,
    tier: &str,
    samples: &[Observation],
    base: &[Observation],
    public: &[Observation],
) -> Result<Json> {
    let vetoes = screen(base, samples)?;
    let mut groups = BTreeMap::new();
    for label in GROUPS {
        let series = |v: &[Observation], cold: bool| -> Vec<_> {
            v.iter()
                .map(|o| if cold { o.cold[label] } else { o.stored[label] })
                .collect()
        };
        let compare = |cold, metric| {
            paired(
                profile,
                &format!("{}:{label}:{metric}", arm.id()),
                &series(base, cold),
                &series(samples, cold),
            )
        };
        let (stored, smaller) = compare(false, "retained")?;
        let (wire, less) = compare(true, "cold")?;
        let status = if !vetoes.is_empty() {
            "rejected"
        } else if arm.codec == Codec::None {
            "control"
        } else if samples.len() < FULL_ADR_MIN_SEEDS {
            "inconclusive"
        } else {
            match tier {
                "full" if smaller && less => "eligible_for_confirmation",
                "locked" | "unseen" if smaller && less => "confirmed",
                "full" | "locked" | "unseen" => "prefer_none",
                _ => "inconclusive",
            }
        };
        groups.insert(
            label.into(),
            object([
                ("retained", stored),
                ("cold_wire", wire),
                ("measurement", Json::string(status)),
            ]),
        );
    }
    let mut timings = BTreeMap::<&str, Timing>::new();
    for sample in samples {
        for (name, t) in &sample.timings {
            let out = timings.entry(name).or_default();
            out.first.extend(&t.first);
            out.complete.extend(&t.complete);
            out.calls += t.calls;
            out.bytes += t.bytes;
            out.useful += t.useful;
            out.failed += t.failed;
        }
    }
    let value = |f: fn(&Observation) -> u64| median(&samples.iter().map(f).collect::<Vec<_>>());
    let cost = |f: fn(&Observation) -> u64| {
        let mut deltas: Vec<_> = samples
            .iter()
            .zip(public)
            .map(|(s, p)| i128::from(f(s)) - i128::from(f(p)))
            .collect();
        deltas.sort_unstable();
        Json::float(deltas[(deltas.len() - 1) / 2] as f64)
    };
    let tail = |v: Vec<_>| Json::opt_uint(nearest_rank_u64(&v, 95));
    Ok(object([
        ("arm", arm.json()),
        ("comparisons", Json::Object(groups)),
        (
            "vetoes",
            Json::Array(vetoes.into_iter().map(Json::string).collect()),
        ),
        (
            "deadline_misses",
            count(samples.iter().map(|s| s.missed).sum()),
        ),
        (
            "placement_observed_p95_ns",
            tail(
                samples
                    .iter()
                    .flat_map(|s| s.imports.iter().copied())
                    .collect(),
            ),
        ),
        (
            "edit_observed_p95_ns",
            tail(
                samples
                    .iter()
                    .flat_map(|s| s.edits.iter().copied())
                    .collect(),
            ),
        ),
        (
            "repair_observed_p95_ns",
            tail(samples.iter().map(|s| s.repair).collect()),
        ),
        ("requests", Json::uint(value(|s| s.requests))),
        ("sender_bytes", Json::uint(value(|s| s.tx))),
        ("edit_sender_bytes", Json::uint(value(|s| s.edit_tx))),
        ("repair_sender_bytes", Json::uint(value(|s| s.repair_tx))),
        ("file_graph_bytes", Json::uint(value(|s| s.graph_bytes))),
        ("access_bytes", Json::uint(value(|s| s.access))),
        ("separate_key_bytes", Json::uint(value(|s| s.keys))),
        (
            "against_same_codec_public",
            object([
                ("graph_bytes", cost(|s| s.graph_bytes)),
                ("retained_bytes", cost(|s| s.stored["all"])),
                ("cold_bytes", cost(|s| s.cold["all"])),
                ("sender_bytes", cost(|s| s.tx)),
                ("requests", cost(|s| s.requests)),
            ]),
        ),
        (
            "reads",
            Json::Object(
                timings
                    .into_iter()
                    .map(|(k, t)| (k.into(), t.json()))
                    .collect(),
            ),
        ),
        (
            "storage_sha256",
            Json::Array(samples.iter().map(|s| Json::string(&s.archive)).collect()),
        ),
    ]))
}

pub(super) fn summarize(panels: &Panels, seeds: &[u64], tier: &str) -> Result<Json> {
    let mut profiles = BTreeMap::new();
    for (profile, _) in PROFILES {
        let mut arms = BTreeMap::new();
        let get = |arm: Arm| -> Result<&[Observation]> {
            let rows = panels.get(&(arm.id(), profile)).ok_or("missing arm")?;
            if rows.iter().map(|s| s.seed).ne(seeds.iter().copied()) || rows.is_empty() {
                return Err("missing, reordered or repeated DPC-5 seed".into());
            }
            Ok(rows)
        };
        for arm in Arm::matrix() {
            let samples = get(arm)?;
            let base = get(Arm {
                codec: Codec::None,
                ..arm
            })?;
            let public = get(Arm {
                recipients: Recipients::Public,
                ..arm
            })?;
            if samples
                .iter()
                .zip(public)
                .any(|(s, p)| s.fixture != p.fixture)
            {
                return Err("private/public fixture mismatch".into());
            }
            arms.insert(arm.id(), panel(arm, profile, tier, samples, base, public)?);
        }
        profiles.insert(profile.into(), Json::Object(arms));
    }
    Ok(Json::Object(profiles))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn synthetic(
        seed: u64,
        stored: [u64; GROUPS.len()],
        cold: [u64; GROUPS.len()],
        missed: usize,
    ) -> Observation {
        Observation {
            seed,
            fixture: "fixture".into(),
            stored: GROUPS.into_iter().zip(stored).collect(),
            cold: GROUPS.into_iter().zip(cold).collect(),
            calls: vec![1],
            timings: BTreeMap::new(),
            imports: vec![10],
            edits: vec![10],
            repair: 10,
            missed,
            archive: "archive".into(),
            graph_bytes: 1_000,
            access: 100,
            keys: 64,
            tx: 2_000,
            requests: 4,
            edit_tx: 200,
            repair_tx: 500,
        }
    }

    fn measurement(report: &Json, label: &str) -> Result<String> {
        Ok(text(field(field(report, "comparisons")?, label)?, "measurement")?.to_owned())
    }

    #[test]
    fn panel_classifies_measurement_across_smoke_full_and_holdout_tiers() -> Result<()> {
        let base_bytes = [1_000; GROUPS.len()];
        // blog: both retained and cold pass (>= 5%); dense: no saving (0%);
        // mixed: retained improves (10%) but cold does not (2%); access: small noise (2%).
        let cand_stored = [900, 1_000, 900, 980, 900];
        let cand_cold = [900, 1_000, 980, 980, 900];
        let compressed = Arm {
            codec: Codec::Brotli,
            recipients: Recipients::MlKem(5),
        };
        let control = Arm {
            codec: Codec::None,
            recipients: Recipients::MlKem(5),
        };

        let make = |n: usize, stored, cold, missed| -> Vec<Observation> {
            (0..n)
                .map(|i| synthetic(10_000 + i as u64, stored, cold, missed))
                .collect()
        };

        let base_full = make(FULL_ADR_MIN_SEEDS, base_bytes, base_bytes, 0);
        let cand_full = make(FULL_ADR_MIN_SEEDS, cand_stored, cand_cold, 0);
        let vetoed_full = make(FULL_ADR_MIN_SEEDS, cand_stored, cand_cold, 1);

        for (tier, expected_pass) in [
            ("full", "eligible_for_confirmation"),
            ("locked", "confirmed"),
            ("unseen", "confirmed"),
        ] {
            let passing = panel(compressed, "tor", tier, &cand_full, &base_full, &base_full)?;
            assert_eq!(measurement(&passing, "blog")?, expected_pass);
            assert_eq!(measurement(&passing, "dense")?, "prefer_none");
            assert_eq!(measurement(&passing, "mixed")?, "prefer_none");
            assert_eq!(measurement(&passing, "access")?, "prefer_none");

            let ctrl = panel(control, "tor", tier, &base_full, &base_full, &base_full)?;
            assert_eq!(measurement(&ctrl, "blog")?, "control");

            let rej = panel(
                compressed,
                "tor",
                tier,
                &vetoed_full,
                &base_full,
                &base_full,
            )?;
            assert_eq!(measurement(&rej, "blog")?, "rejected");
        }

        // Diagnostic smoke tier stays inconclusive even with 20 seeds, and
        // underpowered full/holdout batches (< FULL_ADR_MIN_SEEDS) stay inconclusive.
        let smoke_20 = panel(
            compressed, "tor", "smoke", &cand_full, &base_full, &base_full,
        )?;
        assert_eq!(measurement(&smoke_20, "blog")?, "inconclusive");
        assert_eq!(measurement(&smoke_20, "dense")?, "inconclusive");

        let base_small = make(5, base_bytes, base_bytes, 0);
        let cand_small = make(5, cand_stored, cand_cold, 0);
        let vetoed_small = make(5, cand_stored, cand_cold, 1);
        for tier in ["smoke", "full", "locked", "unseen"] {
            let underpowered = panel(
                compressed,
                "tor",
                tier,
                &cand_small,
                &base_small,
                &base_small,
            )?;
            assert_eq!(measurement(&underpowered, "blog")?, "inconclusive");

            let ctrl = panel(control, "tor", tier, &base_small, &base_small, &base_small)?;
            assert_eq!(measurement(&ctrl, "blog")?, "control");

            let rej = panel(
                compressed,
                "tor",
                tier,
                &vetoed_small,
                &base_small,
                &base_small,
            )?;
            assert_eq!(measurement(&rej, "blog")?, "rejected");
        }
        Ok(())
    }
}
