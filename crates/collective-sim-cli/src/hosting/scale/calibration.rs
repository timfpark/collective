//! Fit only on HE-09's eight matched inputs. Predict from the generated
//! workload, never from the held-back placement, traffic or trace.

use std::collections::BTreeMap;

use crate::config::ScenarioManifest;
use crate::dag_workload::dag_level_node_count;
use crate::hosting::analysis::{Axes, Terms};
use crate::hosting::{MATRIX, Role, measure};
use crate::read_sim::Links;
use crate::scorecard::NANOS_PER_SEC;

use super::{Error, Json, digest, field, number, object};

#[cfg(test)]
mod tests;

const OVERLAP: [&str; 2] = ["check_size", "check_shape"];
const STRESS: [&str; 4] = ["many_at_16", "peers_32", "day", "retry"];
// (output, percent of the observation, absolute allowance in the same units).
const OUTPUTS: [(&str, u64, u64); 5] = [
    ("mean_durable_bytes", 1, 0),
    ("interface_bytes", 5, 0),
    ("requests", 5, 0),
    ("placement_ns", 10, 0),
    ("uplink_queue_wait_ns", 10, 1_000_000),
];

pub(super) fn policy() -> Json {
    let limits = OUTPUTS.map(|(name, percent, absolute)| {
        (
            name,
            object([
                ("percent", Json::uint(percent)),
                ("absolute", Json::uint(absolute)),
            ]),
        )
    });
    object([
        ("kind", Json::string("cost_only_paired_differences_v1")),
        ("exact_tolerance", Json::uint(0)),
        ("model_limits_max_of", object(limits)),
        (
            "allowed_decision_failure_replay_or_rank_changes",
            Json::uint(0),
        ),
        ("scope", Json::string("reserved_pair_only")),
    ])
}

pub(super) struct Trial {
    role: Role,
    scenario: ScenarioManifest,
    axes: Axes,
    requested: u64,
}

pub(super) fn trials() -> Result<(BTreeMap<&'static str, Trial>, Json), Error> {
    let mut trials = BTreeMap::new();
    let mut plan = BTreeMap::new();
    for &(id, role, case) in MATRIX {
        if !matches!(role, Role::Fit | Role::Validation) && !STRESS.contains(&id) {
            continue;
        }
        let (input, scenario) = case.prepare(id, role)?;
        let scenario = scenario.ok_or("missing HE-09 exact input")?;
        let dag = scenario.dag().ok_or("missing HE-09 tree")?;
        let objects = (0..=dag.depth)
            .map(|level| dag_level_node_count(level, dag.depth, dag.fan_out, dag.leaf_count) as u64)
            .sum();
        let logical = number(&input, "logical_bytes")?;
        let axes = Axes {
            logical,
            exposure: logical,
            objects,
            peers: number(&input, "peers")?,
            hours: number(&input, "hours")?,
        };
        let requested = number(&input, "requested_bytes")?;
        if dag.sharing.is_some()
            || dag.min_leaf_bytes != dag.max_leaf_bytes
            || !scenario.edits.is_empty()
            || matches!(role, Role::Validation) != OVERLAP.contains(&id)
        {
            return Err(format!("unsupported HE-09 input {id}").into());
        }
        trials.insert(
            id,
            Trial {
                role,
                scenario,
                axes,
                requested,
            },
        );
        plan.insert(
            id.into(),
            object([
                ("role", field(&input, "role")?.clone()),
                (
                    "scenario_manifest_sha256",
                    field(&input, "scenario_manifest_sha256")?.clone(),
                ),
                ("logical_bytes", Json::uint(logical)),
                ("objects", Json::uint(objects)),
                ("requested_bytes", Json::uint(requested)),
                ("peers", Json::uint(axes.peers)),
                ("hours", Json::uint(axes.hours)),
            ]),
        );
    }
    Ok((trials, Json::Object(plan)))
}

impl Trial {
    pub(super) fn exact(&self, links: &Links, profile: &str, seed: u64) -> Result<Json, Error> {
        let profile = &links.profile(profile)?.config;
        self.scenario.validate_against_profile(profile)?;
        let measured = measure(&self.scenario, profile, seed, self.role)?;
        let result = measured.result;
        let stage = &result.stage2;
        let storage = &stage.storage_timeline;
        let duration = self.axes.hours * 3600 * NANOS_PER_SEC;
        let durable = storage
            .samples
            .last()
            .ok_or("missing closing storage")?
            .total_honest_durable_bytes;
        let counts = field(field(&measured.row, "traffic")?, "attempt_counts")?;
        if measured.sample.logical != self.axes.logical
            || measured.sample.objects != self.axes.objects
            || measured.sample.requested != self.requested
            || measured.sample.hours != self.axes.hours
            || storage.window_durable_byte_ns != u128::from(durable) * u128::from(duration)
            || number(counts, "total")? != result.total_honest_requests_sent
        {
            return Err("HE-09 exact inputs, storage or request counts disagree".into());
        }
        let mut errors = field(counts, "by_outcome")?
            .as_object()
            .ok_or("missing outcomes")?
            .clone();
        errors.remove("ok");
        errors.remove("absent"); // a successful negative inventory reply
        let stats = &stage.replication.per_host_replication_stats;
        let mut pulls = BTreeMap::new();
        let mut blocked = 0;
        let mut failed = 0;
        let mut rejected = 0;
        let mut unknown = 0;
        for (slot, host) in stats {
            if host.objects_pulled != 0 {
                pulls.insert(slot.to_string(), Json::uint(host.objects_pulled));
            }
            blocked += host.budget_exhaustions;
            failed += host.passes_failed;
            rejected += host.corrupt_rejections;
            unknown += host.unknown_envelope_encounters;
        }
        let tx = result.total_honest_tx_bytes;
        let rx = result.total_honest_rx_bytes;
        Ok(object([
            ("mode", Json::string("exact_he09")),
            ("he09_row_sha256", digest(&measured.row)?),
            ("trace_sha256", Json::string(result.trace_fingerprint)),
            (
                "root_cid",
                Json::string(stage.editions[0].root_cid.to_text()),
            ),
            ("tx_bytes", Json::uint(tx)),
            ("rx_bytes", Json::uint(rx)),
            (
                "durable_byte_ns",
                Json::uint128(storage.window_durable_byte_ns),
            ),
            (
                "measurements",
                object([
                    ("mean_durable_bytes", Json::uint(durable)),
                    ("interface_bytes", Json::uint(tx + rx)),
                    ("requests", Json::uint(result.total_honest_requests_sent)),
                    (
                        "placement_ns",
                        Json::uint(
                            stage
                                .replication
                                .t_initial_converged_ns
                                .ok_or("no placement time")?,
                        ),
                    ),
                    (
                        "uplink_queue_wait_ns",
                        Json::uint128(stage.total_uplink_queue_wait_ns),
                    ),
                ]),
            ),
            ("objects_pulled_by_slot", Json::Object(pulls)),
            ("budget_stops", Json::uint(blocked)),
            ("retries", field(counts, "retry")?.clone()),
            (
                "verified_reads",
                Json::uint(result.opening_speed.completed_remote_reads),
            ),
            (
                "failures",
                object([
                    ("requests", Json::Object(errors)),
                    ("failed_passes", Json::uint(failed)),
                    ("corrupt_rejections", Json::uint(rejected)),
                    ("unknown_envelopes", Json::uint(unknown)),
                ]),
            ),
        ]))
    }
}

struct Point<'a> {
    trial: &'a Trial,
    exact: [u64; OUTPUTS.len()],
    failures: &'a Json,
    decisions_match: bool,
}

impl<'a> Point<'a> {
    fn read(trial: &'a Trial, row: &'a Json) -> Result<Self, Error> {
        let values = field(row, "measurements")?;
        let mut exact = [0; OUTPUTS.len()];
        for (slot, (name, ..)) in exact.iter_mut().zip(OUTPUTS) {
            *slot = number(values, name)?;
            if *slot > 1 << 53 {
                return Err(format!("out-of-range calibration input {name}").into());
            }
        }
        // Three contributors, one initial publisher, no new editions. This is
        // a falsifiable cost assumption, never evidence of a retained copy.
        let pulls = object([
            ("1", Json::uint(trial.axes.objects)),
            ("2", Json::uint(trial.axes.objects)),
        ]);
        let decisions_match = field(row, "objects_pulled_by_slot")? == &pulls
            && number(row, "budget_stops")? == 0
            && number(row, "retries")? == 0
            && number(row, "verified_reads")? == 4;
        Ok(Self {
            trial,
            exact,
            failures: field(row, "failures")?,
            decisions_match,
        })
    }

    fn axes(&self, name: &str) -> Axes {
        let mut axes = self.trial.axes;
        if name == "interface_bytes" {
            // Two remote placements and one read each pay at both interfaces.
            axes.exposure += self.trial.requested / 2;
        }
        axes
    }
}

#[derive(Default)]
pub(super) struct Calibration {
    runs: Vec<Json>,
    worst: [u64; OUTPUTS.len()],
    unsupported: bool,
}

impl Calibration {
    pub(super) fn compare(
        &mut self,
        seed: u64,
        trials: &BTreeMap<&str, Trial>,
        cells: &BTreeMap<&str, Json>,
    ) -> Result<(), Error> {
        let mut points = BTreeMap::new();
        for (&id, trial) in trials {
            points.insert(
                id,
                Point::read(trial, cells.get(id).ok_or("missing calibration cell")?)?,
            );
        }
        let mut metrics = BTreeMap::new();
        let mut divergences = BTreeMap::new();
        for id in OVERLAP.into_iter().chain(STRESS) {
            let p = &points[id];
            let failures_changed = p.failures != points["reference"].failures;
            if OVERLAP.contains(&id) {
                self.unsupported |= !p.decisions_match || failures_changed;
            }
            divergences.insert(
                id.into(),
                object([
                    ("decisions", Json::Bool(!p.decisions_match)),
                    ("failures", Json::Bool(failures_changed)),
                ]),
            );
        }
        for (i, (name, percent, absolute)) in OUTPUTS.into_iter().enumerate() {
            let fit = Terms::fit(|id| (points[id].axes(name), points[id].exact[i] as f64))?;
            let mut comparisons = BTreeMap::new();
            let mut overlap = Vec::new();
            for id in OVERLAP.into_iter().chain(STRESS) {
                let p = &points[id];
                let actual = p.exact[i];
                let prediction = fit.predict(p.axes(name)).round();
                if !prediction.is_finite() || prediction.abs() > (1u64 << 53) as f64 {
                    return Err("unrepresentable cost prediction".into());
                }
                let predicted = prediction as i64;
                let error = predicted.abs_diff(actual.try_into()?);
                let limit = absolute.max(actual * percent / 100);
                let passed = predicted >= 0 && error <= limit;
                // Invert |p - x| <= r*x around p. Never report a narrower
                // interval than an observed miss, even for a rejected fit.
                let radius = error
                    .max(absolute)
                    .max((predicted.unsigned_abs() * percent).div_ceil(100 - percent));
                if OVERLAP.contains(&id) {
                    self.worst[i] = self.worst[i].max(error);
                    self.unsupported |= !passed;
                    overlap.push((actual, predicted, radius));
                }
                comparisons.insert(
                    id.into(),
                    object([
                        ("prediction", Json::float(prediction)),
                        ("absolute_error", Json::uint(error)),
                        ("allowed_error", Json::uint(limit)),
                        ("uncertainty", Json::uint(radius)),
                        ("within_limit", Json::Bool(passed)),
                    ]),
                );
            }
            let [a, b] = overlap[..] else {
                return Err("missing reserved overlap".into());
            };
            let rank_changed = a.0.cmp(&b.0) != a.1.cmp(&b.1);
            self.unsupported |= rank_changed;
            metrics.insert(
                name.into(),
                object([
                    ("comparisons", Json::Object(comparisons)),
                    ("overlap_rank_changed", Json::Bool(rank_changed)),
                    ("overlap_absolute_delta", Json::uint(a.1.abs_diff(b.1))),
                    ("overlap_delta_uncertainty", Json::uint(a.2 + b.2)),
                    (
                        "overlap_delta_within_uncertainty",
                        Json::Bool(a.1.abs_diff(b.1) <= a.2 + b.2),
                    ),
                ]),
            );
        }
        self.runs.push(object([
            ("seed", Json::uint(seed)),
            ("divergences", Json::Object(divergences)),
            ("outputs", Json::Object(metrics)),
        ]));
        Ok(())
    }

    pub(super) fn finish(self, profile: &str) -> Json {
        let status = if self.unsupported {
            "unsupported"
        } else {
            "within_limits_on_reserved_pair_only"
        };
        println!("{profile} cost-only calibration: {status}");
        let worst = OUTPUTS
            .into_iter()
            .zip(self.worst)
            .map(|((name, ..), n)| (name.into(), Json::uint(n)))
            .collect();
        object([
            ("mode", Json::string("cost_only")),
            ("overlap_status", Json::string(status)),
            ("overlap_max_absolute_error", Json::Object(worst)),
            (
                "stress_status",
                Json::string("unsupported_diagnostics_only"),
            ),
            ("promoted_candidate", Json::Null),
            ("runs", Json::Array(self.runs)),
        ])
    }
}
