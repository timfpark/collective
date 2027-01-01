//! Integrate half-open intervals in integer byte-nanoseconds. An object with
//! five copies at k=3 contributes its length once to the above-target bin and
//! twice to physical surplus. Only display units pass through floating point.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use crate::experiment::{locked_dag_inputs, object};
use crate::json::JsonValue as Json;
use crate::runner::{Experiment, RunError, run_single_seed, run_single_seed_inner};
use crate::scorecard::{SIMULATOR_VERSION, SeedRunResult};
use crate::suite::SuiteTier;

use super::{Availability, Histogram, OBSERVER, Report, Sample};

const SCENARIO: &str = "stage2-edits-and-departures";
const NS_PER_HOUR: u64 = 3_600_000_000_000;

pub(crate) fn hours(byte_ns: u128) -> f64 {
    byte_ns as f64 / NS_PER_HOUR as f64
}

#[derive(Default)]
struct Exposure {
    by_count: BTreeMap<usize, u128>,
    deficit: u128,
    surplus: u128,
}

impl Exposure {
    fn add(&mut self, bins: &Histogram, k: usize, dt: u128) {
        for (&count, &bytes) in bins {
            let weight = u128::from(bytes) * dt;
            *self.by_count.entry(count).or_default() += weight;
            self.deficit += k.saturating_sub(count) as u128 * weight;
            self.surplus += count.saturating_sub(k) as u128 * weight;
        }
    }

    fn json(&self, k: usize) -> Json {
        let at = |n| Json::uint128(self.by_count.get(&n).copied().unwrap_or(0));
        let above = self
            .by_count
            .iter()
            .filter(|(n, _)| **n > k)
            .map(|(_, w)| w)
            .sum();
        object([
            (
                "data_byte_ns",
                object([
                    ("zero", at(0)),
                    ("one", at(1)),
                    ("two", at(2)),
                    ("target", at(k)),
                    ("above_target", Json::uint128(above)),
                ]),
            ),
            (
                "peak_copies_per_cid",
                Json::opt_uint(self.by_count.keys().next_back().map(|&n| n as u64)),
            ),
            ("deficit_byte_ns", Json::uint128(self.deficit)),
            ("surplus_byte_ns", Json::uint128(self.surplus)),
            ("deficit_byte_hours", Json::float(hours(self.deficit))),
            ("surplus_byte_hours", Json::float(hours(self.surplus))),
        ])
    }
}

impl Report {
    fn intervals(&self, start: u64, end: u64) -> impl Iterator<Item = (&Sample, u64)> {
        self.samples
            .iter()
            .zip(self.samples.iter().skip(1))
            .filter_map(move |((&at, sample), (&next, _))| {
                let dt = next.min(end).saturating_sub(at.max(start));
                (dt > 0).then_some((sample, dt))
            })
    }

    pub(crate) fn actual_byte_ns(&self, start: u64, end: u64, k: usize) -> (u128, u128) {
        let mut actual = Exposure::default();
        for (sample, dt) in self.intervals(start, end) {
            actual.add(&sample.actual, k, u128::from(dt));
        }
        (actual.deficit, actual.surplus)
    }

    /// Distinct required objects, pins above target and additional volunteer
    /// copies, in byte-nanoseconds. Never charge a pin to both surplus bins.
    pub(crate) fn commitments(&self, start: u64, end: u64) -> (u128, u128, u128) {
        let mut totals = (0, 0, 0);
        for (sample, dt) in self.intervals(start, end) {
            let dt = u128::from(dt);
            totals.0 += u128::from(sample.required_bytes) * dt;
            totals.1 += u128::from(sample.pinned_surplus) * dt;
            totals.2 += u128::from(sample.voluntary_surplus) * dt;
        }
        totals
    }

    /// Count a time interval once even when multiple objects, editions
    /// or overlapping departure waves are short at the same time.
    pub(crate) fn risk_times(&self, start: u64, end: u64) -> BTreeMap<&'static str, u64> {
        let mut times = BTreeMap::new();
        for (sample, dt) in self.intervals(start, end) {
            let below_two = |bins: &Histogram| bins.range(..2).next().is_some();
            for (name, at_risk) in [
                ("below_two_ns", below_two(&sample.actual)),
                ("below_two_reachable_ns", below_two(&sample.reachable)),
                ("below_two_domains_ns", below_two(&sample.domains)),
                (
                    "lost_ns",
                    sample.durable.roots_in_union < sample.required_roots,
                ),
                (
                    "unavailable_ns",
                    sample.accessible.roots_in_union < sample.required_roots,
                ),
            ] {
                *times.entry(name).or_default() += if at_risk { dt } else { 0 };
            }
        }
        times
    }

    pub(crate) fn window(&self, start: u64, end: u64, k: usize) -> Json {
        let mut actual = Exposure::default();
        let mut reachable = Exposure::default();
        let mut domains = Exposure::default();
        let mut feasible = BTreeMap::new();
        let mut segments = Vec::new();
        for (sample, dt) in self.intervals(start, end) {
            *feasible.entry(sample.feasible_k).or_insert(0u64) += dt;
            let dt = u128::from(dt);
            actual.add(&sample.actual, k, dt);
            reachable.add(&sample.reachable, k, dt);
            domains.add(&sample.domains, k, dt);
            segments.push((sample, dt));
        }
        let integral = |value: fn(&Sample) -> u64| -> u128 {
            segments
                .iter()
                .map(|(s, dt)| u128::from(value(s)) * dt)
                .sum()
        };
        let (required, pinned, voluntary) = self.commitments(start, end);
        object([
            ("start_ns", Json::uint(start)),
            ("end_ns", Json::uint(end)),
            ("required_byte_ns", Json::uint128(required)),
            ("actual", actual.json(k)),
            ("reachable", reachable.json(k)),
            ("independent_domains", domains.json(k)),
            (
                "time_by_feasible_k_ns",
                Json::Object(
                    feasible
                        .into_iter()
                        .map(|(n, dt)| (n.to_string(), Json::uint(dt)))
                        .collect(),
                ),
            ),
            (
                "pinned_byte_ns",
                Json::uint128(integral(|s| s.pinned_bytes)),
            ),
            (
                "voluntary_byte_ns",
                Json::uint128(integral(|s| s.voluntary_bytes)),
            ),
            ("pinned_surplus_byte_hours", Json::float(hours(pinned))),
            (
                "voluntary_surplus_byte_hours",
                Json::float(hours(voluntary)),
            ),
            (
                "other_surplus_byte_hours",
                Json::float(hours(actual.surplus - pinned - voluntary)),
            ),
            (
                "required_root_ns",
                Json::uint128(integral(|s| s.required_roots)),
            ),
            (
                "required_path_ns",
                Json::uint128(integral(|s| s.required_paths)),
            ),
            (
                "durable_complete_root_copy_ns",
                Json::uint128(integral(|s| s.durable.complete_root_copies)),
            ),
            (
                "reachable_complete_root_copy_ns",
                Json::uint128(integral(|s| s.accessible.complete_root_copies)),
            ),
            (
                "durable_root_ns",
                Json::uint128(integral(|s| s.durable.roots_in_union)),
            ),
            (
                "reachable_root_ns",
                Json::uint128(integral(|s| s.accessible.roots_in_union)),
            ),
            (
                "durable_path_ns",
                Json::uint128(integral(|s| s.durable.paths_in_union)),
            ),
            (
                "reachable_path_ns",
                Json::uint128(integral(|s| s.accessible.paths_in_union)),
            ),
        ])
    }

    pub(super) fn recent_evidence(&self, at_ns: u64, ttl: u64) -> usize {
        self.verified
            .iter()
            .filter(|(t, _, _)| *t <= at_ns && at_ns - t < ttl)
            .map(|(_, host, cid)| (host, cid))
            .collect::<BTreeSet<_>>()
            .len()
    }

    fn timeline(&self, ttl: u64) -> Json {
        let bins = |h: &Histogram| {
            Json::Object(
                h.iter()
                    .map(|(n, b)| (n.to_string(), Json::uint(*b)))
                    .collect(),
            )
        };
        let availability = |a: &Availability| {
            object([
                ("complete_root_copies", Json::uint(a.complete_root_copies)),
                ("roots_in_union", Json::uint(a.roots_in_union)),
                ("paths_in_union", Json::uint(a.paths_in_union)),
            ])
        };
        Json::Array(
            self.samples
                .iter()
                .map(|(&t, s)| {
                    object([
                        ("at_ns", Json::uint(t)),
                        ("observer_running", Json::Bool(s.observer_running)),
                        ("feasible_k", Json::uint(s.feasible_k as u64)),
                        ("required_cids", Json::uint(s.required_cids)),
                        ("required_bytes", Json::uint(s.required_bytes)),
                        ("bytes_by_actual_copies", bins(&s.actual)),
                        ("bytes_by_reachable_copies", bins(&s.reachable)),
                        ("bytes_by_independent_domains", bins(&s.domains)),
                        ("pinned_bytes", Json::uint(s.pinned_bytes)),
                        ("voluntary_bytes", Json::uint(s.voluntary_bytes)),
                        ("required_roots", Json::uint(s.required_roots)),
                        ("required_paths", Json::uint(s.required_paths)),
                        ("durable", availability(&s.durable)),
                        ("reachable", availability(&s.accessible)),
                        (
                            "recent_verified_peer_cids",
                            Json::uint(self.recent_evidence(t, ttl) as u64),
                        ),
                    ])
                })
                .collect(),
        )
    }

    fn diagnostics(&self) -> Json {
        let hosts = self.sites.iter().map(|(host, site)| {
            object([
                ("host", Json::uint(host.as_u64())),
                ("disk", Json::uint(site.disk.as_u64())),
                ("domain", Json::uint(site.domain())),
                ("dialable", Json::Bool(site.dialable)),
                ("volunteer", Json::Bool(site.volunteer)),
            ])
        });
        let requirements = self.requirements.iter().map(|(((t, _), cid), required)| {
            object([
                ("at_ns", Json::uint(*t)),
                ("cid", Json::string(cid.to_text())),
                ("raw_bytes", Json::uint(self.sizes[cid])),
                ("required", Json::Bool(*required)),
            ])
        });
        let changes = self.changes.iter().map(|(((t, _), host, cid), holding)| {
            object([
                ("at_ns", Json::uint(*t)),
                ("host", Json::uint(host.as_u64())),
                ("cid", Json::string(cid.to_text())),
                ("held", Json::Bool(holding.is_some())),
                (
                    "reachable",
                    Json::Bool(holding.is_some_and(|h| h.reachable)),
                ),
                ("pinned", Json::Bool(holding.is_some_and(|h| h.pinned))),
                ("sleeping", Json::Bool(holding.is_some_and(|h| h.sleeping))),
            ])
        });
        let gets = self.verified.iter().map(|(t, host, cid)| {
            object([
                ("at_ns", Json::uint(*t)),
                ("host", Json::uint(host.as_u64())),
                ("cid", Json::string(cid.to_text())),
            ])
        });
        object([
            ("observer_host", Json::uint(OBSERVER.as_u64())),
            ("hosts", Json::Array(hosts.collect())),
            ("requirements", Json::Array(requirements.collect())),
            ("holder_changes", Json::Array(changes.collect())),
            ("verified_gets", Json::Array(gets.collect())),
        ])
    }
}

fn control(seed: &SeedRunResult) -> Json {
    object([
        ("trace_fingerprint", Json::string(&seed.trace_fingerprint)),
        ("trace_events", Json::uint(seed.trace_events)),
        (
            "total_honest_tx_bytes",
            Json::uint(seed.total_honest_tx_bytes),
        ),
        (
            "total_honest_rx_bytes",
            Json::uint(seed.total_honest_rx_bytes),
        ),
        (
            "total_honest_requests_sent",
            Json::uint(seed.total_honest_requests_sent),
        ),
    ])
}

pub(crate) fn execute(
    seeds: &[u64],
    output: Option<&Path>,
    diagnostics: bool,
) -> Result<(), RunError> {
    let inputs = locked_dag_inputs(SuiteTier::Smoke, &[SCENARIO.to_owned()], Some(seeds), 1)?;
    let scenario = &inputs.scenarios[SCENARIO];
    let manifest = &scenario.manifest;
    let warm = manifest.windows.t_warm_ns();
    let end = manifest.windows.t_end_ns();
    let replication = manifest
        .replication
        .as_ref()
        .filter(|r| r.enabled && r.k_target == 3 && !r.reconcile_interval.is_zero())
        .ok_or_else(|| {
            RunError::new("replica experiment requires the periodic k=3 smoke control")
        })?;
    let k = replication.k_target;
    let ttl = replication.reconcile_interval.as_nanos();
    let mut runs = Vec::new();
    for profile in &inputs.profiles {
        for &seed in &inputs.seeds {
            let run_id = format!("{SCENARIO}/{}/{seed}", profile.config.name);
            let baseline = run_single_seed(manifest, &profile.config, seed)?;
            let mut report = Report::default();
            let observed = run_single_seed_inner(
                manifest,
                &profile.config,
                seed,
                None,
                Some(Experiment::Replicas(&mut report)),
                #[cfg(test)]
                false,
            )?;
            if !baseline.safety.all_passed() {
                return Err(RunError::new(format!("{run_id}: control failed safety")));
            }
            if observed != baseline {
                return Err(RunError::new(format!(
                    "{run_id}: replica observation changed the control"
                )));
            }
            let peak = report
                .samples
                .range(warm..end)
                .filter_map(|(_, sample)| sample.actual.keys().next_back())
                .max()
                .ok_or_else(|| RunError::new(format!("{run_id}: no observed replicas")))?;
            println!("{run_id}: target {k}, peak {peak} durable copies per CID; control matched");
            if output.is_none() {
                continue;
            }
            let mut run = object([
                ("run_id", Json::string(&run_id)),
                ("profile", Json::string(&profile.config.name)),
                ("link_profile_sha256", Json::string(&profile.sha256)),
                ("seed", Json::uint(seed)),
                ("control", control(&baseline)),
                ("host_local_estimate", Json::Null),
                ("in_flight_reservations", Json::Null),
                ("verified_gets", Json::uint(report.verified.len() as u64)),
                ("warmup", report.window(0, warm, k)),
                ("measurement", report.window(warm, end, k)),
                ("timeline", report.timeline(ttl)),
            ]);
            if diagnostics && let Json::Object(fields) = &mut run {
                fields.insert("diagnostics".into(), report.diagnostics());
            }
            runs.push(run);
        }
    }
    if let Some(path) = output {
        let report = object([
            ("schema_version", Json::uint(1)),
            ("kind", Json::string("replica_experiment")),
            ("simulator_version", Json::string(SIMULATOR_VERSION)),
            ("scenario_manifest_sha256", Json::string(&scenario.sha256)),
            ("observer", Json::string("second-fiber-contributor")),
            ("failure_domain_model", Json::string("adjacent_slot_pairs")),
            ("configured_k", Json::uint(k as u64)),
            ("evidence_ttl_ns", Json::uint(ttl)),
            ("observation_parity", Json::Bool(true)),
            ("runs", Json::Array(runs)),
        ]);
        let json = report
            .to_canonical_pretty()
            .map_err(|e| RunError::new(e.to_string()))?;
        fs::write(path, json)
            .map_err(|e| RunError::new(format!("failed to write '{}': {e}", path.display())))?;
    }
    Ok(())
}
