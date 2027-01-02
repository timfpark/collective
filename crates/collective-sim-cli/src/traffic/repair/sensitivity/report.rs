//! Project only checked charges. Attempt counts cover the whole run;
//! storage and interface bytes use the ordinary measurement window.

use std::collections::{BTreeMap, BTreeSet};

use super::{Arm, Error, Json, Replay, Trial, attribution, count, digest, object, replay};
use crate::stage2::{WireByteSplit, replicas};
use crate::traffic::{Attempt, Origin, repair::report::wire};

fn observe(trial: &Trial, name: &str, arm: &Arm) -> Result<Replay, Error> {
    let seed = trial.seed;
    let mut m = trial.manifest.clone();
    m.hosts.request_timeout = arm.timeout;
    m.replication
        .as_mut()
        .ok_or("missing replication")?
        .reconcile_interval = arm.interval;
    m.validate_against_profile(&arm.profile)?;
    let run = replay(&m, &arm.profile, seed)?;
    check_fixture(&m, &run)?;
    let measured = &run.score.exposure[1];
    let reads = &run.result.opening_speed;
    println!(
        "{}/{seed}/{name}: {} durable byte-ns, {:.3} surplus byte-hours, {}/{} verified reads",
        m.name,
        measured.durable,
        replicas::hours(measured.surplus),
        reads.verified_complete_reads,
        reads.eligible_read_attempts
    );
    Ok(run)
}

pub(in crate::traffic::repair) fn check_fixture(
    m: &crate::config::ScenarioManifest,
    run: &Replay,
) -> Result<(), Error> {
    let expected = m.dataset.initial_holder_hosts();
    let reads = &run.result.opening_speed;
    let stage = &run.result.stage2;
    if reads.eligible_read_attempts
        != m.workload.as_ref().ok_or("missing reads")?.requests.len() as u64
        || stage.replication.k_target != m.effective_k_target()
        || stage.editions.len() != 1
        || run.replicas.sizes.len() as u64 != stage.editions[0].unique_physical_objects
    {
        return Err("unexpected demand, target or edition in sensitivity trial".into());
    }
    let mut initial = BTreeMap::<_, BTreeSet<_>>::new();
    for ((at, host, cid), holding) in &run.replicas.changes {
        if at.0 != 0 {
            break;
        }
        if !holding.is_some_and(|h| h.pinned) {
            return Err("unexpected unpinned or removed initial object".into());
        }
        initial
            .entry(cid)
            .or_default()
            .insert(host.as_u64() as usize);
    }
    if initial.len() != run.replicas.sizes.len() || initial.values().any(|hosts| hosts != &expected)
    {
        return Err("initial placement changed".into());
    }
    Ok(())
}

fn traffic(run: &Replay) -> Json {
    let mut maintenance = WireByteSplit::default();
    let mut duplicate = 0;
    let mut failed = 0;
    let mut unattributed = 0;
    let mut unknown_calls = 0;
    for (attempt, bill) in run.ledger.attempts.iter().zip(&run.work.bills) {
        let bytes = bill.measurement.total_wire_bytes();
        match attempt.origin {
            Origin::Maintenance | Origin::Coordination => {
                maintenance = maintenance.saturating_add(bill.measurement)
            }
            Origin::Unattributed => {
                unknown_calls += 1;
                unattributed += bytes;
            }
            _ => {}
        }
        if attempt.duplicate_of.is_some() {
            duplicate += bytes;
        }
        if attempt.outcome.failed() {
            failed += bytes;
        }
    }
    object([
        ("all_attempts", Attempt::counts(&run.ledger.attempts)),
        ("unattributed_attempts", count(unknown_calls)),
        (
            "interface_bytes",
            Json::uint(run.result.stage2.community_window_wire.total_wire_bytes()),
        ),
        ("maintenance", wire(maintenance)),
        ("duplicate_bytes", Json::uint(duplicate)),
        ("failed_bytes", Json::uint(failed)),
        ("unattributed_bytes", Json::uint(unattributed)),
    ])
}

pub(in crate::traffic::repair) fn measurements(run: &Replay) -> Json {
    let stage = &run.result.stage2;
    let time = &stage.storage_timeline;
    let reads = &run.result.opening_speed;
    let rows = &run.score.rows;
    let excess_bytes = run
        .work
        .pulls
        .iter()
        .zip(rows)
        .filter(|(_, r)| r.excess)
        .map(|(p, _)| run.replicas.sizes[&p.cid])
        .sum();
    let waves = stage.departures.iter().map(|wave| {
        object([
            ("at_ns", Json::uint(wave.t_depart_ns)),
            ("deadline_ns", Json::uint(wave.deadline_ns)),
            ("completed", Json::Bool(wave.recovery_completed)),
            ("recovery_time_ns", Json::opt_uint(wave.recovery_time_ns)),
            ("lost_objects", Json::uint(wave.permanently_lost_objects)),
            (
                "unrestored_objects",
                Json::uint(wave.unrestored_objects_at_deadline),
            ),
        ])
    });
    object([
        (
            "trace_fingerprint",
            Json::string(&run.result.trace_fingerprint),
        ),
        ("trace_events", Json::uint(run.result.trace_events)),
        ("storage", run.storage.measured_charges().json()),
        (
            "u_corpus_byte_ns",
            Json::uint128(time.window_u_corpus_byte_ns),
        ),
        (
            "storage_gb_per_useful_gb",
            Json::opt_float(time.storage_gb_per_useful_gb()),
        ),
        (
            "replicas",
            run.replicas
                .window(time.t_warm_ns, time.t_end_ns, stage.replication.k_target),
        ),
        ("traffic", traffic(run)),
        (
            "reads",
            object([
                ("attempts", Json::uint(reads.eligible_read_attempts)),
                ("verified", Json::uint(reads.verified_complete_reads)),
                (
                    "failed",
                    Json::uint(reads.eligible_read_attempts - reads.verified_complete_reads),
                ),
                ("success_rate", Json::opt_float(reads.read_success_rate())),
                ("p50_ns", Json::opt_uint(reads.ttfp_p50_ns)),
                ("p50_censored", Json::Bool(reads.ttfp_p50_censored)),
                ("p95_ns", Json::opt_uint(reads.ttfp_p95_ns)),
                ("p95_censored", Json::Bool(reads.ttfp_p95_censored)),
            ]),
        ),
        (
            "repairs",
            object([
                ("pulls", count(rows.len())),
                (
                    "overlapping",
                    count(rows.iter().filter(|r| r.overlap).count()),
                ),
                (
                    "apparent_deficits",
                    count(
                        rows.iter()
                            .filter(|r| r.class == "apparent_deficit")
                            .count(),
                    ),
                ),
                (
                    "unresolved",
                    count(rows.iter().filter(|r| r.unresolved).count()),
                ),
                ("excess_completion_bytes", Json::uint(excess_bytes)),
                (
                    "other_surplus_byte_ns",
                    Json::uint128(run.score.exposure[1].other_surplus),
                ),
                (
                    "missed_opportunities",
                    count(
                        run.score
                            .opportunities
                            .iter()
                            .filter(|o| o.missed())
                            .count(),
                    ),
                ),
                ("recovery", Json::Array(waves.collect())),
            ]),
        ),
    ])
}

pub(super) fn run(
    trial: &Trial,
    direct: &Arm,
    tor: &Arm,
    arms: &BTreeMap<&str, Arm>,
) -> Result<Json, Error> {
    let control = observe(trial, "direct", direct)?;
    let reference = observe(trial, "tor", tor)?;
    let objects = control
        .replicas
        .sizes
        .iter()
        .map(|(cid, &len)| Json::Array(vec![Json::string(cid.to_text()), Json::uint(len)]))
        .collect();
    let mut pairs = BTreeMap::new();
    for (&name, arm) in arms {
        let candidate = observe(trial, name, arm)?;
        pairs.insert(
            name.to_owned(),
            object([
                ("control", Json::string("direct")),
                ("candidate", measurements(&candidate)),
                ("delta", attribution::compare(&control, &candidate)?),
            ]),
        );
    }
    Ok(object([
        ("objects_sha256", digest(&Json::Array(objects))?),
        ("distinct_objects", count(control.replicas.sizes.len())),
        (
            "distinct_object_bytes",
            Json::uint(control.replicas.sizes.values().sum()),
        ),
        (
            "controls",
            object([
                ("direct", measurements(&control)),
                ("tor", measurements(&reference)),
            ]),
        ),
        (
            "multi_factor_tor_minus_direct",
            attribution::compare(&control, &reference)?,
        ),
        ("pairs", Json::Object(pairs)),
    ]))
}
