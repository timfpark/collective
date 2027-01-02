//! Join verified residences, actual interface charges and local observations
//! only after both arms stop. Never project a claim into the copy timeline.

use std::collections::BTreeMap;

use collective_sim::HostId;

use super::fixture::{FIRST_WAKE, Trial};
use super::protection::Protection;
use super::{Diagnostic, Error, Json, Replay, count, digest, object, sensitivity};
use crate::config::LinkProfileConfig;
use crate::scorecard::nearest_rank_index;
use crate::stage2::replicas;
use crate::traffic::repair::{Event, Intent, Signal, replay_under, report::intent_label};
use crate::traffic::{Origin, Outcome};

#[derive(Default)]
struct Home {
    wire: u64,
    sent: u64,
    maintenance: u64,
    durable: u128,
}

fn households(run: &Replay) -> Result<(u64, Json), Error> {
    let stage = &run.result.stage2;
    let site = |host| run.replicas.sites[&host].domain();
    let mut homes = BTreeMap::<u64, Home>::new();
    for (&host, traffic) in &stage.per_host_window_wire {
        let home = homes.entry(site(HostId::new(host))).or_default();
        home.wire += traffic.split.total_wire_bytes();
        home.sent += traffic.split.total_tx_bytes();
    }
    for (host, durable) in run.storage.measured_by_host() {
        homes.entry(site(host)).or_default().durable += durable;
    }
    for (window, charges) in &run.ledger.intervals {
        if !window.measured {
            continue;
        }
        for charge in charges {
            let call = &run.ledger.attempts[charge.attempt];
            if call.origin == Origin::Maintenance {
                let route = call.last.ok_or("missing maintenance route")?;
                for (id, bytes) in [
                    (route.caller, charge.caller),
                    (route.responder, charge.responder),
                ] {
                    homes.entry(site(id)).or_default().maintenance += bytes.total_wire_bytes();
                }
            }
        }
    }
    let mut maintenance = 0;
    for (call, bill) in run.ledger.attempts.iter().zip(&run.work.bills) {
        match call.origin {
            Origin::Maintenance => maintenance += bill.measurement.total_wire_bytes(),
            Origin::Unattributed => return Err("unattributed trial traffic".into()),
            _ => {}
        }
    }
    if homes.values().map(|h| h.maintenance).sum::<u64>() != maintenance
        || homes.values().map(|h| h.wire).sum::<u64>()
            != stage.community_window_wire.total_wire_bytes()
        || homes.values().map(|h| h.durable).sum::<u128>() != run.score.exposure[1].durable
    {
        return Err("household bills do not reconcile".into());
    }
    let tail = |field: fn(&Home) -> u128| {
        let mut values: Vec<_> = homes.values().map(field).collect();
        values.sort_unstable();
        Json::uint128(values[nearest_rank_index(values.len(), 95)])
    };
    let bills = homes.iter().map(|(id, h)| {
        object([
            ("home", Json::uint(*id)),
            ("interface_bytes", Json::uint(h.wire)),
            ("tx_bytes", Json::uint(h.sent)),
            ("maintenance_bytes", Json::uint(h.maintenance)),
            ("durable_byte_ns", Json::uint128(h.durable)),
        ])
    });
    Ok((
        maintenance,
        object([
            ("p95_interface_bytes", tail(|h| h.wire.into())),
            ("p95_tx_bytes", tail(|h| h.sent.into())),
            ("p95_maintenance_bytes", tail(|h| h.maintenance.into())),
            ("p95_durable_byte_ns", tail(|h| h.durable)),
            ("bills", Json::Array(bills.collect())),
        ]),
    ))
}

/// Compare what the ordinary reconciler actually saw before the first
/// possible return. The simulator trace itself includes hidden events.
fn observations(run: &Replay) -> Result<(Json, Json), Error> {
    let mut prefix = Vec::new();
    let mut roots = Vec::new();
    for event in &run
        .ledger
        .repairs
        .as_ref()
        .ok_or("missing local log")?
        .events
    {
        match event {
            Event::Local(host, at, root, cid, signal) => {
                let detail = match *signal {
                    Signal::Probed { present, complete } => {
                        if cid == root {
                            roots.push(object([
                                ("at_ns", Json::uint(*at)),
                                ("caller", Json::uint(host.as_u64())),
                                ("present", count(present)),
                                ("complete", count(complete)),
                            ]));
                        }
                        Json::Array(vec![count(present), count(complete)])
                    }
                    Signal::Pull(intent) => Json::string(intent_label(intent)),
                    _ => continue,
                };
                if *at < FIRST_WAKE {
                    prefix.push(Json::Array(vec![
                        Json::uint(host.as_u64()),
                        Json::uint(*at),
                        Json::string(cid.to_text()),
                        detail,
                    ]));
                }
            }
            Event::Call(id, peer, cid) => {
                let call = &run.ledger.attempts[*id];
                if call.start_ns < FIRST_WAKE {
                    let end = call.end_ns.filter(|&ns| ns < FIRST_WAKE);
                    let outcome = if end.is_some() {
                        call.outcome
                    } else {
                        Outcome::InFlight
                    };
                    prefix.push(Json::Array(vec![
                        Json::uint(call.caller.as_u64()),
                        Json::string(peer.to_string()),
                        Json::string(call.op.as_str()),
                        Json::string(cid.to_text()),
                        Json::uint(call.start_ns),
                        Json::opt_uint(end),
                        Json::string(outcome.label()),
                    ]));
                }
            }
            Event::Batch(..) => return Err("unexpected batch in absence trial".into()),
            Event::Boundary => {}
        }
    }
    Ok((Json::Array(roots), digest(&Json::Array(prefix))?))
}

struct Arm {
    risk: Protection,
    maintenance: u64,
    excess: u64,
    report: Json,
}

fn measure(run: &Replay, trial: &Trial) -> Result<Arm, Error> {
    sensitivity::check_fixture(&trial.manifest, run)?;
    let (risk, protection) = Protection::measure(run, trial)?;
    let (maintenance, homes) = households(run)?;
    let (claims, prefix) = observations(run)?;
    let mut flushed = 0;
    let mut excess = 0;
    let mut cancelled = 0;
    let mut interrupted_wire = 0;
    let mut unflushed = 0;
    let mut pending = 0;
    for (pull, row) in run.work.pulls.iter().zip(&run.score.rows) {
        if pull.intent != Intent::StoreUnderReplicated {
            continue;
        }
        let bytes = run.replicas.sizes[&pull.cid];
        if row.flush.is_some() {
            flushed += bytes;
            if row.excess {
                excess += bytes;
            }
        } else {
            if pull.verified.is_some() {
                unflushed += bytes;
            }
            if row.cancelled_ns.is_some() {
                cancelled += 1;
                interrupted_wire += row.cost.whole().total_wire_bytes();
            } else if pull.stopped.is_none() {
                pending += 1;
            }
        }
    }
    let exposure = &run.score.exposure[1];
    let report = object([
        ("measurements", sensitivity::measurements(run)),
        ("households", homes),
        ("root_claims", claims),
        ("local_prefix_sha256", prefix),
        ("protection", protection),
        ("maintenance_bytes", Json::uint(maintenance)),
        (
            "total_interface_bytes_including_warmup",
            Json::uint(run.result.stage2.community_total_wire.total_wire_bytes()),
        ),
        ("flushed_replacement_bytes", Json::uint(flushed)),
        ("excess_replacement_bytes", Json::uint(excess)),
        (
            "excess_byte_hours",
            Json::float(replicas::hours(exposure.surplus)),
        ),
        ("interrupted_pulls", count(cancelled)),
        ("interrupted_interface_bytes", Json::uint(interrupted_wire)),
        ("verified_unflushed_bytes", Json::uint(unflushed)),
        ("pending_pulls_at_cutoff", count(pending)),
    ]);
    Ok(Arm {
        risk,
        maintenance,
        excess,
        report,
    })
}

pub(super) fn pair(trial: &Trial, profile: &LinkProfileConfig, seed: u64) -> Result<Json, Error> {
    let m = &trial.manifest;
    m.validate_against_profile(profile)?;
    let control = replay_under(m, profile, seed, trial.isolation, None)?;
    let diagnostic = Diagnostic::new();
    let reference = replay_under(m, profile, seed, trial.isolation, Some(&diagnostic))?;
    if !diagnostic.deferred() && control.result != reference.result {
        return Err("diagnostic changed replay without a deferral".into());
    }
    if control.replicas.sizes != reference.replicas.sizes {
        return Err("different object populations".into());
    }
    let objects = control
        .replicas
        .sizes
        .iter()
        .map(|(cid, &size)| Json::Array(vec![Json::string(cid.to_text()), Json::uint(size)]));
    let a = measure(&control, trial)?;
    let d = measure(&reference, trial)?;
    let mut regressions = d.risk.regressions(&a.risk);
    if reference.result.opening_speed.verified_complete_reads
        < control.result.opening_speed.verified_complete_reads
    {
        regressions.push(Json::string("verified_read_failures"));
    }
    if reference.score.exposure[1].deficit > control.score.exposure[1].deficit {
        regressions.push(Json::string("deficit_byte_ns"));
    }
    let avoided = a.excess.saturating_sub(d.excess);
    println!(
        "{}/{seed}/{}: maintenance {} -> {} B, {} protection regressions",
        m.name,
        profile.name,
        a.maintenance,
        d.maintenance,
        regressions.len()
    );
    Ok(object([
        ("objects_sha256", digest(&Json::Array(objects.collect()))?),
        ("a", a.report),
        ("diagnostic_only", d.report),
        ("diagnostic_decisions", diagnostic.audit()?),
        ("fewer_excess_bytes", Json::uint(avoided)),
        (
            "more_excess_bytes",
            Json::uint(d.excess.saturating_sub(a.excess)),
        ),
        (
            "avoidable_replacement_bytes",
            Json::opt_uint(regressions.is_empty().then_some(avoided)),
        ),
        ("protection_regressions", Json::Array(regressions)),
    ]))
}
