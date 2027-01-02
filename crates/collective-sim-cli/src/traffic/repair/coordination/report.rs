//! Scorer only. Join the local decisions to the HE-04 call ledger and
//! verified inventory boundaries after both passes have stopped.

use std::collections::BTreeMap;

use collective_host::{OP_GET_OBJECT, OP_HAS_OBJECT};

use super::fixture::{CONTRIBUTORS, DESKTOPS};
use super::policy::{CHECK_LIMIT, INTENT, LIFETIME};
use super::wire::Note;
use super::{Arm, Error, Json, Race, count, fixture::Trial, object};
use crate::config::LinkProfileConfig;
use crate::stage2::WireByteSplit;
use crate::traffic::repair::{
    Intent, Replay, replay_trial,
    report::{pull_json, wire},
    sensitivity,
};
use crate::traffic::{Origin, Outcome};

fn costs(run: &Replay) -> Result<Json, Error> {
    let mut groups = BTreeMap::new();
    let mut coordination = WireByteSplit::default();
    let mut retry = WireByteSplit::default();
    let mut failed = WireByteSplit::default();
    let mut pending = WireByteSplit::default();
    let mut challenge_bytes = 0;
    for (a, bill) in run.ledger.attempts.iter().zip(&run.work.bills) {
        let charge = bill.whole();
        if a.origin == Origin::Unattributed || (a.op == INTENT && a.origin != Origin::Coordination)
        {
            return Err("unattributed repair trial call".into());
        }
        let group = groups
            .entry((a.origin.label(), a.op.as_str(), a.outcome.label()))
            .or_insert((0usize, WireByteSplit::default()));
        group.0 += 1;
        group.1 = group.1.saturating_add(charge);
        if a.origin == Origin::Coordination {
            if !DESKTOPS.contains(&(a.caller.as_u64() as usize))
                || ![OP_HAS_OBJECT, OP_GET_OBJECT, INTENT].contains(&a.op)
                || a.last.is_some_and(|route| {
                    let peer = route.responder.as_u64() as usize;
                    !CONTRIBUTORS.contains(&peer) || (a.op == INTENT && !DESKTOPS.contains(&peer))
                })
            {
                return Err("out-of-pool coordination attempt".into());
            }
            if a.op == OP_GET_OBJECT && a.outcome == Outcome::Ok {
                challenge_bytes += a.last.ok_or("unmetered challenge")?.responder_wire.tx_bytes;
            }
            coordination = coordination.saturating_add(charge);
        }
        if a.retry_of.is_some() {
            retry = retry.saturating_add(charge);
        }
        if a.outcome.failed() {
            failed = failed.saturating_add(charge);
        }
        if a.outcome == Outcome::InFlight {
            pending = pending.saturating_add(charge);
        }
    }
    let calls = groups
        .into_iter()
        .map(|((origin, op, outcome), (requests, charge))| {
            object([
                ("cause", Json::string(origin)),
                ("operation", Json::string(op)),
                ("outcome", Json::string(outcome)),
                ("requests", count(requests)),
                ("wire", wire(charge)),
            ])
        });
    let stage = &run.result.stage2;
    let mut hosts = Vec::new();
    let mut interfaces = WireByteSplit::default();
    let mut storage = 0;
    for (id, durable) in run.storage.measured_by_host() {
        let bill = stage
            .per_host_window_wire
            .get(&id.as_u64())
            .ok_or("missing host bill")?
            .split;
        interfaces = interfaces.saturating_add(bill);
        storage += durable;
        hosts.push(object([
            ("host", Json::uint(id.as_u64())),
            ("wire", wire(bill)),
            ("durable_byte_ns", Json::uint128(durable)),
        ]));
    }
    if interfaces != stage.community_window_wire
        || storage != run.score.exposure[1].durable
        || hosts.len() != stage.per_host_window_wire.len()
    {
        return Err("unreconciled coordination bills".into());
    }
    Ok(object([
        ("all_calls", Json::Array(calls.collect())),
        ("all_wire", wire(stage.community_total_wire)),
        ("coordination", wire(coordination)),
        ("challenge_payload_bytes", Json::uint(challenge_bytes)),
        ("retry", wire(retry)),
        ("failed", wire(failed)),
        ("in_flight", wire(pending)),
        ("measured", wire(interfaces)),
        ("hosts", Json::Array(hosts)),
    ]))
}

fn decisions(notes: &[Note], run: &Replay) -> Result<Json, Error> {
    let mut counts = BTreeMap::<_, u64>::new();
    let mut events = Vec::new();
    let mut active = BTreeMap::new();
    let mut deferred = BTreeMap::new();
    let mut fallbacks = 0;
    for &Note {
        host,
        at,
        action,
        ns,
    } in notes
    {
        *counts.entry(action).or_default() += 1;
        match action {
            "reserve" if active.insert(host, at + ns).is_some() => {
                return Err("double reservation".into());
            }
            "yield" | "release" | "expired" => {
                let expiry = active.remove(&host).ok_or("missing reservation")?;
                if (at >= expiry) != (action == "expired") {
                    return Err("incorrect reservation lifetime".into());
                }
            }
            "defer" => {
                if ns > LIFETIME || deferred.insert(host, at + ns).is_some() {
                    return Err("unbounded or repeated deferral".into());
                }
            }
            "dispatch" | "suppressed" => {
                if let Some(until) = deferred.remove(&host) {
                    if at < until || at > until + CHECK_LIMIT.as_nanos() {
                        return Err("recheck exceeded the fallback bound".into());
                    }
                    fallbacks += usize::from(action == "dispatch");
                }
            }
            _ => {}
        }
        events.push(Json::Array(vec![
            Json::uint(host.as_u64()),
            Json::uint(at),
            Json::string(action),
            Json::uint(ns),
        ]));
    }
    if active
        .keys()
        .chain(deferred.keys())
        .any(|id| !run.replicas.departed.contains_key(id))
    {
        return Err("unfinished reservation or deferral on a surviving host".into());
    }
    Ok(object([
        (
            "counts",
            Json::Object(
                counts
                    .into_iter()
                    .map(|(k, n)| (k.to_owned(), Json::uint(n)))
                    .collect(),
            ),
        ),
        ("abandoned_reservations", count(active.len())),
        ("interrupted_deferrals", count(deferred.len())),
        ("fallbacks", count(fallbacks)),
        ("events", Json::Array(events)),
    ]))
}

fn repairs(run: &Replay) -> Result<Json, Error> {
    let slots: BTreeMap<_, _> = run
        .replicas
        .sizes
        .keys()
        .enumerate()
        .map(|(i, cid)| (cid, i))
        .collect();
    let rows = || run.work.pulls.iter().zip(&run.score.rows);
    let mut gaps = Vec::new();
    for gap in &run.score.opportunities {
        let mut winner = Json::Null;
        if let Some(at) = gap.restored {
            let (i, (pull, _)) = rows()
                .enumerate()
                .find(|(_, (p, r))| p.cid == gap.cid && r.flush == Some(at))
                .ok_or("no verified flush closed the deficit")?;
            if pull.verified.is_none() || pull.staged.is_none() {
                return Err("unverified repair credit".into());
            }
            winner = object([
                ("pull", count(i)),
                ("host", Json::uint(pull.host.as_u64())),
                ("flush_ns", Json::uint(at.0)),
            ]);
        }
        gaps.push(object([
            ("opportunity", gap.json(slots[&gap.cid])),
            ("restored_by", winner),
        ]));
    }
    let mut pulls = Vec::new();
    let mut duplicate = 0;
    let mut unflushed = 0;
    let mut cancelled = 0;
    let mut extras = 0;
    for (pull, row) in rows() {
        let bytes = run.replicas.sizes[&pull.cid];
        if row.redundant {
            duplicate += bytes;
        }
        if pull.intent != Intent::InspectLinksOnly && pull.verified.is_some() && row.flush.is_none()
        {
            unflushed += bytes;
        }
        cancelled += usize::from(row.cancelled_ns.is_some());
        extras += usize::from(row.overlap_with.is_some());
        let gap = row.opportunity.map(|i| &run.score.opportunities[i]);
        pulls.push(pull_json(pull, row, gap, &slots, &run.ledger));
    }
    Ok(object([
        (
            "object_raw_bytes",
            Json::Array(
                run.replicas
                    .sizes
                    .values()
                    .copied()
                    .map(Json::uint)
                    .collect(),
            ),
        ),
        ("gaps", Json::Array(gaps)),
        ("pulls", Json::Array(pulls)),
        ("extra_launches", count(extras)),
        ("redundant_payload_bytes", Json::uint(duplicate)),
        ("verified_unflushed_bytes", Json::uint(unflushed)),
        ("cancelled_pulls", count(cancelled)),
    ]))
}

pub(super) struct Observation {
    pub run: Replay,
    risk: BTreeMap<&'static str, u64>,
    notes: Vec<Note>,
    primary_end: u64,
    pub excess: u128,
}

impl Observation {
    pub fn new(
        trial: &Trial,
        link: &LinkProfileConfig,
        seed: u64,
        arm: Arm,
    ) -> Result<Self, Error> {
        let race = Race::new(arm, trial.fault);
        let m = &trial.manifest;
        let run = replay_trial(m, link, seed, trial.isolation, None, Some(&race), None)?;
        let stage = &run.result.stage2;
        let time = &stage.storage_timeline;
        if stage.replication.k_target != 3
            || !stage.replication.initial_converged
            || stage.departures.len() != m.departures.len()
            || stage.departures.iter().zip(&m.departures).any(|(d, plan)| {
                d.k_target != 3
                    || d.configured_k_target != 3
                    || d.t_depart_ns != plan.at_ns
                    || d.repair_horizon_ns != plan.repair_horizon_ns
            })
            || stage.edits.len() != m.edits.len()
            || stage.edits.iter().any(|e| e.k_target != 3)
            || run.result.opening_speed.eligible_read_attempts
                != m.workload
                    .as_ref()
                    .ok_or("missing workload")?
                    .requests
                    .len() as u64
        {
            return Err("unexpected target, demand or lifecycle in repair trial".into());
        }
        let risk = run.replicas.risk_times(time.t_warm_ns, time.t_end_ns);
        // Do not credit an arm for suppressing unrelated publication work.
        let primary_end = m.edits.first().map_or(time.t_end_ns, |edit| edit.at_ns);
        let (_, excess) = run.replicas.actual_byte_ns(time.t_warm_ns, primary_end, 3);
        Ok(Self {
            run,
            risk,
            notes: race.audit()?,
            primary_end,
            excess,
        })
    }

    pub fn overlapping_loss(&self) -> bool {
        let score = &self.run.score;
        score.rows.iter().any(|row| {
            row.overlap_with.is_some()
                && row
                    .opportunity
                    .is_some_and(|i| score.opportunities[i].trigger == "departure")
        })
    }

    pub fn regressions(&self, control: &Self) -> Result<Vec<Json>, Error> {
        let a = &control.run.result;
        let b = &self.run.result;
        if a.seed != b.seed
            || a.stage2.editions != b.stage2.editions
            || control.run.replicas.sizes != self.run.replicas.sizes
        {
            return Err("unpaired seed or object population".into());
        }
        let mut worse = Vec::new();
        let mut flag = |condition, key| {
            if condition {
                worse.push(Json::string(key));
            }
        };
        for (key, ns) in &self.risk {
            flag(*ns > control.risk[key], *key);
        }
        let (old, new) = (&a.opening_speed, &b.opening_speed);
        flag(
            new.verified_complete_reads < old.verified_complete_reads,
            "read_failures",
        );
        flag(
            new.ttfp_p95_ns > old.ttfp_p95_ns || new.ttfp_p99_ns > old.ttfp_p99_ns,
            "read_tail",
        );
        flag(
            self.run.score.exposure[1].deficit > control.run.score.exposure[1].deficit,
            "deficit_byte_ns",
        );
        for (old, new) in a.stage2.departures.iter().zip(&b.stage2.departures) {
            flag(
                new.lost_occurrences > old.lost_occurrences
                    || new.permanently_lost_objects > old.permanently_lost_objects,
                "loss",
            );
            flag(
                new.unrestored_objects_at_deadline > old.unrestored_objects_at_deadline
                    || (old.recovery_completed && !new.recovery_completed),
                "repair_deadline",
            );
        }
        for (old, new) in a.stage2.edits.iter().zip(&b.stage2.edits) {
            flag(
                !new.committed
                    || !new.converged
                    || new.propagation_duration_ns > old.propagation_duration_ns,
                "edit",
            );
        }
        Ok(worse)
    }

    pub fn json(&self) -> Result<Json, Error> {
        let r = &self.run;
        let safety = &r.result.safety;
        let reads = &r.result.opening_speed;
        let edits = r
            .result
            .edit_cost
            .iter()
            .flat_map(|s| &s.per_edit)
            .map(|edit| edit.to_json());
        Ok(object([
            ("measurements", sensitivity::measurements(r)),
            ("primary_end_ns", Json::uint(self.primary_end)),
            ("excess_byte_ns", Json::uint128(self.excess)),
            ("p99_ns", Json::opt_uint(reads.ttfp_p99_ns)),
            ("p99_censored", Json::Bool(reads.ttfp_p99_censored)),
            ("edits", Json::Array(edits.collect())),
            (
                "risk",
                Json::Object(
                    self.risk
                        .iter()
                        .map(|(&key, &ns)| (key.to_owned(), Json::uint(ns)))
                        .collect(),
                ),
            ),
            ("costs", costs(r)?),
            ("decisions", decisions(&self.notes, r)?),
            ("repairs", repairs(r)?),
            (
                "safety",
                object([
                    (
                        "corrupt_accepted_count",
                        Json::uint(safety.corrupt_accepted_count),
                    ),
                    (
                        "budget_violations",
                        Json::uint(safety.storage_budget_violations),
                    ),
                    ("pinned_evictions", Json::uint(safety.pinned_eviction_count)),
                ]),
            ),
        ]))
    }
}
