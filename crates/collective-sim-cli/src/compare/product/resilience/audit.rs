//! Validate R1's fixed public draw without dispatching a host. Join receipts
//! by request sequence and connectivity, billing and permits by honest slot.
//! A missing row is a collection error, not an empty cohort.

use collective_object::Cid;

use super::score::{Arm, Group, Host, VECTOR, ratio};
use super::{
    BTreeMap, COHORTS, Condition, Draw, Error, GAP, Json, Run, SUCCESS, digest, fairness, fixture,
};
use crate::compare::json_helpers::{
    require_array, require_bool, require_field, require_object, require_sha256_hex, require_u64,
};
use crate::scorecard::{is_percentile_censored, nearest_rank_u64};
use crate::stage2::fairness::Load;

fn field<'a>(parent: &'a Json, key: &str) -> Result<&'a Json, Error> {
    Ok(require_field(require_object(parent, key)?, key, key)?)
}

fn number(parent: &Json, key: &str) -> Result<u64, Error> {
    Ok(require_u64(require_object(parent, key)?, key, key)?)
}

fn flag(parent: &Json, key: &str) -> Result<bool, Error> {
    Ok(require_bool(require_object(parent, key)?, key, key)?)
}

fn list<'a>(parent: &'a Json, key: &str) -> Result<&'a [Json], Error> {
    Ok(require_array(field(parent, key)?, key)?)
}

pub(super) fn check(draw: &Draw, raw: &Json) -> Result<Run, Error> {
    let inputs = draw.inputs();
    let [first, second] = list(raw, "edition_roots")? else {
        return Err(GAP.into());
    };
    let clean = field(raw, "clean")?;
    let arms = require_object(field(raw, "paired")?, "paired")?;
    let control = require_object(require_field(arms, "no_fault", "paired")?, "no_fault")?;
    if field(raw, "inputs")? != &inputs
        || field(raw, "inputs_sha256")? != &Json::string(digest(&inputs)?)
        || first == second
        || [first, second]
            .iter()
            .any(|r| r.as_str().is_none_or(|s| Cid::from_text(s).is_err()))
        || arms.len() != Condition::PAIRED.len()
        || control.len() != 1
        || control.get("replay_sha256") != Some(field(clean, "replay_sha256")?)
    {
        return Err(GAP.into());
    }
    let clean = arm(draw, Condition::Clean, clean).map_err(|err| format!("clean: {err}"))?;
    let mut paired = BTreeMap::new();
    for (name, condition) in Condition::PAIRED {
        if condition == Condition::Clean {
            continue;
        }
        let observed = arm(draw, condition, require_field(arms, name, "paired")?)
            .map_err(|err| format!("{name}: {err}"))?;
        if observed.all.attempts != clean.all.attempts
            || observed.corpus != clean.corpus
            || COHORTS
                .iter()
                .any(|c| observed.cohorts[c].attempts != clean.cohorts[c].attempts)
        {
            return Err(GAP.into());
        }
        paired.insert(name, observed);
    }
    Ok(Run {
        hash: digest(raw)?,
        roots: field(raw, "edition_roots")?.clone(),
        clean,
        paired,
    })
}

fn arm(draw: &Draw, condition: Condition, record: &Json) -> Result<Arm, Error> {
    let data = field(record, "observations")?;
    let trace = require_sha256_hex(require_object(data, "arm")?, "trace_fingerprint", "arm")?;
    if number(data, "trace_events")? == 0
        || field(record, "replay_sha256")? != &Json::string(digest(data)?)
    {
        return Err("[INVARIANT_FAIL] paired service replay or trace mismatch".into());
    }
    let mut safety = require_object(field(data, "safety")?, "safety")?.clone();
    for rule in [
        "corrupt_accepted_count",
        "storage_budget_violations",
        "pinned_eviction_count",
    ] {
        if require_u64(&safety, rule, "safety")? != 0 {
            return Err(format!("[INVARIANT_FAIL] paired service: {rule}").into());
        }
    }
    if safety.len() != 3 {
        return Err(GAP.into());
    }
    safety.insert("rule_violations".into(), Json::uint(0));
    let opening = field(data, "opening_speed")?;
    let durability = field(data, "durability")?;
    let hosting = field(data, "hosting_cost")?;
    let edit = edit(draw, field(data, "edit_cost")?)?;
    let loads = loads(draw, condition, data, flag(edit, "committed")?)?;
    let mut arm = Arm {
        trace,
        safety: Json::Object(safety),
        recovered: recovery(draw, durability)?,
        corpus: list(hosting, "traffic_gb_per_useful_gb")?[1]
            .as_u128()
            .ok_or(GAP)?,
        wire: u128::from(number(hosting, "egress_bytes")?)
            + u128::from(number(hosting, "ingress_bytes")?),
        all: Group::default(),
        cohorts: COHORTS.map(|name| (name, Group::default())).into(),
        values: BTreeMap::new(),
    };
    let mut hosts = service(draw, condition, data, &loads)?;
    let receipts = reads(draw, opening, &mut hosts)?;
    for (host, load) in hosts.iter().zip(&loads) {
        arm.add(&load.slot.cohort, host)?;
    }
    let groups = require_object(field(opening, "cohorts")?, "cohorts")?;
    if groups.len() != COHORTS.len() {
        return Err(GAP.into());
    }
    for (&name, group) in &arm.cohorts {
        let counts = require_field(groups, name, "cohorts")?;
        let calls = number(counts, "calls")?;
        let failed = number(counts, "failed_calls")?;
        let actual = &receipts[name];
        if number(counts, "completed")? != group.verified
            || number(counts, "eligible")? != group.attempts
            || number(counts, "failed")? != group.attempts - group.verified
            || number(counts, "late_verified")? != actual.late
            || number(counts, "deadline_misses")? != actual.missed
            || number(counts, "unavailable")? != actual.unavailable
            || number(counts, "wire_bytes")? != actual.wire
            || calls < group.attempts
            || failed > calls
            || number(counts, "retries")? > calls
            || number(counts, "non_responses")? > failed
        {
            return Err(GAP.into());
        }
    }
    let measures = field(field(data, "fairness")?, "measures")?;
    for &(dimension, name, _) in VECTOR {
        let value = match (dimension, name) {
            ("opening_speed", "read_success_delta") => field(opening, SUCCESS)?,
            ("opening_speed", "ttfp_p50" | "ttfp_p95" | "ttfp_p99") => {
                field(field(opening, name)?, "ns")?
            }
            ("edit_cost", _) => field(edit, name)?,
            ("fairness", _) => field(field(measures, "community")?, name)?,
            _ => field(field(data, dimension)?, name)?,
        };
        arm.values.insert(name, value.clone());
    }
    Ok(arm)
}

#[derive(Default)]
struct Receipts {
    late: u64,
    missed: u64,
    unavailable: u64,
    wire: u64,
}

fn reads(
    draw: &Draw,
    opening: &Json,
    hosts: &mut [Host],
) -> Result<BTreeMap<&'static str, Receipts>, Error> {
    let manifest = &draw.manifest;
    let requests = &manifest.workload.as_ref().ok_or(GAP)?.requests;
    let outcomes = list(opening, "outcomes")?;
    let timeout = manifest.windows.read_timeout.as_nanos();
    let attempts = requests.len() as u64;
    if outcomes.len() != requests.len()
        || number(opening, "eligible")? != attempts
        || number(opening, "read_timeout_ns")? != timeout
        || number(opening, "service_target_ns")? != fixture::SERVICE_TARGET
    {
        return Err(GAP.into());
    }
    let mut receipts = BTreeMap::from(COHORTS.map(|name| (name, Receipts::default())));
    let mut times = Vec::new();
    for (seq, (receipt, request)) in outcomes.iter().zip(requests).enumerate() {
        let host = hosts.get_mut(request.reader_host).ok_or(GAP)?;
        let ns = number(receipt, "elapsed_ns")?;
        if !host.honest || number(receipt, "seq")? != seq as u64 || ns > timeout {
            return Err(GAP.into());
        }
        let cohort = manifest.hosts.honest_hosts[request.reader_host]
            .cohort
            .as_deref()
            .ok_or(GAP)?;
        let group = receipts.get_mut(cohort).ok_or(GAP)?;
        group.wire = group
            .wire
            .checked_add(number(receipt, "wire_bytes")?)
            .ok_or(GAP)?;
        host.attempts += 1;
        match field(receipt, "outcome")?.as_str() {
            Some("verified") if ns <= fixture::SERVICE_TARGET => {}
            Some("late_verified") if ns > fixture::SERVICE_TARGET => group.late += 1,
            Some("deadline") if ns == timeout => {
                group.missed += 1;
                continue;
            }
            Some("unavailable") if ns < timeout => {
                group.unavailable += 1;
                continue;
            }
            Some("failed") if ns < timeout => continue,
            _ => return Err(GAP.into()),
        }
        host.verified += 1;
        times.push(ns);
    }
    let completed = times.len() as u64;
    let wire = receipts
        .values()
        .try_fold(0u64, |sum, r| sum.checked_add(r.wire))
        .ok_or(GAP)?;
    let useful = completed * manifest.dag().ok_or(GAP)?.min_leaf_bytes as u64;
    if number(opening, "completed")? != completed
        || number(opening, "wire_bytes")? != wire
        || number(opening, "verified_useful_bytes")? != useful
        || field(opening, SUCCESS)? != &ratio(completed, attempts)
        || field(opening, "read_bandwidth_amplification")? != &ratio(wire, useful)
    {
        return Err(GAP.into());
    }
    for (key, p) in [("ttfp_p50", 50), ("ttfp_p95", 95), ("ttfp_p99", 99)] {
        let value = field(opening, key)?;
        let censored = is_percentile_censored(completed, attempts, p);
        let ns = nearest_rank_u64(&times, p).filter(|_| !censored);
        if flag(value, "censored")? != censored || field(value, "ns")? != &Json::opt_uint(ns) {
            return Err(GAP.into());
        }
    }
    Ok(receipts)
}

fn recovery(draw: &Draw, wave: &Json) -> Result<bool, Error> {
    let [departure] = draw.manifest.departures.as_slice() else {
        return Err(GAP.into());
    };
    let completed = flag(wave, "recovery_completed")?;
    let pre = number(wave, "pre_depart_bytes")?;
    let lost = number(wave, "lost_bytes")?;
    let k = number(wave, "k_target")?;
    if pre == 0
        || lost > pre
        || field(wave, "data_loss_fraction")? != &ratio(lost, pre)
        || number(wave, "departure_ns")? != departure.at_ns
        || number(wave, "deadline_ns")? != departure.at_ns + departure.repair_horizon_ns
        || k != draw.manifest.effective_k_target() as u64
        || completed && number(wave, "unrestored_objects_at_deadline")? != 0
        || flag(wave, "restored_only_after_deadline")?
            != (!completed && number(wave, "min_verified_copies_at_end")? >= k)
    {
        return Err(GAP.into());
    }
    // The fixed R1 target is two: neither time exists after a missed deadline.
    for key in ["recovery_time_ns", "time_below_k2_ns"] {
        if completed && number(wave, key)? > departure.repair_horizon_ns
            || !completed && !field(wave, key)?.is_null()
        {
            return Err(GAP.into());
        }
    }
    Ok(completed)
}

fn edit<'a>(draw: &Draw, edits: &'a Json) -> Result<&'a Json, Error> {
    let ([scheduled], [edit]) = (draw.manifest.edits.as_slice(), list(edits, "per_edit")?) else {
        return Err(GAP.into());
    };
    let committed = flag(edit, "committed")?;
    let converged = flag(edit, "converged")?;
    let tx = number(edit, "observed_tx_bytes")?;
    if number(edits, "scheduled")? != 1
        || number(edits, "committed")? != u64::from(committed)
        || number(edits, "converged")? != u64::from(converged)
        || number(edit, "scheduled_at_ns")? != scheduled.at_ns
        || committed && number(edit, "objects_changed")? == 0
        || !committed && !field(edit, "objects_changed")?.is_null()
        || field(edits, "deadline_ns")?
            != &Json::opt_uint(
                committed.then_some(scheduled.at_ns + scheduled.convergence_deadline_ns),
            )
        || number(edit, "observed_control_tx_bytes")?
            .checked_add(number(edit, "observed_payload_tx_bytes")?)
            != Some(tx)
        || field(edit, "bytes_sent_per_edit")? != &Json::opt_uint(converged.then_some(tx))
        || converged
            && (!committed
                || number(edit, "propagation_duration_ns")? > scheduled.convergence_deadline_ns)
        || !converged && !field(edit, "propagation_duration_ns")?.is_null()
    {
        return Err(GAP.into());
    }
    Ok(edit)
}

fn loads(
    draw: &Draw,
    condition: Condition,
    data: &Json,
    committed: bool,
) -> Result<Vec<Load>, Error> {
    let manifest = &draw.manifest;
    let bill = field(data, "sender_bill")?;
    let slots = list(bill, "per_host")?;
    let honest = manifest.hosts.honest_hosts.len();
    let actors = condition.actors();
    let faults = list(data, "non_honest_actors")?;
    if slots.len() != honest + actors.len()
        || faults.len() != actors.len()
        || number(bill, "t_warm_ns")? != manifest.windows.t_warm_ns()
        || number(bill, "t_end_ns")? != manifest.windows.t_end_ns()
    {
        return Err(GAP.into());
    }
    for (i, (fault, actor)) in faults.iter().zip(actors).enumerate() {
        let id = honest + i;
        if number(fault, "slot")? != id as u64
            || number(&slots[id], "host")? != id as u64
            || flag(&slots[id], "honest")?
            || field(fault, "fault")?.as_str() != Some(actor.behavior.to_fault_action().tag())
            || flag(fault, "seeded_objects")? != actor.behavior.needs_seeded_objects()
        {
            return Err(GAP.into());
        }
    }
    let holders = manifest.dataset.initial_holder_hosts();
    let mut loads = Vec::new();
    for (id, slot) in slots[..honest].iter().enumerate() {
        let pins = u64::from(holders.contains(&id))
            + u64::from(committed && manifest.edits[0].editor_host == id);
        loads.push(fairness::checked_load(
            manifest,
            &draw.links,
            id,
            slot,
            number(slot, "ingress_bytes")?,
            pins,
        )?);
    }
    if field(data, "fairness")? != &fairness::paired_scores(&loads)? {
        return Err(GAP.into());
    }
    let hosting = field(data, "hosting_cost")?;
    let tx = loads
        .iter()
        .map(|h| u128::from(h.measured.egress_bytes))
        .sum::<u128>();
    let rx = loads
        .iter()
        .map(|h| u128::from(h.ingress_bytes))
        .sum::<u128>();
    let [traffic, corpus] = list(hosting, "traffic_gb_per_useful_gb")? else {
        return Err(GAP.into());
    };
    let [_, useful] = list(hosting, "storage_gb_per_useful_gb")? else {
        return Err(GAP.into());
    };
    let elapsed = manifest.windows.t_end_ns() - manifest.windows.t_warm_ns();
    if tx != u128::from(number(bill, "honest_egress_bytes")?)
        || rx != u128::from(number(bill, "honest_ingress_bytes")?)
        || tx != u128::from(number(hosting, "egress_bytes")?)
        || rx != u128::from(number(hosting, "ingress_bytes")?)
        || u128::from(number(hosting, "repair_wire_bytes")?) > tx + rx
        || traffic.as_u128() != Some((tx + rx) * u128::from(elapsed))
        || corpus != useful
        || corpus.as_u128().is_none_or(|n| n == 0)
    {
        return Err(GAP.into());
    }
    Ok(loads)
}

fn service(
    draw: &Draw,
    condition: Condition,
    data: &Json,
    loads: &[Load],
) -> Result<Vec<Host>, Error> {
    let routes = field(data, "connectivity")?;
    let slots = field(data, "occupancy")?;
    let timeout = draw.manifest.hosts.request_timeout.as_nanos();
    let paths = list(routes, "per_host")?;
    let occupancy = list(slots, "outbound")?;
    if loads.len() != paths.len()
        || loads.len() != occupancy.len()
        || number(slots, "request_timeout_ns")? != timeout
        || routes != &condition.connectivity(draw, paths.to_vec())?
    {
        return Err(GAP.into());
    }
    let mut hosts = Vec::new();
    for (id, load) in loads.iter().enumerate() {
        let route = &paths[id];
        let slot = &occupancy[id];
        let cap = number(slot, "slots")?;
        let peak = number(slot, "peak_occupied")?;
        let pending = number(slot, "censored_at_end")?;
        let hold = field(slot, "max_observed_hold_ns")?;
        let longest_hold_ns = if hold.is_null() {
            None
        } else {
            Some(hold.as_u64().ok_or(GAP)?)
        };
        if number(route, "host")? != id as u64
            || number(slot, "host")? != id as u64
            || number(route, "online_ns")? != load.measured.online_ns
            || Some(cap)
                != draw.manifest.hosts.honest_hosts[id]
                    .max_concurrent_outbound
                    .map(|n| n as u64)
            || peak > cap
            || pending > cap
            || u128::from(number(slot, "occupied_slot_ns")?)
                > u128::from(peak) * u128::from(load.measured.online_ns)
            || longest_hold_ns.is_some_and(|n| n > timeout)
            || (peak > 0 || pending > 0) && longest_hold_ns.is_none()
        {
            return Err(GAP.into());
        }
        let mut longest = 0;
        let mut previous = None;
        for interval in list(route, "isolated_intervals_ns")? {
            let [a, b] = require_array(interval, "isolated interval")? else {
                return Err(GAP.into());
            };
            let (a, b) = (a.as_u64().ok_or(GAP)?, b.as_u64().ok_or(GAP)?);
            if a >= b
                || previous.is_some_and(|last| last >= a)
                || !load
                    .activity
                    .online
                    .iter()
                    .any(|p| p.start.as_nanos() <= a && b <= p.end.as_nanos())
            {
                return Err(GAP.into());
            }
            previous = Some(b);
            longest = longest.max(b - a);
        }
        if flag(route, "right_censored")? != (previous == Some(draw.manifest.windows.t_end_ns())) {
            return Err(GAP.into());
        }
        hosts.push(Host {
            honest: load.slot.honest,
            online_ns: load.measured.online_ns,
            departed: load.end_state.is_departed(),
            longest_isolation_ns: longest,
            longest_hold_ns,
            peak,
            pending,
            ..Host::default()
        });
    }
    Ok(hosts)
}
