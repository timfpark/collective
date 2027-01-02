//! Join HE-01 through HE-04 by attempt and residence *before* reducing
//! seeds. Only the two partitions of each bill are additive, not the tags.

use std::collections::{BTreeMap, BTreeSet};

use collective_host::{
    HasObjectRequest, OP_ANNOUNCE_ROOT, OP_GET_OBJECT, OP_HAS_OBJECT, OP_LIST_ROOTS, RetireMode,
};
use collective_object::Cid;

use super::super::{Event, Replay, score::Assessment};
use super::{Error, Json, digest, fixture::WINDOW};
use crate::config::{HostSelectionSpec, ReadTarget, ScenarioManifest};
use crate::traffic::{Origin, Outcome};

pub(super) type Totals = BTreeMap<&'static str, u128>;

pub(super) struct Sample {
    pub seed: u64,
    pub root: Cid,
    pub observation: Json,
    pub totals: Totals,
}

/// A fresh answer can be necessary even for an unchanged inventory. Count
/// only the repeated CID literal in an acknowledged maintenance request to
/// the same peer. Keep the first mention, version, and every reply.
pub(in crate::traffic::repair) fn repeated_literals(
    run: &Replay,
) -> Result<BTreeMap<usize, u128>, Error> {
    let mut known = BTreeSet::new();
    let mut ids = BTreeSet::new();
    let mut repeated = BTreeMap::new();
    let log = run.ledger.repairs.as_ref().ok_or("missing HE-04 log")?;
    for event in &log.events {
        let Event::Call(id, peer, cid) = event else {
            continue;
        };
        let a = &run.ledger.attempts[*id];
        if a.op != OP_HAS_OBJECT {
            continue;
        }
        if !ids.insert(*id) {
            return Err("duplicate inventory attempt".into());
        }
        if a.origin != Origin::Maintenance
            || a.start_ns < run.result.stage2.storage_timeline.t_warm_ns
            || !matches!(a.outcome, Outcome::Ok | Outcome::Absent)
        {
            continue;
        }
        let call = a.last.ok_or("missing inventory charge")?;
        let request = HasObjectRequest::new(cid.clone()).encode().len() as u64;
        if call.caller_wire.tx_bytes != request
            || call.responder_wire.rx_bytes != request
            || run.work.bills[*id].measurement.control_total_bytes() < 2 * request
        {
            return Err("inventory field does not match both charged interfaces".into());
        }
        if !known.insert((a.caller, peer, cid)) {
            repeated.insert(*id, 2 * cid.as_canonical_bytes().len() as u128);
        }
    }
    if ids.len()
        != run
            .ledger
            .attempts
            .iter()
            .filter(|a| a.op == OP_HAS_OBJECT)
            .count()
    {
        return Err("missing inventory attempt".into());
    }
    Ok(repeated)
}

fn traffic(run: &Replay) -> Result<Totals, Error> {
    let mut t = Totals::from([
        ("read_bytes", 0),
        ("initial_bytes", 0),
        ("edit_bytes", 0),
        ("maintenance_bytes", 0),
        ("get_bytes", 0),
        ("has_bytes", 0),
        ("announce_bytes", 0),
        ("list_bytes", 0),
    ]);
    if run.ledger.attempts.is_empty() || run.ledger.attempts.len() != run.work.bills.len() {
        return Err("missing HE-01 bill".into());
    }
    for (a, bill) in run.ledger.attempts.iter().zip(&run.work.bills) {
        let cause = match a.origin {
            Origin::Read { eligible: true, .. } => "read_bytes",
            Origin::Initial => "initial_bytes",
            Origin::Edit(_) => "edit_bytes",
            Origin::Maintenance => "maintenance_bytes",
            _ => return Err("unattributed or unexpected HE-01 cause".into()),
        };
        let op = if a.op == OP_GET_OBJECT {
            "get_bytes"
        } else if a.op == OP_HAS_OBJECT {
            "has_bytes"
        } else if a.op == OP_ANNOUNCE_ROOT {
            "announce_bytes"
        } else if a.op == OP_LIST_ROOTS {
            "list_bytes"
        } else {
            return Err("unknown HE-01 operation".into());
        };
        let warm = u128::from(bill.warmup.total_wire_bytes());
        let bytes = u128::from(bill.measurement.total_wire_bytes());
        let duplicate = bytes * u128::from(a.duplicate_of.is_some());
        for (key, amount) in [
            ("warmup_bytes", warm),
            (
                "warmup_initial_bytes",
                if a.origin == Origin::Initial { warm } else { 0 },
            ),
            (cause, bytes),
            (op, bytes),
            ("duplicate_bytes", duplicate),
            (
                "duplicate_read_bytes",
                duplicate * u128::from(matches!(a.origin, Origin::Read { .. })),
            ),
            (
                "duplicate_success_bytes",
                duplicate * u128::from(a.outcome == Outcome::Ok),
            ),
            ("retry_bytes", bytes * u128::from(a.retry_of.is_some())),
            ("failed_bytes", bytes * u128::from(a.outcome.failed())),
            ("failed_calls", u128::from(a.outcome.failed())),
            ("in_flight", u128::from(a.outcome == Outcome::InFlight)),
        ] {
            *t.entry(key).or_default() += amount;
        }
    }
    let stage = &run.result.stage2;
    t.insert(
        "interface_bytes",
        stage.community_window_wire.total_wire_bytes().into(),
    );
    t.insert(
        "tx_bytes",
        stage.community_window_wire.total_tx_bytes().into(),
    );
    t.insert(
        "rx_bytes",
        stage.community_window_wire.total_rx_bytes().into(),
    );
    t.insert("inventory_bytes", t["has_bytes"] + t["announce_bytes"]);
    t.insert("repeated_cid_bytes", repeated_literals(run)?.values().sum());
    if t["warmup_bytes"] + t["interface_bytes"]
        != u128::from(stage.community_total_wire.total_wire_bytes())
    {
        return Err("warmup and measurement do not cover HE-01".into());
    }
    Ok(t)
}

#[derive(Default)]
struct Tagged {
    wire: u128,
    probes: u128,
    surplus: u128,
    redundant_gets: u128,
    discretionary: u128,
}

impl Tagged {
    fn add(&mut self, row: &Assessment, volunteer: bool, transferred: u128) {
        self.wire += u128::from(row.cost.measurement.total_wire_bytes());
        self.probes += u128::from(row.cost.measurement.control_total_bytes());
        self.surplus += row.surplus[1];
        if !row.excess || row.pinned || volunteer || row.unresolved || row.last_path {
            return;
        }
        if row.redundant {
            self.redundant_gets += transferred;
        }
        // The download may have filled an accessible slot while the peer
        // slept. That need not justify retaining it *after* the return.
        if row.redundant || row.class == "apparent_deficit" {
            self.discretionary += row.discretionary;
        }
    }
}

fn repairs(run: &Replay, t: &mut Totals) -> Result<(), Error> {
    let mut timing = Tagged::default();
    let mut coordination = Tagged::default();
    let mut extra = 0;
    let mut launches = 0;
    let mut apparent = 0;
    let mut loss = 0;
    let mut restored = 0;
    let mut unseen = 0;
    let mut failed_probes = 0;
    let mut unresolved = 0;
    if run.work.pulls.len() != run.score.rows.len() {
        return Err("missing HE-04 assessment".into());
    }
    // Work::checked has already proved that no probe or transfer belongs
    // to two decisions. Use increments billed in this window, not issue time.
    for (pull, row) in run.work.pulls.iter().zip(&run.score.rows) {
        let bytes = u128::from(row.cost.measurement.total_wire_bytes());
        let transferred: u128 = pull
            .transfers
            .iter()
            .filter(|c| run.ledger.attempts[c.id].outcome == Outcome::Ok)
            .map(|c| u128::from(run.work.bills[c.id].measurement.payload_total_bytes()))
            .sum();
        unseen += row.unseen.values().sum::<usize>();
        failed_probes += row.unseen.get("failed_probe").copied().unwrap_or(0);
        unresolved += usize::from(row.unresolved);
        if row.class == "true_deficit"
            && row
                .opportunity
                .is_some_and(|i| run.score.opportunities[i].trigger == "departure")
        {
            loss += bytes;
            if row.flush.is_some() && !row.excess {
                restored += transferred;
            }
        }
        let volunteer = run.replicas.sites[&pull.host].volunteer;
        if row.class == "apparent_deficit" {
            apparent += bytes;
            if !row.returns.is_empty() {
                timing.add(row, volunteer, transferred);
            }
        }
        if row.overlap {
            coordination.add(row, volunteer, transferred);
            if row.overlap_with.is_some() {
                extra += bytes;
                launches +=
                    u128::from(pull.decision.0 >= run.result.stage2.storage_timeline.t_warm_ns);
            }
        }
    }
    let gaps = run
        .score
        .opportunities
        .iter()
        .filter(|o| o.trigger == "departure")
        .count();
    t.extend([
        ("apparent_bytes", apparent),
        ("return_bytes", timing.wire),
        ("timing_get_bytes", timing.redundant_gets),
        ("return_surplus_byte_ns", timing.surplus),
        ("post_return_byte_ns", timing.discretionary),
        ("overlap_bytes", coordination.wire),
        ("extra_launches", launches),
        ("extra_launch_bytes", extra),
        ("coordination_get_bytes", coordination.redundant_gets),
        ("overlap_surplus_byte_ns", coordination.surplus),
        ("redundant_overlap_byte_ns", coordination.discretionary),
        ("return_and_inventory_bytes", timing.probes),
        ("overlap_and_inventory_bytes", coordination.probes),
        ("departure_gaps", gaps as u128),
        ("departure_gap_bytes", loss),
        ("restoring_get_bytes", restored),
        ("unseen_holders", unseen as u128),
        ("unseen_failed_probe", failed_probes as u128),
        ("unresolved_pulls", unresolved as u128),
    ]);
    Ok(())
}

/// A partial host may not be able to prove an orphan, or may lose its
/// only local path to an object still required elsewhere. Intersect by
/// disk and CID, never by taking the smaller of the two totals.
fn retirement(run: &Replay, unreclaimed: u128) -> Result<(u128, u128, u128), Error> {
    let stage = &run.result.stage2;
    match (
        stage.edition_retirements.as_slice(),
        stage.final_remaining_orphaned_bytes,
    ) {
        ([], None) if unreclaimed == 0 => Ok((0, 0, 0)),
        ([event], Some(known)) if event.mode == RetireMode::UnpinOnly => {
            let mut retained = 0;
            let mut both = 0;
            for ((at, host, cid), holding) in &run.replicas.changes {
                if holding.is_none()
                    && at.0 == event.t_retire_ns
                    && run.replicas.requirements.get(&(*at, cid.clone())) == Some(&false)
                {
                    let bytes = run.replicas.sizes[cid];
                    retained += u128::from(bytes);
                    if let Some(&orphan) = event
                        .remaining_orphaned_objects
                        .get(&(host.as_u64(), cid.clone()))
                    {
                        if orphan != bytes {
                            return Err("inconsistent orphan length".into());
                        }
                        both += u128::from(bytes);
                    }
                }
            }
            let dt = stage.storage_timeline.t_end_ns - event.t_retire_ns;
            if retained * u128::from(dt) != unreclaimed
                || both > u128::from(known)
                || known > event.total_remaining_orphaned_bytes
                || event.remaining_orphaned_objects.values().sum::<u64>()
                    != event.total_remaining_orphaned_bytes
            {
                return Err(format!(
                    "retired residences do not match HE-02: {retained} B * {dt} ns, \
                     {unreclaimed} byte-ns, {known} B confirmed locally"
                )
                .into());
            }
            Ok((retained, known.into(), both))
        }
        _ => Err("missing or unexpected retirement evidence".into()),
    }
}

/// Cold readers have no cached paths. Each required raw object crosses
/// two interfaces, excluding request overhead, misses and retries. Count
/// only new edit objects and never bill the pre-seeded disks for a download.
fn floors(m: &ScenarioManifest, run: &Replay, t: &mut Totals) -> Result<(), Error> {
    let stage = &run.result.stage2;
    let initial = stage.editions.first().ok_or("missing initial edition")?;
    let rep = m.replication.as_ref().ok_or("missing replication")?;
    let workload = m.workload.as_ref().ok_or("missing demand")?;
    let mut reads = 0;
    for r in &workload.requests {
        let ReadTarget::DagLeaf { leaf_index } = r.target else {
            return Err("not a leaf".into());
        };
        if rep.participating_hosts.contains(&r.reader_host)
            || m.edits.iter().any(|edit| r.at_ns >= edit.at_ns)
        {
            return Err("expected cold, pre-edit reads".into());
        }
        for cid in &initial.occurrence_paths[leaf_index] {
            reads += 2 * u128::from(run.replicas.sizes[cid]);
        }
    }
    let objects: BTreeSet<_> = initial.occurrence_paths.iter().flatten().collect();
    let leaves: BTreeSet<_> = initial
        .occurrence_paths
        .iter()
        .filter_map(|p| p.last())
        .collect();
    let raw: u128 = objects
        .iter()
        .map(|c| u128::from(run.replicas.sizes[c]))
        .sum();
    let leaf: u128 = leaves
        .iter()
        .map(|c| u128::from(run.replicas.sizes[c]))
        .sum();
    let links: usize = objects
        .iter()
        .filter(|c| **c != &initial.root_cid)
        .map(|cid| cid.as_canonical_bytes().len())
        .sum();
    let seeded = m.dataset.initial_holder_hosts().len();
    let initial_disk = stage
        .storage_timeline
        .samples
        .first()
        .ok_or("no publication")?;
    if objects.len() as u64 != initial.unique_physical_objects
        || initial.unique_leaf_cids != initial.logical_leaf_occurrences
        || !initial.shared_interior_cids.is_empty()
        || seeded != 2
        || raw * seeded as u128 != u128::from(initial_disk.total_honest_durable_object_bytes)
    {
        return Err("unexpected HE-06 tree or initial holders".into());
    }
    let edits: u128 = stage
        .edits
        .iter()
        .map(|e| u128::from(e.new_object_bytes))
        .sum();
    let k = rep.k_target as u128;
    t.extend([
        ("initial_logical_bytes", initial.logical_bytes.into()),
        ("initial_raw_bytes", raw),
        (
            "leaf_framing_bytes",
            leaf - u128::from(initial.logical_bytes),
        ),
        ("visible_link_bytes", links as u128),
        ("other_branch_bytes", raw - leaf - links as u128),
        ("warmup_sync_floor_bytes", 2 * raw * (k - seeded as u128)),
        ("read_floor_bytes", reads),
        ("edit_floor_bytes", 2 * edits * (k - 1)),
    ]);
    Ok(())
}

pub(super) fn measure(m: &ScenarioManifest, run: &Replay) -> Result<Sample, Error> {
    let result = &run.result;
    let stage = &result.stage2;
    let score = result.hosting_cost.as_ref().ok_or("missing hosting cost")?;
    let reads = &result.opening_speed;
    let time = &stage.storage_timeline;
    let [warmup, disk] = run.storage.checked_aggregates(result)?;
    let e = &run.score.exposure[1];
    let (required, pins, offers) = run.replicas.commitments(time.t_warm_ns, time.t_end_ns);
    let k = stage.replication.k_target;
    let mut sleeps = 0;
    for outage in &m.sleep_outages {
        let HostSelectionSpec::Explicit(hosts) = &outage.selection else {
            return Err("unfrozen outage group".into());
        };
        sleeps += hosts.len() as u64;
    }
    if score.window_duration_ns != WINDOW
        || !score.steady_state_daily_rate_applicable
        || k != 3
        || stage.per_host_window_wire.len() != 20
        || warmup.unknown != 0
        || disk.unknown != 0
        || !stage.replication.initial_converged
        || stage.sleep_outages.total_sleep_events != sleeps
        || stage.sleep_outages.total_wake_events != sleeps
        || stage.departures.len() != m.departures.len()
        || stage.edits.len() != m.edits.len()
        || stage.edits.iter().any(|edit| !edit.committed)
        || stage.editions.len() != m.edits.len() + 1
        || stage.edition_retirements.len() != m.edition_retirements.len()
        || reads.eligible_read_attempts != 35
        || reads.local_only_reads != 0
    {
        return Err("incomplete HE-06 lifecycle, placement or demand".into());
    }
    let mut t = traffic(run)?;
    repairs(run, &mut t)?;
    floors(m, run, &mut t)?;
    let (retired, orphans, both) = retirement(run, disk.unreclaimed)?;
    t.extend([
        ("useful_byte_ns", score.window_u_corpus_byte_ns),
        ("durable_byte_ns", score.window_durable_byte_ns),
        ("current_byte_ns", disk.current),
        ("history_byte_ns", disk.history),
        ("framing_links_indexes_byte_ns", disk.framing),
        ("metadata_byte_ns", disk.metadata),
        ("unreclaimed_byte_ns", disk.unreclaimed),
        ("target_byte_ns", k as u128 * required),
        ("deficit_byte_ns", e.deficit),
        ("surplus_byte_ns", e.surplus),
        ("pinned_byte_ns", disk.pinned),
        ("volunteer_byte_ns", disk.volunteered),
        ("both_byte_ns", disk.both),
        ("pin_surplus_byte_ns", pins),
        ("volunteer_surplus_byte_ns", offers),
        ("end_retired_only_bytes", retired),
        ("end_orphan_bytes", orphans),
        ("end_retired_and_orphan_bytes", both),
        ("end_state_bytes", score.total_state_bytes.into()),
        ("end_index_entries", score.total_index_entries.into()),
        ("reads", reads.eligible_read_attempts.into()),
        (
            "failed_reads",
            (reads.eligible_read_attempts - reads.verified_complete_reads).into(),
        ),
        (
            "missed_edits",
            stage.edits.iter().filter(|e| !e.converged).count() as u128,
        ),
        (
            "missed_waves",
            stage
                .departures
                .iter()
                .filter(|d| !d.recovery_completed)
                .count() as u128,
        ),
        (
            "lost_objects",
            stage
                .departures
                .iter()
                .map(|d| u128::from(d.permanently_lost_objects))
                .sum(),
        ),
        (
            "retirement_failures",
            stage
                .edition_retirements
                .iter()
                .map(|r| u128::from(r.hosts_skipped_offline + r.hosts_deferred_incomplete))
                .sum(),
        ),
    ]);
    reconcile(&t)?;
    let observation = digest(&Json::Array(vec![
        Json::uint(result.seed),
        Json::string(&result.trace_fingerprint),
        Json::uint(result.trace_events),
        json(&t),
    ]))?;
    Ok(Sample {
        seed: result.seed,
        root: stage.editions[0].root_cid.clone(),
        observation,
        totals: t,
    })
}

pub(super) fn reconcile(t: &Totals) -> Result<(), Error> {
    let active = t["current_byte_ns"] + t["history_byte_ns"] + t["framing_links_indexes_byte_ns"];
    let wire = t["interface_bytes"];
    if wire != t["read_bytes"] + t["initial_bytes"] + t["edit_bytes"] + t["maintenance_bytes"]
        || wire != t["get_bytes"] + t["inventory_bytes"] + t["list_bytes"]
        || wire != t["tx_bytes"] + t["rx_bytes"]
        || t["inventory_bytes"] != t["announce_bytes"] + t["has_bytes"]
        || t["return_and_inventory_bytes"] + t["overlap_and_inventory_bytes"] > t["has_bytes"]
        || t["return_bytes"] > t["apparent_bytes"]
        || t["extra_launch_bytes"] > t["overlap_bytes"]
        || t["restoring_get_bytes"] > t["departure_gap_bytes"]
        || t["duplicate_success_bytes"] > t["duplicate_bytes"]
        || t["duplicate_read_bytes"] > t["read_bytes"]
        || t["repeated_cid_bytes"] > t["has_bytes"]
        || t["durable_byte_ns"] != active + t["metadata_byte_ns"] + t["unreclaimed_byte_ns"]
        || active + t["deficit_byte_ns"] != t["target_byte_ns"] + t["surplus_byte_ns"]
        || t["surplus_byte_ns"] < t["pin_surplus_byte_ns"] + t["volunteer_surplus_byte_ns"]
        || t["warmup_bytes"] < t["warmup_sync_floor_bytes"]
        || (t["failed_reads"] == 0 && t["read_bytes"] < t["read_floor_bytes"])
        || (t["missed_edits"] == 0 && t["edit_bytes"] < t["edit_floor_bytes"])
    {
        return Err("unreconciled HE-06 charges or demand".into());
    }
    Ok(())
}

pub(super) fn json(totals: &Totals) -> Json {
    Json::Object(
        totals
            .iter()
            .map(|(&k, &v)| (k.into(), Json::uint128(v)))
            .collect(),
    )
}
