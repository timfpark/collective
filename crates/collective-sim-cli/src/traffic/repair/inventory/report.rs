//! Reduce only after HE-01 has reconciled every attempt against the two
//! interfaces and HE-03/04 have checked verified holdings and flushes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;

use collective_host::{OP_ANNOUNCE_ROOT, OP_GET_OBJECT, OP_HAS_OBJECT, OP_LIST_ROOTS};
use collective_object::Cid;

use super::super::{Event, Replay, Signal, breakdown, report::wire};
use super::fixture::{Fixture, HOSTS, WARM};
use super::{Error, Json, batch, count, digest, object};
use crate::stage2::WireByteSplit;
use crate::traffic::{Origin, Outcome};

#[derive(Clone, Copy, Default)]
struct Calls {
    attempts: u64,
    round_trips: u64,
    bytes: u64,
}

#[derive(Default)]
pub(super) struct Phase {
    pub split: WireByteSplit,
    calls: BTreeMap<&'static str, Calls>,
    repeated: [u128; 2],
    partial: u64,
    complete: u64,
    absent: u64,
    page_answers_used: u64,
    fallbacks: BTreeMap<&'static str, u64>,
}

impl Phase {
    pub fn add(&mut self, other: &Self) {
        self.split = self.split.saturating_add(other.split);
        for (&key, v) in &other.calls {
            let entry = self.calls.entry(key).or_default();
            entry.attempts += v.attempts;
            entry.round_trips += v.round_trips;
            entry.bytes += v.bytes;
        }
        for (a, b) in self.repeated.iter_mut().zip(other.repeated) {
            *a += b;
        }
        self.partial += other.partial;
        self.complete += other.complete;
        self.absent += other.absent;
        self.page_answers_used += other.page_answers_used;
        for (&reason, &n) in &other.fallbacks {
            *self.fallbacks.entry(reason).or_default() += n;
        }
    }

    fn bytes(&self, name: &str) -> u64 {
        self.calls.get(name).map_or(0, |c| c.bytes)
    }

    pub fn screen(&self) -> (u128, u128, u128) {
        let inventory = self.bytes("roots")
            + self.bytes("descendants")
            + self.bytes("announcements")
            + self.bytes("exact_batch");
        (
            self.split.total_wire_bytes().into(),
            inventory.into(),
            self.repeated.iter().sum(),
        )
    }

    pub fn json(&self) -> Json {
        const OPERATIONS: [&str; 6] = [
            "list_roots",
            "roots",
            "descendants",
            "announcements",
            "exact_batch",
            "get",
        ];
        let groups = |keys: &[&str]| {
            Json::Object(
                keys.iter()
                    .map(|&key| {
                        let c = self.calls.get(key).copied().unwrap_or_default();
                        (
                            key.into(),
                            object([
                                ("attempts", Json::uint(c.attempts)),
                                ("round_trips", Json::uint(c.round_trips)),
                                ("interface_bytes", Json::uint(c.bytes)),
                            ]),
                        )
                    })
                    .collect(),
            )
        };
        let (total, ceiling, subset) = self.screen();
        let control = || {
            OPERATIONS
                .into_iter()
                .filter(|&key| key != "get")
                .filter_map(|key| self.calls.get(key))
        };
        object([
            ("interface_bytes", Json::uint128(total)),
            ("wire", wire(self.split)),
            (
                "control_attempts",
                Json::uint(control().map(|c| c.attempts).sum()),
            ),
            (
                "control_round_trips",
                Json::uint(control().map(|c| c.round_trips).sum()),
            ),
            ("operations", groups(&OPERATIONS)),
            (
                "overlapping",
                groups(&["retry", "alternate_source", "failed", "point_fallback"]),
            ),
            ("inventory_bytes", Json::uint128(ceiling)),
            ("repeated_cid_bytes", Json::uint128(subset)),
            ("repeated_root_bytes", Json::uint128(self.repeated[0])),
            ("repeated_descendant_bytes", Json::uint128(self.repeated[1])),
            ("absent", Json::uint(self.absent)),
            ("partial", Json::uint(self.partial)),
            ("complete", Json::uint(self.complete)),
            ("page_answers_used", Json::uint(self.page_answers_used)),
            (
                "fallback_reasons",
                Json::Object(
                    self.fallbacks
                        .iter()
                        .map(|(&k, &n)| (k.into(), Json::uint(n)))
                        .collect(),
                ),
            ),
        ])
    }
}

fn phases(run: &Replay) -> Result<[Phase; 2], Error> {
    let stage = &run.result.stage2;
    let roots: BTreeSet<_> = stage.editions.iter().map(|e| &e.root_cid).collect();
    let mut costs = [Phase::default(), Phase::default()];
    let mut probes = BTreeMap::new();
    let mut repeated = breakdown::repeated_literals(run)?;
    let mut fallback = BTreeMap::new();
    let mut pending = BTreeMap::new();
    let mut pages = BTreeMap::new();
    for a in &run.ledger.attempts {
        if a.op == batch::CHECK && a.outcome == Outcome::Ok {
            let route = a.last.ok_or("missing exact batch bill")?;
            let key = (
                a.caller,
                route.responder.to_peer_id(),
                a.end_ns.ok_or("missing batch reply")?,
            );
            if a.origin != Origin::Coordination
                || route.caller_wire.tx_bytes != route.responder_wire.rx_bytes
                || route.responder_wire.tx_bytes != route.caller_wire.rx_bytes
                || pages.insert(key, (route, BTreeSet::new())).is_some()
            {
                return Err("inconsistent inventory page charge".into());
            }
        }
    }
    for event in &run
        .ledger
        .repairs
        .as_ref()
        .ok_or("missing inventory log")?
        .events
    {
        match event {
            Event::Batch(host, peer, cid, Ok((received, status))) => {
                let (route, used) = pages
                    .get_mut(&(*host, peer.clone(), *received))
                    .ok_or("unbilled page answer")?;
                if !used.insert(cid)
                    || !batch::covers(
                        route.caller_wire.tx_bytes,
                        route.caller_wire.rx_bytes,
                        used.len(),
                    )
                {
                    return Err("reused answer or incomplete exact batch charge".into());
                }
                let phase = &mut costs[usize::from(*received >= WARM)];
                phase.page_answers_used += 1;
                phase.absent += u64::from(!status.is_present());
            }
            Event::Batch(host, peer, cid, Err(reason)) => {
                if pending.insert((*host, peer, cid), *reason).is_some() {
                    return Err("repeated point fallback".into());
                }
            }
            Event::Call(id, peer, cid) if run.ledger.attempts[*id].op == OP_HAS_OBJECT => {
                if let Some(reason) = pending.remove(&(run.ledger.attempts[*id].caller, peer, cid))
                {
                    fallback.insert(*id, reason);
                }
                let root = roots.contains(cid);
                probes.insert(*id, root);
                if let Some(bytes) = repeated.remove(id) {
                    costs[1].repeated[usize::from(!root)] += bytes;
                }
            }
            Event::Local(_, at, _, _, Signal::Probed { present, complete }) => {
                let phase = &mut costs[usize::from(*at >= WARM)];
                phase.complete += *complete as u64;
                phase.partial += (present - complete) as u64;
            }
            _ => {}
        }
    }
    for (id, (a, bill)) in run.ledger.attempts.iter().zip(&run.work.bills).enumerate() {
        if a.origin == Origin::Unattributed
            || a.caller.as_u64() >= HOSTS as u64
            || a.last.is_some_and(|s| s.responder.as_u64() >= HOSTS as u64)
        {
            return Err("unattributed or out-of-pool inventory traffic".into());
        }
        let op = if a.op == OP_HAS_OBJECT {
            if probes.remove(&id).ok_or("missing inventory probe")? {
                "roots"
            } else {
                "descendants"
            }
        } else if a.op == OP_LIST_ROOTS {
            "list_roots"
        } else if a.op == OP_ANNOUNCE_ROOT {
            "announcements"
        } else if a.op == batch::CHECK {
            "exact_batch"
        } else if a.op == OP_GET_OBJECT {
            "get"
        } else {
            return Err("unexpected inventory operation".into());
        };
        // Count attempts at issue, completed exchanges at reply, and bytes
        // where they landed, including calls that crossed the initial cut.
        for (i, charge) in [bill.warmup, bill.measurement].into_iter().enumerate() {
            let phase = &mut costs[i];
            phase.split = phase.split.saturating_add(charge);
            let started = usize::from(a.start_ns >= WARM) == i;
            if started && let Some(&reason) = fallback.get(&id) {
                *phase
                    .fallbacks
                    .entry(Outcome::Error(reason).label())
                    .or_default() += 1;
            }
            let replied = a.end_ns.is_some_and(|t| usize::from(t >= WARM) == i)
                && matches!(a.outcome, Outcome::Ok | Outcome::Absent);
            phase.absent += u64::from(replied && a.outcome == Outcome::Absent);
            for key in [
                Some(op),
                a.retry_of.map(|_| "retry"),
                a.alternate_source.then_some("alternate_source"),
                a.outcome.failed().then_some("failed"),
                fallback.get(&id).map(|_| "point_fallback"),
            ]
            .into_iter()
            .flatten()
            {
                let row = phase.calls.entry(key).or_default();
                row.attempts += u64::from(started);
                row.round_trips += u64::from(replied);
                row.bytes += charge.total_wire_bytes();
            }
        }
    }
    if !pending.is_empty()
        || !repeated.is_empty()
        || !probes.is_empty()
        || costs[1].split != stage.community_window_wire
        || costs[0].split.saturating_add(costs[1].split) != stage.community_total_wire
        || costs.iter().any(|c| {
            c.screen().1 + u128::from(c.bytes("list_roots"))
                != u128::from(c.split.control_total_bytes())
                || c.bytes("get") != c.split.payload_total_bytes()
        })
    {
        return Err("unreconciled inventory phases".into());
    }
    Ok(costs)
}

pub(super) struct Row {
    pub seed: u64,
    pub phases: [Phase; 2],
    pub eligible: bool,
    pub details: Json,
    pub cpu: Vec<Option<[u64; 2]>>,
    pub inputs: Json,
    pub outcomes: BTreeMap<&'static str, Option<u128>>,
    pub detection: BTreeMap<Cid, Option<u64>>,
}

impl Row {
    pub fn wire(&self) -> WireByteSplit {
        self.phases[0].split.saturating_add(self.phases[1].split)
    }

    fn check_fixture(fixture: &Fixture, run: &Replay) -> Result<(), Error> {
        let result = &run.result;
        let stage = &result.stage2;
        let manifest = &fixture.manifest;
        let roots = fixture.catalog.roots;
        let rep = &stage.replication;
        let reads = &result.opening_speed;
        let time = &stage.storage_timeline;
        if rep.k_target != 3
            || rep.initial_edition_object_count != (roots * 15) as u64
            || stage.editions.len() != roots + manifest.edits.len()
            || stage
                .editions
                .iter()
                .any(|e| e.unique_physical_objects != 15)
            || stage.per_host_window_wire.len() != HOSTS
            || stage.departures.len() != manifest.departures.len()
            || stage
                .departures
                .iter()
                .zip(&manifest.departures)
                .any(|(d, plan)| {
                    d.k_target != 3
                        || d.configured_k_target != 3
                        || d.departed_hosts != [4]
                        || d.t_depart_ns != plan.at_ns
                        || d.repair_horizon_ns != plan.repair_horizon_ns
                })
            || stage.edits.len() != manifest.edits.len()
            || stage.edits.iter().zip(&manifest.edits).any(|(e, plan)| {
                e.k_target != 3 || e.scheduled_at_ns != plan.at_ns || e.objects_changed != 4
            })
            || stage.sleep_outages.total_sleep_events != manifest.sleep_outages.len() as u64
            || stage.sleep_outages.total_wake_events != stage.sleep_outages.total_sleep_events
            || reads.eligible_read_attempts != 35
            || time.t_warm_ns != WARM
            || time.t_end_ns != manifest.windows.t_end_ns()
            || !stage.edition_retirements.is_empty()
            || run
                .storage
                .checked_aggregates(result)?
                .iter()
                .any(|bill| bill.unknown != 0)
        {
            return Err("unmatched inventory, workload, target or lifecycle".into());
        }
        let seeded: BTreeSet<_> = stage.editions[..roots]
            .iter()
            .map(|ed| &ed.root_cid)
            .collect();
        let mut placements = 0;
        for ((at, host, cid), holding) in &run.replicas.changes {
            if at.0 != 0 {
                break;
            }
            let full = matches!(host.as_u64(), 0 | 2 | 4);
            if !holding.is_some_and(|h| h.pinned == full) || (!full && !seeded.contains(cid)) {
                return Err("wrong initial inventory placement".into());
            }
            placements += 1;
        }
        if placements != roots * (3 * 15 + 2) {
            return Err("incomplete initial inventory".into());
        }
        Ok(())
    }

    fn hosts(fixture: &Fixture, run: &Replay) -> Result<(Vec<Json>, bool), Error> {
        let stage = &run.result.stage2;
        let rep = &stage.replication;
        let initial = fixture
            .catalog
            .initial
            .get()
            .filter(|hosts| hosts.len() == HOSTS)
            .ok_or("incomplete initial inventory cut")?;
        let mut hosts = Vec::new();
        let mut synchronized = rep.initial_converged;
        for (slot, before) in initial.iter().enumerate() {
            let id = slot as u64;
            let after = rep.per_host_protocol_state.get(&id);
            let stats = rep.per_host_replication_stats.get(&id);
            let departed = stage
                .departures
                .iter()
                .any(|d| d.departed_hosts.contains(&id));
            if after.is_none() != departed || stats.is_none() != departed {
                return Err("missing inventory host accounting".into());
            }
            synchronized &= before.tracked_roots_count == fixture.catalog.roots as u64
                && after.is_none_or(|s| s.tracked_roots_count == stage.editions.len() as u64)
                && stats.is_none_or(|s| s.passes_failed == 0 && s.budget_exhaustions == 0);
            hosts.push(object([
                ("host", Json::uint(id)),
                ("initial_state_bytes", Json::uint(before.state_bytes)),
                (
                    "peak_trial_history_bytes",
                    Json::uint(fixture.catalog.history[slot].load(Ordering::Relaxed)),
                ),
                (
                    "end_state_bytes",
                    Json::opt_uint(after.map(|s| s.state_bytes)),
                ),
                (
                    "end_roots",
                    Json::opt_uint(after.map(|s| s.tracked_roots_count)),
                ),
                (
                    "discovered",
                    Json::opt_uint(stats.map(|s| s.roots_discovered)),
                ),
                ("steady", wire(stage.per_host_window_wire[&id].split)),
            ]));
        }
        Ok((hosts, synchronized))
    }

    pub fn measure(fixture: &Fixture, run: &Replay) -> Result<Self, Error> {
        Self::check_fixture(fixture, run)?;
        let (hosts, synchronized) = Self::hosts(fixture, run)?;
        let result = &run.result;
        let stage = &result.stage2;
        let time = &stage.storage_timeline;
        let reads = &result.opening_speed;
        let risk = run.replicas.risk_times(0, time.t_end_ns);
        let unresolved = run.score.rows.iter().filter(|r| r.unresolved).count();
        let gaps: Vec<_> = run
            .score
            .opportunities
            .iter()
            .filter(|g| g.trigger == "departure")
            .collect();
        let detection: BTreeMap<_, _> = gaps
            .iter()
            .map(|g| (g.cid.clone(), g.first_start_ns.map(|t| t - g.start.0)))
            .collect();
        let delays: Vec<_> = detection.values().flatten().copied().collect();
        if detection.len() != gaps.len()
            || gaps.len() != stage.departures.len() * fixture.catalog.roots * 14
        {
            return Err("unexpected loss opportunity set".into());
        }
        let in_flight = run
            .ledger
            .attempts
            .iter()
            .filter(|a| a.outcome == Outcome::InFlight)
            .count();
        let eligible = synchronized
            && stage.community_total_wire.control_total_bytes() != 0
            && stage.community_window_wire.total_wire_bytes() != 0
            && in_flight == 0
            && unresolved == 0
            && delays.len() == gaps.len()
            && reads.verified_complete_reads == reads.eligible_read_attempts
            && risk["lost_ns"] == 0
            && stage.departures.iter().all(|d| {
                d.recovery_completed && d.permanently_lost_objects == 0 && d.lost_occurrences == 0
            })
            && stage.edits.iter().all(|e| e.committed && e.converged)
            && run
                .score
                .opportunities
                .iter()
                .all(|g| !g.missed() && g.restored.is_some());
        let objects = digest(&Json::Array(
            run.replicas
                .sizes
                .iter()
                .map(|(cid, &len)| Json::Array(vec![Json::string(cid.to_text()), Json::uint(len)]))
                .collect(),
        ))?;
        let inputs = digest(&Json::Array(vec![
            Json::string(&fixture.manifest.name),
            objects.clone(),
            fixture.demand_sha256.clone(),
        ]))?;
        let safety = &result.safety;
        let phases = phases(run)?;
        let edit = stage.edits.first();
        let wave = stage.departures.first();
        let mut outcomes: BTreeMap<_, _> = risk
            .iter()
            .map(|(&k, &ns)| (k, Some(u128::from(ns))))
            .collect();
        outcomes.extend([
            (
                "failed_reads",
                Some(u128::from(
                    reads.eligible_read_attempts - reads.verified_complete_reads,
                )),
            ),
            ("read_p95_ns", reads.ttfp_p95_ns.map(u128::from)),
            ("read_p99_ns", reads.ttfp_p99_ns.map(u128::from)),
            (
                "deficit_byte_ns",
                Some(run.score.exposure.iter().map(|e| e.deficit).sum()),
            ),
            (
                "lost_objects",
                wave.map(|d| u128::from(d.permanently_lost_objects)),
            ),
            (
                "unrestored",
                wave.map(|d| u128::from(d.unrestored_objects_at_deadline)),
            ),
            (
                "recovery_ns",
                wave.and_then(|d| d.recovery_time_ns).map(u128::from),
            ),
            (
                "edit_ns",
                edit.and_then(|e| e.propagation_duration_ns).map(u128::from),
            ),
            (
                "edit_sent_bytes",
                edit.map(|e| u128::from(e.bytes_sent_per_edit)),
            ),
            ("unresolved_pulls", Some(unresolved as u128)),
        ]);
        let details = object([
            ("seed", Json::uint(result.seed)),
            ("eligible", Json::Bool(eligible)),
            ("demand_sha256", fixture.demand_sha256.clone()),
            ("objects_sha256", objects),
            ("initial", phases[0].json()),
            ("steady", phases[1].json()),
            ("hosts", Json::Array(hosts)),
            ("synchronized", Json::Bool(synchronized)),
            ("in_flight", count(in_flight)),
            ("unresolved_pulls", count(unresolved)),
            ("actual_loss_gaps", count(gaps.len())),
            ("undetected", count(gaps.len() - delays.len())),
            (
                "detection_ns",
                Json::Array(detection.values().copied().map(Json::opt_uint).collect()),
            ),
            (
                "first_detection_ns",
                Json::opt_uint(delays.iter().copied().min()),
            ),
            (
                "last_detection_ns",
                Json::opt_uint(delays.iter().copied().max()),
            ),
            ("p99_ns", Json::opt_uint(reads.ttfp_p99_ns)),
            ("p99_censored", Json::Bool(reads.ttfp_p99_censored)),
            ("measurements", super::super::sensitivity::measurements(run)),
            (
                "risk_ns",
                Json::Object(
                    risk.iter()
                        .map(|(k, &v)| ((*k).into(), Json::uint(v)))
                        .collect(),
                ),
            ),
            (
                "edits",
                Json::Array(
                    result
                        .edit_cost
                        .iter()
                        .flat_map(|s| &s.per_edit)
                        .map(|e| e.to_json())
                        .collect(),
                ),
            ),
            (
                "corrupt_accepted",
                Json::uint(safety.corrupt_accepted_count),
            ),
            (
                "budget_violations",
                Json::uint(safety.storage_budget_violations),
            ),
            ("pinned_evictions", Json::uint(safety.pinned_eviction_count)),
        ]);
        Ok(Self {
            seed: result.seed,
            phases,
            eligible,
            inputs,
            outcomes,
            detection,
            details,
            cpu: fixture
                .catalog
                .cpu
                .iter()
                .map(|cpu| cpu.read())
                .collect::<Result<_, _>>()?,
        })
    }
}
