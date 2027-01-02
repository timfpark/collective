//! Absolute observations only. The traffic ledger joins calls (including
//! cancellations and retries) to the runner's logical read receipts by ID.

use std::collections::BTreeMap;

use collective_transport::TransportError;

use super::fixture::Draw;
use super::{Capture, Error, Json, SECOND, count, object};
use crate::compare::product::fairness::{self, COHORTS};
use crate::config::{EditTargetSpec, HostSelectionSpec};
use crate::scorecard::{RatioPairU128, SeedRunResult};
use crate::traffic::{Attempt, Ledger, Origin, Outcome, report::Report};

pub(crate) const SERVICE_TARGET: u64 = 2 * SECOND;

#[derive(Default)]
struct Reads {
    eligible: u64,
    completed: u64,
    late_verified: u64,
    unavailable: u64,
    deadlines: u64,
    calls: u64,
    failed_calls: u64,
    retries: u64,
    non_responses: u64,
    wire: u64,
}

impl Reads {
    fn json(&self) -> Json {
        object([
            ("eligible", Json::uint(self.eligible)),
            ("completed", Json::uint(self.completed)),
            ("failed", Json::uint(self.eligible - self.completed)),
            ("late_verified", Json::uint(self.late_verified)),
            ("unavailable", Json::uint(self.unavailable)),
            ("deadline_misses", Json::uint(self.deadlines)),
            ("calls", Json::uint(self.calls)),
            ("failed_calls", Json::uint(self.failed_calls)),
            ("retries", Json::uint(self.retries)),
            ("non_responses", Json::uint(self.non_responses)),
            ("wire_bytes", Json::uint(self.wire)),
        ])
    }
}

fn reads(
    draw: &Draw,
    capture: &Capture,
    ledger: &Ledger,
    run: &SeedRunResult,
) -> Result<Json, Error> {
    let manifest = &draw.manifest;
    let requests = &manifest.workload.as_ref().ok_or("missing demand")?.requests;
    let receipts = &capture.service.reads;
    let opening = &run.opening_speed;
    if receipts.len() != requests.len()
        || opening.eligible_read_attempts != receipts.len() as u64
        || opening.excluded_tail_attempts != 0
        || opening.excluded_warmup_attempts != 0
    {
        return Err("missing eligible read outcome".into());
    }
    let mut by_read = vec![Vec::new(); requests.len()];
    for call in &ledger.attempts {
        if let Origin::Read { seq, eligible } = call.origin {
            let request = requests
                .get(usize::try_from(seq)?)
                .ok_or("unexpected read ID")?;
            if !eligible || call.caller.as_u64() != request.reader_host as u64 {
                return Err("read call outside honest schedule".into());
            }
            by_read[seq as usize].push(call);
        }
    }
    let deadline = manifest.windows.read_timeout.as_nanos();
    let mut cohorts = BTreeMap::<&str, Reads>::new();
    let mut outcomes = Vec::new();
    let mut verified_times = Vec::new();
    for (i, ((request, receipt), calls)) in requests.iter().zip(receipts).zip(by_read).enumerate() {
        let elapsed = receipt.elapsed_ns;
        let wire = calls
            .iter()
            .filter_map(|a| a.last)
            .map(|s| s.caller_wire.total_wire_bytes())
            .sum::<u64>();
        if receipt.seq != i as u64
            || !manifest.windows.is_read_eligible(request.at_ns)
            || calls.first().map(|a| a.start_ns) != Some(request.at_ns)
            || elapsed > deadline
            || receipt.wire_bytes != wire
            || calls
                .iter()
                .any(|a| a.end_ns.is_none_or(|end| end > request.at_ns + elapsed))
        {
            return Err("unmatched read receipt, time or charge".into());
        }
        let cohort = manifest.hosts.honest_hosts[request.reader_host]
            .cohort
            .as_deref()
            .ok_or("missing reader cohort")?;
        let group = cohorts.entry(cohort).or_default();
        group.eligible += 1;
        group.wire += wire;
        for call in &calls {
            group.calls += 1;
            group.retries += u64::from(call.retry_of.is_some());
            group.failed_calls += u64::from(call.outcome != Outcome::Ok);
            // The outer host deadline can drop the transport future first.
            if matches!(
                call.outcome,
                Outcome::Error(
                    TransportError::TimedOut
                        | TransportError::Cancelled
                        | TransportError::Unreachable
                )
            ) && call
                .last
                .is_some_and(|s| s.caller_wire.tx_bytes > 0 && s.caller_wire.rx_bytes == 0)
            {
                group.non_responses += 1;
            }
        }
        let outcome = if receipt.verified {
            verified_times.push(elapsed);
            group.completed += 1;
            if elapsed > SERVICE_TARGET {
                group.late_verified += 1;
                "late_verified"
            } else {
                "verified"
            }
        } else if elapsed == deadline {
            group.deadlines += 1;
            "deadline"
        } else if calls.iter().all(|a| {
            matches!(
                a.outcome,
                Outcome::Error(TransportError::Unreachable | TransportError::NotFound)
            )
        }) {
            group.unavailable += 1;
            "unavailable"
        } else {
            "failed"
        };
        outcomes.push(object([
            ("seq", count(i)),
            ("elapsed_ns", Json::uint(elapsed)),
            ("outcome", Json::string(outcome)),
            ("wire_bytes", Json::uint(wire)),
        ]));
    }
    verified_times.sort_unstable();
    if !cohorts.keys().copied().eq(COHORTS)
        || verified_times != opening.ttfp_samples_ns
        || verified_times.len() as u64 != opening.verified_complete_reads
        || cohorts.values().map(|c| c.wire).sum::<u64>() != opening.total_honest_read_wire_bytes
    {
        return Err("incomplete cohort or opening-speed observations".into());
    }
    let latency = |value, censored| {
        object([
            (
                "ns",
                if censored {
                    Json::Null
                } else {
                    Json::opt_uint(value)
                },
            ),
            ("censored", Json::Bool(censored)),
            (
                "reason",
                if censored {
                    Json::string("insufficient_completions")
                } else {
                    Json::Null
                },
            ),
        ])
    };
    Ok(object([
        ("eligible", Json::uint(opening.eligible_read_attempts)),
        ("completed", Json::uint(opening.verified_complete_reads)),
        (
            "read_success_rate",
            fraction(
                opening.verified_complete_reads,
                opening.eligible_read_attempts,
            ),
        ),
        (
            "read_bandwidth_amplification",
            fraction(
                opening.total_honest_read_wire_bytes,
                opening.verified_useful_read_bytes,
            ),
        ),
        (
            "amplification_unavailable",
            if opening.verified_useful_read_bytes == 0 {
                Json::string("no_completed_remote_reads")
            } else {
                Json::Null
            },
        ),
        (
            "wire_bytes",
            Json::uint(opening.total_honest_read_wire_bytes),
        ),
        (
            "verified_useful_bytes",
            Json::uint(opening.verified_useful_read_bytes),
        ),
        ("corrupt_rejections", Json::uint(opening.corrupt_rejections)),
        (
            "ttfp_p50",
            latency(opening.ttfp_p50_ns, opening.ttfp_p50_censored),
        ),
        (
            "ttfp_p95",
            latency(opening.ttfp_p95_ns, opening.ttfp_p95_censored),
        ),
        (
            "ttfp_p99",
            latency(opening.ttfp_p99_ns, opening.ttfp_p99_censored),
        ),
        ("service_target_ns", Json::uint(SERVICE_TARGET)),
        ("read_timeout_ns", Json::uint(deadline)),
        (
            "cohorts",
            Json::Object(
                cohorts
                    .into_iter()
                    .map(|(name, group)| (name.into(), group.json()))
                    .collect(),
            ),
        ),
        ("outcomes", Json::Array(outcomes)),
    ]))
}

/// A bound meter means the simulated call acquired its outbound slot.
/// Immediate dial rejections count as attempts but occupy no interval.
/// Intersect half-open lifetimes with the window; at ties, close first.
fn occupancy(draw: &Draw, ledger: &Ledger, free_at_end: &[usize]) -> Result<Json, Error> {
    let start = draw.manifest.windows.t_warm_ns();
    let end = draw.manifest.windows.t_end_ns();
    let timeout = draw.manifest.hosts.request_timeout.as_nanos();
    let mut rows = Vec::new();
    for h in &draw.manifest.hosts.honest_hosts {
        let cap = h.max_concurrent_outbound.ok_or("unbounded caller")?;
        let mut boundaries = Vec::new();
        let mut longest = None;
        let mut occupied = 0;
        let mut pending = 0;
        for call in ledger
            .attempts
            .iter()
            .filter(|c| c.caller.as_u64() == h.index as u64 && c.last.is_some())
        {
            let finish = call.end_ns.unwrap_or(end);
            let duration = finish
                .checked_sub(call.start_ns)
                .ok_or("negative request duration")?;
            if duration > timeout {
                return Err("[INVARIANT_FAIL] outbound request exceeded timeout".into());
            }
            if finish <= start || call.start_ns > end {
                continue;
            }
            pending += usize::from(call.end_ns.is_none());
            longest = Some(duration.max(longest.unwrap_or(0)));
            let begin = call.start_ns.max(start);
            if begin < finish {
                boundaries.extend([(begin, true), (finish, false)]);
                occupied += finish - begin;
            }
        }
        boundaries.sort_unstable();
        let (mut live, mut peak) = (0usize, 0);
        for (_, open) in boundaries {
            if open {
                live += 1;
                peak = peak.max(live);
            } else {
                live = live.checked_sub(1).ok_or("unmatched request close")?;
            }
        }
        let free = free_at_end
            .get(h.index)
            .ok_or("missing permit observation")?;
        if live != 0 || peak > cap || pending + free != cap {
            return Err("[INVARIANT_FAIL] invalid outbound occupancy".into());
        }
        rows.push(object([
            ("host", count(h.index)),
            ("slots", count(cap)),
            ("peak_occupied", count(peak)),
            ("occupied_slot_ns", Json::uint(occupied)),
            ("max_observed_hold_ns", Json::opt_uint(longest)),
            ("censored_at_end", count(pending)),
        ]));
    }
    Ok(object([
        ("request_timeout_ns", Json::uint(timeout)),
        ("outbound", Json::Array(rows)),
    ]))
}

fn ratio(pair: RatioPairU128) -> Json {
    Json::Array(vec![
        Json::uint128(pair.numerator),
        Json::uint128(pair.denominator),
    ])
}

fn fraction(n: u64, d: u64) -> Json {
    if d == 0 {
        Json::Null
    } else {
        Json::Array(vec![Json::uint(n), Json::uint(d)])
    }
}

pub(super) fn observations(
    draw: &Draw,
    mut capture: Capture,
    run: &SeedRunResult,
) -> Result<Json, Error> {
    if !run.safety.all_passed() || run.seed != draw.seed || run.trace_events == 0 {
        return Err("[INVARIANT_FAIL] unsafe or mismatched service run".into());
    }
    let ledger = capture.traffic.ledger();
    Report::checked(&ledger, run)?;
    let bill = capture.load.take().ok_or("missing sender bill")?;
    let measurement = bill.json();
    let loads = bill.into_loads();
    let manifest = &draw.manifest;
    let roster = &manifest.hosts.honest_hosts;
    if loads.len() != roster.len() + manifest.hostile_peers.len()
        || !loads
            .iter()
            .enumerate()
            .filter(|(_, h)| h.slot.honest)
            .map(|(i, h)| (i, Some(h.slot.cohort.as_str()), h.slot.budget_bytes))
            .eq(roster
                .iter()
                .map(|h| (h.index, h.cohort.as_deref(), h.storage_budget_bytes)))
    {
        return Err("sender roster disagrees with frozen inputs".into());
    }
    let actors = manifest.hostile_peers.iter().enumerate().map(|(i, actor)| {
        object([
            ("slot", count(roster.len() + i)),
            (
                "fault",
                Json::string(actor.behavior.to_fault_action().tag()),
            ),
            (
                "seeded_objects",
                Json::Bool(actor.behavior.needs_seeded_objects()),
            ),
        ])
    });
    let durability = run.durability.as_ref().ok_or("missing durability")?;
    let hosting = run.hosting_cost.as_ref().ok_or("missing hosting cost")?;
    let edits = run.edit_cost.as_ref().ok_or("missing edit cost")?;
    let ([wave], [departure]) = (
        run.stage2.departures.as_slice(),
        manifest.departures.as_slice(),
    ) else {
        return Err("expected one departure".into());
    };
    let ([edit], [scheduled]) = (run.stage2.edits.as_slice(), manifest.edits.as_slice()) else {
        return Err("expected one edit".into());
    };
    let HostSelectionSpec::Explicit(departed) = &departure.selection else {
        return Err("expected fixed departing stores".into());
    };
    if wave.t_depart_ns != departure.at_ns
        || wave.repair_horizon_ns != departure.repair_horizon_ns
        || !wave
            .departed_hosts
            .iter()
            .copied()
            .eq(departed.iter().map(|&i| i as u64))
        || edit.scheduled_at_ns != scheduled.at_ns
        || edit.editor_host != scheduled.editor_host as u64
        || !matches!(scheduled.target, EditTargetSpec::LeafIndex(i) if edit.mutated_leaf_indices == [i])
        || edit.committed
            && (edit.t_edit_ns != Some(scheduled.at_ns)
                || edit.deadline_ns != Some(scheduled.at_ns + scheduled.convergence_deadline_ns))
    {
        return Err("observed lifecycle or edition schedule changed".into());
    }
    let final_min = capture
        .service
        .final_min_copies
        .ok_or("missing final inventory")?;
    let windows = manifest.windows;
    let safety = &run.safety;
    Ok(object([
        ("trace_fingerprint", Json::string(&run.trace_fingerprint)),
        ("trace_events", Json::uint(run.trace_events)),
        ("non_honest_actors", Json::Array(actors.collect())),
        ("opening_speed", reads(draw, &capture, &ledger, run)?),
        (
            "durability",
            object([
                ("departure_ns", Json::uint(wave.t_depart_ns)),
                ("deadline_ns", Json::uint(wave.deadline_ns)),
                ("pre_depart_bytes", Json::uint(durability.pre_depart_bytes)),
                ("lost_bytes", Json::uint(durability.lost_bytes)),
                (
                    "data_loss_fraction",
                    fraction(durability.lost_bytes, durability.pre_depart_bytes),
                ),
                (
                    "recovery_scope",
                    Json::string(durability.recovery_scope.as_str()),
                ),
                ("k_target", Json::uint(durability.effective_k_target)),
                (
                    "recovery_completed",
                    Json::Bool(durability.recovery_completed),
                ),
                (
                    "recovery_time_ns",
                    Json::opt_uint(durability.recovery_time_ns),
                ),
                (
                    "time_below_k2_ns",
                    Json::opt_uint(durability.time_below_k2_ns),
                ),
                (
                    "unrestored_objects_at_deadline",
                    Json::uint(durability.unrestored_objects_at_deadline),
                ),
                ("min_verified_copies_at_end", Json::uint(final_min)),
                (
                    "restored_only_after_deadline",
                    Json::Bool(
                        !durability.recovery_completed
                            && final_min >= durability.effective_k_target,
                    ),
                ),
            ]),
        ),
        (
            "hosting_cost",
            object([
                (
                    "storage_gb_per_useful_gb",
                    ratio(hosting.storage_ratio_pair()),
                ),
                (
                    "traffic_gb_per_useful_gb",
                    ratio(hosting.traffic_ratio_pair()),
                ),
                ("egress_bytes", Json::uint(hosting.window_egress_bytes)),
                ("ingress_bytes", Json::uint(hosting.window_ingress_bytes)),
                (
                    "repair_wire_bytes",
                    Json::uint(hosting.repair_window_total_wire_bytes),
                ),
                (
                    "daily_rate_applicable",
                    Json::Bool(hosting.steady_state_daily_rate_applicable),
                ),
            ]),
        ),
        (
            "edit_cost",
            object([
                ("deadline_ns", Json::opt_uint(edit.deadline_ns)),
                ("scheduled", Json::uint(edits.scheduled_edit_count)),
                ("committed", Json::uint(edits.committed_edit_count)),
                ("converged", Json::uint(edits.converged_edit_count)),
                (
                    "per_edit",
                    Json::Array(edits.per_edit.iter().map(|e| e.to_json()).collect()),
                ),
            ]),
        ),
        ("fairness", fairness::paired_scores(&loads)?),
        ("sender_bill", measurement),
        (
            "transport_attempts_including_warmup",
            Attempt::counts(&ledger.attempts),
        ),
        (
            "occupancy",
            occupancy(draw, &ledger, &capture.service.free_at_end)?,
        ),
        (
            "connectivity",
            capture
                .service
                .isolation(&loads, windows.t_warm_ns(), windows.t_end_ns())?,
        ),
        (
            "safety",
            object([
                (
                    "corrupt_accepted_count",
                    Json::uint(safety.corrupt_accepted_count),
                ),
                (
                    "pinned_eviction_count",
                    Json::uint(safety.pinned_eviction_count),
                ),
                (
                    "storage_budget_violations",
                    Json::uint(safety.storage_budget_violations),
                ),
            ]),
        ),
    ]))
}
