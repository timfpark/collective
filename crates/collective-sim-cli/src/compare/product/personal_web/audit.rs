//! Reconstruct the schedule and every denominator without running hosts.
//! A reachable path is an audit of a receipt, never a substitute for one.

use collective_runtime::InstantNs;
use collective_sim::HostState;

use super::*;
use crate::compare::json_helpers::{
    require_array, require_field, require_object, require_sha256_hex, require_str, require_u64,
};
use crate::filesystem::corpus::homes::{Cut, DEADLINE, Fixture, LOSS_NS, REREAD, SLEEP, WAKE};
use crate::hosting::personal_web::workload::{LAPTOP, SERVER};
use crate::stage2::fairness::{Load, Slot, Window};

fn field<'a>(data: &'a Json, key: &str) -> Result<&'a Json, Error> {
    Ok(require_field(require_object(data, ID)?, key, ID)?)
}

fn number(data: &Json, key: &str) -> Result<u64, Error> {
    Ok(require_u64(require_object(data, ID)?, key, ID)?)
}

fn loads(
    fixture: &Fixture,
    arm: Arm,
    links: &LinkProfileConfig,
    rows: &[Json],
) -> Result<Vec<Load>, Error> {
    if rows.len() != arm.disks {
        return Err(GAP.into());
    }
    let mut result = Vec::new();
    let at = InstantNs::from_nanos;
    for (i, row) in rows.iter().enumerate() {
        let cohort = DEVICES[i].cohort(&links.name);
        let (link, mode) = links.resolve_cohort(Some(cohort), None)?;
        let bps = link.access_link().uplink_bps;
        let departed = arm.lost & (1 << i) != 0;
        let until = if departed { LOSS_NS } else { CUT };
        let online = if i == LAPTOP {
            vec![at(0)..at(SLEEP), at(WAKE)..at(until)]
        } else {
            vec![at(0)..at(until)]
        };
        let activity = fairness::checked_activity(require_object(row, ID)?, 0, CUT, bps, online)?;
        let (final_bytes, pinned_count) = fixture.storage(arm, Cut::Repaired, i);
        let peak = final_bytes.max(fixture.storage(arm, Cut::Synced, i).0);
        if activity.peak_durable_bytes != peak || activity.peak_live_bytes != peak {
            return Err(format!("{GAP}: peak storage on disk {i}").into());
        }
        let load = Load {
            slot: Slot {
                cohort: cohort.into(),
                participating: true,
                honest: true,
                inbound: link.accepts_direct_inbound(mode) || link.accepts_tor_inbound(mode),
                uplink_bps: bps,
                budget_bytes: fixture.budget(i),
            },
            measured: Window::measure(&activity, bps, at(0), at(CUT))?,
            activity,
            ingress_bytes: number(row, "ingress_bytes")?,
            end_state: if departed {
                HostState::Departed
            } else {
                HostState::Running
            },
            pinned_count,
            pinned_evictions: 0,
        };
        if &load.json(i as u64) != row {
            return Err(format!("{GAP}: capacity, pin or sender bill on disk {i}").into());
        }
        result.push(load);
    }
    Ok(result)
}

struct Bill {
    loads: Vec<Load>,
    wire: [(u64, u64); N],
}

struct Charge {
    end: u64,
    requests: u64,
    bytes: u64,
    shares: Json,
}

impl Bill {
    fn charge(
        &mut self,
        row: &Json,
        caller: usize,
        start: u64,
        expected: u64,
    ) -> Result<Charge, Error> {
        let end = number(row, "end_ns")?;
        let requests = number(row, "requests")?;
        let failed = number(row, "failed_requests")?;
        let pairs = require_array(field(row, "tx_rx_by_disk")?, ID)?;
        if require_object(row, ID)?.len() != 6
            || number(row, "caller")? != caller as u64
            || number(row, "start_ns")? != start
            || end < start
            || end > CUT
            || pairs.len() != self.loads.len()
            || requests > 128
            || requests.checked_sub(failed) != Some(expected)
        {
            return Err(format!("{GAP}: request counts or window at {start}").into());
        }
        let mut bytes = 0u64;
        let mut received = 0u64;
        let mut caller_bytes = 0;
        let mut windows = Vec::new();
        for (i, (pair, load)) in pairs.iter().zip(&self.loads).enumerate() {
            let [tx, rx] = require_array(pair, ID)? else {
                return Err(GAP.into());
            };
            let tx = tx.as_u64().ok_or(GAP)?;
            let rx = rx.as_u64().ok_or(GAP)?;
            let window = (start < end)
                .then(|| {
                    Window::measure(
                        &load.activity,
                        load.slot.uplink_bps,
                        InstantNs::from_nanos(start),
                        InstantNs::from_nanos(end),
                    )
                })
                .transpose()?;
            if tx != window.as_ref().map_or(0, |w| w.egress_bytes) {
                return Err(format!("{GAP}: disk {i} upload at {start}").into());
            }
            windows.push(window.filter(|w| w.online_ns != 0 && load.exclusion().is_none()));
            if i == caller {
                caller_bytes = tx.checked_add(rx).ok_or(GAP)?;
            }
            bytes = bytes.checked_add(tx).ok_or(GAP)?;
            received = received.checked_add(rx).ok_or(GAP)?;
            self.wire[i].0 = self.wire[i].0.checked_add(tx).ok_or(GAP)?;
            self.wire[i].1 = self.wire[i].1.checked_add(rx).ok_or(GAP)?;
        }
        if bytes != received
            || bytes != caller_bytes
            || expected > 0 && bytes == 0
            || requests == 0 && (bytes != 0 || start != end)
        {
            return Err(format!("{GAP}: unreconciled wire at {start}").into());
        }
        let shares = if bytes == 0 {
            Json::Null
        } else {
            let contributors = fairness::Contributors::new(windows.iter().flatten())?;
            let mut values = Vec::new();
            for window in windows {
                let share = window
                    .map(|w| contributors.share(&w))
                    .transpose()?
                    .flatten();
                values.push(share.map_or(Json::Null, |p| pair(p.numerator, p.denominator)));
            }
            Json::Array(values)
        };
        Ok(Charge {
            end,
            requests,
            bytes,
            shares,
        })
    }

    fn finish(mut self) -> Result<(fairness::Scores, Json), Error> {
        for (i, load) in self.loads.iter_mut().enumerate() {
            if (load.measured.egress_bytes, load.ingress_bytes) != self.wire[i] {
                return Err(format!("{GAP}: missing charge on disk {i}").into());
            }
            // Rank by home *after* normalizing across the entire community.
            // The original physical link cohort stays in the source bill.
            load.slot.cohort = HOMES[DEVICES[i].home].into();
        }
        fairness::Scores::compute(&self.loads)
    }
}

pub(super) fn check(
    fixture: &Fixture,
    arm: Arm,
    links: &LinkProfileConfig,
    seed: u64,
    raw: &Json,
    join: &Json,
) -> Result<(Run, Json), Error> {
    let data = require_object(raw, ID)?;
    let reads = require_array(field(raw, "reads")?, ID)?;
    if data.len() != 11
        || number(raw, "seed")? != seed
        || require_str(data, "arm", ID)? != arm.name
        || require_str(data, "profile", ID)? != links.name
        || require_str(data, "corpus_sha256", ID)? != fixture.workload
        || field(raw, "budget_control")? != &fixture.budget_example(arm)
        || reads.len() != fixture.attempts()
    {
        return Err(GAP.into());
    }
    let trace = require_sha256_hex(data, "trace_fingerprint", ID)?;
    let mut bill = Bill {
        loads: loads(
            fixture,
            arm,
            links,
            require_array(field(raw, "per_host")?, ID)?,
        )?,
        wire: [(0, 0); N],
    };
    let sync = bill.charge(
        field(raw, "sync")?,
        arm.backup,
        WAKE,
        fixture.missing_for_copy(arm, false),
    )?;
    let mut timeline = vec![
        fixture.snapshot(arm, Cut::Initial, 0)?,
        fixture.snapshot(arm, Cut::Sleeping, SLEEP)?,
        fixture.snapshot(arm, Cut::Edited, WAKE)?,
        fixture.snapshot(arm, Cut::Synced, sync.end)?,
        fixture.snapshot(arm, Cut::Lost, LOSS_NS)?,
    ];
    let repair = field(raw, "repair")?;
    let transfer = if arm.home_loss() {
        if !repair.is_null() {
            return Err(GAP.into());
        }
        None
    } else {
        let transfer = bill.charge(repair, SERVER, LOSS_NS, fixture.missing_for_copy(arm, true))?;
        if transfer.end > REREAD {
            return Err(GAP.into());
        }
        timeline.push(fixture.snapshot(arm, Cut::Repaired, transfer.end)?);
        Some(transfer)
    };
    let restored = transfer.as_ref().map(|t| t.end);
    if field(raw, "timeline")? != &Json::Array(timeline) {
        return Err(format!("{GAP}: wrong replica or loss boundary").into());
    }
    let mut next = [WAKE, sync.end, REREAD];
    let mut times = Vec::new();
    let (mut verified, mut proven_absent, mut requests) = (0, 0, 0);
    let (mut file_wire, mut remote_useful) = (0u64, 0);
    let mut openings = Vec::new();
    for (i, read) in reads.iter().enumerate() {
        let access = fixture.access(arm, links, i)?;
        let phase = fixture.phase(i);
        let stamp = next[phase];
        let charge = bill.charge(field(read, "wire")?, access.caller, stamp, access.remote)?;
        if require_object(read, ID)?.len() != 6
            || field(read, "key")? != &access.key
            || field(read, "outcome")?.as_str() != Some(access.result)
            || field(read, "answer")? != &access.answer
            || number(read, "lookups")? != access.lookups as u64
            || number(read, "local_hits")? != access.local_hits
            || charge.end > [WAKE, LOSS_NS, CUT][phase]
            || (phase == 0 || access.lookups as u64 == access.local_hits) && charge.requests != 0
            || phase != 0 && access.result == "unavailable" && charge.requests == 0
        {
            return Err(format!("{GAP}: receipt {i}").into());
        }
        next[phase] = charge.end;
        requests += charge.requests;
        let elapsed = charge.end - stamp;
        let success = access.result == "verified";
        let timed = success && access.remote > 0;
        verified += u64::from(success);
        proven_absent += u64::from(access.result == "proven_absent");
        if let Some(length) = access.file_bytes {
            file_wire = file_wire.checked_add(charge.bytes).ok_or(GAP)?;
            if timed {
                times.push(elapsed);
                remote_useful += length;
            }
        }
        openings.push(object([
            ("read", Json::uint(i as u64)),
            ("verified_open_ns", Json::opt_uint(timed.then_some(elapsed))),
            ("wire_bytes", Json::uint(charge.bytes)),
            ("capacity_adjusted_share_by_disk", charge.shares),
            (
                "amplification",
                access
                    .file_bytes
                    .filter(|_| timed)
                    .map_or(Json::Null, |n| pair(charge.bytes, n)),
            ),
            (
                "reason",
                if timed {
                    Json::Null
                } else if success {
                    Json::string("local_only")
                } else {
                    Json::string(access.result)
                },
            ),
        ]));
    }
    let on_time = restored.is_some_and(|t| t <= DEADLINE);
    let (scores, diagnostics) = bill.finish()?;
    let report = object([
        ("placement", fixture.placement(arm)?),
        ("openings", Json::Array(openings)),
        (
            "unavailable",
            Json::uint(reads.len() as u64 - proven_absent - verified),
        ),
        ("timed_successes", Json::uint(times.len() as u64)),
        ("proven_absent", Json::uint(proven_absent)),
        ("sync_share_by_disk", sync.shares),
        (
            "repair_share_by_disk",
            transfer.map_or(Json::Null, |t| t.shares),
        ),
        ("load_by_home", diagnostics),
        (
            "blog_recovery",
            object([
                ("lost", disk_names(arm.lost)),
                ("met_deadline", Json::Bool(on_time)),
                ("restored_ns", Json::opt_uint(restored.filter(|_| on_time))),
                (
                    "late_restored_ns",
                    Json::opt_uint(restored.filter(|_| !on_time)),
                ),
                ("observed_ns", Json::uint(restored.unwrap_or(CUT) - LOSS_NS)),
                ("censored", Json::Bool(restored.is_none())),
                (
                    "reason",
                    if arm.home_loss() {
                        Json::string("missing_home")
                    } else if !on_time {
                        Json::string("late")
                    } else {
                        Json::Null
                    },
                ),
            ]),
        ),
    ]);
    Ok((
        Run {
            hash: digest(&Json::Array(vec![join.clone(), raw.clone()]))?,
            trace,
            verified,
            times,
            proven_absent,
            requests,
            file_wire,
            remote_useful,
            on_time,
            scores,
        },
        report,
    ))
}
