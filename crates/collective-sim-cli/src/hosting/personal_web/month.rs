//! Exact capacity arithmetic, not an execution of the whole-graph protocol.
//! Reserve the peak retained payload jointly. Sleep keeps the reservation;
//! loss removes it. Never install a hypothetical replacement from the solver.

use std::collections::BTreeMap;

use collective_sim::Simulator;
use sha2::{Digest, Sha256};

use crate::config::LinkProfileConfig;

use super::accounting::{Accounting, REJECTION, Service};
use super::coverage::{Coverage, domains};
use super::workload::*;
use super::{Error, Json, object};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Placement {
    Feasible([Disks; C]),
    Infeasible {
        reason: &'static str,
        collection: Option<usize>,
    },
}

impl Placement {
    fn json(self) -> Json {
        match self {
            Self::Feasible(slots) => object([
                ("feasible", Json::Bool(true)),
                ("assignment", by_collection(|c| disk_names(slots[c]))),
            ]),
            Self::Infeasible { reason, collection } => object([
                ("feasible", Json::Bool(false)),
                ("assignment", Json::Null),
                ("reason", Json::string(reason)),
                (
                    "collection",
                    collection.map_or(Json::Null, |i| Json::string(COLLECTIONS[i].name)),
                ),
            ]),
        }
    }
}

/// At most C(5, k)^5 = 100,000 combinations before pruning. Reserve
/// indivisible collections, not bytes pooled across different disks.
pub(crate) fn placement(
    peak: [u64; C],
    capacity: [u64; N],
    k: u32,
    lost: Disks,
) -> Result<Placement, Error> {
    if !TARGETS.contains(&k) {
        return Err("invalid personal web copy objective".into());
    }
    if domains(!lost) < HOMES.len() as u32 {
        return Ok(Placement::Infeasible {
            reason: "missing_home",
            collection: None,
        });
    }
    let mut choices: [Vec<Disks>; C] = Default::default();
    for (c, spec) in COLLECTIONS.iter().enumerate() {
        let pin = (1 << spec.pin) & !lost;
        for mask in 1..(1u8 << N) {
            if mask.count_ones() == k
                && mask & lost == 0
                && mask & pin == pin
                && domains(mask) == HOMES.len() as u32
                && (0..N).all(|i| mask & (1 << i) == 0 || capacity[i] >= peak[c])
            {
                choices[c].push(mask);
            }
        }
        if choices[c].is_empty() {
            return Ok(Placement::Infeasible {
                reason: if pin != 0 && capacity[spec.pin] < peak[c] {
                    "pin_capacity"
                } else {
                    "insufficient_device_capacity"
                },
                collection: Some(c),
            });
        }
    }
    fn fit(
        c: usize,
        choices: &[Vec<Disks>; C],
        peak: &[u64; C],
        spare: [u64; N],
        result: &mut [Disks; C],
    ) -> bool {
        if c == C {
            return true;
        }
        'candidate: for &mask in &choices[c] {
            let mut next = spare;
            for (i, space) in next.iter_mut().enumerate() {
                if mask & (1 << i) != 0 {
                    let Some(rest) = space.checked_sub(peak[c]) else {
                        continue 'candidate;
                    };
                    *space = rest;
                }
            }
            result[c] = mask;
            if fit(c + 1, choices, peak, next, result) {
                return true;
            }
        }
        false
    }
    let mut assignment = [0; C];
    Ok(if fit(0, &choices, &peak, capacity, &mut assignment) {
        Placement::Feasible(assignment)
    } else {
        Placement::Infeasible {
            reason: "insufficient_joint_capacity",
            collection: None,
        }
    })
}

pub(crate) struct Inventory {
    pub accounting: Accounting,
    pub coverage: Coverage,
    pub schedule_sha256: String,
    pub offered: [u64; C],
    pub no_route: [u64; C],
}

pub(crate) struct Month {
    pub initial: Placement,
    pub remaining: Option<Placement>,
    pub inventory: Option<Inventory>,
}

impl Month {
    pub(super) fn json(&self) -> Json {
        let inventory = self.inventory.as_ref().map_or(Json::Null, |m| {
            let demand = |offered, no_route| {
                object([
                    ("offered", Json::uint(offered)),
                    ("no_accessible_copy", Json::uint(no_route)),
                ])
            };
            object([
                ("schedule_sha256", Json::string(&m.schedule_sha256)),
                ("coverage", m.coverage.json()),
                ("accounting", m.accounting.json()),
                (
                    "demand",
                    object([
                        (
                            "collections",
                            by_collection(|c| demand(m.offered[c], m.no_route[c])),
                        ),
                        (
                            "aggregate",
                            demand(m.offered.iter().sum(), m.no_route.iter().sum()),
                        ),
                    ]),
                ),
            ])
        });
        object([
            ("status", Json::string("exact")),
            ("scope", Json::string("scheduled_payload_only")),
            ("initial_placement", self.initial.json()),
            (
                "post_loss_feasibility",
                self.remaining.map_or(Json::Null, Placement::json),
            ),
            ("inventory", inventory),
            ("whole_graph_projection", Json::Null),
        ])
    }
}

/// Reachability from an always-on Sam reader is only a possible route.
/// The separate small and sparse trials actually request and verify bytes.
pub(super) fn routes(profile: &LinkProfileConfig) -> Result<Disks, Error> {
    let link = |i: usize| profile.resolve_cohort(Some(DEVICES[i].cohort(&profile.name)), None);
    let (caller, _) = link(LAPTOP)?;
    let mut routes = 0;
    for i in 0..N {
        let (network, inbound) = link(i)?;
        if (caller.can_dial_direct() && network.accepts_direct_inbound(inbound))
            || (caller.can_dial_tor() && network.accepts_tor_inbound(inbound))
        {
            routes |= 1 << i;
        }
    }
    Ok(routes)
}

pub(crate) struct Interval {
    pub start_minute: u64,
    pub end_minute: u64,
    pub awake: Disks,
    pub lost: Disks,
}

impl Window {
    /// Driver-only schedule, cut before changes and demand. Never expose a
    /// future loss or return to a host making a placement decision.
    pub(crate) fn intervals(self, seed: u64) -> Vec<Interval> {
        let mut cuts = BTreeMap::<u64, Vec<(usize, bool)>>::new();
        for day in 0..DAYS as u64 {
            cuts.entry(day * DAY).or_default();
            cuts.entry(demand_minute(day)).or_default();
        }
        let rng = Simulator::with_seed(seed)
            .scenario_rng()
            .derive_scope("personal-web-v1");
        for (i, d) in DEVICES.iter().enumerate() {
            let away = match i {
                LAPTOP => Some(TRAVEL),
                PARTNER_A if self.partner_offline => Some(PARTNER_AWAY),
                _ => None,
            };
            for (at, awake) in d.routine.power_changes(d.name, &rng, END, away) {
                cuts.entry(at).or_default().push((i, awake));
            }
        }

        let mut result = Vec::with_capacity(cuts.len());
        let mut awake = (1 << N) - 1;
        while let Some((minute, changes)) = cuts.pop_first() {
            let end = cuts.first_key_value().map_or(END, |(&t, _)| t);
            for (i, up) in changes {
                if up {
                    awake |= 1 << i;
                } else {
                    awake &= !(1 << i);
                }
            }
            let lost = if minute >= LOSS { self.lost } else { 0 };
            result.push(Interval {
                start_minute: minute,
                end_minute: end,
                awake: awake & !lost,
                lost,
            });
        }
        result
    }
}

impl Workload {
    pub(crate) fn month(
        &self,
        seed: u64,
        profile: &LinkProfileConfig,
        k: u32,
        window: Window,
    ) -> Result<Month, Error> {
        let peak = self.payloads[DAYS - 1].map(|p| p.retained_bytes);
        let capacity = DEVICES.map(|d| d.capacity_bytes);
        let initial = placement(peak, capacity, k, 0)?;
        let Placement::Feasible(assigned) = initial else {
            return Ok(Month {
                initial,
                remaining: None,
                inventory: None,
            });
        };
        let remaining = (window.lost != 0)
            .then(|| placement(peak, capacity, k, window.lost))
            .transpose()?;
        let mut accounting = Accounting::new(capacity, Service::Unsupported(REJECTION));
        for (c, spec) in COLLECTIONS.iter().enumerate() {
            for i in 0..N {
                if assigned[c] & (1 << i) != 0 {
                    accounting.hold(i, c, spec.initial_bytes, i == spec.pin)?;
                }
            }
        }
        let mut coverage = Coverage::new(k, 0);
        let mut offered = [0; C];
        let mut no_route = [0; C];
        let routes = routes(profile)?;
        let mut schedule = Sha256::new();
        let mut departed = 0;
        for interval in window.intervals(seed) {
            let minute = interval.start_minute;
            let day = (minute / DAY) as usize;
            let awake = interval.awake;
            for i in 0..N {
                if interval.lost & !departed & (1 << i) != 0 {
                    accounting.lose(i)?;
                }
            }
            departed = interval.lost;
            schedule.update(minute.to_le_bytes());
            schedule.update([awake, departed]);
            let mut held = [0; C];
            for (c, spec) in COLLECTIONS.iter().enumerate() {
                let required = self.payloads[day][c].retained_bytes;
                for i in 0..N {
                    // An offline slot still costs space, but does not cover
                    // a newer edition until its next idealized awake cut.
                    if assigned[c] & awake & (1 << i) != 0 {
                        accounting.hold(i, c, required, i == spec.pin)?;
                    }
                    if accounting.devices[i].collections[c].used_bytes == required {
                        held[c] |= 1 << i;
                    }
                }
                if minute == demand_minute(day as u64) {
                    let reads = self.days[day][c].reads;
                    offered[c] += reads;
                    if held[c] & awake & routes == 0 {
                        no_route[c] += reads;
                    }
                }
            }
            let end_ns = interval.end_minute * MINUTE_NS;
            coverage.integrate(end_ns, held, awake & routes)?;
            accounting.advance(end_ns)?;
        }
        accounting.reconcile()?;
        Ok(Month {
            initial,
            remaining,
            inventory: Some(Inventory {
                accounting,
                coverage,
                offered,
                no_route,
                schedule_sha256: format!("{:x}", schedule.finalize()),
            }),
        })
    }
}
