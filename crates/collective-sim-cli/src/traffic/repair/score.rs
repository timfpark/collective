//! Scorer only. Use the last preceding inventory, not the final state of
//! the decision's tick. Only a new verified holder after staging earns a
//! flush. Sleep changes accessibility, never the start of a residence.

use std::collections::{BTreeMap, BTreeSet};

use super::{Bill, HostId, Intent, Ledger, Moment, Outcome, Pull, RunError, SeedRunResult, Work};
use crate::stage2::{SeedStage2Telemetry, replicas, storage};
use collective_object::Cid;

#[derive(Clone, Copy)]
struct Residence {
    since: Moment,
    pinned: bool,
    sleeping: bool,
    isolated: bool,
}

type Holders = BTreeMap<HostId, Residence>;
type History = BTreeMap<Moment, Holders>;

fn history(report: &replicas::Report, cid: &Cid) -> History {
    let mut history = History::new();
    let mut current = Holders::new();
    for (&(at, host, ref key), holding) in &report.changes {
        if key != cid {
            continue;
        }
        if let Some(h) = holding {
            let since = current.get(&host).map_or(at, |copy| copy.since);
            current.insert(
                host,
                Residence {
                    since,
                    pinned: h.pinned,
                    sleeping: h.sleeping,
                    isolated: h.isolated,
                },
            );
        } else {
            current.remove(&host);
        }
        history.insert(at, current.clone());
    }
    history
}

fn available<'a>(
    report: &'a replicas::Report,
    holders: &'a Holders,
) -> impl Iterator<Item = HostId> + 'a {
    holders.iter().filter_map(|(&id, copy)| {
        (!copy.sleeping && !copy.isolated && report.sites[&id].dialable).then_some(id)
    })
}

/// A clock exists even if the reconciler never gets as far as a probe.
/// Keep the actual publication or loss and look for a replacement through
/// the end of the run, *not* just while the inclusive horizon is open.
pub(super) struct Opportunity {
    pub cid: Cid,
    pub trigger: &'static str,
    pub start: Moment,
    pub deadline: Option<u64>,
    pub missing: usize,
    pub possible_ns: Option<u64>,
    pub in_flight: usize,
    pub first_start_ns: Option<u64>,
    pub first_flush_ns: Option<u64>,
    pub restored: Option<Moment>,
    pub no_source: bool,
}

impl Opportunity {
    pub fn missed(&self) -> bool {
        self.possible_ns.is_some()
            && self
                .deadline
                .is_some_and(|d| self.restored.is_none_or(|at| at.0 > d))
    }

    pub fn delay_ns(&self) -> Option<u64> {
        Some(self.first_start_ns?.saturating_sub(self.possible_ns?))
    }

    pub fn status(&self) -> &'static str {
        if self.no_source {
            "no_source"
        } else if self.missed() {
            "missed"
        } else if self
            .deadline
            .is_none_or(|d| self.restored.is_none_or(|at| at.0 > d))
        {
            "unresolved"
        } else if self.delay_ns().is_some_and(|d| d > 0) {
            "delayed"
        } else {
            "restored"
        }
    }
}

fn opportunities(
    stage: &SeedStage2Telemetry,
    replicas: &replicas::Report,
    cid: &Cid,
    history: &History,
) -> Result<Vec<Opportunity>, RunError> {
    let k = stage.replication.k_target;
    let mut out = Vec::new();
    let mut previous = None;
    for (&at, holders) in history {
        let before = previous.replace(holders);
        if holders.len() >= k || before.is_some_and(|h| h.len() <= holders.len()) {
            continue;
        }
        let (trigger, deadline) = if let Some(old) = before {
            // The observer can notice a missing or corrupt disk without
            // knowing when it failed. Never invent a fresh repair horizon.
            let wave = stage.departures.iter().find(|d| {
                d.t_depart_ns == at.0
                    && old.keys().any(|id| {
                        !holders.contains_key(id) && d.departed_hosts.contains(&id.as_u64())
                    })
            });
            match wave {
                Some(wave) => ("departure", Some(wave.deadline_ns)),
                None => ("unexplained_loss", None),
            }
        } else if at.0 == 0 {
            (
                "initial_placement",
                Some(stage.replication.warmup_convergence_deadline_ns),
            )
        } else {
            let deadline = stage
                .edits
                .iter()
                .find(|e| e.t_edit_ns == Some(at.0))
                .and_then(|e| e.deadline_ns)
                .ok_or_else(|| RunError::new("missing publication deadline"))?;
            ("incremental_edit", Some(deadline))
        };
        let mut first_flush_ns = None;
        let mut restored = None;
        for (&when, state) in history.range(at..) {
            if when != at && state.values().any(|h| h.since == when) {
                first_flush_ns.get_or_insert(when.0);
            }
            if state.len() >= k {
                restored = Some(when);
                break;
            }
        }
        // A route and enough headroom at a sampled boundary are an
        // opportunity, not a guarantee that a transfer would finish.
        let possible_ns = replicas
            .spare
            .range(
                at..=(
                    deadline.unwrap_or(stage.storage_timeline.t_end_ns),
                    usize::MAX,
                ),
            )
            .take_while(|(t, _)| restored.is_none_or(|end| **t < end))
            .find_map(|(&t, spare)| {
                let (_, state) = history.range(..=t).next_back()?;
                let source = available(replicas, state).next().is_some();
                let sink = spare
                    .iter()
                    .any(|(id, bytes)| !state.contains_key(id) && *bytes >= replicas.sizes[cid]);
                (source && sink).then_some(t.0)
            });
        out.push(Opportunity {
            cid: cid.clone(),
            trigger,
            start: at,
            deadline,
            missing: k - holders.len(),
            possible_ns,
            in_flight: 0,
            first_start_ns: None,
            first_flush_ns,
            restored,
            no_source: holders.is_empty() && first_flush_ns.is_none(),
        });
    }
    Ok(out)
}

/// A missing positive claim can coincide with several conditions. Assign
/// one observation per unseen durable holder; these are not fault verdicts.
fn unseen_holders(
    p: &Pull,
    holders: &Holders,
    replicas: &replicas::Report,
    ledger: &Ledger,
) -> BTreeMap<&'static str, usize> {
    let mut unseen = BTreeMap::new();
    if let Some(observation) = &p.observed {
        for (&id, copy) in holders {
            let probe = observation
                .probes
                .iter()
                .find(|c| c.peer == id)
                .map(|c| &ledger.attempts[c.id]);
            let reason = match probe {
                Some(a) if a.outcome == Outcome::Ok => continue,
                Some(a) if a.end_ns.is_some_and(|end| end < copy.since.0) => "flushed_after_probe",
                Some(_) if copy.sleeping => "sleeping",
                Some(_) if copy.isolated => "partitioned",
                Some(_) if !replicas.sites[&id].dialable => "outbound_only",
                Some(a) if a.outcome.failed() => "failed_probe",
                _ => "unresolved",
            };
            *unseen.entry(reason).or_default() += 1;
        }
    }
    unseen
}

pub(super) struct Assessment {
    pub class: &'static str,
    pub copies: usize,
    pub independent: usize,
    pub accessible: usize,
    pub sleeping: usize,
    pub unseen: BTreeMap<&'static str, usize>,
    pub returns: Vec<(HostId, u64)>,
    pub opportunity: Option<usize>,
    pub overlap: bool,
    pub overlap_with: Option<usize>,
    pub excess: bool,
    pub adds_availability: bool,
    pub pinned: bool,
    pub last_path: bool,
    pub flush: Option<Moment>,
    pub cancelled_ns: Option<u64>,
    pub unresolved: bool,
    pub surplus: [u128; 2],
    /// Measured surplus with the target still accessible on at least two
    /// sites without the extra copies. For a sleeper, start only on return.
    pub discretionary: u128,
    pub cost: Bill,
    pub wasted: Bill,
    pub wasted_calls: usize,
    pub corrupt: usize,
    pub redundant: bool,
    end: Moment,
}

impl Assessment {
    fn new(
        p: &Pull,
        k: usize,
        history: &History,
        replicas: &replicas::Report,
        stage: &SeedStage2Telemetry,
        ledger: &Ledger,
    ) -> Result<Self, RunError> {
        let (_, holders) = history
            .range(..p.decision)
            .next_back()
            .ok_or_else(|| RunError::new("pull precedes its publication"))?;
        let class = match p.intent {
            Intent::InspectLinksOnly => "inspection",
            Intent::StoreVolunteered => "volunteered",
            Intent::RepairCorruptInPlace => "local_corruption",
            Intent::StoreUnderReplicated if holders.len() < k => "true_deficit",
            Intent::StoreUnderReplicated => "apparent_deficit",
        };
        let mut returns = Vec::new();
        for (&id, h) in holders.iter().filter(|(_, h)| h.sleeping) {
            if let Some((t, _)) = history.range(p.decision..).find(|(_, state)| {
                state
                    .get(&id)
                    .is_some_and(|copy| !copy.sleeping && copy.since == h.since)
            }) {
                returns.push((id, t.0));
            }
        }
        let routes: BTreeSet<_> = available(replicas, holders)
            .map(|id| replicas.sites[&id].domain())
            .collect();
        let claims: BTreeSet<_> = p
            .observed
            .iter()
            .flat_map(|o| &o.probes)
            .filter(|c| ledger.attempts[c.id].outcome == Outcome::Ok)
            .filter_map(|c| replicas.sites.get(&c.peer).map(|site| site.domain()))
            .collect();
        let last_path = p.intent == Intent::StoreUnderReplicated
            && (claims.len() <= 1
                || routes.len() <= 1
                || p.observed.as_ref().is_none_or(|o| o.complete <= 1));
        let flush = p.staged.and_then(|staged| {
            history
                .range(staged..)
                .find_map(|(&at, state)| state.get(&p.host).filter(|h| h.since == at).map(|_| at))
        });
        let excess = flush.is_some_and(|at| history[&at].len() > k);
        let adds_availability = flush.is_some_and(|at| {
            replicas.sites[&p.host].dialable && available(replicas, &history[&at]).count() <= k
        });
        let pinned = flush.is_some_and(|at| history[&at][&p.host].pinned);
        let finished = flush
            .or(p.stopped.map(|s| s.0))
            .or_else(|| p.verified.filter(|_| p.intent == Intent::InspectLinksOnly));
        let cancelled = match p.stopped {
            Some((at, super::Signal::Superseded)) => Some(at),
            _ => replicas
                .departed
                .get(&p.host)
                .copied()
                .filter(|at| finished.is_none() && *at > p.decision),
        };
        let end = finished
            .or(cancelled)
            .unwrap_or((stage.storage_timeline.t_end_ns, usize::MAX));
        let unseen = unseen_holders(p, holders, replicas, ledger);
        let unresolved = (finished.is_none() && cancelled.is_none())
            || unseen.contains_key("unresolved")
            || matches!(p.stopped, Some((_, super::Signal::Unavailable))) && !holders.is_empty();
        Ok(Self {
            class,
            copies: holders.len(),
            independent: holders
                .keys()
                .map(|id| replicas.sites[id].domain())
                .collect::<BTreeSet<_>>()
                .len(),
            accessible: available(replicas, holders).count(),
            sleeping: holders.values().filter(|h| h.sleeping).count(),
            unseen,
            returns,
            opportunity: None,
            overlap: false,
            overlap_with: None,
            excess,
            adds_availability,
            pinned,
            last_path,
            flush,
            cancelled_ns: cancelled.map(|at| at.0),
            unresolved,
            surplus: [0; 2],
            discretionary: 0,
            cost: Bill::default(),
            wasted: Bill::default(),
            wasted_calls: 0,
            corrupt: 0,
            redundant: false,
            end,
        })
    }

    /// A conservative subset of the bill. Do not call inventory waste,
    /// double-count a corrupt fallback or use a subsequent wake as evidence.
    fn charge(&mut self, p: &Pull, ledger: &Ledger, work: &Work, k: usize) {
        self.redundant = p.intent == Intent::StoreUnderReplicated
            && self.excess
            && !self.pinned
            && !self.adds_availability
            && !self.unresolved
            && !self.last_path
            && (self.overlap || self.accessible >= k);
        for call in p.calls() {
            let a = &ledger.attempts[call.id];
            let bill = work.bills[call.id];
            self.cost.add(bill);
            let corrupt = a.outcome == Outcome::IntegrityMismatch;
            self.corrupt += usize::from(corrupt);
            if corrupt
                || (a.op == super::OP_GET_OBJECT
                    && (self.cancelled_ns.is_some()
                        || (self.redundant && a.outcome == Outcome::Ok)))
            {
                self.wasted_calls += 1;
                self.wasted.add(bill);
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Exposure {
    pub durable: u128,
    pub objects: u128,
    pub deficit: u128,
    pub surplus: u128,
    pub other_surplus: u128,
}

pub(super) struct Score {
    pub rows: Vec<Assessment>,
    pub opportunities: Vec<Opportunity>,
    pub exposure: [Exposure; 2],
}

impl Score {
    pub fn checked(
        result: &SeedRunResult,
        ledger: &Ledger,
        work: &Work,
        replicas: &replicas::Report,
        storage: &storage::Report,
    ) -> Result<Self, RunError> {
        let stage = &result.stage2;
        let k = stage.replication.k_target;
        let warm = stage.storage_timeline.t_warm_ns;
        let end = stage.storage_timeline.t_end_ns;
        let windows = [(0, warm), (warm, end)];
        let mut exposure = [Exposure::default(), Exposure::default()];
        let mut rows = BTreeMap::<usize, Assessment>::new();
        let mut gaps = Vec::new();
        // One contiguous requirement per CID. Retirement removes the
        // inventory from HE-03; that last transition is not a disk loss.
        let mut until = BTreeMap::new();
        for (&(at, ref cid), &required) in &replicas.requirements {
            if required {
                if until.insert(cid, None).is_some() {
                    return Err(RunError::new("reactivated repair requirement"));
                }
            } else if let Some(last @ None) = until.get_mut(cid) {
                *last = Some(at);
            } else {
                return Err(RunError::new("unmatched repair retirement"));
            }
        }
        for ((_, cid), required) in &replicas.requirements {
            if !required {
                continue;
            }
            let retirement = until[cid];
            let mut history = history(replicas, cid);
            if let Some(at) = retirement {
                history.remove(&at);
            }
            let stop_ns = retirement.map_or(end, |at| at.0);
            let first = gaps.len();
            let opportunities = opportunities(stage, replicas, cid, &history)?;
            if retirement.is_some() && opportunities.iter().any(|g| g.restored.is_none()) {
                return Err(RunError::new("open repair gap at retirement"));
            }
            gaps.extend(opportunities);
            let mut credited = BTreeMap::new();
            let mut pending = Vec::<usize>::new();
            for (i, p) in work.pulls.iter().enumerate().filter(|(_, p)| &p.cid == cid) {
                if retirement.is_some_and(|at| p.decision >= at) {
                    return Err(RunError::new("pull after retirement"));
                }
                let mut row = Assessment::new(p, k, &history, replicas, stage, ledger)?;
                if retirement.is_some_and(|at| row.end >= at) {
                    return Err(RunError::new("unsettled pull at retirement"));
                }
                if let Some(at) = row.flush
                    && credited.insert((at, p.host), i).is_some()
                {
                    return Err(RunError::new("duplicate credit for one flushed replica"));
                }
                if p.intent != Intent::InspectLinksOnly {
                    for (offset, gap) in gaps[first..].iter_mut().enumerate() {
                        if p.decision < gap.start && gap.start < row.end {
                            gap.in_flight += 1;
                        } else if gap.start <= p.decision
                            && gap.restored.is_none_or(|at| p.decision < at)
                        {
                            gap.first_start_ns.get_or_insert(p.decision.0);
                            row.opportunity.get_or_insert(first + offset);
                        }
                    }
                }
                if p.intent == Intent::StoreUnderReplicated && row.copies < k {
                    pending.retain(|n| {
                        rows[n].end > p.decision && rows[n].opportunity == row.opportunity
                    });
                    // Several disks may legitimately be missing. Count an
                    // extra launch only after all open slots are contested.
                    if pending.len() >= k - row.copies {
                        row.overlap = true;
                        row.overlap_with = pending.first().copied();
                        for n in &pending {
                            rows.get_mut(n).expect("pending pull").overlap = true;
                        }
                    }
                    pending.push(i);
                }
                rows.insert(i, row);
            }

            // Attribute each excess residence once. Re-rank when a disk
            // leaves: yesterday's extra copy can be needed today.
            let bytes = u128::from(replicas.sizes[cid]);
            let mut points = history.iter().peekable();
            while let Some((&at, state)) = points.next() {
                let next = points.peek().map_or(stop_ns, |(t, _)| t.0);
                let mut copies: Vec<_> = state.iter().collect();
                copies.sort_by_key(|(id, h)| {
                    let rank = if h.pinned {
                        0
                    } else if replicas.sites[id].volunteer {
                        2
                    } else {
                        1
                    };
                    (rank, h.since, **id)
                });
                let protected = copies.len() > k
                    && copies[..k]
                        .iter()
                        .all(|(id, h)| !h.sleeping && !h.isolated && replicas.sites[id].dialable)
                    && copies[..k].iter().any(|(id, _)| {
                        replicas.sites[id].domain() != replicas.sites[copies[0].0].domain()
                    });
                for (w, (start, stop)) in windows.into_iter().enumerate() {
                    let dt = next.min(stop).saturating_sub(at.0.max(start));
                    let weight = bytes * u128::from(dt);
                    let e = &mut exposure[w];
                    e.objects += state.len() as u128 * weight;
                    e.deficit += k.saturating_sub(state.len()) as u128 * weight;
                    for (id, h) in copies.iter().skip(k) {
                        e.surplus += weight;
                        if let Some(i) = credited.get(&(h.since, **id)) {
                            let row = rows.get_mut(i).expect("credited pull");
                            row.surplus[w] += weight;
                            if w == 1
                                && protected
                                && !h.pinned
                                && !replicas.sites[id].volunteer
                                && row.returns.iter().all(|(_, wake)| *wake <= at.0)
                            {
                                row.discretionary += weight;
                            }
                        } else {
                            e.other_surplus += weight;
                        }
                    }
                }
            }
        }
        let storage = storage.checked_windows(result)?;
        for (w, (start, stop)) in windows.into_iter().enumerate() {
            let e = &mut exposure[w];
            e.durable = storage[w].1;
            if e.objects != storage[w].0
                || (e.deficit, e.surplus) != replicas.actual_byte_ns(start, stop, k)
                || e.surplus != e.other_surplus + rows.values().map(|r| r.surplus[w]).sum::<u128>()
            {
                return Err(RunError::new(
                    "repair residences do not reconcile with storage and replicas",
                ));
            }
        }
        if rows.len() != work.pulls.len() {
            return Err(RunError::new("repair of an unknown object"));
        }
        let mut charged = Bill::default();
        for (&i, row) in &mut rows {
            row.charge(&work.pulls[i], ledger, work, k);
            charged.add(row.cost);
        }
        if charged != work.attributed {
            return Err(RunError::new("missing charge in scored repairs"));
        }
        Ok(Self {
            rows: rows.into_values().collect(),
            opportunities: gaps,
            exposure,
        })
    }
}
