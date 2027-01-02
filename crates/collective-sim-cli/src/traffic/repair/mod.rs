//! Local evidence for the opt-in whole-DAG repair diagnostic. Record only
//! what the serialized reconciler did and which unscoped RPCs it started.
//! Join to the replica history in `score` after the simulator has stopped.

pub(crate) mod absence;
pub(crate) mod breakdown;
pub(crate) mod coordination;
pub(crate) mod inventory;
mod report;
mod score;
pub(crate) mod sensitivity;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use collective_host::{
    FetchStoreIntent as Intent, HasObjectResponse, ReplicationEvent as Signal, ReplicationObserver,
};
use collective_object::Cid;
use collective_runtime::Clock;
use collective_sim::{HostId, SimClock};
use collective_transport::PeerId;

use super::{Ledger, MAX_ATTEMPTS, OP_GET_OBJECT, OP_HAS_OBJECT, Outcome, Probe};
use crate::compare::ParsedScorecardReport;
use crate::config::{LinkProfileConfig, LoadedLinkProfile, ScenarioManifest};
use crate::runner::{
    Experiment, Isolation, RepairCapture, RunError, run_single_seed, run_single_seed_inner,
};
use crate::scorecard::SeedRunResult;
use crate::stage2::{WireByteSplit, is_control_plane_op, replicas, replicas::Moment, storage};
use crate::suite::{SuiteInputs, SuiteTier};

pub(crate) use report::execute;

const SCENARIO: &str = "stage2-edits-and-departures";

fn development_inputs(seeds: &[u64]) -> Result<SuiteInputs, sensitivity::Error> {
    let mut inputs = crate::experiment::locked_dag_inputs(
        SuiteTier::Smoke,
        &[SCENARIO.to_owned()],
        Some(seeds),
        1,
    )?;
    let dual = LoadedLinkProfile::from_path(Path::new("scenarios/profiles/dual.json"))?;
    let full =
        ParsedScorecardReport::from_path(Path::new("scorecard/baselines/full.json"), "locked")?;
    if dual.config.name != "dual"
        || full
            .provenance
            .link_profiles_sha256
            .as_ref()
            .and_then(|p| p.get("dual"))
            != Some(&dual.sha256)
    {
        return Err("mixed profile differs from locked Full input".into());
    }
    inputs.profiles.push(dual);
    Ok(inputs)
}

struct Replay {
    result: SeedRunResult,
    ledger: Ledger,
    replicas: replicas::Report,
    storage: storage::Report,
    work: Work,
    score: score::Score,
}

/// Keep one observation only after an ordinary, fresh simulator agrees on
/// the trace, scores, safety and all Stage 2 telemetry for this exact input.
fn replay(
    manifest: &ScenarioManifest,
    profile: &LinkProfileConfig,
    seed: u64,
) -> Result<Replay, RunError> {
    replay_under(manifest, profile, seed, None, None)
}

fn replay_under(
    manifest: &ScenarioManifest,
    profile: &LinkProfileConfig,
    seed: u64,
    isolation: Option<Isolation>,
    diagnostic: Option<&absence::Diagnostic>,
) -> Result<Replay, RunError> {
    replay_trial(manifest, profile, seed, isolation, diagnostic, None, None)
}

fn replay_trial(
    manifest: &ScenarioManifest,
    profile: &LinkProfileConfig,
    seed: u64,
    isolation: Option<Isolation>,
    diagnostic: Option<&absence::Diagnostic>,
    race: Option<&coordination::Race>,
    catalog: Option<&inventory::Catalog>,
) -> Result<Replay, RunError> {
    let probe = Probe::for_repairs();
    let mut replicas = replicas::Report::default();
    let mut storage = storage::Report::default();
    let result = run_single_seed_inner(
        manifest,
        profile,
        seed,
        None,
        Some(Experiment::Repairs {
            capture: Some(RepairCapture {
                traffic: &probe,
                replicas: &mut replicas,
                storage: &mut storage,
            }),
            isolation,
            diagnostic,
            race,
            catalog,
        }),
        #[cfg(test)]
        false,
    )?;
    let fresh = diagnostic.map(absence::Diagnostic::fresh);
    let rerun = race.map(coordination::Race::fresh);
    let unmetered =
        if isolation.is_none() && diagnostic.is_none() && race.is_none() && catalog.is_none() {
            run_single_seed(manifest, profile, seed)?
        } else {
            run_single_seed_inner(
                manifest,
                profile,
                seed,
                None,
                Some(Experiment::Repairs {
                    capture: None,
                    isolation,
                    diagnostic: fresh.as_ref(),
                    race: rerun.as_ref(),
                    catalog,
                }),
                #[cfg(test)]
                false,
            )?
        };
    if !result.safety.all_passed()
        || result != unmetered
        || diagnostic.map(absence::Diagnostic::audit).transpose()?
            != fresh.as_ref().map(absence::Diagnostic::audit).transpose()?
        || race.map(coordination::Race::audit).transpose()?
            != rerun.as_ref().map(coordination::Race::audit).transpose()?
    {
        return Err(RunError::new(format!(
            "{}/{}/{seed}: unsafe run or repair observation changed replay",
            manifest.name, profile.name
        )));
    }
    let ledger = std::mem::take(&mut *probe.ledger());
    let work = Work::checked(&ledger, &result)?;
    let score = score::Score::checked(&result, &ledger, &work, &replicas, &storage)?;
    Ok(Replay {
        result,
        ledger,
        replicas,
        storage,
        work,
        score,
    })
}

enum Event {
    Local(HostId, u64, Cid, Cid, Signal),
    Call(usize, PeerId, Cid),
    // A consumed page answer, or the reason for a point fallback. Only
    // physical transport calls appear on the interface bill.
    Batch(HostId, PeerId, Cid, inventory::Answer),
    Boundary,
}

#[derive(Default)]
pub(super) struct Log {
    events: Vec<Event>,
    overflow: bool,
}

impl Log {
    fn record(&mut self, event: Event) {
        if self.events.len() == MAX_ATTEMPTS {
            self.overflow = true;
        } else {
            self.events.push(event);
        }
    }

    pub(super) fn call(&mut self, id: usize, peer: &PeerId, cid: &Cid) {
        self.record(Event::Call(id, peer.clone(), cid.clone()));
    }
}

impl Probe {
    fn for_repairs() -> Self {
        let probe = Self::default();
        probe.ledger().repairs = Some(Log::default());
        probe
    }

    pub(crate) fn replication_sink(
        &self,
        host: HostId,
        clock: SimClock,
    ) -> Option<Box<ReplicationObserver>> {
        self.ledger().repairs.as_ref()?;
        let probe = self.clone();
        Some(Box::new(move |root, cid, signal| {
            let mut ledger = probe.ledger();
            if ledger.network.is_none()
                && let Some(log) = &mut ledger.repairs
            {
                log.record(Event::Local(
                    host,
                    clock.now().as_nanos(),
                    root.clone(),
                    cid.clone(),
                    signal,
                ));
            }
        }))
    }

    /// Order a storage sample against local events at the same virtual
    /// nanosecond. No inventory, sleep schedule or future event enters the log.
    pub(crate) fn replica_boundary(&self) -> usize {
        let mut ledger = self.ledger();
        let Some(log) = &mut ledger.repairs else {
            return 0;
        };
        log.record(Event::Boundary);
        log.events.len()
    }
}

/// Honest interfaces, cut by the traffic observer rather than the start
/// time of a decision. A request may straddle warmup or several waves.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
struct Bill {
    warmup: WireByteSplit,
    measurement: WireByteSplit,
}

impl Bill {
    fn add(&mut self, other: Self) {
        self.warmup = self.warmup.saturating_add(other.warmup);
        self.measurement = self.measurement.saturating_add(other.measurement);
    }

    fn whole(self) -> WireByteSplit {
        self.warmup.saturating_add(self.measurement)
    }

    fn by_attempt(ledger: &Ledger, result: &SeedRunResult) -> Result<Vec<Self>, RunError> {
        super::report::Report::checked(ledger, result)?;
        let mut bills = vec![Self::default(); ledger.attempts.len()];
        let honest = &result.stage2.per_host_window_wire;
        for (window, charges) in &ledger.intervals {
            for charge in charges {
                let attempt = &ledger.attempts[charge.attempt];
                let route = attempt.last.expect("checked call identity");
                let bill = &mut bills[charge.attempt];
                let split = if window.measured {
                    &mut bill.measurement
                } else {
                    &mut bill.warmup
                };
                for (host, wire) in [
                    (route.caller, charge.caller),
                    (route.responder, charge.responder),
                ] {
                    if honest.contains_key(&host.as_u64()) {
                        if is_control_plane_op(&attempt.op) {
                            split.control_tx_bytes += wire.tx_bytes;
                            split.control_rx_bytes += wire.rx_bytes;
                        } else {
                            split.payload_tx_bytes += wire.tx_bytes;
                            split.payload_rx_bytes += wire.rx_bytes;
                        }
                    }
                }
            }
        }
        Ok(bills)
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Call {
    id: usize,
    peer: HostId,
}

#[derive(Debug, Default)]
struct Observation {
    start_ns: u64,
    at_ns: u64,
    present: usize,
    complete: usize,
    probes: Vec<Call>,
    batched: BTreeMap<HostId, (u64, HasObjectResponse)>,
}

impl Observation {
    fn replies<'a>(
        &'a self,
        ledger: &'a Ledger,
    ) -> impl Iterator<Item = (HostId, Outcome, Option<u64>)> + 'a {
        let direct = self.probes.iter().map(|p| {
            let attempt = &ledger.attempts[p.id];
            (p.peer, attempt.outcome, attempt.end_ns)
        });
        direct.chain(self.batched.iter().map(|(&peer, &(at, reply))| {
            let result = if reply.is_present() {
                Outcome::Ok
            } else {
                Outcome::Absent
            };
            (peer, result, Some(at))
        }))
    }
}

#[derive(Debug)]
struct Pull {
    root: Cid,
    cid: Cid,
    host: HostId,
    observed: Option<Observation>,
    decision: Moment,
    intent: Intent,
    transfers: Vec<Call>,
    verified: Option<Moment>,
    staged: Option<Moment>,
    stopped: Option<(Moment, Signal)>,
}

impl Pull {
    fn calls(&self) -> impl Iterator<Item = &Call> {
        self.observed
            .iter()
            .flat_map(|o| &o.probes)
            .chain(&self.transfers)
    }
}

impl Log {
    /// A new probe supersedes the previous one even for the same shared
    /// object. A skipped subtree's probes stay on the unassigned bill. All
    /// retries and fallback sources stay with the original pull.
    fn pulls(&self, ledger: &Ledger) -> Result<Vec<Pull>, RunError> {
        if self.overflow {
            return Err(RunError::new("repair event limit exceeded"));
        }
        let peers: BTreeMap<_, _> = ledger
            .network
            .as_ref()
            .ok_or_else(|| RunError::new("missing repair network"))?
            .per_host
            .keys()
            .map(|&id| (id.to_peer_id(), id))
            .collect();
        let mismatch = || RunError::new("repair event does not match the reconciler's calls");
        let mut probing = BTreeMap::<HostId, (&Cid, &Cid, Observation)>::new();
        let mut observed = BTreeMap::new();
        let mut active = BTreeMap::<HostId, usize>::new();
        let mut pulls = Vec::<Pull>::new();
        for (i, event) in self.events.iter().enumerate() {
            match event {
                Event::Boundary => {}
                Event::Batch(host, peer, cid, answer) => {
                    let (root, key, observation) = probing.get_mut(host).ok_or_else(mismatch)?;
                    let peer = *peers.get(peer).ok_or_else(mismatch)?;
                    if *root != cid || *key != cid {
                        return Err(mismatch());
                    }
                    if let Ok(reply) = answer
                        && observation.batched.insert(peer, *reply).is_some()
                    {
                        return Err(mismatch());
                    }
                }
                Event::Call(id, peer, cid) => {
                    let a = &ledger.attempts[*id];
                    let peer = *peers.get(peer).ok_or_else(mismatch)?;
                    if a.last.is_some_and(|s| s.responder != peer) {
                        return Err(mismatch());
                    }
                    let call = Call { id: *id, peer };
                    if a.op == OP_HAS_OBJECT {
                        let (_, key, observation) =
                            probing.get_mut(&a.caller).ok_or_else(mismatch)?;
                        if *key != cid || observation.batched.contains_key(&peer) {
                            return Err(mismatch());
                        }
                        observation.probes.push(call);
                    } else {
                        let pull = &mut pulls[*active.get(&a.caller).ok_or_else(mismatch)?];
                        if a.op != OP_GET_OBJECT || &pull.cid != cid {
                            return Err(mismatch());
                        }
                        pull.transfers.push(call);
                    }
                }
                Event::Local(host, ns, root, cid, signal) => {
                    let at = (*ns, i + 1);
                    match *signal {
                        Signal::Probing => {
                            observed.remove(host);
                            probing.insert(
                                *host,
                                (
                                    root,
                                    cid,
                                    Observation {
                                        start_ns: *ns,
                                        ..Observation::default()
                                    },
                                ),
                            );
                        }
                        Signal::Probed { present, complete } => {
                            let (r, key, mut evidence) =
                                probing.remove(host).ok_or_else(mismatch)?;
                            let claims = evidence
                                .replies(ledger)
                                .filter(|(_, outcome, _)| *outcome == Outcome::Ok)
                                .count();
                            if (r, key) != (root, cid) || present != claims || complete > present {
                                return Err(mismatch());
                            }
                            evidence.at_ns = *ns;
                            evidence.present = present;
                            evidence.complete = complete;
                            observed.insert(*host, (root, cid, evidence));
                        }
                        Signal::Pull(intent) => {
                            let evidence = observed.remove(host).and_then(|(r, key, evidence)| {
                                ((r, key) == (root, cid)).then_some(evidence)
                            });
                            if evidence.is_none()
                                && matches!(
                                    intent,
                                    Intent::StoreUnderReplicated | Intent::InspectLinksOnly
                                )
                            {
                                return Err(mismatch());
                            }
                            active.insert(*host, pulls.len());
                            pulls.push(Pull {
                                root: root.clone(),
                                cid: cid.clone(),
                                host: *host,
                                observed: evidence,
                                decision: at,
                                intent,
                                transfers: Vec::new(),
                                verified: None,
                                staged: None,
                                stopped: None,
                            });
                        }
                        status => {
                            let p = &mut pulls[*active.get(host).ok_or_else(mismatch)?];
                            if (&p.root, &p.cid) != (root, cid) {
                                return Err(mismatch());
                            }
                            match status {
                                Signal::Verified => p.verified = Some(at),
                                Signal::Staged => p.staged = Some(at),
                                _ => p.stopped = Some((at, status)),
                            }
                        }
                    }
                }
            }
        }
        Ok(pulls)
    }
}

struct Work {
    pulls: Vec<Pull>,
    bills: Vec<Bill>,
    attributed: Bill,
    other: Bill,
}

impl Work {
    fn checked(ledger: &Ledger, result: &SeedRunResult) -> Result<Self, RunError> {
        let bills = Bill::by_attempt(ledger, result)?;
        let pulls = ledger
            .repairs
            .as_ref()
            .ok_or_else(|| RunError::new("missing repair events"))?
            .pulls(ledger)?;
        let mut linked = BTreeSet::new();
        let mut attributed = Bill::default();
        for pull in &pulls {
            if let Some(verified) = pull.verified
                && !pull.transfers.last().is_some_and(|c| {
                    let a = &ledger.attempts[c.id];
                    a.outcome == Outcome::Ok && a.end_ns == Some(verified.0)
                })
            {
                return Err(RunError::new(
                    "verified pull missing its successful transfer",
                ));
            }
            for call in pull.calls() {
                if !linked.insert(call.id) {
                    return Err(RunError::new("double-charged repair call"));
                }
                attributed.add(bills[call.id]);
            }
        }
        let mut other = Bill::default();
        for (id, bill) in bills.iter().enumerate() {
            if !linked.contains(&id) {
                let a = &ledger.attempts[id];
                if a.background && a.op == OP_GET_OBJECT {
                    return Err(RunError::new("background transfer missing a pull"));
                }
                other.add(*bill);
            }
        }
        let mut total = attributed;
        total.add(other);
        if total.whole() != result.stage2.community_total_wire
            || total.measurement != result.stage2.community_window_wire
        {
            return Err(RunError::new("unreconciled repair traffic"));
        }
        Ok(Self {
            pulls,
            bills,
            attributed,
            other,
        })
    }
}
