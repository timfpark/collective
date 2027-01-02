//! Scorer-only view of the unmodified whole-DAG control. Keep one current
//! inventory, aggregate byte histograms at boundaries and sparse changes for
//! the synthetic audit. Never feed a placement, route or observation to a host.

mod report;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_object::Cid;
use collective_sim::{HostId, SimLocalStore, Simulator};
use collective_transport::PeerId;

use crate::config::ScenarioManifest;
use crate::runner::RunError;

use super::{
    ActiveEdition, Stage2Observer, Stage2ObserverState, evaluate_occurrence_survival,
    verified_durable_object,
};
use crate::stage2::placement::{
    HostDepartureCapacitySnapshot, MAX_PLACEMENT_SEARCH_NODES,
    compute_effective_departure_k_target_from_snapshots,
};

pub(crate) use report::{execute, hours};

/// The integrated experiment breaks same-tick ties in execution order.
/// The standalone timeline still coalesces all changes at one instant.
pub(crate) type Moment = (u64, usize);

pub(crate) const OBSERVER: HostId = HostId::new(1);
const MAX_BOUNDARIES: usize = 512;
const MAX_DIAGNOSTICS: usize = 4096;

/// A capture failure must fail the experiment, never a host flush or read.
pub(super) type Capture = Result<Box<Timeline>, RunError>;

impl Stage2ObserverState {
    pub(super) fn record_replicas(&mut self, at_ns: u64) {
        if let Some(Ok(timeline)) = &mut self.replicas
            && let Err(err) = timeline.sample(
                (
                    at_ns,
                    self.traffic.as_ref().map_or(0, |p| p.replica_boundary()),
                ),
                &self.editions,
                &self.honest_stores,
                &self.sleeping_hosts,
                &self.departed_hosts,
                self.isolated,
            )
        {
            self.replicas = Some(Err(err));
        }
    }
}

impl Stage2Observer {
    pub(crate) fn observe_replicas(&self, timeline: Timeline) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        state.replicas = Some(Ok(Box::new(timeline)));
    }

    pub(crate) fn verified_get(&self, at_ns: u64, peer: &PeerId, cid: Cid) {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        if let Some(Ok(timeline)) = &mut state.replicas
            && let Err(err) = timeline.verified_get(at_ns, peer, cid)
        {
            state.replicas = Some(Err(err));
        }
    }

    pub(crate) fn take_replica_report(&self) -> Result<Report, RunError> {
        let mut state = self.inner.lock().expect("stage2 observer lock poisoned");
        let capture = state.replicas.take().expect("replica observation enabled");
        Ok(capture?.report)
    }
}

pub(crate) struct Site {
    disk: HostId,
    participant: bool,
    pub(crate) dialable: bool,
    pub(crate) volunteer: bool,
}

impl Site {
    pub(crate) fn domain(&self) -> u64 {
        self.disk.as_u64() / 2
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Holding {
    reachable: bool,
    pub(crate) pinned: bool,
    pub(crate) sleeping: bool,
    pub(crate) isolated: bool,
}

type Holders = BTreeMap<HostId, Holding>;
type Inventory = BTreeMap<Cid, Holders>;
type Union = BTreeMap<Cid, Arc<[u8]>>;
// Each distinct required CID contributes its raw length to exactly one bin.
type Histogram = BTreeMap<usize, u64>;

#[derive(Default)]
pub(crate) struct Availability {
    pub(crate) complete_root_copies: u64,
    pub(crate) independent_root_copies: u64,
    pub(crate) roots_in_union: u64,
    paths_in_union: u64,
}

#[derive(Default)]
struct Sample {
    observer_running: bool,
    feasible_k: usize,
    required_cids: u64,
    required_bytes: u64,
    actual: Histogram,
    reachable: Histogram,
    domains: Histogram,
    pinned_bytes: u64,
    voluntary_bytes: u64,
    pinned_surplus: u64,
    voluntary_surplus: u64,
    required_roots: u64,
    required_paths: u64,
    durable: Availability,
    accessible: Availability,
}

impl Sample {
    fn count(&mut self, sites: &BTreeMap<HostId, Site>, holders: &Holders, bytes: u64, k: usize) {
        let mut disks = BTreeSet::new();
        let mut reachable = BTreeSet::new();
        let mut domains = BTreeSet::new();
        let mut pins = BTreeSet::new();
        let mut volunteers = BTreeSet::new();
        for (host, holding) in holders {
            let site = &sites[host];
            disks.insert(site.disk);
            domains.insert(site.domain());
            if holding.reachable {
                reachable.insert(site.disk);
            }
            if holding.pinned {
                pins.insert(site.disk);
            }
            if site.volunteer {
                volunteers.insert(site.disk);
            }
        }
        self.required_cids += 1;
        self.required_bytes += bytes;
        *self.actual.entry(disks.len()).or_default() += bytes;
        *self.reachable.entry(reachable.len()).or_default() += bytes;
        *self.domains.entry(domains.len()).or_default() += bytes;

        // Give target slots to mandatory pins first, automatic copies next,
        // explicit volunteers last. This attributes cost, not intent to delete.
        let voluntary = volunteers.difference(&pins).count();
        let excess = disks.len().saturating_sub(k);
        let pinned_excess = pins.len().saturating_sub(k);
        self.pinned_bytes += pins.len() as u64 * bytes;
        self.voluntary_bytes += voluntary as u64 * bytes;
        self.pinned_surplus += pinned_excess as u64 * bytes;
        self.voluntary_surplus += voluntary.min(excess - pinned_excess) as u64 * bytes;
    }
}

#[derive(Default)]
pub(crate) struct Report {
    pub(crate) sites: BTreeMap<HostId, Site>,
    pub(crate) sizes: BTreeMap<Cid, u64>,
    samples: BTreeMap<u64, Sample>,
    pub(crate) requirements: BTreeMap<(Moment, Cid), bool>,
    pub(crate) changes: BTreeMap<(Moment, HostId, Cid), Option<Holding>>,
    /// Awake contributors' free bytes at existing observation boundaries.
    pub(crate) spare: BTreeMap<Moment, BTreeMap<HostId, u64>>,
    pub(crate) departed: BTreeMap<HostId, Moment>,
    verified: Vec<(u64, HostId, Cid)>,
}

impl Report {
    pub(crate) fn roots(&self) -> impl Iterator<Item = (u64, &Availability, &Availability)> {
        self.samples
            .iter()
            .map(|(&ns, s)| (ns, &s.durable, &s.accessible))
    }

    fn check_bounds(&self) -> Result<(), RunError> {
        if self.samples.len() > MAX_BOUNDARIES
            || self.spare.len() > MAX_BOUNDARIES
            || self.requirements.len() + self.changes.len() + self.verified.len() > MAX_DIAGNOSTICS
        {
            return Err(RunError::new(
                "replica observation exceeded its capture limit",
            ));
        }
        Ok(())
    }
}

pub(crate) struct Timeline {
    target: usize,
    peers: BTreeMap<PeerId, HostId>,
    current: Inventory,
    report: Report,
}

/// A fixed set of physical stores, without the Stage 2 edition schedule,
/// adjacent-slot domains or placement solver. Keep the same sparse timeline
/// and capture limits. A role or a second route cannot add another disk.
#[derive(Default)]
pub(crate) struct DiskTimeline {
    current: Inventory,
    report: Report,
}

impl DiskTimeline {
    pub(crate) fn sample(
        &mut self,
        at: Moment,
        stores: &[SimLocalStore],
        sleeping: &BTreeSet<HostId>,
    ) -> Result<(), RunError> {
        let mut disks = BTreeSet::new();
        let mut next = Inventory::new();
        for store in stores {
            let disk = store.host_id();
            if !disks.insert(disk) {
                return Err(RunError::new("duplicate physical replica store"));
            }
            if store.is_destroyed() {
                continue;
            }
            let asleep = sleeping.contains(&disk);
            let pins = store.durable_pinned_cids();
            for cid in store.durable_object_cids() {
                if verified_durable_object(store, &cid).is_none() {
                    return Err(RunError::new("invalid flushed replica"));
                }
                let holding = Holding {
                    reachable: !asleep,
                    pinned: pins.contains(&cid),
                    sleeping: asleep,
                    isolated: false,
                };
                next.entry(cid).or_default().insert(disk, holding);
            }
        }
        self.report
            .record_changes(at, &self.current, &next, disks.iter().copied());
        self.current = next;
        self.report.check_bounds()
    }

    pub(crate) fn changes(&self) -> &BTreeMap<(Moment, HostId, Cid), Option<Holding>> {
        &self.report.changes
    }
}

impl Timeline {
    pub(crate) fn new(sim: &Simulator, manifest: &ScenarioManifest) -> Result<Self, RunError> {
        let mut report = Report::default();
        let mut peers = BTreeMap::new();
        let caller = sim.host_network_profile(OBSERVER)?;
        // This is static route eligibility. Apply outages at each sample.
        // Adjacent slots share a hypothetical site only in the domain score.
        for spec in &manifest.hosts.honest_hosts {
            let id = HostId::new(spec.index as u64);
            let link = sim.host_network_profile(id)?;
            let mode = sim.host_reachability_mode(id)?;
            let dialable = id == OBSERVER
                || (caller.can_dial_direct() && link.accepts_direct_inbound(mode))
                || (caller.can_dial_tor() && link.accepts_tor_inbound(mode));
            let participant = manifest
                .replication
                .as_ref()
                .filter(|rep| rep.enabled && rep.participating_hosts.contains(&spec.index));
            let volunteer = participant.is_some_and(|rep| {
                rep.volunteer_all_tracked_roots || rep.volunteer_hosts.contains(&spec.index)
            });
            peers.insert(sim.host_peer_id(id)?.clone(), id);
            report.sites.insert(
                id,
                Site {
                    disk: id,
                    participant: participant.is_some(),
                    dialable,
                    volunteer,
                },
            );
        }
        Ok(Self {
            target: manifest.effective_k_target(),
            peers,
            current: Inventory::new(),
            report,
        })
    }

    fn verified_get(&mut self, at_ns: u64, peer: &PeerId, cid: Cid) -> Result<(), RunError> {
        let host = self
            .peers
            .get(peer)
            .ok_or_else(|| RunError::new("unknown replica evidence source"))?;
        self.report.verified.push((at_ns, *host, cid));
        self.report.check_bounds()
    }

    fn sample(
        &mut self,
        at: Moment,
        editions: &[ActiveEdition],
        stores: &BTreeMap<HostId, SimLocalStore>,
        sleeping: &BTreeSet<HostId>,
        departed: &BTreeSet<HostId>,
        isolation: Option<HostId>,
    ) -> Result<(), RunError> {
        if editions.is_empty() {
            return Ok(()); // Publication flush precedes the initial fixture registration.
        }
        let mut sample = Sample {
            observer_running: !sleeping.contains(&OBSERVER) && !departed.contains(&OBSERVER),
            ..Sample::default()
        };
        let active: Vec<_> = editions
            .iter()
            .filter(|ed| !ed.retired)
            .map(|ed| {
                let mut members = ed.all_object_cids();
                // The visible crawl can stop at a missing ancestor after a loss.
                for leaf in &ed.leaf_entries {
                    members.extend(leaf.path_cids.iter().cloned());
                }
                (ed, members)
            })
            .collect();
        sample.required_roots = active.len() as u64;
        sample.required_paths = active
            .iter()
            .map(|(ed, _)| ed.leaf_entries.len() as u64)
            .sum();
        let required: BTreeSet<_> = active
            .iter()
            .flat_map(|(_, members)| members.iter().cloned())
            .collect();

        let mut inventory: Inventory = required
            .iter()
            .cloned()
            .map(|c| (c, Holders::new()))
            .collect();
        let mut durable = Union::new();
        let mut accessible = Union::new();
        let mut capacity = BTreeMap::new();
        let mut spare = BTreeMap::new();
        for (&host, store) in stores {
            if departed.contains(&host) {
                continue;
            }
            let site = &self.report.sites[&host];
            let snapshot = capacity
                .entry(site.disk)
                .or_insert_with(|| HostDepartureCapacitySnapshot::from_store(store));
            let asleep = sleeping.contains(&host);
            let isolated = isolation == Some(host);
            if at.1 != 0 && site.participant && !asleep && !isolated {
                spare.insert(host, store.usage_snapshot().available_bytes());
            }
            let reachable = sample.observer_running
                && !asleep
                && site.dialable
                && (host == OBSERVER || (!isolated && isolation != Some(OBSERVER)));
            for (cid, holders) in &mut inventory {
                let Some(raw) = verified_durable_object(store, cid) else {
                    continue;
                };
                holders.insert(
                    host,
                    Holding {
                        reachable,
                        pinned: snapshot.mandatory_cids.contains_key(cid),
                        sleeping: asleep,
                        isolated,
                    },
                );
                if reachable {
                    accessible
                        .entry(cid.clone())
                        .or_insert_with(|| Arc::clone(&raw));
                }
                durable.entry(cid.clone()).or_insert(raw);
            }
        }
        for (cid, holders) in &inventory {
            // Remember lengths, not payloads. All-lost objects still have weight.
            if let Some(raw) = durable.get(cid) {
                self.report.sizes.insert(cid.clone(), raw.len() as u64);
            }
            let size =
                self.report.sizes.get(cid).ok_or_else(|| {
                    RunError::new("required replica has no verified original length")
                })?;
            sample.count(&self.report.sites, holders, *size, self.target);
        }
        sample.feasible_k = compute_effective_departure_k_target_from_snapshots(
            self.target,
            &required,
            &capacity.into_values().collect::<Vec<_>>(),
            |cid| self.report.sizes.get(cid).copied(),
            MAX_PLACEMENT_SEARCH_NODES,
        )
        .map_err(|err| RunError::new(err.to_string()))?;
        sample.durable = self.availability(&active, &inventory, &durable, false);
        sample.accessible = self.availability(&active, &inventory, &accessible, true);

        if at.1 != 0 {
            self.report.spare.insert(at, spare);
            for &id in departed {
                self.report.departed.entry(id).or_insert(at);
            }
        }
        self.report
            .record_changes(at, &self.current, &inventory, stores.keys().copied());
        self.current = inventory;
        self.report.samples.insert(at.0, sample);
        self.report.check_bounds()
    }

    fn availability(
        &self,
        active: &[(&ActiveEdition, BTreeSet<Cid>)],
        inventory: &Inventory,
        union: &Union,
        reachable_only: bool,
    ) -> Availability {
        let mut result = Availability::default();
        for &(ed, ref members) in active {
            let paths = evaluate_occurrence_survival(std::slice::from_ref(ed), union);
            result.paths_in_union += paths.surviving_occurrences;
            if paths.lost_occurrences != 0 || !members.iter().all(|cid| union.contains_key(cid)) {
                continue;
            }
            result.roots_in_union += 1;
            let mut complete = BTreeSet::new();
            for (host, site) in &self.report.sites {
                if members.iter().all(|cid| {
                    inventory[cid]
                        .get(host)
                        .is_some_and(|holding| !reachable_only || holding.reachable)
                }) {
                    complete.insert(site.disk);
                }
            }
            result.complete_root_copies += complete.len() as u64;
            result.independent_root_copies += complete
                .iter()
                .map(|id| self.report.sites[id].domain())
                .collect::<BTreeSet<_>>()
                .len() as u64;
        }
        result
    }
}

impl Report {
    fn record_changes(
        &mut self,
        at: Moment,
        current: &Inventory,
        next: &Inventory,
        hosts: impl Iterator<Item = HostId> + Clone,
    ) {
        let removed = current.keys().filter(|cid| !next.contains_key(*cid));
        for cid in next.keys().chain(removed) {
            let old = current.get(cid);
            let new = next.get(cid);
            if old == new {
                continue;
            }
            if old.is_none() || new.is_none() {
                self.requirements.insert((at, cid.clone()), new.is_some());
            }
            for host in hosts.clone() {
                let before = old.and_then(|h| h.get(&host));
                let after = new.and_then(|h| h.get(&host));
                if before != after {
                    self.changes.insert((at, host, cid.clone()), after.copied());
                }
            }
        }
    }
}
