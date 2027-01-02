//! Serial reads and blind pulls. Charge both ends of every operation, then
//! reconcile with the independent physical uplink histories at the cutoff.

use std::sync::{Arc, Mutex};

use collective_fs::draft::reader::{ReadError as FsError, Reader};
use collective_host::{CachePolicy, Host, PeerClientError, ReadError};
use collective_runtime::InstantNs;
use collective_sim::{NetworkTelemetrySnapshot, SimLocalStore, Simulator};
use collective_storage::{LocalStore, LocalStoreError};
use collective_transport::TransportError;

use super::*;
use crate::filesystem::DRAFT;
use crate::filesystem::corpus::{DATA_SEED, combined, identity};
use crate::hosting::personal_web::bounded::id;
use crate::stage2::fairness::{Load, MAX_SPANS_PER_HOST, Slot, Window};
use crate::stage2::pinned_evictions;
use crate::stage2::replicas::DiskTimeline;

struct Trial<'a> {
    fixture: &'a Fixture,
    arm: Arm,
    links: &'a LinkProfileConfig,
    sim: Simulator,
    hosts: Vec<Arc<Host>>,
    stores: Vec<SimLocalStore>,
    slots: Vec<Slot>,
    timeline: DiskTimeline,
    snapshots: Vec<Json>,
    inventory: Inventory,
    reads: Vec<Json>,
}

#[derive(Default)]
struct Lookups {
    cids: Vec<Cid>,
    hits: u64,
}

impl<'a> Trial<'a> {
    fn new(
        fixture: &'a Fixture,
        arm: Arm,
        links: &'a LinkProfileConfig,
        seed: u64,
    ) -> Result<Self, Error> {
        let disks: Vec<_> = (0..arm.disks)
            .map(|i| {
                let cache = if i == SERVER || i == arm.backup {
                    CachePolicy::Opportunistic
                } else {
                    CachePolicy::Disabled
                };
                (fixture.budget(i), cache)
            })
            .collect();
        let (mut sim, hosts) = bounded::network(seed, links, &disks)?;
        let mut stores = Vec::new();
        let mut slots = Vec::new();
        for (i, host) in hosts.iter().enumerate() {
            // Static contacts, including eventual departures. No per-CID routes.
            host.set_known_peers(
                (0..arm.disks)
                    .filter(|&j| j != i)
                    .map(|j| id(j).to_peer_id()),
            );
            let store = sim.host_store(id(i))?;
            slots.push(Slot {
                cohort: DEVICES[i].cohort(&links.name).into(),
                honest: true,
                participating: true,
                inbound: sim.host_accepts_inbound(id(i))?,
                uplink_bps: sim.host_network_profile(id(i))?.access_link().uplink_bps,
                budget_bytes: store.budget_bytes(),
            });
            stores.push(store);
            sim.begin_host_activity(id(i), MAX_SPANS_PER_HOST)?;
        }
        Ok(Self {
            fixture,
            arm,
            links,
            sim,
            hosts,
            stores,
            slots,
            timeline: DiskTimeline::default(),
            snapshots: vec![],
            inventory: Inventory::default(),
            reads: vec![],
        })
    }

    fn save(&mut self, disk: usize, bytes: Objects, pins: BTreeSet<Cid>) -> Result<(), Error> {
        let store = self.stores[disk].clone();
        self.sim.block_on(async move {
            for (cid, raw) in bytes {
                store.put_object(&cid, raw).await?;
            }
            for pin in pins {
                store.pin_object(&pin).await?;
            }
            store.flush().await
        })??;
        Ok(())
    }

    fn place(&mut self) -> Result<(), Error> {
        let initial = self.fixture.inventory(self.arm, Cut::Initial);
        for i in 0..self.arm.disks {
            let bytes = initial
                .on(i)
                .map(|cid| (cid.clone(), self.fixture.objects[cid].clone()))
                .collect();
            self.save(i, bytes, initial.pinned(i))?;
        }
        let cid = self.fixture.questions[4].proof.last().ok_or(GAP)?.clone();
        let bytes = self.fixture.objects[&cid].clone();
        let disk = self.stores[LAPTOP].clone();
        let before = disk.usage_snapshot();
        let size = bytes.len() as u64;
        match self
            .sim
            .block_on(async move { disk.put_object(&cid, bytes).await })?
        {
            Err(LocalStoreError::CapacityExceeded {
                requested_bytes,
                available_bytes,
                budget_bytes,
            }) if requested_bytes == size
                && available_bytes == before.available_bytes()
                && budget_bytes == bounded::BUDGET
                && self.stores[LAPTOP].usage_snapshot() == before => {}
            Err(err) => return Err(err.into()),
            _ => return Err("[INVARIANT_FAIL] expected a rejected media retention request".into()),
        }
        self.capture(Cut::Initial)
    }

    fn correct(&mut self) -> Result<(), Error> {
        let store = &self.stores[LAPTOP];
        let bytes = store
            .durable_object_cids()
            .into_iter()
            .map(|cid| {
                let raw = store.get_durable_object(&cid).ok_or(GAP)?;
                Ok((cid, raw))
            })
            .collect::<Result<_, Error>>()?;
        let root = self.fixture.questions[0].graph.root.clone();
        let prior = combined::Edition::reopen_flat(Graph::reachable(Profile::Flat, root, bytes)?)?;
        let changed = ready(prior.edit(self.fixture.correction, DATA_SEED))?.graph;
        if identity::exact(&self.fixture.questions[1].graph, &changed)? != (true, true) {
            return Err("[INVARIANT_FAIL] offline edit differs from fresh publication".into());
        }
        self.save(
            LAPTOP,
            changed.objects,
            BTreeSet::from([changed.root.cid().clone()]),
        )?;
        self.capture(Cut::Edited)
    }

    fn capture(&mut self, cut: Cut) -> Result<(), Error> {
        let at = (self.sim.now().as_nanos(), self.snapshots.len());
        let mut sleeping = BTreeSet::new();
        for store in &self.stores {
            let disk = store.host_id();
            if self.sim.host_state(disk)?.is_sleeping() {
                sleeping.insert(disk);
            }
            if store.live_object_cids() != store.durable_object_cids() {
                return Err("[INVARIANT_FAIL] volatile objects at a replica cut".into());
            }
        }
        self.timeline.sample(at, &self.stores, &sleeping)?;
        // Apply actual sparse holder changes in execution order, including
        // wake and edit at the same virtual instant. No pin implies a child.
        for ((when, host, cid), holding) in self.timeline.changes() {
            if *when != at {
                continue;
            }
            let bit = 1 << host.as_u64();
            for (map, present) in [
                (&mut self.inventory.objects, holding.is_some()),
                (&mut self.inventory.pins, holding.is_some_and(|h| h.pinned)),
            ] {
                if present {
                    *map.entry(cid.clone()).or_default() |= bit;
                } else if let Some(mask) = map.get_mut(cid) {
                    *mask &= !bit;
                    if *mask == 0 {
                        map.remove(cid);
                    }
                }
            }
        }
        if self.inventory != self.fixture.inventory(self.arm, cut)
            || sleeping
                != if cut == Cut::Sleeping {
                    BTreeSet::from([id(LAPTOP)])
                } else {
                    BTreeSet::new()
                }
        {
            return Err("[INVARIANT_FAIL] wrong verified holdings at flush or loss".into());
        }
        self.snapshots
            .push(self.inventory.snapshot(self.fixture, self.arm, cut, at.0)?);
        Ok(())
    }

    fn charge(
        &self,
        caller: usize,
        start: u64,
        before: &NetworkTelemetrySnapshot,
    ) -> Result<Json, Error> {
        let after = self.sim.network_telemetry();
        let mut wire = Vec::new();
        for i in 0..self.arm.disks {
            let (a, b) = (&before.per_host[&id(i)], &after.per_host[&id(i)]);
            if i != caller && a.requests_sent != b.requests_sent {
                return Err("unexpected concurrent household request".into());
            }
            wire.push(Json::Array(vec![
                Json::uint(b.tx_bytes - a.tx_bytes),
                Json::uint(b.rx_bytes - a.rx_bytes),
            ]));
        }
        let (a, b) = (&before.per_host[&id(caller)], &after.per_host[&id(caller)]);
        Ok(object([
            ("start_ns", Json::uint(start)),
            ("end_ns", Json::uint(self.sim.now().as_nanos())),
            ("caller", Json::uint(caller as u64)),
            ("requests", Json::uint(b.requests_sent - a.requests_sent)),
            (
                "failed_requests",
                Json::uint(b.requests_failed - a.requests_failed),
            ),
            ("tx_rx_by_disk", Json::Array(wire)),
        ]))
    }

    fn copy(&mut self, repair: bool) -> Result<Json, Error> {
        let caller = if repair { SERVER } else { self.arm.backup };
        let start = self.sim.now().as_nanos();
        let before = self.sim.network_telemetry();
        let editions = if repair { 0..2 } else { 1..2 };
        for q in &self.fixture.questions[editions] {
            let host = self.hosts[caller].clone();
            let root = q.graph.root.cid().clone();
            let count = q.graph.objects.len();
            self.sim
                .block_on(async move { bounded::pull(&host, &root, 8, count).await })??;
        }
        self.capture(if repair { Cut::Repaired } else { Cut::Synced })?;
        self.charge(caller, start, &before)
    }

    fn reads(&mut self, phase: usize) -> Result<(), Error> {
        for q in &self.fixture.questions {
            let caller = self.arm.reader(phase, q);
            let host = self.hosts[caller].clone();
            let root = q.graph.root.clone();
            let path = q.request.path.clone();
            let op = q.request.op.clone();
            let start = self.sim.now().as_nanos();
            let before = self.sim.network_telemetry();
            let log = Arc::new(Mutex::new(Lookups::default()));
            let calls = log.clone();
            let result = self.sim.block_on(async move {
                let mut reader = Reader::new(root, DRAFT, async move |cid: &Cid| {
                    let fetched = if phase == 0 {
                        host.local_reader().fetch_object_bytes(cid).await
                    } else {
                        host.fetch_object_bytes(cid).await
                    };
                    let mut log = calls.lock().expect("lookup log poisoned");
                    log.cids.push(cid.clone());
                    let fetched = fetched?;
                    log.hits += fetched.telemetry.local_hits;
                    Ok::<_, ReadError>(fetched.raw_bytes)
                })?;
                flat::answer(&mut reader, Profile::Flat, &path, &op).await
            })?;
            let Lookups {
                cids: lookups,
                hits: local_hits,
            } = std::mem::take(&mut *log.lock().expect("lookup log poisoned"));
            let (outcome, answer) = match result {
                Ok(value) if value == q.request.expected => (
                    if value == Answer::Absent {
                        "proven_absent"
                    } else {
                        "verified"
                    },
                    value.json(),
                ),
                Ok(_) => return Err("[INVARIANT_FAIL] wrong answer for household citation".into()),
                Err(e) => match e.downcast_ref::<FsError<ReadError>>() {
                    Some(FsError::Fetch {
                        cid,
                        source:
                            ReadError::UnavailableLocally { .. }
                            | ReadError::FetchFailed {
                                last_error:
                                    PeerClientError::Transport(
                                        TransportError::NotFound | TransportError::Unreachable,
                                    ),
                                ..
                            },
                    }) if lookups.last() == Some(cid) => ("unavailable", Json::Null),
                    _ => return Err(e),
                },
            };
            let check =
                self.inventory
                    .access(self.fixture, self.arm, self.links, self.reads.len())?;
            if check.result != outcome
                || check.local_hits != local_hits
                || lookups != q.proof[..check.lookups]
                || check.caller != caller
            {
                return Err("[INVARIANT_FAIL] path answer disagrees with flushed holders".into());
            }
            self.reads.push(object([
                ("key", check.key),
                ("outcome", Json::string(outcome)),
                ("answer", answer),
                ("lookups", Json::uint(lookups.len() as u64)),
                ("local_hits", Json::uint(local_hits)),
                ("wire", self.charge(caller, start, &before)?),
            ]));
        }
        Ok(())
    }

    fn loads(&mut self) -> Result<Json, Error> {
        let mut hosts = Vec::new();
        for (i, slot) in self.slots.drain(..).enumerate() {
            let activity = self.sim.take_host_activity(id(i)).ok_or(GAP)?;
            let measured =
                Window::measure(&activity, slot.uplink_bps, activity.start, activity.end)?;
            let wire = self.sim.host_network_telemetry(id(i))?;
            if wire.tx_bytes != measured.egress_bytes
                || wire.requests_sent != wire.requests_failed + wire.requests_succeeded
            {
                return Err("[INVARIANT_FAIL] sender observations do not reconcile".into());
            }
            let store = &self.stores[i];
            let pins = self.inventory.pinned(i);
            let load = Load {
                slot,
                activity,
                measured,
                ingress_bytes: wire.rx_bytes,
                end_state: self.sim.host_state(id(i))?,
                pinned_count: store.usage_snapshot().pinned_count,
                pinned_evictions: pinned_evictions(
                    store,
                    &store.live_object_cids(),
                    &pins,
                    Some(&pins),
                ),
            };
            load.check_storage(id(i))?;
            hosts.push(load.json(i as u64));
        }
        Ok(Json::Array(hosts))
    }
}

pub(crate) fn run(
    fixture: &Fixture,
    arm: Arm,
    links: &LinkProfileConfig,
    seed: u64,
) -> Result<Json, Error> {
    let mut t = Trial::new(fixture, arm, links, seed)?;
    t.place()?;
    t.sim.run_until(InstantNs::from_nanos(SLEEP))?;
    t.sim.sleep_host(id(LAPTOP))?;
    t.capture(Cut::Sleeping)?;
    t.sim.run_until(InstantNs::from_nanos(WAKE))?;
    t.sim.wake_host(id(LAPTOP))?;
    for i in 1..arm.disks {
        t.sim.partition_hosts(id(LAPTOP), id(i))?;
    }
    let offline = t.sim.network_telemetry();
    t.correct()?;
    t.reads(0)?;
    if offline != t.sim.network_telemetry() {
        return Err("[INVARIANT_FAIL] network traffic during offline work".into());
    }
    for i in 1..arm.disks {
        t.sim.heal_partition(id(LAPTOP), id(i))?;
    }
    let sync = t.copy(false)?;
    t.reads(1)?;
    t.sim.run_until(InstantNs::from_nanos(LOSS_NS))?;
    for i in 0..arm.disks {
        if arm.lost & (1 << i) != 0 {
            t.sim.depart_host(id(i))?;
        }
    }
    t.capture(Cut::Lost)?;
    let repair = if arm.home_loss() {
        Json::Null
    } else {
        t.copy(true)?
    };
    t.sim.run_until(InstantNs::from_nanos(REREAD))?;
    t.reads(2)?;
    t.sim.run_until(InstantNs::from_nanos(CUT))?;
    let loads = t.loads()?;
    Ok(object([
        ("seed", Json::uint(seed)),
        ("profile", Json::string(&links.name)),
        ("arm", Json::string(arm.name)),
        ("corpus_sha256", Json::string(&fixture.workload)),
        (
            "trace_fingerprint",
            Json::string(t.sim.trace_fingerprint().to_hex()),
        ),
        ("timeline", Json::Array(t.snapshots)),
        ("budget_control", fixture.budget_example(arm)),
        ("sync", sync),
        ("repair", repair),
        ("reads", Json::Array(t.reads)),
        ("per_host", loads),
    ]))
}

#[test]
fn personal_web_rejects_a_different_interior_even_with_the_expected_root() {
    let mut fixture = Fixture::new(true).unwrap();
    let corrected = &mut fixture.questions[1];
    let directory = &corrected.proof[1];
    let bytes = corrected.graph.objects.get_mut(directory).unwrap();
    Arc::make_mut(bytes)[0] ^= 1;
    let links = LinkProfileConfig::parse_str(include_str!(
        "../../../../../../scenarios/profiles/direct.json"
    ))
    .unwrap();
    let error = run(&fixture, ARMS[0], &links, 1000).unwrap_err();
    assert!(error.to_string().contains("offline edit differs"));
}
