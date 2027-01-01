//! Real wire calls and delivery leases on virtual links. One network host per
//! owner, so concurrent grants contend for the same uplink in the shared arm.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use collective_fs::draft::{directory::Directory, file::File};
use collective_host::{GetObjectRequest, HostPeerHandler, OP_GET_OBJECT};
use collective_object::{FormatPolicy, ObjectRef};
use collective_runtime::{CancellationToken, Clock, DurationNs, TaskHandle, timeout};
use collective_sim::{
    FaultCallContext, FaultDecision, HostConfig, HostContext, NetworkFaultHook, SimConfig,
    SimFaultAction, Simulator, TraceMode,
};
use collective_storage::LocalStore;
use collective_transport::{
    Bytes, CallOptions, PeerId, PeerTransport, TransportError, TransportKind,
};

use super::model::Owner;
use super::workload::PAGE;
use super::*;
use crate::config::LoadedLinkProfile;
use crate::read_sim::Links;
use crate::runner::{AttemptScopedTransport, during};
use crate::traffic::{Origin, Probe};

pub(super) fn profiles(directory: &Path) -> Result<Vec<LoadedLinkProfile>> {
    let links = Links::from_dir(directory)?;
    let dual = LoadedLinkProfile::from_path(&directory.join("dual.json"))?;
    check(dual.config.name == "dual", "wrong mixed profile")?;
    Ok(vec![
        links.profile("direct")?.clone(),
        links.profile("tor")?.clone(),
        dual,
    ])
}

fn config(profile: &LoadedLinkProfile, mixed: &str) -> Result<HostConfig> {
    let cohort = if profile.config.name == "dual" {
        mixed
    } else {
        "broadband"
    };
    let (link, reachability) = profile.config.resolve_cohort(Some(cohort), None)?;
    Ok(HostConfig::new(STORE)
        .with_network_profile(link)
        .with_reachability(reachability))
}

#[derive(Default)]
struct Traffic(Mutex<[u64; 2]>);

impl NetworkFaultHook for Traffic {
    fn on_call(&self, call: &FaultCallContext) -> FaultDecision {
        self.0.lock().expect("transport counts")
            [usize::from(call.transport == TransportKind::Tor)] += 1;
        FaultDecision::PassThrough
    }
}

type Reply = std::result::Result<Bytes, TransportError>;

#[derive(Clone)]
struct Lane {
    visitor: HostContext,
    to: PeerId,
    probe: Probe,
}

impl Lane {
    async fn get(&self, cid: &Cid) -> Reply {
        let ctx = &self.visitor;
        let transport = AttemptScopedTransport::new(ctx.transport().clone())
            .with_monitor(self.probe.monitor(ctx.clock().clone(), false));
        let get = GetObjectRequest::new(cid.clone()).encode();
        let opts = CallOptions::default().with_timeout(DurationNs::from_secs(30));
        during(
            Origin::Read {
                seq: ctx.host_id().as_u64(),
                eligible: true,
            },
            transport.request(&self.to, OP_GET_OBJECT, get, opts),
        )
        .await
    }

    fn request(self, sim: &mut Simulator, cid: Cid) -> Result<Reply> {
        Ok(sim.block_on(async move { self.get(&cid).await })?)
    }
}

struct Model {
    sim: Simulator,
    arm: Arm,
    owners: Vec<(HostContext, Arc<Owner>)>,
    visitors: [HostConfig; 2],
    source: HostContext,
    page: Option<ObjectRef>,
    cached: Option<Bytes>,
    old: Option<Lane>,
    pending: Vec<TaskHandle<Reply>>,
    probe: Probe,
    idle: Json,
    samples: BTreeMap<String, Json>,
    cancelled: Vec<u64>,
}

impl Model {
    fn new(work: &Workload, arm: Arm, profile: &LoadedLinkProfile) -> Result<Self> {
        let mut sim = Simulator::new(
            SimConfig::new(work.seed)
                .with_trace_mode(TraceMode::FingerprintOnly)
                .with_max_steps(250_000),
        );
        let mut owners = Vec::new();
        for _ in 0..arm.owners(work.offers.len()) {
            let ctx = sim.add_host(config(profile, "fiber")?)?;
            let owner = Arc::new(Owner::new(
                ctx.clock_arc(),
                if arm == Arm::Shared { SLOTS } else { 1 },
            ));
            check(
                ctx.register_handler(owner.clone()),
                "failed to register owner",
            )?;
            owners.push((ctx, owner));
        }
        let source = sim.add_host(config(profile, "tor")?)?;
        let store = source.store().clone();
        let music = work.music.clone();
        sim.block_on(async move {
            for (cid, raw) in music.objects {
                cid.verify_raw_bytes(&raw)?;
                store.put_object(&cid, raw).await?;
            }
            store.pin_object(&music.root).await?;
            store.flush().await?;
            Ok::<_, Error>(())
        })??;
        check(
            source.register_handler(Arc::new(HostPeerHandler::new(source.store().clone()))),
            "missing independent source",
        )?;
        Ok(Self {
            sim,
            arm,
            owners,
            source,
            page: None,
            cached: None,
            old: None,
            pending: Vec::new(),
            visitors: [config(profile, "direct")?, config(profile, "tor")?],
            probe: Probe::default(),
            idle: Json::Null,
            samples: BTreeMap::new(),
            cancelled: Vec::new(),
        })
    }

    fn connect(&mut self, slot: usize, blocked: Option<CancellationToken>) -> Result<Lane> {
        let (ctx, owner) = &self.owners[self.arm.owner(slot)];
        let visitor = self.sim.add_host(self.visitors[slot % 2].clone())?;
        owner.connect(visitor.peer_id(), slot, blocked)?;
        Ok(Lane {
            visitor,
            to: ctx.peer_id().clone(),
            probe: self.probe.clone(),
        })
    }

    fn fetch(&mut self, cid: &Cid) -> Result<Bytes> {
        let lane = Lane {
            visitor: self.owners[0].0.clone(),
            to: self.source.peer_id().clone(),
            probe: self.probe.clone(),
        };
        Ok(lane.request(&mut self.sim, cid.clone())??)
    }
}

impl Driver for Model {
    fn sample(&mut self, phase: &'static str, state: &State<'_>) -> Result<Vec<Charges>> {
        let mut costs = Vec::new();
        let mut stores = Vec::new();
        for (i, (_, owner)) in self.owners.iter().enumerate() {
            let u = owner.usage();
            let roots = state
                .on(self.arm, i)
                .map(|(slot, t)| (slot, t.root.clone()))
                .collect();
            check(
                u.roots == roots && u.peak_connections <= CONNECTIONS && u.peak_reads <= READS,
                "wrong active grants or model permit excess",
            )?;
            let stalled = i == 0 && phase == "stalled";
            check(
                u.reads == if stalled { READS_PER_OFFER } else { 0 }
                    && u.connections == if stalled { READS_PER_OFFER + 1 } else { 0 },
                "undrained model work",
            )?;
            stores.push(Charges {
                stored: u.stored,
                catalog: u.metadata,
            });
            costs.push(object([
                ("listeners", Json::uint(u.roots.len() as u64)),
                ("connections", Json::uint(u.connections as u64)),
                ("peak_connections", Json::uint(u.peak_connections as u64)),
                ("reads", Json::uint(u.reads as u64)),
                ("peak_reads", Json::uint(u.peak_reads as u64)),
                ("catalog_charge_bytes", Json::uint(u.metadata)),
                ("store_bytes", Json::uint(u.stored)),
            ]));
        }
        check(
            self.page.is_some() == state.reader.is_some(),
            "model reader drift",
        )?;
        self.samples.insert(phase.into(), Json::Array(costs));
        Ok(stores)
    }

    fn offer(&mut self, slot: usize, tree: &Tree, decision: Review) -> Result<Option<Cid>> {
        self.owners[self.arm.owner(slot)]
            .1
            .offer(slot, tree, decision)
    }

    fn idle(&mut self) -> Result<()> {
        let before = self.sim.network_telemetry();
        self.sim.run_until(
            self.sim
                .now()
                .saturating_add(DurationNs::from_secs(IDLE_SECONDS)),
        )?;
        let idle = self
            .probe
            .finish_batch(&before, &self.sim.network_telemetry())?;
        check(
            idle.requests == 0
                && idle.wire.total_wire_bytes() == 0
                && self.sim.active_tasks() == 0
                && self.sim.pending_timers() == 0
                && self.sim.active_transfer_count() == 0,
            "idle model work",
        )?;
        self.idle = idle.details;
        Ok(())
    }

    fn transfer(&mut self, offers: &[Tree]) -> Result<Wave> {
        let start = self.sim.now().as_nanos();
        let mut jobs = Vec::new();
        for (slot, tree) in offers.iter().cloned().enumerate() {
            let lane = self.connect(slot, None)?;
            let ctx = lane.visitor.clone();
            let job = ctx.tasks().spawn(async move {
                let mut bytes = 0;
                for cid in tree.ordered() {
                    let raw = lane.get(cid).await?;
                    cid.verify_raw_bytes(&raw)?;
                    check(
                        raw.as_ref() == &*tree.objects[cid],
                        "model delivered wrong object",
                    )?;
                    bytes += raw.len() as u64;
                }
                Ok::<_, Error>(Progress {
                    bytes,
                    elapsed_ns: lane.visitor.clock().now().as_nanos() - start,
                })
            })?;
            jobs.push((ctx.peer_id().clone(), job));
        }
        let mut progress = Vec::new();
        for (slot, (id, job)) in jobs.into_iter().enumerate() {
            progress.push(self.sim.block_on(job)???);
            self.owners[self.arm.owner(slot)].1.disconnect(&id);
        }
        Ok(Wave {
            elapsed_ns: self.sim.now().as_nanos() - start,
            offers: progress,
        })
    }

    fn reader(&mut self, op: Read, music: &Tree) -> Result<()> {
        let policy = FormatPolicy::AllowDraft;
        match op {
            Read::Join => {
                let raw = self.fetch(&music.root)?;
                music.root.verify_raw_bytes(&raw)?;
                let dir = Directory::decode(&ObjectRef::public(music.root.clone()), &raw, policy)?;
                self.page = Some(dir.lookup(PAGE)?.ok_or("missing music page")?.child.clone());
            }
            Read::Corrupt | Read::Cold | Read::Warm => {
                let page = self.page.clone().ok_or("lost music binding")?;
                if op == Read::Corrupt {
                    self.sim.inject_next_fault(
                        Some(self.owners[0].0.host_id()),
                        Some(self.source.host_id()),
                        Some(OP_GET_OBJECT),
                        SimFaultAction::bit_flip(0, 1),
                    );
                    let bad = self.fetch(page.cid())?;
                    return check(
                        page.cid().verify_raw_bytes(&bad).is_err() && self.cached.is_none(),
                        "corrupt page accepted",
                    );
                }
                check(
                    (op == Read::Warm) == self.cached.is_some(),
                    "reader cache mismatch",
                )?;
                let raw = match self.cached.take() {
                    Some(hit) => hit,
                    None => self.fetch(page.cid())?,
                };
                page.cid().verify_raw_bytes(&raw)?;
                check(
                    File::decode(&page, &raw, policy)?.inline_bytes() == Some(&music.page),
                    "wrong music bytes",
                )?;
                self.cached = Some(raw);
            }
            Read::Leave => {
                self.page = None;
                self.cached = None;
            }
        }
        Ok(())
    }

    fn get(&mut self, slot: usize, cid: &Cid, expect: Expect) -> Result<Option<Vec<u8>>> {
        let lane = if expect == Expect::Closed {
            self.old.take().ok_or("missing stale connection")?
        } else {
            self.connect(slot, None)?
        };
        let id = lane.visitor.peer_id().clone();
        let result = lane.request(&mut self.sim, cid.clone())?;
        self.owners[self.arm.owner(slot)].1.disconnect(&id);
        match (result, expect) {
            (Ok(bytes), Expect::Exact) => Ok(Some(bytes.to_vec())),
            (Err(TransportError::NotFound), Expect::Absent)
            | (Err(TransportError::Overloaded), Expect::Busy)
            | (Err(TransportError::Cancelled), Expect::Closed) => Ok(None),
            (result, _) => Err(format!(
                "wrong model grant result: expected {expect:?}, error {:?}",
                result.err()
            )
            .into()),
        }
    }

    fn stall(&mut self, first: &Tree) -> Result<()> {
        let old = self.connect(0, None)?;
        let root = old.clone().request(&mut self.sim, first.root.clone())??;
        first.root.verify_raw_bytes(&root)?;
        self.old = Some(old);
        for _ in 0..READS_PER_OFFER {
            let ready = CancellationToken::new();
            let lane = self.connect(0, Some(ready.clone()))?;
            let cid = first.large().clone();
            let ctx = lane.visitor.clone();
            self.pending
                .push(ctx.tasks().spawn(async move { lane.get(&cid).await })?);
            self.sim
                .block_on(async move {
                    timeout(ctx.clock(), DurationNs::from_secs(10), ready.cancelled()).await
                })?
                .map_err(|_| "model did not stall")?;
        }
        Ok(())
    }

    fn withdraw(&mut self, slot: usize, stalled: bool) -> Result<()> {
        let owner = &self.owners[self.arm.owner(slot)].1;
        let start = self.sim.now().as_nanos();
        owner.drain(slot)?;
        if stalled {
            check(
                self.pending.len() == READS_PER_OFFER,
                "missing stalled work",
            )?;
            for job in self.pending.drain(..) {
                check(
                    self.sim.block_on(job)?? == Err(TransportError::Cancelled),
                    "revoked model delivery completed",
                )?;
                self.cancelled.push(self.sim.now().as_nanos() - start);
            }
        }
        owner.retire(slot)
    }

    fn stop(&mut self, active: Option<&Tree>) -> Result<()> {
        if let Some(tree) = active {
            let lane = self.connect(0, None)?;
            let root = lane.request(&mut self.sim, tree.root.clone())??;
            tree.root.verify_raw_bytes(&root)?;
        }
        for (ctx, owner) in &self.owners {
            for &slot in owner.usage().roots.keys() {
                owner.drain(slot)?;
                owner.retire(slot)?;
            }
            let u = owner.usage();
            check(
                ctx.clear_handler()
                    && u.metadata == 0
                    && u.stored == 0
                    && u.connections == 0
                    && u.reads == 0,
                "shutdown leaked work",
            )?;
            self.sim.graceful_stop_host(ctx.host_id())?;
        }
        self.page = None;
        self.cached = None;
        check(
            self.old.is_none()
                && self.pending.is_empty()
                && self.sim.active_transfer_count() == 0
                && self.sim.active_tor_circuit_count() == 0
                && self.sim.active_tasks() == 0,
            "surviving model session",
        )
    }
}

pub(super) fn run(
    work: &Workload,
    arm: Arm,
    profile: &LoadedLinkProfile,
) -> Result<(Json, String)> {
    let mut model = Model::new(work, arm, profile)?;
    let traffic = Arc::new(Traffic::default());
    model.sim.add_fault_hook(traffic.clone());
    let start = model.sim.network_telemetry();
    let findings = exercise(&mut model, work, arm)?;
    let batch = model
        .probe
        .finish_batch(&start, &model.sim.network_telemetry())?;
    let [direct, tor] = *traffic.0.lock().expect("route counters");
    let active = !work.offers.is_empty();
    let reader_calls = model.owners[0].0.transport().telemetry().requests_sent;
    let music = model.source.transport().telemetry();
    check(
        reader_calls == if active { 5 } else { 0 },
        "unexpected independent reader traffic",
    )?;
    check(
        batch.requests == direct + tor
            && match profile.config.name.as_str() {
                "direct" => tor == 0,
                "tor" => direct == 0,
                "dual" => !active || (direct > 0 && tor > 0),
                _ => false,
            },
        "wrong network or unmetered requests",
    )?;
    let store = model.source.store();
    check(
        store.durable_pinned_cids() == [work.music.root.clone()].into()
            && store.usage_snapshot().is_within_budget()
            && work
                .music
                .objects
                .iter()
                .all(|(cid, bytes)| store.get_durable_object(cid).as_ref() == Some(bytes)),
        "independent pin or bytes lost",
    )?;
    let answers = hash(&findings.answers)?;
    let result = object([
        (
            "trace_fingerprint",
            Json::string(model.sim.trace_fingerprint().to_hex()),
        ),
        ("answers_sha256", Json::string(&answers)),
        ("idle", model.idle),
        ("direct_calls", Json::uint(direct)),
        ("tor_calls", Json::uint(tor)),
        ("traffic", batch.details),
        (
            "independent_reader",
            object([
                ("requests", Json::uint(reader_calls)),
                ("source_tx_bytes", Json::uint(music.tx_bytes)),
                ("source_rx_bytes", Json::uint(music.rx_bytes)),
            ]),
        ),
        ("transfer", findings.transfer),
        ("checkpoints", Json::Object(model.samples)),
        (
            "cancel_to_drain_ns",
            Json::Array(model.cancelled.into_iter().map(Json::uint).collect()),
        ),
    ]);
    Ok((result, answers))
}
