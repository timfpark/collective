//! A small, independently executable counterpart, not a scale factor.
//! One simulator and one store per physical device. Copies pull bare roots
//! through the host's blind traversal; only the driver knows the answers.

use std::sync::Arc;

use collective_host::{CachePolicy, DagNode, DagTraversalError, Host, ReadError};
use collective_object::{Cid, EncodedObject, WriteEncryption};
use collective_runtime::CancellationToken;
use collective_sim::{HostId, SimConfig, Simulator, TraceMode};
use collective_storage::pin_record_bytes;

use crate::config::LinkProfileConfig;
use crate::dag_workload::{
    dag_branch_key, encode_fixture_node, generate_dag_leaf_payload, read_dag_leaf_with_cancel,
};
use crate::read_sim;
use crate::stage2::verified_durable_object;

use super::accounting::{Accounting, Measured, Phase, Service};
use super::coverage::Coverage;
use super::workload::*;
use super::{Error, Json, MAX_STEPS, object};

pub(crate) const BUDGET: u64 = 256_000;

struct Edition {
    root: EncodedObject,
    leaves: Vec<EncodedObject>,
    ordinal: usize,
    answer: Vec<u8>,
}

impl Edition {
    fn pair(c: usize) -> Result<[Self; 2], Error> {
        let spec = COLLECTIONS[c];
        let payload =
            |index, revision| generate_dag_leaf_payload(index, revision, spec.small_leaf_bytes);
        let encode = |bytes| encode_fixture_node(&DagNode::leaf(bytes), WriteEncryption::None);
        let shared = encode(payload(c + C, 0))?;
        let first = payload(c, 0);
        let next = payload(c, 1);
        let old = encode(first.clone())?;
        let new = encode(next.clone())?;
        let edition = |leaves: Vec<EncodedObject>, ordinal, answer| -> Result<Self, Error> {
            let node = DagNode::branch(
                leaves
                    .iter()
                    .enumerate()
                    .map(|(i, leaf)| (dag_branch_key(i), leaf.public_ref())),
            );
            let root = encode_fixture_node(&node, WriteEncryption::None)?;
            Ok(Self {
                root,
                leaves,
                ordinal,
                answer,
            })
        };
        let before = edition(vec![old.clone(), shared.clone()], 0, first)?;
        let after = if spec.append {
            edition(vec![old, shared, new], 2, next)?
        } else {
            edition(vec![new, shared], 0, next)?
        };
        if before.root.cid() == after.root.cid() || before.answer == after.answer {
            return Err("personal web edit did not change the answer".into());
        }
        Ok([before, after])
    }

    fn objects(&self) -> impl Iterator<Item = &EncodedObject> {
        self.leaves.iter().chain([&self.root])
    }
}

pub(crate) fn id(disk: usize) -> HostId {
    HostId::new(disk as u64)
}

/// A prefix of the same physical roster, never a second host for a reader
/// or for another transport on the same device.
pub(crate) fn network(
    seed: u64,
    profile: &LinkProfileConfig,
    disks: &[(u64, CachePolicy)],
) -> Result<(Simulator, Vec<Arc<Host>>), Error> {
    let mut sim = Simulator::new(
        SimConfig::new(seed)
            .without_wall_clock_epoch()
            .with_trace_mode(TraceMode::FingerprintOnly)
            .with_max_steps(MAX_STEPS),
    );
    let mut hosts = Vec::new();
    for (i, &(budget, cache)) in disks.iter().enumerate() {
        let device = DEVICES.get(i).ok_or("unknown personal web disk")?;
        let ctx = sim.add_host_with_id(id(i), device.config(profile, budget)?)?;
        let host = read_sim::host(&ctx, 0, cache)?;
        if !ctx.register_handler(host.peer_handler()) {
            return Err("cannot register personal web handler".into());
        }
        hosts.push(Arc::new(host));
    }
    Ok((sim, hosts))
}

pub(crate) async fn pull(host: &Host, root: &Cid, limit: usize, count: usize) -> Result<(), Error> {
    let copy = host.fetch_dag_subtree_bytes(root, Some(limit)).await?;
    if !copy.complete || copy.visited_cids.len() != count {
        return Err("incomplete personal web traversal".into());
    }
    host.store().pin_object(root).await?;
    host.store().flush().await?;
    Ok(())
}

struct Trial {
    sim: Simulator,
    hosts: Vec<Arc<Host>>,
    accounting: Accounting,
}

impl Trial {
    fn new(seed: u64, profile: &LinkProfileConfig) -> Result<Self, Error> {
        let disks: [_; N] = std::array::from_fn(|i| {
            let cache = match i {
                LAPTOP | DESKTOP => CachePolicy::Disabled,
                _ => CachePolicy::Opportunistic,
            };
            (BUDGET, cache)
        });
        let (sim, hosts) = network(seed, profile, &disks)?;
        let accounting = Accounting::new([BUDGET; N], Service::Exact(Measured::default()));
        Ok(Self {
            sim,
            hosts,
            accounting,
        })
    }

    /// Calls are serial, without background tasks. Close both interfaces
    /// before the next phase, including any charge for a failed request.
    fn settle(&mut self, c: usize, phase: Phase) -> Result<(), Error> {
        self.accounting.advance(self.sim.now().as_nanos())?;
        for i in 0..N {
            let previous = self.accounting.devices[i].aggregate.service.measured()?;
            let before = previous.total_wire();
            let after = self.sim.host_network_telemetry(id(i))?;
            let mut delta = Measured::default();
            delta.wire[phase as usize].tx_bytes = after.tx_bytes - before.tx_bytes;
            delta.wire[phase as usize].rx_bytes = after.rx_bytes - before.rx_bytes;
            delta.queue_wait_ns = after.uplink_queue_wait_ns - previous.queue_wait_ns;
            self.accounting.charge(i, c, delta)?;
        }
        Ok(())
    }

    fn check_store(&mut self, c: usize, disk: usize, edition: &Edition) -> Result<(), Error> {
        let store = self.sim.host_store(id(disk))?;
        let pin = edition.root.cid();
        let before = self.accounting.devices[disk].collections[c].used_bytes;
        let mut bytes = before + pin_record_bytes(pin);
        for obj in edition.objects() {
            if verified_durable_object(&store, obj.cid()).as_deref() != Some(obj.raw_bytes()) {
                return Err("personal web durable object mismatch".into());
            }
            if before == 0 || obj.cid() == pin || obj.cid() == edition.leaves[edition.ordinal].cid()
            {
                bytes += obj.raw_bytes().len() as u64;
            }
        }
        self.accounting.hold(disk, c, bytes, true)?;
        let usage = store.usage_snapshot();
        if !store.durable_pinned_cids().contains(pin)
            || usage.live_bytes() != usage.durable_bytes()
            || usage.durable_bytes() != self.accounting.devices[disk].aggregate.used_bytes
        {
            return Err("personal web pin or deduplicated storage mismatch".into());
        }
        Ok(())
    }

    fn write(&mut self, c: usize, edition: &Edition) -> Result<(), Error> {
        let disk = COLLECTIONS[c].pin;
        let host = self.hosts[disk].clone();
        let objects: Vec<_> = edition.objects().cloned().collect();
        let pin = edition.root.cid().clone();
        self.sim
            .block_on(async move { host.write_objects(objects, &[pin]).await })??;
        self.accounting.advance(self.sim.now().as_nanos())?;
        self.check_store(c, disk, edition)
    }

    fn copy(
        &mut self,
        c: usize,
        edition: &Edition,
        source: usize,
        disk: usize,
        phase: Phase,
    ) -> Result<(), Error> {
        let host = self.hosts[disk].clone();
        host.set_known_peers([id(source).to_peer_id()]);
        let root = edition.root.cid().clone();
        let count = edition.leaves.len() + 1;
        self.sim
            .block_on(async move { pull(&host, &root, 4, count).await })??;
        self.settle(c, phase)?;
        self.check_store(c, disk, edition)
    }

    fn maintain(&mut self, c: usize, edition: &Edition, partner: usize) -> Result<(), Error> {
        let host = self.hosts[COLLECTIONS[c].pin].clone();
        let root = edition.root.cid().clone();
        let reply = self.sim.block_on(async move {
            host.peer_client()
                .has_object(&id(partner).to_peer_id(), &root)
                .await
        })??;
        if !reply.is_complete_copy() {
            return Err("incomplete personal web maintenance reply".into());
        }
        self.settle(c, Phase::Maintenance)
    }

    fn read(
        &mut self,
        c: usize,
        edition: &Edition,
        older: bool,
        source: usize,
    ) -> Result<(), Error> {
        let reader = if COLLECTIONS[c].pin == LAPTOP {
            DESKTOP
        } else {
            LAPTOP
        };
        let host = self.hosts[reader].clone();
        host.set_known_peers([id(source).to_peer_id()]);
        let root = edition.root.public_ref();
        let path = [dag_branch_key(edition.ordinal)];
        let result = self.sim.block_on(async move {
            read_dag_leaf_with_cancel(&host, &root, &path, CancellationToken::new()).await
        })?;
        let mut delta = Measured::default();
        if self.sim.host_state(id(source))?.is_departed() {
            if !matches!(result, Err(DagTraversalError::Read {
                depth: 0, source: ReadError::UnavailableLocally { ref cid, .. }
            }) if cid == edition.root.cid())
            {
                return Err("missing expected stale-contact failure".into());
            }
            delta.unreachable = 1;
        } else {
            let read = result?;
            if read.root_cid != *edition.root.cid()
                || read.leaf_cid != *edition.leaves[edition.ordinal].cid()
                || read.bytes != edition.answer
                || read.telemetry.remote_fetches != 2
            {
                return Err("personal web path or payload mismatch".into());
            }
            delta.verified_older = u64::from(older);
            delta.verified_new = u64::from(!older);
            delta.verified_payload_bytes = read.bytes.len() as u64;
        }
        self.accounting.charge(reader, c, delta)?;
        self.settle(c, Phase::Reads)
    }

    fn reconcile(&self) -> Result<Json, Error> {
        self.accounting.reconcile()?;
        let (mut successes, mut failures, mut circuits, mut reuses) = (0, 0, 0, 0);
        for (i, disk) in self.accounting.devices.iter().enumerate() {
            let traffic = self.sim.host_network_telemetry(id(i))?;
            let measured = disk.aggregate.service.measured()?;
            let durable = if self.sim.host_state(id(i))?.is_departed() {
                0
            } else {
                self.sim.host_store(id(i))?.usage_snapshot().durable_bytes()
            };
            if disk.aggregate.used_bytes != durable
                || measured.total_wire().tx_bytes != traffic.tx_bytes
                || measured.total_wire().rx_bytes != traffic.rx_bytes
                || traffic.requests_failed != measured.unreachable
                || traffic.errors_unreachable != measured.unreachable
            {
                return Err(format!("unmatched personal web receipts on disk {i}").into());
            }
            successes += traffic.requests_succeeded;
            failures += traffic.requests_failed;
            circuits += traffic.tor_circuits_opened;
            reuses += traffic.tor_circuits_reused;
        }
        let wire = self.sim.network_telemetry();
        let total = self
            .accounting
            .community
            .aggregate
            .service
            .measured()?
            .total_wire();
        if failures == 0
            || total.tx_bytes != wire.total_tx_bytes()
            || total.rx_bytes != wire.total_rx_bytes()
        {
            return Err("personal web community wire totals differ".into());
        }
        Ok(object([
            ("requests_succeeded", Json::uint(successes)),
            ("requests_failed", Json::uint(failures)),
            ("tor_circuits_opened", Json::uint(circuits)),
            ("tor_circuits_reused", Json::uint(reuses)),
        ]))
    }
}

pub(crate) struct Bounded {
    pub accounting: Accounting,
    pub coverage: Coverage,
    pub payload: Json,
    pub loss_ns: u64,
    pub trace_sha256: String,
    pub transport: Json,
    pub steps: u64,
}

impl Bounded {
    pub(super) fn json(&self) -> Json {
        object([
            ("status", Json::string("exact")),
            ("scope", Json::string("bounded_two_editions")),
            ("storage_basis", Json::string("flushed_objects_and_pins")),
            ("payload", self.payload.clone()),
            ("laptop_lost_ns", Json::uint(self.loss_ns)),
            ("accounting", self.accounting.json()),
            ("coverage", self.coverage.json()),
            ("transport", self.transport.clone()),
            ("trace_sha256", Json::string(&self.trace_sha256)),
            ("steps", Json::uint(self.steps)),
        ])
    }
}

pub(crate) fn run(seed: u64, profile: &LinkProfileConfig, k: u32) -> Result<Bounded, Error> {
    if !TARGETS.contains(&k) {
        return Err("invalid bounded copy objective".into());
    }
    let mut trial = Trial::new(seed, profile)?;
    let editions = (0..C).map(Edition::pair).collect::<Result<Vec<_>, _>>()?;
    let partners = |c: usize| {
        [PARTNER_A, PARTNER_B]
            .into_iter()
            .filter(move |&i| k == 3 || i == partner(c))
    };
    let routes = super::month::routes(profile)?;
    let mut held = [0; C];
    for (version, phase) in [Phase::InitialSync, Phase::Edits].into_iter().enumerate() {
        for (c, pair) in editions.iter().enumerate() {
            let owner = COLLECTIONS[c].pin;
            trial.write(c, &pair[version])?;
            held[c] = 1 << owner;
            for partner in partners(c) {
                trial.copy(c, &pair[version], owner, partner, phase)?;
                held[c] |= 1 << partner;
            }
        }
    }
    let mut coverage = Coverage::new(k, trial.accounting.at_ns);
    let mut payloads = std::collections::BTreeMap::new();
    let (mut logical, mut retained) = (0, 0);
    for (c, [old, new]) in editions.iter().enumerate() {
        for partner in partners(c) {
            trial.maintain(c, new, partner)?;
        }
        let backup = partner(c);
        trial.read(c, old, true, backup)?;
        trial.read(c, new, false, backup)?;
        let size = new.answer.len() as u64;
        let current = size * new.leaves.len() as u64;
        logical += current;
        retained += 3 * size;
        payloads.insert(
            COLLECTIONS[c].name.into(),
            object([
                ("older_root", Json::string(old.root.cid().to_text())),
                ("new_root", Json::string(new.root.cid().to_text())),
                ("logical_bytes", Json::uint(current)),
                ("retained_bytes", Json::uint(3 * size)),
                ("devices_before_loss", disk_names(held[c])),
            ]),
        );
    }

    let loss_ns = trial.accounting.at_ns;
    coverage.integrate(loss_ns, held, routes)?;
    trial.sim.depart_host(id(LAPTOP))?;
    trial.accounting.lose(LAPTOP)?;
    held = held.map(|mask| mask & !(1 << LAPTOP));
    for (c, [old, new]) in editions
        .iter()
        .enumerate()
        .filter(|(c, _)| COLLECTIONS[*c].pin == LAPTOP)
    {
        trial.read(c, new, false, LAPTOP)?;
        for edition in [old, new] {
            trial.copy(c, edition, partner(c), SERVER, Phase::Recovery)?;
        }
        coverage.integrate(trial.accounting.at_ns, held, routes)?;
        held[c] |= 1 << SERVER;
        trial.read(c, old, true, SERVER)?;
        trial.read(c, new, false, SERVER)?;
    }
    coverage.integrate(trial.accounting.at_ns, held, routes)?;
    let transport = trial.reconcile()?;
    let payload = object([
        ("collections", Json::Object(payloads)),
        (
            "aggregate",
            object([
                ("logical_bytes", Json::uint(logical)),
                ("retained_bytes", Json::uint(retained)),
            ]),
        ),
    ]);
    Ok(Bounded {
        accounting: trial.accounting,
        coverage,
        payload,
        transport,
        loss_ns,
        trace_sha256: trial.sim.trace_fingerprint().to_hex(),
        steps: trial.sim.total_steps(),
    })
}
