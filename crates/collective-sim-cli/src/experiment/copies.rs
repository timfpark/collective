//! Supplemental full-copy trials over already encoded public editions. Only
//! the publisher starts with bytes. Use the partition experiment's providers,
//! placement, point pulls and admission, not a size-times-replicas estimate.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use collective_host::{
    CachePolicy, Host, HostCapabilities, MAX_TRACKED_ROOTS_LIMIT, OP_GET_MANIFEST_PAGE,
    OP_GET_OBJECT, OP_GET_SHARD_DESCRIPTOR,
};
use collective_object::Cid;
use collective_runtime::DurationNs;
use collective_sim::{
    HostConfig as SimHostConfig, HostId, NetworkTelemetrySnapshot, SimConfig, SimFaultAction,
    Simulator, TraceMode,
};
use collective_storage::{Partition, partition_dag, pin_record_bytes};
use collective_transport::OperationId;

use super::placement::Initial;
use super::wire::{GET_INDEX, records};
use super::{Arm, Placement, Trial, object, peer, report};
use crate::config::ReplicationScheduleSpec;
use crate::json::JsonValue as Json;
use crate::runner::{RunError, seed_store_objects, verify_safety_invariants, workload_host_config};
use crate::stage2::{Stage2Observer, WireByteSplit};

type Error = Box<dyn std::error::Error + Send + Sync>;
type Objects = BTreeMap<Cid, Arc<[u8]>>;

pub(crate) const BUDGET: u64 = 64 << 20;
const READER: usize = 5;
const K: usize = 3;
const RETRIES: u32 = 1;
const TIMEOUT: DurationNs = DurationNs::from_secs(5);
const WARMUP: DurationNs = DurationNs::from_secs(600);
const EDIT: DurationNs = DurationNs::from_secs(120);
const REPAIR: DurationNs = DurationNs::from_secs(165);
const LOSS_EDIT: usize = 3;

fn control() -> Arm {
    Arm::control(32_768)
}

fn schedule() -> ReplicationScheduleSpec {
    ReplicationScheduleSpec {
        enabled: true,
        k_target: K,
        participating_hosts: (1..READER).collect(),
        volunteer_hosts: (1..READER).collect(),
        host_budgets: BTreeMap::new(),
        reconcile_interval: DurationNs::from_secs(15),
        initial_jitter_max: DurationNs::from_secs(1),
        wake_jitter_max: DurationNs::from_millis(500),
        warmup_convergence_window: WARMUP,
        volunteer_all_tracked_roots: false,
        discover_roots_from_peers: false,
        accept_announced_roots: false,
        auto_track_published_roots: false,
        announce_initial_roots: false,
        max_tracked_roots: MAX_TRACKED_ROOTS_LIMIT,
    }
}

pub(crate) fn parameters(edits: usize) -> Json {
    let policy = schedule();
    object([
        ("partition", report::arm(control())),
        ("redundancy", Json::string("full_copy")),
        ("k_target", Json::uint(K as u64)),
        ("publisher", Json::uint(0)),
        ("reader", Json::uint(READER as u64)),
        ("storage_budget_per_host", Json::uint(BUDGET)),
        (
            "volunteers",
            Json::Array(
                policy
                    .volunteer_hosts
                    .iter()
                    .map(|i| Json::uint(*i as u64))
                    .collect(),
            ),
        ),
        ("placement", Json::string("entry_cid_stripe_v1")),
        ("providers", Json::string("flushed_catalog_point_pull_v1")),
        ("reader_cache", Json::string("opportunistic_durable")),
        ("max_retries_per_peer", Json::uint(RETRIES.into())),
        ("request_timeout_ns", Json::uint(TIMEOUT.as_nanos())),
        (
            "reconcile_interval_ns",
            Json::uint(policy.reconcile_interval.as_nanos()),
        ),
        (
            "initial_jitter_max_ns",
            Json::uint(policy.initial_jitter_max.as_nanos()),
        ),
        (
            "wake_jitter_max_ns",
            Json::uint(policy.wake_jitter_max.as_nanos()),
        ),
        ("warmup_ns", Json::uint(WARMUP.as_nanos())),
        ("edit_window_ns", Json::uint(EDIT.as_nanos())),
        (
            "silent_drop_first_get_object_at_edit",
            Json::uint(LOSS_EDIT as u64),
        ),
        (
            "depart_publisher_at_ns",
            Json::uint(WARMUP.as_nanos() + edits as u64 * EDIT.as_nanos()),
        ),
        ("repair_window_ns", Json::uint(REPAIR.as_nanos())),
    ])
}

/// Uplinks count each transmission once, including replies, timed-out
/// requests and partial transfers. Do not double-charge downlinks.
pub(crate) fn traffic(
    before: &NetworkTelemetrySnapshot,
    after: &NetworkTelemetrySnapshot,
) -> Result<Json, Error> {
    let start = before.per_operation_totals();
    let end = after.per_operation_totals();
    let tx = |op: &OperationId| {
        end.get(op).map_or(0, |v| v.tx_bytes) - start.get(op).map_or(0, |v| v.tx_bytes)
    };
    let split = WireByteSplit::from_per_operation(&end)
        .saturating_sub(WireByteSplit::from_per_operation(&start));
    let total = after.total_tx_bytes() - before.total_tx_bytes();
    if split.total_tx_bytes() != total
        || split.control_tx_bytes
            != tx(&GET_INDEX) + tx(&OP_GET_SHARD_DESCRIPTOR) + tx(&OP_GET_MANIFEST_PAGE)
        || split.payload_tx_bytes != tx(&OP_GET_OBJECT)
    {
        return Err("unattributed full-copy traffic".into());
    }
    let calls = |net: &NetworkTelemetrySnapshot| {
        net.per_host.values().map(|h| h.requests_sent).sum::<u64>()
    };
    let failed = |net: &NetworkTelemetrySnapshot| {
        net.per_host
            .values()
            .map(|h| h.requests_failed)
            .sum::<u64>()
    };
    Ok(object([
        ("tx_bytes", Json::uint(total)),
        ("control_tx_bytes", Json::uint(split.control_tx_bytes)),
        ("payload_tx_bytes", Json::uint(split.payload_tx_bytes)),
        (
            "descriptor_tx_bytes",
            Json::uint(tx(&OP_GET_SHARD_DESCRIPTOR)),
        ),
        ("manifest_tx_bytes", Json::uint(tx(&OP_GET_MANIFEST_PAGE))),
        ("index_tx_bytes", Json::uint(tx(&GET_INDEX))),
        ("requests", Json::uint(calls(after) - calls(before))),
        (
            "failed_requests",
            Json::uint(failed(after) - failed(before)),
        ),
    ]))
}

pub(crate) struct Window {
    pub elapsed_ns: Option<u64>,
    pub bytes_to_target: Option<u64>,
    pub observations: Json,
}

pub(crate) struct Cluster {
    pub sim: Simulator,
    hosts: Vec<Arc<Host>>,
    trial: Trial,
    plan: Arc<Placement>,
    observer: Stage2Observer,
    fatal: Arc<Mutex<Option<RunError>>>,
}

fn pin(
    sim: &mut Simulator,
    observer: &Stage2Observer,
    root: &Cid,
    objects: &Objects,
) -> Result<(), Error> {
    let id = HostId::new(0);
    let store = sim.host_store(id)?;
    let mut additions = Vec::new();
    for (cid, raw) in objects {
        match store.get_durable_object(cid) {
            Some(bytes) if bytes == *raw => {}
            Some(_) => return Err(format!("retained publisher bytes changed for {cid}").into()),
            None => {
                cid.verify_raw_bytes(raw)?;
                additions.push((cid.clone(), Arc::clone(raw)));
            }
        }
    }
    let citation = root.clone();
    sim.block_on(async move { seed_store_objects(&store, &additions, &[citation]).await })??;
    observer.add_expected_pins(id, std::slice::from_ref(root));
    Ok(())
}

impl Cluster {
    pub fn start(
        seed: u64,
        config: &SimHostConfig,
        edits: usize,
        root: &Cid,
        objects: &Objects,
    ) -> Result<(Self, Window), Error> {
        let trial = Trial::new(control());
        let mut sim =
            Simulator::new(SimConfig::new(seed).with_trace_mode(TraceMode::FingerprintOnly));
        let mut hosts = Vec::new();
        let mut stores = BTreeMap::new();
        let mut transports = BTreeMap::new();
        for i in 0..=READER {
            let ctx = sim.add_host(config.clone())?;
            stores.insert(ctx.host_id(), ctx.store().clone());
            transports.insert(ctx.host_id(), ctx.transport().clone());
            let caps = HostCapabilities::new(
                ctx.clock_arc(),
                ctx.rng_source_arc(),
                ctx.tasks().child_group(),
                ctx.transport_arc(),
                ctx.store_arc(),
            );
            let cfg = workload_host_config(ctx.peer_id().clone())
                .with_cache_policy(CachePolicy::OpportunisticDurable)
                .with_max_retries_per_peer(RETRIES)
                .with_request_timeout(TIMEOUT);
            let (host, handler) =
                trial.wire_host(Host::new(cfg, caps), ctx.store(), ctx.transport_arc());
            if i == READER {
                host.set_known_peers((1..READER).map(peer));
            } else if !ctx.register_handler(handler) {
                return Err(format!("could not register host {i}").into());
            }
            host.start()?;
            hosts.push(Arc::new(host));
        }
        let observer = Stage2Observer::new(stores, transports, true, K, WARMUP.as_nanos());
        let fatal = Arc::default();
        let before = sim.network_telemetry();
        pin(&mut sim, &observer, root, objects)?;
        let policy = schedule();
        let plan = trial.place(
            Initial {
                schedule: &policy,
                end_ns: WARMUP.as_nanos() + edits as u64 * EDIT.as_nanos() + REPAIR.as_nanos(),
                publisher: 0,
                holders: BTreeSet::from([0]),
                roots: std::slice::from_ref(root),
            },
            &hosts,
            &observer,
            &fatal,
            &mut sim,
        )?;
        let mut cluster = Self {
            sim,
            hosts,
            trial,
            plan,
            observer,
            fatal,
        };
        let warmup = cluster.window(before, WARMUP)?;
        Ok((cluster, warmup))
    }

    pub fn publisher(&self) -> Arc<Host> {
        Arc::clone(&self.hosts[0])
    }

    pub fn reader(&self) -> Arc<Host> {
        Arc::clone(&self.hosts[READER])
    }

    pub fn edit(&mut self, number: usize, root: &Cid, objects: &Objects) -> Result<Window, Error> {
        if !self.at_target() {
            return Err("cannot measure an edit against an unconverged parent".into());
        }
        let before = self.sim.network_telemetry();
        pin(&mut self.sim, &self.observer, root, objects)?;
        let index = self.plan.prepare(0, std::slice::from_ref(root), None)?;
        if number == LOSS_EDIT {
            self.sim
                .inject_next_fault(None, None, Some(OP_GET_OBJECT), SimFaultAction::SilentDrop);
        }
        let plan = Arc::clone(&self.plan);
        self.sim
            .block_on(async move { plan.committed(0, index).await })??;
        self.window(before, EDIT)
    }

    pub fn lose_publisher(&mut self) -> Result<Window, Error> {
        let before = self.sim.network_telemetry();
        let id = HostId::new(0);
        self.observer.record_pre_departure_safety_check(id);
        self.sim.depart_host(id)?;
        self.plan.departed(0, &[id], K)?;
        self.window(before, REPAIR)
    }

    /// Each catalog entry is a set, updated only *after* successful admission
    /// and flush. Require every retained covering and every external directory.
    fn at_target(&self) -> bool {
        let catalog = self.trial.catalog.lock().expect("catalog poisoned");
        !catalog.editions.is_empty()
            && catalog.holders.values().all(|hosts| hosts.len() >= K)
            && catalog.indexes.values().all(|hosts| hosts.len() >= K)
    }

    fn verify_copies(&mut self) -> Result<(), Error> {
        let claims = {
            let catalog = self.trial.catalog.lock().expect("catalog poisoned");
            for index in &catalog.editions {
                if !index.shard_ids().all(|id| catalog.holders.contains_key(id)) {
                    return Err("missing shard assignment".into());
                }
                let providers = catalog
                    .indexes
                    .get(index.edition_root())
                    .ok_or("missing index assignment")?;
                for &i in providers {
                    let store = self.sim.host_store(HostId::new(i as u64))?;
                    if !records(index).all(|r| r.local(&store)) {
                        return Err(format!("unflushed or incorrect index on host {i}").into());
                    }
                }
            }
            catalog.holders.clone()
        };
        let hosts = self.hosts.clone();
        self.sim.block_on(async move {
            for (id, copies) in claims {
                for i in copies {
                    if !hosts[i].is_shard_durably_retained(&id).await? {
                        return Err(format!("unverified shard {id:?} on host {i}").into());
                    }
                }
            }
            Ok::<_, Error>(())
        })?
    }

    pub fn storage(&mut self) -> Result<Json, Error> {
        if let Some(error) = self.fatal.lock().expect("fatal error lock poisoned").take() {
            return Err(error.into());
        }
        let ids = self.sim.host_ids();
        let safety = verify_safety_invariants(&mut self.sim, &ids, &self.observer, 0)?;
        if !safety.all_passed() {
            return Err(format!("full-copy safety failure: {safety:?}").into());
        }
        self.trial.capture(&self.sim, &ids)?;
        let catalog = self.trial.catalog.lock().expect("catalog poisoned");
        let mut storage = report::storage(&catalog.totals, &safety.honest_host_checks);
        let mut pins = 0;
        let mut pin_bytes = 0;
        for host in &safety.honest_host_checks {
            let store = self.sim.host_store(HostId::new(host.host_id))?;
            for cid in store.durable_pinned_cids() {
                pins += 1;
                pin_bytes += pin_record_bytes(&cid);
            }
        }
        if let Json::Object(fields) = &mut storage {
            fields.insert("pins".into(), Json::uint(pins));
            fields.insert("pin_bytes".into(), Json::uint(pin_bytes));
        }
        Ok(storage)
    }

    /// Observe exact event instants without scheduling polling timers. Even a
    /// fast arm waits out its whole reserved window before the next edit.
    fn window(
        &mut self,
        before: NetworkTelemetrySnapshot,
        duration: DurationNs,
    ) -> Result<Window, Error> {
        let start = self.sim.now();
        let deadline = start.saturating_add(duration);
        while !self.at_target() && self.sim.next_event_time().is_some_and(|at| at <= deadline) {
            self.sim.step()?;
        }
        let reached = self.at_target();
        if !reached {
            self.sim.run_until(deadline)?;
        }
        let elapsed_ns = reached.then(|| self.sim.now().as_nanos() - start.as_nanos());
        let after = self.sim.network_telemetry();
        let bytes_to_target = reached.then(|| after.total_tx_bytes() - before.total_tx_bytes());
        if reached {
            self.verify_copies()?;
        }
        self.sim.run_until(deadline)?;
        if self.sim.network_telemetry() != after {
            return Err("unexpected traffic after full-copy convergence".into());
        }
        let storage = self.storage()?;
        let catalog = self.trial.catalog.lock().expect("catalog poisoned");
        let observations = object([
            ("start_ns", Json::uint(start.as_nanos())),
            ("deadline_ns", Json::uint(deadline.as_nanos())),
            ("converged", Json::Bool(reached)),
            ("time_to_target_ns", Json::opt_uint(elapsed_ns)),
            ("bytes_to_target", Json::opt_uint(bytes_to_target)),
            ("observed", traffic(&before, &after)?),
            (
                "shards_below_target",
                Json::uint(
                    catalog
                        .holders
                        .values()
                        .filter(|hosts| hosts.len() < K)
                        .count() as u64,
                ),
            ),
            (
                "indexes_below_target",
                Json::uint(
                    catalog
                        .indexes
                        .values()
                        .filter(|hosts| hosts.len() < K)
                        .count() as u64,
                ),
            ),
            (
                "min_shard_copies",
                Json::opt_uint(catalog.holders.values().map(|s| s.len() as u64).min()),
            ),
            (
                "min_index_copies",
                Json::opt_uint(catalog.indexes.values().map(|s| s.len() as u64).min()),
            ),
            ("storage", storage),
        ]);
        Ok(Window {
            elapsed_ns,
            bytes_to_target,
            observations,
        })
    }

    pub fn covering(&self, root: &Cid, objects: &Objects) -> Result<(Json, u64), Error> {
        let catalog = self.trial.catalog.lock().expect("catalog poisoned");
        let (index, earlier) = catalog.editions.split_last().ok_or("missing covering")?;
        let prior = earlier.last().map(AsRef::as_ref);
        if prior.is_some_and(|previous| previous.edition_root() == root) {
            return Err("no-op edit in full-copy trial".into());
        }
        // The fresh fold need not choose the same shard IDs as the incremental
        // fold. Neither may substitute a root or omit any reachable object.
        let check = |partition: &Partition| {
            let owned: BTreeSet<_> = partition.cuts().iter().flat_map(|c| &c.owned).collect();
            partition.coverage().edition_root == *root && owned.into_iter().eq(objects.keys())
        };
        let fresh = partition_dag(root, objects, self.trial.arm.cuts)?;
        if index.edition_root() != root || !check(&fresh) || !check(index.partition()) {
            return Err("shard coverage changed the cited edition".into());
        }
        let report::Covering {
            mut row,
            added,
            new_pages,
            new_page_bytes,
        } = report::covering(root, index, prior, false);
        if let Json::Object(fields) = &mut row {
            fields.insert("new_shards".into(), Json::uint(added));
            fields.insert("new_manifest_pages".into(), Json::uint(new_pages));
            fields.insert("new_manifest_bytes".into(), Json::uint(new_page_bytes));
            fields.insert(
                "fresh_covering_root".into(),
                Json::string(fresh.coverage().edition_root.to_text()),
            );
            fields.insert(
                "fresh_shard_count".into(),
                Json::uint(fresh.cuts().len() as u64),
            );
            fields.insert(
                "new_descriptor_bytes".into(),
                Json::uint(
                    index
                        .partition()
                        .cuts()
                        .iter()
                        .filter(|cut| index.added().contains(cut.shard.shard_id()))
                        .map(|c| c.shard.descriptor_bytes().len() as u64)
                        .sum(),
                ),
            );
        }
        Ok((row, added))
    }

    pub fn finish(&self) -> Json {
        for host in &self.hosts {
            host.shutdown();
        }
        let catalog = self.trial.catalog.lock().expect("catalog poisoned");
        object([
            (
                "trace_fingerprint",
                Json::string(self.sim.trace_fingerprint().to_hex()),
            ),
            ("failed_pulls", Json::uint(catalog.failed_pulls)),
            ("lookup_failures", Json::uint(catalog.lookup_failures)),
            (
                "read_index_round_trips",
                Json::uint(catalog.read_metadata_round_trips),
            ),
            (
                "total_tx_bytes",
                Json::uint(self.sim.network_telemetry().total_tx_bytes()),
            ),
        ])
    }
}
