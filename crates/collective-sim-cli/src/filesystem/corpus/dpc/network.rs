//! Three full copies, with custody changes only at verified flush barriers.
//! There is no shard directory, discovery traffic or background replicator.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;

use collective_host::{CachePolicy, Host};
use collective_object::Cid;
use collective_runtime::DurationNs;
use collective_sim::{HostConfig, HostContext, Simulator};
use collective_storage::{LocalStore, pin_record_bytes};
use collective_transport::TransportKind;

use super::super::gate::observations::number;
use super::super::graph::Objects;
use super::super::{Fault, reads::object_fault};
use super::{
    COPIES, EDIT_S, HOSTS, INITIAL_S, Json, REPAIR_S, Result, Trial, WIDTH, count, object, ratio,
    reads,
};
use crate::read_sim::{host, host_with_transport};
use crate::runner::{AttemptScopedTransport, during};
use crate::stage2::storage::{Charges, Role};
use crate::traffic::{Origin, Probe};

pub(super) fn client(ctx: &HostContext, probe: &Probe, cache: CachePolicy) -> Result<Host> {
    let transport = AttemptScopedTransport::new(ctx.transport().clone())
        .with_monitor(probe.monitor(ctx.clock().clone(), false));
    host_with_transport(
        ctx,
        super::super::reads::RETRIES,
        cache,
        Arc::new(transport),
    )
}

fn serve(ctx: &HostContext) -> Result<Host> {
    let source = host(ctx, 0, CachePolicy::Disabled)?;
    if !ctx.register_handler(source.peer_handler()) {
        return Err("could not register DPC-5 source".into());
    }
    Ok(source)
}

async fn pin(ctx: &HostContext, roots: &[Cid]) -> Result<()> {
    for root in roots {
        ctx.store().pin_object(root).await?;
    }
    ctx.store().flush().await?;
    Ok(())
}

fn write(sim: &mut Simulator, ctx: &HostContext, batch: Objects, pins: Vec<Cid>) -> Result<()> {
    let ctx = ctx.clone();
    sim.block_on(async move {
        for (cid, raw) in batch {
            cid.verify_raw_bytes(&raw)?;
            ctx.store().put_object(&cid, raw).await?;
        }
        pin(&ctx, &pins).await
    })?
}

/// Only a bare starting point and host-verified links guide the pull.
/// Never hand a replica the answer key, ordered file parts or a missing set.
async fn pull(ctx: HostContext, reader: Arc<Host>, roots: Vec<Cid>) -> Result<()> {
    let mut seen = ctx.store().durable_object_cids();
    let mut pending: VecDeque<_> = roots.iter().cloned().collect();
    while !pending.is_empty() {
        let mut wave = Vec::new();
        while wave.len() < WIDTH
            && let Some(cid) = pending.pop_front()
        {
            if seen.insert(cid.clone()) {
                wave.push(cid);
            }
        }
        let mut running: Vec<_> = wave
            .iter()
            .map(|cid| Box::pin(reader.fetch_object_bytes(cid)))
            .collect();
        while !running.is_empty() {
            let (index, fetched) = poll_fn(|cx| {
                for (i, f) in running.iter_mut().enumerate() {
                    if let Poll::Ready(result) = f.as_mut().poll(cx) {
                        return Poll::Ready((i, result));
                    }
                }
                Poll::Pending
            })
            .await;
            drop(running.remove(index));
            pending.extend(fetched?.links().iter().cloned());
        }
    }
    pin(&ctx, &roots).await
}

#[derive(Default)]
struct Inventory {
    objects: Objects,
    pins: BTreeSet<Cid>,
}

impl Inventory {
    fn check(&self, ctx: &HostContext) -> Result<()> {
        let store = ctx.store();
        let usage = store.usage_snapshot();
        if !usage.is_within_budget()
            || usage.has_unflushed_changes
            || store.durable_pinned_cids() != self.pins
            || store.durable_object_cids().iter().ne(self.objects.keys())
            || self
                .objects
                .iter()
                .any(|(cid, raw)| store.get_durable_object(cid).as_ref() != Some(raw))
            || usage.durable_metadata_bytes != self.pins.iter().map(pin_record_bytes).sum()
        {
            return Err("lost pin, incomplete or changed copy, or disk budget violation".into());
        }
        Ok(())
    }

    fn bill(&self, ctx: &HostContext, trial: &Trial, current: &BTreeSet<Cid>) -> Result<Charges> {
        let roles: BTreeMap<_, _> = self
            .objects
            .keys()
            .map(|cid| {
                let role = match trial.body.get(cid) {
                    Some(&bytes) => Role::Leaf {
                        current: current.contains(cid),
                        bytes,
                    },
                    None => Role::Framing,
                };
                (cid, role)
            })
            .collect();
        let bill = Charges::snapshot(ctx.store(), &roles, None)?;
        if bill.unknown != 0 {
            return Err("corrupt or unattributed durable bytes".into());
        }
        Ok(bill)
    }
}

#[derive(Default)]
struct Disk {
    at: u64,
    last: Charges,
    integral: Charges,
}

impl Disk {
    fn replace(&mut self, at: u64, bill: Charges) -> Result<()> {
        let ns = at
            .checked_sub(self.at)
            .ok_or("storage clock went backwards")?;
        self.integral.accrue(&self.last, ns.into());
        self.at = at;
        self.last = bill;
        Ok(())
    }
}

fn window(sim: &mut Simulator, start: u64, seconds: u64, before: u64, useful: u64) -> Result<Json> {
    let elapsed = sim.now().as_nanos() - start;
    let bytes = sim.network_telemetry().total_tx_bytes() - before;
    let budget = DurationNs::from_secs(seconds).as_nanos();
    let on_time = elapsed <= budget;
    if on_time {
        sim.run_for(DurationNs::from_nanos(budget - elapsed))?;
    }
    Ok(object([
        ("deadline_s", Json::uint(seconds)),
        ("met", Json::Bool(on_time)),
        ("converged_ns", Json::opt_uint(on_time.then_some(elapsed))),
        ("observed_ns", Json::uint(elapsed)),
        ("sender_bytes", Json::uint(bytes)),
        ("per_useful_byte", ratio(bytes, useful)),
    ]))
}

pub(super) fn run(
    trial: &Arc<Trial>,
    config: &HostConfig,
    transport: TransportKind,
    seed: u64,
) -> Result<Json> {
    let mut sim = Simulator::with_seed(seed);
    let sites = (0..HOSTS)
        .map(|_| sim.add_host(config.clone()))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let [publisher, first, second, spare, browse, restore] = sites.as_slice() else {
        return Err("incorrect DPC-5 topology".into());
    };
    let source = serve(publisher)?;
    let probe = Probe::default();
    let start = sim.network_telemetry();
    let mut replicas = Vec::new();
    for site in [first, second] {
        let reader = client(site, &probe, CachePolicy::Opportunistic)?;
        reader.set_known_peers([publisher.peer_id().clone()]);
        replicas.push(Arc::new(reader));
    }
    let mut disks: [Disk; HOSTS] = std::array::from_fn(|_| Disk::default());
    let mut inventory = Inventory::default();
    let mut useful = 0;
    let mut prior_time = 0;
    let mut useful_ns = 0u128;
    let mut windows = BTreeMap::new();
    let mut edits = 0;
    let (mut initial_tx, mut edit_tx) = (0, 0);
    for step in &trial.steps {
        let at = sim.now().as_nanos();
        useful_ns += u128::from(at - prior_time) * u128::from(useful);
        prior_time = at;
        useful += step.useful;
        // Publishing changes which older content is history-only immediately,
        // even on helpers that have not received the new objects yet.
        let prior = inventory.bill(first, trial, &step.members)?;
        for disk in &mut disks[1..COPIES] {
            disk.replace(at, prior.clone())?;
        }
        let before = sim.network_telemetry().total_tx_bytes();
        let batch: Objects = step
            .new
            .iter()
            .map(|cid| (cid.clone(), trial.objects[cid].clone()))
            .collect();
        inventory.objects.extend(batch.clone());
        inventory.pins.extend(step.pins.iter().cloned());
        write(&mut sim, publisher, batch, step.pins.clone())?;
        inventory.check(publisher)?;
        let bill = inventory.bill(publisher, trial, &step.members)?;
        disks[0].replace(at, bill.clone())?;
        let (origin, budget) = if step.edit {
            edits += 1;
            (Origin::Edit(edits), EDIT_S)
        } else {
            (Origin::Initial, INITIAL_S)
        };
        let hook = (step.id == "prepend").then(|| {
            sim.add_fault_hook(object_fault(
                first.host_id(),
                step.pins[0].clone(),
                Fault::DropOnce,
                Default::default(),
            ))
        });
        for (i, reader) in replicas.iter().enumerate() {
            let site = &sites[i + 1];
            let fetch = pull(site.clone(), Arc::clone(reader), step.pins.clone());
            sim.block_on(async move { during(origin, fetch).await })??;
            // Reuse the classification only after exact disk and pin equality.
            inventory.check(site)?;
            disks[i + 1].replace(sim.now().as_nanos(), bill.clone())?;
        }
        if hook.is_some_and(|id| !sim.remove_fault_hook(id)) {
            return Err("lost edit fault".into());
        }
        let placement = window(&mut sim, at, budget, before, step.change)?;
        let sent = number(&placement, "sender_bytes")?;
        if step.edit {
            edit_tx += sent;
        } else {
            initial_tx += sent;
        }
        windows.insert(step.id.into(), placement);
    }
    if inventory.objects != trial.objects {
        return Err("unpublished archive bytes".into());
    }
    let reads = reads::run(&mut sim, trial, &probe, publisher, spare, browse, transport)?;
    for replica in replicas {
        replica.shutdown();
    }
    source.shutdown();
    let loss = sim.now().as_nanos();
    sim.depart_host(publisher.host_id())?;
    disks[0].replace(loss, Charges::default())?;
    if !publisher.store().is_destroyed()
        || publisher.store().usage_snapshot().durable_bytes() != 0
        || spare.store().usage_snapshot().live_bytes() != 0
    {
        return Err("departure or clean repair target not enforced".into());
    }
    let before = sim.network_telemetry().total_tx_bytes();
    let helper = sim.crash_and_restart_host(first.host_id())?;
    inventory.check(&helper)?;
    let server = serve(&helper)?;
    let replacement = sim.crash_and_restart_host(spare.host_id())?;
    let reader = Arc::new(client(&replacement, &probe, CachePolicy::Opportunistic)?);
    reader.set_known_peers([helper.peer_id().clone()]);
    let roots = trial
        .steps
        .iter()
        .flat_map(|step| step.pins.iter().cloned())
        .collect();
    let repair = pull(replacement.clone(), reader.clone(), roots);
    sim.block_on(async move { during(Origin::Maintenance, repair).await })??;
    reader.shutdown();
    server.shutdown();
    for site in [&helper, second, &replacement] {
        inventory.check(site)?;
    }
    let bill = disks[1].last.clone();
    disks[3].replace(sim.now().as_nanos(), bill)?;
    let repair = window(&mut sim, loss, REPAIR_S, before, useful)?;
    let wire = probe.finish_batch(&start, &sim.network_telemetry())?;
    if wire.retries != 2
        || wire.not_found != 2
        || wire.failed != 5
        || number(&wire.category_tx, "unattributed")? != 0
        || number(&wire.category_tx, "initial_placement")? != initial_tx
        || number(&wire.category_tx, "incremental_edit")? != edit_tx
        || number(&wire.category_tx, "user_read")? != reads.tx
        || number(&wire.category_tx, "maintenance_repair")? != number(&repair, "sender_bytes")?
    {
        return Err("wire attribution, fault or retry mismatch".into());
    }
    let end = sim.now().as_nanos();
    useful_ns += u128::from(end - prior_time) * u128::from(useful);
    let mut total = Charges::default();
    for disk in &mut disks {
        disk.replace(end, Charges::default())?;
        total.accrue(&disk.integral, 1);
    }
    // The new device imports the actual repaired copy, not the input map.
    let offline = sim.network_telemetry();
    let store = replacement.store();
    let saved = store
        .durable_object_cids()
        .into_iter()
        .map(|cid| {
            let raw = store
                .get_durable_object(&cid)
                .ok_or("missing offline backup object")?;
            Ok((cid, raw))
        })
        .collect::<Result<Objects>>()?;
    write(
        &mut sim,
        restore,
        saved,
        store.durable_pinned_cids().into_iter().collect(),
    )?;
    let device = sim.crash_and_restart_host(restore.host_id())?;
    inventory.check(&device)?;
    let verified = reads::recover(trial, &device)?;
    if offline != sim.network_telemetry() {
        return Err("offline recovery used the network".into());
    }
    Ok(object([
        (
            "trace_fingerprint",
            Json::string(sim.trace_fingerprint().to_hex()),
        ),
        ("copies", count(COPIES)),
        ("placement", Json::Object(windows)),
        ("repair", repair),
        ("recovered_requests", count(verified)),
        ("recovery_wire_bytes", Json::uint(0)),
        (
            "offline_import_bytes",
            Json::uint(device.store().usage_snapshot().durable_object_bytes),
        ),
        ("reads", Json::Array(reads.rows)),
        ("reader_cache_byte_ns", Json::uint128(reads.cache_ns)),
        ("wire", wire.details),
        ("category_tx", wire.category_tx),
        ("wire_per_useful_byte", ratio(wire.wire.tx_bytes, useful)),
        (
            "wire_plus_new_cards_per_useful_byte",
            ratio(wire.wire.tx_bytes + trial.grants.card_bytes as u64, useful),
        ),
        ("end_ns", Json::uint(end)),
        ("u_corpus_byte_ns", Json::uint128(useful_ns)),
        ("custody", total.json()),
        (
            "custody_per_disk",
            Json::Array(disks.iter().map(|d| d.integral.json()).collect()),
        ),
        (
            "storage_per_useful_byte",
            Json::float((total.durable() + reads.cache_ns) as f64 / useful_ns as f64),
        ),
    ]))
}
