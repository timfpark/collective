//! Bounded in-process delivery. Both copies follow only verified links;
//! application probes run against the second copy with the helper reachable.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use collective_host::{CachePolicy, GetObjectRequest, Host, OP_GET_OBJECT};
use collective_object::{Cid, ObjectKey};
use collective_runtime::DeterministicRngExt;
use collective_sim::{
    FaultCallContext, FaultDecision, HostConfig, HostContext, NetworkFaultHook, SimConfig,
    Simulator,
};
use collective_transport::CallKind;

use super::fixture::{Edition, controls, probe};
use super::{Error, GAP, Json, object};
use crate::config::LinkProfileConfig;
use crate::read_sim::{COHORT, host};

pub(super) const BUDGET: u64 = 1 << 20;

pub(super) struct Run {
    pub probes: Json,
    pub costs: Json,
    pub audit: Json,
    pub trace: String,
}

struct Node {
    ctx: HostContext,
    host: Host,
}

impl Node {
    fn new(
        sim: &mut Simulator,
        profile: &LinkProfileConfig,
        cohort: &str,
        cache: CachePolicy,
    ) -> Result<Self, Error> {
        let (link, reachability) = profile.resolve_cohort(Some(cohort), None)?;
        let ctx = sim.add_host(
            HostConfig::new(BUDGET)
                .with_network_profile(link)
                .with_reachability(reachability),
        )?;
        let host = host(&ctx, 0, cache)?;
        Ok(Self { ctx, host })
    }

    fn requests(&self) -> u64 {
        self.ctx.transport().telemetry().requests_sent
    }

    async fn retain(&self, root: &Cid) -> Result<(u64, u64), Error> {
        let store = self.ctx.store();
        let previous = store.usage_snapshot().durable_object_bytes;
        let before = self.ctx.transport().telemetry();
        let copy = self.host.fetch_dag_subtree_bytes(root, Some(7)).await?;
        self.host.store().pin_object(root).await?;
        self.host.store().flush().await?;
        let after = self.ctx.transport().telemetry();
        let requests = after.requests_sent - before.requests_sent;
        let bytes = after.rx_bytes - before.rx_bytes;
        if !copy.complete
            || copy.visited_cids.len() != 7
            || !copy
                .visited_cids
                .iter()
                .all(|cid| store.contains_durable_object(cid))
            || !store.durable_pinned_cids().contains(root)
            || requests != copy.telemetry.remote_fetches
            || requests + copy.telemetry.local_hits != 7
            || bytes != copy.telemetry.bytes_fetched
            || previous + bytes != store.usage_snapshot().durable_object_bytes
        {
            return Err("[INVARIANT_FAIL] incomplete blind retention".into());
        }
        Ok((requests, bytes))
    }
}

#[derive(Default)]
struct Wire(Mutex<Vec<FaultCallContext>>);

impl NetworkFaultHook for Wire {
    fn on_call(&self, call: &FaultCallContext) -> FaultDecision {
        self.0.lock().expect("access wire lock").push(call.clone());
        FaultDecision::PassThrough
    }
}

struct Delivery {
    requests: u64,
    bytes: u64,
    envelope_sent: u64,
}

impl Wire {
    fn requests_for(&self, cid: &Cid) -> u64 {
        let request = GetObjectRequest::new(cid.clone()).encode();
        self.0
            .lock()
            .expect("access wire lock")
            .iter()
            .filter(|call| call.op == OP_GET_OBJECT && call.payload == request)
            .count() as u64
    }

    async fn copy(&self, helper: &Node, reader: &Node, envelope: &Cid) -> Result<Delivery, Error> {
        let before = self.requests_for(envelope);
        let (requests, bytes) = helper.retain(envelope).await?;
        let second = reader.retain(envelope).await?;
        if second != (requests, bytes) {
            return Err("inconsistent retained copies".into());
        }
        let sends = self.requests_for(envelope) - before;
        Ok(Delivery {
            requests: requests + second.0,
            bytes: bytes + second.1,
            envelope_sent: sends * reader.host.store().object_size(envelope).await?,
        })
    }
}

impl Delivery {
    fn json(&self, edition: &Edition) -> Json {
        object([
            ("recipients", Json::uint(edition.recipients)),
            ("dag_bytes_written", Json::uint(edition.dag_bytes)),
            ("commit_bytes_written", Json::uint(edition.commit_bytes)),
            ("envelope_bytes_written", Json::uint(edition.envelope_bytes)),
            ("envelope_bytes_sent", Json::uint(self.envelope_sent)),
            ("copy_requests", Json::uint(self.requests)),
            ("copy_response_bytes", Json::uint(self.bytes)),
        ])
    }
}

// The sorted set borrows the generated keys. No key, object or frame is
// serialized in the evidence. This detects literal disclosure only.
pub(super) fn disclosed(bytes: &[u8], keys: &BTreeSet<&[u8]>) -> bool {
    bytes
        .windows(ObjectKey::RECOMMENDED_LEN)
        .any(|window| keys.contains(window))
}

struct Traffic {
    requests: u64,
    request_bytes: u64,
    response_bytes: u64,
    disclosures: u64,
    objects: u64,
}

impl Wire {
    /// GetObject replies are the exact CID-verified objects. Check each
    /// distinct reply once and reconcile all sends, including repeats.
    async fn check(&self, nodes: [&Node; 4], keys: &BTreeSet<&[u8]>) -> Result<Traffic, Error> {
        if keys
            .iter()
            .any(|key| key.len() != ObjectKey::RECOMMENDED_LEN)
        {
            return Err(GAP.into());
        }
        let calls = std::mem::take(&mut *self.0.lock().expect("access wire lock"));
        let mut by_cid = BTreeMap::new();
        let mut request_bytes = 0;
        let mut disclosures = 0;
        for call in &calls {
            let get = GetObjectRequest::decode(&call.payload).map_err(|_| GAP)?;
            if call.kind != CallKind::Request
                || call.op != OP_GET_OBJECT
                || get.encode() != call.payload
            {
                return Err(GAP.into());
            }
            disclosures += u64::from(disclosed(&call.payload, keys));
            request_bytes += call.payload.len() as u64;
            *by_cid.entry(get.into_cid()).or_insert(0u64) += 1;
        }
        let source = nodes[0];
        let objects = source.ctx.store().durable_object_cids();
        let mut response_bytes = 0;
        for cid in &objects {
            let bytes = source.host.store().get_object(cid).await?;
            disclosures += u64::from(disclosed(&bytes, keys));
            response_bytes += (bytes.len() as u64) * by_cid.remove(cid).ok_or(GAP)?;
        }
        let (mut requests, mut received, mut sent) = (0, 0, 0);
        for node in nodes {
            let t = node.ctx.transport().telemetry();
            if t.requests_succeeded != t.requests_sent
                || t.streams_opened + t.streams_open_failed != 0
            {
                return Err(GAP.into());
            }
            requests += t.requests_sent;
            received += t.rx_bytes;
            sent += t.tx_bytes;
        }
        if !by_cid.is_empty()
            || calls.len() as u64 != requests
            || sent != received
            || sent != request_bytes + response_bytes
        {
            return Err(GAP.into());
        }
        Ok(Traffic {
            requests,
            request_bytes,
            response_bytes,
            disclosures,
            objects: objects.len() as u64,
        })
    }
}

pub(super) fn run(seed: u64, input: &str, size: usize) -> Result<Run, Error> {
    let profile = LinkProfileConfig::parse_str(input)?;
    let mut sim = Simulator::new(SimConfig::new(seed).with_max_steps(100_000));
    let dual = profile.name == "dual";
    let provider = if dual { "fiber" } else { COHORT };
    let source = Node::new(&mut sim, &profile, provider, CachePolicy::Disabled)?;
    let helper = Node::new(&mut sim, &profile, provider, CachePolicy::Opportunistic)?;
    let reader = Node::new(&mut sim, &profile, COHORT, CachePolicy::Opportunistic)?;
    let cold = Node::new(
        &mut sim,
        &profile,
        if dual { "tor" } else { COHORT },
        CachePolicy::Disabled,
    )?;
    for node in [&source, &helper] {
        if !node.ctx.register_handler(node.host.peer_handler()) {
            return Err("cannot register simulated object source".into());
        }
    }
    helper.host.set_known_peers([source.ctx.peer_id().clone()]);
    for node in [&reader, &cold] {
        node.host.set_known_peers([helper.ctx.peer_id().clone()]);
    }
    let wire = Arc::new(Wire::default());
    sim.add_fault_hook(wire.clone());
    let mut rng = sim.scenario_rng().derive_chacha("retained-access-members");
    let members: Vec<_> = (0..size)
        .map(|_| ObjectKey::from_array(rng.fill_array()))
        .collect();
    let (probes, costs, audit) = sim.block_on(async move {
        let nodes = [&source, &helper, &reader, &cold];
        let local_requests = || reader.requests() + helper.requests();
        let first = Edition::save(&source.host, &members, None).await?;
        let initial = wire.copy(&helper, &reader, &first.envelope).await?;
        let start = local_requests();
        let before = probe(&reader.host, &helper.host, &members, &first, None).await?;
        let mut offline = local_requests() - start;

        let next = Edition::save(&source.host, &members[..size - 1], Some(&first)).await?;
        let update = wire.copy(&helper, &reader, &next.envelope).await?;
        let start = local_requests();
        let prior = probe(&reader.host, &helper.host, &members, &first, None).await?;
        let current = probe(&reader.host, &helper.host, &members, &next, Some(&first)).await?;
        let (downgrade, corrupt) = controls(&reader.host, reader.ctx.store(), &next).await?;
        offline += local_requests() - start;

        let start = cold.requests();
        let control = next.cold_open(&cold.host, None).await?;
        if control != cold.requests() - start {
            return Err(GAP.into());
        }
        let start = cold.requests();
        let wrapped = next.cold_open(&cold.host, Some(&members[0])).await?;
        if wrapped != cold.requests() - start {
            return Err(GAP.into());
        }
        let mut keys: BTreeSet<_> = members.iter().map(ObjectKey::as_bytes).collect();
        for (_, reference) in first.encrypted().chain(next.encrypted()) {
            keys.insert(
                reference
                    .key()
                    .ok_or("unencrypted edition object")?
                    .as_bytes(),
            );
        }
        let traffic = wire.check(nodes, &keys).await?;
        let over_budget = nodes
            .iter()
            .filter(|n| !n.ctx.store().usage_snapshot().is_within_budget())
            .count();
        let pinned = source.ctx.store().durable_pinned_cids();
        let mut lost = first
            .publisher_pins()
            .into_iter()
            .chain(next.publisher_pins())
            .filter(|cid| !pinned.contains(*cid))
            .count() as u64;
        for node in [&helper, &reader] {
            let pins = node.ctx.store().durable_pinned_cids();
            for cid in [&first.envelope, &next.envelope] {
                lost += u64::from(!pins.contains(cid));
            }
        }
        let probes = object([
            ("before_edit", before),
            ("old_after_edit", prior),
            ("new_after_edit", current),
        ]);
        let costs = object([
            ("initial", initial.json(&first)),
            ("update", update.json(&next)),
            (
                "edit_bytes_written",
                Json::uint(next.dag_bytes + next.commit_bytes),
            ),
            (
                "edit_bytes_sent",
                Json::uint(update.bytes.checked_sub(update.envelope_sent).ok_or(GAP)?),
            ),
            ("control_open_requests", Json::uint(control)),
            ("envelope_open_requests", Json::uint(wrapped)),
            (
                "incremental_round_trips",
                Json::uint(wrapped.checked_sub(control).ok_or(GAP)?),
            ),
            ("retained_read_requests", Json::uint(offline)),
            ("peer_requests", Json::uint(traffic.requests)),
            ("request_bytes", Json::uint(traffic.request_bytes)),
            ("response_bytes", Json::uint(traffic.response_bytes)),
        ]);
        let audit = object([
            ("corrupt_checks", Json::uint(1)),
            ("corrupt_accepted_count", Json::uint(corrupt)),
            ("downgrade_checks", Json::uint(1)),
            ("downgrade_accepted_count", Json::uint(downgrade)),
            ("clear_key_disclosures", Json::uint(traffic.disclosures)),
            ("keys_checked", Json::uint(keys.len() as u64)),
            ("objects_checked", Json::uint(traffic.objects)),
            ("requests_checked", Json::uint(traffic.requests)),
            ("storage_budget_violations", Json::uint(over_budget as u64)),
            ("pinned_eviction_count", Json::uint(lost)),
        ]);
        for node in nodes {
            node.host.shutdown();
        }
        Ok::<_, Error>((probes, costs, audit))
    })??;
    Ok(Run {
        probes,
        costs,
        audit,
        trace: sim.trace_fingerprint().to_hex(),
    })
}
