//! Topic 036 T1/T2: two controls and an opt-in pipeline, one admission each.
//! All departures are absolute offsets from admission start, not triggered by
//! observing a particular arm's progress. No setup or replay enters a sample.

mod audit;
mod fixture;
mod report;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use collective_host::{
    Host, HostCapabilities, PeerShardFetchSource, ShardAdmissionError, ShardAdmissionOptions,
    ShardFetchSource, ShardIntakeCaps, ShardRetentionStatus,
};
use collective_object::FormatPolicy;
use collective_runtime::{Clock, DurationNs};
use collective_sim::{
    HostConfig as SimHostConfig, HostContext, HostId, NetworkProfile, Simulator, TraceEventKind,
    TraceFingerprint,
};
use collective_transport::{ReachabilityMode, TransportError, TransportKind};

use crate::config::LoadedLinkProfile;
use crate::experiment::PointPull;
use crate::runner::workload_host_config;
use audit::{Calls, Meter, Traffic};
use fixture::Fixture;
pub(crate) use report::execute;

type Error = Box<dyn std::error::Error + Send + Sync>;

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const PROVIDERS: [HostId; 2] = [HostId::new(0), HostId::new(1)];
const READER: HostId = HostId::new(2);
const COHORT: &str = "broadband";
const UPLINK_BPS: u64 = 256_000;
const STORAGE_BYTES: u64 = 192 * 1024;
const MAX_OUTBOUND: usize = 1;
const TIMEOUT: DurationNs = DurationNs::from_secs(5);
const OPTIONS: ShardAdmissionOptions = ShardAdmissionOptions::new()
    .with_intake_caps(ShardIntakeCaps::new().with_max_total_wire_bytes(256 * 1024));
const FIRST_LOSS_MS: u64 = 2300;
const CASES: [(&str, &[u64]); 3] = [
    ("uninterrupted", &[]),
    ("failover", &[FIRST_LOSS_MS]),
    ("exhaustion", &[FIRST_LOSS_MS, 4000]),
];
const ARMS: [Arm; 3] = [Arm::Point, Arm::Stream, Arm::Pipeline];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Arm {
    Point,
    Stream,
    Pipeline,
}

impl Arm {
    fn name(self) -> &'static str {
        match self {
            Self::Point => "point_pull",
            Self::Stream => "single_stream",
            Self::Pipeline => "multi_provider",
        }
    }

    fn outbound_limit(self) -> usize {
        match self {
            Self::Point | Self::Stream => MAX_OUTBOUND,
            Self::Pipeline => PROVIDERS.len(),
        }
    }

    fn source(self, reader: &HostContext) -> Box<dyn ShardFetchSource> {
        let peers = PROVIDERS.map(HostId::to_peer_id);
        let transport = reader.transport_arc();
        match self {
            Self::Point => Box::new(PointPull::new(transport, &peers, TIMEOUT)),
            Self::Stream | Self::Pipeline => Box::new(PeerShardFetchSource::new(
                transport,
                peers.to_vec(),
                Vec::new(),
                TIMEOUT,
                DRAFT,
            )),
        }
    }
}

struct Link {
    config: SimHostConfig,
    transport: TransportKind,
}

impl Link {
    fn new(profile: &LoadedLinkProfile) -> Result<Self, Error> {
        let (mut network, reachability) = profile.config.resolve_cohort(Some(COHORT), None)?;
        let (access, transport) = match (&mut network, profile.config.name.as_str()) {
            (NetworkProfile::Direct(access), "direct") => (access, TransportKind::Sim),
            (NetworkProfile::Tor { access_link, .. }, "tor") => (access_link, TransportKind::Tor),
            _ => return Err("expected direct or Tor-only transfer profile".into()),
        };
        // A fixed upload allowance keeps both cuts inside object bodies
        // despite jitter and circuit setup, even for this small fixture.
        access.uplink_bps = UPLINK_BPS;
        let config = SimHostConfig::new(STORAGE_BYTES)
            .with_network_profile(network)
            .with_reachability(reachability)
            .with_max_concurrent_outbound(MAX_OUTBOUND);
        Ok(Self { config, transport })
    }
}

fn prepare(sim: &mut Simulator, ctx: HostContext, fixture: Arc<Fixture>) -> Result<Host, Error> {
    let host = Host::new(
        workload_host_config(ctx.peer_id().clone()).with_request_timeout(TIMEOUT),
        HostCapabilities::new(
            ctx.clock_arc(),
            ctx.rng_source_arc(),
            ctx.tasks().child_group(),
            ctx.transport_arc(),
            ctx.store_arc(),
        ),
    );
    host.start()?;
    sim.block_on(async move {
        let provider = ctx.host_id() != READER;
        fixture.seed(ctx.store(), provider).await?;
        if provider {
            let outcome = host.admit_built_shard(&fixture.shard, &OPTIONS).await?;
            if !outcome.flushed
                || !outcome.structural_report.is_structurally_complete()
                || !ctx.register_handler(host.peer_handler())
            {
                return Err("could not prepare durable transfer provider".into());
            }
        }
        fixture.check_store(ctx.store(), provider)?;
        Ok(host)
    })?
}

#[derive(Debug, PartialEq, Eq)]
struct Completion {
    verified_ns: u64,
    flushed_ns: u64,
    sha256: String,
}

impl Completion {
    /// The retention write follows the structural audit and precedes flush.
    /// SimLocalStore charges neither operation virtual time. Require both
    /// ordered events; do not infer a successful flush from elapsed time.
    fn observe(
        sim: &Simulator,
        first_event: usize,
        start_ns: u64,
        complete: bool,
        sha256: String,
    ) -> Result<Option<Self>, Error> {
        let mut verified = None;
        let mut flushed = None;
        for (i, event) in sim.trace_events().iter().enumerate() {
            if event.host_id != Some(READER) {
                continue;
            }
            if event.event_kind == TraceEventKind::NetHandlerRegistered {
                return Err("transfer reader registered a serving handler".into());
            }
            if i < first_event {
                continue;
            }
            let elapsed = event.sim_time_ns - start_ns;
            match event.event_kind {
                TraceEventKind::StorePutMetadata if flushed.is_none() => verified = Some(elapsed),
                TraceEventKind::StoreFlush if verified.is_some() && flushed.is_none() => {
                    flushed = Some(elapsed);
                }
                TraceEventKind::StorePutMetadata | TraceEventKind::StoreFlush => {
                    return Err("transfer flushed early or more than once".into());
                }
                _ => {}
            }
        }
        match (complete, verified, flushed) {
            (true, Some(verified_ns), Some(flushed_ns)) => Ok(Some(Self {
                verified_ns,
                flushed_ns,
                sha256,
            })),
            (false, None, None) => Ok(None),
            _ => Err("inconsistent transfer verification and flush milestones".into()),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Run {
    trace: TraceFingerprint,
    elapsed_ns: u64,
    completion: Option<Completion>,
    traffic: Traffic,
    stored_bytes: u64,
}

async fn admit(
    reader: Host,
    meter: Meter<'_>,
    calls: &Calls,
    fixture: &Fixture,
    transport: TransportKind,
) -> Result<(bool, Traffic), Error> {
    let id = fixture.shard.shard_id();
    let before = reader.store().storage_usage().await?;
    let result = reader.admit_shard(id, &meter, &OPTIONS).await;
    let after = reader.store().storage_usage().await?;
    let status = reader.verify_retained_shard(id, &OPTIONS).await?;
    let (complete, telemetry) = match result {
        Ok(out) => {
            if !out.flushed
                || !out.structural_report.is_structurally_complete()
                || !status.is_durable_complete_replica()
                || out.descriptor != *fixture.shard.descriptor()
                || out.deduplicated_objects != fixture.local
                || out.fetched_missing_objects != fixture.missing
                || !out.repaired_corrupt_objects.is_empty()
                || out.accepted_storage_delta_bytes > out.reserved_delta_bytes
                || out.reserved_delta_bytes > before.available_bytes()
                || before.live_bytes() + out.accepted_storage_delta_bytes != after.durable_bytes()
                || out.accepted_object_delta_bytes != out.reserved_missing_object_bytes
                || before.durable_object_bytes + out.accepted_object_delta_bytes
                    != fixture.shard.descriptor().total_bytes()
            {
                return Err(
                    "transfer did not match the reserved, verified and flushed shard".into(),
                );
            }
            (true, out.telemetry)
        }
        Err(ShardAdmissionError::PeerFetchExhausted {
            last_fetch_error: Some(err),
            last_shard_error: None,
            telemetry,
            ..
        }) if err.error == TransportError::Unreachable => {
            if status != ShardRetentionStatus::NotRetained || before != after {
                return Err("exhausted transfer did not roll back cleanly".into());
            }
            (false, *telemetry)
        }
        Err(err) => return Err(err.into()),
    };
    let traffic = meter.audit(fixture, transport, calls, &telemetry)?;
    reader.shutdown();
    Ok((complete, traffic))
}

struct Participants {
    providers: [HostContext; 2],
    hosts: Vec<Host>,
    ctx: HostContext,
    reader: Host,
}

fn prepare_hosts(
    sim: &mut Simulator,
    link: &Link,
    fixture: &Arc<Fixture>,
    arm: Arm,
) -> Result<Participants, Error> {
    let providers = [
        sim.add_host_with_id(PROVIDERS[0], link.config.clone())?,
        sim.add_host_with_id(PROVIDERS[1], link.config.clone())?,
    ];
    let mut hosts = Vec::new();
    for ctx in &providers {
        hosts.push(prepare(sim, ctx.clone(), fixture.clone())?);
    }
    let ctx = sim.add_host_with_id(
        READER,
        link.config
            .clone()
            .with_max_concurrent_outbound(arm.outbound_limit())
            .with_reachability(ReachabilityMode::NatRestricted),
    )?;
    let reader = prepare(sim, ctx.clone(), fixture.clone())?;
    Ok(Participants {
        providers,
        hosts,
        ctx,
        reader,
    })
}

fn run(
    sim: &mut Simulator,
    link: &Link,
    fixture: &Arc<Fixture>,
    arm: Arm,
    losses_ms: &[u64],
) -> Result<Run, Error> {
    let Participants {
        providers,
        hosts,
        ctx,
        reader,
    } = prepare_hosts(sim, link, fixture, arm)?;
    let store = ctx.store().clone();
    let calls = Arc::new(Calls::default());
    sim.add_fault_hook(calls.clone());
    let transport = link.transport;
    let start = sim.now();
    let first_event = sim.trace_len() as usize;
    let inputs = fixture.clone();
    let task = sim.spawn_scenario(async move {
        let meter = Meter::new(arm, &ctx, &providers);
        let result = admit(reader, meter, &calls, &inputs, transport).await;
        (ctx.clock().now(), result)
    })?;
    let mut prior = fixture.local.len() as u64;
    let mut interruptions = 0;
    for (id, &offset) in PROVIDERS.into_iter().zip(losses_ms) {
        sim.run_until(start.saturating_add(DurationNs::from_millis(offset)))?;
        // A faster arm can finish before the second scheduled departure.
        // Keep the schedule fixed, but don't charge an interruption then.
        if arm == Arm::Pipeline && interruptions == 1 && task.is_finished() {
            sim.depart_host(id)?;
            continue;
        }
        let usage = store.usage_snapshot();
        let staged = store.live_object_cids().len() as u64;
        if task.is_finished()
            || !(1..=arm.outbound_limit()).contains(&sim.active_transfer_count())
            || staged <= prior
            || staged >= fixture.shard.descriptor().total_objects()
            || !usage.is_within_budget()
            || store.durable_object_cids() != fixture.local
        {
            return Err(format!("expected a partially staged shard at {offset} ms").into());
        }
        prior = staged;
        interruptions += 1;
        sim.depart_host(id)?;
    }
    let (stopped, admission) = sim.block_on(task)??;
    let (complete, traffic) = admission?;
    let stopped_ns = stopped.saturating_duration_since(start).as_nanos();
    for host in hosts {
        host.shutdown();
    }
    let network = sim.network_telemetry();
    let reader = network.host(READER).ok_or("missing reader telemetry")?;
    if sim.active_transfer_count() != 0
        || sim.host_outbound_available_permits(READER)? != Some(arm.outbound_limit())
        || sim.host_accepts_inbound(READER)?
        || reader.requests_received != 0
        || reader.streams_received != 0
        || network.total_tx_bytes() != traffic.wire_bytes
    {
        return Err("unexpected inbound, outstanding or unaccounted transfer traffic".into());
    }
    if traffic.interruptions != interruptions {
        return Err("departure did not interrupt the expected stream".into());
    }
    if (interruptions > 0 || arm == Arm::Pipeline) && traffic.objects_by_provider.contains(&0) {
        return Err("source loss did not exercise both providers".into());
    }
    if arm == Arm::Pipeline && traffic.concurrent_verified_ns == 0 {
        return Err("no overlapping verified provider pulls".into());
    }
    if complete && interruptions == PROVIDERS.len() {
        return Err("transfer completed after all providers left mid-object".into());
    }
    let digest = fixture.check_store(&store, complete)?;
    let completion = Completion::observe(sim, first_event, start.as_nanos(), complete, digest)?;
    Ok(Run {
        trace: sim.trace_fingerprint(),
        elapsed_ns: completion.as_ref().map_or(stopped_ns, |c| c.verified_ns),
        completion,
        traffic,
        stored_bytes: store.usage_snapshot().durable_bytes(),
    })
}
