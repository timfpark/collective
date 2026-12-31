//! ADR 0033 advisory trial. Keep local operations off the network, and the
//! extra audit traffic outside both readers' timed publication windows.

pub(crate) mod catch_up;
mod fixture;
mod history;
mod network;
mod report;
mod storage;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use collective_host::{CachePolicy, Host};
use collective_runtime::DurationNs;
use collective_sim::{HostConfig, HostContext, Simulator};
use collective_transport::TransportKind;

use super::{Error, Json, object, ready, sha256_hex};
use crate::filesystem::DRAFT;
use crate::read_sim::{host, host_with_transport};
use crate::runner::AttemptScopedTransport;
use crate::traffic::{Batch, Probe};
use fixture::Plan;
use history::{Published, Recovery};
use network::{Delivery, Network};
use storage::Ledger;

pub(crate) use report::execute;

const GENESIS: &[u8] = include_bytes!(
    "../../../../../../spec/vectors/draft-collection-conflict-v0/fixtures/ctx-b-genesis-1of2-1of3.bin"
);
const BUDGET: u64 = 1 << 20;
const SAVE_INTERVAL: DurationNs = DurationNs::from_secs(101);
const RETENTION_INTERVAL: DurationNs = DurationNs::from_secs(10);
const GC_DELAY: DurationNs = DurationNs::from_secs(1);

#[derive(Clone, Copy)]
struct Case {
    tiny: bool,
    skipped: usize,
    archive: bool,
}

impl Case {
    fn name(self) -> String {
        let edits = if self.tiny {
            "tiny-shared"
        } else {
            "correction"
        };
        let retention = if self.archive { "archive" } else { "latest" };
        format!("{edits}-{}-{retention}", self.skipped)
    }
}

struct Site {
    ctx: HostContext,
    host: Arc<Host>,
    ledger: Ledger,
}

impl Site {
    fn publisher(ctx: HostContext) -> Result<Self, Error> {
        let host = Arc::new(host(&ctx, 0, CachePolicy::Disabled)?);
        Ok(Self {
            ctx,
            host,
            ledger: Ledger::default(),
        })
    }

    fn reader(ctx: HostContext, source: &Site, probe: &Probe) -> Result<Self, Error> {
        let transport = AttemptScopedTransport::new(ctx.transport().clone())
            .with_monitor(probe.monitor(ctx.clock().clone(), false));
        let host = Arc::new(host_with_transport(
            &ctx,
            1,
            CachePolicy::Opportunistic,
            Arc::new(transport),
        )?);
        host.set_known_peers([source.host.peer_id().clone()]);
        Ok(Self {
            ctx,
            host,
            ledger: Ledger::default(),
        })
    }
}

#[derive(Debug, PartialEq)]
struct Run {
    trace: String,
    publications: [Published; 2],
    reads: [Delivery; 3],
    recovery: Recovery,
    probes: Batch,
    sam: Json,
    maya: Json,
    jo: Json,
    peak: u64,
    retained: u128,
    approved: u128,
}

impl Run {
    fn check_pair(&self, candidate: &Self) -> Result<(), Error> {
        for (control, separate) in self.publications.iter().zip(&candidate.publications) {
            if control.raw != separate.raw
                || control.metadata + separate.mapping != separate.metadata
                || control.added + control.reused != separate.added + separate.reused
                || separate.new_tree_bytes != 0
                || separate.reservation_flushes != 1
                || separate.mapping > history::LIMIT
                || separate.reservation > history::LIMIT
            {
                return Err(
                    "public records, object reuse or incremental metadata failed the paired limits"
                        .into(),
                );
            }
        }
        if self.reads != candidate.reads
            || self.approved != candidate.approved
            || self.probes != candidate.probes
            || self.maya != candidate.maya
            || self.jo != candidate.jo
            || self.recovery.verification != candidate.recovery.verification
        {
            return Err("unmatched requests, traffic, recovery or reader retention".into());
        }
        Ok(())
    }
}

fn run(
    plan: &Plan,
    seed: u64,
    config: &HostConfig,
    transport: TransportKind,
    separate: bool,
) -> Result<Run, Error> {
    let mut sim = Simulator::with_seed(seed);
    let probe = Probe::default();
    let mut sam = Site::publisher(sim.add_host(config.clone())?)?;
    let mut maya = Site::reader(sim.add_host(config.clone())?, &sam, &probe)?;
    let mut jo = Site::reader(sim.add_host(config.clone())?, &sam, &probe)?;
    let mut net = Network {
        sim: &mut sim,
        probe: &probe,
        transport,
        plan,
    };
    let [p1, p2] = &plan.releases;
    if separate {
        ready(sam.save(plan, 0))?;
    }
    let first = ready(sam.publish(plan, p1, separate.then_some(&plan.saves[0])))?;
    sam.offer(&p1.grant, Some(&first))?;
    let initial = net.deliver(&sam, &mut maya, &first, 0)?;
    let frozen = net.deliver(&sam, &mut jo, &first, 0)?;
    let jo_before = jo.ctx.transport().telemetry();
    if !sam.ctx.clear_handler() {
        return Err("P1 grant did not end".into());
    }

    let idle = net.sim.network_telemetry();
    let start = net.sim.now();
    let last = plan.saves.len() - 1;
    for i in 1..=last {
        let offset = DurationNs(SAVE_INTERVAL.0 * i as u64 / last as u64);
        net.sim.run_until(start.saturating_add(offset))?;
        if separate {
            ready(sam.save(plan, i))?;
        }
    }
    let source = separate.then_some(&plan.saves[last]);
    let second = ready(sam.publish(plan, p2, source))?;
    sam.ctx = net.sim.crash_and_restart_host(sam.ctx.host_id())?;
    sam.host = Arc::new(host(&sam.ctx, 0, CachePolicy::Disabled)?);
    let recovery = ready(sam.recover(plan, &second, source))?;
    sam.ledger.sample(&sam.ctx, plan)?;
    let recovered = net.sim.network_telemetry();
    if idle.total_tx_bytes() != recovered.total_tx_bytes()
        || idle.per_host.iter().any(|(id, before)| {
            recovered
                .host(*id)
                .is_none_or(|after| before.requests_sent != after.requests_sent)
        })
    {
        return Err("saving or recovering sent traffic".into());
    }
    sam.offer(&p2.grant, Some(&second))?;
    let follow = net.deliver(&sam, &mut maya, &second, 1)?;
    net.sim.run_for(RETENTION_INTERVAL)?;
    if !plan.case.archive {
        for site in [&mut sam, &mut maya] {
            ready(site.ledger.retire(&site.host, plan))?;
            site.ledger.sample(&site.ctx, plan)?;
        }
    }
    net.sim.run_for(GC_DELAY)?;
    if !plan.case.archive {
        for site in [&mut sam, &mut maya] {
            ready(site.ledger.collect(&site.host))?;
            site.ledger.sample(&site.ctx, plan)?;
        }
    }
    net.sim.run_for(RETENTION_INTERVAL)?;
    for site in [&mut sam, &mut maya, &mut jo] {
        site.ledger.sample(&site.ctx, plan)?;
    }
    ready(network::reopen(&maya.host, p2))?;
    ready(network::reopen(&jo.host, p1))?;
    if jo.ctx.transport().telemetry().requests_sent != jo_before.requests_sent {
        return Err("frozen reader requested an update".into());
    }

    let photo = Site::publisher(net.sim.add_host(config.clone())?)?;
    ready(photo.import(&plan.photo))?;
    photo.offer(&plan.photo.objects, None)?;
    let caller = Site::reader(net.sim.add_host(config.clone())?, &sam, &probe)?;
    let probes = net.probe_grants(&sam, &photo, &caller)?;
    let reads = [initial, frozen, follow];
    let billed = reads.iter().map(|r| &r.traffic).chain([&probes]);
    let totals = net.sim.network_telemetry();
    if billed.clone().map(|t| t.wire.tx_bytes).sum::<u64>() != totals.total_tx_bytes()
        || billed.map(|t| t.wire.rx_bytes).sum::<u64>() != totals.total_rx_bytes()
        || !sam.ctx.clear_handler()
    {
        return Err("unexpected peer traffic or outstanding grant".into());
    }
    Ok(Run {
        trace: net.sim.trace_fingerprint().to_hex(),
        publications: [first, second],
        reads,
        recovery,
        probes,
        sam: sam.ledger.json(),
        maya: maya.ledger.json(),
        jo: jo.ledger.json(),
        peak: sam.ledger.peak,
        retained: sam.ledger.byte_ns(),
        approved: sam.ledger.approved_byte_ns(),
    })
}
