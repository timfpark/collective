//! Generated public pages and in-process requests. Only two listeners
//! have a transcript sink. No fault hook, scoped capture or trace reader.

use std::sync::{Arc, Mutex};

use collective_host::{CachePolicy, DagNode, GetObjectRequest, OP_GET_OBJECT};
use collective_object::{Cid, WriteEncryption};
use collective_runtime::{BoxFuture, Clock, DeterministicRngExt, DurationNs, InstantNs};
use collective_sim::{HostConfig, HostContext, SimConfig, SimLocalStore, Simulator, TraceMode};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, ClientRole, ClientWindows, ContactScope, OperationId,
    PeerContext, PeerHandler, PeerId, PeerTransport, SessionAcceptor, TransportError,
    TransportKind,
};

use super::{
    Attempt, Error, GAP, OBSERVED_PER_PEER, PEERS, Phase, REMOTE_PER_PEER, Run, Schedule,
    Transcript, VISITORS, Visits,
};
use crate::config::LinkProfileConfig;
use crate::dag_workload::encode_fixture_node;
use crate::read_sim::host;
use crate::reconnect::evidence::{Change, Channels, Notice, Statements, peer};
use crate::reconnect::network::{Connector, Contact, Service};
use crate::reconnect::{END, STORAGE_BYTES};
use crate::runner::seed_store_objects;

const TOR: ContactScope = ContactScope::PublicTorOnly;
const TIMEOUT: DurationNs = DurationNs::from_secs(2);
const SHORT: DurationNs = DurationNs::from_millis(1);

struct Listener {
    store: SimLocalStore,
    clock: Arc<dyn Clock>,
    onion: Option<SessionAcceptor>,
    sink: Option<Arc<Mutex<Transcript>>>,
}

impl PeerHandler for Listener {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            let reject = TransportError::Rejected;
            if let Some(listener) = &self.onion {
                if ctx.admitted_by(listener)?.client_role() != ClientRole::Reader {
                    return Err(reject);
                }
            } else if ctx.transport() != TransportKind::Sim {
                return Err(reject);
            }
            if op != OP_GET_OBJECT {
                return Err(reject);
            }
            let request = GetObjectRequest::decode(&payload).map_err(|_| reject)?;
            let cid = request.cid();
            if let Some(sink) = &self.sink {
                sink.lock()
                    .expect("reader transcript")
                    .receive(ctx, cid, self.clock.now())?;
            }
            let raw = self
                .store
                .get_durable_object(cid)
                .ok_or(TransportError::NotFound)?;
            cid.verify_raw_bytes(&raw).map_err(|_| reject)?;
            Ok(Bytes::from_owner(raw))
        })
    }

    fn handle_stream<'a>(
        &'a self,
        _: &'a PeerContext,
        _: OperationId,
        _: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async { Err(TransportError::Rejected) })
    }
}

struct Onion {
    contact: Contact,
    connector: Connector,
    windows: ClientWindows,
}

impl Onion {
    async fn open(&mut self, collection: &[u8]) -> Result<Arc<dyn PeerTransport>, Error> {
        let route = &self.contact.route;
        let window = self.windows.reader(collection, route.peer());
        Ok(Arc::new(self.connector.open(route, &window, END).await?))
    }
}

struct Visit {
    destination: PeerId,
    transport: Arc<dyn PeerTransport>,
    onion: Option<Onion>,
}

impl Visit {
    async fn start(
        ctx: &HostContext,
        server: PeerId,
        target: Option<&Notice>,
        docs: &Arc<Statements>,
        channels: &Arc<Channels>,
    ) -> Result<Self, Error> {
        let Some(target) = target else {
            return Ok(Self {
                destination: server,
                transport: ctx.transport_arc(),
                onion: None,
            });
        };
        let clock = ctx.clock_arc();
        let destination = target.body().subject.peer_id.clone();
        let mut onion = Onion {
            contact: Contact::new(clock.clone(), docs, target)?,
            connector: Connector::with_reader_proof(ctx, clock.clone(), TOR, channels, true)?,
            windows: ClientWindows::new(
                clock,
                ctx.crypto_stream(&format!("reader-privacy-v1/{destination}")),
                DurationNs::from_secs(60),
                DurationNs::from_secs(30),
            ),
        };
        Ok(Self {
            destination,
            transport: onion.open(b"first").await?,
            onion: Some(onion),
        })
    }

    async fn rotate(&mut self, phase: Phase) -> Result<(), Error> {
        if let Some(onion) = &mut self.onion {
            match phase {
                Phase::Reset => {
                    onion.windows.reset_reader();
                    self.transport = onion.open(b"first").await?;
                }
                Phase::Switch => self.transport = onion.open(b"second").await?,
                _ => {}
            }
        }
        Ok(())
    }

    async fn read(&mut self, page: &Cid, timeout: DurationNs) -> Result<(), TransportError> {
        let raw = self
            .transport
            .request(
                &self.destination,
                OP_GET_OBJECT,
                GetObjectRequest::new(page.clone()).encode(),
                CallOptions::new(timeout, 1024),
            )
            .await?;
        page.verify_raw_bytes(&raw)
            .map_err(|_| TransportError::MalformedResponse)
    }
}

struct Offline {
    pages: Vec<Vec<Cid>>,
    verified: u64,
    requests: u64,
}

async fn offline(hosts: &[HostContext], visits: &[Visits], seed: u64) -> Result<Offline, Error> {
    let mut pages = Vec::new();
    let mut readers = Vec::new();
    for (site, ctx) in hosts.iter().enumerate() {
        let mut objects = Vec::new();
        for page in 0..5 {
            let mut data = seed.to_le_bytes().to_vec();
            data.extend([site as u8, page]);
            let object = encode_fixture_node(&DagNode::leaf(data), WriteEncryption::None)?;
            let (cid, raw) = object.into_parts();
            objects.push((cid, Arc::from(raw)));
        }
        // Leave the last page unavailable at this destination.
        seed_store_objects(
            ctx.store(),
            &objects[..4],
            std::slice::from_ref(&objects[2].0),
        )
        .await?;
        pages.push(objects.into_iter().map(|(cid, _)| cid).collect::<Vec<_>>());
        readers.push(host(ctx, 0, CachePolicy::Disabled)?);
    }
    let mut verified = 0;
    for visit in visits {
        for i in visit.readers {
            let pin = &pages[i][2];
            let object = readers[i].fetch_object_bytes(pin).await?;
            pin.verify_raw_bytes(&object.raw_bytes)?;
            verified += 1;
        }
    }
    let mut requests = 0;
    for (ctx, reader) in hosts.iter().zip(readers) {
        reader.shutdown();
        let traffic = ctx.transport().telemetry();
        requests += traffic.requests_sent;
        if traffic.total_wire_bytes() != 0 || traffic.requests_sent != 0 {
            return Err("[INVARIANT_FAIL] retained read emitted traffic".into());
        }
    }
    Ok(Offline {
        pages,
        verified,
        requests,
    })
}

async fn exercise(
    visits: Visits,
    clients: [HostContext; VISITORS],
    pages: Vec<Cid>,
    server: PeerId,
    target: Option<Arc<Notice>>,
    docs: Arc<Statements>,
    channels: Arc<Channels>,
) -> Result<Vec<Attempt>, Error> {
    let mut active = Vec::new();
    for (client, page) in clients.iter().zip(visits.initial) {
        let mut visit =
            Visit::start(client, server.clone(), target.as_deref(), &docs, &channels).await?;
        visit.read(&pages[page as usize], TIMEOUT).await?;
        active.push(visit);
    }
    let mut answers = Vec::new();
    for (phase, order) in [Phase::Reuse, Phase::Reset, Phase::Switch]
        .into_iter()
        .zip(visits.orders)
    {
        for visitor in order {
            let page = match phase {
                Phase::Reuse => 2,
                Phase::Reset => visits.returns[visitor] as usize,
                _ => 3,
            };
            active[visitor].rotate(phase).await?;
            active[visitor].read(&pages[page], TIMEOUT).await?;
            answers.push(Attempt { visitor, phase });
        }
    }
    for (page, timeout) in [(4, TIMEOUT), (3, SHORT)] {
        let phase = match active[0].read(&pages[page], timeout).await {
            Err(TransportError::NotFound) if page == 4 => Phase::Unavailable,
            Err(TransportError::TimedOut) if timeout == SHORT => Phase::TimedOut,
            _ => return Err("[INVARIANT_FAIL] missing reader failure control".into()),
        };
        answers.push(Attempt { visitor: 0, phase });
    }
    Ok(answers)
}

pub(super) fn run(
    profile: &LinkProfileConfig,
    seed: u64,
    schedule: &Schedule,
) -> Result<Run, Error> {
    let mut sim = Simulator::new(
        SimConfig::new(seed)
            .with_trace_mode(TraceMode::FingerprintOnly)
            .with_max_steps(100_000),
    );
    let cohort = if profile.name == "dual" {
        "fiber"
    } else {
        "broadband"
    };
    let (link, reachability) = profile.resolve_cohort(Some(cohort), None)?;
    let mut addresses = sim.scenario_rng().derive_chacha("reader-privacy-v1/direct");
    let mut hosts = Vec::new();
    for _ in 0..PEERS {
        hosts.push(
            sim.add_host(
                HostConfig::new(STORAGE_BYTES)
                    .with_network_profile(link)
                    .with_reachability(reachability)
                    .with_peer_id(PeerId::new(addresses.fill_array::<16>().to_vec())),
            )?,
        );
    }
    let local_hosts = hosts.clone();
    let visits = schedule.visits.clone();
    let offline = sim.block_on(async move { offline(&local_hosts, &visits, seed).await })??;

    let mut docs = Statements::new(&peer(TOR, 0));
    let notices: Vec<_> = (0..PEERS)
        .map(|i| {
            let onion = profile.name == "tor" || (profile.name == "dual" && i >= PEERS / 2);
            onion.then(|| {
                docs.issue(
                    &peer(TOR, i as u8),
                    1,
                    InstantNs::ZERO,
                    END,
                    Change::Contact(i as u8),
                )
            })
        })
        .collect();
    let docs = Arc::new(docs);
    let channels = Channels::new(vec![]);
    let mut services = Vec::new();
    let mut sinks = Vec::new();
    let mut jobs = Vec::new();
    for (site, ctx) in hosts.iter().enumerate() {
        let sink = schedule.observers.contains(&site).then(|| {
            let log = Arc::new(Mutex::new(Transcript::default()));
            sinks.push((site, log.clone()));
            log
        });
        let handler = |onion| {
            Arc::new(Listener {
                store: ctx.store().clone(),
                clock: ctx.clock_arc(),
                onion,
                sink,
            })
        };
        let target = notices[site].clone();
        if let Some(notice) = &target {
            services.push(Service::with_handler(ctx, &docs, &channels, notice, |a| {
                handler(Some(a))
            })?);
        } else if !ctx.register_handler(handler(None)) {
            return Err("cannot register simulated reader fixture".into());
        }
        let visits = schedule.visits[site].clone();
        let clients = visits.readers.map(|i| hosts[i].clone());
        jobs.push(sim.spawn_scenario(exercise(
            visits,
            clients,
            offline.pages[site].clone(),
            ctx.peer_id().clone(),
            target,
            docs.clone(),
            channels.clone(),
        ))?);
    }
    let answers = sim.block_on(async move {
        let mut answers = Vec::new();
        for job in jobs {
            answers.push(job.await??);
        }
        Ok::<_, Error>(answers)
    })??;
    for service in services {
        service.listener.withdraw();
    }
    sim.run_until_stalled()?;

    let mut sent = 0;
    let mut missing = 0;
    let mut censored = 0;
    let mut circuits = 0;
    for (site, ctx) in hosts.iter().enumerate() {
        let t = ctx.transport().telemetry();
        sent += t.requests_sent;
        missing += t.errors_not_found;
        // The scoped router's deadline cancels its inner simulated call.
        // The driver requires TimedOut at the caller in either case.
        censored += t.errors_timed_out + t.errors_cancelled;
        circuits += t.tor_circuits_opened;
        if t.requests_received != (VISITORS + OBSERVED_PER_PEER) as u64
            || t.requests_failed != t.errors_not_found + t.errors_timed_out + t.errors_cancelled
            || t.streams_received != 0
            || t.tor_circuits_closed != t.tor_circuits_opened
            || answers[site].len() != REMOTE_PER_PEER
        {
            return Err(format!(
                "{GAP}: {} dispatches, {} failures ({} absent, {} timed out, {} cancelled), {} of {} circuits closed",
                t.requests_received, t.requests_failed, t.errors_not_found, t.errors_timed_out,
                t.errors_cancelled, t.tor_circuits_closed, t.tor_circuits_opened
            ).into());
        }
        let store = ctx.store();
        let pin = &offline.pages[site][2];
        if !store.usage_snapshot().is_within_budget()
            || !store.durable_pinned_cids().contains(pin)
            || !store.contains_durable_object(pin)
        {
            return Err("[INVARIANT_FAIL] reader fixture budget or pin".into());
        }
    }
    if sent != (PEERS * (VISITORS + REMOTE_PER_PEER)) as u64
        || missing != PEERS as u64
        || censored != PEERS as u64
    {
        return Err(format!("{GAP}: {sent} sent, {missing} absent, {censored} timed out").into());
    }
    if !sinks.iter().map(|(site, _)| *site).eq(schedule.observers) {
        return Err(format!("{GAP}: wrong sampled roles").into());
    }
    let mut transcripts = Vec::new();
    for (site, log) in sinks {
        let tape = std::mem::take(&mut *log.lock().expect("reader transcript"));
        if hosts[site].transport().telemetry().requests_received != tape.len() as u64 {
            return Err(format!("{GAP}: sampled dispatch count").into());
        }
        transcripts.push(tape);
    }
    Ok(Run {
        transcripts,
        answers,
        offline: offline.verified,
        offline_requests: offline.requests,
        circuits,
        trace: sim.trace_fingerprint(),
    })
}
