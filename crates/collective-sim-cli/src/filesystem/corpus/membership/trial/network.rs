//! Four read-only sources and two callers. Loopback hints are just route
//! keys: only the simulator chooses a transport. The observer checks the
//! decoded calls independently of the catalog and of the result oracle.

use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};

use collective_fs::draft::membership::{PeerError, Policy, Source};
use collective_fs::draft::reader::Reader;
use collective_host::{GetObjectRequest, HostPeerHandler, OP_GET_OBJECT};
use collective_object::{Cid, ObjectRef};
use collective_runtime::{
    BoxFuture, Clock, DurationNs, Receiver, Sender, TrySendError, bounded_channel,
};
use collective_sim::{
    FaultCallContext, FaultDecision, HostConfig, HostContext, HostId, NetworkFaultHook,
    SimFaultAction, Simulator,
};
use collective_storage::{LocalStore, MemoryLocalStore};
use collective_transport::{
    CallKind, CallOptions, PeerId, PeerTransport, TransportError, TransportKind,
};

use super::super::{Member, Objects, ready};
use super::{DRAFT, Error, Json, check, object};

const ROLES: [&str; 4] = ["town", "music", "archives", "notices"];
pub(super) const STORE_BYTES: u64 = 16 << 20;

pub(super) fn address(role: &str) -> SocketAddr {
    let index = ROLES
        .iter()
        .position(|&s| s == role)
        .expect("SCM source role");
    SocketAddr::from((Ipv4Addr::LOCALHOST, 1 + index as u16))
}

/// Freeze the fixture outside both owners. Only public bare CIDs and exact
/// bytes reach the stores. No mutable reader state survives a replay.
pub(super) struct Providers(BTreeMap<SocketAddr, Arc<HostPeerHandler<MemoryLocalStore>>>);

impl Providers {
    pub fn new() -> Self {
        Self(
            ROLES
                .map(|role| {
                    (
                        address(role),
                        Arc::new(HostPeerHandler::new(MemoryLocalStore::new(STORE_BYTES))),
                    )
                })
                .into(),
        )
    }

    pub fn put(&self, role: &str, objects: Objects) -> Result<(), Error> {
        let store = self.0[&address(role)].store();
        ready(async {
            for (cid, raw) in objects {
                store.put_object(&cid, raw).await?;
            }
            Ok(())
        })
    }
}

#[derive(Default)]
struct Script {
    calls: Vec<FaultCallContext>,
    corrupt: Option<(HostId, Cid)>,
    lost: Option<HostId>,
}

#[derive(Default)]
struct Audit(Mutex<Script>);

impl NetworkFaultHook for Audit {
    fn on_call(&self, call: &FaultCallContext) -> FaultDecision {
        let mut script = self.0.lock().expect("SCM call log");
        script.calls.push(call.clone());
        if Some(call.to_host) == script.lost {
            return FaultDecision::Inject(SimFaultAction::Fail(TransportError::Unreachable));
        }
        if let Some((host, cid)) = &script.corrupt
            && *host == call.to_host
            && GetObjectRequest::decode(&call.payload).is_ok_and(|get| get.cid() == cid)
        {
            script.corrupt = None;
            return FaultDecision::Inject(SimFaultAction::bit_flip(0, 1));
        }
        FaultDecision::PassThrough
    }
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub(super) struct Wire {
    pub requests: u64,
    pub failed: u64,
    pub sent: u64,
    pub received: u64,
}

impl Wire {
    fn at(ctx: &HostContext) -> Self {
        let t = ctx.transport().telemetry();
        Self {
            requests: t.requests_sent,
            failed: t.requests_failed,
            sent: t.tx_bytes,
            received: t.rx_bytes,
        }
    }

    pub fn since(self, start: Self) -> Self {
        Self {
            requests: self.requests - start.requests,
            failed: self.failed - start.failed,
            sent: self.sent - start.sent,
            received: self.received - start.received,
        }
    }

    pub fn add(&mut self, other: Self) {
        self.requests += other.requests;
        self.failed += other.failed;
        self.sent += other.sent;
        self.received += other.received;
    }

    pub fn json(self) -> Json {
        object([
            ("requests", Json::uint(self.requests)),
            ("transport_failures", Json::uint(self.failed)),
            ("request_bytes", Json::uint(self.sent)),
            ("reply_bytes", Json::uint(self.received)),
            ("wire_bytes", Json::uint(self.sent + self.received)),
        ])
    }
}

/// Park the real last reply just before handing bytes to the walker. After
/// leave there must not be a receiver, even if the name has been reused.
pub(super) struct Held {
    bytes: Arc<[u8]>,
    deliver: Sender<Arc<[u8]>>,
    pub since_ns: u64,
}

impl Held {
    pub fn release(self, late: bool) -> Result<(), Error> {
        match (self.deliver.try_send(self.bytes), late) {
            (Ok(()), false) | (Err(TrySendError::Closed(_)), true) => Ok(()),
            _ => Err("[INVARIANT_FAIL] lost a live reply or delivered a cancelled one".into()),
        }
    }
}

#[derive(Clone)]
pub(super) struct Route {
    pub ctx: HostContext,
    peers: Arc<BTreeMap<SocketAddr, PeerId>>,
    hold: Option<(Cid, Sender<Held>)>,
    waits: Arc<Mutex<Waits>>,
}

#[derive(Clone, Copy, Default)]
pub(super) struct Waits {
    pub active: usize,
    pub peak: usize,
    pub ns: u64,
}

struct Waiting<'a>(&'a Route, u64);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let mut waits = self.0.waits.lock().expect("SCM waits");
        waits.active -= 1;
        waits.ns += self.0.clock().now().as_nanos() - self.1;
    }
}

impl Route {
    pub fn waits(&self) -> Waits {
        *self.waits.lock().expect("SCM waits")
    }

    pub fn delayed(&self, cid: &Cid) -> (Self, Receiver<Held>) {
        let (send, receive) = bounded_channel(1);
        (
            Self {
                hold: Some((cid.clone(), send)),
                ..self.clone()
            },
            receive,
        )
    }
}

impl Source for Route {
    fn policy(&self) -> Policy {
        Policy::DirectLoopback
    }

    fn clock(&self) -> &dyn Clock {
        self.ctx.clock()
    }

    fn fetch<'a>(
        &'a self,
        peer: SocketAddr,
        cid: &'a Cid,
    ) -> BoxFuture<'a, Result<Arc<[u8]>, PeerError>> {
        Box::pin(async move {
            let peer = self.peers.get(&peer).ok_or(PeerError::Unreachable)?;
            {
                let mut waits = self.waits.lock().expect("SCM waits");
                waits.active += 1;
                waits.peak = waits.peak.max(waits.active);
            }
            let _waiting = Waiting(self, self.clock().now().as_nanos());
            let request = GetObjectRequest::new(cid.clone()).encode();
            let options = CallOptions::default().with_timeout(DurationNs::from_secs(1));
            let raw = self
                .ctx
                .transport()
                .request(peer, OP_GET_OBJECT, request, options)
                .await
                .map_err(|error| match error {
                    TransportError::Unreachable => PeerError::Unreachable,
                    TransportError::NotFound => PeerError::NotHeld,
                    TransportError::TimedOut => PeerError::TimedOut,
                    _ => PeerError::Failed,
                })?;
            let bytes = Arc::from(raw.as_ref());
            if let Some((target, hold)) = &self.hold
                && cid == target
            {
                let (deliver, mut reply) = bounded_channel(1);
                let since_ns = self.clock().now().as_nanos();
                hold.try_send(Held {
                    bytes,
                    deliver,
                    since_ns,
                })
                .map_err(|_| PeerError::Failed)?;
                return reply.recv().await.ok_or(PeerError::Failed);
            }
            Ok(bytes)
        })
    }
}

pub(super) struct Network {
    pub reader: Route,
    visitor: Route,
    hosts: BTreeMap<SocketAddr, HostId>,
    audit: Arc<Audit>,
    transport: TransportKind,
}

impl Network {
    pub fn new(
        sim: &mut Simulator,
        config: &HostConfig,
        transport: TransportKind,
        sources: &Providers,
    ) -> Result<Self, Error> {
        let mut hosts = BTreeMap::new();
        let mut peers = BTreeMap::new();
        for (&addr, handler) in &sources.0 {
            let ctx = sim.add_host(config.clone())?;
            check(
                ctx.register_handler(handler.clone()),
                "failed to install source",
            )?;
            hosts.insert(addr, ctx.host_id());
            peers.insert(addr, ctx.peer_id().clone());
        }
        let share = address("notices");
        let notices = peers.remove(&share).expect("notices source");
        let reader = Route {
            ctx: sim.add_host(config.clone())?,
            peers: Arc::new(peers),
            hold: None,
            waits: Arc::default(),
        };
        let visitor = Route {
            ctx: sim.add_host(config.clone())?,
            peers: Arc::new([(share, notices)].into()),
            hold: None,
            waits: Arc::default(),
        };
        let audit = Arc::new(Audit::default());
        sim.add_fault_hook(audit.clone());
        Ok(Self {
            reader,
            visitor,
            hosts,
            audit,
            transport,
        })
    }

    pub fn now(&self) -> u64 {
        self.reader.clock().now().as_nanos()
    }

    pub fn wire(&self) -> Wire {
        Wire::at(&self.reader.ctx)
    }

    pub fn share_wire(&self) -> Wire {
        Wire::at(&self.visitor.ctx)
    }

    pub fn lose(&self, role: &str) {
        self.audit.0.lock().expect("SCM call log").lost = Some(self.hosts[&address(role)]);
    }

    pub fn corrupt(&self, role: &str, cid: &Cid) {
        self.audit.0.lock().expect("SCM call log").corrupt =
            Some((self.hosts[&address(role)], cid.clone()));
    }

    /// A concurrency wave can interleave calls to different peers. Order
    /// within a source, requester identity, link type and bytes remain exact.
    pub fn audit(
        &self,
        expected: impl IntoIterator<Item = (SocketAddr, Cid)>,
    ) -> Result<(), Error> {
        let mut log = self.audit.0.lock().expect("SCM call log");
        check(log.corrupt.is_none(), "corruption was not exercised")?;
        let mut due: Vec<_> = expected
            .into_iter()
            .map(|(peer, cid)| {
                let from = if peer == address("notices") {
                    &self.visitor
                } else {
                    &self.reader
                };
                (self.hosts[&peer], from.ctx.host_id(), cid)
            })
            .collect();
        due.sort_by_key(|e| e.0);
        log.calls.sort_by_key(|c| c.to_host);
        check(
            log.calls.len() == due.len(),
            "unexpected or missing peer calls",
        )?;
        for (call, (to, from, cid)) in log.calls.drain(..).zip(due) {
            check(
                call.from_host == from
                    && call.to_host == to
                    && call.transport == self.transport
                    && call.kind == CallKind::Request
                    && call.op == OP_GET_OBJECT
                    && GetObjectRequest::decode(&call.payload)?.cid() == &cid,
                "wrong caller, route, transport or object",
            )?;
        }
        Ok(())
    }

    pub async fn share(&self, notices: &Member, path: &str) -> Result<Vec<u8>, Error> {
        let visitor = self.visitor.clone();
        let mut reader = Reader::new(
            ObjectRef::public(notices.root.clone()),
            DRAFT,
            async move |cid| visitor.fetch(address("notices"), cid).await,
        )?;
        reader
            .read_file(path)
            .await
            .map_err(|e| format!("independent share: {e:?}").into())
    }

    pub async fn probe(&self, cid: &Cid) -> Result<(), Error> {
        check(
            matches!(
                self.visitor.fetch(address("notices"), cid).await,
                Err(PeerError::NotHeld)
            ),
            "share exposed a reader object or did not answer",
        )
    }

    pub fn finish(&self, sim: &Simulator, reader: Wire) -> Result<(), Error> {
        self.audit([])?;
        check(
            self.wire() == reader && !self.reader.ctx.clear_handler(),
            "unattributed traffic or reader listener",
        )?;
        let visitor = self.share_wire();
        let totals = sim.network_telemetry();
        let mut wire = Wire::default();
        for host in totals.per_host.values() {
            check(
                host.requests_sent == host.requests_failed + host.requests_succeeded
                    && host.streams_opened + host.streams_open_failed + host.streams_received == 0,
                "undrained request or stream",
            )?;
            wire.requests += host.requests_sent;
            wire.sent += host.tx_bytes;
            wire.received += host.rx_bytes;
        }
        check(
            wire.requests == reader.requests + visitor.requests
                && wire.sent == reader.sent + reader.received + visitor.sent + visitor.received
                && wire.sent == wire.received,
            "sender accounting disagrees with caller bytes",
        )?;
        check(
            sim.active_tasks() == 0
                && sim.pending_timers() == 0
                && self.reader.waits().active == 0
                && self.visitor.waits().active == 0,
            "leaked tasks, timers or peer waits",
        )
    }
}
