//! The caller sees even a failed dial. The simulator hook independently sees
//! the chosen path and exact request once a dial succeeds. Reconcile both
//! with all sender counters, including failed requests and replies.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use collective_host::contact::{Contact, Pool, SearchLimits};
use collective_host::{
    GetObjectRequest, HasObjectRequest, HasObjectResponse, OP_GET_OBJECT, OP_HAS_OBJECT,
};
use collective_object::{Cid, ObjectError};
use collective_runtime::{Clock, InstantNs};
use collective_sim::{
    FaultCallContext, FaultDecision, HostContext, HostId, NetworkFaultHook, OutboundWireCounter,
    SimFaultAction, SimLocalStore, SimPeerTransport, Simulator, TraceEventKind,
};
use collective_transport::{
    Bytes, CallKind, CallOptions, OperationId, PeerId, TransportError, TransportKind,
};

use super::reader::{Outcome, Read};
use super::session::{HEADER, INTRODUCE, OPEN, contact, identity, referrals};
use super::{
    ANCHOR, BOOK, BRANCH, Case, Error, PAGES, PublishedCollection, READER, SECOND, Visit, path,
    route,
};

struct Attempt {
    at: InstantNs,
    target: Contact,
    op: OperationId,
    payload: Bytes,
    counter: OutboundWireCounter,
    completion: Option<(InstantNs, Result<Bytes, TransportError>)>,
}

pub(super) struct Wire {
    clock: Arc<dyn Clock>,
    transport: SimPeerTransport,
    attempts: Mutex<Vec<Attempt>>,
    forbidden: AtomicBool,
}

impl Wire {
    pub fn new(ctx: &HostContext) -> Self {
        Self {
            clock: ctx.clock_arc(),
            transport: ctx.transport().clone(),
            attempts: Mutex::default(),
            forbidden: AtomicBool::new(false),
        }
    }

    pub fn now(&self) -> InstantNs {
        self.clock.now()
    }

    pub fn forbidden(&self) -> TransportError {
        self.forbidden.store(true, Ordering::Relaxed);
        TransportError::Rejected
    }

    fn take(&self) -> Result<Vec<Attempt>, Error> {
        if self.forbidden.load(Ordering::Relaxed) {
            return Err("attempted a forbidden bootstrap operation before dispatch".into());
        }
        Ok(std::mem::take(
            &mut *self.attempts.lock().expect("attempt log poisoned"),
        ))
    }

    pub async fn call(
        &self,
        target: &Contact,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> Result<Bytes, TransportError> {
        let counter = OutboundWireCounter::new();
        let index = {
            let mut log = self.attempts.lock().expect("attempt log poisoned");
            log.push(Attempt {
                at: self.now(),
                target: target.clone(),
                op: op.clone(),
                payload: payload.clone(),
                counter: counter.clone(),
                completion: None,
            });
            log.len() - 1
        };
        let reply = self
            .transport
            .request_with_wire_counter(&target.peer, op, payload, opts, counter)
            .await;
        self.attempts.lock().expect("attempt log poisoned")[index].completion =
            Some((self.now(), reply.clone()));
        reply
    }
}

struct Tap {
    emitted: Mutex<Vec<FaultCallContext>>,
    corrupt: Option<Cid>,
}

impl NetworkFaultHook for Tap {
    fn on_call(&self, call: &FaultCallContext) -> FaultDecision {
        self.emitted
            .lock()
            .expect("emission log poisoned")
            .push(call.clone());
        if call.op == OP_GET_OBJECT
            && let Some(target) = &self.corrupt
            && let Some(bytes) = call.payload.get(HEADER..)
            && GetObjectRequest::decode(bytes).is_ok_and(|r| r.cid() == target)
        {
            return FaultDecision::Inject(SimFaultAction::bit_flip(0, 1));
        }
        FaultDecision::PassThrough
    }
}

#[derive(PartialEq, Eq)]
pub(super) struct Event {
    pub at: InstantNs,
    pub end: InstantNs,
    pub peer: PeerId,
    pub route: TransportKind,
    pub selected: Option<TransportKind>,
    pub op: OperationId,
    pub tx: u64,
    pub rx: u64,
    pub result: &'static str,
    pub cid: Option<Cid>,
    pub referrals: Vec<PeerId>,
}

impl Attempt {
    fn observe(
        &self,
        pool: Pool,
        emitted: &mut impl Iterator<Item = FaultCallContext>,
    ) -> Result<(Event, Option<&[u8]>), Error> {
        let (end, reply) = self
            .completion
            .as_ref()
            .ok_or("abandoned bootstrap request")?;
        let tx = self.counter.tx_bytes();
        let rx = self.counter.rx_bytes();
        let selected = if tx == 0 {
            if *reply != Err(TransportError::Unreachable) {
                return Err("unaccounted zero-byte request".into());
            }
            None
        } else {
            let sent = emitted.next().ok_or("missing bootstrap emission")?;
            if sent.from_host != HostId::new(READER.into())
                || sent.from_peer != identity(pool, READER)
                || sent.to_peer != self.target.peer
                || sent.kind != CallKind::Request
                || sent.transport != path(pool)
                || sent.op != self.op
                || sent.payload != self.payload
                || tx != self.payload.len() as u64
            {
                return Err("unapproved bootstrap emission or path".into());
            }
            Some(sent.transport)
        };
        if rx != reply.as_ref().map_or(0, |b| b.len() as u64) {
            return Err("unaccounted bootstrap reply".into());
        }
        let event = Event {
            at: self.at,
            end: *end,
            peer: self.target.peer.clone(),
            route: self.target.endpoint.kind(),
            selected,
            op: self.op.clone(),
            tx,
            rx,
            result: match reply {
                Ok(_) => "ok",
                Err(TransportError::Unreachable) => "unreachable",
                Err(TransportError::Rejected) => "denied",
                Err(TransportError::NotFound) => "not_found",
                Err(e) => return Err((*e).into()),
            },
            cid: None,
            referrals: Vec::new(),
        };
        Ok((event, reply.as_deref().ok()))
    }
}

#[derive(Default, PartialEq, Eq)]
pub(super) struct Traffic {
    pub events: Vec<Event>,
    pub wire_bytes: u64,
    pub control_bytes: u64,
    pub control_messages: u64,
}

impl Traffic {
    fn record(&mut self, event: Event) {
        self.wire_bytes += event.tx + event.rx;
        if event.op != OP_GET_OBJECT {
            self.control_bytes += event.tx + event.rx;
            self.control_messages += u64::from(event.tx != 0) + u64::from(event.rx != 0);
        }
        self.events.push(event);
    }
}

pub(super) struct Audit<'a> {
    pool: Pool,
    case: Case,
    edition: &'a PublishedCollection,
    tap: Arc<Tap>,
    known: BTreeSet<PeerId>,
    cached: BTreeSet<Cid>,
    attempts: u64,
    bytes: u64,
}

impl<'a> Audit<'a> {
    pub fn new(
        sim: &mut Simulator,
        pool: Pool,
        edition: &'a PublishedCollection,
        case: Case,
    ) -> Self {
        let corrupt = match case {
            Case::BadRoot => Some(edition.root_ref.cid().clone()),
            Case::BadPage => Some(edition.page_refs[BOOK][&7].cid().clone()),
            _ => None,
        };
        let tap = Arc::new(Tap {
            emitted: Mutex::default(),
            corrupt,
        });
        sim.add_fault_hook(tap.clone());
        if case == Case::Cycle {
            sim.inject_next_fault(
                None,
                Some(HostId::new(SECOND.into())),
                Some(OPEN),
                SimFaultAction::mid_stream_drop(0),
            );
        }
        Self {
            pool,
            case,
            edition,
            tap,
            known: BTreeSet::new(),
            cached: BTreeSet::new(),
            attempts: 0,
            bytes: 0,
        }
    }

    pub fn check(
        &mut self,
        sim: &Simulator,
        wire: &Wire,
        visit: &Visit,
        read: &Read,
        limits: SearchLimits,
    ) -> Result<Traffic, Error> {
        let mut expected = vec![
            self.edition.root_ref.cid(),
            self.edition.book_refs[BOOK].cid(),
        ];
        if let Some(page) = self.edition.page_refs[BOOK].get(&visit.page) {
            expected.push(page.cid());
        }
        if !expected.starts_with(&read.checked.iter().map(|(c, _)| c).collect::<Vec<_>>()) {
            return Err("checked a different citation or sibling".into());
        }
        if let Outcome::Verified(bytes) = &read.outcome
            && (read.checked.len() != 3 || !PAGES.contains(&(visit.page, bytes.as_slice())))
        {
            return Err("wrong page bytes or incomplete verified path".into());
        }
        if self.case == Case::InvalidLinks && !matches!(read.outcome, Outcome::InvalidLinks) {
            return Err("did not reject the CID-valid root with missing links".into());
        }
        if let Some(bad) = &self.tap.corrupt
            && (!matches!(read.outcome, Outcome::BadBytes)
                || read.checked.iter().any(|(cid, _)| cid == bad))
        {
            return Err("accepted corrupt bootstrap bytes".into());
        }
        let missing: Vec<_> = expected
            .into_iter()
            .filter(|c| !self.cached.contains(*c))
            .collect();
        self.known.extend(
            visit
                .hints
                .values()
                .flatten()
                .filter(|h| h.pool == self.pool && h.endpoint.kind() == route(self.pool))
                .map(|h| h.peer.clone()),
        );
        let log = wire.take()?;
        let emitted = std::mem::take(&mut *self.tap.emitted.lock().expect("emission log poisoned"));
        let traffic = self.check_calls(log, emitted, read, &missing, limits)?;
        self.cached
            .extend(read.checked.iter().map(|(cid, _)| cid.clone()));
        self.attempts += traffic.events.len() as u64;
        self.bytes += traffic.wire_bytes;
        self.check_network(sim, read)?;
        Ok(traffic)
    }

    fn check_calls(
        &mut self,
        log: Vec<Attempt>,
        emitted: Vec<FaultCallContext>,
        read: &Read,
        missing: &[&Cid],
        limits: SearchLimits,
    ) -> Result<Traffic, Error> {
        let mut emitted = emitted.into_iter();
        let mut traffic = Traffic::default();
        let mut sessions = BTreeMap::new();
        let mut providers = BTreeSet::new();
        let mut opens = 0;
        let mut corrupt = 0;
        let mut fetched = 0;
        let mut search_bytes = 0;
        for attempt in &log {
            let target = &attempt.target;
            let peer = &target.peer;
            check_attempt(self.pool, &self.known, target, &attempt.op)?;
            let (mut event, reply) = attempt.observe(self.pool, &mut emitted)?;
            let report = read.search.as_ref().ok_or("local read emitted a request")?;
            let (number, body) = attempt
                .payload
                .split_at_checked(HEADER)
                .ok_or("short session frame")?;
            if event.op == OPEN {
                opens += 1;
                if !body.is_empty() {
                    return Err("unexpected disclosure in session request".into());
                }
                if opens > report.attempts
                    && !report
                        .neighbors
                        .get(opens - report.attempts - 1)
                        .is_some_and(|n| &n.peer == peer && event.at >= n.verified_at)
                {
                    return Err("lookup outside the observed neighbor order".into());
                }
                sessions.remove(peer);
                if let Some(proof) = reply {
                    let mut expected = number.to_vec();
                    expected.extend(target.endpoint.as_bytes());
                    expected.push(u8::from(*peer == identity(self.pool, BRANCH)));
                    if self.case == Case::Denied || proof != expected {
                        return Err("unapproved admission or session binding".into());
                    }
                    sessions.insert(peer.clone(), number.to_vec());
                }
            } else if sessions.get(peer).map(Vec::as_slice) != Some(number) {
                return Err("request outside a verified session".into());
            } else if event.op == INTRODUCE {
                if limits.max_depth == 0 || opens > report.attempts || body.len() != 1 {
                    return Err("unsolicited or unbounded exchange".into());
                }
                if let Some(bytes) = reply {
                    let contacts = referrals(self.pool, bytes)?;
                    if contacts.len() > body[0] as usize {
                        return Err("excess introductions".into());
                    }
                    for c in contacts {
                        let approved = [ANCHOR, SECOND].into_iter().any(|slot| {
                            *peer == identity(self.pool, slot)
                                && self.case.volunteers(slot).iter().any(|&id| {
                                    c == contact(self.pool, identity(self.pool, id), true)
                                })
                        });
                        if !approved || c.peer == identity(self.pool, READER) {
                            return Err("unapproved referral or reader advertisement".into());
                        }
                        self.known.insert(c.peer.clone());
                        event.referrals.push(c.peer);
                    }
                }
            } else {
                if opens <= report.attempts
                    || *peer != identity(self.pool, BRANCH)
                    || !report.neighbors.iter().any(|n| {
                        &n.peer == peer && n.pool == self.pool && event.end < n.valid_until
                    })
                {
                    return Err("identifier disclosed without admission and query consent".into());
                }
                if event.op == OP_HAS_OBJECT {
                    let cid = HasObjectRequest::decode(body)?.into_cid();
                    if missing.first().copied() != Some(&cid) {
                        return Err("probe did not name the first missing path object".into());
                    }
                    if let Some(bytes) = reply {
                        if HasObjectResponse::decode(bytes)?.is_present() {
                            providers.insert(peer.clone());
                            event.result = "present";
                        } else {
                            event.result = "absent";
                        }
                    }
                    event.cid = Some(cid);
                } else {
                    let cid = GetObjectRequest::decode(body)?.into_cid();
                    if !providers.contains(peer) || missing.get(fetched).copied() != Some(&cid) {
                        return Err("unconfirmed provider or off-path GetObject".into());
                    }
                    if let Some(raw) = reply {
                        match cid.verify_raw_bytes(raw) {
                            Ok(()) => fetched += 1,
                            Err(ObjectError::CidMismatch { .. }) => {
                                event.result = "corrupt";
                                corrupt += 1;
                            }
                            Err(err) => return Err(err.into()),
                        }
                    }
                    event.cid = Some(cid);
                }
            }
            if opens <= report.attempts {
                search_bytes += event.tx + event.rx;
            }
            traffic.record(event);
        }
        if emitted.next().is_some()
            || read.telemetry.corrupt_rejections != corrupt
            || corrupt != u64::from(self.tap.corrupt.is_some())
            || fetched as u64 != read.telemetry.remote_fetches
            || missing.is_empty() != read.search.is_none()
        {
            return Err("unobserved traffic, local refresh or corrupt acceptance".into());
        }
        if let Some(s) = &read.search
            && (opens != s.attempts + s.neighbors.len()
                || s.attempts > limits.max_attempts
                || s.contacts > limits.max_contacts
                || s.deepest_attempt > limits.max_depth
                || s.peak_pending > limits.max_pending
                || s.peak_concurrent > limits.max_concurrent
                || s.by_source
                    .values()
                    .any(|u| u.contacts.max(u.attempts) > limits.max_per_source)
                || s.elapsed > limits.timeout
                || s.control_bytes > limits.max_control_bytes
                || search_bytes > s.control_bytes as u64)
        {
            return Err("search attempts, time or control charges outside budget".into());
        }
        Ok(traffic)
    }

    fn check_network(&self, sim: &Simulator, read: &Read) -> Result<(), Error> {
        let id = HostId::new(READER.into());
        let network = sim.network_telemetry();
        let reader = network.host(id).ok_or("missing reader telemetry")?;
        if sim.active_transfer_count() != 0
            || sim.host_accepts_inbound(id)?
            || reader.requests_received != 0
            || reader.requests_sent != self.attempts
            || network.total_tx_bytes() != self.bytes
            || network.total_rx_bytes() != self.bytes
            || network.per_host.iter().any(|(host, n)| {
                (*host != id && n.requests_sent != 0)
                    || n.streams_received + n.streams_opened + n.streams_open_failed != 0
            })
            || sim.trace_events().iter().any(|e| {
                matches!(
                    e.event_kind,
                    TraceEventKind::StoreUnpinObject | TraceEventKind::StoreDeleteObject
                ) || (e.host_id == Some(id)
                    && matches!(
                        e.event_kind,
                        TraceEventKind::NetHandlerRegistered | TraceEventKind::StorePinObject
                    ))
            })
        {
            return Err("unaccounted traffic, unsolicited serving or pin change".into());
        }
        let store = sim.host_store(id)?;
        if store.live_object_cids() != self.cached
            || !store.durable_object_cids().is_subset(&self.cached)
            || (matches!(read.outcome, Outcome::Verified(_))
                && store.durable_object_cids() != self.cached)
        {
            return Err("reader cache disagrees with verified path".into());
        }
        let branch = HostId::new(BRANCH.into());
        if self.case == Case::Outbound && sim.host_accepts_inbound(branch)? {
            return Err("outbound-only branch admits incoming calls".into());
        }
        for host in sim.host_ids() {
            if !sim.host_state(host)?.is_departed() {
                let pin = (host == branch && self.case != Case::NoHolder)
                    .then_some(self.edition.root_ref.cid());
                check_store(&sim.host_store(host)?, pin)?;
            }
        }
        Ok(())
    }
}

pub(super) fn check_store(store: &SimLocalStore, pin: Option<&Cid>) -> Result<(), Error> {
    if !store.usage_snapshot().is_within_budget() {
        return Err("bootstrap store over live or durable budget".into());
    }
    if let Some(root) = pin
        && (!store.durable_pinned_cids().contains(root)
            || !store.contains_durable_object(root)
            || !store.live_object_cids().contains(root))
    {
        return Err("bootstrap host lost its pin or pinned bytes".into());
    }
    for cid in store.durable_object_cids() {
        let raw = store
            .get_durable_object(&cid)
            .ok_or("missing durable bootstrap bytes")?;
        cid.verify_raw_bytes(&raw)?;
    }
    Ok(())
}

fn check_attempt(
    pool: Pool,
    known: &BTreeSet<PeerId>,
    target: &Contact,
    op: &OperationId,
) -> Result<(), Error> {
    if target.pool != pool
        || target.endpoint.kind() != route(pool)
        || !known.contains(&target.peer)
        || target.peer == identity(pool, READER)
        || ![OPEN, INTRODUCE, OP_HAS_OBJECT, OP_GET_OBJECT].contains(op)
    {
        return Err("foreign, unobserved or unsolicited bootstrap attempt".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bootstrap::session::Dialer;
    use collective_host::OP_ANNOUNCE_ROOT;
    use collective_sim::HostConfig;
    use collective_storage::LocalStore;
    use collective_transport::PeerTransport;

    #[test]
    fn storage_audit_requires_the_pin_and_rechecks_the_stored_bytes() {
        let mut sim = Simulator::with_seed(1000);
        let ctx = sim.add_host(HostConfig::new(1024)).unwrap();
        let store = ctx.store().clone();
        let cid = sim
            .block_on(async move {
                let cid = Cid::from_draft_sha256(b"root");
                store
                    .put_object(&cid, Arc::from(&b"root"[..]))
                    .await
                    .unwrap();
                store.flush().await.unwrap();
                assert!(check_store(&store, Some(&cid)).is_err());
                store.pin_object(&cid).await.unwrap();
                store.flush().await.unwrap();
                cid
            })
            .unwrap();
        check_store(ctx.store(), Some(&cid)).unwrap();
        assert!(ctx.store().corrupt_stored_object(&cid));
        assert!(check_store(ctx.store(), Some(&cid)).is_err());
    }

    #[test]
    fn rejected_reader_offer_is_visible_even_without_a_wire_emission() {
        let mut sim = Simulator::with_seed(1000);
        let ctx = sim.add_host(HostConfig::new(64 * 1024)).unwrap();
        let wire = Arc::new(Wire::new(&ctx));
        let reader = Dialer::new(wire.clone(), Pool::Public);
        let result = sim
            .block_on(async move {
                reader
                    .request(
                        &identity(Pool::Public, ANCHOR),
                        OP_ANNOUNCE_ROOT,
                        Bytes::new(),
                        CallOptions::default(),
                    )
                    .await
            })
            .unwrap();
        assert_eq!(result, Err(TransportError::Rejected));
        assert_eq!(sim.network_telemetry().total_tx_bytes(), 0);
        assert!(wire.take().is_err());
    }
}
