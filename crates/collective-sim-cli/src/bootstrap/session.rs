//! In-memory doubles for a single reader per pool. Session numbers correlate
//! metered messages; they are not credentials. The accepting edge supplies
//! the result of checking the caller independently of the simulator's ID.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use collective_host::contact::{
    Action, Admission, Contact, ContactCall, IncomingLimits, IncomingSession, Introducer, Neighbor,
    Permission, Pool, Referrals, Restrictions, ScopedSession, ScopedSessions,
};
use collective_host::{Host, OP_GET_OBJECT, OP_HAS_OBJECT};
use collective_runtime::{BoxFuture, CancellationToken, Clock, DurationNs, InstantNs};
use collective_transport::TransportError::{MalformedResponse, Rejected};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, EndpointDescriptor, OperationId, PeerContext, PeerHandler,
    PeerId, PeerTransport, StreamOptions, TransportError,
};

use super::audit::Wire;
use super::{LIMITS, REQUEST_TIMEOUT};

pub(super) const OPEN: OperationId = OperationId::from_static("bootstrap.open");
pub(super) const INTRODUCE: OperationId = OperationId::from_static("bootstrap.introduce");
pub(super) const HEADER: usize = 8;
const ID: usize = 10;
const RECORD: usize = ID + 1;
const PROOF: usize = HEADER + RECORD + 1;
pub(super) const ATTEMPT_BYTES: usize = HEADER + PROOF + HEADER + 1 + 1;

pub(super) fn restrictions(pool: Pool) -> Restrictions {
    Restrictions {
        local: Pool::Public,
        link: pool,
        invitation: matches!(pool, Pool::Private(_)).then_some(pool),
    }
}

// The fixture has one fixed route per name, issued at time zero. Forwarding
// the compact record cannot refresh it. The last byte models a separately
// checked owner grant to pass the contact on, not a claim about holdings.
fn scope_prefix(pool: Pool) -> Vec<u8> {
    let (tag, handle) = match pool {
        Pool::Public => (0, 0),
        Pool::TorOnly => (1, 0),
        Pool::Private(n) => (2, n),
    };
    let mut bytes = vec![tag];
    bytes.extend(handle.to_be_bytes());
    bytes
}

pub(super) fn identity(pool: Pool, slot: u8) -> PeerId {
    let mut name = scope_prefix(pool);
    name.push(slot);
    PeerId::new(name)
}

pub(super) fn contact(pool: Pool, peer: PeerId, forward: bool) -> Contact {
    let mut record = peer.as_bytes().to_vec();
    record.push(u8::from(forward));
    Contact {
        pool,
        peer,
        endpoint: EndpointDescriptor::new(super::route(pool), record),
        issued_at: InstantNs::ZERO,
        expires_at: InstantNs::ZERO.saturating_add(LIMITS.bounds.lifetime),
    }
}

fn decode(pool: Pool, record: &[u8]) -> Result<Contact, TransportError> {
    if record.len() != RECORD || record[ID] > 1 || !record.starts_with(&scope_prefix(pool)) {
        return Err(MalformedResponse);
    }
    let peer = PeerId::try_from(&record[..ID]).map_err(|_| MalformedResponse)?;
    Ok(contact(pool, peer, record[ID] == 1))
}

pub(super) fn referrals(pool: Pool, bytes: &[u8]) -> Result<Vec<Contact>, TransportError> {
    let (&count, records) = bytes.split_first().ok_or(MalformedResponse)?;
    let (records, tail) = records.as_chunks::<RECORD>();
    if !tail.is_empty()
        || records.len() > LIMITS.bounds.max_referrals
        || records.len() != usize::from(count)
    {
        return Err(MalformedResponse);
    }
    records.iter().map(|r| decode(pool, r)).collect()
}

pub(super) struct CallerProof {
    pub channel: PeerId,
    pub principal: PeerId,
}

pub(super) struct Gate {
    pub pool: Pool,
    pub approved_caller: Option<CallerProof>,
}

struct Caller<'a> {
    context: PeerContext,
    proof: Option<&'a CallerProof>,
}

impl IncomingSession for Caller<'_> {
    fn context(&self) -> &PeerContext {
        &self.context
    }

    fn caller(&self, _: Pool, _: &PeerId) -> Result<Option<&PeerId>, TransportError> {
        Ok(self.proof.map(|proof| &proof.principal))
    }
}

impl Gate {
    fn inbound(&self, ctx: &PeerContext) -> Result<Caller<'_>, TransportError> {
        if ctx.transport() != super::path(self.pool) {
            return Err(Rejected);
        }
        if matches!(self.pool, Pool::Private(_)) {
            // A slot can identify which simulated channel this is, but never
            // supply its admission or the principal seen by the host.
            let proof = self.approved_caller.as_ref().ok_or(Rejected)?;
            if ctx.source() != Some(&proof.channel) {
                return Err(Rejected);
            }
        }
        Ok(Caller {
            context: PeerContext::new(super::route(self.pool), ctx.cancel().clone()),
            proof: self.approved_caller.as_ref(),
        })
    }
}

impl Admission for Gate {
    fn permit(&self, pool: Pool, action: Action<'_>) -> Option<Permission> {
        if pool != self.pool {
            return None;
        }
        if let Action::IntroduceTo(caller) = action
            && (caller != self.approved_caller.as_ref().map(|p| &p.principal)
                || (matches!(pool, Pool::Private(_)) && caller.is_none()))
        {
            return None;
        }
        Some(Permission {
            until: InstantNs::ZERO.saturating_add(LIMITS.bounds.lifetime),
            revoked: CancellationToken::new(),
        })
    }

    fn safe_route(&self, hint: &Contact) -> bool {
        decode(self.pool, hint.endpoint.as_bytes()).as_ref() == Ok(hint)
    }

    fn consented(&self, hint: &Contact) -> bool {
        hint.endpoint.as_bytes().last() == Some(&1)
    }
}

pub(super) struct Dialer {
    wire: Arc<Wire>,
    pub gate: Arc<Gate>,
    next: AtomicU64,
    observed: Mutex<BTreeMap<PeerId, Contact>>,
    queries: Mutex<BTreeMap<PeerId, Session>>,
}

#[derive(Clone)]
struct Session {
    wire: Arc<Wire>,
    bound: Contact,
    number: [u8; HEADER],
    until: InstantNs,
    queries: bool,
}

impl Dialer {
    pub fn new(wire: Arc<Wire>, pool: Pool) -> Self {
        Self {
            wire,
            gate: Arc::new(Gate {
                pool,
                approved_caller: None,
            }),
            next: 1.into(),
            observed: Mutex::default(),
            queries: Mutex::default(),
        }
    }

    async fn connect(
        &self,
        hint: &Contact,
        deadline: InstantNs,
        cancel: &CancellationToken,
    ) -> Result<Session, TransportError> {
        let now = self.wire.now();
        if !self.gate.safe_route(hint) || now >= hint.expires_at || now >= deadline {
            return Err(self.wire.forbidden());
        }
        let number = self.next.fetch_add(1, Ordering::Relaxed).to_be_bytes();
        let opts = CallOptions::new(deadline.saturating_duration_since(now), PROOF)
            .with_cancel(cancel.clone());
        let proof = self
            .wire
            .call(hint, OPEN, Bytes::copy_from_slice(&number), opts)
            .await?;
        if proof.len() != PROOF || proof[..HEADER] != number || proof[PROOF - 1] > 1 {
            return Err(MalformedResponse);
        }
        let bound = decode(self.gate.pool, &proof[HEADER..PROOF - 1])?;
        if bound != *hint || self.wire.now() >= deadline {
            return Err(Rejected);
        }
        Ok(Session {
            wire: self.wire.clone(),
            until: bound.expires_at,
            bound,
            number,
            queries: proof[PROOF - 1] == 1,
        })
    }

    /// Recheck the exact binding learned during this search on a fresh
    /// connection. A verified neighbor need not consent to content queries.
    pub async fn admit(&self, neighbor: &Neighbor) -> Result<bool, TransportError> {
        let hint = self
            .observed
            .lock()
            .expect("contact bindings poisoned")
            .remove(&neighbor.peer)
            .ok_or(Rejected)?;
        let deadline = self
            .wire
            .now()
            .saturating_add(REQUEST_TIMEOUT)
            .min(neighbor.valid_until);
        if self
            .gate
            .permit(neighbor.pool, Action::Contact(&hint))
            .is_none()
        {
            return Err(Rejected);
        }
        let mut session = self
            .connect(&hint, deadline, &CancellationToken::new())
            .await?;
        if !session.queries {
            return Ok(false);
        }
        session.until = session.until.min(neighbor.valid_until);
        self.queries
            .lock()
            .expect("query sessions poisoned")
            .insert(neighbor.peer.clone(), session);
        Ok(true)
    }

    pub fn close(&self) {
        self.observed
            .lock()
            .expect("contact bindings poisoned")
            .clear();
        self.queries
            .lock()
            .expect("query sessions poisoned")
            .clear();
    }
}

impl ScopedSessions for Dialer {
    fn open<'a>(
        &'a self,
        expected: &'a Contact,
        call: &'a ContactCall,
    ) -> BoxFuture<'a, Result<Box<dyn ScopedSession>, TransportError>> {
        Box::pin(async move {
            if call.attempt_bytes < ATTEMPT_BYTES {
                return Err(Rejected);
            }
            let session = self.connect(expected, call.deadline, &call.cancel).await?;
            self.observed
                .lock()
                .expect("contact bindings poisoned")
                .insert(session.bound.peer.clone(), session.bound.clone());
            Ok(Box::new(session) as Box<dyn ScopedSession>)
        })
    }
}

impl Session {
    async fn send(
        &self,
        op: OperationId,
        body: &[u8],
        mut opts: CallOptions,
    ) -> Result<Bytes, TransportError> {
        let now = self.wire.now();
        if now >= self.until {
            return Err(Rejected);
        }
        opts.timeout = opts.timeout.min(self.until.saturating_duration_since(now));
        let mut frame = self.number.to_vec();
        frame.extend(body);
        self.wire.call(&self.bound, op, frame.into(), opts).await
    }
}

impl ScopedSession for Session {
    fn verified_contact(&self) -> Option<&Contact> {
        (self.wire.now() < self.until).then_some(&self.bound)
    }

    fn admission(&self) -> Option<Permission> {
        self.verified_contact().map(|_| Permission {
            until: self.until,
            revoked: CancellationToken::new(),
        })
    }

    fn introductions<'a>(
        &'a mut self,
        call: &'a ContactCall,
        reply: &'a mut Referrals,
    ) -> BoxFuture<'a, Result<(), TransportError>> {
        Box::pin(async move {
            let count = reply
                .remaining_contacts()
                .min(reply.remaining_bytes() / self.bound.control_bytes());
            if count == 0 {
                return Ok(());
            }
            let opts = CallOptions::new(
                call.deadline.saturating_duration_since(self.wire.now()),
                1 + count * RECORD,
            )
            .with_cancel(call.cancel.clone());
            let raw = self.send(INTRODUCE, &[count as u8], opts).await?;
            for hint in referrals(self.bound.pool, &raw)? {
                reply.push(hint)?;
            }
            Ok(())
        })
    }
}

impl PeerTransport for Dialer {
    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            if op != OP_HAS_OBJECT && op != OP_GET_OBJECT {
                return Err(self.wire.forbidden());
            }
            let session = self
                .queries
                .lock()
                .expect("query sessions poisoned")
                .get(peer)
                .cloned()
                .ok_or_else(|| self.wire.forbidden())?;
            session.send(op, &payload, opts).await
        })
    }

    fn open_stream<'a>(
        &'a self,
        _: &'a PeerId,
        _: OperationId,
        _: Bytes,
        _: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async { Err(self.wire.forbidden()) })
    }
}

pub(super) struct Server {
    gate: Arc<Gate>,
    clock: Arc<dyn Clock>,
    own: Contact,
    active: Mutex<Option<[u8; HEADER]>>,
    introducer: Introducer,
    volunteers: Vec<Contact>,
    objects: Option<Arc<dyn PeerHandler>>,
}

impl Server {
    pub fn new(
        host: &Host,
        gate: Gate,
        volunteers: Vec<Contact>,
        objects: Option<Arc<dyn PeerHandler>>,
    ) -> Result<Self, TransportError> {
        let gate = Arc::new(gate);
        let limits = IncomingLimits {
            bounds: LIMITS.bounds,
            max_request_bytes: HEADER + 1,
            max_reply_bytes: LIMITS.bounds.max_contact_bytes * LIMITS.bounds.max_referrals,
            timeout: REQUEST_TIMEOUT,
            window: DurationNs::from_secs(10),
            max_requests: 8,
            max_per_source: 4,
            max_concurrent: 1,
        };
        Ok(Self {
            own: contact(gate.pool, host.peer_id().clone(), true),
            clock: host.clock().clone(),
            active: Mutex::default(),
            introducer: host.introducer(restrictions(gate.pool), limits, gate.clone())?,
            gate,
            volunteers,
            objects,
        })
    }
}

impl PeerHandler for Server {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            let pool = self.gate.pool;
            if self.clock.now() >= self.own.expires_at {
                return Err(Rejected);
            }
            let caller = self.gate.inbound(ctx)?;
            let number = *payload.first_chunk::<HEADER>().ok_or(Rejected)?;
            if op == OPEN && payload.len() == HEADER {
                *self.active.lock().expect("session poisoned") = Some(number);
                let mut proof = number.to_vec();
                proof.extend(self.own.endpoint.as_bytes());
                proof.push(u8::from(self.objects.is_some()));
                return Ok(proof.into());
            }
            if *self.active.lock().expect("session poisoned") != Some(number) {
                return Err(Rejected);
            }
            if op == INTRODUCE && payload.len() == HEADER + 1 {
                let wanted = usize::from(payload[HEADER]);
                let contacts = self
                    .introducer
                    .reply(pool, &caller, payload.len(), |max| async move {
                        Ok(&self.volunteers[..wanted.min(max).min(self.volunteers.len())])
                    })
                    .await?;
                let mut reply = vec![contacts.len() as u8];
                for c in contacts {
                    reply.extend(c.endpoint.as_bytes());
                }
                return Ok(reply.into());
            }
            if op != OP_HAS_OBJECT && op != OP_GET_OBJECT {
                return Err(Rejected);
            }
            self.objects
                .as_ref()
                .ok_or(Rejected)?
                .handle_request(&caller.context, op, payload.slice(HEADER..))
                .await
        })
    }

    fn handle_stream<'a>(
        &'a self,
        _: &'a PeerContext,
        _: OperationId,
        _: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async { Err(Rejected) })
    }
}
