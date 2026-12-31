//! Test-only adapter shared by the loopback and simulator collection tests.
//! Each supplied channel gets two independent tickets for the same transcript.
//! A simulated source selects an already established channel, not a principal.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use collective_runtime::{
    BoxFuture, CancellationToken, ChaCha20RngSource, Clock, DurationNs, InstantNs, RngSource,
};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, ChannelBinding, ClientIdentity, ClientWindows, ContactBody,
    ContactEndpoint, ContactLimits, ContactPurpose, ContactRecord, ContactRevision, ContactRoutes,
    ContactScope, ContactTimeNs, ContactVerifier, EndpointDescriptor, Freshness, OperationId,
    PeerContext, PeerHandler, PeerId, PeerTransport, Permission, ProofDirection, ReachabilityMode,
    RequestReply, RoutedSession, RoutingPolicy, ScopedPeer, SessionAcceptor, SessionAdmission,
    SessionBinding, SessionCall, SessionChannel, SessionDialer, SessionPolicy, SessionProofs,
    SessionRoute, SessionTarget, SessionVerifier, StreamOptions, TransportError, TransportKind,
    TransportRouter,
};

const LIFE: DurationNs = DurationNs::from_hours(1);

struct Tickets {
    contact: ContactBody,
    issued: Mutex<Vec<SessionBinding>>,
    grant: Permission,
}

impl ContactVerifier for Tickets {
    fn active_key(&self, peer: &ScopedPeer, key: &[u8]) -> bool {
        peer == &self.contact.subject && key == self.contact.verification_key
    }

    fn adapter_matches(&self, _: &ScopedPeer, endpoint: &ContactEndpoint) -> bool {
        self.contact.endpoints.contains(endpoint)
    }

    fn verify_owner(&self, body: &ContactBody, signature: &[u8]) -> Option<Bytes> {
        (body == &self.contact && signature == b"owner").then_some(Bytes::from_static(b"body"))
    }

    fn independently_confirmed(
        &self,
        _: &ScopedPeer,
        _: &ContactRecord,
        _: &ContactRevision,
    ) -> bool {
        false
    }
}

impl SessionVerifier for Tickets {
    fn verify(
        &self,
        binding: &SessionBinding,
        direction: ProofDirection,
        proof: &[u8],
    ) -> Option<Permission> {
        let label = match direction {
            ProofDirection::ServerToClient => b"server",
            ProofDirection::ClientToServer => b"caller",
        };
        (proof == [label.as_slice(), &binding.connection].concat()
            && self.issued.lock().unwrap().contains(binding))
        .then(|| self.grant.clone())
    }
}

impl SessionAdmission for Tickets {
    fn introduction(&self, target: &SessionTarget, _: &ClientIdentity) -> Option<Permission> {
        (target.server == self.contact.subject).then(|| self.grant.clone())
    }

    fn confirm(&self, binding: &SessionBinding, _: ProofDirection) -> Option<Permission> {
        self.issued
            .lock()
            .unwrap()
            .contains(binding)
            .then(|| self.grant.clone())
    }
}

pub struct Service {
    pub listener: SessionAcceptor,
    _routes: ContactRoutes,
    route: SessionRoute,
    clock: Arc<dyn Clock>,
    tickets: Arc<Tickets>,
    calls: Mutex<BTreeMap<Option<PeerId>, PeerContext>>,
}

impl Service {
    pub fn new(clock: Arc<dyn Clock>, server: ScopedPeer) -> Arc<Self> {
        let kind = match server.scope {
            ContactScope::PublicDirect => TransportKind::DirectTcp,
            _ => TransportKind::Tor,
        };
        let name = Bytes::from(format!(
            "{:?}/{:?}/{}",
            server.scope, server.role, server.peer_id
        ));
        let tickets = Arc::new(Tickets {
            contact: ContactBody {
                purpose: ContactPurpose::Contact,
                subject: server.clone(),
                verification_key: name.clone(),
                revision: 1,
                issued_at: ContactTimeNs(1),
                expires_at: ContactTimeNs(1 + LIFE.0),
                endpoints: vec![ContactEndpoint {
                    descriptor: EndpointDescriptor::new(kind, name),
                    adapter_id: None,
                }],
            },
            issued: Mutex::default(),
            grant: Permission {
                until: clock.now().saturating_add(LIFE),
                revoked: CancellationToken::new(),
            },
        });
        let mut routes = ContactRoutes::new(
            RoutingPolicy::new([kind]),
            ContactLimits {
                max_endpoints: 1,
                max_bytes: 1024,
                max_lifetime: LIFE,
            },
            tickets.clone(),
        );
        let now = Freshness::Trusted(ContactTimeNs(1));
        let _ = routes
            .update(&server, tickets.contact.clone(), b"owner", now)
            .unwrap();
        let route = routes.session_route(&server, now, clock.clone()).unwrap();
        let policy = SessionPolicy::new(tickets.clone()).with_admission(tickets.clone());
        Arc::new(Self {
            listener: SessionAcceptor::new(route.clone(), 0, policy).unwrap(),
            _routes: routes,
            route,
            clock,
            tickets,
            calls: Mutex::default(),
        })
    }

    pub async fn connect(
        self: &Arc<Self>,
        source: Option<PeerId>,
        collection: &[u8],
        wire: Arc<dyn PeerTransport>,
        prove_caller: bool,
    ) -> Result<RoutedSession, TransportError> {
        let server = self.route.peer();
        let sequence = self.tickets.issued.lock().unwrap().len() as u64;
        let tag = format!("{:?}/{}/{}", server.scope, server.peer_id, sequence);
        let mut clients = ClientWindows::new(
            self.clock.clone(),
            ChaCha20RngSource::new(73).crypto_stream(&tag),
            LIFE,
            LIFE,
        );
        let window = clients.reader(collection, server);
        let router = TransportRouter::new(
            RoutingPolicy::dual_prefer_direct(),
            ReachabilityMode::NatRestricted,
            self.clock.clone(),
        );
        router
            .register_session_dialer(Arc::new(Dial {
                service: self.clone(),
                source,
                wire,
                clients: Arc::new(Mutex::new(clients)),
                prove_caller,
            }))
            .unwrap();
        let policy = SessionPolicy::new(self.tickets.clone()).with_admission(self.tickets.clone());
        router
            .open_session(
                &self.route,
                0,
                &window,
                &policy,
                InstantNs::MAX,
                &CancellationToken::new(),
            )
            .await
    }

    pub fn handler(self: &Arc<Self>, inner: Arc<dyn PeerHandler>) -> Arc<dyn PeerHandler> {
        Arc::new(Bound(self.clone(), inner))
    }
}

struct Dial {
    service: Arc<Service>,
    source: Option<PeerId>,
    wire: Arc<dyn PeerTransport>,
    clients: Arc<Mutex<ClientWindows>>,
    prove_caller: bool,
}

impl SessionDialer for Dial {
    fn kind(&self) -> TransportKind {
        self.service.route.endpoints()[0].descriptor.kind()
    }

    fn dial<'a>(
        &'a self,
        target: &'a SessionTarget,
        client: &'a ClientIdentity,
        _: CancellationToken,
    ) -> BoxFuture<'a, Result<Box<dyn SessionChannel>, TransportError>> {
        Box::pin(async move {
            let connection = {
                let mut issued = self.service.tickets.issued.lock().unwrap();
                let connection = Bytes::from(format!("connection-{}", issued.len()));
                issued.push(SessionBinding {
                    target: target.clone(),
                    client: client.clone(),
                    connection: connection.clone(),
                });
                connection
            };
            let proofs = SessionProofs {
                server_proof: Bytes::from([b"server".as_slice(), &connection].concat()),
                caller_proof: self
                    .prove_caller
                    .then(|| Bytes::from([b"caller".as_slice(), &connection].concat())),
            };
            let channel = ChannelBinding {
                endpoint: target.endpoint.clone(),
                connection,
                disconnected: CancellationToken::new(),
            };
            let context = self.service.listener.accept(
                client.clone(),
                &channel,
                &proofs,
                CancellationToken::new(),
            )?;
            self.service
                .calls
                .lock()
                .unwrap()
                .insert(self.source.clone(), context);
            Ok(Box::new(Channel {
                service: self.service.clone(),
                channel,
                proofs,
                wire: self.wire.clone(),
                _clients: self.clients.clone(),
            }) as Box<dyn SessionChannel>)
        })
    }
}

struct Channel {
    service: Arc<Service>,
    channel: ChannelBinding,
    proofs: SessionProofs,
    wire: Arc<dyn PeerTransport>,
    _clients: Arc<Mutex<ClientWindows>>,
}

impl SessionChannel for Channel {
    fn binding(&self) -> &ChannelBinding {
        &self.channel
    }

    fn proofs(&self) -> &SessionProofs {
        &self.proofs
    }

    fn request(
        &self,
        _: &SessionCall,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'_, Result<Bytes, TransportError>> {
        self.wire
            .request(&self.service.route.peer().peer_id, op, payload, opts)
    }

    fn open_stream(
        &self,
        _: &SessionCall,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'_, Result<BoxChunkStream, TransportError>> {
        self.wire
            .open_stream(&self.service.route.peer().peer_id, op, payload, opts)
    }
}

struct Bound(Arc<Service>, Arc<dyn PeerHandler>);

impl Bound {
    fn context(&self, ctx: &PeerContext) -> Result<PeerContext, TransportError> {
        self.0
            .calls
            .lock()
            .unwrap()
            .get(&ctx.source().cloned())
            .map(PeerContext::child)
            .ok_or(TransportError::Rejected)
    }
}

impl PeerHandler for Bound {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            self.1
                .handle_request(&self.context(ctx)?, op, payload)
                .await
        })
    }

    fn handle_request_reply<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<RequestReply, TransportError>> {
        Box::pin(async move {
            self.1
                .handle_request_reply(&self.context(ctx)?, op, payload)
                .await
        })
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async move { self.1.handle_stream(&self.context(ctx)?, op, payload).await })
    }
}
