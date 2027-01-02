use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use collective_runtime::{BoxFuture, CancellationToken, Clock, DurationNs, InstantNs, RngSource};
use collective_sim::{
    CircuitAction, HostConfig, HostContext, LinkProfile, ScopedEvent, ScopedEventKind,
    ScopedFrameKind, SimConfig, SimFaultAction, Simulator, TorCircuitProfile, TraceFingerprint,
    TraceMode, bytes_per_sec,
};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, ClientIdentity, ClientRole, ClientWindow, ClientWindows,
    ContactBody, ContactEndpoint, ContactLimits, ContactPurpose, ContactRecord, ContactRevision,
    ContactRoutes, ContactScope, ContactTimeNs, ContactVerifier, EndpointDescriptor, Freshness,
    OperationId, PeerContext, PeerHandler, PeerId, PeerTransport, Permission, ProofDirection,
    ReachabilityMode, RoutedSession, RoutingPolicy, ScopedPeer, ServingRole, SessionAcceptor,
    SessionAdmission, SessionBinding, SessionPolicy, SessionRoute, SessionTarget, SessionVerifier,
    StreamOptions, TransportError, TransportKind, TransportRouter,
};

const OP: OperationId = OperationId::from_static("test.echo");
const LIFE: DurationNs = DurationNs::from_secs(60);
const TOR: ContactScope = ContactScope::PublicTorOnly;

fn dual() -> HostConfig {
    let tor = TorCircuitProfile::standard()
        .with_circuit_setup_delay(DurationNs::from_millis(20))
        .with_circuit_setup_jitter(DurationNs::ZERO)
        .with_base_rtt(DurationNs::from_millis(2))
        .with_max_jitter(DurationNs::ZERO)
        .with_per_circuit_bps(0);
    HostConfig::new(4096).with_dual_profile(LinkProfile::ideal(), tor, false)
}

struct Owner(ContactBody);

impl ContactVerifier for Owner {
    fn active_key(&self, peer: &ScopedPeer, key: &[u8]) -> bool {
        *peer == self.0.subject && key == self.0.verification_key
    }

    fn adapter_matches(&self, _: &ScopedPeer, endpoint: &ContactEndpoint) -> bool {
        self.0.endpoints.contains(endpoint)
    }

    fn verify_owner(&self, body: &ContactBody, signature: &[u8]) -> Option<Bytes> {
        (*body == self.0 && signature == b"signed").then(|| body.verification_key.clone())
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

// A ticket identifies exactly one direction and transcript. Neither the
// simulated machine number nor the proposed name is a ticket.
#[derive(Default)]
struct Tickets(Mutex<Vec<(ProofDirection, SessionBinding)>>);

impl Tickets {
    fn issue(&self, direction: ProofDirection, binding: &SessionBinding) -> Bytes {
        let mut tickets = self.0.lock().unwrap();
        let index = u32::try_from(tickets.len()).unwrap();
        tickets.push((direction, binding.clone()));
        Bytes::copy_from_slice(&index.to_be_bytes())
    }

    fn grant(&self) -> Permission {
        Permission {
            until: InstantNs::MAX,
            revoked: CancellationToken::new(),
        }
    }
}

impl SessionVerifier for Tickets {
    fn verify(
        &self,
        binding: &SessionBinding,
        direction: ProofDirection,
        proof: &[u8],
    ) -> Option<Permission> {
        let index = u32::from_be_bytes(proof.try_into().ok()?);
        let tickets = self.0.lock().unwrap();
        let (issued_direction, issued) = tickets.get(index as usize)?;
        (*issued_direction == direction && issued == binding).then(|| self.grant())
    }
}

impl SessionAdmission for Tickets {
    fn introduction(&self, _: &SessionTarget, _: &ClientIdentity) -> Option<Permission> {
        Some(self.grant())
    }

    fn confirm(&self, _: &SessionBinding, _: ProofDirection) -> Option<Permission> {
        Some(self.grant())
    }
}

struct Probe {
    listener: SessionAcceptor,
    received: Mutex<Vec<PeerContext>>,
}

impl Probe {
    fn receive(&self, ctx: &PeerContext) {
        assert!(ctx.source().is_none());
        ctx.admitted_by(&self.listener).unwrap();
        self.received.lock().unwrap().push(ctx.clone());
    }
}

impl PeerHandler for Probe {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        _: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        self.receive(ctx);
        Box::pin(async { Ok(payload) })
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        _: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.receive(ctx);
        Box::pin(async { Ok(BoxChunkStream::from_chunks([Ok(payload)])) })
    }
}

struct Service {
    _contacts: ContactRoutes,
    route: SessionRoute,
    probe: Arc<Probe>,
}

struct Fixture {
    clock: Arc<dyn Clock>,
    tickets: Arc<Tickets>,
}

impl Fixture {
    fn new(sim: &Simulator) -> Self {
        Self {
            clock: Arc::new(sim.clock()),
            tickets: Arc::default(),
        }
    }

    fn policy(&self) -> SessionPolicy {
        SessionPolicy::new(self.tickets.clone()).with_admission(self.tickets.clone())
    }

    fn serve(
        &self,
        host: &HostContext,
        scope: ContactScope,
        role: ServingRole,
        name: &'static [u8],
    ) -> Service {
        let peer = ScopedPeer {
            scope,
            role,
            peer_id: PeerId::from_static(name),
        };
        let kind = match scope {
            ContactScope::PublicDirect => TransportKind::DirectTcp,
            _ => TransportKind::Tor,
        };
        let body = ContactBody {
            purpose: ContactPurpose::Contact,
            subject: peer.clone(),
            verification_key: Bytes::from([b"key:", name].concat()),
            revision: 7,
            issued_at: ContactTimeNs(0),
            expires_at: ContactTimeNs(LIFE.0),
            endpoints: vec![ContactEndpoint {
                descriptor: EndpointDescriptor::new(kind, [b"address:", name].concat()),
                adapter_id: Some(Bytes::from([b"adapter:", name].concat())),
            }],
        };
        let mut contacts = ContactRoutes::new(
            RoutingPolicy::dual_prefer_direct(),
            ContactLimits {
                max_endpoints: 1,
                max_bytes: 512,
                max_lifetime: LIFE,
            },
            Arc::new(Owner(body.clone())),
        );
        let now = Freshness::Trusted(ContactTimeNs(self.clock.now().0));
        let _ = contacts.update(&peer, body, b"signed", now).unwrap();
        let route = contacts
            .session_route(&peer, now, self.clock.clone())
            .unwrap();
        let listener = SessionAcceptor::new(route.clone(), 0, self.policy()).unwrap();
        let probe = Arc::new(Probe {
            listener: listener.clone(),
            received: Mutex::default(),
        });
        let tickets = self.tickets.clone();
        host.transport()
            .register_service(listener, probe.clone(), move |binding| {
                tickets.issue(ProofDirection::ServerToClient, binding)
            })
            .unwrap();
        Service {
            _contacts: contacts,
            route,
            probe,
        }
    }

    fn windows(&self, host: &HostContext, tag: &str) -> ClientWindows {
        ClientWindows::new(
            self.clock.clone(),
            host.boot_rng_source().crypto_stream(tag),
            LIFE,
            LIFE,
        )
    }

    fn client(&self, host: &HostContext) -> Client {
        let tickets = self.tickets.clone();
        self.client_with(host, move |b| {
            Some(tickets.issue(ProofDirection::ClientToServer, b))
        })
    }

    fn client_with(
        &self,
        host: &HostContext,
        prove: impl Fn(&SessionBinding) -> Option<Bytes> + Clone + Send + Sync + 'static,
    ) -> Client {
        let router = Arc::new(TransportRouter::new(
            RoutingPolicy::dual_prefer_direct(),
            ReachabilityMode::TorEnabled,
            self.clock.clone(),
        ));
        for kind in [TransportKind::DirectTcp, TransportKind::Tor] {
            host.transport()
                .register_session_dialer(&router, kind, prove.clone())
                .unwrap();
        }
        Client {
            router,
            policy: self.policy(),
        }
    }
}

struct Client {
    router: Arc<TransportRouter>,
    policy: SessionPolicy,
}

impl Client {
    fn dial(
        &self,
        service: &Service,
        window: &ClientWindow,
    ) -> BoxFuture<'static, Result<RoutedSession, TransportError>> {
        let router = self.router.clone();
        let policy = self.policy.clone();
        let route = service.route.clone();
        let window = window.clone();
        Box::pin(async move {
            router
                .open_session(
                    &route,
                    0,
                    &window,
                    &policy,
                    InstantNs::MAX,
                    &CancellationToken::new(),
                )
                .await
        })
    }
}

fn request(
    session: &RoutedSession,
    payload: Bytes,
) -> BoxFuture<'static, Result<Bytes, TransportError>> {
    let session = session.clone();
    Box::pin(async move {
        session
            .request(
                &session.verified().server().peer_id,
                OP,
                payload,
                CallOptions::default(),
            )
            .await
    })
}

fn stream(session: &RoutedSession) -> BoxFuture<'static, Result<BoxChunkStream, TransportError>> {
    let session = session.clone();
    Box::pin(async move {
        session
            .open_stream(
                &session.verified().server().peer_id,
                OP,
                Bytes::from_static(b"chunk"),
                StreamOptions::default(),
            )
            .await
    })
}

fn mixed(mode: TraceMode) -> (TraceFingerprint, Vec<ScopedEvent>) {
    let mut sim = Simulator::new(SimConfig::new(261).with_trace_mode(mode));
    let f = Fixture::new(&sim);
    let cedar = sim.add_host(dual().with_max_concurrent_inbound(4)).unwrap();
    let pine = sim.add_host(dual()).unwrap();
    let services = [
        f.serve(
            &cedar,
            ContactScope::PublicDirect,
            ServingRole::Server,
            b"commons",
        ),
        f.serve(&cedar, TOR, ServingRole::Server, b"onion"),
        f.serve(
            &cedar,
            ContactScope::Private(1),
            ServingRole::Server,
            b"one",
        ),
        f.serve(
            &cedar,
            ContactScope::Private(2),
            ServingRole::BlindHelper,
            b"two",
        ),
    ];
    let remote = f.serve(&pine, TOR, ServingRole::Server, b"pine");
    assert_eq!(sim.host_ids().len(), 2);
    let client = f.client(&pine);
    let mut readers = Vec::new();
    let mut attempts = Vec::new();
    for (i, service) in services.iter().enumerate() {
        assert_eq!(sim.host_id_for_peer(&service.route.peer().peer_id), None);
        let mut owner = f.windows(&pine, &format!("reader-{i}"));
        let window = owner.reader(b"books", service.route.peer());
        attempts.push(sim.spawn_scenario(client.dial(service, &window)).unwrap());
        readers.push((owner, window));
    }
    let outbound = f.client(&cedar);
    let mut owner = f.windows(&cedar, "outbound");
    let reader = owner.reader(b"books", remote.route.peer());
    let publisher = owner.publication(b"books", remote.route.peer());
    for window in [&reader, &publisher] {
        attempts.push(sim.spawn_scenario(outbound.dial(&remote, window)).unwrap());
    }
    sim.run_until_stalled().unwrap();
    assert_eq!(sim.active_tor_circuit_count(), 5);
    let channels: Vec<_> = attempts
        .into_iter()
        .map(|a| sim.block_on(a).unwrap().unwrap().unwrap())
        .collect();
    let message = Bytes::from_static(b"payload");
    for channel in &channels {
        assert_eq!(
            sim.block_on(request(channel, message.clone())).unwrap(),
            Ok(message.clone())
        );
    }
    let mut streams: Vec<_> = channels
        .iter()
        .map(|c| sim.block_on(stream(c)).unwrap().unwrap())
        .collect();
    for (service, (_, window)) in services.iter().zip(&readers) {
        let received = service.probe.received.lock().unwrap();
        assert_eq!(received.len(), 2);
        for ctx in received.iter() {
            assert_eq!(
                ctx.transport(),
                service.route.endpoints()[0].descriptor.kind()
            );
            assert_eq!(ctx.peer_id(), Some(&window.identity().peer_id));
            assert_ne!(ctx.peer_id(), Some(pine.peer_id()));
        }
    }
    let roles: Vec<_> = remote
        .probe
        .received
        .lock()
        .unwrap()
        .iter()
        .map(|ctx| ctx.session().unwrap().client_role())
        .collect();
    assert_eq!(
        roles,
        [
            ClientRole::Reader,
            ClientRole::Publisher,
            ClientRole::Reader,
            ClientRole::Publisher
        ]
    );
    assert_eq!(cedar.inbound_available_permits(), Some(0));
    assert_eq!(
        sim.block_on(request(&channels[0], message)).unwrap(),
        Err(TransportError::Overloaded)
    );

    services[2].probe.listener.withdraw();
    sim.run_until_stalled().unwrap();
    assert_eq!(cedar.inbound_available_permits(), Some(1));
    assert_eq!(sim.active_tor_circuit_count(), 4);
    assert!(
        services[2].probe.received.lock().unwrap()[1]
            .cancel()
            .is_cancelled()
    );
    let mut withdrawn = streams.remove(2);
    assert_eq!(
        sim.block_on(async move { withdrawn.next_chunk().await })
            .unwrap(),
        Some(Err(TransportError::Cancelled))
    );
    let streams = sim
        .block_on(async move {
            for stream in &mut streams {
                assert_eq!(
                    stream.next_chunk().await,
                    Some(Ok(Bytes::from_static(b"chunk")))
                );
            }
            streams
        })
        .unwrap();
    assert_eq!(sim.active_transfer_count(), streams.len());
    sim.sleep_host(cedar.host_id()).unwrap();
    assert_eq!(sim.active_transfer_count(), 0);
    assert_eq!(sim.active_tor_circuit_count(), 0);
    assert_eq!(cedar.inbound_available_permits(), Some(4));
    sim.wake_host(cedar.host_id()).unwrap();
    for channel in &channels {
        assert_eq!(channel.verified().check(), Err(TransportError::Cancelled));
    }
    drop(streams);
    assert!(
        sim.block_on(client.dial(&services[0], &readers[0].1))
            .unwrap()
            .is_ok()
    );
    sim.run_until_stalled().unwrap();
    let events = sim.scoped_events();
    if mode == TraceMode::Full {
        for host in [&pine, &cedar] {
            let mut actual = (0, 0);
            for e in &events {
                if let ScopedEventKind::Wire {
                    host: id,
                    tx_bytes,
                    rx_bytes,
                    ..
                } = e.kind
                    && id == host.host_id()
                {
                    actual.0 += tx_bytes;
                    actual.1 += rx_bytes;
                }
            }
            let totals = host.transport().telemetry();
            assert_eq!(actual, (totals.tx_bytes, totals.rx_bytes));
        }
    }
    (sim.trace_fingerprint(), events)
}

#[test]
fn mixed_roles_share_one_machine_but_only_their_own_verified_channel_and_circuit() {
    let (fingerprint, events) = mixed(TraceMode::Full);
    let mut circuits = BTreeMap::new();
    let mut clients = BTreeSet::new();
    let mut endpoints = BTreeSet::new();
    let mut paths = BTreeMap::new();
    let mut reused = 0;
    for event in &events {
        match &event.kind {
            ScopedEventKind::Dial {
                client,
                endpoint,
                scope,
                ..
            } => {
                clients.insert(client);
                endpoints.insert(endpoint);
                paths.insert(
                    event.session,
                    match scope {
                        ContactScope::PublicDirect => TransportKind::DirectTcp,
                        _ => TransportKind::Tor,
                    },
                );
            }
            ScopedEventKind::Transfer { transport, .. } => {
                assert_eq!(paths[&event.session], *transport);
            }
            ScopedEventKind::Circuit {
                circuit,
                action: CircuitAction::Building,
            } => {
                assert_eq!(circuits.insert(*circuit, event.session), None);
            }
            ScopedEventKind::Circuit {
                circuit,
                action: CircuitAction::Reused,
            } => {
                assert_eq!(circuits.get(circuit), Some(&event.session));
                reused += 1;
            }
            _ => {}
        }
    }
    assert_eq!(
        (clients.len(), endpoints.len(), circuits.len(), reused),
        (6, 5, 5, 10)
    );
    assert_eq!(mixed(TraceMode::Full), (fingerprint, events));
    assert_eq!(mixed(TraceMode::FingerprintOnly), (fingerprint, vec![]));
}

#[test]
fn opt_in_capture_observes_the_mutated_reply_and_chunk_not_the_handlers_original_bytes() {
    let mut sim = Simulator::with_seed(17);
    assert!(sim.take_scoped_capture().is_none());
    sim.enable_scoped_capture();
    let f = Fixture::new(&sim);
    let pine = sim.add_host(dual()).unwrap();
    let cedar = sim.add_host(dual()).unwrap();
    let service = f.serve(&cedar, TOR, ServingRole::Server, b"books");
    let mut owner = f.windows(&pine, "reader");
    let window = owner.reader(b"books", service.route.peer());
    let session = sim
        .block_on(f.client(&pine).dial(&service, &window))
        .unwrap()
        .unwrap();
    let payload = Bytes::from_static(b"not-for-the-trace");
    sim.inject_next_fault(None, None, Some(OP), SimFaultAction::bit_flip(0, 1));
    let reply = sim
        .block_on(request(&session, payload.clone()))
        .unwrap()
        .unwrap();
    assert_ne!(reply, payload);
    sim.inject_next_fault(None, None, Some(OP), SimFaultAction::bit_flip(0, 1));
    let stream = sim.block_on(stream(&session)).unwrap().unwrap();
    let chunk = sim.block_on(stream.collect_bounded(10)).unwrap().unwrap();
    assert_ne!(chunk, b"chunk".as_slice());
    let log = sim.take_scoped_capture().unwrap();
    let frame = |kind| log.frames.iter().find(|f| f.kind == kind).unwrap();
    assert_eq!(frame(ScopedFrameKind::Request).bytes, payload);
    assert_eq!(frame(ScopedFrameKind::Reply).bytes, reply);
    assert_eq!(frame(ScopedFrameKind::Chunk).bytes, chunk);
    assert!(
        sim.trace_events()
            .iter()
            .all(|e| !e.detail.contains("not-for-the-trace"))
    );
}

#[test]
fn names_and_hints_never_prove_a_caller_or_bypass_introduction() {
    let mut sim = Simulator::with_seed(17);
    let f = Fixture::new(&sim);
    let pine = sim.add_host(dual()).unwrap();
    let cedar = sim.add_host(dual()).unwrap();
    let private = f.serve(
        &cedar,
        ContactScope::Private(9),
        ServingRole::Server,
        b"invited",
    );
    let public = f.serve(&cedar, TOR, ServingRole::Server, b"public");
    let wire = pine.transport().clone();
    let slot = cedar.peer_id().clone();
    sim.block_on(async move {
        assert!(
            wire.request(&slot, OP, Bytes::new(), CallOptions::default())
                .await
                .is_err()
        );
        assert!(
            wire.open_stream(&slot, OP, Bytes::new(), StreamOptions::default())
                .await
                .is_err()
        );
    })
    .unwrap();
    let mut owner = f.windows(&pine, "reader");
    let window = owner.reader(b"books", private.route.peer());
    let mut denied = f.client(&pine);
    denied.policy = SessionPolicy::new(f.tickets.clone());
    assert_eq!(
        sim.block_on(denied.dial(&private, &window)).unwrap().err(),
        Some(TransportError::Rejected)
    );
    assert!(sim.scoped_events().is_empty());

    let anonymous = f.client_with(&pine, |_| None);
    assert_eq!(
        sim.block_on(anonymous.dial(&private, &window))
            .unwrap()
            .err(),
        Some(TransportError::Rejected)
    );
    let window = owner.reader(b"books", public.route.peer());
    let mut untrusted_server = f.client(&pine);
    untrusted_server.policy = SessionPolicy::new(Arc::new(Tickets::default()));
    assert_eq!(
        sim.block_on(untrusted_server.dial(&public, &window))
            .unwrap()
            .err(),
        Some(TransportError::Rejected)
    );
    let hint = pine.peer_id().clone().into_bytes();
    let bad = f.client_with(&pine, move |_| Some(hint.clone()));
    assert_eq!(
        sim.block_on(bad.dial(&public, &window)).unwrap().err(),
        Some(TransportError::Rejected)
    );
    assert_eq!(sim.active_tor_circuit_count(), 0);
    let session = sim
        .block_on(anonymous.dial(&public, &window))
        .unwrap()
        .unwrap();
    sim.block_on(request(&session, Bytes::new()))
        .unwrap()
        .unwrap();
    drop(sim.block_on(stream(&session)).unwrap().unwrap());
    let received = public.probe.received.lock().unwrap();
    assert_eq!(received.len(), 2);
    assert!(received.iter().all(|ctx| ctx.peer_id().is_none()));
    assert!(private.probe.received.lock().unwrap().is_empty());
    assert_eq!(
        sim.scoped_events()
            .iter()
            .filter(|e| matches!(e.kind, ScopedEventKind::Established { .. }))
            .count(),
        1
    );
}

#[test]
fn cancellation_during_final_verification_is_not_a_successful_connection() {
    struct CancelOnProof(Arc<Tickets>, CancellationToken);

    impl SessionVerifier for CancelOnProof {
        fn verify(
            &self,
            binding: &SessionBinding,
            direction: ProofDirection,
            proof: &[u8],
        ) -> Option<Permission> {
            let permission = self.0.verify(binding, direction, proof)?;
            self.1.cancel();
            Some(permission)
        }
    }

    let mut sim = Simulator::with_seed(27);
    let f = Fixture::new(&sim);
    let pine = sim.add_host(dual()).unwrap();
    let cedar = sim.add_host(dual()).unwrap();
    let service = f.serve(&cedar, TOR, ServingRole::Server, b"books");
    let client = f.client_with(&pine, |_| None);
    let mut owner = f.windows(&pine, "reader");
    let window = owner.reader(b"books", service.route.peer());
    let cancel = CancellationToken::new();
    let policy = SessionPolicy::new(Arc::new(CancelOnProof(f.tickets.clone(), cancel.clone())));
    let result = sim
        .block_on(async move {
            client
                .router
                .open_session(&service.route, 0, &window, &policy, InstantNs::MAX, &cancel)
                .await
        })
        .unwrap();
    assert_eq!(result.err(), Some(TransportError::Cancelled));
    assert_eq!(sim.active_tor_circuit_count(), 0);
    assert!(
        !sim.scoped_events()
            .iter()
            .any(|event| matches!(event.kind, ScopedEventKind::Established { .. }))
    );
}

#[test]
fn the_last_stream_can_drain_but_an_expired_circuit_cannot_reconnect_itself() {
    let mut sim = Simulator::with_seed(49);
    let f = Fixture::new(&sim);
    let profile = TorCircuitProfile::standard()
        .with_circuit_setup_delay(DurationNs::ZERO)
        .with_circuit_setup_jitter(DurationNs::ZERO)
        .with_idle_expiry(DurationNs::from_secs(1));
    let pine = sim
        .add_host(HostConfig::new(4096).with_tor_profile(LinkProfile::ideal(), profile))
        .unwrap();
    let cedar = sim.add_host(dual()).unwrap();
    let service = f.serve(&cedar, TOR, ServingRole::Server, b"books");
    let client = f.client(&pine);
    let mut owner = f.windows(&pine, "reader");
    let window = owner.reader(b"books", service.route.peer());
    let session = sim
        .block_on(client.dial(&service, &window))
        .unwrap()
        .unwrap();
    let chunks = sim.block_on(stream(&session)).unwrap().unwrap();
    drop(session);
    assert_eq!(
        sim.block_on(chunks.collect_bounded(10)).unwrap(),
        Ok(Bytes::from_static(b"chunk"))
    );
    sim.run_until_stalled().unwrap();
    assert_eq!(sim.active_tor_circuit_count(), 0);

    let old = sim
        .block_on(client.dial(&service, &window))
        .unwrap()
        .unwrap();
    sim.run_for(DurationNs::from_secs(1)).unwrap();
    assert!(!sim.has_active_tor_circuit(pine.host_id(), cedar.host_id()));
    assert!(sim.block_on(request(&old, Bytes::new())).unwrap().is_err());
    assert!(old.verified().check().is_err());
    assert_eq!(pine.transport().telemetry().tor_circuits_opened, 2);
    let fresh = sim
        .block_on(client.dial(&service, &window))
        .unwrap()
        .unwrap();
    assert!(sim.block_on(request(&fresh, Bytes::new())).unwrap().is_ok());
}

#[test]
fn switching_reset_and_expiry_interrupt_setup_and_idle_streams_not_other_publications() {
    let mut sim = Simulator::with_seed(22);
    let f = Fixture::new(&sim);
    let pine = sim
        .add_host(dual().with_max_concurrent_outbound(4))
        .unwrap();
    let cedar = sim.add_host(dual()).unwrap();
    let a = f.serve(&cedar, TOR, ServingRole::Server, b"a");
    let b = f.serve(&cedar, TOR, ServingRole::Server, b"b");
    let client = f.client(&pine);
    let mut owner = ClientWindows::new(
        f.clock.clone(),
        pine.crypto_stream("user"),
        DurationNs::from_secs(1),
        DurationNs::from_millis(100),
    );
    let first = owner.reader(b"books", a.route.peer());
    let p1 = owner.publication(b"books", a.route.peer());
    let p2 = owner.publication(b"books", a.route.peer());
    let mut brief = ClientWindows::new(
        f.clock.clone(),
        pine.crypto_stream("brief"),
        DurationNs::from_millis(5),
        LIFE,
    );
    let short = brief.reader(b"books", a.route.peer());
    let expires = sim.spawn_scenario(client.dial(&a, &short)).unwrap();
    let old = sim.spawn_scenario(client.dial(&a, &first)).unwrap();
    let publish = sim.spawn_scenario(client.dial(&a, &p1)).unwrap();
    let other = sim.spawn_scenario(client.dial(&a, &p2)).unwrap();
    sim.run_until_stalled().unwrap();
    assert_eq!(sim.active_tor_circuit_count(), 4);
    assert_eq!(
        sim.block_on(expires).unwrap().unwrap().err(),
        Some(TransportError::Cancelled)
    );
    assert_eq!(pine.transport().telemetry().tx_bytes, 0);
    assert_eq!(sim.active_tor_circuit_count(), 3);
    let maps = owner.reader(b"maps", a.route.peer());
    let next = sim.spawn_scenario(client.dial(&a, &maps)).unwrap();
    sim.run_until_stalled().unwrap();
    assert_eq!(
        sim.block_on(old).unwrap().unwrap().err(),
        Some(TransportError::Cancelled)
    );
    assert_eq!(sim.active_tor_circuit_count(), 3);
    let publishing = sim.block_on(publish).unwrap().unwrap().unwrap();
    let other = sim.block_on(other).unwrap().unwrap().unwrap();
    let switched = sim.block_on(next).unwrap().unwrap().unwrap();
    let mut held = sim.block_on(stream(&switched)).unwrap().unwrap();
    let elsewhere = owner.reader(b"maps", b.route.peer());
    p1.reset();
    let pending = sim.spawn_scenario(client.dial(&b, &elsewhere)).unwrap();
    sim.run_until_stalled().unwrap();
    assert!(publishing.verified().check().is_err());
    assert_eq!(sim.active_tor_circuit_count(), 2);
    assert_eq!(pine.outbound_available_permits(), Some(3));
    assert_eq!(
        sim.block_on(async move { held.next_chunk().await })
            .unwrap(),
        Some(Err(TransportError::Cancelled))
    );
    owner.reset_reader();
    assert_eq!(
        sim.block_on(pending).unwrap().unwrap().err(),
        Some(TransportError::Cancelled)
    );
    let fresh = owner.reader(b"maps", b.route.peer());
    let live = sim.block_on(client.dial(&b, &fresh)).unwrap().unwrap();
    let idle = sim.block_on(stream(&live)).unwrap().unwrap();
    sim.run_until(live.verified().validity().deadline())
        .unwrap();
    assert_eq!(pine.outbound_available_permits(), Some(4));
    assert_eq!(sim.active_tor_circuit_count(), 1);
    assert!(sim.block_on(request(&live, Bytes::new())).unwrap().is_err());
    drop(idle);
    let rotated = owner.reader(b"maps", b.route.peer());
    assert_ne!(rotated.identity().peer_id, fresh.identity().peer_id);
    let new = sim.block_on(client.dial(&b, &rotated)).unwrap().unwrap();
    assert!(sim.block_on(request(&other, Bytes::new())).unwrap().is_ok());
    sim.run_until(p2.validity().deadline()).unwrap();
    assert!(new.verified().check().is_err() && other.verified().check().is_err());
    assert_eq!(sim.active_tor_circuit_count(), 0);
    assert_eq!(sim.active_transfer_count(), 0);
}

#[test]
fn withdrawal_releases_the_shared_uplink_and_reports_only_serialized_bytes() {
    let mut sim = Simulator::with_seed(55);
    let f = Fixture::new(&sim);
    let link = LinkProfile::ideal().with_uplink_bps(bytes_per_sec(1000));
    let pine = sim
        .add_host(HostConfig::new(4096).with_dual_profile(
            link,
            TorCircuitProfile::standard(),
            true,
        ))
        .unwrap();
    let cedar = sim.add_host(dual()).unwrap();
    let direct = f.serve(
        &cedar,
        ContactScope::PublicDirect,
        ServingRole::Server,
        b"direct",
    );
    let onion = f.serve(&cedar, TOR, ServingRole::Server, b"onion");
    let client = f.client(&pine);
    let mut owner = f.windows(&pine, "client");
    let reader = owner.reader(b"books", direct.route.peer());
    let writer = owner.publication(b"maps", onion.route.peer());
    let d = sim
        .block_on(client.dial(&direct, &reader))
        .unwrap()
        .unwrap();
    let t = sim.block_on(client.dial(&onion, &writer)).unwrap().unwrap();
    let slow = sim
        .spawn_scenario(request(&d, Bytes::from(vec![0; 1000])))
        .unwrap();
    let queued = sim
        .spawn_scenario(request(&t, Bytes::from_static(b"next")))
        .unwrap();
    sim.run_for(DurationNs::from_millis(50)).unwrap();
    assert_eq!(
        pine.transport()
            .telemetry()
            .operation_telemetry(&OP)
            .tx_bytes,
        50
    );
    direct.probe.listener.withdraw();
    assert!(sim.block_on(slow).unwrap().unwrap().is_err());
    assert_eq!(
        sim.block_on(queued).unwrap().unwrap().unwrap(),
        Bytes::from_static(b"next")
    );
    assert!(direct.probe.received.lock().unwrap().is_empty());
    assert!(sim.scoped_events().iter().any(|e| matches!(e.kind, ScopedEventKind::Wire { host, tx_bytes: 50, .. } if host == pine.host_id())));
    sim.partition_hosts(pine.host_id(), cedar.host_id())
        .unwrap();
    sim.heal_partition(pine.host_id(), cedar.host_id()).unwrap();
    assert!(t.verified().check().is_err());
    assert_eq!(sim.active_tor_circuit_count(), 0);
}

#[test]
fn dropping_one_channel_leaves_other_setup_alive_until_the_machine_crashes() {
    let mut sim = Simulator::with_seed(9);
    let f = Fixture::new(&sim);
    let pine = sim.add_host(dual()).unwrap();
    let cedar = sim.add_host(dual()).unwrap();
    let direct = f.serve(
        &cedar,
        ContactScope::PublicDirect,
        ServingRole::Server,
        b"direct",
    );
    let tor = f.serve(&cedar, TOR, ServingRole::Server, b"tor");
    let client = f.client(&pine);
    let mut owner = f.windows(&pine, "client");
    let reader = owner.reader(b"books", direct.route.peer());
    let writer = owner.publication(b"books", tor.route.peer());
    let d = sim
        .block_on(client.dial(&direct, &reader))
        .unwrap()
        .unwrap();
    let building = sim.spawn_scenario(client.dial(&tor, &writer)).unwrap();
    sim.inject_next_fault(None, None, Some(OP), SimFaultAction::mid_stream_drop(0));
    let mut body = sim.block_on(stream(&d)).unwrap().unwrap();
    assert!(
        sim.block_on(async move { body.next_chunk().await })
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(d.verified().check().is_err());
    assert_eq!(sim.active_tor_circuit_count(), 1);
    sim.crash_and_restart_host(cedar.host_id()).unwrap();
    assert_eq!(sim.active_tor_circuit_count(), 0);
    assert_eq!(
        sim.block_on(building).unwrap().unwrap().err(),
        Some(TransportError::Unreachable)
    );
    for (service, window) in [(&direct, reader), (&tor, writer)] {
        assert_eq!(
            sim.block_on(client.dial(service, &window)).unwrap().err(),
            Some(TransportError::Unreachable)
        );
    }
}

#[test]
fn dialing_withdrawn_service_before_cleanup_is_unreachable_with_no_target() {
    let mut sim = Simulator::new(SimConfig::new(61).with_trace_mode(TraceMode::Full));
    let f = Fixture::new(&sim);
    let pine = sim.add_host(dual()).unwrap();
    let cedar = sim.add_host(dual()).unwrap();
    let service = f.serve(&cedar, TOR, ServingRole::Server, b"books");

    // Client holds its own independent ContactRoutes that remains valid after
    // the server withdraws its listener.
    let body = ContactBody {
        purpose: ContactPurpose::Contact,
        subject: service.route.peer().clone(),
        verification_key: Bytes::from_static(b"key:books"),
        revision: 7,
        issued_at: ContactTimeNs(0),
        expires_at: ContactTimeNs(LIFE.0),
        endpoints: vec![ContactEndpoint {
            descriptor: EndpointDescriptor::new(TransportKind::Tor, b"address:books".to_vec()),
            adapter_id: Some(Bytes::from_static(b"adapter:books")),
        }],
    };
    let mut client_contacts = ContactRoutes::new(
        RoutingPolicy::dual_prefer_direct(),
        ContactLimits {
            max_endpoints: 1,
            max_bytes: 512,
            max_lifetime: LIFE,
        },
        Arc::new(Owner(body.clone())),
    );
    let now = Freshness::Trusted(ContactTimeNs(f.clock.now().0));
    let _ = client_contacts
        .update(service.route.peer(), body, b"signed", now)
        .unwrap();
    let client_route = client_contacts
        .session_route(service.route.peer(), now, f.clock.clone())
        .unwrap();

    sim.run_until_stalled().unwrap();

    let client = f.client(&pine);
    let mut owner = f.windows(&pine, "reader");
    let window = owner.reader(b"books", client_route.peer());
    let listener = service.probe.listener.clone();
    let router = client.router.clone();
    let policy = client.policy.clone();

    // Withdraw and dial within the same task so begin_session runs before the
    // asynchronous listener monitor removes the service entry.
    let result = sim
        .block_on(async move {
            listener.withdraw();
            router
                .open_session(
                    &client_route,
                    0,
                    &window,
                    &policy,
                    InstantNs::MAX,
                    &CancellationToken::new(),
                )
                .await
        })
        .unwrap();
    assert_eq!(result.err(), Some(TransportError::Unreachable));
    assert_eq!(sim.active_tor_circuit_count(), 0);

    let events = sim.scoped_events();
    assert_eq!(events.len(), 2);
    assert!(matches!(
        events[0].kind,
        ScopedEventKind::Dial { to: None, .. }
    ));
    assert!(matches!(events[1].kind, ScopedEventKind::Closed));
}

#[test]
fn mid_dial_remote_invalidation_is_unreachable_while_local_cancel_is_cancelled() {
    let mut sim = Simulator::new(SimConfig::new(73).with_trace_mode(TraceMode::Full));
    let f = Fixture::new(&sim);
    let slow_direct = LinkProfile::ideal()
        .with_base_rtt(DurationNs::from_millis(20))
        .with_max_jitter(DurationNs::ZERO);
    let tor = TorCircuitProfile::standard()
        .with_circuit_setup_delay(DurationNs::from_millis(20))
        .with_circuit_setup_jitter(DurationNs::ZERO)
        .with_base_rtt(DurationNs::from_millis(2))
        .with_max_jitter(DurationNs::ZERO)
        .with_per_circuit_bps(0);
    let cfg = || HostConfig::new(4096).with_dual_profile(slow_direct, tor, false);
    let pine = sim.add_host(cfg()).unwrap();
    let cedar = sim.add_host(cfg()).unwrap();

    let tor_service = f.serve(&cedar, TOR, ServingRole::Server, b"tor-withdraw");
    let direct_service = f.serve(
        &cedar,
        ContactScope::PublicDirect,
        ServingRole::Server,
        b"direct-return",
    );
    let live_service = f.serve(&cedar, TOR, ServingRole::Server, b"live");
    let client = f.client(&pine);
    let mut owner = f.windows(&pine, "client");

    // 1. Remote listener withdrawal during Tor circuit setup -> Unreachable.
    let w_tor = owner.publication(b"books", tor_service.route.peer());
    let dial_tor = sim
        .spawn_scenario(client.dial(&tor_service, &w_tor))
        .unwrap();
    sim.run_for(DurationNs::from_millis(5)).unwrap();
    tor_service.probe.listener.withdraw();
    assert_eq!(
        sim.block_on(dial_tor).unwrap().unwrap().err(),
        Some(TransportError::Unreachable)
    );
    assert_eq!(sim.active_tor_circuit_count(), 0);

    // 2. Remote listener/session invalidation during return leg -> Unreachable.
    let w_direct = owner.publication(b"books", direct_service.route.peer());
    let dial_direct = sim
        .spawn_scenario(client.dial(&direct_service, &w_direct))
        .unwrap();
    sim.run_for(DurationNs::from_millis(15)).unwrap();
    assert!(cedar.transport().telemetry().tx_bytes > 0);
    direct_service.probe.listener.withdraw();
    assert_eq!(
        sim.block_on(dial_direct).unwrap().unwrap().err(),
        Some(TransportError::Unreachable)
    );

    // 3. Local caller cancellation mid-dial -> Cancelled.
    let w_cancel = owner.publication(b"books", live_service.route.peer());
    let cancel = CancellationToken::new();
    let router = client.router.clone();
    let policy = client.policy.clone();
    let route = live_service.route.clone();
    let cancel_for_task = cancel.clone();
    let dial_cancel = sim
        .spawn_scenario(async move {
            router
                .open_session(
                    &route,
                    0,
                    &w_cancel,
                    &policy,
                    InstantNs::MAX,
                    &cancel_for_task,
                )
                .await
        })
        .unwrap();
    sim.run_for(DurationNs::from_millis(5)).unwrap();
    cancel.cancel();
    assert_eq!(
        sim.block_on(dial_cancel).unwrap().unwrap().err(),
        Some(TransportError::Cancelled)
    );
    assert_eq!(sim.active_tor_circuit_count(), 0);

    // 4. Local caller host crash mid-dial and stale-boot dial -> Cancelled.
    let w_crash = owner.publication(b"books", live_service.route.peer());
    let dial_crash = sim
        .spawn_scenario(client.dial(&live_service, &w_crash))
        .unwrap();
    sim.run_for(DurationNs::from_millis(5)).unwrap();
    sim.crash_and_restart_host(pine.host_id()).unwrap();
    assert_eq!(
        sim.block_on(dial_crash).unwrap().unwrap().err(),
        Some(TransportError::Cancelled)
    );
    assert_eq!(
        sim.block_on(client.dial(&live_service, &w_crash))
            .unwrap()
            .err(),
        Some(TransportError::Cancelled)
    );
    assert!(
        !sim.scoped_events()
            .iter()
            .any(|event| matches!(event.kind, ScopedEventKind::Established { .. }))
    );
}
