//! No test signer or admission authority is linked into the transport.

use std::future::Future;
use std::io;
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker};

use collective_runtime::{
    BoxFuture, CancellationToken, ChaCha20RngSource, InstantNs, RngSource, Sender, bounded_channel,
};
use collective_transport::{
    AcceptedStream, AsyncRead, AsyncWrite, BoxChunkStream, CallOptions, ChannelBinding,
    ClientIdentity, ClientRole, ClientWindow, ClientWindows, OperationId, PeerTransport,
    Permission, ProofDirection, RoutedSession, SessionAcceptor, SessionAdmission, SessionBinding,
    SessionCall, SessionChannel, SessionDialer, SessionPolicy, SessionProofs, SessionRoute,
    SessionTarget, SessionVerifier, StreamOptions, TransportError, box_async_stream,
};

use super::*;

const READ: OperationId = OperationId::from_static("test.read");
const PRIVATE: ContactScope = ContactScope::Private(7);

fn ready<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("unexpected pending operation"),
    }
}

fn grant(until: u64) -> Permission {
    Permission {
        until: InstantNs(until),
        revoked: CancellationToken::new(),
    }
}

fn clients(clock: &Arc<ManualClock>, seed: u64) -> ClientWindows {
    ClientWindows::new(
        clock.clone(),
        ChaCha20RngSource::new(seed).crypto_stream("sessions"),
        DurationNs(80),
        DurationNs(60),
    )
}

fn install(
    routes: &mut ContactRoutes,
    owner: &Evidence,
    clock: &Arc<ManualClock>,
    scope: ContactScope,
) -> SessionRoute {
    let peer = cedar(scope);
    let address = if scope == PRIVATE {
        b"private".as_slice()
    } else {
        b"public"
    };
    owner.install(routes, &contact(&peer, 7, address), 20);
    routes
        .session_route(&peer, trusted(20), clock.clone())
        .unwrap()
}

#[derive(Clone)]
struct Proof {
    expected: SessionBinding,
    introduction: Option<Permission>,
    server: Permission,
    client: Permission,
    admit_server: Option<Permission>,
    admit_client: Option<Permission>,
    suspended: Arc<AtomicBool>,
}

struct ChannelEvidence {
    channel: ChannelBinding,
    proofs: SessionProofs,
}

impl Proof {
    fn new(route: &SessionRoute, window: &ClientWindow) -> Self {
        Self {
            expected: SessionBinding {
                target: SessionTarget {
                    server: route.peer().clone(),
                    revision: route.record().accepted.clone(),
                    endpoint: route.endpoints()[0].clone(),
                },
                client: window.identity().clone(),
                connection: Bytes::from_static(b"connection-1"),
            },
            introduction: Some(grant(100)),
            server: grant(100),
            client: grant(100),
            admit_server: Some(grant(100)),
            admit_client: Some(grant(100)),
            suspended: Arc::new(AtomicBool::new(false)),
        }
    }

    fn policy(&self) -> SessionPolicy {
        SessionPolicy::new(Arc::new(self.clone())).with_admission(Arc::new(self.clone()))
    }

    fn evidence(&self) -> ChannelEvidence {
        ChannelEvidence {
            channel: ChannelBinding {
                connection: self.expected.connection.clone(),
                endpoint: self.expected.target.endpoint.clone(),
                disconnected: CancellationToken::new(),
            },
            proofs: SessionProofs {
                server_proof: Bytes::from_static(b"server ticket"),
                caller_proof: Some(Bytes::from_static(b"caller ticket")),
            },
        }
    }
}

impl SessionVerifier for Proof {
    fn verify(
        &self,
        binding: &SessionBinding,
        direction: ProofDirection,
        proof: &[u8],
    ) -> Option<Permission> {
        if binding != &self.expected {
            return None;
        }
        match (direction, proof) {
            (ProofDirection::ServerToClient, b"server ticket") => Some(self.server.clone()),
            (ProofDirection::ClientToServer, b"caller ticket") => Some(self.client.clone()),
            _ => None,
        }
    }
}

impl SessionAdmission for Proof {
    fn introduction(&self, target: &SessionTarget, client: &ClientIdentity) -> Option<Permission> {
        if target != &self.expected.target || client != &self.expected.client {
            return None;
        }
        self.introduction.clone()
    }

    fn confirm(&self, binding: &SessionBinding, direction: ProofDirection) -> Option<Permission> {
        if binding != &self.expected || self.suspended.load(Ordering::Relaxed) {
            return None;
        }
        match direction {
            ProofDirection::ServerToClient => self.admit_server.clone(),
            ProofDirection::ClientToServer => self.admit_client.clone(),
        }
    }
}

struct NoIo;

impl AsyncRead for NoIo {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        panic!("no framing before authentication")
    }
}

impl AsyncWrite for NoIo {
    fn poll_write(self: Pin<&mut Self>, _: &mut Context<'_>, _: &[u8]) -> Poll<io::Result<usize>> {
        panic!("no framing before authentication")
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        panic!("no framing before authentication")
    }
    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        panic!("no framing before authentication")
    }
}

#[test]
fn only_a_caller_ticket_on_this_connection_populates_an_accepted_stream() {
    let (owner, mut routes) = fixture();
    let clock = Arc::new(ManualClock::new());
    let mut clients = clients(&clock, 1);
    for scope in [ContactScope::PublicTorOnly, PRIVATE] {
        let route = install(&mut routes, &owner, &clock, scope);
        let window = clients.reader(b"books", route.peer());
        let proof = Proof::new(&route, &window);
        let listener = SessionAcceptor::new(route.clone(), 0, proof.policy()).unwrap();
        let accept = |evidence: &ChannelEvidence| {
            AcceptedStream::new(box_async_stream(NoIo), TransportKind::Tor).authenticate(
                &listener,
                window.identity().clone(),
                &evidence.channel,
                &evidence.proofs,
            )
        };
        let mut replay = proof.evidence();
        replay.channel.connection = Bytes::from_static(b"connection-2");
        assert_eq!(accept(&replay).unwrap_err(), TransportError::Rejected);
        let mut reflected = proof.evidence();
        reflected.proofs.caller_proof = Some(reflected.proofs.server_proof.clone());
        assert_eq!(accept(&reflected).unwrap_err(), TransportError::Rejected);
        reflected.proofs.caller_proof = None;
        assert!(accept(&reflected).is_err());

        let mut anonymous = proof.evidence();
        anonymous.proofs.caller_proof = None;
        if scope == PRIVATE {
            assert_eq!(accept(&anonymous).unwrap_err(), TransportError::Rejected);
        } else {
            let stream = accept(&anonymous).unwrap();
            let hint = stream
                .peer_context(CancellationToken::new())
                .with_source(Some(window.identity().peer_id.clone()));
            assert_eq!(stream.peer_id(), None);
            assert_eq!(hint.peer_id(), None);
        }
        let stream = accept(&proof.evidence()).unwrap();
        assert_eq!(stream.peer_id(), Some(&window.identity().peer_id));
        let ctx = stream.peer_context(CancellationToken::new());
        assert_eq!(ctx.peer_id(), stream.peer_id());
        let other = SessionAcceptor::new(route, 0, proof.policy()).unwrap();
        assert_eq!(
            ctx.admitted_by(&other).err(),
            Some(TransportError::Rejected)
        );
        listener.withdraw();
        assert!(ctx.is_cancelled() && stream.peer_context(CancellationToken::new()).is_cancelled());
    }
}

#[derive(Default)]
struct Calls {
    dials: Mutex<Vec<CancellationToken>>,
    requests: Mutex<Vec<CancellationToken>>,
    streams: Mutex<Vec<CancellationToken>>,
    producer: Mutex<Option<Sender<Result<Bytes, TransportError>>>>,
}

struct Dialer {
    kind: TransportKind,
    evidence: Mutex<Option<ChannelEvidence>>,
    calls: Arc<Calls>,
    release: CancellationToken,
    revoke_inside_dial: Option<CancellationToken>,
}

struct Channel(ChannelEvidence, Arc<Calls>);

impl SessionDialer for Dialer {
    fn kind(&self) -> TransportKind {
        self.kind
    }

    fn dial<'a>(
        &'a self,
        _: &'a SessionTarget,
        _: &'a ClientIdentity,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Box<dyn SessionChannel>, TransportError>> {
        assert_eq!(self.kind, TransportKind::Tor, "unexpected direct fallback");
        self.calls.dials.lock().unwrap().push(cancel);
        Box::pin(async move {
            self.release.cancelled().await;
            if let Some(revoke) = &self.revoke_inside_dial {
                revoke.cancel();
            }
            let evidence = self
                .evidence
                .lock()
                .unwrap()
                .take()
                .ok_or(TransportError::Unreachable)?;
            Ok(Box::new(Channel(evidence, self.calls.clone())) as Box<dyn SessionChannel>)
        })
    }
}

impl SessionChannel for Channel {
    fn binding(&self) -> &ChannelBinding {
        &self.0.channel
    }

    fn proofs(&self) -> &SessionProofs {
        &self.0.proofs
    }

    fn request(
        &self,
        _: &SessionCall,
        _: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'_, Result<Bytes, TransportError>> {
        self.1.requests.lock().unwrap().push(opts.cancel);
        Box::pin(async move { Ok(payload) })
    }

    fn open_stream(
        &self,
        _: &SessionCall,
        _: OperationId,
        _: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'_, Result<BoxChunkStream, TransportError>> {
        self.1.streams.lock().unwrap().push(opts.cancel.clone());
        Box::pin(async move {
            let (tx, rx) = bounded_channel(1);
            tx.try_send(Ok(Bytes::from_static(b"first"))).unwrap();
            *self.1.producer.lock().unwrap() = Some(tx);
            Ok(BoxChunkStream::from_channel(rx, opts.cancel))
        })
    }
}

struct Attempt {
    router: TransportRouter,
    calls: Arc<Calls>,
    policy: SessionPolicy,
    release: CancellationToken,
    cancel: CancellationToken,
    direct: Arc<LoopbackPeerTransport>,
}

impl Attempt {
    fn new(
        clock: &Arc<ManualClock>,
        proof: &Proof,
        evidence: Option<ChannelEvidence>,
        revoke: Option<CancellationToken>,
    ) -> Self {
        let router = TransportRouter::new(
            RoutingPolicy::dual_prefer_direct(),
            ReachabilityMode::TorEnabled,
            clock.clone(),
        );
        let direct = Arc::new(LoopbackPeerTransport::new(clock.clone()));
        router.set_peer_endpoints(
            proof.expected.target.server.peer_id.clone(),
            vec![EndpointDescriptor::from_static(
                TransportKind::DirectTcp,
                b"configured-direct",
            )],
        );
        router
            .register_backend(Arc::new(PeerTransportBackend::new(
                TransportKind::DirectTcp,
                direct.clone(),
            )))
            .unwrap();
        let calls = Arc::new(Calls::default());
        let release = CancellationToken::new();
        router
            .register_session_dialer(Arc::new(Dialer {
                kind: TransportKind::DirectTcp,
                calls: calls.clone(),
                release: release.clone(),
                evidence: Mutex::new(None),
                revoke_inside_dial: None,
            }))
            .unwrap();
        router
            .register_session_dialer(Arc::new(Dialer {
                kind: TransportKind::Tor,
                calls: calls.clone(),
                release: release.clone(),
                evidence: Mutex::new(evidence),
                revoke_inside_dial: revoke,
            }))
            .unwrap();
        Self {
            router,
            policy: proof.policy(),
            calls,
            release,
            cancel: CancellationToken::new(),
            direct,
        }
    }

    async fn open(
        &self,
        route: &SessionRoute,
        window: &ClientWindow,
    ) -> Result<RoutedSession, TransportError> {
        self.router
            .open_session(route, 0, window, &self.policy, InstantNs(200), &self.cancel)
            .await
    }

    fn connect(&self, route: &SessionRoute, window: &ClientWindow) -> RoutedSession {
        self.release.cancel();
        ready(self.open(route, window)).unwrap()
    }
}

fn read(session: &RoutedSession) -> Result<Bytes, TransportError> {
    ready(session.request(
        &session.verified().server().peer_id,
        READ,
        Bytes::from_static(b"request"),
        CallOptions::default(),
    ))
}

fn open_stream(session: &RoutedSession) -> BoxChunkStream {
    ready(session.open_stream(
        &session.verified().server().peer_id,
        READ,
        Bytes::new(),
        StreamOptions::default(),
    ))
    .unwrap()
}

#[test]
fn scoped_dials_require_the_whole_live_binding_and_never_fall_back_to_direct() {
    let (owner, mut routes) = fixture();
    let clock = Arc::new(ManualClock::new());
    let mut clients = clients(&clock, 1);
    let route = install(&mut routes, &owner, &clock, ContactScope::PublicTorOnly);
    let window = clients.reader(b"books", route.peer());
    let proof = Proof::new(&route, &window);
    let substitutions: [fn(&mut SessionBinding); 10] = [
        |b| b.target.server.scope = PRIVATE,
        |b| b.target.server.role = ServingRole::BlindHelper,
        |b| b.target.server.peer_id = PeerId::from_u64(5),
        |b| b.target.revision.revision += 1,
        |b| b.target.revision.body_id = Bytes::from_static(b"rival"),
        |b| b.target.endpoint.descriptor.bytes = Bytes::from_static(b"other"),
        |b| b.target.endpoint.adapter_id = None,
        |b| b.client.role = ClientRole::Publisher,
        |b| b.client.peer_id = PeerId::from_u64(6),
        |b| b.connection = Bytes::from_static(b"replay"),
    ];
    for change in substitutions {
        let mut other = proof.clone();
        change(&mut other.expected);
        let t = Attempt::new(&clock, &other, Some(proof.evidence()), None);
        t.release.cancel();
        assert_eq!(
            ready(t.open(&route, &window)).err(),
            Some(TransportError::Rejected)
        );
        assert_eq!(t.calls.dials.lock().unwrap().len(), 1);
        assert!(t.calls.requests.lock().unwrap().is_empty());
        assert!(t.direct.recorded_calls().is_empty());
    }

    for scope in [ContactScope::PublicTorOnly, PRIVATE] {
        let route = if scope == PRIVATE {
            install(&mut routes, &owner, &clock, scope)
        } else {
            route.clone()
        };
        let window = clients.reader(b"books", route.peer());
        let proof = Proof::new(&route, &window);
        let t = Attempt::new(&clock, &proof, None, None);
        t.release.cancel();
        assert_eq!(
            ready(t.open(&route, &window)).err(),
            Some(TransportError::Unreachable)
        );
        assert!(t.direct.recorded_calls().is_empty());
        let mut reflected = proof.evidence();
        reflected.proofs.server_proof = reflected.proofs.caller_proof.clone().unwrap();
        let t = Attempt::new(&clock, &proof, Some(reflected), None);
        t.release.cancel();
        assert_eq!(
            ready(t.open(&route, &window)).err(),
            Some(TransportError::Rejected)
        );
    }
}

#[test]
fn private_introduction_precedes_dial_but_does_not_replace_either_admission() {
    let (owner, mut routes) = fixture();
    let clock = Arc::new(ManualClock::new());
    let mut clients = clients(&clock, 2);
    let route = install(&mut routes, &owner, &clock, PRIVATE);
    let window = clients.reader(b"books", route.peer());
    for missing in 0..3 {
        let mut proof = Proof::new(&route, &window);
        match missing {
            0 => proof.introduction = None,
            1 => proof.admit_server = None,
            _ => proof.admit_client = None,
        }
        let t = Attempt::new(&clock, &proof, Some(proof.evidence()), None);
        t.release.cancel();
        assert_eq!(
            ready(t.open(&route, &window)).err(),
            Some(TransportError::Rejected)
        );
        assert_eq!(
            t.calls.dials.lock().unwrap().len(),
            usize::from(missing > 0)
        );
        assert!(t.calls.requests.lock().unwrap().is_empty());
    }
}

#[test]
fn a_move_wins_against_a_late_dial_and_buffered_chunk_without_touching_another_pool() {
    let (owner, mut routes) = fixture();
    let clock = Arc::new(ManualClock::new());
    let mut readers = clients(&clock, 3);
    let mut other = clients(&clock, 4);
    let route = install(&mut routes, &owner, &clock, PRIVATE);
    let tor = install(&mut routes, &owner, &clock, ContactScope::PublicTorOnly);
    let window = readers.reader(b"books", route.peer());
    let public = other.reader(b"books", tor.peer());
    let proof = Proof::new(&route, &window);
    let public_proof = Proof::new(&tor, &public);
    let keep = Attempt::new(&clock, &public_proof, Some(public_proof.evidence()), None)
        .connect(&tor, &public);
    let live = Attempt::new(&clock, &proof, Some(proof.evidence()), None);
    let session = live.connect(&route, &window);
    let mut stream = open_stream(&session);
    assert_eq!(
        ready(stream.next_chunk()),
        Some(Ok(Bytes::from_static(b"first")))
    );
    let mut chunk = pin!(stream.next_chunk());
    let late = Attempt::new(&clock, &proof, Some(proof.evidence()), None);
    let mut connecting = pin!(late.open(&route, &window));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(connecting.as_mut().poll(&mut cx).is_pending());
    assert!(chunk.as_mut().poll(&mut cx).is_pending());
    late.release.cancel();
    live.calls
        .producer
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .try_send(Ok(Bytes::from_static(b"too late")))
        .unwrap();

    let moved = contact(route.peer(), 8, b"moved");
    let _ = routes
        .update(
            route.peer(),
            moved.clone(),
            &owner.sign(&moved),
            trusted(21),
        )
        .unwrap();
    assert_eq!(ready(connecting).err(), Some(TransportError::Cancelled));
    assert!(late.calls.dials.lock().unwrap()[0].is_cancelled());
    assert_eq!(ready(chunk), Some(Err(TransportError::Cancelled)));
    assert!(live.calls.streams.lock().unwrap()[0].is_cancelled());
    assert_eq!(read(&session), Err(TransportError::Cancelled));
    assert!(live.calls.requests.lock().unwrap().is_empty());
    assert_eq!(
        ready(late.open(&route, &window)).err(),
        Some(TransportError::Cancelled)
    );
    let next = routes
        .session_route(route.peer(), trusted(21), clock.clone())
        .unwrap();
    assert!(!session.verified().uses(&next));
    assert!(read(&keep).is_ok());
    assert_eq!(clock.pending_timers(), 0);
}

#[test]
fn withdrawal_during_the_last_poll_and_reader_reset_while_pending_stop_the_attempt() {
    let (owner, mut routes) = fixture();
    let clock = Arc::new(ManualClock::new());
    let route = install(&mut routes, &owner, &clock, PRIVATE);
    let mut clients = clients(&clock, 5);
    let window = clients.reader(b"books", route.peer());
    let proof = Proof::new(&route, &window);
    let withdrawn = proof.introduction.as_ref().unwrap().revoked.clone();
    let t = Attempt::new(&clock, &proof, Some(proof.evidence()), Some(withdrawn));
    t.release.cancel();
    assert_eq!(
        ready(t.open(&route, &window)).err(),
        Some(TransportError::Cancelled)
    );
    assert!(t.calls.dials.lock().unwrap()[0].is_cancelled());

    let fresh = Proof::new(&route, &window);
    let t = Attempt::new(&clock, &fresh, Some(fresh.evidence()), None);
    let mut connecting = pin!(t.open(&route, &window));
    assert!(
        connecting
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    clients.reset_reader();
    assert_eq!(ready(connecting).err(), Some(TransportError::Cancelled));
    assert!(t.calls.dials.lock().unwrap()[0].is_cancelled());
    assert!(!t.cancel.is_cancelled());
    assert_eq!(clock.pending_timers(), 0);
}

#[test]
fn the_first_contact_proof_or_membership_deadline_interrupts_streams_and_reuse() {
    for deadline in [9, 10, 11, 12, 13, 40] {
        let (owner, mut routes) = fixture();
        let clock = Arc::new(ManualClock::new());
        let route = install(&mut routes, &owner, &clock, PRIVATE);
        let mut clients = clients(&clock, 6);
        let window = clients.reader(b"books", route.peer());
        let mut proof = Proof::new(&route, &window);
        match deadline {
            9 => proof.introduction = Some(grant(deadline)),
            10 => proof.server = grant(deadline),
            11 => proof.client = grant(deadline),
            12 => proof.admit_server = Some(grant(deadline)),
            13 => proof.admit_client = Some(grant(deadline)),
            _ => {} // The contact was issued at 10, capped at 60, resolved at 20.
        }
        let t = Attempt::new(&clock, &proof, Some(proof.evidence()), None);
        let session = t.connect(&route, &window);
        let validity = session.verified().validity();
        assert_eq!(validity.deadline(), InstantNs(deadline));
        clock.advance(DurationNs(deadline - 1));
        assert!(read(&session).is_ok());
        let mut stream = open_stream(&session);
        assert!(ready(stream.next_chunk()).unwrap().is_ok());
        let mut chunk = pin!(stream.next_chunk());
        assert!(
            chunk
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        clock.advance(DurationNs(1));
        assert_eq!(ready(chunk), Some(Err(TransportError::Cancelled)));
        assert!(t.calls.streams.lock().unwrap()[0].is_cancelled());
        assert_eq!(read(&session), Err(TransportError::Cancelled));
        assert_eq!(t.calls.requests.lock().unwrap().len(), 1);
        assert_eq!(clock.pending_timers(), 0);
    }
}

#[test]
fn revoked_admission_cannot_resume_on_a_reissued_grant_for_the_same_key() {
    let (owner, mut routes) = fixture();
    let clock = Arc::new(ManualClock::new());
    let route = install(&mut routes, &owner, &clock, PRIVATE);
    let mut clients = clients(&clock, 7);
    let window = clients.reader(b"books", route.peer());
    let proof = Proof::new(&route, &window);
    let t = Attempt::new(&clock, &proof, Some(proof.evidence()), None);
    let session = t.connect(&route, &window);
    let mut stream = open_stream(&session);
    proof.admit_client.as_ref().unwrap().revoked.cancel();
    let mut next = Proof::new(&route, &window);
    next.expected.connection = Bytes::from_static(b"fresh");
    let new = Attempt::new(&clock, &next, Some(next.evidence()), None).connect(&route, &window);
    assert_eq!(
        ready(stream.next_chunk()),
        Some(Err(TransportError::Cancelled))
    );
    assert_eq!(read(&session), Err(TransportError::Cancelled));
    assert!(read(&new).is_ok());
    next.suspended.store(true, Ordering::Relaxed);
    assert_eq!(read(&new), Err(TransportError::Rejected));
    next.suspended.store(false, Ordering::Relaxed);
    assert_eq!(read(&new), Err(TransportError::Cancelled));
    assert!(t.calls.requests.lock().unwrap().is_empty());
}

#[test]
fn reader_activity_is_bounded_and_switches_do_not_reuse_or_end_publication_events() {
    let (owner, mut routes) = fixture();
    let clock = Arc::new(ManualClock::new());
    let route = install(&mut routes, &owner, &clock, PRIVATE);
    let mut clients = ClientWindows::new(
        clock.clone(),
        ChaCha20RngSource::new(8).crypto_stream("roles"),
        DurationNs(10),
        DurationNs(4),
    );
    let reader = clients.reader(b"books", route.peer());
    assert!(reader.identity() == clients.reader(b"books", route.peer()).identity());
    let proof = Proof::new(&route, &reader);
    let live = Attempt::new(&clock, &proof, Some(proof.evidence()), None).connect(&route, &reader);
    let mut idle = pin!(live.verified().validity().invalidated());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(idle.as_mut().poll(&mut cx).is_pending());
    clock.advance(DurationNs(3));
    assert!(read(&live).is_ok());
    clock.advance(DurationNs(1));
    assert!(idle.as_mut().poll(&mut cx).is_pending());
    clock.advance(DurationNs(3));
    assert!(idle.as_mut().poll(&mut cx).is_ready());
    assert_eq!(read(&live), Err(TransportError::Cancelled));

    let fresh = clients.reader(b"books", route.peer());
    let first = clients.publication(b"books", route.peer());
    let second = clients.publication(b"books", route.peer());
    let ids = [
        reader.identity(),
        fresh.identity(),
        first.identity(),
        second.identity(),
    ];
    for (i, client) in ids.iter().enumerate() {
        assert_ne!(client.peer_id, route.peer().peer_id);
        assert!(ids[..i].iter().all(|other| other.peer_id != client.peer_id));
    }
    let switch = clients.reader(b"maps", route.peer());
    assert!(!fresh.validity().is_current());
    let destination = ScopedPeer {
        peer_id: PeerId::from_u64(99),
        ..route.peer().clone()
    };
    let elsewhere = clients.reader(b"maps", &destination);
    assert!(!switch.validity().is_current());
    clients.reset_reader();
    assert!(!elsewhere.validity().is_current());
    let publish = Proof::new(&route, &first);
    let event =
        Attempt::new(&clock, &publish, Some(publish.evidence()), None).connect(&route, &first);
    drop(first);
    assert!(!event.verified().validity().is_current());
    assert!(second.validity().is_current());
    assert!(route.is_current());
    clock.advance(DurationNs(10));
    assert!(!second.validity().is_current());
}
