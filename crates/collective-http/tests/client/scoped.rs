//! Exercise the real router, session verifier boundary and HTTP pool. The
//! adapter supplies only queued duplex streams; it never opens a socket.

use std::io;
use std::pin::Pin;
use std::task::Context;

use collective_runtime::{
    ChaCha20RngSource, InstantNs, NoopAbortHandle, RngSource, SpawnError, TaskAbortHandle,
    TaskGroup, TaskSpawner,
};
use collective_transport::{
    AsyncRead, AsyncWrite, ChannelBinding, ClientIdentity, ClientRole, ClientWindow, ClientWindows,
    ContactBody, ContactEndpoint, ContactLimits, ContactPurpose, ContactRecord, ContactRevision,
    ContactRoutes, ContactScope, ContactTimeNs, ContactVerifier, Freshness, Permission,
    ProofDirection, RoutedSession, RoutingPolicy, ScopedPeer, ServingRole, SessionAcceptor,
    SessionAdmission, SessionBinding, SessionPolicy, SessionProofs, SessionRoute, SessionStream,
    SessionTarget, SessionVerifier, TransportError::*,
};
use futures_util::FutureExt;

use super::*;

const PRIVATE: ContactScope = ContactScope::Private(7);
const NOW: Freshness = Freshness::Trusted(ContactTimeNs(0));
const LIFE: DurationNs = DurationNs::from_secs(60);
const IDLE: DurationNs = DurationNs::from_secs(5);
const SUCCESS: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\n\
                         Content-Length: 1\r\n\r\nx";

struct Spawner;

impl TaskSpawner for Spawner {
    fn spawn_boxed(
        &self,
        future: BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
        drop(tokio::spawn(future));
        Ok(Box::new(NoopAbortHandle))
    }
}

struct Owner;

fn contact(peer: &ScopedPeer, revision: u64) -> ContactBody {
    let name = format!("{:?}/{:?}/{}", peer.scope, peer.role, peer.peer_id);
    ContactBody {
        purpose: ContactPurpose::Contact,
        subject: peer.clone(),
        verification_key: Bytes::from(name.clone()),
        revision,
        issued_at: ContactTimeNs(0),
        expires_at: ContactTimeNs(LIFE.0),
        endpoints: vec![ContactEndpoint {
            descriptor: ADDRESS.clone(),
            adapter_id: Some(Bytes::from(format!("adapter/{name}"))),
        }],
    }
}

impl ContactVerifier for Owner {
    fn active_key(&self, peer: &ScopedPeer, key: &[u8]) -> bool {
        key == contact(peer, 0).verification_key
    }

    fn adapter_matches(&self, peer: &ScopedPeer, endpoint: &ContactEndpoint) -> bool {
        contact(peer, 0).endpoints.contains(endpoint)
    }

    fn verify_owner(&self, body: &ContactBody, signature: &[u8]) -> Option<Bytes> {
        (signature == b"owner" && *body == contact(&body.subject, body.revision))
            .then(|| Bytes::copy_from_slice(&body.revision.to_be_bytes()))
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

fn grant() -> Permission {
    Permission {
        until: InstantNs(LIFE.0),
        revoked: CancellationToken::new(),
    }
}

struct Evidence {
    expected: SessionBinding,
    credential: Permission,
    admission: Mutex<Option<Permission>>,
}

impl Evidence {
    fn policy(self: &Arc<Self>) -> SessionPolicy {
        SessionPolicy::new(self.clone()).with_admission(self.clone())
    }

    fn binding(&self) -> ChannelBinding {
        ChannelBinding {
            endpoint: self.expected.target.endpoint.clone(),
            connection: self.expected.connection.clone(),
            disconnected: CancellationToken::new(),
        }
    }

    fn proofs(&self) -> SessionProofs {
        let anonymous = self.expected.target.server.scope == ContactScope::PublicTorOnly
            && self.expected.client.role == ClientRole::Reader;
        SessionProofs {
            server_proof: Bytes::from_static(b"server"),
            caller_proof: (!anonymous).then_some(Bytes::from_static(b"caller")),
        }
    }
}

impl SessionVerifier for Evidence {
    fn verify(
        &self,
        binding: &SessionBinding,
        direction: ProofDirection,
        proof: &[u8],
    ) -> Option<Permission> {
        let ticket = match direction {
            ProofDirection::ServerToClient => b"server",
            ProofDirection::ClientToServer => b"caller",
        };
        (binding == &self.expected && proof == ticket).then(|| self.credential.clone())
    }
}

impl SessionAdmission for Evidence {
    fn introduction(&self, target: &SessionTarget, client: &ClientIdentity) -> Option<Permission> {
        (target == &self.expected.target && client == &self.expected.client).then(grant)
    }

    fn confirm(&self, binding: &SessionBinding, _: ProofDirection) -> Option<Permission> {
        assert!(binding == &self.expected);
        self.admission.lock().unwrap().clone()
    }
}

#[derive(Default)]
struct Adapter {
    plain: Dialer,
    attempts: Mutex<Vec<CancellationToken>>,
    next: Mutex<Option<SessionStream>>,
}

impl StreamDialer for Adapter {
    fn kind(&self) -> TransportKind {
        ADDRESS.kind
    }

    fn dial<'a>(
        &'a self,
        endpoint: &'a EndpointDescriptor,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<BoxAsyncStream, TransportError>> {
        self.plain.dial(endpoint, cancel)
    }

    fn dial_session<'a>(
        &'a self,
        target: &'a SessionTarget,
        _: &'a ClientIdentity,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<SessionStream, TransportError>> {
        assert_eq!(target.endpoint.descriptor, ADDRESS);
        self.attempts.lock().unwrap().push(cancel);
        match self.next.lock().unwrap().take() {
            Some(stream) => Box::pin(ready(Ok(stream))),
            None => Box::pin(pending()),
        }
    }
}

struct Lab {
    http: Arc<HttpPeerTransport<Arc<Adapter>>>,
    adapter: Arc<Adapter>,
    router: TransportRouter,
    clock: Arc<ManualClock>,
    tasks: TaskGroup,
    routes: ContactRoutes,
}

impl Lab {
    fn new(total: usize, per_peer: usize) -> Self {
        let clock = Arc::new(ManualClock::new());
        let router = TransportRouter::tor_only(clock.clone());
        let adapter = Arc::new(Adapter::default());
        let http = Arc::new(
            HttpPeerTransport::new(adapter.clone(), clock.clone(), total, per_peer)
                .with_bulk_streams(),
        );
        let tasks = TaskGroup::new(Arc::new(Spawner));
        http.register_session_dialer(&router, tasks.handle())
            .unwrap();
        let routes = ContactRoutes::new(
            RoutingPolicy::tor_only(),
            ContactLimits {
                max_endpoints: 1,
                max_bytes: 1024,
                max_lifetime: LIFE,
            },
            Arc::new(Owner),
        );
        Self {
            http,
            adapter,
            router,
            clock,
            tasks,
            routes,
        }
    }

    fn clients(&self, seed: u64) -> ClientWindows {
        ClientWindows::new(
            self.clock.clone(),
            ChaCha20RngSource::new(seed).crypto_stream("HTTP windows"),
            LIFE,
            IDLE,
        )
    }

    fn route(&mut self, scope: ContactScope, role: ServingRole, revision: u64) -> SessionRoute {
        let server = ScopedPeer {
            scope,
            role,
            peer_id: PeerId::from_u64(1),
        };
        let _ = self
            .routes
            .update(&server, contact(&server, revision), b"owner", NOW)
            .unwrap();
        self.routes
            .session_route(&server, NOW, self.clock.clone())
            .unwrap()
    }

    fn pair(
        &self,
        route: &SessionRoute,
        window: &ClientWindow,
        capacity: usize,
    ) -> (DuplexStream, Arc<Evidence>) {
        let (client, server) = duplex(capacity);
        let evidence = Arc::new(Evidence {
            expected: SessionBinding {
                target: SessionTarget {
                    server: route.peer().clone(),
                    revision: route.record().accepted.clone(),
                    endpoint: route.endpoints()[0].clone(),
                },
                client: window.identity().clone(),
                connection: Bytes::from(format!("channel-{}", self.dials())),
            },
            credential: grant(),
            admission: Mutex::new(Some(grant())),
        });
        let stream = SessionStream {
            stream: box_async_stream(client.compat()),
            binding: evidence.binding(),
            proofs: evidence.proofs(),
        };
        assert!(self.adapter.next.lock().unwrap().replace(stream).is_none());
        (server, evidence)
    }

    fn dials(&self) -> usize {
        self.adapter.attempts.lock().unwrap().len()
    }

    async fn open(
        &self,
        route: &SessionRoute,
        window: &ClientWindow,
        evidence: &Arc<Evidence>,
    ) -> Result<RoutedSession, TransportError> {
        self.router
            .open_session(
                route,
                0,
                window,
                &evidence.policy(),
                InstantNs::MAX,
                &CancellationToken::new(),
            )
            .await
    }

    async fn connect(
        &self,
        route: &SessionRoute,
        window: &ClientWindow,
    ) -> (RoutedSession, DuplexStream) {
        let (server, evidence) = self.pair(route, window, 512);
        (self.open(route, window, &evidence).await.unwrap(), server)
    }

    fn plain<'a>(&'a self, peer: &'a PeerId) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        self.http
            .request_endpoint(peer, &ADDRESS, GET, Bytes::new(), CallOptions::default())
    }
}

fn read(session: &RoutedSession) -> BoxFuture<'_, Result<Bytes, TransportError>> {
    session.request(
        &session.verified().server().peer_id,
        GET,
        Bytes::from_static(b"x"),
        CallOptions::default(),
    )
}

fn take(peer: &mut DuplexStream) -> Vec<u8> {
    let mut bytes = [0; 512];
    let n = peer
        .read(&mut bytes)
        .now_or_never()
        .expect("bytes or EOF")
        .unwrap();
    bytes[..n].to_vec()
}

async fn round_trip(session: &RoutedSession, peer: &mut DuplexStream) {
    let mut call = read(session);
    assert!(poll(&mut call).is_pending());
    assert!(take(peer).starts_with(b"POST /v1/request "));
    peer.write_all(SUCCESS).await.unwrap();
    assert_eq!(call.await, Ok(Bytes::from_static(b"x")));
}

#[tokio::test]
async fn only_the_verified_channel_reuses_its_stream_and_the_server_rechecks_admission() {
    let mut lab = Lab::new(2, 2);
    let route = lab.route(PRIVATE, ServingRole::Server, 7);
    let mut clients = lab.clients(1);
    let window = clients.reader(b"books", route.peer());
    let (server, proof) = lab.pair(&route, &window, 512);
    let session = lab.open(&route, &window, &proof).await.unwrap();
    let inbound = Arc::new(Evidence {
        expected: proof.expected.clone(),
        credential: grant(),
        admission: Mutex::new(Some(grant())),
    });
    let listener = SessionAcceptor::new(route.clone(), 0, inbound.policy()).unwrap();
    let accepted = accepted(server)
        .authenticate(
            &listener,
            window.identity().clone(),
            &inbound.binding(),
            &inbound.proofs(),
        )
        .unwrap();
    let endpoint = Endpoint::new(Reply::Echo);
    let mut serving = endpoint.serve(accepted);
    let clone = session.clone();
    for handle in [&session, &clone] {
        let mut call = read(handle);
        assert!(poll(&mut call).is_pending());
        assert!(poll(&mut serving).is_pending());
        assert_eq!(call.await, Ok(Bytes::from_static(b"x")));
        assert_eq!(lab.plain(&route.peer().peer_id).await, Err(Unreachable));
    }
    assert_eq!(lab.dials(), 1);
    assert_eq!(lab.adapter.plain.attempts.lock().unwrap().len(), 2);
    *inbound.admission.lock().unwrap() = None;
    let mut denied = read(&session);
    assert!(poll(&mut denied).is_pending());
    assert_eq!(serving.await, Err(Cancelled));
    assert_eq!(denied.await, Err(Unreachable));
    let calls = endpoint.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(
        calls
            .iter()
            .all(|(_, ctx)| ctx.peer_id() == Some(&window.identity().peer_id))
    );
    endpoint.assert_idle();
}

#[tokio::test]
async fn wrong_adapter_or_replayed_evidence_closes_before_http_and_never_falls_back() {
    let mut lab = Lab::new(1, 1);
    let route = lab.route(PRIVATE, ServingRole::Server, 7);
    let mut clients = lab.clients(2);
    let window = clients.reader(b"books", route.peer());
    for replay in [false, true] {
        let (mut peer, proof) = lab.pair(&route, &window, 512);
        {
            let mut next = lab.adapter.next.lock().unwrap();
            let binding = &mut next.as_mut().unwrap().binding;
            if replay {
                binding.connection = Bytes::from_static(b"another connection");
            } else {
                binding.endpoint.adapter_id = None;
            }
        }
        assert_eq!(
            lab.open(&route, &window, &proof).await.err(),
            Some(Rejected)
        );
        assert!(take(&mut peer).is_empty());
    }
    assert_eq!(lab.dials(), 2);
    assert!(lab.adapter.plain.attempts.lock().unwrap().is_empty());
    assert_eq!(lab.tasks.active_tasks(), 0);
}

#[tokio::test]
async fn same_address_move_retires_idle_and_busy_slots_without_touching_another_scope() {
    let mut lab = Lab::new(3, 3);
    let old = lab.route(PRIVATE, ServingRole::Server, 7);
    let public = lab.route(ContactScope::PublicTorOnly, ServingRole::Server, 7);
    let mut a = lab.clients(3);
    let mut b = lab.clients(4);
    let reader = a.reader(b"books", old.peer());
    let anonymous = b.reader(b"books", public.peer());
    let (idle, mut idle_peer) = lab.connect(&old, &reader).await;
    let (busy, mut busy_peer) = lab.connect(&old, &reader).await;
    let (other, mut other_peer) = lab.connect(&public, &anonymous).await;
    assert_eq!(other.verified().caller(), None);
    round_trip(&idle, &mut idle_peer).await;
    let mut late = read(&busy);
    let mut keep = read(&other);
    assert!(poll(&mut late).is_pending() && poll(&mut keep).is_pending());
    assert!(!take(&mut busy_peer).is_empty() && !take(&mut other_peer).is_empty());
    busy_peer.write_all(SUCCESS).await.unwrap();
    let new = lab.route(PRIVATE, ServingRole::Server, 8);
    // No executor turn or poll of the old call before replacement.
    let (fresh, mut fresh_peer) = lab.connect(&new, &reader).await;
    assert_eq!(late.await, Err(Cancelled));
    assert_eq!(read(&idle).await, Err(Cancelled));
    assert!(take(&mut busy_peer).is_empty() && take(&mut idle_peer).is_empty());
    other_peer.write_all(SUCCESS).await.unwrap();
    assert_eq!(keep.await, Ok(Bytes::from_static(b"x")));
    round_trip(&fresh, &mut fresh_peer).await;
    round_trip(&other, &mut other_peer).await;
    assert_eq!(lab.dials(), 4);
}

#[tokio::test]
async fn switching_reader_and_ending_publications_close_only_their_own_connections() {
    let mut lab = Lab::new(3, 3);
    let server = lab.route(PRIVATE, ServingRole::Server, 7);
    let helper = lab.route(PRIVATE, ServingRole::BlindHelper, 7);
    let mut clients = lab.clients(5);
    let reader = clients.reader(b"books", server.peer());
    let first = clients.publication(b"books", server.peer());
    let second = clients.publication(b"books", server.peer());
    let (read_only, mut r) = lab.connect(&server, &reader).await;
    let (publish, mut p) = lab.connect(&server, &first).await;
    let (again, mut q) = lab.connect(&server, &second).await;
    round_trip(&read_only, &mut r).await;
    round_trip(&publish, &mut p).await;
    round_trip(&again, &mut q).await;
    let _switched = clients.reader(b"books", helper.peer());
    drop(first);
    assert_eq!(r.read(&mut [0]).await.unwrap(), 0);
    assert_eq!(p.read(&mut [0]).await.unwrap(), 0);
    assert_eq!(read(&read_only).await, Err(Cancelled));
    assert_eq!(read(&publish).await, Err(Cancelled));
    round_trip(&again, &mut q).await;
    assert_eq!(lab.tasks.active_tasks(), 1);
}

#[tokio::test]
async fn idle_expiry_and_withdrawal_close_without_another_checkout() {
    let mut lab = Lab::new(1, 1);
    let route = lab.route(PRIVATE, ServingRole::Server, 7);
    let mut clients = lab.clients(6);
    for withdraw in [false, true] {
        let stop = CancellationToken::new();
        let bound = route.clone().cancelled_by(stop.clone());
        let window = clients.reader(b"books", bound.peer());
        let (session, mut peer) = lab.connect(&bound, &window).await;
        round_trip(&session, &mut peer).await;
        tokio::task::yield_now().await;
        if withdraw {
            stop.cancel();
        } else {
            lab.clock.advance(IDLE);
        }
        lab.tasks.wait_idle().await;
        assert!(take(&mut peer).is_empty());
        assert_eq!(read(&session).await, Err(Cancelled));
        assert_eq!(lab.clock.pending_timers(), 0);
    }
}

#[tokio::test]
async fn pending_dials_and_busy_exchanges_share_limits_and_release_on_cancel_or_timeout() {
    let mut lab = Lab::new(2, 1);
    let route = lab.route(PRIVATE, ServingRole::Server, 7);
    let peer = &route.peer().peer_id;
    let mut clients = lab.clients(7);
    let window = clients.reader(b"books", route.peer());
    let (mut server, proof) = lab.pair(&route, &window, 512);
    let session = lab.open(&route, &window, &proof).await.unwrap();
    let mut busy = session.request(peer, GET, Bytes::new(), CallOptions::new(SECOND, 1));
    assert!(poll(&mut busy).is_pending());
    assert!(!take(&mut server).is_empty());
    assert_eq!(read(&session).await, Err(Overloaded));
    assert_eq!(lab.plain(peer).await, Err(Overloaded));
    assert_eq!(
        lab.open(&route, &window, &proof).await.err(),
        Some(Overloaded)
    );
    let _other = lab.adapter.plain.pair(512);
    let other_peer = PeerId::from_u64(2);
    let mut other = lab.plain(&other_peer);
    assert!(poll(&mut other).is_pending());
    assert_eq!(lab.plain(&PeerId::from_u64(3)).await, Err(Overloaded));
    lab.clock.advance(SECOND);
    assert_eq!(busy.await, Err(TimedOut));
    assert!(take(&mut server).is_empty());
    assert_eq!(read(&session).await, Err(Cancelled));
    assert_eq!(lab.dials(), 1);
    let mut dialing = lab.open(&route, &window, &proof).boxed();
    assert!(poll(&mut dialing).is_pending());
    assert_eq!(lab.plain(peer).await, Err(Overloaded));
    window.reset();
    assert_eq!(dialing.await.err(), Some(Cancelled));
    assert!(lab.adapter.attempts.lock().unwrap()[1].is_cancelled());
    drop(other);
    assert_eq!(lab.plain(peer).await, Err(Unreachable));
    assert_eq!(lab.clock.pending_timers(), 0);
}

#[tokio::test]
async fn a_final_status_or_caller_abort_retires_the_channel_without_masking_the_result() {
    let mut lab = Lab::new(1, 1);
    let route = lab.route(PRIVATE, ServingRole::Server, 7);
    let mut clients = lab.clients(10);
    let window = clients.reader(b"books", route.peer());
    for (reply, expected) in [
        (
            format!("{OK}Connection: close\r\nContent-Length: 1\r\n\r\nx"),
            Ok(Bytes::from_static(b"x")),
        ),
        (
            "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n".to_owned(),
            Err(Rejected),
        ),
        (String::new(), Err(Cancelled)),
    ] {
        let (session, mut peer) = lab.connect(&route, &window).await;
        let cancel = CancellationToken::new();
        let mut call = session.request(
            &route.peer().peer_id,
            GET,
            Bytes::new(),
            CallOptions::default()
                .with_idempotent(true)
                .with_cancel(cancel.clone()),
        );
        assert!(poll(&mut call).is_pending());
        assert!(!take(&mut peer).is_empty());
        if reply.is_empty() {
            cancel.cancel();
        } else {
            peer.write_all(reply.as_bytes()).await.unwrap();
        }
        assert_eq!(call.await, expected);
        assert!(take(&mut peer).is_empty());
        assert!(!session.verified().uses(&route));
        assert_eq!(read(&session).await, Err(Cancelled));
        assert_eq!(lab.tasks.active_tasks(), 0);
    }
    assert_eq!(lab.dials(), 3);
}

#[tokio::test]
async fn an_opted_in_stream_holds_its_channel_until_clean_eof_or_reset() {
    let mut lab = Lab::new(1, 1);
    let route = lab.route(PRIVATE, ServingRole::Server, 7);
    let mut clients = lab.clients(11);
    for reset in [false, true] {
        let window = clients.reader(b"books", route.peer());
        let (session, mut peer) = lab.connect(&route, &window).await;
        round_trip(&session, &mut peer).await;
        let mut open = session.open_stream(
            &route.peer().peer_id,
            streams::BULK,
            Bytes::new(),
            StreamOptions::default(),
        );
        assert!(poll(&mut open).is_pending());
        assert!(take(&mut peer).starts_with(b"POST /v1/stream "));
        peer.write_all(streams::ACCEPT).await.unwrap();
        let mut stream = open.await.unwrap();
        assert_eq!(read(&session).await, Err(Overloaded));
        if reset {
            window.reset();
            lab.tasks.wait_idle().await;
            assert_eq!(stream.next_chunk().await, Some(Err(Cancelled)));
        } else {
            peer.write_all(streams::END).await.unwrap();
            peer.shutdown().await.unwrap();
            assert_eq!(stream.next_chunk().await, None);
        }
        assert!(take(&mut peer).is_empty());
        assert_eq!(read(&session).await, Err(Cancelled));
        assert_eq!(lab.tasks.active_tasks(), 0);
    }
    assert_eq!(lab.dials(), 2);
}

#[tokio::test]
async fn revocation_closes_a_blocked_write_even_if_the_caller_stops_polling() {
    let mut lab = Lab::new(1, 1);
    let route = lab.route(PRIVATE, ServingRole::Server, 7);
    let mut clients = lab.clients(8);
    let window = clients.reader(b"books", route.peer());
    let (mut peer, proof) = lab.pair(&route, &window, 1);
    let session = lab.open(&route, &window, &proof).await.unwrap();
    let mut call = read(&session);
    assert!(poll(&mut call).is_pending());
    proof
        .admission
        .lock()
        .unwrap()
        .replace(grant())
        .unwrap()
        .revoked
        .cancel();
    lab.tasks.wait_idle().await;
    assert_eq!(take(&mut peer), b"P");
    assert!(take(&mut peer).is_empty());
    assert_eq!(call.await, Err(Cancelled));
    assert_eq!(read(&session).await, Err(Cancelled));
    let (fresh, mut peer) = lab.connect(&route, &window).await;
    round_trip(&fresh, &mut peer).await;
}

// Revoke a *refreshed* admission from inside a nonblocking liveness probe,
// after the surrounding guard has already polled its cancellation branch.
struct RevokeOnProbe {
    inner: BoxAsyncStream,
    armed: Arc<Mutex<Option<CancellationToken>>>,
}

impl AsyncRead for RevokeOnProbe {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let result = self.inner.as_mut().poll_read(cx, buf);
        if result.is_pending()
            && let Some(token) = self.armed.lock().unwrap().take()
        {
            token.cancel();
        }
        result
    }
}

impl AsyncWrite for RevokeOnProbe {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.inner.as_mut().poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.inner.as_mut().poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.inner.as_mut().poll_close(cx)
    }
}

#[tokio::test]
async fn invalidation_inside_checkout_or_the_last_read_cannot_write_or_repool() {
    let mut lab = Lab::new(1, 1);
    let route = lab.route(PRIVATE, ServingRole::Server, 7);
    let mut clients = lab.clients(9);
    let window = clients.reader(b"books", route.peer());
    for before_write in [true, false] {
        let (mut peer, proof) = lab.pair(&route, &window, 512);
        let armed = Arc::new(Mutex::new(None));
        {
            let mut next = lab.adapter.next.lock().unwrap();
            let mut setup = next.take().unwrap();
            setup.stream = box_async_stream(RevokeOnProbe {
                inner: setup.stream,
                armed: armed.clone(),
            });
            *next = Some(setup);
        }
        let session = lab.open(&route, &window, &proof).await.unwrap();
        round_trip(&session, &mut peer).await;
        let fresh = grant();
        *proof.admission.lock().unwrap() = Some(fresh.clone());
        let mut call = read(&session);
        if !before_write {
            assert!(poll(&mut call).is_pending());
            assert!(!take(&mut peer).is_empty());
            peer.write_all(SUCCESS).await.unwrap();
        }
        *armed.lock().unwrap() = Some(fresh.revoked);
        assert_eq!(call.await, Err(Cancelled));
        assert!(take(&mut peer).is_empty());
        *proof.admission.lock().unwrap() = Some(grant());
        assert_eq!(read(&session).await, Err(Cancelled));
        assert_eq!(lab.tasks.active_tasks(), 0);
    }
    assert_eq!(lab.dials(), 2);
}
