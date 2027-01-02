//! Test policy and one public probe. No lookup, socket, HTTP pool or retry.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use collective_runtime::{
    BoxFuture, CancellationToken, Clock, DropGuard, DurationNs, Semaphore, TryAcquireError,
};
use collective_tokio::TokioClock;
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, ChannelBinding, ClientIdentity, ClientWindow,
    ClientWindows, ContactBody, ContactPurpose, ContactRoutes, ContactScope, ContactTimeNs,
    EndpointDescriptor, Freshness, OperationId, PeerId, PeerTransport, ReachabilityMode,
    RoutedSession, RoutingPolicy, ScopedPeer, ServingRole, SessionAcceptor, SessionCall,
    SessionChannel, SessionDialer, SessionPolicy, SessionProofs, SessionRoute, SessionTarget,
    SessionValidity, StreamOptions, TransportError, TransportKind, TransportRouter,
};
use rcgen::CertificateParams;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};
use tokio_rustls::TlsStream;
use tokio_util::compat::FuturesAsyncReadCompatExt;

use super::binding::{Client, Identities, Server};
use super::fixture::{LIFETIME, OPEN, REPLY, REQUEST, contacts, credential, windows};
use super::tls;

const ENDPOINT: EndpointDescriptor =
    EndpointDescriptor::from_static(TransportKind::DirectTcp, tls::SERVICE.as_bytes());
const READ: OperationId = OperationId::from_static("parity.read");

pub struct Harness {
    pub clock: Arc<TokioClock>,
    pub route: SessionRoute,
    pub reader: ClientWindow,
    pub client: Client,
    pub server: Server,
    pub stop: CancellationToken,
    pub slots: Semaphore,
    pub attempted: Arc<AtomicUsize>,
    _contacts: ContactRoutes,
    _windows: ClientWindows,
}

impl Harness {
    pub fn new(named: bool) -> Self {
        Self::with_leaf(
            named,
            CertificateParams::new(vec![tls::SERVICE.to_owned()]).unwrap(),
        )
    }

    pub fn with_leaf(named: bool, leaf: CertificateParams) -> Self {
        let clock = Arc::new(TokioClock::new());
        let (client_tls, server_tls) = tls::issue(clock.clone(), ENDPOINT, leaf);
        let (serving, sign) = credential(
            server_tls
                .valid_until
                .min(clock.now().saturating_add(LIFETIME)),
        );
        let (caller, caller_sign) = named
            .then(|| credential(clock.now().saturating_add(DurationNs::from_secs(30))))
            .unzip();
        let server = ScopedPeer {
            scope: ContactScope::PublicDirect,
            role: ServingRole::Server,
            peer_id: PeerId::from_static(b"cedar"),
        };
        let body = ContactBody {
            purpose: ContactPurpose::Contact,
            subject: server.clone(),
            verification_key: serving.public.clone(),
            revision: 7,
            issued_at: ContactTimeNs(0),
            expires_at: ContactTimeNs(LIFETIME.as_nanos()),
            endpoints: vec![server_tls.endpoint.clone()],
        };
        let mut contacts = contacts(vec![body.clone()]);
        let now = Freshness::Trusted(ContactTimeNs(0));
        let _ = contacts.update(&server, body, b"fixture", now).unwrap();
        let route = contacts.session_route(&server, now, clock.clone()).unwrap();
        let mut windows = windows(clock.clone());
        let reader = windows.reader(b"parity", &server);
        let identities = Arc::new(Identities {
            server,
            descriptor: ENDPOINT,
            serving,
            client: reader.identity().clone(),
            caller,
        });
        let listener =
            SessionAcceptor::new(route.clone(), 0, SessionPolicy::new(identities.clone())).unwrap();
        Self {
            clock,
            route,
            reader,
            client: Client {
                tls: Arc::new(client_tls),
                identities: identities.clone(),
                sign: caller_sign,
            },
            server: Server {
                tls: server_tls,
                listener,
                identities,
                sign,
            },
            stop: CancellationToken::new(),
            slots: Semaphore::new(1),
            attempted: Arc::default(),
            _contacts: contacts,
            _windows: windows,
        }
    }

    pub async fn open(&self, io: DuplexStream) -> Result<RoutedSession, TransportError> {
        let router = TransportRouter::new(
            RoutingPolicy::direct_only(),
            ReachabilityMode::NatRestricted,
            self.clock.clone(),
        );
        router
            .register_session_dialer(Arc::new(Dialer {
                client: self.client.clone(),
                io: Mutex::new(Some(io)),
                validity: self.route.validity().clone(),
                attempted: self.attempted.clone(),
            }))
            .unwrap();
        router
            .open_session(
                &self.route,
                0,
                &self.reader,
                &SessionPolicy::new(self.client.identities.clone()),
                self.clock.now().saturating_add(OPEN),
                &self.stop,
            )
            .await
    }

    pub async fn serve(&self, io: DuplexStream) -> Result<Option<PeerId>, TransportError> {
        let _permit = self.slots.try_acquire().map_err(|error| match error {
            TryAcquireError::Closed => TransportError::Cancelled,
            TryAcquireError::NoPermits => TransportError::Overloaded,
        })?;
        let incoming = self
            .server
            .accept(
                io,
                self.clock.as_ref(),
                self.clock.now().saturating_add(OPEN),
                self.stop.clone(),
            )
            .await?;
        // Even an accurate routing hint must leave an anonymous caller unnamed.
        let ctx = incoming
            .accepted
            .peer_context(self.stop.clone())
            .with_source(Some(self.reader.identity().peer_id.clone()));
        let session = ctx.admitted_by(&self.server.listener)?;
        let lease = session.for_call()?.cancelled_by(ctx.cancel().clone());
        let mut io = incoming.accepted.into_stream().compat();
        lease
            .guard(async {
                let mut request = [0; REQUEST.len()];
                io.read_exact(&mut request).await.map_err(tls::failure)?;
                ctx.check()?;
                if request != REQUEST {
                    return Err(TransportError::Rejected);
                }
                io.write_all(REPLY).await.map_err(tls::failure)?;
                io.flush().await.map_err(tls::failure)?;
                Ok(ctx.peer_id().cloned())
            })
            .await
    }

    pub async fn exchange(
        &self,
    ) -> (
        Result<Bytes, TransportError>,
        Result<Option<PeerId>, TransportError>,
    ) {
        let (client, server) = duplex(1024);
        let read = async {
            let session = self.open(client).await?;
            let verified = session.verified().clone();
            assert!(verified.uses(&self.route));
            assert!(verified.server() == self.route.peer());
            assert!(verified.revision() == &self.route.record().accepted);
            let reply = self.read(&session).await;
            drop(session);
            assert_eq!(verified.check(), Err(TransportError::Cancelled));
            reply
        };
        let result = tokio::join!(read, self.serve(server));
        assert_eq!(self.slots.available_permits(), 1);
        result
    }

    pub async fn read(&self, session: &RoutedSession) -> Result<Bytes, TransportError> {
        session
            .request(
                &self.route.peer().peer_id,
                READ,
                Bytes::from_static(REQUEST),
                CallOptions::new(OPEN, REPLY.len()),
            )
            .await
    }
}

struct Dialer {
    client: Client,
    io: Mutex<Option<DuplexStream>>,
    validity: SessionValidity,
    attempted: Arc<AtomicUsize>,
}

impl SessionDialer for Dialer {
    fn kind(&self) -> TransportKind {
        TransportKind::DirectTcp
    }

    fn dial<'a>(
        &'a self,
        target: &'a SessionTarget,
        client: &'a ClientIdentity,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Box<dyn SessionChannel>, TransportError>> {
        Box::pin(async move {
            let io = self
                .io
                .lock()
                .unwrap()
                .take()
                .ok_or(TransportError::Rejected)?;
            let bound = self
                .client
                .connect(io, target, client, &self.validity, cancel)
                .await?;
            Ok(Box::new(Probe {
                channel: bound.channel,
                proofs: bound.proofs,
                io: Mutex::new(Some(bound.io)),
                attempted: self.attempted.clone(),
                _close: bound.close,
            }) as Box<dyn SessionChannel>)
        })
    }
}

struct Probe {
    channel: ChannelBinding,
    proofs: SessionProofs,
    io: Mutex<Option<TlsStream<DuplexStream>>>,
    attempted: Arc<AtomicUsize>,
    _close: DropGuard,
}

impl SessionChannel for Probe {
    fn binding(&self) -> &ChannelBinding {
        &self.channel
    }

    fn proofs(&self) -> &SessionProofs {
        &self.proofs
    }

    fn request<'a>(
        &'a self,
        call: &'a SessionCall,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            call.check()?;
            if op != READ || payload != REQUEST || opts.max_response_bytes < REPLY.len() {
                return Err(TransportError::Rejected);
            }
            let mut io = self
                .io
                .lock()
                .unwrap()
                .take()
                .ok_or(TransportError::Rejected)?;
            self.attempted.fetch_add(payload.len(), Ordering::Relaxed);
            io.write_all(&payload).await.map_err(tls::failure)?;
            io.flush().await.map_err(tls::failure)?;
            let mut reply = [0; REPLY.len()];
            io.read_exact(&mut reply).await.map_err(tls::failure)?;
            call.check()?;
            Ok(Bytes::copy_from_slice(&reply))
        })
    }

    fn open_stream<'a>(
        &'a self,
        _: &'a SessionCall,
        _: OperationId,
        _: Bytes,
        _: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async { Err(TransportError::Rejected) })
    }
}
