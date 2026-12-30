//! Pin the live descriptor independently of the contact offered to the
//! router. Only the R1 example supplies a different, restricted TCP opener.

use std::collections::BTreeMap;
use std::io;
use std::net::Ipv4Addr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};

use collective_http::{LoopbackTcpDialer, LoopbackTcpListener};
use collective_runtime::{
    BoxFuture, CancellationToken, Clock, ManualClock, OwnedSemaphorePermit, Semaphore,
};
use collective_transport::{
    AsyncRead, AsyncWrite, BoxAsyncStream, ClientIdentity, ClientWindow, ClientWindows,
    ContactBody, ContactEndpoint, ContactPurpose, ContactScope, ContactTimeNs, EndpointDescriptor,
    PeerId, ScopedPeer, ServingRole, SessionStream, SessionTarget, SessionValidity, StreamDialer,
    StreamListener, TransportError, TransportKind, box_async_stream,
};
use rcgen::CertificateParams;
use tokio_util::compat::{Compat, FuturesAsyncReadCompatExt, TokioAsyncReadCompatExt};

use super::binding::{Client, Identities};
use super::conformance::{Counts, Evidence};
use super::fixture::{Credential, LIFETIME, Sign, credential, expect_closed, windows};
use super::tls;

/// A move keeps the scoped name, signing key and browsing window, not the
/// listener, certificate, trust root or HTTP reservation.
pub struct Branch {
    clock: Arc<ManualClock>,
    pub windows: ClientWindows,
    reader: ClientWindow,
    name: ScopedPeer,
    serving: Credential,
    sign: Sign,
    caller: Option<Credential>,
    caller_sign: Option<Sign>,
}

impl Branch {
    pub fn new(
        clock: &Arc<ManualClock>,
        name: &'static [u8],
        collection: &[u8],
        named: bool,
    ) -> Self {
        let name = ScopedPeer {
            scope: ContactScope::PublicDirect,
            role: ServingRole::Server,
            peer_id: PeerId::from_static(name),
        };
        let mut windows = windows(clock.clone());
        let reader = windows.reader(collection, &name);
        let until = clock.now().saturating_add(LIFETIME);
        let (serving, sign) = credential(until);
        let (caller, caller_sign) = named.then(|| credential(until)).unzip();
        Self {
            clock: clock.clone(),
            windows,
            reader,
            name,
            serving,
            sign,
            caller,
            caller_sign,
        }
    }

    pub async fn bind(&self) -> Endpoint {
        let tcp = LoopbackTcpListener::bind(Ipv4Addr::LOCALHOST.into())
            .await
            .unwrap();
        let descriptor = tcp.local_endpoints().pop().unwrap();
        let leaf = CertificateParams::new(vec![tls::SERVICE.to_owned()]).unwrap();
        let (config, tls) = tls::issue(self.clock.clone(), descriptor.clone(), leaf);
        let mut serving = self.serving.clone();
        serving.permission.until = serving.permission.until.min(tls.valid_until);
        Endpoint {
            tcp,
            tls,
            evidence: Evidence::default(),
            socket: Arc::new(Semaphore::new(1)),
            reader: self.reader.clone(),
            sign: self.sign.clone(),
            client: Client {
                tls: Arc::new(config),
                identities: Arc::new(Identities {
                    server: self.name.clone(),
                    descriptor,
                    serving,
                    client: self.reader.identity().clone(),
                    caller: self.caller.clone(),
                }),
                sign: self.caller_sign.clone(),
            },
        }
    }
}

pub struct Endpoint {
    tcp: LoopbackTcpListener,
    pub tls: tls::Server,
    pub evidence: Evidence,
    pub socket: Arc<Semaphore>,
    pub reader: ClientWindow,
    pub sign: Sign,
    pub client: Client,
}

impl Endpoint {
    pub fn contact(&self, revision: u64) -> ContactBody {
        ContactBody {
            purpose: ContactPurpose::Contact,
            subject: self.client.identities.server.clone(),
            verification_key: self.client.identities.serving.public.clone(),
            revision,
            issued_at: ContactTimeNs(0),
            expires_at: ContactTimeNs(LIFETIME.as_nanos()),
            endpoints: vec![self.tls.endpoint.clone()],
        }
    }

    pub async fn accept(
        &self,
        stop: CancellationToken,
    ) -> Result<Compat<BoxAsyncStream>, TransportError> {
        let stream = self
            .tcp
            .accept(stop)
            .await?
            .ok_or(TransportError::Unreachable)?;
        self.evidence.counts.lock().unwrap().accepts += 1;
        assert!(stream.peer_id().is_none());
        assert!(self.tcp.local_endpoints() == [self.tls.endpoint.descriptor.clone()]);
        Ok(stream.into_stream().compat())
    }

    /// Stop between the full TLS handshake and the server proof. Only the
    /// dialer can end this wait, and it must not send even a caller proof.
    pub async fn withhold_proof<T>(&self, after_tls: impl FnOnce() -> T) -> T {
        let tcp = self.accept(CancellationToken::new()).await.unwrap();
        let (mut io, _) = self.tls.accept(tcp).await.unwrap();
        let result = after_tls();
        expect_closed(&mut io).await;
        result
    }
}

#[derive(Clone)]
struct Selection {
    client: Client,
    validity: SessionValidity,
    evidence: Evidence,
    socket: Arc<Semaphore>,
}

pub struct Dialer {
    allowed: Mutex<BTreeMap<EndpointDescriptor, Selection>>,
    tcp: Box<dyn OpenTcp>,
}

pub(super) trait OpenTcp: Send + Sync {
    fn open<'a>(
        &'a self,
        endpoint: &'a ContactEndpoint,
        cancel: CancellationToken,
        evidence: &'a Evidence,
    ) -> BoxFuture<'a, Result<BoxAsyncStream, TransportError>>;
}

impl OpenTcp for LoopbackTcpDialer {
    fn open<'a>(
        &'a self,
        endpoint: &'a ContactEndpoint,
        cancel: CancellationToken,
        evidence: &'a Evidence,
    ) -> BoxFuture<'a, Result<BoxAsyncStream, TransportError>> {
        evidence.counts.lock().unwrap().dials += 1;
        self.dial(&endpoint.descriptor, cancel)
    }
}

impl Default for Dialer {
    fn default() -> Self {
        Self::with_tcp(LoopbackTcpDialer)
    }
}

impl Dialer {
    pub(super) fn with_tcp(tcp: impl OpenTcp + 'static) -> Self {
        Self {
            allowed: Mutex::default(),
            tcp: Box::new(tcp),
        }
    }

    pub fn select(&self, site: &Endpoint, validity: &SessionValidity) {
        self.select_client(
            site.client.clone(),
            validity.clone(),
            site.evidence.clone(),
            site.socket.clone(),
        );
    }

    pub fn select_client(
        &self,
        client: Client,
        validity: SessionValidity,
        evidence: Evidence,
        socket: Arc<Semaphore>,
    ) {
        self.allowed.lock().unwrap().insert(
            client.identities.descriptor.clone(),
            Selection {
                client,
                validity,
                evidence,
                socket,
            },
        );
    }

    pub fn assert_idle(&self) {
        for selection in self.allowed.lock().unwrap().values() {
            assert_eq!(selection.socket.available_permits(), 1);
            assert_eq!(
                *selection.evidence.counts.lock().unwrap(),
                Counts::default()
            );
        }
    }
}

impl StreamDialer for Dialer {
    fn kind(&self) -> TransportKind {
        TransportKind::DirectTcp
    }

    fn dial<'a>(
        &'a self,
        _: &'a EndpointDescriptor,
        _: CancellationToken,
    ) -> BoxFuture<'a, Result<BoxAsyncStream, TransportError>> {
        panic!("address-only fallback")
    }

    fn dial_session<'a>(
        &'a self,
        target: &'a SessionTarget,
        identity: &'a ClientIdentity,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<SessionStream, TransportError>> {
        Box::pin(async move {
            let selected = self
                .allowed
                .lock()
                .unwrap()
                .get(&target.endpoint.descriptor)
                .cloned()
                .ok_or(TransportError::Rejected)?;
            selected.client.check(target, identity)?;
            selected.validity.check()?;
            // An observer, not a queue: a second socket before the pool has
            // dropped the first is a test failure, not a wait or a retry.
            let socket = selected
                .socket
                .try_acquire_owned()
                .map_err(|_| TransportError::Rejected)?;
            let tcp = self
                .tcp
                .open(&target.endpoint, cancel.clone(), &selected.evidence)
                .await?;
            selected.evidence.counts.lock().unwrap().connected += 1;
            let bound = selected
                .client
                .connect(tcp.compat(), target, identity, &selected.validity, cancel)
                .await?;
            // The HTTP channel now owns disconnect notification. A local
            // close after a complete reply retires it via SessionCall; a
            // stream drop guard here would cancel that final result early.
            let _ = bound.close.disarm();
            Ok(SessionStream {
                stream: box_async_stream(Measured {
                    io: box_async_stream(bound.io.compat()),
                    evidence: selected.evidence,
                    _socket: socket,
                }),
                binding: bound.channel,
                proofs: bound.proofs,
            })
        })
    }
}

// Count HTTP, including headers, above TLS and below the real pool. Even a
// blocked or failed first write is an attempt, not a clean rejection.
struct Measured {
    io: BoxAsyncStream,
    evidence: Evidence,
    _socket: OwnedSemaphorePermit,
}

impl AsyncRead for Measured {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let n = ready!(self.io.as_mut().poll_read(cx, buf))?;
        self.evidence.counts.lock().unwrap().reply_bytes += n;
        Poll::Ready(Ok(n))
    }
}

impl AsyncWrite for Measured {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.evidence.counts.lock().unwrap().write_attempts += 1;
        let n = ready!(self.io.as_mut().poll_write(cx, buf))?;
        self.evidence.counts.lock().unwrap().request_bytes += n;
        Poll::Ready(Ok(n))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io.as_mut().poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io.as_mut().poll_close(cx)
    }
}
