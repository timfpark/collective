//! One named reader, one authenticated TCP connection, one fixed HTTP call.

use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant, UNIX_EPOCH};

use collective_http::{HttpPeerTransport, LoopbackTcpListener, serve_connection};
use collective_runtime::{Clock, DurationNs, Semaphore, TaskGroup};
use collective_tokio::{TokioClock, TokioTaskSpawner};
use collective_transport::{
    AsyncRead, AsyncWrite, BoxAsyncStream, ClientIdentity, ClientRole, ClientWindow, ClientWindows,
    ContactBody, ContactEndpoint, ContactPurpose, ContactRoutes, ContactScope, ContactTimeNs,
    Freshness, PeerId, Permission, ReachabilityMode, RoutingPolicy, ScopedPeer, ServingRole,
    SessionAcceptor, SessionPolicy, SessionRoute, StreamListener, TransportError, TransportRouter,
    box_async_stream,
};
use rcgen::CertificateParams;
use tokio::runtime::Handle;
use tokio::time::timeout;
use tokio_rustls::rustls::time_provider::DefaultTimeProvider;
use tokio_util::compat::FuturesAsyncReadCompatExt;

use super::binding::{Client, Identities, Server};
use super::conformance::{self, Evidence, PublicRead};
use super::edge::Dialer;
use super::fixture::{self, Credential, OPEN, REPLY, Sign};
use super::preflight::{Fingerprint, Offer, Permit, Ready, now, publish, read, wait_for};
use super::{Result, Role, tls};
use TransportError::{Rejected, TimedOut};

#[cfg(test)]
mod tests;

fn peer(offer: &Offer) -> ScopedPeer {
    ScopedPeer {
        scope: ContactScope::PublicDirect,
        role: ServingRole::Server,
        peer_id: PeerId::new(offer.name.to_vec()),
    }
}

struct Selection {
    identities: Arc<Identities>,
    route: SessionRoute,
    _contacts: ContactRoutes,
}

struct Prepared {
    own: Offer,
    sign: Sign,
    reader: Option<(ClientWindows, ClientWindow)>,
}

pub(super) struct Run {
    role: Role,
    clock: Arc<TokioClock>,
    tasks: TaskGroup,
    listener: Option<Weak<LoopbackTcpListener>>,
    socket: Arc<Semaphore>,
    slots: Semaphore,
    evidence: Evidence,
    authenticated: Option<Duration>,
}

impl Run {
    pub fn new(role: Role) -> Self {
        Self {
            role,
            clock: Arc::new(TokioClock::new()),
            tasks: TaskGroup::new(Arc::new(TokioTaskSpawner::new(Handle::current()))),
            listener: None,
            socket: Arc::new(Semaphore::new(1)),
            slots: Semaphore::new(1),
            evidence: Evidence::default(),
            authenticated: None,
        }
    }

    fn prepare(&self, dir: &Path, build: Fingerprint) -> Result<Prepared> {
        let (credential, sign) =
            fixture::credential(self.clock.now().saturating_add(fixture::LIFETIME));
        let reader = match self.role {
            Role::Responder => None,
            Role::Reader => {
                let server: Offer = read(dir, "responder")?;
                let mut windows = fixture::windows(self.clock.clone());
                let window = windows.reader(b"r1", &peer(&server));
                Some((windows, window))
            }
        };
        let name = match &reader {
            Some((_, window)) => window
                .identity()
                .peer_id
                .as_bytes()
                .try_into()
                .map_err(|_| Rejected)?,
            None => Offer::server_name(&credential.public),
        };
        let own = Offer {
            role: self.role,
            build,
            name,
            key: credential
                .public
                .as_ref()
                .try_into()
                .map_err(|_| Rejected)?,
        };
        publish(dir, self.role.name(), &own)?;
        Ok(Prepared { own, sign, reader })
    }

    pub async fn participate(&mut self, dir: &Path, build: Fingerprint) -> Result<()> {
        if self.role == Role::Reader {
            wait_for(dir, "responder").await?;
        }
        let prepared = self.prepare(dir, build)?;
        println!("role={} prepared; waiting offline", self.role.name());
        wait_for(dir, "start").await?;
        self.exchange(dir, prepared).await
    }

    async fn exchange(&mut self, dir: &Path, prepared: Prepared) -> Result<()> {
        let Prepared { own, sign, reader } = prepared;
        let permit = Permit::released(dir, &own)?;
        timeout(permit.remaining()?, async {
            match reader {
                Some((_owner, window)) => self.request(dir, &permit, sign, &window).await,
                None => self.respond(dir, &permit, sign).await,
            }
        })
        .await
        .map_err(|_| TimedOut)?
    }

    fn select(&self, permit: &Permit, endpoint: ContactEndpoint) -> Result<Selection> {
        let server = peer(&permit.responder);
        let body = ContactBody {
            purpose: ContactPurpose::Contact,
            subject: server.clone(),
            verification_key: permit.responder.key.to_vec().into(),
            revision: 1,
            issued_at: ContactTimeNs(DurationNs::from_secs(permit.start).as_nanos()),
            expires_at: ContactTimeNs(DurationNs::from_secs(permit.end).as_nanos()),
            endpoints: vec![endpoint.clone()],
        };
        let mut contacts = fixture::contacts(vec![body.clone()]);
        let time = Freshness::Trusted(ContactTimeNs(
            now()?.as_nanos().try_into().map_err(|_| Rejected)?,
        ));
        let _ = contacts
            .update(&server, body, b"fixture", time)
            .map_err(|_| Rejected)?;
        let route = contacts
            .session_route(&server, time, self.clock.clone())
            .map_err(|_| Rejected)?;
        let credential = |offer: &Offer| Credential {
            public: offer.key.to_vec().into(),
            permission: Permission {
                until: route.validity().deadline(),
                revoked: self.tasks.cancellation_token(),
            },
        };
        let identities = Arc::new(Identities {
            server,
            descriptor: endpoint.descriptor,
            serving: credential(&permit.responder),
            client: ClientIdentity {
                role: ClientRole::Reader,
                peer_id: PeerId::new(permit.reader.name.to_vec()),
            },
            caller: Some(credential(&permit.reader)),
        });
        Ok(Selection {
            identities,
            route,
            _contacts: contacts,
        })
    }

    async fn request(
        &mut self,
        dir: &Path,
        permit: &Permit,
        sign: Sign,
        window: &ClientWindow,
    ) -> Result<()> {
        wait_for(dir, "ready").await?;
        let ready: Ready = read(dir, "ready")?;
        if Permit::released(dir, &permit.reader)? != *permit {
            return Err(Rejected);
        }
        let selected = self.select(permit, ready.endpoint(permit)?)?;
        let config = tls::client(Arc::new(DefaultTimeProvider), ready.root.into())?;
        let dialer = Dialer::default();
        dialer.select_client(
            Client {
                tls: Arc::new(config),
                identities: selected.identities.clone(),
                sign: Some(sign),
            },
            selected.route.validity().clone(),
            self.evidence.clone(),
            self.socket.clone(),
        );
        let router = TransportRouter::new(
            RoutingPolicy::direct_only(),
            ReachabilityMode::NatRestricted,
            self.clock.clone(),
        );
        let http = Arc::new(HttpPeerTransport::new(dialer, self.clock.clone(), 1, 1));
        http.register_session_dialer(&router, self.tasks.handle())
            .map_err(|_| Rejected)?;
        permit.remaining()?;
        let start = Instant::now();
        let session = router
            .open_session(
                &selected.route,
                0,
                window,
                &SessionPolicy::new(selected.identities),
                self.clock.now().saturating_add(OPEN),
                &self.tasks.cancellation_token(),
            )
            .await?;
        if !session.verified().uses(&selected.route)
            || session.verified().caller() != Some(&window.identity().peer_id)
        {
            return Err(Rejected);
        }
        self.authenticated = Some(start.elapsed());
        permit.remaining()?;
        if conformance::read(&session).await? != REPLY {
            return Err(TransportError::MalformedResponse);
        }
        Ok(())
    }

    async fn respond(&mut self, dir: &Path, permit: &Permit, sign: Sign) -> Result<()> {
        let until = self
            .clock
            .now()
            .saturating_add(DurationNs::saturating_from_std(permit.remaining()?));
        let tcp = Arc::new(LoopbackTcpListener::bind(Ipv4Addr::LOCALHOST.into()).await?);
        self.listener = Some(Arc::downgrade(&tcp));
        let SocketAddr::V4(address) = tcp.local_addr() else {
            return Err(Rejected);
        };
        let descriptor = tcp.local_endpoints().pop().ok_or(Rejected)?;
        let mut leaf =
            CertificateParams::new(vec![tls::SERVICE.to_owned()]).map_err(|_| Rejected)?;
        leaf.not_before = (UNIX_EPOCH + Duration::from_secs(permit.start)).into();
        leaf.not_after = (UNIX_EPOCH + Duration::from_secs(permit.end)).into();
        let (root, tls) =
            tls::issue_server(Arc::new(DefaultTimeProvider), descriptor, leaf, until)?;
        let ready = Ready::new(
            address,
            root.to_vec(),
            tls.endpoint.adapter_id.as_ref().ok_or(Rejected)?.to_vec(),
            permit,
            &sign,
        )?;
        let selected = self.select(permit, ready.endpoint(permit)?)?;
        let listener = SessionAcceptor::new(
            selected.route.clone(),
            0,
            SessionPolicy::new(selected.identities.clone()),
        )?;
        let server = Server {
            tls,
            listener: listener.clone(),
            identities: selected.identities,
            sign,
        };
        publish(dir, "ready", &ready)?;
        let cancel = self.tasks.cancellation_token();
        let stream = listener
            .validity()
            .guard(tcp.accept(cancel.clone()))
            .await?
            .ok_or(Rejected)?;
        drop(tcp);
        let start = Instant::now();
        let _socket = self
            .socket
            .clone()
            .try_acquire_owned()
            .map_err(|_| Rejected)?;
        self.evidence.counts.lock().unwrap().accepts += 1;
        let incoming = server
            .accept_with(
                stream.into_stream().compat(),
                self.clock.as_ref(),
                self.clock.now().saturating_add(OPEN).min(until),
                cancel.clone(),
                |io| {
                    box_async_stream(OneReply {
                        io,
                        evidence: self.evidence.clone(),
                        closed: false,
                    })
                },
            )
            .await?;
        let caller = &server.identities.client.peer_id;
        if incoming.accepted.peer_id() != Some(caller) {
            return Err(Rejected);
        }
        self.authenticated = Some(start.elapsed());
        permit.remaining()?;
        let handler = PublicRead {
            listener,
            caller: Some(caller.clone()),
            evidence: self.evidence.clone(),
        };
        timeout(
            Duration::from_nanos(OPEN.as_nanos()),
            serve_connection(
                incoming.accepted,
                &handler,
                self.clock.as_ref(),
                &self.slots,
                &cancel,
            ),
        )
        .await
        .map_err(|_| TimedOut)??;
        if self.evidence.counts.lock().unwrap().dispatches != 1 {
            return Err(Rejected);
        }
        Ok(())
    }

    pub fn finish(&self, result: Result<()>) -> Result<()> {
        self.tasks.shutdown();
        let listener = self.listener.as_ref().and_then(Weak::upgrade).is_none();
        let connection = self.socket.available_permits() == 1;
        let permits = self.slots.available_permits() == 1 && self.tasks.active_tasks() == 0;
        let counts = self.evidence.counts.lock().unwrap();
        let result = if listener && connection && permits {
            result
        } else {
            Err(Rejected)
        };
        let auth = self
            .authenticated
            .map_or_else(|| "none".into(), |d| d.as_micros().to_string());
        let destination = if counts.dials == 0 {
            "none"
        } else {
            "responder"
        };
        println!(
            "role={} destination={destination} dials={} accepts={} listeners={} connected={} auth_us={auth} \
             request_bytes={} reply_bytes={} write_attempts={} verified={} cancelled={} timeout={} \
             retries={} listener_released={listener} connection_released={connection} permits_released={permits}",
            self.role.name(),
            counts.dials,
            counts.accepts,
            usize::from(self.listener.is_some()),
            counts.connected + counts.accepts,
            counts.request_bytes,
            counts.reply_bytes,
            counts.write_attempts,
            result.is_ok(),
            result == Err(TransportError::Cancelled),
            result == Err(TimedOut),
            counts.dials.saturating_sub(1),
        );
        result
    }
}

/// The HTTP server normally supports keep-alive. Its first response flush
/// closes this test stream instead; don't dispatch a second request.
struct OneReply {
    io: BoxAsyncStream,
    evidence: Evidence,
    closed: bool,
}

impl AsyncRead for OneReply {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        if self.closed {
            return Poll::Ready(Ok(0));
        }
        let n = ready!(self.io.as_mut().poll_read(cx, buf))?;
        self.evidence.counts.lock().unwrap().request_bytes += n;
        Poll::Ready(Ok(n))
    }
}

impl AsyncWrite for OneReply {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.evidence.counts.lock().unwrap().write_attempts += 1;
        let n = ready!(self.io.as_mut().poll_write(cx, buf))?;
        self.evidence.counts.lock().unwrap().reply_bytes += n;
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_close(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if !self.closed {
            ready!(self.io.as_mut().poll_close(cx))?;
            self.closed = true;
        }
        Poll::Ready(Ok(()))
    }
}
