//! One named reader, one authenticated TCP connection, one fixed HTTP call.

use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::ops::Range;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, ready};
use std::time::{Duration, UNIX_EPOCH};

use collective_http::{HttpPeerTransport, LoopbackTcpListener, serve_connection};
use collective_runtime::{Clock, DurationNs, InstantNs, Semaphore, TaskGroup};
use collective_tokio::{TokioClock, TokioTaskSpawner};
use collective_transport::{
    AsyncRead, AsyncWrite, BoxAsyncStream, ClientIdentity, ClientRole, ClientWindow, ClientWindows,
    ContactBody, ContactEndpoint, ContactPurpose, ContactRoutes, ContactScope, ContactTimeNs,
    EndpointDescriptor, Freshness, PeerId, Permission, ReachabilityMode, RoutingPolicy, ScopedPeer,
    ServingRole, SessionAcceptor, SessionPolicy, SessionRoute, StreamListener, TransportError,
    TransportRouter, box_async_stream,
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

pub(super) mod lan;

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
    listener: Option<Weak<dyn Send + Sync>>,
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
        let server = match self.role {
            Role::Reader => Some(read(dir, "responder")?),
            Role::Responder => None,
        };
        let prepared = self.identity(build, server.as_ref(), fixture::LIFETIME)?;
        publish(dir, self.role.name(), &prepared.own)?;
        Ok(prepared)
    }

    fn identity(
        &self,
        build: Fingerprint,
        server: Option<&Offer>,
        lifetime: DurationNs,
    ) -> Result<Prepared> {
        let (credential, sign) = fixture::credential(self.clock.now().saturating_add(lifetime));
        let reader = match self.role {
            Role::Responder => None,
            Role::Reader => {
                let mut windows = fixture::windows_for(self.clock.clone(), lifetime);
                let window = windows.reader(b"r1", &peer(server.ok_or(Rejected)?));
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

    fn select(
        &self,
        responder: &Offer,
        reader: &Offer,
        period: Range<u64>,
        endpoint: ContactEndpoint,
        approval: Option<Fingerprint>,
    ) -> Result<Selection> {
        let server = peer(responder);
        let body = ContactBody {
            purpose: ContactPurpose::Contact,
            subject: server.clone(),
            verification_key: responder.key.to_vec().into(),
            revision: 1,
            issued_at: ContactTimeNs(DurationNs::from_secs(period.start).as_nanos()),
            expires_at: ContactTimeNs(DurationNs::from_secs(period.end).as_nanos()),
            endpoints: vec![endpoint.clone()],
        };
        let mut contacts = match approval {
            Some(pin) => fixture::contacts_by_id(vec![(body.clone(), pin.to_vec().into())]),
            None => fixture::contacts(vec![body.clone()]),
        };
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
            serving: credential(responder),
            client: ClientIdentity {
                role: ClientRole::Reader,
                peer_id: PeerId::new(reader.name.to_vec()),
            },
            caller: Some(credential(reader)),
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
        let selected = self.select(
            &permit.responder,
            &permit.reader,
            permit.start..permit.end,
            ready.endpoint(permit)?,
            None,
        )?;
        self.call(
            selected,
            ready.root,
            sign,
            window,
            Dialer::default(),
            || permit.remaining().map(drop),
        )
        .await
    }

    async fn call(
        &mut self,
        selected: Selection,
        root: Vec<u8>,
        sign: Sign,
        window: &ClientWindow,
        dialer: Dialer,
        check: impl Fn() -> Result<()>,
    ) -> Result<()> {
        let config = tls::client(Arc::new(DefaultTimeProvider), root.into())?;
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
        check()?;
        let start = self.clock.now();
        let session = router
            .open_session(
                &selected.route,
                0,
                window,
                &SessionPolicy::new(selected.identities),
                start.saturating_add(OPEN),
                &self.tasks.cancellation_token(),
            )
            .await?;
        if !session.verified().uses(&selected.route)
            || session.verified().caller() != Some(&window.identity().peer_id)
        {
            return Err(Rejected);
        }
        self.authenticated = Some(self.clock.now().saturating_duration_since(start).to_std());
        check()?;
        if conformance::read(&session).await? != REPLY {
            return Err(TransportError::MalformedResponse);
        }
        Ok(())
    }

    fn issue(
        &self,
        descriptor: EndpointDescriptor,
        period: Range<u64>,
    ) -> Result<(Vec<u8>, tls::Server)> {
        let remaining = Duration::from_secs(period.end)
            .checked_sub(now()?)
            .ok_or(Rejected)?;
        let until = self
            .clock
            .now()
            .saturating_add(DurationNs::saturating_from_std(remaining));
        let mut leaf =
            CertificateParams::new(vec![tls::SERVICE.to_owned()]).map_err(|_| Rejected)?;
        leaf.not_before = (UNIX_EPOCH + Duration::from_secs(period.start)).into();
        leaf.not_after = (UNIX_EPOCH + Duration::from_secs(period.end)).into();
        let (root, tls) =
            tls::issue_server(Arc::new(DefaultTimeProvider), descriptor, leaf, until)?;
        Ok((root.to_vec(), tls))
    }

    fn track_listener<T: Send + Sync + 'static>(&mut self, listener: &Arc<T>) {
        let weak = Arc::downgrade(listener);
        self.listener = Some(weak);
    }

    async fn respond(&mut self, dir: &Path, permit: &Permit, sign: Sign) -> Result<()> {
        permit.remaining()?;
        let tcp = Arc::new(LoopbackTcpListener::bind(Ipv4Addr::LOCALHOST.into()).await?);
        self.track_listener(&tcp);
        let SocketAddr::V4(address) = tcp.local_addr() else {
            return Err(Rejected);
        };
        let descriptor = tcp.local_endpoints().pop().ok_or(Rejected)?;
        let (root, tls) = self.issue(descriptor, permit.start..permit.end)?;
        let ready = Ready::new(
            address,
            root,
            tls.endpoint.adapter_id.as_ref().ok_or(Rejected)?.to_vec(),
            permit,
            &sign,
        )?;
        let selected = self.select(
            &permit.responder,
            &permit.reader,
            permit.start..permit.end,
            ready.endpoint(permit)?,
            None,
        )?;
        let server = selected.server(tls, sign)?;
        publish(dir, "ready", &ready)?;
        let stream = server
            .listener
            .validity()
            .guard(tcp.accept(self.tasks.cancellation_token()))
            .await?
            .ok_or(Rejected)?;
        let start = self.clock.now();
        drop(tcp);
        self.evidence.counts.lock().unwrap().accepts += 1;
        self.serve(server, stream.into_stream(), start, || {
            permit.remaining().map(drop)
        })
        .await
    }

    async fn serve(
        &mut self,
        server: Server,
        stream: BoxAsyncStream,
        start: InstantNs,
        check: impl Fn() -> Result<()>,
    ) -> Result<()> {
        let cancel = self.tasks.cancellation_token();
        let _socket = self
            .socket
            .clone()
            .try_acquire_owned()
            .map_err(|_| Rejected)?;
        check()?;
        let incoming = server
            .accept_with(
                stream.compat(),
                self.clock.as_ref(),
                start.saturating_add(OPEN).min(server.tls.valid_until),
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
        self.authenticated = Some(self.clock.now().saturating_duration_since(start).to_std());
        check()?;
        let handler = PublicRead {
            listener: server.listener,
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
             request_bytes={} reply_bytes={} write_attempts={} dispatches={} verified={} cancelled={} timeout={} \
             retries={} listener_released={listener} connection_released={connection} permits_released={permits}",
            self.role.name(),
            counts.dials,
            counts.accepts,
            usize::from(self.listener.is_some()),
            counts.connected + counts.accepts,
            counts.request_bytes,
            counts.reply_bytes,
            counts.write_attempts,
            counts.dispatches,
            result.is_ok(),
            result == Err(TransportError::Cancelled),
            result == Err(TimedOut),
            counts.dials.saturating_sub(1),
        );
        result
    }
}

impl Selection {
    fn server(&self, tls: tls::Server, sign: Sign) -> Result<Server> {
        let listener = SessionAcceptor::new(
            self.route.clone(),
            0,
            SessionPolicy::new(self.identities.clone()),
        )?;
        Ok(Server {
            tls,
            listener,
            identities: self.identities.clone(),
            sign,
        })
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
