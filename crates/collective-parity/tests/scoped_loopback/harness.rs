//! One router and HTTP pool shared across all the selected public contacts.

use std::sync::Arc;

use collective_http::{HttpPeerTransport, serve_connection};
use collective_runtime::{CancellationToken, Clock, ManualClock, Semaphore, TaskGroup, TaskHandle};
use collective_tokio::TokioTaskSpawner;
use collective_transport::{
    ClientWindow, ContactBody, ContactRoutes, ContactTimeNs, ContactUpdate, Freshness,
    ReachabilityMode, RoutedSession, RoutingPolicy, SessionAcceptor, SessionPolicy, SessionRoute,
    TransportError, TransportRouter,
};
use tokio::runtime::Handle;

use super::binding::{Incoming, Server};
use super::conformance::{PublicRead, read, succeeds};
use super::edge::{Dialer, Endpoint};
use super::fixture::OPEN;
use TransportError::Cancelled;

const SLOTS: usize = 2;

pub struct Harness {
    pub clock: Arc<ManualClock>,
    dialer: Arc<Dialer>,
    router: TransportRouter,
    tasks: TaskGroup,
    slots: Arc<Semaphore>,
}

pub struct Path<'a> {
    pub site: &'a Endpoint,
    pub route: SessionRoute,
    pub listener: SessionAcceptor,
}

impl Harness {
    pub fn new() -> Self {
        let clock = Arc::new(ManualClock::new());
        let router = TransportRouter::new(
            RoutingPolicy::direct_only(),
            ReachabilityMode::NatRestricted,
            clock.clone(),
        );
        let tasks = TaskGroup::new(Arc::new(TokioTaskSpawner::new(Handle::current())));
        let dialer = Arc::new(Dialer::default());
        let http = Arc::new(HttpPeerTransport::new(
            dialer.clone(),
            clock.clone(),
            SLOTS,
            1,
        ));
        http.register_session_dialer(&router, tasks.handle())
            .unwrap();
        Self {
            clock,
            dialer,
            router,
            tasks,
            slots: Arc::new(Semaphore::new(SLOTS)),
        }
    }

    pub fn now(&self) -> Freshness {
        Freshness::Trusted(ContactTimeNs(self.clock.now().as_nanos()))
    }

    pub fn install<'a>(
        &self,
        contacts: &mut ContactRoutes,
        site: &'a Endpoint,
        body: &ContactBody,
    ) -> Path<'a> {
        let peer = &site.client.identities.server;
        let old = contacts.record(peer).map(|r| r.accepted.clone());
        assert_eq!(
            contacts.update(peer, body.clone(), b"fixture", self.now()),
            Ok(ContactUpdate::Installed { invalidated: old }),
        );
        let route = contacts
            .session_route(peer, self.now(), self.clock.clone())
            .unwrap();
        let listener = SessionAcceptor::new(
            route.clone(),
            0,
            SessionPolicy::new(site.client.identities.clone()),
        )
        .unwrap();
        self.dialer.select(site, route.validity());
        Path {
            site,
            route,
            listener,
        }
    }

    pub async fn open(
        &self,
        path: &Path<'_>,
        window: &ClientWindow,
    ) -> Result<RoutedSession, TransportError> {
        self.router
            .open_session(
                &path.route,
                0,
                window,
                &SessionPolicy::new(path.site.client.identities.clone()),
                self.clock.now().saturating_add(OPEN),
                &self.tasks.cancellation_token(),
            )
            .await
    }

    async fn accept(&self, path: &Path<'_>) -> Result<Incoming, TransportError> {
        let _permit = self.slots.try_acquire().unwrap();
        let stop = self.tasks.cancellation_token();
        let server = Server {
            tls: path.site.tls.clone(),
            listener: path.listener.clone(),
            identities: path.site.client.identities.clone(),
            sign: path.site.sign.clone(),
        };
        let deadline = self.clock.now().saturating_add(OPEN);
        let tcp = path
            .listener
            .validity()
            .guard(path.site.accept(stop.clone()))
            .await?;
        server
            .accept(tcp, self.clock.as_ref(), deadline, stop)
            .await
    }

    /// Both sides try the ordinary exchange even in a negative case. A bad
    /// proof must fail both opens, not just prevent delivery of a reply.
    pub async fn exchange(
        &self,
        path: &Path<'_>,
    ) -> Result<Live, (TransportError, TransportError)> {
        let caller = path
            .site
            .client
            .sign
            .as_ref()
            .map(|_| path.site.reader.identity().peer_id.clone());
        let client = async {
            let session = self.open(path, &path.site.reader).await?;
            assert!(session.verified().uses(&path.route));
            assert!(session.verified().caller() == caller.as_ref());
            succeeds(&session).await;
            Ok(session)
        };
        let stop = self.tasks.cancellation_token().child_token();
        let server = async {
            let incoming = self.accept(path).await?;
            assert!(incoming.accepted.peer_id() == caller.as_ref());
            let handler = PublicRead {
                listener: path.listener.clone(),
                caller: caller.clone(),
                evidence: path.site.evidence.clone(),
            };
            let clock = self.clock.clone();
            let slots = self.slots.clone();
            let shutdown = stop.clone();
            Ok(self
                .tasks
                .spawn(async move {
                    // Keep the channel's disconnect guard through the last response.
                    let incoming = incoming;
                    serve_connection(
                        incoming.accepted,
                        &handler,
                        clock.as_ref(),
                        &slots,
                        &shutdown,
                    )
                    .await
                })
                .unwrap())
        };
        match tokio::join!(client, server) {
            (Ok(session), Ok(serving)) => Ok(Live {
                session,
                serving,
                stop,
                socket: path.site.socket.clone(),
            }),
            (Err(client), Err(server)) => Err((client, server)),
            _ => panic!("only one end authenticated"),
        }
    }

    pub async fn finish(self) {
        self.tasks.wait_idle().await;
        assert_eq!(self.tasks.active_tasks(), 0);
        assert_eq!(self.slots.available_permits(), SLOTS);
        assert_eq!(self.clock.pending_timers(), 0);
        self.dialer.assert_idle();
        self.tasks.shutdown();
    }
}

pub struct Live {
    pub session: RoutedSession,
    serving: TaskHandle<Result<(), TransportError>>,
    stop: CancellationToken,
    socket: Arc<Semaphore>,
}

impl Live {
    /// Require the pool to drop the socket while the stale handle is still
    /// held. Neither a later checkout nor pool pressure should be necessary.
    pub async fn retired(self) -> RoutedSession {
        drop(self.socket.acquire().await.unwrap());
        assert_eq!(self.serving.await.unwrap(), Err(Cancelled));
        assert_eq!(read(&self.session).await.err(), Some(Cancelled));
        self.session
    }

    pub async fn close(self) {
        self.stop.cancel();
        drop(self.session);
        drop(self.socket.acquire().await.unwrap());
        assert_eq!(self.serving.await.unwrap(), Err(Cancelled));
    }
}
