//! The forwarder has a supplied, independently authenticated contact. It can
//! replay a bounded sequence of statements but cannot attest to their owner.

use std::sync::Arc;

use collective_host::contact::history::SignedUpdate;
use collective_runtime::{BoxFuture, CancellationToken, Clock, InstantNs, RngSource};
use collective_sim::HostContext;
use collective_transport::{
    BoxChunkStream, Bytes, ClientRole, ClientWindow, ClientWindows, ContactRoutes, ContactScope,
    ContactTimeNs, Freshness, OperationId, PeerContext, PeerHandler, ProofDirection,
    ReachabilityMode, RoutedSession, RoutingPolicy, SessionAcceptor, SessionPolicy, SessionRoute,
    TransportError, TransportRouter,
};

use super::evidence::{Channels, Notice, Statements, transport};
use super::{Error, LIMITS};

pub(super) const UPDATE: OperationId = OperationId::from_static("reconnect.update");

pub(super) fn time(clock: &dyn Clock) -> Freshness {
    Freshness::Trusted(ContactTimeNs(clock.now().0))
}

/// Keep the independent route table alive for the lifetime of its selection.
pub(super) struct Contact {
    _routes: ContactRoutes,
    pub route: SessionRoute,
}

impl Contact {
    pub fn new(
        clock: Arc<dyn Clock>,
        statements: &Arc<Statements>,
        notice: &Notice,
    ) -> Result<Self, Error> {
        let SignedUpdate::Owner { body, signature } = &notice.update else {
            return Err("expected a supplied contact".into());
        };
        let mut routes = ContactRoutes::new(
            RoutingPolicy::new([transport(body.subject.scope)]),
            LIMITS.contact,
            statements.clone(),
        );
        let now = time(&*clock);
        let _ = routes.update(&body.subject, body.clone(), signature, now)?;
        let route = routes.session_route(&body.subject, now, clock)?;
        Ok(Self {
            _routes: routes,
            route,
        })
    }
}

pub(super) struct Client {
    connector: Connector,
    windows: ClientWindows,
}

impl Client {
    pub fn new(
        ctx: &HostContext,
        clock: Arc<dyn Clock>,
        scope: ContactScope,
        channels: &Arc<Channels>,
    ) -> Result<Self, Error> {
        let connector = Connector::new(ctx, clock.clone(), scope, channels)?;
        let windows = ClientWindows::new(
            clock,
            ctx.boot_rng_source()
                .crypto_stream(&format!("reconnect/{scope:?}")),
            LIMITS.contact.max_lifetime,
            LIMITS.contact.max_lifetime,
        );
        Ok(Self { connector, windows })
    }

    pub async fn dial(
        &mut self,
        route: &SessionRoute,
        deadline: InstantNs,
    ) -> Result<RoutedSession, TransportError> {
        self.windows.reset_reader();
        let window = self.windows.reader(b"archive", route.peer());
        self.connector.open(route, &window, deadline).await
    }
}

pub(super) struct Connector {
    router: TransportRouter,
    policy: SessionPolicy,
}

impl Connector {
    pub fn new(
        ctx: &HostContext,
        clock: Arc<dyn Clock>,
        scope: ContactScope,
        channels: &Arc<Channels>,
    ) -> Result<Self, Error> {
        Self::with_reader_proof(ctx, clock, scope, channels, false)
    }

    pub(super) fn with_reader_proof(
        ctx: &HostContext,
        clock: Arc<dyn Clock>,
        scope: ContactScope,
        channels: &Arc<Channels>,
        prove_reader: bool,
    ) -> Result<Self, Error> {
        let kind = transport(scope);
        let router = TransportRouter::new(
            RoutingPolicy::new([kind]),
            ReachabilityMode::NatRestricted,
            clock,
        );
        let policy = channels.policy();
        let tickets = channels.clone();
        ctx.transport()
            .register_session_dialer(&router, kind, move |binding| {
                (prove_reader
                    || matches!(scope, ContactScope::Private(_))
                    || binding.client.role == ClientRole::Publisher)
                    .then(|| tickets.prove(ProofDirection::ClientToServer, binding))
            })?;
        Ok(Self { router, policy })
    }

    pub async fn open(
        &self,
        route: &SessionRoute,
        window: &ClientWindow,
        deadline: InstantNs,
    ) -> Result<RoutedSession, TransportError> {
        self.router
            .open_session(
                route,
                0,
                window,
                &self.policy,
                deadline,
                &CancellationToken::new(),
            )
            .await
    }
}

pub(super) struct Service {
    _contact: Contact,
    pub listener: SessionAcceptor,
}

impl Service {
    pub fn bind(
        ctx: &HostContext,
        statements: &Arc<Statements>,
        channels: &Arc<Channels>,
        owner: &Notice,
        updates: &[Arc<Notice>],
        available: InstantNs,
    ) -> Result<Self, Error> {
        Self::with_handler(ctx, statements, channels, owner, |listener| {
            Arc::new(Feed {
                listener,
                clock: ctx.clock_arc(),
                updates: updates.to_vec(),
                available,
            })
        })
    }

    pub fn with_handler(
        ctx: &HostContext,
        statements: &Arc<Statements>,
        channels: &Arc<Channels>,
        owner: &Notice,
        handler: impl FnOnce(SessionAcceptor) -> Arc<dyn PeerHandler>,
    ) -> Result<Self, Error> {
        let contact = Contact::new(ctx.clock_arc(), statements, owner)?;
        let listener = SessionAcceptor::new(contact.route.clone(), 0, channels.policy())?;
        let handler = handler(listener.clone());
        let tickets = channels.clone();
        ctx.transport()
            .register_service(listener.clone(), handler, move |binding| {
                tickets.prove(ProofDirection::ServerToClient, binding)
            })?;
        Ok(Self {
            _contact: contact,
            listener,
        })
    }
}

/// A one-byte cursor into one prearranged feed. Each reply contains a
/// continuation flag and exactly one complete signed statement.
struct Feed {
    listener: SessionAcceptor,
    clock: Arc<dyn Clock>,
    updates: Vec<Arc<Notice>>,
    available: InstantNs,
}

impl PeerHandler for Feed {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            ctx.admitted_by(&self.listener)?;
            if op != UPDATE || payload.len() != 1 {
                return Err(TransportError::Rejected);
            }
            let index = usize::from(payload[0]);
            let notice = self.updates.get(index).ok_or(TransportError::Rejected)?;
            if self.clock.now() < self.available {
                self.clock.sleep_until(self.available).await;
            }
            let mut reply = vec![u8::from(index + 1 < self.updates.len())];
            reply.extend(&notice.frame);
            Ok(reply.into())
        })
    }

    fn handle_stream<'a>(
        &'a self,
        _: &'a PeerContext,
        _: OperationId,
        _: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async { Err(TransportError::Rejected) })
    }
}
