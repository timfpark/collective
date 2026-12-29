//! Opt-in ADR 0021 adapter. Addresses select a listener, never a principal.
//! The router and acceptor independently verify the same physical exchange.

mod observation;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, OnceLock};

use collective_runtime::{
    BoxFuture, CancellationToken, ChaCha20Rng, DeterministicRngExt, TaskSpawner, select_biased,
};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, ChannelBinding, ClientIdentity, EndpointDescriptor,
    OperationId, PeerContext, PeerHandler, PeerId, RouterConfigError, SessionAcceptor,
    SessionBinding, SessionCall, SessionChannel, SessionDialer, SessionProofs, SessionTarget,
    SessionValidity, StreamOptions, TransportError, TransportKind, TransportRouter,
};

use crate::executor::SimTaskSpawner;
use crate::host::{HostId, HostState};

use super::{SimNetwork, SimPeerTransport};

pub use observation::{
    CircuitAction, ScopedCapture, ScopedEvent, ScopedEventKind, ScopedFrame, ScopedFrameKind,
    ScopedLookup,
};

const HANDSHAKE: OperationId = OperationId::from_static("sim.session");

struct Service {
    host: HostId,
    listener: SessionAcceptor,
    handler: Arc<dyn PeerHandler>,
    prove: Box<dyn Fn(&SessionBinding) -> Bytes + Send + Sync>,
}

struct SessionSlot {
    from: HostId,
    to: HostId,
    disconnected: CancellationToken,
}

pub(super) struct ScopedNetwork {
    bindings: ChaCha20Rng,
    next_session: u64,
    services: BTreeMap<EndpointDescriptor, Arc<Service>>,
    sessions: BTreeMap<u64, SessionSlot>,
    endpoint_labels: BTreeMap<EndpointDescriptor, u64>,
}

impl ScopedNetwork {
    pub(super) fn new(bindings: ChaCha20Rng) -> Self {
        Self {
            bindings,
            next_session: 0,
            services: BTreeMap::new(),
            sessions: BTreeMap::new(),
            endpoint_labels: BTreeMap::new(),
        }
    }
}

impl SimPeerTransport {
    /// Bind one verified contact endpoint on this boot. Use a separate
    /// acceptor and handler per service. `prove` supplies opaque, simulated
    /// server evidence for the listener's own transcript, not a verifier.
    /// Withdraw with [`SessionAcceptor::withdraw`]. Sleep keeps listeners
    /// but not connections; a restart requires fresh registration.
    pub fn register_service(
        &self,
        listener: SessionAcceptor,
        handler: Arc<dyn PeerHandler>,
        prove: impl Fn(&SessionBinding) -> Bytes + Send + Sync + 'static,
    ) -> Result<(), TransportError> {
        listener.validity().check()?;
        let endpoint = listener.target().endpoint.descriptor.clone();
        let service = Arc::new(Service {
            host: self.host_id(),
            listener,
            handler,
            prove: Box::new(prove),
        });
        let old = {
            let mut state = self
                .network
                .state
                .lock()
                .expect("sim network lock poisoned");
            let host = &state.hosts[&self.host_id()];
            if host.boot_generation != self.boot_generation() || host.state != HostState::Running {
                return Err(TransportError::Cancelled);
            }
            let allowed = match endpoint.kind() {
                TransportKind::DirectTcp => host.profile.accepts_direct_inbound(host.reachability),
                TransportKind::Tor => host.profile.accepts_tor_inbound(host.reachability),
                _ => false,
            };
            if !allowed
                || state
                    .scoped
                    .services
                    .get(&endpoint)
                    .is_some_and(|old| old.listener.validity().is_current())
            {
                return Err(TransportError::Rejected);
            }
            let validity = service.listener.validity().clone();
            let registered = Arc::downgrade(&service);
            let network = Arc::downgrade(&self.network);
            self.network.monitor(async move {
                validity.invalidated().await;
                if let (Some(network), Some(service)) = (network.upgrade(), registered.upgrade()) {
                    network.remove_service(&service);
                }
            })?;
            self.network.capture(|log| {
                log.listeners
                    .push((service.host, service.listener.target().clone()));
            });
            state.scoped.services.insert(endpoint, service)
        };
        drop(old);
        Ok(())
    }

    /// Install a simulated backend for one permitted kind. Only the router
    /// can dial it, after checking the contact, window and introduction.
    /// Return `None` from `prove` only for an anonymous public reader.
    /// Keep the [`collective_transport::ClientWindow`] owner outside the
    /// adapter; a channel and its streams must not prolong that window.
    pub fn register_session_dialer(
        &self,
        router: &TransportRouter,
        kind: TransportKind,
        prove: impl Fn(&SessionBinding) -> Option<Bytes> + Send + Sync + 'static,
    ) -> Result<(), RouterConfigError> {
        if !matches!(kind, TransportKind::DirectTcp | TransportKind::Tor) {
            return Err(RouterConfigError::DisallowedTransport(kind));
        }
        router.register_session_dialer(Arc::new(Dialer {
            transport: self.clone(),
            kind,
            prove,
        }))
    }
}

pub(super) enum Destination<'a> {
    Peer(&'a PeerId),
    Channel(&'a Arc<Connection>),
}

/// The channel and any streams still in use share this owner. The network
/// tracks only a cancellation slot, so it cannot keep a dropped channel alive.
pub(super) struct Connection {
    pub(super) id: u64,
    network: Arc<SimNetwork>,
    service: Arc<Service>,
    client: ClientIdentity,
    binding: ChannelBinding,
    accepted: OnceLock<PeerContext>,
}

impl Connection {
    pub(super) fn host(&self) -> HostId {
        self.service.host
    }

    pub(super) fn kind(&self) -> TransportKind {
        self.binding.endpoint.descriptor.kind()
    }

    pub(super) fn peers(&self) -> (&PeerId, &PeerId) {
        (
            &self.client.peer_id,
            &self.service.listener.server().peer_id,
        )
    }

    pub(super) fn established(&self) -> bool {
        self.accepted.get().is_some()
    }

    pub(super) fn context(&self) -> &PeerContext {
        self.accepted
            .get()
            .expect("only accepted channels dispatch")
    }

    pub(super) fn handler(&self, call: u64) -> Arc<dyn PeerHandler> {
        self.network
            .observe(self.id, ScopedEventKind::Dispatched { call });
        self.service.handler.clone()
    }

    pub(super) fn for_call(&self) -> Result<SessionValidity, TransportError> {
        self.context()
            .admitted_by(&self.service.listener)?
            .for_call()
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.network.end_session(self.id);
    }
}

impl SimNetwork {
    fn monitor(
        &self,
        watch: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), TransportError> {
        SimTaskSpawner::new(self.core.clone(), None)
            .spawn_boxed(Box::pin(watch))
            .map_err(|_| TransportError::Cancelled)?;
        Ok(())
    }

    fn begin_session(
        self: &Arc<Self>,
        from: HostId,
        target: &SessionTarget,
        client: &ClientIdentity,
    ) -> Result<Arc<Connection>, TransportError> {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        let scoped = &mut state.scoped;
        let id = scoped.next_session;
        scoped.next_session = id.checked_add(1).expect("sim session id exhausted");
        let endpoint = &target.endpoint.descriptor;
        let service = scoped
            .services
            .get(endpoint)
            .filter(|s| s.listener.validity().is_current())
            .cloned();
        let next_label = scoped.endpoint_labels.len() as u64;
        let label = *scoped
            .endpoint_labels
            .entry(endpoint.clone())
            .or_insert(next_label);
        self.capture(|log| {
            log.lookups.push(ScopedLookup {
                session: id,
                from,
                client: client.clone(),
                target: target.clone(),
                resolved: service
                    .as_ref()
                    .map(|s| (s.host, s.listener.target().clone())),
            });
        });
        self.observe(
            id,
            ScopedEventKind::Dial {
                from,
                to: service.as_ref().map(|s| s.host),
                endpoint: label,
                transport: endpoint.kind(),
                scope: target.server.scope,
                role: target.server.role,
                server: target.server.peer_id.clone(),
                revision: target.revision.revision,
                client_role: client.role,
                client: client.peer_id.clone(),
            },
        );
        let Some(service) = service else {
            self.observe(id, ScopedEventKind::Closed);
            return Err(TransportError::Unreachable);
        };
        let binding = ChannelBinding {
            endpoint: service.listener.target().endpoint.clone(),
            connection: Bytes::copy_from_slice(&scoped.bindings.fill_array::<32>()),
            disconnected: CancellationToken::new(),
        };
        scoped.sessions.insert(
            id,
            SessionSlot {
                from,
                to: service.host,
                disconnected: binding.disconnected.clone(),
            },
        );
        Ok(Arc::new(Connection {
            id,
            network: self.clone(),
            service,
            client: client.clone(),
            binding,
            accepted: OnceLock::new(),
        }))
    }

    pub(super) fn end_session(&self, id: u64) {
        let mut events = Vec::new();
        let mut waiters = Vec::new();
        let (slot, transfers) = {
            let mut state = self.state.lock().expect("sim network lock poisoned");
            let Some(slot) = state.scoped.sessions.remove(&id) else {
                return;
            };
            let transfers =
                Self::take_matching_transfers_locked(&mut state, |t| t.session == Some(id));
            if let Some(circuit) = state.tor_circuits.remove(&(slot.from, slot.to, Some(id))) {
                self.close_circuit_locked(
                    &mut state,
                    &circuit,
                    "session_ended",
                    &mut events,
                    &mut waiters,
                );
            }
            (slot, transfers)
        };
        slot.disconnected.cancel();
        for event in events {
            let _ = self.scheduler.cancel_event(event);
        }
        for waker in waiters {
            waker.wake();
        }
        Self::disconnect_transfers_outside_lock(transfers);
        self.observe(id, ScopedEventKind::Closed);
    }

    pub(super) fn disconnect_sessions(&self, matches: impl Fn(HostId, HostId) -> bool) {
        let ids: Vec<_> = self
            .state
            .lock()
            .expect("sim network lock poisoned")
            .scoped
            .sessions
            .iter()
            .filter_map(|(&id, s)| matches(s.from, s.to).then_some(id))
            .collect();
        for id in ids {
            self.end_session(id);
        }
    }

    fn remove_service(&self, service: &Arc<Service>) {
        let mut state = self.state.lock().expect("sim network lock poisoned");
        let endpoint = &service.listener.target().endpoint.descriptor;
        if state
            .scoped
            .services
            .get(endpoint)
            .is_some_and(|s| Arc::ptr_eq(s, service))
        {
            state.scoped.services.remove(endpoint);
        }
    }

    pub(super) fn remove_services(&self, host: HostId) {
        let services: Vec<_> = self
            .state
            .lock()
            .expect("sim network lock poisoned")
            .scoped
            .services
            .extract_if(.., |_, s| s.host == host)
            .collect();
        for (_, service) in services {
            service.listener.withdraw();
        }
    }

    pub(crate) fn shutdown_scoped(&self) {
        self.disconnect_sessions(|_, _| true);
        let services = std::mem::take(
            &mut self
                .state
                .lock()
                .expect("sim network lock poisoned")
                .scoped
                .services,
        );
        for service in services.into_values() {
            service.listener.withdraw();
        }
    }
}

async fn guard_local<T>(
    host_cancel: &CancellationToken,
    cancel: &CancellationToken,
    work: impl Future<Output = Result<T, TransportError>>,
) -> Result<T, TransportError> {
    let result = select_biased! {
        _ = host_cancel.cancelled() => return Err(TransportError::Cancelled),
        _ = cancel.cancelled() => return Err(TransportError::Cancelled),
        result = work => result,
    };
    if host_cancel.is_cancelled() || cancel.is_cancelled() {
        return Err(TransportError::Cancelled);
    }
    result
}

async fn guard_remote<T>(
    validity: &SessionValidity,
    work: impl Future<Output = Result<T, TransportError>>,
) -> Result<T, TransportError> {
    let result = select_biased! {
        _ = validity.invalidated() => return Err(TransportError::Unreachable),
        result = work => result,
    };
    if !validity.is_current() {
        return Err(TransportError::Unreachable);
    }
    result
}

struct Dialer<F> {
    transport: SimPeerTransport,
    kind: TransportKind,
    prove: F,
}

impl<F: Fn(&SessionBinding) -> Option<Bytes> + Send + Sync> SessionDialer for Dialer<F> {
    fn kind(&self) -> TransportKind {
        self.kind
    }

    fn dial<'a>(
        &'a self,
        target: &'a SessionTarget,
        client: &'a ClientIdentity,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Box<dyn SessionChannel>, TransportError>> {
        Box::pin(async move {
            let host_cancel = &self.transport.host_cancel;
            if host_cancel.is_cancelled() || cancel.is_cancelled() {
                return Err(TransportError::Cancelled);
            }
            let network = &self.transport.network;
            let from = self.transport.host_id();
            let link = network.begin_session(from, target, client)?;
            let listener = &link.service.listener;
            let call = network.prepare_call(
                from,
                self.transport.boot_generation(),
                Destination::Channel(&link),
                HANDSHAKE,
                None,
                Default::default(),
            )?;
            let proofs = guard_local(
                host_cancel,
                &cancel,
                guard_remote(listener.validity(), async {
                    let circuit = network.ensure_tor_circuit(&call).await?;
                    let mut transcript = SessionBinding {
                        target: target.clone(),
                        client: client.clone(),
                        connection: link.binding.connection.clone(),
                    };
                    let caller_proof = (self.prove)(&transcript);
                    let bytes = caller_proof.as_ref().map_or(0, Bytes::len);
                    network.capture_frame(
                        link.id,
                        call.call_id,
                        circuit.as_deref(),
                        ScopedFrameKind::ClientProof,
                        caller_proof.as_ref().unwrap_or(&Bytes::new()),
                    );
                    network
                        .deliver_forward_leg(&call, circuit.as_ref(), bytes as u64, true)
                        .await?;
                    if !listener.validity().is_current() {
                        return Err(TransportError::Unreachable);
                    }
                    transcript.target = listener.target().clone();
                    let proofs = SessionProofs {
                        server_proof: (link.service.prove)(&transcript),
                        caller_proof,
                    };
                    let ctx = listener
                        .accept(
                            client.clone(),
                            &link.binding,
                            &proofs,
                            link.binding.disconnected.clone(),
                        )
                        .map_err(|err| {
                            if err == TransportError::Cancelled {
                                TransportError::Unreachable
                            } else {
                                err
                            }
                        })?;
                    let session = ctx.admitted_by(listener)?;
                    network.capture_frame(
                        link.id,
                        call.call_id,
                        circuit.as_deref(),
                        ScopedFrameKind::ServerProof,
                        &proofs.server_proof,
                    );
                    guard_remote(
                        session.validity(),
                        network.deliver_return_leg(
                            call.transfer_id,
                            from,
                            call.to_host,
                            call.path,
                            &call.caller_profile,
                            &call.target_profile,
                            &call.caller_queues,
                            &call.target_queues,
                            circuit.as_ref(),
                            &call.disconnect,
                            &call.lease,
                            proofs.server_proof.len() as u64,
                            false,
                            true,
                        ),
                    )
                    .await?;
                    if ctx.check().is_err() {
                        return Err(TransportError::Unreachable);
                    }
                    link.accepted
                        .set(ctx)
                        .expect("one handshake per connection");
                    Ok(proofs)
                }),
            )
            .await?;
            Ok(Box::new(Channel {
                transport: self.transport.clone(),
                link,
                proofs,
            }) as Box<dyn SessionChannel>)
        })
    }
}

struct Channel {
    transport: SimPeerTransport,
    link: Arc<Connection>,
    proofs: SessionProofs,
}

impl SessionChannel for Channel {
    fn binding(&self) -> &ChannelBinding {
        &self.link.binding
    }

    fn proofs(&self) -> &SessionProofs {
        &self.proofs
    }

    fn established(&self, validity: &SessionValidity) -> Result<(), TransportError> {
        let id = self.link.id;
        let network = &self.link.network;
        let session = self
            .link
            .context()
            .admitted_by(&self.link.service.listener)?;
        let inbound = session.validity().clone();
        let outbound = validity.clone();
        let weak = Arc::downgrade(network);
        // A consumer need not poll an idle stream for revocation to release
        // both machines' permits, queues and the session's circuit.
        network.monitor(async move {
            select_biased! {
                _ = inbound.invalidated() => (),
                _ = outbound.invalidated() => (),
            }
            if let Some(network) = weak.upgrade() {
                network.end_session(id);
            }
        })?;
        network.observe(
            id,
            ScopedEventKind::Established {
                scope: session.server().scope,
                role: session.server().role,
                server: session.server().peer_id.clone(),
                caller: session.caller().cloned(),
            },
        );
        Ok(())
    }

    fn request<'a>(
        &'a self,
        call: &'a SessionCall,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            call.validity().check()?;
            self.link.context().check()?;
            self.transport
                .request_inner(
                    Destination::Channel(&self.link),
                    op,
                    payload,
                    opts,
                    Default::default(),
                )
                .await
        })
    }

    fn open_stream<'a>(
        &'a self,
        call: &'a SessionCall,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async move {
            call.validity().check()?;
            self.link.context().check()?;
            self.transport
                .open_stream_inner(Destination::Channel(&self.link), op, payload, opts, None)
                .await
        })
    }
}
