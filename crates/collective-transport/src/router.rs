//! Process-edge [`TransportRouter`] resolving logical [`PeerId`]s to opaque
//! [`EndpointDescriptor`]s and dispatching to policy-permitted transport
//! backends (ADR 0006).
//!
//! Because `TransportRouter` enforces an explicit [`RoutingPolicy`] both when
//! registering backends and when resolving endpoints, a host configured in
//! Tor-only privacy mode registers no direct backend and structurally cannot
//! leak clearnet dials even if peers advertise direct TCP descriptors.

mod scoped;

pub use scoped::{RoutedSession, SessionChannel, SessionDialer, SessionQuery};

use std::collections::BTreeMap;
use std::fmt;
use std::pin::pin;
use std::sync::{Arc, RwLock};

use bytes::Bytes;
use collective_runtime::{BoxFuture, Clock, Either, select_biased, timeout_at};

use crate::address::{EndpointDescriptor, OperationId, PeerId, ReachabilityMode, TransportKind};
use crate::contact::{ContactError, ContactRoutes, Freshness, ResolvedContact, ScopedPeer};
use crate::contract::PeerTransport;
use crate::error::TransportError;
use crate::options::{CallOptions, StreamOptions};
use crate::stream::BoxChunkStream;

/// Error returned when configuring a [`TransportRouter`] with an invalid or
/// policy-forbidden backend or local endpoint descriptor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouterConfigError {
    /// Attempted to register a backend or advertise a local endpoint whose
    /// [`TransportKind`] is forbidden by the router's [`RoutingPolicy`] (for
    /// example, `DirectTcp` on a Tor-only router).
    DisallowedTransport(TransportKind),
    /// A backend is already registered for this [`TransportKind`].
    DuplicateBackend(TransportKind),
    /// Attempted to advertise a local endpoint whose [`TransportKind`] is
    /// incompatible with the router's [`ReachabilityMode`] (for example, any
    /// inbound endpoint on a [`ReachabilityMode::NatRestricted`] host or a
    /// [`TransportKind::Tor`] endpoint on a [`ReachabilityMode::PublicDirect`]
    /// host).
    IncompatibleLocalEndpoint {
        /// The router's configured reachability mode.
        reachability: ReachabilityMode,
        /// The incompatible local endpoint transport kind.
        kind: TransportKind,
    },
}

impl fmt::Display for RouterConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DisallowedTransport(kind) => {
                write!(f, "transport kind `{kind}` is disallowed by routing policy")
            }
            Self::DuplicateBackend(kind) => {
                write!(
                    f,
                    "a backend is already registered for transport kind `{kind}`"
                )
            }
            Self::IncompatibleLocalEndpoint { reachability, kind } => {
                write!(
                    f,
                    "local endpoint transport kind `{kind}` is incompatible with reachability mode `{reachability}`"
                )
            }
        }
    }
}

impl std::error::Error for RouterConfigError {}

/// Ordered allowlist of [`TransportKind`]s permitted by a [`TransportRouter`].
///
/// Endpoints whose transport kind is absent from `preference_order` are never
/// selected and backends for disallowed kinds cannot be registered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoutingPolicy {
    preference_order: Vec<TransportKind>,
}

impl RoutingPolicy {
    /// Construct a custom routing policy permitting only the supplied
    /// [`TransportKind`]s in deterministic preference order (deduplicating
    /// repeats while preserving first-seen priority).
    #[must_use]
    pub fn new(allowed_in_order: impl IntoIterator<Item = TransportKind>) -> Self {
        let mut preference_order = Vec::new();
        for kind in allowed_in_order {
            if !preference_order.contains(&kind) {
                preference_order.push(kind);
            }
        }
        Self { preference_order }
    }

    /// Tor-only privacy policy: permits only [`TransportKind::Tor`],
    /// structurally blocking direct clearnet backends and endpoints.
    #[must_use]
    pub fn tor_only() -> Self {
        Self::new([TransportKind::Tor])
    }

    /// Direct-TCP-only policy: permits only [`TransportKind::DirectTcp`].
    #[must_use]
    pub fn direct_only() -> Self {
        Self::new([TransportKind::DirectTcp])
    }

    /// Simulator-only policy: permits only [`TransportKind::Sim`].
    #[must_use]
    pub fn sim_only() -> Self {
        Self::new([TransportKind::Sim])
    }

    /// Dual-transport policy preferring direct TCP when available and falling
    /// back to Tor.
    #[must_use]
    pub fn dual_prefer_direct() -> Self {
        Self::new([TransportKind::DirectTcp, TransportKind::Tor])
    }

    /// Dual-transport policy preferring Tor when available and falling back to
    /// direct TCP.
    #[must_use]
    pub fn dual_prefer_tor() -> Self {
        Self::new([TransportKind::Tor, TransportKind::DirectTcp])
    }

    /// Return `true` if `kind` is permitted by this policy.
    #[must_use]
    pub fn allows(&self, kind: TransportKind) -> bool {
        self.preference_order.contains(&kind)
    }

    /// Return the permitted transport kinds in deterministic preference order.
    #[must_use]
    pub fn preference_order(&self) -> &[TransportKind] {
        &self.preference_order
    }
}

/// Endpoint-aware backend transport contract registered inside
/// [`TransportRouter`] for a single [`TransportKind`].
///
/// Unlike [`PeerTransport`] (which addresses peers strictly by logical
/// [`PeerId`]), an `EndpointTransport` receives the opaque
/// [`EndpointDescriptor`] resolved by [`TransportRouter`] for its own
/// [`TransportKind`].
pub trait EndpointTransport: Send + Sync {
    /// Transport kind served by this backend.
    fn kind(&self) -> TransportKind;

    /// Send a bounded request to `peer` using the resolved `endpoint`.
    fn request_endpoint<'a>(
        &'a self,
        peer: &'a PeerId,
        endpoint: &'a EndpointDescriptor,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>>;

    /// Open a pull-based chunked byte stream from `peer` using the resolved
    /// `endpoint`.
    fn open_stream_endpoint<'a>(
        &'a self,
        peer: &'a PeerId,
        endpoint: &'a EndpointDescriptor,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>>;
}

impl<T: EndpointTransport + ?Sized> EndpointTransport for &T {
    fn kind(&self) -> TransportKind {
        (**self).kind()
    }

    fn request_endpoint<'a>(
        &'a self,
        peer: &'a PeerId,
        endpoint: &'a EndpointDescriptor,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        (**self).request_endpoint(peer, endpoint, op, payload, opts)
    }

    fn open_stream_endpoint<'a>(
        &'a self,
        peer: &'a PeerId,
        endpoint: &'a EndpointDescriptor,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        (**self).open_stream_endpoint(peer, endpoint, op, payload, opts)
    }
}

impl<T: EndpointTransport + ?Sized> EndpointTransport for Box<T> {
    fn kind(&self) -> TransportKind {
        (**self).kind()
    }

    fn request_endpoint<'a>(
        &'a self,
        peer: &'a PeerId,
        endpoint: &'a EndpointDescriptor,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        (**self).request_endpoint(peer, endpoint, op, payload, opts)
    }

    fn open_stream_endpoint<'a>(
        &'a self,
        peer: &'a PeerId,
        endpoint: &'a EndpointDescriptor,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        (**self).open_stream_endpoint(peer, endpoint, op, payload, opts)
    }
}

impl<T: EndpointTransport + ?Sized> EndpointTransport for Arc<T> {
    fn kind(&self) -> TransportKind {
        (**self).kind()
    }

    fn request_endpoint<'a>(
        &'a self,
        peer: &'a PeerId,
        endpoint: &'a EndpointDescriptor,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        (**self).request_endpoint(peer, endpoint, op, payload, opts)
    }

    fn open_stream_endpoint<'a>(
        &'a self,
        peer: &'a PeerId,
        endpoint: &'a EndpointDescriptor,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        (**self).open_stream_endpoint(peer, endpoint, op, payload, opts)
    }
}

/// Adapter exposing any [`PeerTransport`] (such as simulated or loopback
/// transports that already address peers by [`PeerId`]) as an
/// [`EndpointTransport`] for a fixed [`TransportKind`].
#[derive(Clone, Debug)]
pub struct PeerTransportBackend<T> {
    kind: TransportKind,
    transport: T,
}

impl<T: PeerTransport> PeerTransportBackend<T> {
    /// Wrap `transport` as an [`EndpointTransport`] serving `kind`.
    #[must_use]
    pub const fn new(kind: TransportKind, transport: T) -> Self {
        Self { kind, transport }
    }

    /// Borrow the underlying [`PeerTransport`].
    #[must_use]
    pub const fn inner(&self) -> &T {
        &self.transport
    }
}

impl<T: PeerTransport> EndpointTransport for PeerTransportBackend<T> {
    fn kind(&self) -> TransportKind {
        self.kind
    }

    fn request_endpoint<'a>(
        &'a self,
        peer: &'a PeerId,
        endpoint: &'a EndpointDescriptor,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        if endpoint.kind != self.kind {
            return Box::pin(async { Err(TransportError::Rejected) });
        }
        self.transport.request(peer, op, payload, opts)
    }

    fn open_stream_endpoint<'a>(
        &'a self,
        peer: &'a PeerId,
        endpoint: &'a EndpointDescriptor,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        if endpoint.kind != self.kind {
            return Box::pin(async { Err(TransportError::Rejected) });
        }
        self.transport.open_stream(peer, op, payload, opts)
    }
}

struct RouterState {
    backends: BTreeMap<TransportKind, Arc<dyn EndpointTransport>>,
    session_dialers: BTreeMap<TransportKind, Arc<dyn SessionDialer>>,
    peer_endpoints: BTreeMap<PeerId, Vec<EndpointDescriptor>>,
    local_endpoints: Vec<EndpointDescriptor>,
}

/// Process-edge [`PeerTransport`] router resolving logical [`PeerId`]s to
/// registered opaque [`EndpointDescriptor`]s and dispatching to policy-allowed
/// [`EndpointTransport`] backends within a single end-to-end deadline enforced
/// via an injected [`Clock`] (ADR 0006).
pub struct TransportRouter {
    policy: RoutingPolicy,
    reachability: ReachabilityMode,
    clock: Arc<dyn Clock>,
    state: RwLock<RouterState>,
}

impl fmt::Debug for TransportRouter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.read().expect("transport router lock poisoned");
        let registered: Vec<TransportKind> = state.backends.keys().copied().collect();
        f.debug_struct("TransportRouter")
            .field("policy", &self.policy)
            .field("reachability", &self.reachability)
            .field("registered_backends", &registered)
            .field("known_peers", &state.peer_endpoints.len())
            .field("local_endpoints", &state.local_endpoints.len())
            .finish()
    }
}

impl TransportRouter {
    /// Construct a new [`TransportRouter`] governed by `policy`,
    /// `reachability`, and an injected monotonic `clock` used to enforce one
    /// end-to-end deadline across fallback attempts.
    #[must_use]
    pub fn new(
        policy: RoutingPolicy,
        reachability: ReachabilityMode,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            policy,
            reachability,
            clock,
            state: RwLock::new(RouterState {
                backends: BTreeMap::new(),
                session_dialers: BTreeMap::new(),
                peer_endpoints: BTreeMap::new(),
                local_endpoints: Vec::new(),
            }),
        }
    }

    /// Construct a Tor-only [`TransportRouter`] (`RoutingPolicy::tor_only()`,
    /// `ReachabilityMode::TorEnabled`) backed by `clock`.
    #[must_use]
    pub fn tor_only(clock: Arc<dyn Clock>) -> Self {
        Self::new(
            RoutingPolicy::tor_only(),
            ReachabilityMode::TorEnabled,
            clock,
        )
    }

    /// Return the injected monotonic [`Clock`] governing end-to-end routing
    /// deadlines.
    #[must_use]
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// Return the active [`RoutingPolicy`].
    #[must_use]
    pub fn policy(&self) -> &RoutingPolicy {
        &self.policy
    }

    /// Return this host's coarse [`ReachabilityMode`].
    #[must_use]
    pub const fn reachability(&self) -> ReachabilityMode {
        self.reachability
    }

    /// Return `true` if this host accepts inbound peer connections.
    #[must_use]
    pub const fn accepts_inbound(&self) -> bool {
        self.reachability.accepts_inbound()
    }

    /// Return `true` if a local endpoint of `kind` is permitted for
    /// advertisement under both [`Self::reachability`] and [`Self::policy`].
    #[must_use]
    pub fn allows_local_endpoint(&self, kind: TransportKind) -> bool {
        self.reachability.allows_local_endpoint(kind) && self.policy.allows(kind)
    }

    /// Register an [`EndpointTransport`] backend for its [`TransportKind`].
    ///
    /// Returns [`RouterConfigError::DisallowedTransport`] if `backend.kind()`
    /// is forbidden by [`Self::policy`], or
    /// [`RouterConfigError::DuplicateBackend`] if a backend for that kind is
    /// already registered.
    pub fn register_backend(
        &self,
        backend: Arc<dyn EndpointTransport>,
    ) -> Result<(), RouterConfigError> {
        let kind = backend.kind();
        if !self.policy.allows(kind) {
            return Err(RouterConfigError::DisallowedTransport(kind));
        }
        let mut state = self.state.write().expect("transport router lock poisoned");
        if state.backends.contains_key(&kind) {
            return Err(RouterConfigError::DuplicateBackend(kind));
        }
        state.backends.insert(kind, backend);
        Ok(())
    }

    /// Remove and return the backend registered for `kind`, if present.
    pub fn unregister_backend(&self, kind: TransportKind) -> Option<Arc<dyn EndpointTransport>> {
        let mut state = self.state.write().expect("transport router lock poisoned");
        state.backends.remove(&kind)
    }

    /// Return the currently registered backend [`TransportKind`]s in canonical
    /// order.
    #[must_use]
    pub fn registered_kinds(&self) -> Vec<TransportKind> {
        let state = self.state.read().expect("transport router lock poisoned");
        state.backends.keys().copied().collect()
    }

    /// Set this host's advertised opaque local endpoint descriptors.
    ///
    /// Every descriptor is validated atomically against both
    /// [`Self::reachability`] and [`Self::policy`] before updating state:
    /// - Returns [`RouterConfigError::IncompatibleLocalEndpoint`] if
    ///   [`Self::reachability`] forbids advertising that endpoint kind (for
    ///   example, any endpoint on a [`ReachabilityMode::NatRestricted`] host
    ///   or a [`TransportKind::Tor`] endpoint on a
    ///   [`ReachabilityMode::PublicDirect`] host).
    /// - Returns [`RouterConfigError::DisallowedTransport`] if [`Self::policy`]
    ///   forbids that transport kind (for example, [`TransportKind::DirectTcp`]
    ///   on a Tor-only router).
    pub fn set_local_endpoints(
        &self,
        endpoints: Vec<EndpointDescriptor>,
    ) -> Result<(), RouterConfigError> {
        for endpoint in &endpoints {
            if !self.reachability.allows_local_endpoint(endpoint.kind) {
                return Err(RouterConfigError::IncompatibleLocalEndpoint {
                    reachability: self.reachability,
                    kind: endpoint.kind,
                });
            }
            if !self.policy.allows(endpoint.kind) {
                return Err(RouterConfigError::DisallowedTransport(endpoint.kind));
            }
        }
        let deduped = dedup_endpoints(endpoints);
        let mut state = self.state.write().expect("transport router lock poisoned");
        state.local_endpoints = deduped;
        Ok(())
    }

    /// Return this host's advertised opaque local endpoint descriptors.
    ///
    /// Guaranteed to contain only descriptors permitted by both
    /// [`Self::reachability`] and [`Self::policy`] (always empty for
    /// [`ReachabilityMode::NatRestricted`]).
    #[must_use]
    pub fn local_endpoints(&self) -> Vec<EndpointDescriptor> {
        let state = self.state.read().expect("transport router lock poisoned");
        state.local_endpoints.clone()
    }

    /// Replace explicitly configured endpoints for `peer`. Never install
    /// signed contacts here: this table has no scope, revision or expiry.
    ///
    /// Passing an empty vector removes `peer` from the routing table.
    pub fn set_peer_endpoints(&self, peer: PeerId, endpoints: Vec<EndpointDescriptor>) {
        let deduped = dedup_endpoints(endpoints);
        let mut state = self.state.write().expect("transport router lock poisoned");
        if deduped.is_empty() {
            state.peer_endpoints.remove(&peer);
        } else {
            state.peer_endpoints.insert(peer, deduped);
        }
    }

    /// Add one opaque [`EndpointDescriptor`] for `peer` if not already present.
    pub fn add_peer_endpoint(&self, peer: PeerId, endpoint: EndpointDescriptor) {
        let mut state = self.state.write().expect("transport router lock poisoned");
        let entry = state.peer_endpoints.entry(peer).or_default();
        if !entry.contains(&endpoint) {
            entry.push(endpoint);
        }
    }

    /// Remove all registered endpoints for `peer`.
    pub fn remove_peer(&self, peer: &PeerId) -> Vec<EndpointDescriptor> {
        let mut state = self.state.write().expect("transport router lock poisoned");
        state.peer_endpoints.remove(peer).unwrap_or_default()
    }

    /// Return all raw endpoints currently registered for `peer` (unfiltered by
    /// routing policy).
    #[must_use]
    pub fn peer_endpoints(&self, peer: &PeerId) -> Vec<EndpointDescriptor> {
        let state = self.state.read().expect("transport router lock poisoned");
        state.peer_endpoints.get(peer).cloned().unwrap_or_default()
    }

    /// Resolve the ordered list of eligible [`EndpointDescriptor`]s for `peer`
    /// that are both permitted by [`Self::policy`] and backed by a registered
    /// [`EndpointTransport`].
    #[must_use]
    pub fn resolve_endpoints(&self, peer: &PeerId) -> Vec<EndpointDescriptor> {
        self.resolve_candidates(peer)
            .into_iter()
            .map(|(_, endpoint)| endpoint)
            .collect()
    }

    /// Resolve a signed contact only if its scope's transport is allowed and
    /// backed here. This selects routes, not a session: there is no dispatch
    /// or fallback to the unscoped [`PeerTransport`] path in either direction.
    pub fn resolve_contact<'a>(
        &self,
        contacts: &'a mut ContactRoutes,
        peer: &ScopedPeer,
        time: Freshness,
    ) -> Result<ResolvedContact<'a>, ContactError> {
        let kind = peer.scope.transport();
        if !self.policy.allows(kind) {
            contacts.observe_time(time)?;
            return Err(ContactError::DisallowedTransport);
        }
        let contact = contacts.resolve(peer, time)?;
        let state = self.state.read().expect("transport router lock poisoned");
        if !state.backends.contains_key(&kind) {
            return Err(ContactError::NoBackend);
        }
        Ok(contact)
    }

    fn resolve_candidates(
        &self,
        peer: &PeerId,
    ) -> Vec<(Arc<dyn EndpointTransport>, EndpointDescriptor)> {
        let state = self.state.read().expect("transport router lock poisoned");
        let Some(known) = state.peer_endpoints.get(peer) else {
            return Vec::new();
        };

        let mut candidates = Vec::new();
        for &kind in self.policy.preference_order() {
            let Some(backend) = state.backends.get(&kind) else {
                continue;
            };
            for endpoint in known {
                if endpoint.kind == kind {
                    candidates.push((Arc::clone(backend), endpoint.clone()));
                }
            }
        }
        candidates
    }
}

impl PeerTransport for TransportRouter {
    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            if opts.cancel.is_cancelled() {
                return Err(TransportError::Cancelled);
            }

            let candidates = self.resolve_candidates(peer);
            if candidates.is_empty() {
                return Err(TransportError::Unreachable);
            }

            let deadline = self.clock.now().saturating_add(opts.timeout);
            let mut last_err = TransportError::Unreachable;
            for (idx, (backend, endpoint)) in candidates.into_iter().enumerate() {
                if opts.cancel.is_cancelled() {
                    return Err(TransportError::Cancelled);
                }
                // Only fall back to additional endpoints on `Unreachable` when
                // the request is explicitly marked idempotent, avoiding
                // duplicate delivery of non-idempotent mutations.
                if idx > 0 && !opts.idempotent {
                    break;
                }

                let remaining = deadline.saturating_duration_since(self.clock.now());
                if idx > 0 && remaining.is_zero() {
                    return Err(TransportError::TimedOut);
                }

                let mut attempt_opts = opts.clone();
                attempt_opts.timeout = remaining;

                let attempt = pin!(timeout_at(
                    self.clock.as_ref(),
                    deadline,
                    backend.request_endpoint(
                        peer,
                        &endpoint,
                        op.clone(),
                        payload.clone(),
                        attempt_opts,
                    ),
                ));
                let outcome = match select_biased(opts.cancel.cancelled(), attempt).await {
                    Either::First(()) => return Err(TransportError::Cancelled),
                    Either::Second(Ok(res)) => res,
                    Either::Second(Err(_timeout_err)) => return Err(TransportError::TimedOut),
                };

                match outcome {
                    Ok(response) => return Ok(response),
                    Err(TransportError::Unreachable) => {
                        last_err = TransportError::Unreachable;
                        if !opts.idempotent {
                            return Err(TransportError::Unreachable);
                        }
                    }
                    Err(err) => return Err(err),
                }
            }
            Err(last_err)
        })
    }

    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async move {
            if opts.cancel.is_cancelled() {
                return Err(TransportError::Cancelled);
            }

            let candidates = self.resolve_candidates(peer);
            if candidates.is_empty() {
                return Err(TransportError::Unreachable);
            }

            let deadline = self.clock.now().saturating_add(opts.open_timeout);
            let mut last_err = TransportError::Unreachable;
            for (idx, (backend, endpoint)) in candidates.into_iter().enumerate() {
                if opts.cancel.is_cancelled() {
                    return Err(TransportError::Cancelled);
                }

                let remaining = deadline.saturating_duration_since(self.clock.now());
                if idx > 0 && remaining.is_zero() {
                    return Err(TransportError::TimedOut);
                }

                let mut attempt_opts = opts.clone();
                attempt_opts.open_timeout = remaining;

                let attempt = pin!(timeout_at(
                    self.clock.as_ref(),
                    deadline,
                    backend.open_stream_endpoint(
                        peer,
                        &endpoint,
                        op.clone(),
                        payload.clone(),
                        attempt_opts,
                    ),
                ));
                let outcome = match select_biased(opts.cancel.cancelled(), attempt).await {
                    Either::First(()) => return Err(TransportError::Cancelled),
                    Either::Second(Ok(res)) => res,
                    Either::Second(Err(_timeout_err)) => return Err(TransportError::TimedOut),
                };

                match outcome {
                    Ok(stream) => return Ok(stream),
                    Err(TransportError::Unreachable) => {
                        last_err = TransportError::Unreachable;
                    }
                    Err(err) => return Err(err),
                }
            }
            Err(last_err)
        })
    }
}

fn dedup_endpoints(endpoints: Vec<EndpointDescriptor>) -> Vec<EndpointDescriptor> {
    let mut unique = Vec::with_capacity(endpoints.len());
    for endpoint in endpoints {
        if !unique.contains(&endpoint) {
            unique.push(endpoint);
        }
    }
    unique
}
