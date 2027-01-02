//! Split the dial from dispatch. No operation or payload is available to a
//! dialer, and the resulting channel cannot select another peer or endpoint.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use collective_runtime::{BoxFuture, CancellationToken, InstantNs, select_biased};

use super::{RouterConfigError, TransportRouter};
use crate::{
    BoxChunkStream, Bytes, CallOptions, ChannelBinding, ChunkStream, ClientIdentity, ClientRole,
    ClientWindow, ContactScope, DEFAULT_MAX_REQUEST_BYTES, OperationId, PeerId, PeerTransport,
    SessionCall, SessionPolicy, SessionProofs, SessionRoute, SessionTarget, SessionValidity,
    StreamOptions, TransportError, TransportKind, VerifiedSession,
};

/// A scoped adapter has no implicit lookup or fallback. Associate credentials
/// and circuits only with this temporary client and destination.
pub trait SessionDialer: Send + Sync {
    fn kind(&self) -> TransportKind;

    fn dial<'a>(
        &'a self,
        target: &'a SessionTarget,
        client: &'a ClientIdentity,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Box<dyn SessionChannel>, TransportError>>;
}

/// One live connection. Send only over the channel which produced the
/// binding; never reconnect, resolve a name or use a different pool slot.
pub trait SessionChannel: Send + Sync {
    fn binding(&self) -> &ChannelBinding;

    fn proofs(&self) -> &SessionProofs;

    /// Called once after verification, before dispatch. Adapters retaining
    /// resources between calls can watch the full outbound lease to release
    /// them even when the connection is idle. This grants no right to redial.
    fn established(&self, _validity: &SessionValidity) -> Result<(), TransportError> {
        Ok(())
    }

    /// The refreshed lease can be shorter than the connection's. Check it
    /// at the point of use and before returning a connection to a pool.
    /// Never cache this decision for another operation.
    fn request<'a>(
        &'a self,
        call: &'a SessionCall,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>>;

    /// As for [`Self::request`], with the router retaining the operation
    /// lease through the last pull.
    fn open_stream<'a>(
        &'a self,
        call: &'a SessionCall,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>>;
}

impl TransportRouter {
    /// Separate from address-only backends, which cannot authenticate a
    /// connection. In particular, the loopback preview registers none.
    pub fn register_session_dialer(
        &self,
        dialer: Arc<dyn SessionDialer>,
    ) -> Result<(), RouterConfigError> {
        let kind = dialer.kind();
        if !self.policy.allows(kind) {
            return Err(RouterConfigError::DisallowedTransport(kind));
        }
        let mut state = self.state.write().expect("transport router lock poisoned");
        if state.session_dialers.contains_key(&kind) {
            return Err(RouterConfigError::DuplicateBackend(kind));
        }
        state.session_dialers.insert(kind, dialer);
        Ok(())
    }

    /// Try one signed endpoint. A failed handshake never falls back to
    /// another adapter, configured peer, anonymous session or earlier route.
    /// Use the router's clock for the contact and client window as well.
    pub async fn open_session(
        &self,
        route: &SessionRoute,
        endpoint: usize,
        window: &ClientWindow,
        policy: &SessionPolicy,
        deadline: InstantNs,
        cancel: &CancellationToken,
    ) -> Result<RoutedSession, TransportError> {
        let target = SessionTarget::select(route, endpoint)?;
        let kind = target.server.scope.transport();
        if !self.policy.allows(kind)
            || target.endpoint.descriptor.kind() != kind
            || window.server != target.server
            || window.collection.is_empty()
            || !Arc::ptr_eq(&route.validity.clock, &self.clock)
            || !Arc::ptr_eq(&window.validity.clock, &self.clock)
        {
            return Err(TransportError::Rejected);
        }
        let mut validity = route.validity.clone();
        validity.include(&window.validity);
        let client = &window.identity;
        let validity = policy.before_dial(&target, client, validity)?;
        let dialer = self
            .state
            .read()
            .expect("transport router lock poisoned")
            .session_dialers
            .get(&kind)
            .cloned()
            .ok_or(TransportError::Unreachable)?;
        let attempt = cancel.child_token();
        let guard = attempt.drop_guard();
        let dial = async {
            if !route.is_current() {
                return Err(TransportError::Cancelled);
            }
            dialer.dial(&target, client, attempt.clone()).await
        };
        let channel = select_biased! {
            _ = attempt.cancelled() => return Err(TransportError::Cancelled),
            _ = self.clock.sleep_until(deadline) => return Err(TransportError::TimedOut),
            result = validity.guard(dial) => result,
        }?;
        let validity = policy.before_dial(&target, client, validity)?;
        let verified = policy.verify(
            route,
            target,
            client.clone(),
            channel.binding(),
            channel.proofs(),
            validity,
        )?;
        let check_attempt = || {
            if attempt.is_cancelled() {
                return Err(TransportError::Cancelled);
            }
            if self.clock.now() >= deadline {
                return Err(TransportError::TimedOut);
            }
            Ok(())
        };
        check_attempt()?;
        channel.established(verified.validity())?;
        verified.check()?;
        check_attempt()?;
        let _ = guard.disarm();
        Ok(RoutedSession {
            channel: Arc::from(channel),
            verified,
            collection: window.collection.clone(),
        })
    }
}

/// Select a locally held channel *before* dispatch. This is not a pool
/// cache key: a consumer must also retain the exact verified generation.
#[derive(Clone, Copy)]
pub struct SessionQuery<'a> {
    pub scope: ContactScope,
    pub peer: &'a PeerId,
    pub collection: &'a [u8],
    pub role: ClientRole,
}

/// A reusable, single-destination transport. Cloning shares the original
/// validity and channel, not a right to reconnect.
#[derive(Clone)]
pub struct RoutedSession {
    channel: Arc<dyn SessionChannel>,
    verified: VerifiedSession,
    collection: Bytes,
}

impl RoutedSession {
    #[must_use]
    pub fn verified(&self) -> &VerifiedSession {
        &self.verified
    }

    #[must_use]
    pub fn matches(&self, query: SessionQuery<'_>) -> bool {
        let server = self.verified.server();
        server.scope == query.scope
            && &server.peer_id == query.peer
            && self.collection == query.collection
            && self.verified.client_role() == query.role
    }

    fn preflight(&self, peer: &PeerId, payload: &Bytes) -> Result<(), TransportError> {
        if *peer != self.verified.server().peer_id || payload.len() > DEFAULT_MAX_REQUEST_BYTES {
            return Err(TransportError::Rejected);
        }
        self.verified.check()?;
        self.verified.validity().activity()
    }
}

impl PeerTransport for RoutedSession {
    fn scoped_session(&self, query: SessionQuery<'_>) -> Option<RoutedSession> {
        self.matches(query).then(|| self.clone())
    }

    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        mut opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            let call = SessionCall::new(&self.verified, &opts.cancel)?;
            let validity = call.validity();
            let cancel = opts.cancel.child_token();
            let guard = cancel.drop_guard();
            opts.cancel = cancel.clone();
            let cap = opts.max_response_bytes;
            let timeout = opts.timeout;
            let dispatch = async {
                self.preflight(peer, &payload)?;
                self.channel.request(&call, op, payload, opts).await
            };
            let bytes = select_biased! {
                _ = cancel.cancelled() => return Err(TransportError::Cancelled),
                _ = validity.clock.sleep(timeout) => return Err(TransportError::TimedOut),
                result = validity.guard(dispatch) => result,
            }?;
            call.check()?;
            if cancel.is_cancelled() {
                return Err(TransportError::Cancelled);
            }
            if bytes.len() > cap {
                return Err(TransportError::MalformedResponse);
            }
            let _ = guard.disarm();
            Ok(bytes)
        })
    }

    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        mut opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async move {
            let call = SessionCall::new(&self.verified, &opts.cancel)?;
            let validity = call.validity();
            let cancel = opts.cancel.child_token();
            let guard = cancel.drop_guard();
            opts.cancel = cancel.clone();
            let dispatch = async {
                self.preflight(peer, &payload)?;
                self.channel
                    .open_stream(&call, op, payload, opts.clone())
                    .await
            };
            let stream = select_biased! {
                _ = cancel.cancelled() => return Err(TransportError::Cancelled),
                _ = validity.clock.sleep(opts.open_timeout) => return Err(TransportError::TimedOut),
                result = validity.guard(dispatch) => result,
            }?;
            call.check()?;
            if cancel.is_cancelled() {
                return Err(TransportError::Cancelled);
            }
            let stream = stream
                .enforce_options(&opts)
                .with_idle_timeout(validity.clock.clone(), opts.idle_chunk_timeout);
            Ok(BoxChunkStream::with_cancel_token(
                ChannelStream {
                    stream: validity.clone().guard_stream(stream),
                    _call: call,
                    _channel: self.channel.clone(),
                },
                guard.disarm(),
            ))
        })
    }
}

// Hold the connection through the final validity check. Closing it inside
// the last poll would turn a clean EOF into a spurious cancellation.
struct ChannelStream {
    stream: BoxChunkStream,
    _call: SessionCall,
    _channel: Arc<dyn SessionChannel>,
}

impl ChunkStream for ChannelStream {
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, TransportError>>> {
        self.stream.poll_next(cx)
    }
}
