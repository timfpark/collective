//! A collection never falls back to an address-only transport. Knowing the
//! namespace, a serving name or a read capability grants no network access.

use std::sync::{Arc, Weak};

use collective_object::CollectionId;
use collective_runtime::{BoxFuture, CancellationToken};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, ContactScope, OperationId, PeerId, PeerTransport,
    RoutedSession, SessionQuery, StreamOptions, TransportError,
};

use super::share::{Share, check_operation, operation_role};
use super::{CollectionPeerError, PublicRelease};
use crate::{CollectionVerifier, Host, HostCapabilities, HostConfig, PeerClient};

/// Local binding between a collection and one independently chosen pool.
/// New scopes are outbound-only. Use [`Self::with_share`] to opt into serving.
#[derive(Clone)]
pub struct CollectionScope {
    id: CollectionId,
    pub(super) pool: ContactScope,
    pub(super) share: Option<Arc<Share>>,
}

impl CollectionScope {
    #[must_use]
    pub const fn new(id: CollectionId, pool: ContactScope) -> Self {
        Self {
            id,
            pool,
            share: None,
        }
    }

    #[must_use]
    pub const fn public_commons(id: CollectionId) -> Self {
        Self::new(id, ContactScope::PublicDirect)
    }

    #[must_use]
    pub const fn collection_id(&self) -> &CollectionId {
        &self.id
    }

    fn transport(&self, inner: Arc<dyn PeerTransport>) -> Arc<dyn PeerTransport> {
        Arc::new(PoolTransport {
            pool: self.pool,
            id: self.id.clone(),
            inner,
        })
    }
}

#[derive(Clone)]
pub(crate) struct CollectionAccess {
    pub(super) id: CollectionId,
    pub(super) verifier: Arc<dyn CollectionVerifier>,
    pub(super) cancel: CancellationToken,
}

#[derive(Clone)]
pub(crate) struct CollectionService {
    pub(super) host: Weak<Host>,
    pub(super) access: CollectionAccess,
    pub(super) share: Option<Arc<Share>>,
}

#[derive(Clone)]
pub(crate) enum InboundScope {
    Collection(CollectionService),
    Public {
        share: Arc<Share>,
        cancel: CancellationToken,
        release: Option<Arc<PublicRelease>>,
    },
}

impl Host {
    /// Bind both directions to one draft collection before registering
    /// [`Self::peer_handler`]. Use separate stores, transports and logical
    /// identities for unrelated privacy scopes. Every pool also gates
    /// ordinary object probes, streams and background calls on this endpoint.
    /// Keep the host alive while serving; its handler holds a weak reference.
    pub fn new_for_collection(
        config: HostConfig,
        mut capabilities: HostCapabilities,
        scope: CollectionScope,
        verifier: Arc<dyn CollectionVerifier>,
    ) -> Result<Arc<Self>, CollectionPeerError> {
        if let Some(share) = &scope.share
            && share.listener.server().peer_id != config.local_peer_id
        {
            return Err(TransportError::Rejected.into());
        }
        scope.id.check_verifiable(config.policy)?;
        if !config.policy.allows_draft() {
            return Err(TransportError::Rejected.into());
        }
        capabilities.transport = scope.transport(capabilities.transport);
        let mut host = Self::new(config, capabilities);
        let access = CollectionAccess {
            id: scope.id,
            verifier,
            cancel: host.cancellation_token(),
        };
        host.peer_client.collection = Some(access.clone());
        Ok(Arc::new_cyclic(|weak| {
            Arc::make_mut(&mut host.peer_handler).scope =
                Some(InboundScope::Collection(CollectionService {
                    host: weak.clone(),
                    access,
                    share: scope.share,
                }));
            host
        }))
    }
}

impl<T: PeerTransport + 'static> PeerClient<T> {
    /// Bind every standalone client call to an existing scoped session.
    /// Only [`Host::new_for_collection`] can install a local share.
    #[must_use]
    pub fn with_collection_scope(
        self,
        scope: CollectionScope,
        verifier: Arc<dyn CollectionVerifier>,
    ) -> PeerClient {
        PeerClient {
            transport: scope.transport(Arc::new(self.transport)),
            collection: Some(CollectionAccess {
                id: scope.id,
                verifier,
                cancel: CancellationToken::new(),
            }),
            bounds: self.bounds,
            shard_bounds: self.shard_bounds,
            policy: self.policy,
            default_timeout: self.default_timeout,
        }
    }
}

// Below all host protocols, including ordinary probes, recovery and
// replication. Never hand the payload to an unscoped implementation.
struct PoolTransport {
    pool: ContactScope,
    id: CollectionId,
    inner: Arc<dyn PeerTransport>,
}

impl PoolTransport {
    fn select(&self, peer: &PeerId, op: &OperationId) -> Result<RoutedSession, TransportError> {
        let query = SessionQuery {
            scope: self.pool,
            peer,
            collection: self.id.as_canonical_bytes(),
            role: operation_role(op),
        };
        let channel = self
            .inner
            .scoped_session(query)
            .filter(|channel| channel.matches(query))
            .ok_or(TransportError::Rejected)?;
        let session = channel.verified();
        session.check()?;
        check_operation(session, op)?;
        Ok(channel)
    }
}

impl PeerTransport for PoolTransport {
    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            self.select(peer, &op)?
                .request(peer, op, payload, opts)
                .await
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
            self.select(peer, &op)?
                .open_stream(peer, op, payload, opts)
                .await
        })
    }
}
