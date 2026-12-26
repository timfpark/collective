//! Network admission is local configuration, independent of read grants.

use std::collections::BTreeSet;
use std::sync::{Arc, Weak};

use collective_object::CollectionId;
use collective_runtime::{BoxFuture, CancellationToken};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, OperationId, PeerId, PeerTransport, StreamOptions,
    TransportError,
};

use super::CollectionPeerError;
use crate::{CollectionVerifier, Host, HostCapabilities, HostConfig, PeerClient};

/// One serving identity and its collection-specific admission decision. The
/// transport authenticates logical peer IDs; no request can assert membership.
#[derive(Clone)]
pub struct CollectionScope {
    id: CollectionId,
    members: Option<Arc<BTreeSet<PeerId>>>,
}

impl CollectionScope {
    /// Open participation, still restricted to the named collection.
    #[must_use]
    pub const fn public_commons(id: CollectionId) -> Self {
        Self { id, members: None }
    }

    /// Supply the authenticated pool from the local invitation authority,
    /// including this endpoint's own collection-scoped peer ID.
    #[must_use]
    pub fn private_community(id: CollectionId, members: impl IntoIterator<Item = PeerId>) -> Self {
        Self {
            id,
            members: Some(Arc::new(members.into_iter().collect())),
        }
    }

    #[must_use]
    pub const fn collection_id(&self) -> &CollectionId {
        &self.id
    }

    pub(super) fn admit(&self, peer: Option<&PeerId>) -> Result<(), TransportError> {
        if let Some(pool) = &self.members
            && !peer.is_some_and(|p| pool.contains(p))
        {
            return Err(TransportError::Rejected);
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct CollectionAccess {
    pub(super) scope: CollectionScope,
    pub(super) verifier: Arc<dyn CollectionVerifier>,
    pub(super) cancel: CancellationToken,
}

#[derive(Clone)]
pub(crate) struct CollectionService {
    pub(super) host: Weak<Host>,
    pub(super) access: CollectionAccess,
}

impl CollectionService {
    pub(crate) fn admit(&self, caller: Option<&PeerId>) -> Result<(), TransportError> {
        self.access.scope.admit(caller)
    }
}

impl Host {
    /// Bind both directions to one collection before registering
    /// [`Self::peer_handler`]. Use separate stores, transports and logical
    /// identities for unrelated privacy scopes. A private pool also gates
    /// ordinary object probes, streams and background calls on this endpoint.
    /// Keep the host alive while serving; its handler holds a weak reference.
    pub fn new_for_collection(
        config: HostConfig,
        mut capabilities: HostCapabilities,
        scope: CollectionScope,
        verifier: Arc<dyn CollectionVerifier>,
    ) -> Result<Arc<Self>, CollectionPeerError> {
        scope.admit(Some(&config.local_peer_id))?;
        scope.id.check_verifiable(config.policy)?;
        if scope.members.is_some() {
            capabilities.transport = Arc::new(PoolTransport {
                scope: scope.clone(),
                inner: capabilities.transport,
            });
        }
        let mut host = Self::new(config, capabilities);
        let access = CollectionAccess {
            scope,
            verifier,
            cancel: host.cancellation_token(),
        };
        host.peer_client.collection = Some(access.clone());
        Ok(Arc::new_cyclic(|weak| {
            Arc::make_mut(&mut host.peer_handler).collection = Some(CollectionService {
                host: weak.clone(),
                access,
            });
            host
        }))
    }
}

impl<T: PeerTransport> PeerClient<T> {
    /// Enable collection calls on a standalone client. For a host use
    /// [`Host::new_for_collection`] so inbound and outbound admission agree.
    #[must_use]
    pub fn with_collection_scope(
        mut self,
        scope: CollectionScope,
        verifier: Arc<dyn CollectionVerifier>,
    ) -> Self {
        self.collection = Some(CollectionAccess {
            scope,
            verifier,
            cancel: CancellationToken::new(),
        });
        self
    }
}

// Apply the same private admission rule below every existing host protocol.
// In particular a generic GetObject must not leak the CID of a pinned policy.
struct PoolTransport {
    scope: CollectionScope,
    inner: Arc<dyn PeerTransport>,
}

impl PeerTransport for PoolTransport {
    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        match self.scope.admit(Some(peer)) {
            Ok(()) => self.inner.request(peer, op, payload, opts),
            Err(err) => Box::pin(async move { Err(err) }),
        }
    }

    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        payload: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        match self.scope.admit(Some(peer)) {
            Ok(()) => self.inner.open_stream(peer, op, payload, opts),
            Err(err) => Box::pin(async move { Err(err) }),
        }
    }
}
