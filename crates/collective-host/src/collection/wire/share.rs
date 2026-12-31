//! Receiver-side authorization before any storage access, including presence
//! probes. A grant is for this exact operation and resource, not the socket.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use collective_object::{Cid, CollectionId, FormatPolicy, HeadHash, ShardId};
use collective_runtime::{OwnedSemaphorePermit, Semaphore};
use collective_transport::{
    BoxChunkStream, Bytes, ChunkStream, ClientRole, ContactScope, DEFAULT_MAX_REQUEST_BYTES,
    OperationId, PeerContext, PeerId, Permission, RequestReply, ServingRole, SessionAcceptor,
    SessionValidity, TransportError, VerifiedSession,
};

use super::{
    CollectionRequest, CollectionScope, InboundScope, OP_GET_PUBLIC_RELEASE, PublicRelease,
    PublicReleasePage, is_collection_control_operation,
};
use crate::recovery::{OP_GET_RECOVERY_FRAGMENT, OP_GET_RECOVERY_RECORD};
use crate::{
    Host, OP_ANNOUNCE_ROOT, OP_ANNOUNCE_SHARD, OP_GET_MANIFEST_PAGE, OP_GET_OBJECT,
    OP_GET_SHARD_DESCRIPTOR, OP_GET_SHARD_OBJECTS, OP_HAS_OBJECT, OP_HAS_SHARD, OP_LIST_ROOTS,
    OP_LIST_SHARDS, PeerWireError, decode_announce_root_request_with_policy,
    decode_announce_shard_request_with_policy, decode_get_manifest_page_request_with_policy,
    decode_get_object_request_with_policy, decode_get_shard_descriptor_request_with_policy,
    decode_get_shard_objects_request_with_policy, decode_has_object_request_with_policy,
    decode_has_shard_request_with_policy,
};

/// The local authority must confirm the *entire* selection, not just the
/// first object in a batch. Inventory means all advertised roots or shards
/// in this isolated store.
#[derive(PartialEq, Eq)]
pub enum ShareResource {
    Collection(CollectionId),
    /// Exactly one control page under the confirmed signed body hash.
    /// This grants neither a commit nor any other object.
    PublicRelease {
        collection: CollectionId,
        head: HeadHash,
        page: PublicReleasePage,
    },
    Object(Cid),
    Shard(ShardId),
    ShardObjects(ShardId, Vec<Cid>),
    ManifestPage(Cid),
    Recovery(Cid, Option<u8>),
    Inventory,
}

pub struct ShareRequest<'a> {
    pub caller: Option<&'a PeerId>,
    pub role: ClientRole,
    pub operation: &'a OperationId,
    pub resource: ShareResource,
}

#[derive(Clone, Copy)]
pub struct ShareLimits {
    pub max_request_bytes: usize,
    pub max_response_bytes: usize,
    pub max_stream_bytes: u64,
    pub max_concurrent: usize,
}

pub(crate) struct Share {
    pub listener: SessionAcceptor,
    limits: ShareLimits,
    slots: Arc<Semaphore>,
    permit: Box<dyn Fn(ShareRequest<'_>) -> Option<Permission> + Send + Sync>,
}

impl Share {
    fn new(
        listener: SessionAcceptor,
        limits: ShareLimits,
        permit: impl Fn(ShareRequest<'_>) -> Option<Permission> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            listener,
            limits,
            slots: Arc::new(Semaphore::new(limits.max_concurrent)),
            permit: Box::new(permit),
        })
    }
}

impl Host {
    /// Authorize only durable public `GetObject` calls on this host's supplied
    /// public-direct session acceptor. No socket is opened and no collection
    /// identity is required. Register [`Self::peer_handler`] after opting in.
    ///
    /// `permit` must grant the exact requested CID on every call, including
    /// reuse. Return `None` to deny before lookup. Withdrawal, grant expiry,
    /// revocation and host shutdown interrupt pending reads.
    pub fn with_public_object_share(
        self,
        listener: SessionAcceptor,
        limits: ShareLimits,
        permit: impl Fn(ShareRequest<'_>) -> Option<Permission> + Send + Sync + 'static,
    ) -> Result<Self, TransportError> {
        self.with_public_share(listener, limits, None, permit)
    }

    /// Opt into anonymous public-direct reads of one verified release proof.
    /// Grant each [`ShareResource::PublicRelease`] page separately, including
    /// historical steps. Permit [`ShareResource::Object`] only for exact,
    /// separately approved CIDs. No inventory, listener startup or automatic
    /// inclusion of future releases, ancestors, archives or file trees.
    pub fn with_public_release_share(
        self,
        listener: SessionAcceptor,
        limits: ShareLimits,
        release: PublicRelease,
        permit: impl Fn(ShareRequest<'_>) -> Option<Permission> + Send + Sync + 'static,
    ) -> Result<Self, TransportError> {
        self.with_public_share(listener, limits, Some(Arc::new(release)), permit)
    }

    fn with_public_share(
        mut self,
        listener: SessionAcceptor,
        limits: ShareLimits,
        release: Option<Arc<PublicRelease>>,
        permit: impl Fn(ShareRequest<'_>) -> Option<Permission> + Send + Sync + 'static,
    ) -> Result<Self, TransportError> {
        let server = listener.server();
        if self.config.policy != FormatPolicy::DurableOnly
            || server.scope != ContactScope::PublicDirect
            || server.role != ServingRole::Server
            || server.peer_id != self.config.local_peer_id
            || self.peer_handler.scope.is_some()
        {
            return Err(TransportError::Rejected);
        }
        let scope = InboundScope::Public {
            share: Share::new(listener, limits, permit),
            cancel: self.cancellation_token(),
            release,
        };
        Arc::make_mut(&mut self.peer_handler).scope = Some(scope);
        Ok(self)
    }
}

impl CollectionScope {
    /// Explicit local consent. Return `None` for anything not confirmed for
    /// this caller. Revoke the returned grant to stop in-flight work, or
    /// [`SessionAcceptor::withdraw`] to close this listener and every session.
    pub fn with_share(
        mut self,
        listener: SessionAcceptor,
        limits: ShareLimits,
        permit: impl Fn(ShareRequest<'_>) -> Option<Permission> + Send + Sync + 'static,
    ) -> Result<Self, TransportError> {
        if listener.server().scope != self.pool || self.share.is_some() {
            return Err(TransportError::Rejected);
        }
        self.share = Some(Share::new(listener, limits, permit));
        Ok(self)
    }
}

pub(super) fn operation_role(op: &OperationId) -> ClientRole {
    if op == &OP_ANNOUNCE_ROOT || op == &OP_ANNOUNCE_SHARD {
        ClientRole::Publisher
    } else {
        ClientRole::Reader
    }
}

pub(super) fn check_operation(
    session: &VerifiedSession,
    op: &OperationId,
) -> Result<(), TransportError> {
    if operation_role(op) != session.client_role()
        || (session.caller().is_none() && op != &OP_GET_OBJECT)
    {
        return Err(TransportError::Rejected);
    }
    Ok(())
}

fn resource(
    op: &OperationId,
    payload: &[u8],
    policy: FormatPolicy,
) -> Result<ShareResource, TransportError> {
    let reject = |_: PeerWireError| TransportError::Rejected;
    Ok(if is_collection_control_operation(op) {
        ShareResource::Collection(
            CollectionRequest::decode(op, payload, policy)
                .map_err(reject)?
                .0,
        )
    } else if op == &OP_GET_OBJECT {
        ShareResource::Object(
            decode_get_object_request_with_policy(payload, policy)
                .map_err(reject)?
                .into_cid(),
        )
    } else if op == &OP_HAS_OBJECT {
        ShareResource::Object(
            decode_has_object_request_with_policy(payload, policy)
                .map_err(reject)?
                .into_cid(),
        )
    } else if op == &OP_ANNOUNCE_ROOT {
        ShareResource::Object(
            decode_announce_root_request_with_policy(payload, policy)
                .map_err(reject)?
                .into_root_cid(),
        )
    } else if op == &OP_HAS_SHARD {
        ShareResource::Shard(
            decode_has_shard_request_with_policy(payload, policy)
                .map_err(reject)?
                .into_shard_id(),
        )
    } else if op == &OP_ANNOUNCE_SHARD {
        ShareResource::Shard(
            decode_announce_shard_request_with_policy(payload, policy)
                .map_err(reject)?
                .into_shard_id(),
        )
    } else if op == &OP_GET_SHARD_DESCRIPTOR {
        ShareResource::Shard(
            decode_get_shard_descriptor_request_with_policy(payload, policy)
                .map_err(reject)?
                .into_shard_id(),
        )
    } else if op == &OP_GET_MANIFEST_PAGE {
        ShareResource::ManifestPage(
            decode_get_manifest_page_request_with_policy(payload, policy)
                .map_err(reject)?
                .into_page_cid(),
        )
    } else if op == &OP_GET_SHARD_OBJECTS {
        let (shard, cids) = decode_get_shard_objects_request_with_policy(payload, policy)
            .map_err(reject)?
            .into_parts();
        ShareResource::ShardObjects(shard, cids)
    } else if op == &OP_GET_RECOVERY_RECORD || op == &OP_GET_RECOVERY_FRAGMENT {
        let (cid, index) = crate::recovery::decode_request(op, payload, policy)?;
        ShareResource::Recovery(cid, index)
    } else if op == &OP_LIST_ROOTS || op == &OP_LIST_SHARDS {
        ShareResource::Inventory
    } else {
        return Err(TransportError::Rejected);
    })
}

pub(crate) struct CallPermit {
    validity: SessionValidity,
    limits: ShareLimits,
    slot: OwnedSemaphorePermit,
}

impl InboundScope {
    pub(crate) fn admit(
        &self,
        ctx: &PeerContext,
        op: &OperationId,
        payload: &Bytes,
        stream: bool,
        policy: FormatPolicy,
    ) -> Result<CallPermit, TransportError> {
        let (share, cancel, collection, release) = match self {
            Self::Collection(service) => (
                service.share.as_ref().ok_or(TransportError::Rejected)?,
                &service.access.cancel,
                Some(&service.access.id),
                None,
            ),
            Self::Public {
                share,
                cancel,
                release,
            } => {
                if stream
                    || policy != FormatPolicy::DurableOnly
                    || (op != &OP_GET_OBJECT && op != &OP_GET_PUBLIC_RELEASE)
                {
                    return Err(TransportError::Rejected);
                }
                (share, cancel, None, release.as_ref())
            }
        };
        let session = ctx.admitted_by(&share.listener)?;
        let validity = session.for_call()?;
        if stream != (op == &OP_GET_SHARD_OBJECTS)
            || (stream && share.limits.max_stream_bytes == 0)
            || (!stream && share.limits.max_response_bytes == 0)
            || payload.len()
                > share
                    .limits
                    .max_request_bytes
                    .min(DEFAULT_MAX_REQUEST_BYTES)
        {
            return Err(TransportError::Rejected);
        }
        let resource = if op == &OP_GET_PUBLIC_RELEASE {
            let release = release.ok_or(TransportError::Rejected)?;
            if session.client_role() != ClientRole::Reader || session.caller().is_some() {
                return Err(TransportError::Rejected);
            }
            ShareResource::PublicRelease {
                collection: release.collection_id().clone(),
                head: release.head_hash().clone(),
                page: release.selection(payload)?,
            }
        } else {
            check_operation(session, op)?;
            resource(op, payload, policy)?
        };
        if matches!(&resource, ShareResource::Collection(id) if Some(id) != collection) {
            return Err(TransportError::Rejected);
        }
        let grant = (share.permit)(ShareRequest {
            caller: session.caller(),
            role: session.client_role(),
            operation: op,
            resource,
        })
        .ok_or(TransportError::Rejected)?;
        let validity = validity
            .cancelled_by(cancel.clone())
            .cancelled_by(ctx.cancel().clone())
            .limited_by(grant);
        validity.check()?;
        let slot = share
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| TransportError::Overloaded)?;
        Ok(CallPermit {
            validity,
            limits: share.limits,
            slot,
        })
    }
}

impl CallPermit {
    pub(crate) async fn request(
        self,
        work: impl Future<Output = Result<Bytes, TransportError>>,
    ) -> Result<RequestReply, TransportError> {
        let bytes = self.validity.guard(work).await?;
        if bytes.len() > self.limits.max_response_bytes {
            return Err(TransportError::Rejected);
        }
        self.validity.check()?;
        Ok(RequestReply::new(bytes)
            .with_validity(self.validity)
            .with_guard(self.slot))
    }

    pub(crate) async fn stream(
        self,
        work: impl Future<Output = Result<BoxChunkStream, TransportError>>,
    ) -> Result<BoxChunkStream, TransportError> {
        let inner = self.validity.guard(work).await?;
        Ok(self
            .validity
            .guard_stream(BoxChunkStream::new(SharedStream {
                inner,
                remaining: self.limits.max_stream_bytes,
                _slot: self.slot,
            })))
    }
}

struct SharedStream {
    inner: BoxChunkStream,
    remaining: u64,
    _slot: OwnedSemaphorePermit,
}

impl ChunkStream for SharedStream {
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, TransportError>>> {
        let item = self.inner.poll_next(cx);
        if let Poll::Ready(Some(Ok(chunk))) = &item {
            self.remaining = self
                .remaining
                .checked_sub(chunk.len() as u64)
                .ok_or(TransportError::Rejected)?;
        }
        item
    }
}
