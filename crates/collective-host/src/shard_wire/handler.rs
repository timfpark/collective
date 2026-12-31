//! Read-only inbound [`crate::HostPeerHandler`] dispatch for bare-`ShardId`
//! peer wire operations and lazy pull-based `OP_GET_SHARD_OBJECTS` streaming
//! (ADRs 0003, 0005, 0006, 0009, and 0014).
//!
//! Security and durability invariants:
//! - Never mutates, deletes, pins, unpins, or flushes [`LocalStore`] on behalf
//!   of remote peers.
//! - Advertises a [`ShardId`] on `OP_HAS_SHARD` and `OP_LIST_SHARDS` **only**
//!   when it is verified structurally complete AND durably flushed across all
//!   shard metadata and owned objects (ADR 0014 Rule 3).
//! - Rejects `OP_GET_SHARD_OBJECTS` requests asking for any CID outside `M(S)`
//!   with [`TransportError::Rejected`], and never serves unflushed,
//!   quarantined, or locally corrupted (`CorruptLocalData`) metadata or objects.

use std::collections::VecDeque;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll};

use collective_object::{Cid, FormatPolicy, ObjectBounds, ShardBounds, ShardId};
use collective_runtime::{BoxFuture, CancellationToken, Either, select_biased};
use collective_storage::{
    LocalStore, LocalStoreError, ShardVerificationError,
    verify_shard_structural_in_store_with_policy,
};
use collective_transport::{
    BoxChunkStream, Bytes, ChunkStream, OperationId, PeerContext, TransportError,
};

use crate::peer::{HostPeerHandler, map_local_store_read_error};
use crate::shard::intake::verify_page_cid_within_bounds;
use crate::shard::metadata::{
    RetainedShardRecord, SHARD_DESCRIPTORS_NAMESPACE, SHARD_MANIFEST_PAGES_NAMESPACE,
    SHARD_QUARANTINE_NAMESPACE, SHARD_RETENTION_NAMESPACE, decode_shard_id_key,
};
use crate::shard::release::{ArcPageLookup, LoadShardMetadataError, load_local_shard_metadata};
use crate::shard::state::ShardHostState;
use crate::shard_wire::codec::{
    AnnounceShardResponse, HasShardResponse, ListShardsResponse, MAX_LIST_SHARDS_ENTRIES,
    OP_ANNOUNCE_SHARD, OP_GET_MANIFEST_PAGE, OP_GET_SHARD_DESCRIPTOR, OP_GET_SHARD_OBJECTS,
    OP_HAS_SHARD, OP_LIST_SHARDS, decode_announce_shard_request_with_policy,
    decode_get_manifest_page_request_with_policy, decode_get_shard_descriptor_request_with_policy,
    decode_has_shard_request_with_policy, decode_list_shards_request_with_policy,
    encode_announce_shard_response_with_policy, encode_get_manifest_page_response_from_arc,
    encode_get_shard_descriptor_response_from_arc, encode_has_shard_response_with_policy,
    encode_list_shards_response_with_policy,
};
use crate::shard_wire::stream_codec::{
    decode_get_shard_objects_request_with_policy, encode_shard_object_stream_frame,
};

pub(crate) enum ShardCheckError {
    Cancelled,
    LocalStore(LocalStoreError),
}

pub(crate) async fn is_shard_quarantined_in_store<S: LocalStore + ?Sized>(
    store: &S,
    shard_id: &ShardId,
    shard_state: Option<&ShardHostState>,
) -> Result<bool, LocalStoreError> {
    if shard_state.is_some_and(|state| state.get_quarantined(shard_id).is_some()) {
        return Ok(true);
    }
    match store
        .get_metadata(&SHARD_QUARANTINE_NAMESPACE, shard_id.as_canonical_bytes())
        .await
    {
        Ok(Some(_)) => Ok(true),
        Ok(None) => Ok(false),
        // Fail closed on corrupt quarantine metadata: never advertise or serve.
        Err(LocalStoreError::CorruptLocalData(_)) => Ok(true),
        Err(err) => Err(err),
    }
}

/// Audit all four ADR 0014 claims for `shard_id` strictly on local durable
/// state without mutating `LocalStore`.
///
/// Returns `Ok(true)` **only** when `shard_id` is:
/// 1. not quarantined (in memory or in `SHARD_QUARANTINE_NAMESPACE`),
/// 2. not unflushed in volatile `ShardHostState`,
/// 3. backed by durable (`LocalStore::is_metadata_durable`) retention,
///    descriptor, and complete canonical manifest page records,
/// 4. structurally complete (`CompleteCopy` or `WholeShard`, never
///    `Incomplete` or `UnknownChildren`), and
/// 5. backed by `LocalStore::is_object_durable == true` for every owned object
///    in `M(S)`.
pub(crate) async fn verify_durable_complete_shard<S: LocalStore>(
    store: &S,
    shard_id: &ShardId,
    shard_bounds: &ShardBounds,
    object_bounds: &ObjectBounds,
    policy: FormatPolicy,
    shard_state: Option<&ShardHostState>,
    cancel: &CancellationToken,
) -> Result<bool, ShardCheckError> {
    if cancel.is_cancelled() {
        return Err(ShardCheckError::Cancelled);
    }

    if is_shard_quarantined_in_store(store, shard_id, shard_state)
        .await
        .map_err(ShardCheckError::LocalStore)?
    {
        return Ok(false);
    }
    if shard_state.is_some_and(|state| state.is_unflushed(shard_id)) {
        return Ok(false);
    }

    let key = shard_id.as_canonical_bytes();
    match store
        .is_metadata_durable(&SHARD_RETENTION_NAMESPACE, key)
        .await
    {
        Ok(true) => {}
        Ok(false)
        | Err(LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_)) => {
            return Ok(false);
        }
        Err(err) => return Err(ShardCheckError::LocalStore(err)),
    }
    match store.get_metadata(&SHARD_RETENTION_NAMESPACE, key).await {
        Ok(Some(ret_bytes)) => {
            if RetainedShardRecord::decode(&ret_bytes).is_err() {
                return Ok(false);
            }
        }
        Ok(None) | Err(LocalStoreError::CorruptLocalData(_)) => return Ok(false),
        Err(err) => return Err(ShardCheckError::LocalStore(err)),
    }

    match store
        .is_metadata_durable(&SHARD_DESCRIPTORS_NAMESPACE, key)
        .await
    {
        Ok(true) => {}
        Ok(false)
        | Err(LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_)) => {
            return Ok(false);
        }
        Err(err) => return Err(ShardCheckError::LocalStore(err)),
    }

    let loaded =
        match load_local_shard_metadata(store, shard_id, shard_bounds, policy, cancel).await {
            Ok(loaded) => loaded,
            Err(LoadShardMetadataError::ShutDown) => return Err(ShardCheckError::Cancelled),
            Err(LoadShardMetadataError::Missing { .. } | LoadShardMetadataError::Corrupt(_)) => {
                return Ok(false);
            }
            Err(LoadShardMetadataError::LocalStore(err)) => {
                return Err(ShardCheckError::LocalStore(err));
            }
        };

    for page_cid in loaded.manifest_pages.keys() {
        if cancel.is_cancelled() {
            return Err(ShardCheckError::Cancelled);
        }
        match store
            .is_metadata_durable(
                &SHARD_MANIFEST_PAGES_NAMESPACE,
                page_cid.as_canonical_bytes(),
            )
            .await
        {
            Ok(true) => {}
            Ok(false)
            | Err(LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_)) => {
                return Ok(false);
            }
            Err(err) => return Err(ShardCheckError::LocalStore(err)),
        }
    }

    if cancel.is_cancelled() {
        return Err(ShardCheckError::Cancelled);
    }

    let structural_report = match verify_shard_structural_in_store_with_policy(
        &loaded.descriptor,
        &ArcPageLookup(&loaded.manifest_pages),
        store,
        shard_bounds,
        object_bounds,
        policy,
    )
    .await
    {
        Ok(report) => report,
        Err(ShardVerificationError::LocalStore(err))
            if !matches!(
                err,
                LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_)
            ) =>
        {
            return Err(ShardCheckError::LocalStore(err));
        }
        Err(_) => return Ok(false),
    };

    if !structural_report.is_structurally_complete() {
        return Ok(false);
    }

    for entry in loaded.verified_manifest.entries() {
        if cancel.is_cancelled() {
            return Err(ShardCheckError::Cancelled);
        }
        match store.is_object_durable(entry.object_cid()).await {
            Ok(true) => {}
            Ok(false)
            | Err(LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_)) => {
                return Ok(false);
            }
            Err(err) => return Err(ShardCheckError::LocalStore(err)),
        }
    }

    Ok(true)
}

impl<S: LocalStore + 'static> HostPeerHandler<S> {
    pub(crate) async fn acquire_read_gate(
        &self,
        cancel: &CancellationToken,
    ) -> Result<Option<collective_runtime::SemaphorePermit<'_>>, TransportError> {
        let Some(gate) = &self.storage_write_gate else {
            return Ok(None);
        };
        match select_biased(pin!(cancel.cancelled()), pin!(gate.acquire())).await {
            Either::First(()) | Either::Second(Err(_)) => Err(TransportError::Cancelled),
            Either::Second(Ok(permit)) => Ok(Some(permit)),
        }
    }

    /// Dispatch bare-`ShardId` bounded request-response operations.
    ///
    /// Returns `Some(result)` when `op` is a recognized shard request
    /// operation, or `None` if `op` is not handled here.
    pub(crate) async fn handle_shard_request(
        &self,
        ctx: &PeerContext,
        op: &OperationId,
        payload: Bytes,
    ) -> Option<Result<Bytes, TransportError>> {
        if op == &OP_HAS_SHARD {
            return Some(self.handle_has_shard(ctx, &payload).await);
        }
        if op == &OP_LIST_SHARDS {
            return Some(self.handle_list_shards(ctx, &payload).await);
        }
        if op == &OP_ANNOUNCE_SHARD {
            return Some(self.handle_announce_shard(ctx, &payload).await);
        }
        if op == &OP_GET_SHARD_DESCRIPTOR {
            return Some(self.handle_get_shard_descriptor(ctx, &payload).await);
        }
        if op == &OP_GET_MANIFEST_PAGE {
            return Some(self.handle_get_manifest_page(ctx, &payload).await);
        }
        None
    }

    /// Dispatch bare-`ShardId` chunked stream operations
    /// (`OP_GET_SHARD_OBJECTS`).
    pub(crate) async fn handle_shard_stream(
        &self,
        ctx: &PeerContext,
        op: &OperationId,
        payload: Bytes,
    ) -> Result<BoxChunkStream, TransportError> {
        if op != &OP_GET_SHARD_OBJECTS {
            return Err(TransportError::Rejected);
        }

        let request = decode_get_shard_objects_request_with_policy(&payload, self.policy)
            .map_err(|_| TransportError::Rejected)?;
        let shard_id = request.shard_id();

        let _permit = self.acquire_read_gate(ctx.cancel()).await?;
        if ctx.is_cancelled() {
            return Err(TransportError::Cancelled);
        }

        if is_shard_quarantined_in_store(self.store.as_ref(), shard_id, self.shard_state.as_deref())
            .await
            .map_err(map_local_store_read_error)?
            || self
                .shard_state
                .as_deref()
                .is_some_and(|state| state.is_unflushed(shard_id))
        {
            return Err(TransportError::NotFound);
        }

        let key = shard_id.as_canonical_bytes();
        let ret_durable = self
            .store
            .is_metadata_durable(&SHARD_RETENTION_NAMESPACE, key)
            .await
            .map_err(map_local_store_read_error)?;
        let desc_durable = self
            .store
            .is_metadata_durable(&SHARD_DESCRIPTORS_NAMESPACE, key)
            .await
            .map_err(map_local_store_read_error)?;
        if !ret_durable || !desc_durable {
            return Err(TransportError::NotFound);
        }

        match self
            .store
            .get_metadata(&SHARD_RETENTION_NAMESPACE, key)
            .await
            .map_err(map_local_store_read_error)?
        {
            Some(bytes) if RetainedShardRecord::decode(&bytes).is_ok() => {}
            _ => return Err(TransportError::NotFound),
        }

        let loaded = match load_local_shard_metadata(
            self.store.as_ref(),
            shard_id,
            &self.shard_bounds,
            self.policy,
            ctx.cancel(),
        )
        .await
        {
            Ok(loaded) => loaded,
            Err(LoadShardMetadataError::ShutDown) => return Err(TransportError::Cancelled),
            Err(LoadShardMetadataError::Missing { .. } | LoadShardMetadataError::Corrupt(_)) => {
                return Err(TransportError::NotFound);
            }
            Err(LoadShardMetadataError::LocalStore(err)) => {
                return Err(map_local_store_read_error(err));
            }
        };

        for page_cid in loaded.manifest_pages.keys() {
            if !self
                .store
                .is_metadata_durable(
                    &SHARD_MANIFEST_PAGES_NAMESPACE,
                    page_cid.as_canonical_bytes(),
                )
                .await
                .map_err(map_local_store_read_error)?
            {
                return Err(TransportError::NotFound);
            }
        }

        // Reject any requested CID absent from M(S) so a blind host never
        // serves arbitrary out-of-manifest objects under a ShardId query.
        for cid in request.cids() {
            if loaded.verified_manifest.get_entry(cid).is_none() {
                return Err(TransportError::Rejected);
            }
        }

        // Require at least one requested object to be durably available before
        // opening a stream (avoiding empty-stream opens when all requested
        // objects suffered local bit-rot or absence).
        let mut any_durable = false;
        for cid in request.cids() {
            if ctx.is_cancelled() {
                return Err(TransportError::Cancelled);
            }
            match self.store.is_object_durable(cid).await {
                Ok(true) => {
                    any_durable = true;
                    break;
                }
                Ok(false)
                | Err(LocalStoreError::UnavailableLocally | LocalStoreError::CorruptLocalData(_)) =>
                    {}
                Err(err) => return Err(map_local_store_read_error(err)),
            }
        }
        if !any_durable {
            return Err(TransportError::NotFound);
        }

        // Release write-gate permit before returning the pull-based stream.
        drop(_permit);

        let (_, cids) = request.into_parts();
        let stream_cancel = ctx.cancel().child_token();
        let chunk_stream =
            ShardObjectsChunkStream::new(Arc::clone(&self.store), cids, stream_cancel.clone());
        Ok(BoxChunkStream::with_cancel_token(
            chunk_stream,
            stream_cancel,
        ))
    }

    async fn handle_has_shard(
        &self,
        ctx: &PeerContext,
        payload: &[u8],
    ) -> Result<Bytes, TransportError> {
        let request = decode_has_shard_request_with_policy(payload, self.policy)
            .map_err(|_| TransportError::Rejected)?;

        let _permit = self.acquire_read_gate(ctx.cancel()).await?;
        let durable_complete = verify_durable_complete_shard(
            self.store.as_ref(),
            request.shard_id(),
            &self.shard_bounds,
            &self.bounds,
            self.policy,
            self.shard_state.as_deref(),
            ctx.cancel(),
        )
        .await
        .map_err(|err| match err {
            ShardCheckError::Cancelled => TransportError::Cancelled,
            ShardCheckError::LocalStore(local_err) => map_local_store_read_error(local_err),
        })?;

        if ctx.is_cancelled() {
            return Err(TransportError::Cancelled);
        }

        encode_has_shard_response_with_policy(HasShardResponse::new(durable_complete), self.policy)
            .map_err(|_| TransportError::Rejected)
    }

    async fn handle_list_shards(
        &self,
        ctx: &PeerContext,
        payload: &[u8],
    ) -> Result<Bytes, TransportError> {
        let _request = decode_list_shards_request_with_policy(payload, self.policy)
            .map_err(|_| TransportError::Rejected)?;

        let _permit = self.acquire_read_gate(ctx.cancel()).await?;
        let keys = self
            .store
            .list_metadata_keys(&SHARD_RETENTION_NAMESPACE)
            .await
            .map_err(map_local_store_read_error)?;

        let mut advertised = Vec::new();
        for key in keys {
            if ctx.is_cancelled() {
                return Err(TransportError::Cancelled);
            }
            let Ok(shard_id) = decode_shard_id_key(&key) else {
                continue;
            };
            let durable_complete = verify_durable_complete_shard(
                self.store.as_ref(),
                &shard_id,
                &self.shard_bounds,
                &self.bounds,
                self.policy,
                self.shard_state.as_deref(),
                ctx.cancel(),
            )
            .await
            .map_err(|err| match err {
                ShardCheckError::Cancelled => TransportError::Cancelled,
                ShardCheckError::LocalStore(local_err) => map_local_store_read_error(local_err),
            })?;
            if durable_complete {
                advertised.push(shard_id);
                if advertised.len() >= MAX_LIST_SHARDS_ENTRIES {
                    break;
                }
            }
        }

        let response =
            ListShardsResponse::canonicalize(advertised).map_err(|_| TransportError::Rejected)?;
        if ctx.is_cancelled() {
            return Err(TransportError::Cancelled);
        }

        encode_list_shards_response_with_policy(&response, self.policy)
            .map_err(|_| TransportError::Rejected)
    }

    async fn handle_announce_shard(
        &self,
        ctx: &PeerContext,
        payload: &[u8],
    ) -> Result<Bytes, TransportError> {
        let request = decode_announce_shard_request_with_policy(payload, self.policy)
            .map_err(|_| TransportError::Rejected)?;

        let Some(shard_control) = &self.shard_control else {
            return Err(TransportError::Rejected);
        };
        if !shard_control.accepts_announced_shards() {
            return Err(TransportError::Rejected);
        }

        let shard_id = request.into_shard_id();
        let quarantined = is_shard_quarantined_in_store(
            self.store.as_ref(),
            &shard_id,
            self.shard_state.as_deref(),
        )
        .await
        .map_err(map_local_store_read_error)?;
        let accepted = if quarantined {
            false
        } else {
            shard_control.receive_remote_announcement(shard_id)
        };

        if ctx.is_cancelled() {
            return Err(TransportError::Cancelled);
        }

        encode_announce_shard_response_with_policy(
            AnnounceShardResponse::new(accepted),
            self.policy,
        )
        .map_err(|_| TransportError::Rejected)
    }

    async fn handle_get_shard_descriptor(
        &self,
        ctx: &PeerContext,
        payload: &[u8],
    ) -> Result<Bytes, TransportError> {
        let request = decode_get_shard_descriptor_request_with_policy(payload, self.policy)
            .map_err(|_| TransportError::Rejected)?;
        let shard_id = request.shard_id();

        let _permit = self.acquire_read_gate(ctx.cancel()).await?;
        if ctx.is_cancelled() {
            return Err(TransportError::Cancelled);
        }

        if is_shard_quarantined_in_store(self.store.as_ref(), shard_id, self.shard_state.as_deref())
            .await
            .map_err(map_local_store_read_error)?
            || self
                .shard_state
                .as_deref()
                .is_some_and(|state| state.is_unflushed(shard_id))
        {
            return Err(TransportError::NotFound);
        }

        let key = shard_id.as_canonical_bytes();
        let durable = self
            .store
            .is_metadata_durable(&SHARD_DESCRIPTORS_NAMESPACE, key)
            .await
            .map_err(map_local_store_read_error)?;
        if !durable {
            return Err(TransportError::NotFound);
        }

        let raw = self
            .store
            .get_metadata(&SHARD_DESCRIPTORS_NAMESPACE, key)
            .await
            .map_err(map_local_store_read_error)?
            .ok_or(TransportError::NotFound)?;

        // Never serve locally corrupted descriptor metadata.
        if shard_id
            .verify_raw_bytes_within_bounds(&raw, &self.shard_bounds, self.policy)
            .is_err()
        {
            return Err(TransportError::NotFound);
        }

        if ctx.is_cancelled() {
            return Err(TransportError::Cancelled);
        }

        Ok(encode_get_shard_descriptor_response_from_arc(raw))
    }

    async fn handle_get_manifest_page(
        &self,
        ctx: &PeerContext,
        payload: &[u8],
    ) -> Result<Bytes, TransportError> {
        let request = decode_get_manifest_page_request_with_policy(payload, self.policy)
            .map_err(|_| TransportError::Rejected)?;
        let page_cid = request.page_cid();

        let _permit = self.acquire_read_gate(ctx.cancel()).await?;
        if ctx.is_cancelled() {
            return Err(TransportError::Cancelled);
        }

        let key = page_cid.as_canonical_bytes();
        let durable = self
            .store
            .is_metadata_durable(&SHARD_MANIFEST_PAGES_NAMESPACE, key)
            .await
            .map_err(map_local_store_read_error)?;
        if !durable {
            return Err(TransportError::NotFound);
        }

        let raw = self
            .store
            .get_metadata(&SHARD_MANIFEST_PAGES_NAMESPACE, key)
            .await
            .map_err(map_local_store_read_error)?
            .ok_or(TransportError::NotFound)?;

        // Never serve locally corrupted manifest page metadata.
        if verify_page_cid_within_bounds(page_cid, &raw, &self.shard_bounds, self.policy).is_err() {
            return Err(TransportError::NotFound);
        }

        if ctx.is_cancelled() {
            return Err(TransportError::Cancelled);
        }

        Ok(encode_get_manifest_page_response_from_arc(raw))
    }
}

/// Lazy, pull-based, backpressured [`ChunkStream`] reading and framing one
/// durably stored edition object per poll from `LocalStore` (ADR 0006,
/// ADR 0014).
struct ShardObjectsChunkStream<S: LocalStore + 'static> {
    store: Arc<S>,
    remaining_cids: VecDeque<Cid>,
    cancel: CancellationToken,
    yielded_any: bool,
    in_flight: Option<BoxFuture<'static, Result<Option<Bytes>, TransportError>>>,
}

impl<S: LocalStore + 'static> ShardObjectsChunkStream<S> {
    fn new(store: Arc<S>, cids: Vec<Cid>, cancel: CancellationToken) -> Self {
        Self {
            store,
            remaining_cids: VecDeque::from(cids),
            cancel,
            yielded_any: false,
            in_flight: None,
        }
    }
}

impl<S: LocalStore + 'static> ChunkStream for ShardObjectsChunkStream<S> {
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, TransportError>>> {
        let this = self.as_mut().get_mut();
        loop {
            if this.cancel.is_cancelled() {
                this.in_flight = None;
                this.remaining_cids.clear();
                return Poll::Ready(Some(Err(TransportError::Cancelled)));
            }

            if this.in_flight.is_none() {
                let Some(cid) = this.remaining_cids.pop_front() else {
                    if !this.yielded_any {
                        this.yielded_any = true;
                        return Poll::Ready(Some(Err(TransportError::NotFound)));
                    }
                    return Poll::Ready(None);
                };
                let store = Arc::clone(&this.store);
                let cancel = this.cancel.clone();
                this.in_flight = Some(Box::pin(async move {
                    if cancel.is_cancelled() {
                        return Err(TransportError::Cancelled);
                    }
                    match store.is_object_durable(&cid).await {
                        Ok(true) => {}
                        Ok(false)
                        | Err(
                            LocalStoreError::UnavailableLocally
                            | LocalStoreError::CorruptLocalData(_),
                        ) => return Ok(None),
                        Err(err) => return Err(map_local_store_read_error(err)),
                    }
                    if cancel.is_cancelled() {
                        return Err(TransportError::Cancelled);
                    }
                    match store.get_object(&cid).await {
                        Ok(raw) => Ok(Some(encode_shard_object_stream_frame(&cid, &raw))),
                        Err(
                            LocalStoreError::UnavailableLocally
                            | LocalStoreError::CorruptLocalData(_),
                        ) => Ok(None),
                        Err(err) => Err(map_local_store_read_error(err)),
                    }
                }));
            }

            let fut = this.in_flight.as_mut().expect("in_flight initialized");
            match fut.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(Some(frame_bytes))) => {
                    this.in_flight = None;
                    this.yielded_any = true;
                    return Poll::Ready(Some(Ok(frame_bytes)));
                }
                Poll::Ready(Ok(None)) => {
                    // Object disappeared or corrupted concurrently; skip and
                    // continue serving remaining requested CIDs.
                    this.in_flight = None;
                }
                Poll::Ready(Err(err)) => {
                    this.in_flight = None;
                    this.remaining_cids.clear();
                    return Poll::Ready(Some(Err(err)));
                }
            }
        }
    }
}
