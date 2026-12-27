//! Caller/peer fetch seam ([`ShardFetchSource`]) for local shard admission and
//! in-place repair (ADR 0006, ADR 0014).
//!
//! Keeps shard admission decoupled from any specific peer wire transport so:
//! - Stage 2 local admission can pull missing/corrupt edition objects over
//!   existing `OP_GET_OBJECT` peer transport (`PeerObjectShardFetchSource`) or
//!   contract doubles, and
//! - downstream bare-`ShardId` peer wire ops and chunked shard streams (`#96`)
//!   plug directly into the same five-stage admission pipeline.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use collective_object::{Cid, FormatPolicy, ShardId};
use collective_runtime::{BoxFuture, CancellationToken, DurationNs};
use collective_transport::{Bytes, CallOptions, PeerId, PeerTransport, TransportError};

use crate::shard::ShardFetchPipeline;
use crate::shard::error::ShardFetchError;
use crate::wire::{GetObjectRequest, OP_GET_OBJECT, encode_get_object_request_with_policy};

/// Request metadata passed to [`ShardFetchSource`] methods.
///
/// `max_item_bytes` is always set to the format's normative record ceiling
/// (`max_descriptor_bytes`, `max_manifest_page_bytes`, or
/// `max_raw_object_bytes`) — **never** narrowed to untrusted manifest
/// `raw_byte_length` or remaining `delta_bytes` (ADR 0014 Stage 3).
#[derive(Clone, Debug)]
pub struct ShardFetchRequest {
    /// Target `ShardId` being admitted or repaired.
    pub shard_id: ShardId,
    /// Normative wire byte ceiling for each returned record/object item.
    pub max_item_bytes: usize,
    /// Zero-based retry attempt counter for this fetch (`0` = first attempt).
    pub attempt: u32,
    /// Peers already excluded for this fetch attempt (either penalized for a
    /// provable peer fault in this admission or already tried with
    /// `NotFound`/`Unreachable` for the current item).
    pub excluded_peers: BTreeSet<PeerId>,
    /// Cooperative cancellation token combining caller cancellation and host
    /// shutdown.
    pub cancel: CancellationToken,
}

/// Raw unverified bytes returned for one descriptor or manifest page fetch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchedShardRecord {
    /// Optional logical peer that served `raw_bytes` (used for fault
    /// attribution without ever penalizing honest peers on publisher faults).
    pub peer: Option<PeerId>,
    /// Raw unverified bytes received from the source.
    pub raw_bytes: Bytes,
}

impl FetchedShardRecord {
    /// Construct a [`FetchedShardRecord`] from an optional peer and raw bytes.
    #[must_use]
    pub fn new(peer: Option<PeerId>, raw_bytes: impl Into<Bytes>) -> Self {
        Self {
            peer,
            raw_bytes: raw_bytes.into(),
        }
    }
}

/// One raw unverified edition object delivered by
/// [`ShardFetchSource::fetch_objects`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchedShardObject {
    /// Bare [`Cid`] claimed by the serving peer for `raw_bytes`.
    pub cid: Cid,
    /// Raw unverified object bytes received from the serving peer.
    pub raw_bytes: Bytes,
}

impl FetchedShardObject {
    /// Construct a [`FetchedShardObject`].
    #[must_use]
    pub fn new(cid: Cid, raw_bytes: impl Into<Bytes>) -> Self {
        Self {
            cid,
            raw_bytes: raw_bytes.into(),
        }
    }
}

/// Batch of raw unverified edition objects returned by one
/// [`ShardFetchSource::fetch_objects`] call (single-object pull or multi-object
/// stream chunk).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchedShardObjectBatch {
    /// Optional logical peer that served this batch.
    pub peer: Option<PeerId>,
    /// Raw unverified `(cid, raw_bytes)` items delivered in this batch.
    pub items: Vec<FetchedShardObject>,
}

impl FetchedShardObjectBatch {
    /// Construct a single-object [`FetchedShardObjectBatch`].
    #[must_use]
    pub fn single(peer: Option<PeerId>, cid: Cid, raw_bytes: impl Into<Bytes>) -> Self {
        Self {
            peer,
            items: vec![FetchedShardObject::new(cid, raw_bytes)],
        }
    }

    /// Construct a multi-object [`FetchedShardObjectBatch`].
    #[must_use]
    pub const fn batch(peer: Option<PeerId>, items: Vec<FetchedShardObject>) -> Self {
        Self { peer, items }
    }

    pub(super) fn wire_bytes(&self) -> u64 {
        self.items.iter().fold(0u64, |total, item| {
            total.saturating_add(item.raw_bytes.len() as u64)
        })
    }
}

/// Runtime-neutral async fetch seam supplying unverified raw shard
/// descriptors, manifest pages, and missing/corrupt edition objects to
/// [`crate::Host::admit_shard`] (ADR 0006, ADR 0014).
pub trait ShardFetchSource: Send + Sync {
    /// Fetch raw unverified `ShardDescriptor` bytes for `shard_id`.
    fn fetch_descriptor<'a>(
        &'a self,
        shard_id: &'a ShardId,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>>;

    /// Fetch raw unverified `ManifestPage` bytes for `page_cid`.
    fn fetch_manifest_page<'a>(
        &'a self,
        page_cid: &'a Cid,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>>;

    /// Opt into the two-provider transfer experiment. Return fresh, peer-bound
    /// sources for this admission only. They replace this source's object
    /// pulls, not its descriptor or manifest fetches. By default the host
    /// makes one `fetch_objects` call at a time.
    fn object_pipeline(&self) -> Option<ShardFetchPipeline<'_>> {
        None
    }

    /// Fetch raw unverified edition objects for one or more pending bare
    /// `cids` (all members of `M(S)` that are absent or locally corrupted).
    ///
    /// Implementations may serve one object per call (such as single-object
    /// `OP_GET_OBJECT` pulls) or a multi-object batch/stream chunk. The host
    /// rejects any item whose `cid` is absent from `M(S)` (unsolicited) or
    /// already satisfied (duplicate) as a serving-peer `MalformedResponse`,
    /// enforces normative `max_raw_object_bytes`, verifies raw CID hashes
    /// before `raw_byte_length`, and retries remaining CIDs within bounded
    /// wire and retry caps.
    fn fetch_objects<'a>(
        &'a self,
        cids: &'a [Cid],
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardObjectBatch, ShardFetchError>>;
}

impl<T: ShardFetchSource + ?Sized> ShardFetchSource for &T {
    fn object_pipeline(&self) -> Option<ShardFetchPipeline<'_>> {
        (**self).object_pipeline()
    }

    fn fetch_descriptor<'a>(
        &'a self,
        shard_id: &'a ShardId,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        (**self).fetch_descriptor(shard_id, request)
    }

    fn fetch_manifest_page<'a>(
        &'a self,
        page_cid: &'a Cid,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        (**self).fetch_manifest_page(page_cid, request)
    }

    fn fetch_objects<'a>(
        &'a self,
        cids: &'a [Cid],
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardObjectBatch, ShardFetchError>> {
        (**self).fetch_objects(cids, request)
    }
}

impl<T: ShardFetchSource + ?Sized> ShardFetchSource for Arc<T> {
    fn object_pipeline(&self) -> Option<ShardFetchPipeline<'_>> {
        (**self).object_pipeline()
    }

    fn fetch_descriptor<'a>(
        &'a self,
        shard_id: &'a ShardId,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        (**self).fetch_descriptor(shard_id, request)
    }

    fn fetch_manifest_page<'a>(
        &'a self,
        page_cid: &'a Cid,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        (**self).fetch_manifest_page(page_cid, request)
    }

    fn fetch_objects<'a>(
        &'a self,
        cids: &'a [Cid],
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardObjectBatch, ShardFetchError>> {
        (**self).fetch_objects(cids, request)
    }
}

/// [`ShardFetchSource`] adapter combining caller-supplied raw descriptor and
/// manifest page bytes with live `OP_GET_OBJECT` pulls over a host's injected
/// [`PeerTransport`].
///
/// Delivers raw unverified `OP_GET_OBJECT` wire bytes directly into Stage 3's
/// verification pipeline with `CallOptions::max_response_bytes =
/// request.max_item_bytes` (normative `max_raw_object_bytes`) so CID hash
/// verification, `raw_byte_length` publisher checks, and Stage 4 structural
/// envelope auditing (including `UnknownChildren`) run in exact ADR 0014 order.
pub struct PeerObjectShardFetchSource {
    descriptors: BTreeMap<ShardId, Bytes>,
    manifest_pages: BTreeMap<Cid, Bytes>,
    metadata_peer: Option<PeerId>,
    transport: Arc<dyn PeerTransport>,
    known_peers: Arc<Mutex<Vec<PeerId>>>,
    request_timeout: DurationNs,
    policy: FormatPolicy,
}

impl PeerObjectShardFetchSource {
    /// Construct a [`PeerObjectShardFetchSource`] with caller-supplied raw
    /// descriptor and manifest page maps backed by `transport` for edition
    /// objects.
    #[must_use]
    pub fn new(
        descriptors: BTreeMap<ShardId, Bytes>,
        manifest_pages: BTreeMap<Cid, Bytes>,
        transport: Arc<dyn PeerTransport>,
        known_peers: Arc<Mutex<Vec<PeerId>>>,
        request_timeout: DurationNs,
        policy: FormatPolicy,
    ) -> Self {
        Self {
            descriptors,
            manifest_pages,
            metadata_peer: None,
            transport,
            known_peers,
            request_timeout,
            policy,
        }
    }

    /// Optionally tag descriptor and manifest-page deliveries with a logical
    /// [`PeerId`].
    #[must_use]
    pub fn with_metadata_peer(mut self, peer: PeerId) -> Self {
        self.metadata_peer = Some(peer);
        self
    }

    fn select_peer(&self, excluded: &BTreeSet<PeerId>, attempt: u32) -> Option<PeerId> {
        let peers = self
            .known_peers
            .lock()
            .expect("peer object shard fetch known_peers lock poisoned");
        let eligible: Vec<&PeerId> = peers.iter().filter(|p| !excluded.contains(*p)).collect();
        if eligible.is_empty() {
            return None;
        }
        let idx = (attempt as usize) % eligible.len();
        Some(eligible[idx].clone())
    }
}

impl ShardFetchSource for PeerObjectShardFetchSource {
    fn fetch_descriptor<'a>(
        &'a self,
        shard_id: &'a ShardId,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        Box::pin(async move {
            if request.cancel.is_cancelled() {
                return Err(ShardFetchError::transport(TransportError::Cancelled));
            }
            match self.descriptors.get(shard_id) {
                Some(bytes) => Ok(FetchedShardRecord::new(
                    self.metadata_peer.clone(),
                    bytes.clone(),
                )),
                None => Err(ShardFetchError::new(
                    self.metadata_peer.clone(),
                    TransportError::NotFound,
                )),
            }
        })
    }

    fn fetch_manifest_page<'a>(
        &'a self,
        page_cid: &'a Cid,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        Box::pin(async move {
            if request.cancel.is_cancelled() {
                return Err(ShardFetchError::transport(TransportError::Cancelled));
            }
            match self.manifest_pages.get(page_cid) {
                Some(bytes) => Ok(FetchedShardRecord::new(
                    self.metadata_peer.clone(),
                    bytes.clone(),
                )),
                None => Err(ShardFetchError::new(
                    self.metadata_peer.clone(),
                    TransportError::NotFound,
                )),
            }
        })
    }

    fn fetch_objects<'a>(
        &'a self,
        cids: &'a [Cid],
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardObjectBatch, ShardFetchError>> {
        Box::pin(async move {
            if request.cancel.is_cancelled() {
                return Err(ShardFetchError::transport(TransportError::Cancelled));
            }
            let Some(cid) = cids.first() else {
                return Ok(FetchedShardObjectBatch::batch(None, Vec::new()));
            };
            let Some(peer) = self.select_peer(&request.excluded_peers, request.attempt) else {
                return Err(ShardFetchError::transport(TransportError::Unreachable));
            };
            let payload = encode_get_object_request_with_policy(
                &GetObjectRequest::new(cid.clone()),
                self.policy,
            )
            .map_err(|_| ShardFetchError::from_peer(peer.clone(), TransportError::Rejected))?;
            let call_opts = CallOptions::new(self.request_timeout, request.max_item_bytes)
                .with_idempotent(true)
                .with_cancel(request.cancel);
            match self
                .transport
                .request(&peer, OP_GET_OBJECT, payload, call_opts)
                .await
            {
                Ok(raw_bytes) => Ok(FetchedShardObjectBatch::single(
                    Some(peer),
                    cid.clone(),
                    raw_bytes,
                )),
                Err(err) => Err(ShardFetchError::from_peer(peer, err)),
            }
        })
    }
}
