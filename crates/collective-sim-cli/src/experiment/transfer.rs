//! Both arms fetch missing objects via GetObject. The manifest arm uses
//! real host admission; the implicit arm has no inventory and must discover
//! each next CID from verified bytes, stopping at the exact graph cut.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};

use collective_host::{
    FetchedShardObjectBatch, FetchedShardRecord, Host, PeerClientError, PeerObjectShardFetchSource,
    PeerShardFetchSource, ShardAdmissionError, ShardAdmissionOptions, ShardFetchError,
    ShardFetchRequest, ShardFetchSource, ShardIntakeCaps,
};
use collective_object::{Cid, FormatPolicy, ShardId, verify_and_decode_envelope};
use collective_runtime::{BoxFuture, DurationNs, Semaphore};
use collective_sim::{SimLocalStore, SimPeerTransport};
use collective_storage::shard_index::ShardIndex;
use collective_storage::{CapacityBudget, LocalStoreError, PartitionCut, metadata_entry_bytes};
use collective_transport::{PeerId, PeerTransport, TransportError};

use super::wire::{Record, records};
use crate::runner::RunError;

// Changing stream batching as well as representation would confound the pair.
pub(crate) struct PointPull {
    metadata: PeerShardFetchSource,
    payload: PeerObjectShardFetchSource,
}

impl PointPull {
    pub(crate) fn new(
        transport: Arc<dyn PeerTransport>,
        peers: &[PeerId],
        timeout: DurationNs,
    ) -> Self {
        Self {
            metadata: PeerShardFetchSource::new(
                transport.clone(),
                peers.to_vec(),
                Vec::new(),
                timeout,
                FormatPolicy::AllowDraft,
            ),
            payload: PeerObjectShardFetchSource::new(
                BTreeMap::new(),
                BTreeMap::new(),
                transport,
                Arc::new(Mutex::new(peers.to_vec())),
                timeout,
                FormatPolicy::AllowDraft,
            ),
        }
    }
}

impl ShardFetchSource for PointPull {
    fn fetch_descriptor<'a>(
        &'a self,
        id: &'a ShardId,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        self.metadata.fetch_descriptor(id, request)
    }

    fn fetch_manifest_page<'a>(
        &'a self,
        cid: &'a Cid,
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardRecord, ShardFetchError>> {
        self.metadata.fetch_manifest_page(cid, request)
    }

    fn fetch_objects<'a>(
        &'a self,
        cids: &'a [Cid],
        request: ShardFetchRequest,
    ) -> BoxFuture<'a, Result<FetchedShardObjectBatch, ShardFetchError>> {
        self.payload.fetch_objects(cids, request)
    }
}

pub(crate) struct Node {
    pub host: Arc<Host>,
    pub store: SimLocalStore,
    pub transport: SimPeerTransport,
    pub gate: Semaphore,
}

#[derive(Debug)]
pub(crate) enum PullError {
    Unavailable,
    Capacity,
    Invalid(RunError),
}

impl PullError {
    pub(crate) fn invalid(error: impl std::fmt::Display) -> Self {
        Self::Invalid(RunError::new(error.to_string()))
    }
}

impl From<TransportError> for PullError {
    fn from(error: TransportError) -> Self {
        match error {
            TransportError::Unreachable
            | TransportError::TimedOut
            | TransportError::Overloaded
            | TransportError::NotFound
            | TransportError::Cancelled => Self::Unavailable,
            _ => Self::invalid(error),
        }
    }
}

impl From<LocalStoreError> for PullError {
    fn from(error: LocalStoreError) -> Self {
        match error {
            LocalStoreError::CapacityExceeded { .. } => Self::Capacity,
            _ => Self::invalid(error),
        }
    }
}

impl From<ShardAdmissionError> for PullError {
    fn from(error: ShardAdmissionError) -> Self {
        match error {
            ShardAdmissionError::LocalStore { source, .. } => source.into(),
            ShardAdmissionError::PeerFetchExhausted {
                last_fetch_error: Some(err),
                last_shard_error: None,
                ..
            } => err.error.into(),
            _ => Self::invalid(error),
        }
    }
}

impl Node {
    /// `None` is reserved for the publisher or the manifest's pre-seeded
    /// holders. Remote acquisitions never synthesize missing local records.
    pub async fn copy_index(
        &self,
        index: &ShardIndex,
        sources: Option<&[PeerId]>,
    ) -> Result<(), PullError> {
        let store = self.host.store();
        let mut missing = Vec::new();
        let mut delta = 0;
        for record in records(index) {
            if !record.local(&self.store) {
                delta += metadata_entry_bytes(
                    &record.namespace,
                    record.key.as_canonical_bytes(),
                    record.bytes,
                )?;
                let bytes = match sources {
                    Some(peers) => {
                        record
                            .fetch(&self.transport, peers, self.host.config().request_timeout)
                            .await?
                    }
                    None => Arc::from(record.bytes),
                };
                missing.push((record, bytes));
            }
        }
        if !missing.is_empty() {
            let usage = store.storage_usage().await?;
            CapacityBudget::new(usage.budget_bytes).check_addition(usage.live_bytes(), delta)?;
            for (record, bytes) in missing {
                store
                    .put_metadata(&record.namespace, record.key.as_canonical_bytes(), bytes)
                    .await?;
            }
            store.flush().await?;
        }
        Ok(())
    }

    pub async fn copy_cut(
        &self,
        cut: &PartitionCut,
        implicit: bool,
        sources: Option<&[PeerId]>,
    ) -> Result<u64, PullError> {
        if implicit {
            self.walk_cut(cut, sources).await?;
            return Ok(0);
        }
        let options = ShardAdmissionOptions::new();
        let outcome = if let Some(peers) = sources {
            let timeout = self.host.config().request_timeout;
            let source = PointPull::new(Arc::new(self.transport.clone()), peers, timeout);
            self.host
                .admit_shard(cut.shard.shard_id(), &source, &options)
                .await?
        } else {
            self.host.admit_built_shard(&cut.shard, &options).await?
        };
        Ok(outcome.accepted_object_delta_bytes)
    }

    async fn walk_cut(
        &self,
        cut: &PartitionCut,
        sources: Option<&[PeerId]>,
    ) -> Result<(), PullError> {
        let header = Record::implicit(cut);
        let bytes = match sources {
            Some(peers) => {
                header
                    .fetch(&self.transport, peers, self.host.config().request_timeout)
                    .await?
            }
            None => Arc::from(header.bytes),
        };
        let store = self.host.store();
        let bounds = &self.host.config().bounds;
        let mut queue = VecDeque::from(cut.implicit.entry_roots().to_vec());
        let mut objects = BTreeMap::new();
        let mut missing = BTreeSet::new();
        let caps = ShardIntakeCaps::new();
        let mut retries = 0;
        let mut delta =
            metadata_entry_bytes(&header.namespace, header.key.as_canonical_bytes(), &bytes)?;
        while let Some(cid) = queue.pop_front() {
            if objects.contains_key(&cid) {
                continue;
            }
            let raw = match self.store.get_durable_object(&cid) {
                Some(local) => local,
                None => {
                    let mut fetched = None;
                    let peers = sources.ok_or(PullError::Unavailable)?;
                    for peer in peers
                        .iter()
                        .cycle()
                        .take(caps.max_retries_per_item as usize + 1)
                    {
                        match self.host.peer_client().get_object(peer, &cid).await {
                            Ok(body) => {
                                fetched = Some(Arc::from(body.as_ref()));
                                break;
                            }
                            Err(PeerClientError::Transport(err)) => match PullError::from(err) {
                                PullError::Unavailable if retries < caps.max_total_retries => {
                                    retries += 1;
                                }
                                other => return Err(other),
                            },
                            Err(err) => return Err(PullError::invalid(err)),
                        }
                    }
                    let raw: Arc<[u8]> = fetched.ok_or(PullError::Unavailable)?;
                    delta += raw.len() as u64;
                    missing.insert(cid.clone());
                    raw
                }
            };
            let env = verify_and_decode_envelope(&cid, &raw, bounds, FormatPolicy::AllowDraft)
                .map_err(PullError::invalid)?;
            queue.extend(
                env.links()
                    .iter()
                    .filter(|child| cut.implicit.stop_boundaries().binary_search(child).is_err())
                    .cloned(),
            );
            objects.insert(cid, raw);
        }
        // Use the paired ownership witness only as an audit *after* crawling.
        if cut
            .implicit
            .resolve(&objects, bounds)
            .map_err(PullError::invalid)?
            != cut.owned
        {
            return Err(PullError::invalid(
                "implicit traversal disagrees with paired partition",
            ));
        }
        let usage = store.storage_usage().await?;
        CapacityBudget::new(usage.budget_bytes).check_addition(usage.live_bytes(), delta)?;
        for cid in missing {
            store.put_object(&cid, Arc::clone(&objects[&cid])).await?;
        }
        store
            .put_metadata(&header.namespace, header.key.as_canonical_bytes(), bytes)
            .await?;
        store.flush().await?;
        Ok(())
    }
}
