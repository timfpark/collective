//! Simulation-only metadata reads. Keep the ordinary host handler for all
//! object and shard operations. The fixture knows the expected block hashes,
//! not free copies of remote bytes: cold lookups use the read's wire counter.

use std::collections::BTreeSet;
use std::sync::Arc;

use collective_host::recovery::RecoverySources;
use collective_host::{Host, ReadHintContext, ReadPeerHints};
use collective_object::Cid;
use collective_runtime::{BoxFuture, DurationNs};
use collective_sim::{HostId, SimLocalStore};
use collective_storage::shard_index::{IndexBlock, ShardIndex};
use collective_storage::{MetadataNamespace, PartitionCut};
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, OperationId, PeerContext, PeerHandler, PeerId,
    PeerTransport, TransportError,
};

use super::Trial;

pub(super) const GET_INDEX: OperationId = OperationId::from_static("experiment.index.get");
pub(super) const GET_HINT: OperationId = OperationId::from_static("experiment.hint.get");
pub(super) const GET_CUT: OperationId = OperationId::from_static("experiment.cut.get");
pub(super) const INDEX: MetadataNamespace = MetadataNamespace::from_static("experiment.index");
pub(super) const HINT: MetadataNamespace = MetadataNamespace::from_static("experiment.hint");
pub(super) const CUT: MetadataNamespace = MetadataNamespace::from_static("experiment.cut");

struct Handler {
    host: Arc<dyn PeerHandler>,
    store: SimLocalStore,
}

impl PeerHandler for Handler {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        let namespace = if op == GET_INDEX {
            INDEX
        } else if op == GET_HINT {
            HINT
        } else if op == GET_CUT {
            CUT
        } else {
            return self.host.handle_request(ctx, op, payload);
        };
        Box::pin(async move {
            Cid::from_canonical_bytes(&payload).map_err(|_| TransportError::Rejected)?;
            self.store
                .get_durable_metadata(&namespace, &payload)
                .map(Bytes::from_owner)
                .ok_or(TransportError::NotFound)
        })
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.host.handle_stream(ctx, op, payload)
    }
}

pub(super) struct Record<'a> {
    pub namespace: MetadataNamespace,
    pub key: &'a Cid,
    pub bytes: &'a [u8],
    op: OperationId,
}

impl<'a> Record<'a> {
    fn index(block: &'a IndexBlock) -> Self {
        Self {
            namespace: INDEX,
            key: block.cid(),
            bytes: block.bytes(),
            op: GET_INDEX,
        }
    }

    fn hint(block: &'a IndexBlock) -> Self {
        Self {
            namespace: HINT,
            key: block.cid(),
            bytes: block.bytes(),
            op: GET_HINT,
        }
    }

    /// The paired partition's ShardId is just a join label in the implicit
    /// arm. Never claim that it hashes the two lists, or advertise a shard.
    pub fn implicit(cut: &'a PartitionCut) -> Self {
        Self {
            namespace: CUT,
            key: cut.shard.shard_id().as_cid(),
            bytes: cut.implicit.descriptor_bytes(),
            op: GET_CUT,
        }
    }

    pub fn local(&self, store: &SimLocalStore) -> bool {
        store
            .get_durable_metadata(&self.namespace, self.key.as_canonical_bytes())
            .is_some_and(|bytes| bytes.as_ref() == self.bytes)
    }

    pub async fn fetch(
        &self,
        transport: &dyn PeerTransport,
        peers: &[PeerId],
        timeout: DurationNs,
    ) -> Result<Arc<[u8]>, TransportError> {
        let mut last = TransportError::Unreachable;
        for peer in peers {
            let key = Bytes::copy_from_slice(self.key.as_canonical_bytes());
            let opts = CallOptions::new(timeout, self.bytes.len()).with_idempotent(true);
            match transport.request(peer, self.op.clone(), key, opts).await {
                Ok(raw) => {
                    // Only use the fixture's parsed view after matching the
                    // exact canonical bytes (also for the hashless control).
                    if (self.op != GET_CUT && self.key.verify_raw_bytes(&raw).is_err())
                        || raw.as_ref() != self.bytes
                    {
                        return Err(TransportError::MalformedResponse);
                    }
                    return Ok(Arc::from(raw.as_ref()));
                }
                Err(TransportError::Cancelled) => return Err(TransportError::Cancelled),
                Err(err) => last = err,
            }
        }
        Err(last)
    }
}

pub(super) fn records(index: &ShardIndex) -> impl Iterator<Item = Record<'_>> {
    index
        .index_blocks()
        .map(Record::index)
        .chain(index.hint_blocks().map(Record::hint))
}

pub(crate) fn peer(i: usize) -> PeerId {
    HostId::new(i as u64).to_peer_id()
}

struct Reader {
    trial: Trial,
    store: SimLocalStore,
    transport: Arc<dyn PeerTransport>,
    timeout: DurationNs,
}

impl Trial {
    pub(crate) fn wire_host(
        &self,
        host: Host,
        store: &SimLocalStore,
        transport: Arc<dyn PeerTransport>,
    ) -> (Host, Arc<dyn PeerHandler>) {
        let reader = Reader {
            trial: self.clone(),
            store: store.clone(),
            transport,
            timeout: host.config().request_timeout,
        };
        let handler = Handler {
            host: host.peer_handler(),
            store: store.clone(),
        };
        (
            host.with_read_peer_hints(Arc::new(reader)),
            Arc::new(handler),
        )
    }
}

impl ReadPeerHints for Reader {
    fn preferred_peers<'a>(
        &'a self,
        cid: &'a Cid,
        context: ReadHintContext<'a>,
    ) -> BoxFuture<'a, BTreeSet<PeerId>> {
        Box::pin(async move {
            let (index, sources) = {
                let catalog = self.trial.catalog.lock().expect("catalog poisoned");
                let Some(index) = catalog
                    .editions
                    .iter()
                    .rev()
                    .find(|idx| idx.edition_root() == context.root)
                else {
                    return BTreeSet::new();
                };
                let sources: BTreeSet<_> = catalog
                    .indexes
                    .get(index.edition_root())
                    .into_iter()
                    .flatten()
                    .copied()
                    .map(peer)
                    .collect();
                (Arc::clone(index), sources)
            };
            let peers: Vec<_> = context
                .eligible
                .iter()
                .filter(|p| sources.contains(*p))
                .cloned()
                .collect();
            let query = index.query(cid);
            let blocks = query
                .index_blocks
                .into_iter()
                .map(Record::index)
                .chain(query.hint_blocks.into_iter().map(Record::hint));
            for block in blocks {
                if !context.cached_blocks.contains(block.key) && !block.local(&self.store) {
                    let fetched = block.fetch(&*self.transport, &peers, self.timeout).await;
                    let mut catalog = self.trial.catalog.lock().expect("catalog poisoned");
                    if fetched.is_err() {
                        // An unavailable or stale hint is never a negative proof.
                        catalog.lookup_failures += 1;
                        return context.previous.into_iter().cloned().collect();
                    }
                    catalog.read_metadata_round_trips += 1;
                }
                context.cached_blocks.insert(block.key.clone());
            }
            let catalog = self.trial.catalog.lock().expect("catalog poisoned");
            let mut preferred = BTreeSet::new();
            let mut archived = false;
            for id in query.candidates {
                archived |= catalog.recovery.stripes.contains_key(id);
                if let Some(holders) = catalog.holders.get(id) {
                    preferred.extend(
                        holders
                            .difference(&catalog.recovery.sleeping)
                            .copied()
                            .map(peer),
                    );
                }
            }
            if preferred.is_empty()
                && !archived
                && let Some(last) = context.previous
            {
                preferred.insert(last.clone());
            }
            preferred
        })
    }

    fn recovery_sources(
        &self,
        root: &Cid,
        cid: &Cid,
        cached_blocks: &BTreeSet<Cid>,
    ) -> Option<RecoverySources> {
        self.trial.arm.recovery?;
        let catalog = self.trial.catalog.lock().expect("catalog poisoned");
        let index = catalog
            .editions
            .iter()
            .find(|index| index.edition_root() == root)?;
        let query = index.query(cid);
        if !query
            .index_blocks
            .iter()
            .all(|b| cached_blocks.contains(b.cid()))
        {
            return None;
        }
        query
            .candidates
            .into_iter()
            .find_map(|id| catalog.recovery.stripes.get(id))
            .map(|s| s.sources(&catalog.recovery.sleeping))
    }
}
