//! Admission-scoped, disjoint object pulls for the ADR 0020 T2 experiment.

use std::collections::BTreeSet;

use collective_object::Cid;
use collective_runtime::{BoxFuture, select_biased_all};
use collective_storage::LocalStoreError;
use collective_transport::{PeerId, TransportError};

use super::state::ShardRuntime;
use super::{FetchedShardObjectBatch, ShardFetchError, ShardFetchRequest, ShardFetchSource};

type Reply = Result<FetchedShardObjectBatch, ShardFetchError>;

impl ShardRuntime {
    /// A changed local inventory invalidates the reservation. Roll back and
    /// let the next admission plan repairs at their current net cost.
    pub(super) async fn reverify_progress<'a>(
        &self,
        retained: impl Iterator<Item = &'a Cid>,
    ) -> Result<(), LocalStoreError> {
        for cid in retained {
            let raw = self.store.get_object(cid).await?;
            cid.verify_raw_bytes(&raw).map_err(|_| {
                LocalStoreError::CorruptLocalData(format!(
                    "shard object {cid} changed before resume"
                ))
            })?;
        }
        Ok(())
    }
}

struct Provider<'a> {
    peer: PeerId,
    source: Box<dyn ShardFetchSource + 'a>,
    assigned: Vec<Cid>,
}

/// Two independent, pull-based sources sharing one admission's pending set,
/// reservation and intake limits. Each source must be bound to the specified
/// peer, with no internal failover. Use a fresh single-peer
/// [`crate::PeerShardFetchSource`] per slot to bound buffers to one
/// normative-sized frame per peer, regardless of claimed object lengths.
///
/// The host owns the sources and their futures until the end of the object
/// stage. Dropping the admission drops all outstanding pulls and streams.
pub struct ShardFetchPipeline<'a> {
    idle: Vec<Provider<'a>>,
    active: Vec<BoxFuture<'a, (Provider<'a>, Reply)>>,
}

impl<'a> ShardFetchPipeline<'a> {
    /// Construct the opt-in pipeline. A repeated peer gets only one slot.
    #[must_use]
    pub fn new<S: ShardFetchSource + 'a>(sources: [(PeerId, S); 2]) -> Self {
        let mut idle = Vec::from(sources.map(|(peer, source)| Provider {
            peer,
            source: Box::new(source),
            assigned: Vec::new(),
        }));
        idle.dedup_by(|a, b| a.peer == b.peer);
        Self {
            idle,
            active: Vec::new(),
        }
    }

    /// Retire a stream as soon as its batch is rejected, before any further
    /// storage work. Only the provider that just returned can be penalized.
    pub(super) fn exhausted(&mut self, penalized: &BTreeSet<PeerId>) -> bool {
        self.idle.retain(|p| !penalized.contains(&p.peer));
        self.idle.is_empty() && self.active.is_empty()
    }

    /// Keep an unfinished pull alive while its sibling is checked and stored.
    /// Only admission removing a CID from `pending` acknowledges progress.
    pub(super) async fn next(
        &mut self,
        pending: &[Cid],
        penalized: &BTreeSet<PeerId>,
        request: impl Fn(&Cid) -> ShardFetchRequest,
    ) -> Option<(Vec<Cid>, Reply)> {
        if self.exhausted(penalized) {
            return None;
        }
        for provider in &mut self.idle {
            provider
                .assigned
                .retain(|cid| pending.binary_search(cid).is_ok());
        }
        // Drain the current window before redistributing holes. Never reopen
        // a surviving stream or request a CID still assigned to another one.
        if self.active.is_empty() && self.idle.iter().all(|p| p.assigned.is_empty()) {
            let width = self.idle.len();
            for (i, cid) in pending.iter().enumerate() {
                self.idle[i % width].assigned.push(cid.clone());
            }
        }
        for provider in std::mem::take(&mut self.idle) {
            let Some(first) = provider.assigned.first() else {
                self.idle.push(provider);
                continue;
            };
            let req = request(first);
            self.active.push(Box::pin(async move {
                let reply = provider.source.fetch_objects(&provider.assigned, req).await;
                (provider, reply)
            }));
        }
        let (_, (provider, result), remaining) =
            select_biased_all(std::mem::take(&mut self.active)).await;
        self.active = remaining;
        let requested = provider.assigned.clone();
        let reply = match result {
            Ok(batch)
                if batch
                    .peer
                    .as_ref()
                    .is_some_and(|peer| peer != &provider.peer) =>
            {
                Err(
                    ShardFetchError::from_peer(provider.peer, TransportError::MalformedResponse)
                        .with_received_bytes(batch.wire_bytes()),
                )
            }
            Ok(mut batch) => {
                // Attribution belongs to the selected stream, not the last
                // peer polled or a peer ID supplied in a response.
                batch.peer = Some(provider.peer.clone());
                self.idle.push(provider);
                Ok(batch)
            }
            Err(mut error) => {
                error.peer = Some(provider.peer);
                Err(error)
            }
        };
        Some((requested, reply))
    }
}
