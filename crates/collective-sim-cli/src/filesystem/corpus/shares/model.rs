//! A model, not the CLI catalog. Each visitor lane represents one accepted
//! socket, bound out of band to a listener generation. Its simulator source
//! labels that socket only; it is neither an identity nor a wire selector.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use collective_host::{GetObjectRequest, OP_GET_OBJECT, encode_get_object_response_from_arc};
use collective_object::Cid;
use collective_runtime::{BoxFuture, CancellationToken, Clock, DurationNs};
use collective_transport::{
    BoxChunkStream, Bytes, DEFAULT_MAX_REQUEST_BYTES, DEFAULT_MAX_RESPONSE_BYTES, OperationId,
    PeerContext, PeerHandler, PeerId, Permission, RequestReply, SessionValidity, TransportError,
};

use super::super::graph::Objects;
use super::workload::NAMES;
use super::{
    CATALOG, CONNECTIONS, CONNECTIONS_PER_OFFER, READS, READS_PER_OFFER, Result, Review, SLOTS,
    STORE, Tree, check,
};

const _: () = assert!(
    CONNECTIONS * DEFAULT_MAX_REQUEST_BYTES + READS * DEFAULT_MAX_RESPONSE_BYTES <= 33 << 20
);

struct Grant {
    generation: u64,
    root: Cid,
    allowed: BTreeSet<Cid>,
    revoked: CancellationToken,
    reads: usize,
}

struct Socket {
    slot: usize,
    generation: u64,
    requests: u8,
    blocked: Option<CancellationToken>,
}

#[derive(Default)]
struct Catalog {
    next: u64,
    grants: BTreeMap<usize, Grant>,
    objects: Objects,
    sockets: BTreeMap<PeerId, Socket>,
    peak_connections: usize,
    peak_reads: usize,
}

pub(super) struct Owner {
    clock: Arc<dyn Clock>,
    limit: usize,
    state: Arc<Mutex<Catalog>>,
}

pub(super) struct Usage {
    pub roots: BTreeMap<usize, Cid>,
    pub stored: u64,
    pub metadata: u64,
    pub connections: usize,
    pub reads: usize,
    pub peak_connections: usize,
    pub peak_reads: usize,
}

impl Catalog {
    fn reads(&self) -> usize {
        self.grants.values().map(|g| g.reads).sum()
    }

    fn stored(&self) -> u64 {
        self.objects.values().map(|b| b.len() as u64).sum()
    }

    // Model the preview's admission charge, not the size of these model maps.
    fn metadata(&self) -> u64 {
        self.grants
            .iter()
            .map(|(&slot, grant)| charge(slot, &grant.root, &grant.allowed))
            .sum::<u64>()
            + self.objects.len() as u64 * (2 * size_of::<usize>()) as u64
    }
}

fn charge(slot: usize, root: &Cid, claims: &BTreeSet<Cid>) -> u64 {
    let fixed = 4096 + NAMES[slot].len() + root.as_canonical_bytes().len();
    let claims = claims
        .iter()
        .map(|c| size_of::<(Cid, Arc<[u8]>)>() + c.as_canonical_bytes().len())
        .sum::<usize>();
    (fixed + claims) as u64
}

impl Owner {
    pub fn new(clock: Arc<dyn Clock>, limit: usize) -> Self {
        Self {
            clock,
            limit,
            state: Arc::default(),
        }
    }

    pub fn usage(&self) -> Usage {
        let state = self.state.lock().expect("grant model");
        Usage {
            roots: state
                .grants
                .iter()
                .filter(|(_, g)| !g.revoked.is_cancelled())
                .map(|(&slot, g)| (slot, g.root.clone()))
                .collect(),
            stored: state.stored(),
            metadata: state.metadata(),
            connections: state.sockets.len(),
            reads: state.reads(),
            peak_connections: state.peak_connections,
            peak_reads: state.peak_reads,
        }
    }

    /// Reviews are serialized. A declined reservation consumes a generation
    /// but never publishes a route or object. Draining entries still count.
    pub fn offer(&self, slot: usize, tree: &Tree, review: Review) -> Result<Option<Cid>> {
        let mut state = self.state.lock().expect("grant model");
        check(
            !state.grants.contains_key(&slot),
            "reused a live or draining slot",
        )?;
        if state.grants.len() >= self.limit {
            check(review == Review::Full, "unexpected slot refusal")?;
            return Ok(None);
        }
        check(
            slot < SLOTS && review != Review::Full,
            "missing slot refusal",
        )?;
        state.next = state.next.checked_add(1).ok_or("generation overflow")?;
        if review == Review::Decline {
            return Ok(None);
        }
        let allowed = tree.objects.keys().cloned().collect();
        let mut metadata = state.metadata() + charge(slot, &tree.root, &allowed);
        let mut stored = state.stored();
        for (cid, bytes) in &tree.objects {
            cid.verify_raw_bytes(bytes)?;
            if let Some(existing) = state.objects.get(cid) {
                check(existing == bytes, "inconsistent shared object")?;
            } else {
                stored += bytes.len() as u64;
                metadata += (2 * size_of::<usize>()) as u64;
            }
        }
        check(
            stored <= STORE && metadata <= CATALOG,
            "grant exceeds byte budget",
        )?;
        for (cid, bytes) in &tree.objects {
            state
                .objects
                .entry(cid.clone())
                .or_insert_with(|| bytes.clone());
        }
        let grant = Grant {
            generation: state.next,
            root: tree.root.clone(),
            allowed,
            revoked: CancellationToken::new(),
            reads: 0,
        };
        state.grants.insert(slot, grant);
        Ok(Some(tree.root.clone()))
    }

    pub fn connect(
        &self,
        source: &PeerId,
        slot: usize,
        blocked: Option<CancellationToken>,
    ) -> Result<()> {
        let mut state = self.state.lock().expect("grant model");
        let grant = state.grants.get(&slot).ok_or("no such grant")?;
        check(
            !grant.revoked.is_cancelled()
                && !state.sockets.contains_key(source)
                && state.sockets.len() < CONNECTIONS
                && state.sockets.values().filter(|s| s.slot == slot).count()
                    < CONNECTIONS_PER_OFFER,
            "closed or overloaded listener",
        )?;
        let socket = Socket {
            slot,
            generation: grant.generation,
            requests: 0,
            blocked,
        };
        state.sockets.insert(source.clone(), socket);
        state.peak_connections = state.peak_connections.max(state.sockets.len());
        Ok(())
    }

    pub fn disconnect(&self, source: &PeerId) {
        self.state
            .lock()
            .expect("grant model")
            .sockets
            .remove(source);
    }

    pub fn drain(&self, slot: usize) -> Result<()> {
        let mut state = self.state.lock().expect("grant model");
        let grant = state.grants.get(&slot).ok_or("wrong withdrawal")?;
        check(!grant.revoked.is_cancelled(), "repeated withdrawal")?;
        grant.revoked.cancel();
        state.sockets.retain(|_, s| s.slot != slot);
        Ok(())
    }

    pub fn retire(&self, slot: usize) -> Result<()> {
        let mut state = self.state.lock().expect("grant model");
        let grant = state.grants.get(&slot).ok_or("wrong retirement")?;
        check(
            grant.revoked.is_cancelled() && grant.reads == 0,
            "retired before drain",
        )?;
        let retired = state.grants.remove(&slot).expect("checked");
        for cid in retired.allowed {
            if !state.grants.values().any(|g| g.allowed.contains(&cid)) {
                state.objects.remove(&cid);
            }
        }
        Ok(())
    }

    fn prepare(
        &self,
        ctx: &PeerContext,
        cid: &Cid,
    ) -> std::result::Result<(RequestReply, Option<CancellationToken>), TransportError> {
        use TransportError::*;
        ctx.check()?;
        let mut state = self.state.lock().expect("grant model");
        let socket = state
            .sockets
            .get_mut(ctx.source().ok_or(Rejected)?)
            .ok_or(Cancelled)?;
        if socket.requests == 64 {
            return Err(Rejected);
        }
        socket.requests += 1;
        let (slot, generation, blocked) = (socket.slot, socket.generation, socket.blocked.clone());
        let grant = state.grants.get(&slot).ok_or(Cancelled)?;
        if grant.generation != generation || grant.revoked.is_cancelled() {
            return Err(Cancelled);
        }
        if grant.reads >= READS_PER_OFFER || state.reads() >= READS {
            return Err(Overloaded);
        }
        if !grant.allowed.contains(cid) {
            return Err(NotFound);
        }
        let validity = SessionValidity::new(
            self.clock.clone(),
            Permission {
                until: self.clock.now().saturating_add(DurationNs::from_secs(30)),
                revoked: grant.revoked.clone(),
            },
        )
        .cancelled_by(ctx.cancel().clone());
        let raw = state.objects.get(cid).ok_or(NotFound)?.clone();
        state.grants.get_mut(&slot).expect("checked").reads += 1;
        state.peak_reads = state.peak_reads.max(state.reads());
        let reply = RequestReply::new(encode_get_object_response_from_arc(raw))
            .with_validity(validity)
            .with_guard(Delivery(self.state.clone(), slot));
        Ok((reply, blocked))
    }
}

struct Delivery(Arc<Mutex<Catalog>>, usize);

impl Drop for Delivery {
    fn drop(&mut self) {
        self.0
            .lock()
            .expect("grant model")
            .grants
            .get_mut(&self.1)
            .expect("live delivery")
            .reads -= 1;
    }
}

impl PeerHandler for Owner {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, std::result::Result<Bytes, TransportError>> {
        Box::pin(async move {
            self.handle_request_reply(ctx, op, payload)
                .await?
                .into_bytes()
        })
    }

    fn handle_request_reply<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, std::result::Result<RequestReply, TransportError>> {
        Box::pin(async move {
            if op != OP_GET_OBJECT {
                return Err(TransportError::Rejected);
            }
            let get = GetObjectRequest::decode(&payload).map_err(|_| TransportError::Rejected)?;
            let (reply, blocked) = self.prepare(ctx, get.cid())?;
            if let Some(ready) = blocked {
                // Hold a real read permit and verified bytes at the write boundary.
                ready.cancel();
                reply
                    .validity()
                    .expect("guarded delivery")
                    .invalidated()
                    .await;
                return Err(TransportError::Cancelled);
            }
            Ok(reply)
        })
    }

    fn handle_stream<'a>(
        &'a self,
        _: &'a PeerContext,
        _: OperationId,
        _: Bytes,
    ) -> BoxFuture<'a, std::result::Result<BoxChunkStream, TransportError>> {
        Box::pin(async { Err(TransportError::Rejected) })
    }
}
