//! Explicit, finite grants on simulated links only. Fetch the existing draft
//! head bytes as a fixture block; no new collection protocol or discovery.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use collective_fs::draft::reader::Reader;
use collective_host::{
    GetObjectRequest, HasObjectRequest, HistoryIndexWalkOptions, HistoryWalkOptions, Host,
    OP_GET_OBJECT, OP_HAS_OBJECT, PeerClientError,
};
use collective_object::{
    Cid, HashAlgorithm, ObjectRef, PolicyChainInput, SignedHead, compute_signed_head_hash,
    decode_signed_head,
};
use collective_runtime::BoxFuture;
use collective_sim::{
    FaultCallContext, FaultDecision, HostId, NetworkFaultHook, SimFaultAction, Simulator,
};
use collective_storage::MetadataNamespace;
use collective_transport::{
    BoxChunkStream, Bytes, OperationId, PeerContext, PeerHandler, PeerId, PeerTransport,
    TransportError, TransportKind,
};

use super::super::graph::Objects;
use super::fixture::{POST, Plan, Release, label};
use super::history::{BOUNDS, Published, Verify, collection};
use super::{DRAFT, Error, GENESIS, Json, Site, object, ready};
use crate::traffic::{Batch, Probe};

const HEAD: OperationId = OperationId::from_static("experiment.publication.head");

struct Share {
    inner: Arc<dyn PeerHandler>,
    allowed: BTreeSet<Cid>,
    head: Option<(Vec<u8>, Bytes)>,
}

impl PeerHandler for Share {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            if op == HEAD {
                let (id, raw) = self.head.as_ref().ok_or(TransportError::Rejected)?;
                return if payload.as_ref() == id {
                    Ok(raw.clone())
                } else {
                    Err(TransportError::Rejected)
                };
            }
            let cid = if op == OP_GET_OBJECT {
                GetObjectRequest::decode(&payload).map(GetObjectRequest::into_cid)
            } else if op == OP_HAS_OBJECT {
                HasObjectRequest::decode(&payload).map(HasObjectRequest::into_cid)
            } else {
                return Err(TransportError::Rejected);
            }
            .map_err(|_| TransportError::Rejected)?;
            if !self.allowed.contains(&cid) {
                return Err(TransportError::Rejected);
            }
            self.inner.handle_request(ctx, op, payload).await
        })
    }

    fn handle_stream<'a>(
        &'a self,
        _: &'a PeerContext,
        _: OperationId,
        _: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async { Err(TransportError::Rejected) })
    }
}

impl Site {
    pub fn offer(&self, approved: &Objects, published: Option<&Published>) -> Result<(), Error> {
        let head = if let Some(installed) = published {
            let id = collection()?.as_canonical_bytes().to_vec();
            let raw = self
                .ctx
                .store()
                .get_durable_metadata(&MetadataNamespace::COLLECTION_HEADS, &id)
                .ok_or("missing signed record")?;
            if raw.as_ref() != installed.raw {
                return Err("offered head differs from the installed decision".into());
            }
            Some((id, Bytes::from_owner(raw)))
        } else {
            None
        };
        let share = Share {
            inner: self.host.peer_handler(),
            allowed: approved.keys().cloned().collect(),
            head,
        };
        if !self.ctx.register_handler(Arc::new(share)) {
            return Err("could not open explicit simulation grant".into());
        }
        Ok(())
    }
}

// Faults follow logical objects, never a moving call ordinal.
struct Script {
    from: HostId,
    to: HostId,
    transport: TransportKind,
    faults: Option<(Cid, Cid)>,
    order: Mutex<Vec<Option<Cid>>>,
}

impl NetworkFaultHook for Script {
    fn on_call(&self, call: &FaultCallContext) -> FaultDecision {
        if call.from_host != self.from
            || call.to_host != self.to
            || call.transport != self.transport
            || (call.op != HEAD && call.op != OP_GET_OBJECT)
        {
            return FaultDecision::Inject(SimFaultAction::Fail(TransportError::Rejected));
        }
        let mut order = self.order.lock().expect("publication call log poisoned");
        if call.op == HEAD {
            order.push(None);
            return FaultDecision::PassThrough;
        }
        let Ok(req) = GetObjectRequest::decode(&call.payload) else {
            return FaultDecision::Inject(SimFaultAction::Fail(TransportError::Rejected));
        };
        let cid = req.into_cid();
        let first = !order.iter().flatten().any(|id| *id == cid);
        order.push(Some(cid.clone()));
        if let Some((corrupt, drop)) = &self.faults
            && first
        {
            if &cid == corrupt {
                return FaultDecision::Inject(SimFaultAction::bit_flip(0, 1));
            }
            if &cid == drop {
                return FaultDecision::Inject(SimFaultAction::SilentDrop);
            }
        }
        FaultDecision::PassThrough
    }
}

async fn accept(reader: Arc<Host>, peer: PeerId) -> Result<(SignedHead, Bytes), Error> {
    let id = collection()?;
    let client = reader.peer_client();
    let raw = client
        .transport()
        .request(
            &peer,
            HEAD,
            Bytes::copy_from_slice(id.as_canonical_bytes()),
            client.default_call_options(),
        )
        .await?;
    let head = decode_signed_head(&raw, &BOUNDS, DRAFT)?;
    let policy = reader
        .fetch_object_bytes(&Cid::from_draft_sha256(GENESIS))
        .await?;
    reader
        .accept_policy_chain(
            &id,
            PolicyChainInput::genesis_only(&policy.raw_bytes),
            &Verify,
        )
        .await?;
    let old = reader
        .collection_state(&id, &Verify)
        .await?
        .active_readable_head;
    let hash = old
        .as_ref()
        .map(|h| compute_signed_head_hash(h, HashAlgorithm::DRAFT_SHA256, DRAFT))
        .transpose()?;
    if head.prev_head_hash() != hash.as_ref()
        || head.seq() != old.as_ref().map_or(1, |h| h.seq() + 1)
        || head.issued_at().is_some()
        || head.valid_until().is_some()
    {
        return Err("head does not continue the public chain".into());
    }
    reader.accept_head(&id, &head, &Verify).await?;
    let state = reader.collection_state(&id, &Verify).await?;
    if state.latest_verified_head.as_ref() != Some(&head) || state.active_readable_head != old {
        return Err("reader switched before verifying the new target".into());
    }
    Ok((head, raw))
}

async fn pull(reader: Arc<Host>, head: SignedHead, corrupt: bool) -> Result<Walk, Error> {
    if corrupt {
        let attempt = reader.fetch_object_bytes(head.target_cid()).await;
        if !attempt.is_err_and(|e| e.telemetry().corrupt_rejections == 1)
            || reader.store().contains_object(head.target_cid()).await?
        {
            return Err("corrupt commit accepted or cached".into());
        }
    }
    walk_release(&reader, &head).await
}

#[derive(Default)]
pub(super) struct Walk {
    pub objects: Objects,
    pub local: u64,
    pub remote: u64,
}

/// Walk only authenticated public starting points and verified visible links.
/// No parent mention, private fixture or publisher inventory drives a fetch.
pub(super) async fn walk_release(reader: &Host, head: &SignedHead) -> Result<Walk, Error> {
    let mut pending = vec![head.policy_cid().clone()];
    pending.extend(head.history_index().cloned());
    pending.push(head.target_cid().clone());
    let mut walk = Walk::default();
    while let Some(cid) = pending.pop() {
        if walk.objects.contains_key(&cid) {
            continue;
        }
        let object = reader.fetch_object_bytes(&cid).await?;
        pending.extend_from_slice(object.links());
        walk.local += object.telemetry.local_hits;
        walk.remote += object.telemetry.remote_fetches;
        walk.objects.insert(cid, object.raw_bytes);
    }
    Ok(walk)
}

pub(super) async fn reopen(reader: &Host, release: &Release) -> Result<u64, Error> {
    let state = reader.collection_state(&collection()?, &Verify).await?;
    let active = state.active_readable_head.ok_or("lost active release")?;
    if active.target_cid() != &release.commit {
        return Err("retained citation moved".into());
    }
    let walk = reader
        .walk_commit_history(
            &ObjectRef::public(active.target_cid().clone()),
            &HistoryWalkOptions::new(),
        )
        .await?;
    let missing = release.parent.iter().filter(|_| release.index.is_none());
    if walk.truncated
        || walk.unavailable_parents().into_iter().ne(missing)
        || walk.entries.len() + walk.stopped_parents.len() != release.number as usize
    {
        return Err("unexpected history gap after retirement".into());
    }
    read_post(reader, walk.entries[0].commit.data_root(), release).await
}

async fn read_post(reader: &Host, root: &ObjectRef, release: &Release) -> Result<u64, Error> {
    let mut reads = 0;
    let mut fs = Reader::new(root.clone(), DRAFT, async |cid| {
        reads += 1;
        reader.fetch_object_bytes(cid).await.map(|o| o.raw_bytes)
    })?;
    if fs.read_file(POST).await? != release.post {
        return Err("wrong blog bytes at the retained citation".into());
    }
    Ok(reads)
}

async fn replay(reader: &Host, release: &Release, plan: &Plan) -> Result<Json, Error> {
    let root = ObjectRef::public(release.commit.clone());
    let walk = reader
        .walk_commit_history(&root, &HistoryWalkOptions::new())
        .await?;
    let expected = std::iter::once(&release.commit).chain(&release.parent);
    if walk.entries.iter().map(|e| &e.cid).ne(expected)
        || walk.truncated
        || !walk.stopped_parents.is_empty()
        || walk.telemetry.remote_fetches != 0
    {
        return Err("incomplete or disclosing reader history".into());
    }
    // This trial starts at public genesis. Only exact direct successors
    // advance the display number, never a head sequence or an index length.
    let mut previous = None;
    let mut number = 0;
    for entry in walk.entries.iter().rev() {
        if entry.commit.parents().iter().map(|p| p.cid()).ne(previous) {
            return Err("gap in verified publication numbering".into());
        }
        previous = Some(&entry.cid);
        number += 1;
    }
    let commit = &walk.entries[0].commit;
    let displayed = label(number, commit.message());
    plan.check_raw(displayed.as_bytes())?;
    if displayed != release.label() {
        return Err("unexpected application-visible publication label".into());
    }
    let mut pages = 0;
    if let Some(index) = &release.index {
        let archive = reader
            .walk_history_index(index, &HistoryIndexWalkOptions::new())
            .await?;
        if archive.truncated
            || archive.stopped_prev_index.is_some()
            || archive.entries != walk.visited_cids()
        {
            return Err("wrong public archive window".into());
        }
        pages = archive.telemetry.local_hits;
    }
    Ok(object([
        ("label", Json::string(displayed)),
        ("commit_reads", Json::uint(walk.telemetry.local_hits)),
        ("index_reads", Json::uint(pages)),
        (
            "post_reads",
            Json::uint(read_post(reader, commit.data_root(), release).await?),
        ),
    ]))
}

#[derive(Debug, PartialEq)]
pub(super) struct Delivery {
    pub elapsed: u64,
    pub traffic: Batch,
    pub replay: Json,
    pub order: Json,
    pub local_hits: u64,
    pub fetched: u64,
}

impl Delivery {
    pub fn json(&self) -> Json {
        object([
            ("elapsed_ns", Json::uint(self.elapsed)),
            ("traffic", self.traffic.details.clone()),
            ("graph_local_hits", Json::uint(self.local_hits)),
            ("graph_remote_fetches", Json::uint(self.fetched)),
            ("local_replay", self.replay.clone()),
            ("ordered_requests", self.order.clone()),
        ])
    }
}

pub(super) struct Network<'a> {
    pub sim: &'a mut Simulator,
    pub probe: &'a Probe,
    pub transport: TransportKind,
    pub plan: &'a Plan,
}

impl Network<'_> {
    pub fn deliver(
        &mut self,
        sam: &Site,
        reader: &mut Site,
        installed: &Published,
        i: usize,
    ) -> Result<Delivery, Error> {
        let release = &self.plan.releases[i];
        let cold = reader.ctx.store().durable_object_cids();
        let script = Arc::new(Script {
            from: reader.ctx.host_id(),
            to: sam.ctx.host_id(),
            transport: self.transport,
            faults: (i == 1).then(|| (release.commit.clone(), release.tree.root.cid().clone())),
            order: Mutex::default(),
        });
        let hook = self.sim.add_fault_hook(script.clone());
        let before = self.sim.network_telemetry();
        let start = self.sim.now();
        let (head, bytes) = self
            .sim
            .block_on(accept(reader.host.clone(), sam.host.peer_id().clone()))??;
        if head != installed.head
            || bytes.as_ref() != installed.raw
            || head.target_cid() != &release.commit
            || head.history_index() != release.index.as_ref()
        {
            return Err("wrong signed response".into());
        }
        reader.ledger.policy();
        reader.ledger.sample(&reader.ctx, self.plan)?;
        let walk = self
            .sim
            .block_on(pull(reader.host.clone(), head.clone(), i == 1))??;
        if !self.sim.remove_fault_hook(hook) || walk.objects != release.grant {
            return Err("wrong release bytes or lost call observer".into());
        }
        let store = reader.ctx.store();
        reader.ledger.check(store)?;
        let replay = ready(replay(&reader.host, release, self.plan))?;
        ready(async {
            if let Some(index) = head.history_index() {
                reader.host.store().pin_object(index).await?;
            }
            let promoted = reader
                .host
                .promote_readable_head(head.collection_id(), &Verify, None)
                .await?;
            if promoted != head {
                return Err("wrong readable head".into());
            }
            Ok(())
        })?;
        reader.ledger.release(release, 0);
        reader.ledger.sample(&reader.ctx, self.plan)?;
        let traffic = self
            .probe
            .finish_batch(&before, &self.sim.network_telemetry())?;
        let order = script.order.lock().expect("publication call log poisoned");
        let missing: BTreeSet<_> = release
            .grant
            .keys()
            .filter(|cid| !cold.contains(*cid))
            .collect();
        if order.first() != Some(&None)
            || order.iter().flatten().collect::<BTreeSet<_>>() != missing
            || order.len() != 1 + missing.len() + 2 * i
            || traffic.requests != order.len() as u64
            || traffic.failed != 2 * i
            || traffic.retries != i
        {
            return Err("unexpected reader requests, cache misses or fault outcomes".into());
        }
        Ok(Delivery {
            elapsed: self.sim.now().0 - start.0,
            traffic,
            replay,
            local_hits: walk.local,
            fetched: walk.remote,
            order: Json::Array(
                order
                    .iter()
                    .map(|cid| {
                        Json::string(cid.as_ref().map_or_else(|| "head".into(), Cid::to_text))
                    })
                    .collect(),
            ),
        })
    }

    /// A separate diagnostic audience, after the timed retention window.
    /// Ask about every private-only ID in *both* arms, even absent objects.
    pub fn probe_grants(
        &mut self,
        sam: &Site,
        photo: &Site,
        caller: &Site,
    ) -> Result<Batch, Error> {
        let before = self.sim.network_telemetry();
        let [first, last] = &self.plan.releases;
        let mut denied = self.plan.private.clone();
        denied.extend(
            first
                .grant
                .keys()
                .filter(|c| !last.grant.contains_key(*c))
                .cloned(),
        );
        denied.extend(self.plan.photo.objects.keys().cloned());
        let probes = 2 * denied.len();
        let client = caller.host.clone();
        let blog = sam.host.peer_id().clone();
        let album = photo.host.peer_id().clone();
        let photo_root = self.plan.photo.root.cid().clone();
        let post_root = last.tree.root.cid().clone();
        let expected = self.plan.photo.objects[&photo_root].clone();
        let first_client = client.clone();
        let first_album = album.clone();
        let first_photo = photo_root.clone();
        let reply = self.sim.block_on(async move {
            first_client
                .peer_client()
                .get_object(&first_album, &first_photo)
                .await
        })??;
        if reply.as_ref() != expected.as_ref() || !photo.ctx.clear_handler() {
            return Err("photo grant could not be read and withdrawn".into());
        }
        self.sim.block_on(async move {
            let client = client.peer_client();
            if client.get_object(&album, &photo_root).await
                != Err(PeerClientError::Transport(TransportError::Unreachable))
            {
                return Err("withdrawn photo share did not close");
            }
            let rejection = PeerClientError::Transport(TransportError::Rejected);
            if client.list_roots(&blog).await != Err(rejection.clone()) {
                return Err("inventory disclosure");
            }
            for cid in &denied {
                if client.get_object(&blog, cid).await != Err(rejection.clone())
                    || client.has_object(&blog, cid).await != Err(rejection.clone())
                {
                    return Err("direct object or presence disclosure");
                }
            }
            client
                .get_object(&blog, &post_root)
                .await
                .map_err(|_| "photo withdrawal disturbed blog")?;
            Ok(())
        })??;
        let batch = self
            .probe
            .finish_batch(&before, &self.sim.network_telemetry())?;
        if batch.requests != (probes + 4) as u64 || batch.failed != probes + 2 {
            return Err("missing or unexpected scope audit responses".into());
        }
        Ok(batch)
    }
}
