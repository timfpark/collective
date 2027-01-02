//! One trial RPC. Ask for exact HasObject answers by position in the
//! peer's ordinary sorted ListRoots reply. No server history or push feed.
//! A different list, response from a prior call, missing or invalid answer
//! invalidates the whole page, never an individual negative or positive.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use collective_host::{
    HAS_OBJECT_RESPONSE_BYTES, HasObjectRequest, HasObjectResponse, ListRootsResponse,
    OP_HAS_OBJECT, OP_LIST_ROOTS, encode_list_roots_request,
};
use collective_object::Cid;
use collective_runtime::{BoxFuture, ChaCha20Rng, Clock, DeterministicRng, DurationNs};
use collective_sim::HostContext;
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, OperationId, PeerContext, PeerHandler, PeerId,
    PeerTransport, RequestReply, StreamOptions, TransportError,
};
use sha2::{Digest, Sha256};

use super::super::Event;
use super::Catalog;
use crate::runner::during;
use crate::traffic::{Origin, Probe};

pub(super) const CHECK: OperationId = OperationId::from_static("trial.he19.roots");
pub(super) const WIDTH: usize = u16::BITS as usize;
pub(in crate::traffic::repair) type Answer = Result<(u64, HasObjectResponse), TransportError>;
const TAG: usize = 32;
const REQUEST: usize = 19; // version, selection mask, fresh 16-byte challenge
const REPLY_LIMIT: usize = TAG + WIDTH * HAS_OBJECT_RESPONSE_BYTES;
const LIFETIME: u64 = DurationNs::from_secs(5).as_nanos();

pub(super) fn covers(sent: u64, received: u64, used: usize) -> bool {
    sent == REQUEST as u64
        && received <= REPLY_LIMIT as u64
        && received >= (TAG + 2 * HAS_OBJECT_RESPONSE_BYTES) as u64
        && (received - TAG as u64).is_multiple_of(HAS_OBJECT_RESPONSE_BYTES as u64)
        && received >= (TAG + used * HAS_OBJECT_RESPONSE_BYTES) as u64
}

fn selected(roots: &[Cid], mask: u16) -> impl Iterator<Item = (usize, &Cid)> {
    roots
        .iter()
        .take(WIDTH)
        .enumerate()
        .filter(move |(i, _)| mask & (1 << i) != 0)
}

// Bind positions to the exact ordered names without publishing a stable
// inventory fingerprint. This is not a possession or authentication proof.
fn binding(request: &[u8], roots: &[Cid], mask: u16, replies: &[u8]) -> [u8; TAG] {
    let mut hash = Sha256::new();
    hash.update(request);
    for (_, cid) in selected(roots, mask) {
        hash.update(cid.as_canonical_bytes());
    }
    hash.update(replies);
    hash.finalize().into()
}

struct Server {
    inner: Arc<dyn PeerHandler>,
    contacts: Vec<PeerId>,
}

impl Server {
    async fn check(&self, ctx: &PeerContext, request: Bytes) -> Result<Bytes, TransportError> {
        if request.len() != REQUEST || request[0] != 1 {
            return Err(TransportError::Rejected);
        }
        let mask = u16::from_be_bytes([request[1], request[2]]);
        if mask.count_ones() < 2 {
            return Err(TransportError::Rejected);
        }
        let page = self
            .inner
            .handle_request(ctx, OP_LIST_ROOTS, encode_list_roots_request())
            .await?;
        let list = ListRootsResponse::decode(&page).map_err(|_| TransportError::Rejected)?;
        let roots = list.roots();
        if selected(roots, mask).count() != mask.count_ones() as usize {
            return Err(TransportError::Rejected);
        }
        let mut bytes = Vec::with_capacity(REPLY_LIMIT);
        for (_, cid) in selected(roots, mask) {
            let query = HasObjectRequest::new(cid.clone()).encode();
            let reply = self.inner.handle_request(ctx, OP_HAS_OBJECT, query).await?;
            if reply.len() != HAS_OBJECT_RESPONSE_BYTES {
                return Err(TransportError::MalformedResponse);
            }
            bytes.extend_from_slice(&reply);
        }
        bytes.extend_from_slice(&binding(&request, roots, mask, &bytes));
        Ok(Bytes::from(bytes))
    }
}

impl PeerHandler for Server {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        data: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            let reply = self.handle_request_reply(ctx, op, data).await?;
            Ok(reply.bytes().clone())
        })
    }

    fn handle_request_reply<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        data: Bytes,
    ) -> BoxFuture<'a, Result<RequestReply, TransportError>> {
        // Fixed introductions in one isolated simulated public pool. Source
        // labels are not an authentication mechanism for real connections.
        if !ctx.source().is_some_and(|p| self.contacts.contains(p)) {
            return Box::pin(async { Err(TransportError::Rejected) });
        }
        if op != CHECK {
            return self.inner.handle_request_reply(ctx, op, data);
        }
        Box::pin(async move { self.check(ctx, data).await.map(RequestReply::new) })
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

type Answers = [Option<HasObjectResponse>; WIDTH];
type Delivery = dyn Fn(&PeerId, &Cid, Answer) + Send + Sync;

#[derive(Default)]
struct Page {
    roots: Vec<Cid>,
    previous: u16,
    acknowledged: u16,
    issued: u64,
    received: u64,
    answers: Option<Result<Answers, TransportError>>,
}

impl Page {
    fn refresh(&mut self, listed: ListRootsResponse) {
        let roots: Vec<_> = listed.into_roots().into_iter().take(WIDTH).collect();
        let previous = if roots == self.roots {
            self.acknowledged
        } else {
            0
        };
        *self = Self {
            roots,
            previous,
            ..Self::default()
        };
    }

    fn decode(&self, request: &[u8], data: &[u8]) -> Result<Answers, TransportError> {
        let n = self.previous.count_ones() as usize * HAS_OBJECT_RESPONSE_BYTES;
        if data.len() != n + TAG
            || binding(request, &self.roots, self.previous, &data[..n]) != data[n..]
        {
            return Err(TransportError::MalformedResponse);
        }
        let mut answers = [None; WIDTH];
        for ((i, _), bytes) in selected(&self.roots, self.previous)
            .zip(data[..n].as_chunks::<HAS_OBJECT_RESPONSE_BYTES>().0)
        {
            answers[i] = Some(
                HasObjectResponse::decode(bytes).map_err(|_| TransportError::MalformedResponse)?,
            );
        }
        Ok(answers)
    }

    fn take(&mut self, index: usize, now: u64) -> Answer {
        let answers = self
            .answers
            .as_mut()
            .expect("batch attempted")
            .as_mut()
            .map_err(|e| *e)?;
        if now - self.issued >= LIFETIME {
            return Err(TransportError::TimedOut);
        }
        let status = answers[index]
            .take()
            .ok_or(TransportError::MalformedResponse)?;
        Ok((self.received, status))
    }

    fn state_bytes(&self) -> usize {
        // Two masks, page outcome, two times, reserved answers and names.
        2 * size_of::<u16>()
            + 1
            + 2 * size_of::<u64>()
            + WIDTH * HAS_OBJECT_RESPONSE_BYTES
            + self
                .roots
                .iter()
                .map(|r| r.as_canonical_bytes().len())
                .sum::<usize>()
    }
}

struct Client {
    inner: Arc<dyn PeerTransport>,
    clock: Arc<dyn Clock>,
    rng: Mutex<ChaCha20Rng>,
    pages: Mutex<BTreeMap<PeerId, Page>>,
    peak: Option<Arc<AtomicU64>>,
    record: Box<Delivery>,
}

impl Client {
    async fn ask(
        &self,
        peer: &PeerId,
        opts: &CallOptions,
        page: &mut Page,
    ) -> Result<Answers, TransportError> {
        let mut request = [1; REQUEST];
        request[1..3].copy_from_slice(&page.previous.to_be_bytes());
        self.rng
            .lock()
            .expect("inventory RNG")
            .fill_bytes(&mut request[3..]);
        page.issued = self.clock.now().as_nanos();
        let limited = opts
            .clone()
            .with_timeout(DurationNs::from_nanos(opts.timeout.as_nanos() / 2))
            .with_max_response_bytes(REPLY_LIMIT);
        let call = self
            .inner
            .request(peer, CHECK, Bytes::copy_from_slice(&request), limited);
        let raw = during(Origin::Coordination, call).await?;
        page.received = self.clock.now().as_nanos();
        page.decode(&request, &raw)
    }

    async fn probe(
        &self,
        peer: &PeerId,
        data: Bytes,
        opts: CallOptions,
        page: &mut Page,
    ) -> Result<Bytes, TransportError> {
        let cid = HasObjectRequest::decode(&data)
            .map_err(|_| TransportError::Rejected)?
            .into_cid();
        let Some(index) = page.roots.iter().position(|r| r == &cid) else {
            return self.inner.request(peer, OP_HAS_OBJECT, data, opts).await;
        };
        let bit = 1 << index;
        if page.previous.count_ones() >= 2
            && page.previous & bit != 0
            && page.acknowledged & bit == 0
        {
            if page.answers.is_none() {
                page.answers = Some(self.ask(peer, &opts, page).await);
            }
            if opts.cancel.is_cancelled() {
                return Err(TransportError::Cancelled);
            }
            let answer = page.take(index, self.clock.now().as_nanos());
            (self.record)(peer, &cid, answer);
            if let Ok((_, status)) = answer {
                page.acknowledged |= bit;
                return Ok(status.encode());
            }
        }
        let raw = self.inner.request(peer, OP_HAS_OBJECT, data, opts).await?;
        if HasObjectResponse::decode(&raw).is_ok() {
            page.acknowledged |= bit;
        }
        Ok(raw)
    }
}

impl PeerTransport for Client {
    fn request<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        data: Bytes,
        opts: CallOptions,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        if op != OP_LIST_ROOTS && op != OP_HAS_OBJECT {
            return self.inner.request(peer, op, data, opts);
        }
        Box::pin(async move {
            if opts.cancel.is_cancelled() {
                return Err(TransportError::Cancelled);
            }
            // Only the serialized reconciler lists or probes. Leave an empty
            // slot so a cancelled refresh forgets answers, not the contact.
            let mut page = self
                .pages
                .lock()
                .expect("inventory pages")
                .get_mut(peer)
                .map(std::mem::take)
                .ok_or(TransportError::Rejected)?;
            let listing = op == OP_LIST_ROOTS;
            let reply = if listing {
                let reply = self.inner.request(peer, op, data, opts).await;
                match reply
                    .as_ref()
                    .ok()
                    .and_then(|raw| ListRootsResponse::decode(raw).ok())
                {
                    Some(list) => page.refresh(list),
                    None => page = Page::default(),
                }
                reply
            } else {
                self.probe(peer, data, opts, &mut page).await
            };
            let mut pages = self.pages.lock().expect("inventory pages");
            *pages.get_mut(peer).expect("fixed contact") = page;
            if listing && let Some(peak) = &self.peak {
                let bytes = pages
                    .iter()
                    .map(|(p, page)| 2 * p.as_bytes().len() + page.state_bytes())
                    .sum::<usize>();
                peak.fetch_max(bytes as u64, Ordering::Relaxed);
            }
            reply
        })
    }

    fn open_stream<'a>(
        &'a self,
        peer: &'a PeerId,
        op: OperationId,
        data: Bytes,
        opts: StreamOptions,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.inner.open_stream(peer, op, data, opts)
    }
}

impl Catalog {
    pub(crate) fn client(
        &self,
        ctx: &HostContext,
        contacts: &[PeerId],
        inner: Arc<dyn PeerTransport>,
        traffic: Option<&Probe>,
    ) -> Arc<dyn PeerTransport> {
        if !self.exact {
            return inner;
        }
        let id = ctx.host_id();
        let probe = traffic.cloned();
        let pages = contacts
            .iter()
            .filter(|p| *p != ctx.peer_id())
            .cloned()
            .map(|p| (p, Page::default()))
            .collect();
        Arc::new(Client {
            inner,
            pages: Mutex::new(pages),
            rng: Mutex::new(ctx.rng_source().derive_chacha("he-19/exact")),
            clock: ctx.clock_arc(),
            peak: traffic.map(|_| self.history[id.as_u64() as usize].clone()),
            record: Box::new(move |peer, cid, status| {
                if let Some(probe) = &probe
                    && let Some(log) = &mut probe.ledger().repairs
                {
                    log.record(Event::Batch(id, peer.clone(), cid.clone(), status));
                }
            }),
        })
    }

    pub(crate) fn server(
        &self,
        contacts: Vec<PeerId>,
        inner: Arc<dyn PeerHandler>,
    ) -> Arc<dyn PeerHandler> {
        if self.exact {
            Arc::new(Server { contacts, inner })
        } else {
            inner
        }
    }
}
