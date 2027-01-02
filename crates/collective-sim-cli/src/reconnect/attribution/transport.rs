//! Only sampled endpoints have a sink. A service knows its own page, load
//! and inbox, not the client population, the author's role or the answers.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use collective_host::{
    AnnounceRootRequest, AnnounceRootResponse, GetObjectRequest, OP_ANNOUNCE_ROOT, OP_GET_OBJECT,
};
use collective_object::{Cid, EncodedObject};
use collective_runtime::{BoxFuture, Clock, DurationNs, InstantNs};
use collective_sim::HostContext;
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, ClientRole, ClientWindows, ContactScope, OperationId,
    PeerContext, PeerHandler, PeerId, PeerTransport, ScopedPeer, SessionAcceptor, TransportError,
    TransportKind,
};

use super::observer::{Hint, Reply, Sender, Transcript};
use super::{Error, GAP, Publication, ROUNDS};
use crate::reconnect::END;
use crate::reconnect::evidence::{Channels, Notice, Statements};
use crate::reconnect::network::{Connector, Contact};

pub(super) type Sink = Arc<Mutex<Transcript>>;
const TIMEOUT: DurationNs = DurationNs::from_secs(2);
const SHORT: DurationNs = DurationNs::from_millis(1);
const SLOT: DurationNs = DurationNs::from_secs(2);

pub(super) struct Listener {
    pub acceptor: Option<SessionAcceptor>,
    pub page: Arc<EncodedObject>,
    pub clock: Arc<dyn Clock>,
    pub load: [u8; ROUNDS],
    pub inbox: Mutex<BTreeSet<Cid>>,
    pub sink: Option<Sink>,
}

impl Listener {
    fn sender(&self, ctx: &PeerContext) -> Result<Sender, TransportError> {
        let reject = TransportError::Rejected;
        match (&self.acceptor, ctx.transport(), ctx.source(), ctx.peer_id()) {
            (None, TransportKind::Sim, Some(label), None) => Ok(Sender::Address(
                label.as_bytes().try_into().map_err(|_| reject)?,
            )),
            (Some(a), TransportKind::Tor, None, Some(window))
                if ctx.admitted_by(a)?.client_role() == ClientRole::Publisher
                    && a.server().scope == ContactScope::PublicTorOnly =>
            {
                Ok(Sender::Window(
                    window.as_bytes().try_into().map_err(|_| reject)?,
                ))
            }
            _ => Err(reject),
        }
    }
}

impl PeerHandler for Listener {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            let reject = TransportError::Rejected;
            if op == OP_GET_OBJECT {
                let session = ctx.admitted_by(self.acceptor.as_ref().ok_or(reject)?)?;
                if session.client_role() != ClientRole::Reader {
                    return Err(reject);
                }
                let req = GetObjectRequest::decode(&payload).map_err(|_| reject)?;
                if req.cid() != self.page.cid() {
                    return Err(TransportError::NotFound);
                }
                let slot = self.clock.now().0 / SLOT.0;
                if (1..=ROUNDS as u64).contains(&slot) {
                    let busy = self.load[slot as usize - 1];
                    self.clock
                        .sleep(DurationNs::from_millis(600 * u64::from(busy)))
                        .await;
                }
                return Ok(Bytes::copy_from_slice(self.page.raw_bytes()));
            }
            if op != OP_ANNOUNCE_ROOT {
                return Err(reject);
            }
            let sender = self.sender(ctx)?;
            let entry = AnnounceRootRequest::decode(&payload)
                .map_err(|_| reject)?
                .into_root_cid();
            if let Some(sink) = &self.sink {
                sink.lock()
                    .expect("sampled announcements")
                    .hints
                    .push(Hint {
                        entry: entry.clone(),
                        sender,
                        at: self.clock.now(),
                    });
            }
            // Two distinct hints fit. An acknowledgement can miss its
            // deadline even though the hint arrived and a retry is harmless.
            let accepted = {
                let mut inbox = self.inbox.lock().expect("publication inbox");
                inbox.contains(&entry) || (inbox.len() < 2 && inbox.insert(entry))
            };
            self.clock.sleep(DurationNs::from_millis(500)).await;
            Ok(AnnounceRootResponse::new(accepted).encode())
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

pub(super) struct Visit {
    ctx: HostContext,
    contact: Contact,
    direct: Option<[u8; 2]>,
    connector: Connector,
    windows: ClientWindows,
}

impl Visit {
    pub fn new(
        ctx: &HostContext,
        notice: &Notice,
        docs: &Arc<Statements>,
        channels: &Arc<Channels>,
        role: ClientRole,
    ) -> Result<Self, Error> {
        let clock = ctx.clock_arc();
        let contact = Contact::new(clock.clone(), docs, notice)?;
        let server = contact.route.peer();
        let direct = (server.scope == ContactScope::PublicDirect)
            .then(|| notice.body().endpoints[0].descriptor.as_bytes().try_into())
            .transpose()?;
        let connector = Connector::new(ctx, clock.clone(), server.scope, channels)?;
        let random = ctx.crypto_stream(&format!("role-privacy-v1/{role:?}/{}", server.peer_id));
        let lifetime = DurationNs::from_secs(30);
        let windows = ClientWindows::new(clock, random, lifetime, lifetime);
        Ok(Self {
            ctx: ctx.clone(),
            contact,
            direct,
            connector,
            windows,
        })
    }

    /// A publisher landmark is a single verified reply. A holder visit
    /// spans five ordinary reads, an unavailable object and a short deadline.
    pub async fn read(
        mut self,
        page: Cid,
        publication: Option<Publication>,
        sink: Option<Sink>,
    ) -> Result<ScopedPeer, Error> {
        let route = &self.contact.route;
        let window = self.windows.reader(page.as_canonical_bytes(), route.peer());
        let session = self.connector.open(route, &window, END).await?;
        let server = session.verified().server();
        let clock = self.ctx.clock();
        let (start, rounds) = match publication {
            Some(action) => (DurationNs::from_secs(u64::from(action.times()[0])), 1),
            None => (SLOT, ROUNDS),
        };
        for i in 0..rounds {
            let at = InstantNs(start.0 + SLOT.0 * i as u64);
            clock.sleep_until(at).await;
            if clock.now() != at {
                return Err(GAP.into());
            }
            let bytes = session
                .request(
                    &server.peer_id,
                    OP_GET_OBJECT,
                    GetObjectRequest::new(page.clone()).encode(),
                    CallOptions::new(TIMEOUT, 1024),
                )
                .await?;
            page.verify_raw_bytes(&bytes)?;
            if let Some(sink) = &sink {
                sink.lock().expect("sampled replies").replies.push(Reply {
                    server: server.clone(),
                    direct: self.direct,
                    at: clock.now(),
                    elapsed: clock.now().saturating_duration_since(at),
                });
            }
        }
        if publication.is_none() {
            for (cid, timeout, error) in [
                (
                    Cid::from_draft_sha256(b"absent"),
                    TIMEOUT,
                    TransportError::NotFound,
                ),
                (page, SHORT, TransportError::TimedOut),
            ] {
                let result = session
                    .request(
                        &server.peer_id,
                        OP_GET_OBJECT,
                        GetObjectRequest::new(cid).encode(),
                        CallOptions::new(timeout, 1024),
                    )
                    .await;
                if result != Err(error) {
                    return Err(GAP.into());
                }
            }
        }
        Ok(server.clone())
    }

    pub async fn publish(
        mut self,
        entries: [Cid; 2],
        action: Publication,
    ) -> Result<[Cid; 2], Error> {
        let route = &self.contact.route;
        let server = route.peer();
        let [_, edition, update] = action.times();
        for (entry, at) in entries.iter().zip([edition, update]) {
            let window = self.windows.publication(entry.as_canonical_bytes(), server);
            let (transport, peer): (Arc<dyn PeerTransport>, _) = match self.direct {
                Some(address) => (self.ctx.transport_arc(), PeerId::new(address.to_vec())),
                None => (
                    Arc::new(self.connector.open(route, &window, END).await?),
                    server.peer_id.clone(),
                ),
            };
            let deadline = InstantNs(DurationNs::from_secs(u64::from(at)).0);
            self.ctx.clock().sleep_until(deadline).await;
            if self.ctx.clock().now() != deadline {
                return Err(GAP.into());
            }
            let hint = AnnounceRootRequest::new(entry.clone()).encode();
            let send = |timeout| {
                transport.request(
                    &peer,
                    OP_ANNOUNCE_ROOT,
                    hint.clone(),
                    CallOptions::new(timeout, 16),
                )
            };
            match action {
                Publication::First if at == edition => {
                    if send(DurationNs::from_millis(350)).await != Err(TransportError::TimedOut) {
                        return Err(GAP.into());
                    }
                }
                Publication::Second { .. } if at == update => {
                    if send(SHORT).await != Err(TransportError::TimedOut) {
                        return Err(GAP.into());
                    }
                    continue;
                }
                _ => {}
            }
            let accepted = AnnounceRootResponse::decode(&send(TIMEOUT).await?)?.accepted();
            if accepted != matches!(action, Publication::First) {
                return Err(GAP.into());
            }
        }
        Ok(entries)
    }
}
