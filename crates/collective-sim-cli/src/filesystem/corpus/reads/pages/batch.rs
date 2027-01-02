//! Collect only the first transport attempts from one reader frontier. The
//! host has already checked its cache, CID support and eligible peers. Keep
//! its individual futures for verification, caching, backoff and cancellation.

use std::sync::Mutex;

use collective_host::{GetObjectRequest, Host, OP_GET_OBJECT};
use collective_object::Cid;
use collective_runtime::{CancellationToken, Receiver, Sender, bounded_channel};
use collective_transport::{Bytes, CallOptions, PeerId, TransportError};

use super::wire::{self, Receipt, Reply};
use super::{MAX_WIDTH, RAW_LIMIT};

#[derive(Default)]
pub(super) struct Collector(Mutex<Option<Batch>>);

pub(super) struct Batch {
    reader: PeerId,
    source: PeerId,
    eligible: Vec<Cid>,
    cids: Vec<Cid>,
    waiting: Vec<Sender<Reply>>,
}

impl Collector {
    pub fn open(&self, reader: &Host, group: &[&Cid]) {
        let peers = reader.known_peers();
        let [source] = peers.as_slice() else {
            return; // No unique source: leave routing to the ordinary host.
        };
        let batch = Batch {
            reader: reader.peer_id().clone(),
            source: source.clone(),
            eligible: group.iter().copied().cloned().collect(),
            cids: Vec::new(),
            waiting: Vec::new(),
        };
        let prior = self.0.lock().expect("batch poisoned").replace(batch);
        assert!(prior.is_none());
    }

    pub fn collect(
        &self,
        reader: &PeerId,
        source: &PeerId,
        payload: &Bytes,
        opts: &CallOptions,
    ) -> Result<Option<Receiver<Reply>>, TransportError> {
        let mut window = self.0.lock().expect("batch poisoned");
        let Some(batch) = window.as_mut() else {
            return Ok(None);
        };
        if opts.cancel.is_cancelled() {
            return Err(TransportError::Cancelled);
        }
        let get = GetObjectRequest::decode(payload).map_err(|_| TransportError::Rejected)?;
        if reader != &batch.reader
            || source != &batch.source
            || !batch.eligible.contains(get.cid())
            || batch.cids.contains(get.cid())
            || batch.cids.len() == MAX_WIDTH
            || opts.max_response_bytes != RAW_LIMIT
            || !opts.idempotent
        {
            return Err(TransportError::Rejected);
        }
        let (send, receive) = bounded_channel(1);
        batch.cids.push(get.into_cid());
        batch.waiting.push(send);
        Ok(Some(receive))
    }

    pub fn close(&self) -> Option<Batch> {
        self.0.lock().expect("batch poisoned").take()
    }
}

impl Batch {
    pub fn is_empty(&self) -> bool {
        self.cids.is_empty()
    }

    /// The collection window is closed before dispatch. A singleton and any
    /// retries (including pages deferred for space) use ordinary GetObject.
    pub async fn send(self, reader: &Host, cancel: &CancellationToken) -> Option<Receipt> {
        let transport = reader.peer_client().transport();
        let opts = CallOptions::new(reader.config().request_timeout, wire::RESPONSE_LIMIT)
            .with_idempotent(true)
            .with_cancel(cancel.clone());
        if let [cid] = self.cids.as_slice() {
            let get = GetObjectRequest::new(cid.clone()).encode();
            let reply = transport
                .request(&self.source, OP_GET_OBJECT, get, opts)
                .await;
            assert!(self.waiting[0].try_send(reply).is_ok());
            return None;
        }
        let decoded = match wire::request(&self.cids) {
            Ok(payload) => transport
                .request(&self.source, wire::GET_MANY, payload, opts)
                .await
                .and_then(|reply| wire::decode(&self.cids, reply)),
            Err(e) => Err(e),
        };
        match decoded {
            Ok((receipt, mut replies)) => {
                for (cid, send) in self.cids.iter().zip(self.waiting) {
                    let reply = replies.remove(cid).expect("complete batch");
                    assert!(send.try_send(reply).is_ok());
                }
                Some(receipt)
            }
            Err(e) => {
                for send in self.waiting {
                    assert!(send.try_send(Err(e)).is_ok());
                }
                None
            }
        }
    }
}
