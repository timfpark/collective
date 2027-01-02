use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use collective_runtime::{BoxFuture, CancellationToken, Clock, DurationNs};
use collective_transport::{
    BoxChunkStream, Bytes, OperationId, PeerContext, PeerHandler, PeerId, TransportError,
    TransportKind,
};

pub(crate) const OP_GET_OBJ: OperationId = OperationId::from_static("obj.get");
pub(crate) const OP_STREAM_SHARD: OperationId = OperationId::from_static("shard.stream");
pub(crate) const OP_ECHO: OperationId = OperationId::from_static("test.echo");
pub(crate) const OP_SLOW: OperationId = OperationId::from_static("test.slow");
pub(crate) const OP_MISSING: OperationId = OperationId::from_static("test.missing");

pub(crate) struct StaticResponseHandler {
    response: Bytes,
    chunks: Vec<Bytes>,
    calls: AtomicUsize,
    last_caller: Mutex<Option<(Option<PeerId>, TransportKind)>>,
}

impl StaticResponseHandler {
    pub(crate) fn new(response: Bytes, chunks: Vec<Bytes>) -> Arc<Self> {
        Arc::new(Self {
            response,
            chunks,
            calls: AtomicUsize::new(0),
            last_caller: Mutex::new(None),
        })
    }

    pub(crate) fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    pub(crate) fn last_caller(&self) -> Option<(Option<PeerId>, TransportKind)> {
        self.last_caller.lock().unwrap().clone()
    }
}

impl PeerHandler for StaticResponseHandler {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(ctx.peer_id(), None);
        *self.last_caller.lock().unwrap() = Some((ctx.source().cloned(), ctx.transport()));
        Box::pin(async move {
            if op == OP_MISSING {
                return Err(TransportError::NotFound);
            }
            if op == OP_ECHO {
                return Ok(payload);
            }
            Ok(self.response.clone())
        })
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        _payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(ctx.peer_id(), None);
        *self.last_caller.lock().unwrap() = Some((ctx.source().cloned(), ctx.transport()));
        let chunks = self.chunks.clone();
        Box::pin(async move {
            if op == OP_MISSING {
                return Err(TransportError::NotFound);
            }
            Ok(BoxChunkStream::from_chunks(chunks.into_iter().map(Ok)))
        })
    }
}

pub(crate) struct DelayedHandler {
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) delay: DurationNs,
    pub(crate) response: Bytes,
    pub(crate) observed_cancel: Arc<AtomicBool>,
}

impl PeerHandler for DelayedHandler {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        _op: OperationId,
        _payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        let clock = Arc::clone(&self.clock);
        let delay = self.delay;
        let response = self.response.clone();
        let observed_cancel = Arc::clone(&self.observed_cancel);
        let cancel = ctx.cancel().clone();
        Box::pin(async move {
            struct CancelWatch {
                cancel: CancellationToken,
                flag: Arc<AtomicBool>,
            }
            impl Drop for CancelWatch {
                fn drop(&mut self) {
                    if self.cancel.is_cancelled() {
                        self.flag.store(true, Ordering::SeqCst);
                    }
                }
            }
            let _watch = CancelWatch {
                cancel,
                flag: observed_cancel,
            };
            clock.sleep(delay).await;
            Ok(response)
        })
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        _op: OperationId,
        _payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        let clock = Arc::clone(&self.clock);
        let delay = self.delay;
        let observed_cancel = Arc::clone(&self.observed_cancel);
        let cancel = ctx.cancel().clone();
        Box::pin(async move {
            struct CancelWatch {
                cancel: CancellationToken,
                flag: Arc<AtomicBool>,
            }
            impl Drop for CancelWatch {
                fn drop(&mut self) {
                    if self.cancel.is_cancelled() {
                        self.flag.store(true, Ordering::SeqCst);
                    }
                }
            }
            let _watch = CancelWatch {
                cancel,
                flag: observed_cancel,
            };
            clock.sleep(delay).await;
            Ok(BoxChunkStream::empty())
        })
    }
}
