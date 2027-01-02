use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use collective_runtime::{BoxFuture, CancellationToken};
use collective_sim::{HostConfig, Simulator};
use collective_transport::{
    BoxChunkStream, Bytes, ChunkStream, OperationId, PeerContext, PeerHandler, PeerTransport,
    StreamOptions, TransportError,
};

struct ProbeStream {
    cancel: CancellationToken,
    cancelled_at_drop: Arc<Mutex<Vec<bool>>>,
}

impl ChunkStream for ProbeStream {
    fn poll_next_chunk(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, TransportError>>> {
        Poll::Ready(None)
    }
}

impl Drop for ProbeStream {
    fn drop(&mut self) {
        self.cancelled_at_drop
            .lock()
            .unwrap()
            .push(self.cancel.is_cancelled());
    }
}

struct ProbeHandler(Arc<Mutex<Vec<bool>>>);

impl PeerHandler for ProbeHandler {
    fn handle_request<'a>(
        &'a self,
        _ctx: &'a PeerContext,
        _op: OperationId,
        _payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        unreachable!()
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        _op: OperationId,
        _payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        Box::pin(async move {
            Ok(BoxChunkStream::new(ProbeStream {
                cancel: ctx.cancel().clone(),
                cancelled_at_drop: Arc::clone(&self.0),
            }))
        })
    }
}

#[test]
fn early_drop_cancels_before_releasing_the_producer_but_clean_eof_does_not() {
    let mut sim = Simulator::with_seed(42);
    let caller = sim.add_host(HostConfig::new(4096)).unwrap();
    let server = sim
        .add_host(HostConfig::new(4096).with_max_concurrent_inbound(1))
        .unwrap();
    let cancelled_at_drop = Arc::new(Mutex::new(Vec::new()));
    assert!(server.register_handler(Arc::new(ProbeHandler(Arc::clone(&cancelled_at_drop)))));

    let peer = server.peer_id().clone();
    sim.block_on(async move {
        let open = || {
            caller.transport().open_stream(
                &peer,
                OperationId::from_static("test.stream"),
                Bytes::new(),
                StreamOptions::default(),
            )
        };
        drop(open().await.unwrap());
        assert_eq!(*cancelled_at_drop.lock().unwrap(), [true]);

        let mut stream = open().await.unwrap();
        assert_eq!(stream.next_chunk().await, None);
        assert_eq!(*cancelled_at_drop.lock().unwrap(), [true, false]);
    })
    .unwrap();
    assert_eq!(server.inbound_available_permits(), Some(1));
    assert_eq!(sim.active_transfer_count(), 0);
}
