use std::future::pending;

use collective_host::{OP_GET_OBJECT, PeerClientError, ReadError};
use collective_runtime::{BoxFuture, CancellationToken, Sender, bounded_channel};
use collective_transport::{
    BoxChunkStream, Bytes, OperationId, PeerContext, StreamDialer, TransportKind,
};

use super::*;

enum Fault {
    Corrupt,
    HoldReply(Sender<CancellationToken>),
}

struct Intercept {
    handler: Arc<dyn PeerHandler>,
    fault: Fault,
}

impl PeerHandler for Intercept {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            assert_eq!(ctx.transport(), TransportKind::DirectTcp);
            assert_eq!(ctx.peer_id(), None);
            assert_eq!(op, OP_GET_OBJECT);
            let reply = self.handler.handle_request(ctx, op, payload).await?;
            match &self.fault {
                Fault::Corrupt => {
                    let mut bytes = reply.to_vec();
                    bytes[0] ^= 0xff;
                    Ok(bytes.into())
                }
                Fault::HoldReply(started) => {
                    started.try_send(ctx.cancel().clone()).unwrap();
                    pending().await
                }
            }
        })
    }

    fn handle_stream<'a>(
        &'a self,
        _: &'a PeerContext,
        _: OperationId,
        _: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        panic!("object fetch must use a bounded request")
    }
}

fn intercept(pair: &Pair, fault: Fault) -> Server {
    pair.serve_one(Arc::new(Intercept {
        handler: pair.publisher.peer_handler(),
        fault,
    }))
    .unwrap()
}

#[tokio::test]
async fn corrupt_envelope_is_a_cid_mismatch_before_parsing_or_caching() {
    timeout(DEADLINE, async {
        let pair = Pair::start().await.unwrap();
        let server = intercept(&pair, Fault::Corrupt);
        let error = pair
            .reader
            .fetch_object_bytes(&pair.original.cid)
            .await
            .unwrap_err();
        let ReadError::FetchFailed {
            last_error: PeerClientError::IntegrityMismatch { expected, actual },
            telemetry,
            ..
        } = error
        else {
            panic!("expected a peer integrity failure, got {error:?}");
        };
        assert_eq!(expected, pair.original.cid);
        assert_ne!(actual, expected);
        assert_eq!(telemetry.corrupt_rejections, 1);
        assert_eq!(telemetry.remote_fetches, 0);
        assert_eq!(
            pair.reader
                .store()
                .storage_usage()
                .await
                .unwrap()
                .live_object_bytes,
            0
        );
        pair.finish(server).await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn publisher_disconnect_is_unreachable_not_corruption() {
    timeout(DEADLINE, async {
        let pair = Pair::start().await.unwrap();
        let (started, mut ready) = bounded_channel(1);
        let server = intercept(&pair, Fault::HoldReply(started));
        let (result, ()) = tokio::join!(
            pair.reader
                .peer_client()
                .get_object(pair.publisher.peer_id(), &pair.original.cid),
            async {
                ready.recv().await.unwrap();
                pair.publisher.cancellation_token().cancel();
            }
        );
        assert_eq!(
            result,
            Err(PeerClientError::Transport(TransportError::Unreachable))
        );
        assert_eq!(
            pair.finish(server).await.unwrap(),
            Err(TransportError::Cancelled)
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelling_an_active_fetch_releases_handler_tasks_and_listener() {
    timeout(DEADLINE, async {
        let pair = Pair::start().await.unwrap();
        let endpoint = pair.listener.local_endpoints().pop().unwrap();
        let (started, mut ready) = bounded_channel(1);
        let server = intercept(&pair, Fault::HoldReply(started));
        let cancel = CancellationToken::new();
        let (result, handler) = tokio::join!(
            pair.reader
                .fetch_object_bytes_with_cancel(&pair.original.cid, cancel.clone()),
            async {
                let handler = ready.recv().await.unwrap();
                cancel.cancel();
                handler
            }
        );
        assert!(matches!(result, Err(ReadError::Cancelled { .. })));
        // The reader is still alive. Its cancelled call alone must release the server.
        handler.cancelled().await;
        assert!(
            !pair
                .reader
                .store()
                .contains_object(&pair.original.cid)
                .await
                .unwrap()
        );
        assert_eq!(
            pair.finish(server).await.unwrap(),
            Err(TransportError::Unreachable)
        );
        assert_eq!(
            LoopbackTcpDialer
                .dial(&endpoint, CancellationToken::new())
                .await
                .unwrap_err(),
            TransportError::Unreachable
        );
    })
    .await
    .unwrap();
}
