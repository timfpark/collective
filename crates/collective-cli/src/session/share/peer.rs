//! The only peer listener in the preview. The share's task owns the socket
//! and every connection future, so withdrawing the role drops them together.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use collective_host::{Host, OP_GET_OBJECT};
use collective_http::{LoopbackTcpListener, serve_connection};
use collective_runtime::{BoxFuture, Semaphore};
use collective_transport::{
    BoxChunkStream, Bytes, OperationId, PeerContext, PeerHandler, StreamListener, TransportError,
};
use futures_util::stream::{FuturesUnordered, StreamExt};

use crate::control::Rejection;

const MAX_CONNECTIONS: usize = 16;

pub(super) async fn start(host: &Host) -> Result<SocketAddr, Rejection> {
    let listener = LoopbackTcpListener::bind(Ipv4Addr::LOCALHOST.into())
        .await
        .map_err(|_| Rejection::Failed)?;
    let address = listener.local_addr();
    spawn(host, listener)?;
    Ok(address)
}

fn spawn<L: StreamListener + 'static>(host: &Host, listener: L) -> Result<(), Rejection> {
    let reads = Reads(host.peer_handler());
    let clock = host.clock().clone();
    let task = host
        .spawn_background_with_token(move |stop| async move {
            let connections = Semaphore::new(MAX_CONNECTIONS);
            let mut active = FuturesUnordered::new();
            loop {
                tokio::select! {
                    result = listener.accept(stop.clone()), if active.len() < MAX_CONNECTIONS => {
                        match result {
                            Ok(Some(stream)) => active.push(serve_connection(
                                stream, &reads, clock.as_ref(), &connections, &stop,
                            )),
                            Ok(None) | Err(TransportError::Cancelled) => return,
                            Err(_) => {
                                eprintln!("Peer connection not accepted.");
                                tokio::time::sleep(Duration::from_millis(100)).await;
                            }
                        }
                    }
                    Some(result) = active.next(), if !active.is_empty() => {
                        if result.is_err() {
                            eprintln!("Peer request rejected or connection lost.");
                        }
                    }
                }
            }
        })
        .map_err(|_| Rejection::Failed)?;
    drop(task);
    Ok(())
}

/// The host's general handler also supports announcements and inventory
/// queries. Expose only GetObject against this snapshot's private store.
struct Reads(Arc<dyn PeerHandler>);

impl PeerHandler for Reads {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        Box::pin(async move {
            if op != OP_GET_OBJECT {
                return Err(TransportError::Rejected);
            }
            let bytes = self.0.handle_request(ctx, op, payload).await?;
            eprintln!("Peer read: {} B", bytes.len());
            Ok(bytes)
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use collective_runtime::CancellationToken;
    use collective_transport::{AcceptedStream, EndpointDescriptor, TransportKind};

    use super::*;

    struct TrackedListener {
        inner: LoopbackTcpListener,
        dropped: Arc<AtomicBool>,
    }

    impl Drop for TrackedListener {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Release);
        }
    }

    impl StreamListener for TrackedListener {
        fn kind(&self) -> TransportKind {
            self.inner.kind()
        }

        fn local_endpoints(&self) -> Vec<EndpointDescriptor> {
            self.inner.local_endpoints()
        }

        fn accept<'a>(
            &'a self,
            cancel: CancellationToken,
        ) -> BoxFuture<'a, Result<Option<AcceptedStream>, TransportError>> {
            self.inner.accept(cancel)
        }
    }

    #[tokio::test]
    async fn failed_task_start_releases_the_bound_listener() {
        let host = crate::session::engine(None, None, None).unwrap();
        let listener = LoopbackTcpListener::bind(Ipv4Addr::LOCALHOST.into())
            .await
            .unwrap();
        let address = listener.local_addr();
        let dropped = Arc::new(AtomicBool::new(false));
        let tracked = TrackedListener {
            inner: listener,
            dropped: Arc::clone(&dropped),
        };
        host.shutdown();
        assert_eq!(spawn(&host, tracked), Err(Rejection::Failed));
        assert!(dropped.load(Ordering::Acquire));

        // Parallel process tests in this binary can briefly inherit the
        // close-on-exec socket across fork/posix_spawn until exec completes.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if tokio::net::TcpStream::connect(address).await.is_err() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "released listener at {address} still accepted connections"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
