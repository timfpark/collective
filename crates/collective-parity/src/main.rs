//! One public draft object, two independent hosts and one real TCP connection.

use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use collective_host::{FetchedObjectBytes, Host, HostCapabilities, HostConfig, ObjectEncryption};
use collective_http::{
    HttpPeerTransport, LoopbackTcpDialer, LoopbackTcpListener, serve_connection,
};
use collective_object::{Cid, CompressionCodec};
use collective_runtime::{Semaphore, SpawnError, TaskGroup, TaskHandle, TaskJoinError};
use collective_storage::MemoryLocalStore;
use collective_tokio::{TokioClock, TokioTaskSpawner, os_rng_source};
use collective_transport::{
    PeerHandler, PeerId, ReachabilityMode, RoutingPolicy, StreamListener, TransportError,
    TransportRouter,
};
use tokio::runtime::Handle;
use tokio::time::timeout;

#[cfg(test)]
mod tests;

type Error = Box<dyn std::error::Error>;
type Server = TaskHandle<Result<(), TransportError>>;
const DEADLINE: Duration = Duration::from_secs(10);

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    if std::env::args_os().len() != 1 {
        return Err("collective-parity takes no arguments; public loopback only".into());
    }
    let (cid, size) = timeout(DEADLINE, exchange()).await??;
    println!("DRAFT PUBLIC | Loopback TCP | Verified {size} stored bytes for {cid}");
    Ok(())
}

async fn exchange() -> Result<(Cid, usize), Error> {
    let pair = Pair::start().await?;
    let server = pair.serve_one(pair.publisher.peer_handler())?;
    let received = pair.reader.fetch_object_bytes(&pair.original.cid).await?;
    assert_eq!(received.telemetry.remote_fetches, 1);
    assert_eq!(received.cid, pair.original.cid);
    assert_eq!(received.raw_bytes(), pair.original.raw_bytes());
    received.cid.verify_raw_bytes(received.raw_bytes())?;
    let cached = pair.reader.store().get_object(&received.cid).await?;
    assert_eq!(cached, pair.original.raw_bytes);
    pair.finish(server).await??;
    Ok((received.cid, cached.len()))
}

fn host(
    name: &'static [u8],
    mode: ReachabilityMode,
) -> Result<(Host, Arc<TransportRouter>), Error> {
    let clock = Arc::new(TokioClock::new());
    let router = Arc::new(TransportRouter::new(
        RoutingPolicy::direct_only(),
        mode,
        clock.clone(),
    ));
    router.register_backend(Arc::new(HttpPeerTransport::new(
        LoopbackTcpDialer,
        clock.clone(),
        1,
        1,
    )))?;
    let capabilities = HostCapabilities::new(
        clock,
        Arc::new(os_rng_source()?),
        TaskGroup::new(Arc::new(TokioTaskSpawner::new(Handle::current()))),
        router.clone(),
        Arc::new(MemoryLocalStore::new(4096)),
    );
    let config = HostConfig::new(PeerId::from_static(name)).with_max_retries_per_peer(0);
    let host = Host::new(config, capabilities);
    host.start()?;
    Ok((host, router))
}

struct Pair {
    publisher: Host,
    reader: Host,
    original: FetchedObjectBytes,
    listener: Arc<LoopbackTcpListener>,
}

impl Pair {
    async fn start() -> Result<Self, Error> {
        let (publisher, publisher_router) = host(b"publisher", ReachabilityMode::PublicDirect)?;
        let (reader, reader_router) = host(b"reader", ReachabilityMode::NatRestricted)?;
        let published = publisher
            .write_object(
                &[],
                b"Collective loopback object\0\xff\r\n",
                CompressionCodec::NONE,
                ObjectEncryption::Public,
                false,
            )
            .await?;
        let original = publisher
            .fetch_object_bytes(published.object_ref.cid())
            .await?;
        assert!(!reader.store().contains_object(&original.cid).await?);

        // Bind is the readiness barrier: hand off the live socket's endpoint,
        // never a port found by probing and then closing another listener.
        let listener = LoopbackTcpListener::bind(Ipv4Addr::LOCALHOST.into()).await?;
        publisher_router.set_local_endpoints(listener.local_endpoints())?;
        reader_router.set_peer_endpoints(
            publisher.peer_id().clone(),
            publisher_router.local_endpoints(),
        );
        reader.set_known_peers([publisher.peer_id().clone()]);
        Ok(Self {
            publisher,
            reader,
            original,
            listener: Arc::new(listener),
        })
    }

    fn serve_one(&self, handler: Arc<dyn PeerHandler>) -> Result<Server, SpawnError> {
        let listener = Arc::clone(&self.listener);
        let clock = Arc::clone(self.publisher.clock());
        self.publisher
            .spawn_background_with_token(|stop| async move {
                let stream = listener
                    .accept(stop.clone())
                    .await?
                    .ok_or(TransportError::Unreachable)?;
                let connections = Semaphore::new(1);
                let result =
                    serve_connection(stream, &handler, clock.as_ref(), &connections, &stop).await;
                assert_eq!(connections.available_permits(), 1);
                result
            })
    }

    async fn finish(self, server: Server) -> Result<Result<(), TransportError>, TaskJoinError> {
        // Dropping the reader closes its keep-alive pool so the server sees EOF.
        stop(self.reader).await;
        let result = server.await;
        stop(self.publisher).await;
        drop(Arc::try_unwrap(self.listener).expect("listener still in use"));
        result
    }
}

async fn stop(host: Host) {
    host.shutdown();
    host.wait_idle().await;
    assert_eq!(host.active_background_tasks(), 0);
}
