//! One accept loop for the owner. Each socket, including on reuse, keeps the
//! original generation and just its approved index. Never route by port.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use collective_host::{GetObjectRequest, OP_GET_OBJECT, encode_get_object_response_from_arc};
use collective_http::{LoopbackTcpListener, serve_connection};
use collective_runtime::{BoxFuture, InstantNs, OwnedSemaphorePermit, Semaphore};
use collective_tokio::TokioClock;
use collective_transport::{
    AcceptedStream, BoxChunkStream, Bytes, DEFAULT_MAX_REQUEST_BYTES, DEFAULT_MAX_RESPONSE_BYTES,
    OperationId, PeerContext, PeerHandler, Permission, RequestReply, SessionValidity,
    StreamListener, TransportError, TransportKind,
};
use futures_util::stream::{FuturesUnordered, StreamExt};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::catalog::{SLOTS, Work};
use super::tree::Tree;
use crate::control::{Rejection, Reply};
use crate::link::PublicLink;
use crate::session::tor_only;

const CONNECTIONS: usize = 16;
const PER_LISTENER: usize = 4;
const READS: usize = 8;
const PER_GRANT: usize = 2;

// The framing layer bounds each incoming payload before allocation and
// permits one outstanding request per socket, with no response copies.
const _: () = assert!(
    DEFAULT_MAX_REQUEST_BYTES <= 64 << 10
        && DEFAULT_MAX_RESPONSE_BYTES <= 4 << 20
        && CONNECTIONS * DEFAULT_MAX_REQUEST_BYTES + READS * DEFAULT_MAX_RESPONSE_BYTES <= 33 << 20
);

pub(super) struct Server {
    routes: mpsc::Sender<Route>,
    task: JoinHandle<()>,
    clock: Arc<TokioClock>,
    reads: Arc<Semaphore>,
}

impl Server {
    pub fn new() -> Self {
        let (routes, incoming) = mpsc::channel(SLOTS);
        let clock = Arc::new(TokioClock::new());
        let server = run(incoming, clock.clone());
        #[cfg(feature = "share-trial")]
        let server = crate::session::trial::observe_polls(server);
        Self {
            routes,
            task: tokio::spawn(server),
            clock,
            reads: Arc::new(Semaphore::new(READS)),
        }
    }

    pub fn add(
        &self,
        listener: LoopbackTcpListener,
        link: PublicLink,
        tree: Arc<Tree>,
        work: Arc<Work>,
    ) -> Reply<Arc<Grant>> {
        let grant = Arc::new(Grant {
            link,
            validity: SessionValidity::new(
                self.clock.clone(),
                Permission {
                    until: InstantNs::MAX,
                    revoked: work.stop.clone(),
                },
            ),
            connections: Arc::new(Semaphore::new(PER_LISTENER)),
            reads: Arc::new(Semaphore::new(PER_GRANT)),
            total: self.reads.clone(),
            tree,
            work,
        });
        self.routes
            .try_send(Route {
                listener,
                grant: grant.clone(),
            })
            .map_err(|_| Rejection::Failed)?;
        Ok(grant)
    }

    pub async fn shutdown(self) -> io::Result<()> {
        drop(self.routes);
        self.task.await.map_err(io::Error::other)
    }
}

struct Route {
    listener: LoopbackTcpListener,
    grant: Arc<Grant>,
}

impl Route {
    async fn accept(self) -> Option<(Self, Option<AcceptedStream>)> {
        let stop = self.grant.work.stop.clone();
        let stream = match self.listener.accept(stop.clone()).await {
            Ok(Some(stream)) if !stop.is_cancelled() => {
                #[cfg(feature = "share-trial")]
                crate::session::trial::accepted();
                Some(stream)
            }
            Ok(_) | Err(TransportError::Cancelled) => return None,
            Err(_) => {
                eprintln!("Peer connection not accepted.");
                tokio::select! {
                    () = stop.cancelled() => return None,
                    () = tokio::time::sleep(Duration::from_millis(100)) => None,
                }
            }
        };
        Some((self, stream))
    }
}

async fn run(mut incoming: mpsc::Receiver<Route>, clock: Arc<TokioClock>) {
    let connections = Semaphore::new(CONNECTIONS);
    let mut accepting = FuturesUnordered::new();
    let mut active = FuturesUnordered::new();
    loop {
        tokio::select! {
            route = incoming.recv() => match route {
                Some(route) => accepting.push(route.accept()),
                None => return,
            },
            Some(result) = accepting.next(), if !accepting.is_empty() => {
                if let Some((route, stream)) = result {
                    if let Some(stream) = stream
                        && active.len() < CONNECTIONS
                        && let Ok(permit) = route.grant.connections.clone().try_acquire_owned()
                    {
                        active.push(connection(stream, route.grant.clone(), permit, &connections, &clock));
                    }
                    accepting.push(route.accept());
                }
            }
            Some(result) = active.next(), if !active.is_empty() => {
                if result.is_err() && result != Err(TransportError::Cancelled) {
                    eprintln!("Peer request rejected or connection lost.");
                }
            }
        }
    }
}

async fn connection(
    stream: AcceptedStream,
    grant: Arc<Grant>,
    _permit: OwnedSemaphorePermit,
    connections: &Semaphore,
    clock: &TokioClock,
) -> Result<(), TransportError> {
    #[cfg(feature = "share-trial")]
    let stream = crate::session::trial::incoming(stream);
    serve_connection(stream, grant.as_ref(), clock, connections, &grant.work.stop).await
}

pub(super) struct Grant {
    pub link: PublicLink,
    validity: SessionValidity,
    connections: Arc<Semaphore>,
    reads: Arc<Semaphore>,
    total: Arc<Semaphore>,
    tree: Arc<Tree>,
    work: Arc<Work>,
}

impl Grant {
    pub fn encoded_bytes(&self) -> u64 {
        self.tree.encoded_bytes()
    }
}

impl PeerHandler for Grant {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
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
    ) -> BoxFuture<'a, Result<RequestReply, TransportError>> {
        Box::pin(async move {
            ctx.check()?;
            if op != OP_GET_OBJECT
                || ctx.transport() != TransportKind::DirectTcp
                || ctx.session().is_some()
                || tor_only()
            {
                return Err(TransportError::Rejected);
            }
            let request =
                GetObjectRequest::decode(&payload).map_err(|_| TransportError::Rejected)?;
            let validity = self.validity.clone().cancelled_by(ctx.cancel().clone());
            validity.check()?;
            if !self.work.active(&self.tree) {
                return Err(TransportError::Cancelled);
            }
            let permit = |slots: &Arc<Semaphore>| {
                slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| TransportError::Overloaded)
            };
            let guards = (
                permit(&self.reads)?,
                permit(&self.total)?,
                self.work.clone(),
                #[cfg(feature = "share-trial")]
                crate::session::trial::delivery(),
            );
            let raw = self
                .tree
                .get(request.cid())
                .ok_or(TransportError::NotFound)?;
            validity.check()?;
            eprintln!("Peer read: {} B", raw.len());
            Ok(
                RequestReply::new(encode_get_object_response_from_arc(raw.clone()))
                    .with_guard(guards)
                    .with_validity(validity),
            )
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
