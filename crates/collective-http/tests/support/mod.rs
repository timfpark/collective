use std::future::{pending, ready};
use std::sync::Mutex;
use std::task::{Context, Poll, Waker};

use collective_http::serve_connection;
use collective_runtime::{BoxFuture, CancellationToken, ManualClock, Semaphore};
use collective_transport::{
    AcceptedStream, BoxChunkStream, Bytes, OperationId, PeerContext, PeerHandler, TransportError,
};

pub fn poll<T>(future: &mut BoxFuture<'_, T>) -> Poll<T> {
    future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
}

pub enum Reply {
    Echo,
    Fixed(Result<Bytes, TransportError>),
    Stall,
}

pub struct Endpoint {
    pub calls: Mutex<Vec<(OperationId, PeerContext)>>,
    reply: Reply,
    pub clock: ManualClock,
    pub connections: Semaphore,
    pub stop: CancellationToken,
}

impl PeerHandler for Endpoint {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        self.calls.lock().unwrap().push((op, ctx.clone()));
        match &self.reply {
            Reply::Echo => Box::pin(ready(Ok(payload))),
            Reply::Fixed(result) => Box::pin(ready(result.clone())),
            Reply::Stall => Box::pin(pending()),
        }
    }

    fn handle_stream<'a>(
        &'a self,
        _: &'a PeerContext,
        _: OperationId,
        _: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        panic!("HTTP request reached bulk dispatch")
    }
}

impl Endpoint {
    pub fn new(reply: Reply) -> Self {
        Self {
            calls: Mutex::default(),
            reply,
            clock: ManualClock::new(),
            connections: Semaphore::new(1),
            stop: CancellationToken::new(),
        }
    }

    pub fn serve(&self, stream: AcceptedStream) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(serve_connection(
            stream,
            self,
            &self.clock,
            &self.connections,
            &self.stop,
        ))
    }

    pub fn assert_idle(&self) {
        assert_eq!(self.connections.available_permits(), 1);
        assert_eq!(self.clock.pending_timers(), 0);
    }
}
