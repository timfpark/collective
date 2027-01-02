//! Time individual polls, not the network waits between them. Only the
//! second (no ledger or replica observer) pass carries these wrappers.

use std::future::poll_fn;
use std::sync::{Arc, Mutex};

use collective_runtime::{
    BoxFuture, SpawnError, TaskAbortHandle, TaskGroup, TaskGroupHandle, TaskSpawner,
};
use collective_transport::{
    BoxChunkStream, Bytes, OperationId, PeerContext, PeerHandler, RequestReply, TransportError,
};

use super::Error;
use crate::filesystem::corpus::benchmark::measure::cpu_us;

#[derive(Clone, Default)]
pub(super) struct Cpu(Arc<Mutex<Reading>>);

#[derive(Default)]
struct Reading {
    micros: [u64; 2],
    unsupported: bool,
    error: Option<String>,
}

impl Cpu {
    fn timed<'a, T: Send + 'a>(&self, mut work: BoxFuture<'a, T>, kind: usize) -> BoxFuture<'a, T> {
        let meter = self.clone();
        Box::pin(poll_fn(move |cx| {
            let start = cpu_us();
            let result = work.as_mut().poll(cx);
            let end = cpu_us();
            let mut reading = meter.0.lock().expect("CPU meter");
            match (start, end) {
                (Ok(Some(a)), Ok(Some(b))) if b >= a => reading.micros[kind] += b - a,
                (Ok(None), Ok(None)) => reading.unsupported = true,
                (Err(e), _) | (_, Err(e)) => reading.error = Some(e.to_string()),
                _ => reading.error = Some("inconsistent CPU clock".into()),
            }
            result
        }))
    }

    pub(super) fn read(&self) -> Result<Option<[u64; 2]>, Error> {
        let reading = self.0.lock().expect("CPU meter");
        if let Some(e) = &reading.error {
            return Err(e.clone().into());
        }
        Ok((!reading.unsupported).then_some(reading.micros))
    }

    pub(super) fn tasks(&self, host: &TaskGroupHandle) -> TaskGroup {
        TaskGroup::with_cancellation_token(
            Arc::new(Background(self.clone(), host.clone())),
            host.cancellation_token().child_token(),
        )
    }

    pub(super) fn handler(&self, handler: Arc<dyn PeerHandler>) -> Arc<dyn PeerHandler> {
        Arc::new(Responder(self.clone(), handler))
    }
}

struct Background(Cpu, TaskGroupHandle);

impl TaskSpawner for Background {
    fn spawn_boxed(
        &self,
        f: BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
        self.1.spawn_boxed(self.0.timed(f, 0))
    }
}

struct Responder(Cpu, Arc<dyn PeerHandler>);

impl PeerHandler for Responder {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        self.0.timed(self.1.handle_request(ctx, op, payload), 1)
    }

    fn handle_request_reply<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<RequestReply, TransportError>> {
        self.0
            .timed(self.1.handle_request_reply(ctx, op, payload), 1)
    }

    fn handle_stream<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        self.1.handle_stream(ctx, op, payload)
    }
}
