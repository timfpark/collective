//! Common operation, caller checks and evidence for scoped adapter trials.

use std::sync::{Arc, Mutex};

use collective_host::OP_GET_OBJECT;
use collective_runtime::BoxFuture;
use collective_transport::{
    BoxChunkStream, Bytes, CallOptions, ClientRole, OperationId, PeerContext, PeerHandler, PeerId,
    PeerTransport, RoutedSession, SessionAcceptor, TransportError,
};

use super::fixture::{OPEN, REPLY, REQUEST};

/// Adapter-independent expectations. A rejected live proof needs a fresh
/// connection, unlike an ineligible selection or an already retired handle.
#[derive(Clone, Copy, Debug)]
pub enum Case {
    NamedRead,
    AnonymousRead,
    Reuse,
    Moved,
    SameAddress,
    UnaffectedReader,
    SubstitutedPeer,
    SubstitutedAdapter,
    ServerReplay,
    CallerReplay,
    StaleProof,
    WrongScopeOrRole,
    WrongCheckout,
    StaleRoute,
    StaleHandle,
    Withdrawn,
    Expired,
    MoveDuringDial,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub dials: usize,
    pub connected: usize,
    pub accepts: usize,
    pub write_attempts: usize,
    pub request_bytes: usize,
    pub reply_bytes: usize,
    pub dispatches: usize,
}

#[derive(Clone, Default)]
pub struct Evidence {
    pub counts: Arc<Mutex<Counts>>,
}

impl Evidence {
    /// Report deltas, not cumulative totals: a failed second use must send
    /// nothing, even if the connection already carried a successful request.
    #[track_caller]
    pub fn check(&self, step: Case) {
        use Case::*;
        let (connections, calls) = match step {
            NamedRead | AnonymousRead | Moved | SameAddress => (1, 1),
            Reuse | UnaffectedReader => (0, 1),
            SubstitutedPeer | SubstitutedAdapter | ServerReplay | CallerReplay | StaleProof
            | MoveDuringDial => (1, 0),
            WrongScopeOrRole | WrongCheckout | StaleRoute | StaleHandle | Withdrawn | Expired => {
                (0, 0)
            }
        };
        let counts = std::mem::take(&mut *self.counts.lock().unwrap());
        eprintln!("{step:?}: {counts:?}");
        assert_eq!(counts.dials, connections, "unexpected dial");
        assert_eq!(counts.connected, connections, "unexpected TCP connection");
        assert_eq!(counts.accepts, connections, "unexpected accept");
        assert_eq!(counts.dispatches, calls, "handler dispatches");
        if calls == 0 {
            assert_eq!(counts.write_attempts, 0, "attempted application write");
            assert_eq!(counts.request_bytes, 0, "request bytes");
            assert_eq!(counts.reply_bytes, 0, "reply bytes");
        } else {
            assert!(counts.write_attempts > 0, "missing writes");
            assert!(counts.request_bytes >= REQUEST.len(), "request bytes");
            assert!(counts.reply_bytes >= REPLY.len(), "reply bytes");
        }
    }
}

pub async fn read(session: &RoutedSession) -> Result<Bytes, TransportError> {
    session
        .request(
            &session.verified().server().peer_id,
            OP_GET_OBJECT,
            Bytes::from_static(REQUEST),
            CallOptions::new(OPEN, REPLY.len()),
        )
        .await
}

pub async fn succeeds(session: &RoutedSession) {
    assert!(read(session).await.unwrap() == REPLY, "wrong public reply");
}

pub struct PublicRead {
    pub listener: SessionAcceptor,
    pub caller: Option<PeerId>,
    pub evidence: Evidence,
}

impl PeerHandler for PublicRead {
    fn handle_request<'a>(
        &'a self,
        ctx: &'a PeerContext,
        op: OperationId,
        payload: Bytes,
    ) -> BoxFuture<'a, Result<Bytes, TransportError>> {
        self.evidence.counts.lock().unwrap().dispatches += 1;
        Box::pin(async move {
            let session = ctx.admitted_by(&self.listener)?;
            let target = self.listener.target();
            if session.server() != &target.server
                || session.revision() != &target.revision
                || ctx.transport() != target.endpoint.descriptor.kind()
                || session.client_role() != ClientRole::Reader
                || ctx.peer_id() != self.caller.as_ref()
                || op != OP_GET_OBJECT
                || payload != REQUEST
            {
                return Err(TransportError::Rejected);
            }
            Ok(Bytes::from_static(REPLY))
        })
    }

    fn handle_stream<'a>(
        &'a self,
        _: &'a PeerContext,
        _: OperationId,
        _: Bytes,
    ) -> BoxFuture<'a, Result<BoxChunkStream, TransportError>> {
        panic!("unexpected bulk operation")
    }
}
