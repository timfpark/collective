use std::collections::VecDeque;
use std::sync::{Arc, Mutex, Weak};

use collective_transport::{BoxAsyncStream, EndpointDescriptor, PeerId, TransportError};
use futures_util::{AsyncReadExt, FutureExt};

pub(super) struct Pool {
    total: usize,
    per_peer: usize,
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    busy: Vec<PeerId>,
    idle: VecDeque<Idle>,
}

struct Idle {
    peer: PeerId,
    endpoint: EndpointDescriptor,
    stream: BoxAsyncStream,
}

impl Pool {
    pub(super) fn new(total: usize, per_peer: usize) -> Self {
        Self {
            total,
            per_peer,
            state: Arc::default(),
        }
    }

    pub(super) fn checkout(
        &self,
        peer: &PeerId,
        endpoint: &EndpointDescriptor,
    ) -> Result<Slot, TransportError> {
        let mut state = self.state.lock().expect("HTTP pool lock poisoned");
        let matching = state
            .idle
            .iter()
            .position(|c| c.peer == *peer && c.endpoint == *endpoint);
        let peer_full = state.busy.iter().filter(|p| *p == peer).count()
            + state.idle.iter().filter(|c| c.peer == *peer).count()
            >= self.per_peer;
        let full = state.busy.len() + state.idle.len() >= self.total;
        let index = if matching.is_none() && (peer_full || full) {
            // At the peer cap an eviction elsewhere cannot free this slot.
            Some(
                state
                    .idle
                    .iter()
                    .position(|c| !peer_full || c.peer == *peer)
                    .ok_or(TransportError::Overloaded)?,
            )
        } else {
            matching
        };
        let idle = index.and_then(|i| state.idle.remove(i));
        state.busy.push(peer.clone());
        drop(state);

        let mut slot = Slot {
            state: Arc::downgrade(&self.state),
            peer: peer.clone(),
            endpoint: endpoint.clone(),
            stream: None,
        };
        // A closed, reset or unsolicited-response stream has gone stale.
        // Probe before sending anything; never replay an attempted request.
        if let Some(mut cached) = idle
            && matching.is_some()
            && cached.stream.read(&mut [0]).now_or_never().is_none()
        {
            slot.stream = Some(cached.stream);
        }
        Ok(slot)
    }
}

/// Take the stream out before I/O and put it back only after a clean reply.
/// A returned chunk stream owns its reservation, not the backend's idle pool.
pub(super) struct Slot {
    state: Weak<Mutex<State>>,
    peer: PeerId,
    endpoint: EndpointDescriptor,
    pub(super) stream: Option<BoxAsyncStream>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        let Some(state) = self.state.upgrade() else {
            return;
        };
        let mut state = state.lock().expect("HTTP pool lock poisoned");
        let index = state
            .busy
            .iter()
            .position(|peer| *peer == self.peer)
            .expect("checked-out HTTP slot");
        state.busy.swap_remove(index);
        if let Some(stream) = self.stream.take() {
            state.idle.push_back(Idle {
                peer: self.peer.clone(),
                endpoint: self.endpoint.clone(),
                stream,
            });
        }
    }
}
