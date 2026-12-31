use std::sync::{Arc, Mutex, Weak};

use collective_runtime::{CancellationToken, TaskGroupHandle, TaskHandle};
use collective_transport::{
    BoxAsyncStream, EndpointDescriptor, PeerId, SessionCall, SessionValidity, TransportError,
};

use super::scoped;

pub(super) struct Pool {
    total: usize,
    per_peer: usize,
    entries: Arc<Mutex<Vec<Entry>>>,
}

// Allocate a new identity for every dial. Only the router's channel for
// that handshake can check out its reservation, never a matching address.
struct Reservation {
    entries: Weak<Mutex<Vec<Entry>>>,
    peer: PeerId,
}

struct Entry {
    id: Arc<Reservation>,
    connection: Connection,
}

enum Connection {
    Endpoint(EndpointDescriptor, Option<BoxAsyncStream>),
    Verifying,
    Session(Session),
}

impl Connection {
    fn idle(&self) -> bool {
        match self {
            Self::Endpoint(_, stream) => stream.is_some(),
            Self::Verifying => false,
            Self::Session(session) => !session.busy,
        }
    }
}

struct Session {
    stream: Arc<Mutex<BoxAsyncStream>>,
    validity: SessionValidity,
    disconnected: CancellationToken,
    watch: TaskHandle<()>,
    busy: bool,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.watch.abort();
        // An active exchange reports its own local close via SessionCall.
        if !self.busy || !self.validity.is_current() {
            self.disconnected.cancel();
        }
    }
}

impl Pool {
    pub(super) fn new(total: usize, per_peer: usize) -> Self {
        Self {
            total,
            per_peer,
            entries: Arc::default(),
        }
    }

    /// `None` reserves a fresh connection for verification. Both paths
    /// count all reservations, including pending dials, against both caps.
    pub(super) fn reserve(
        &self,
        peer: &PeerId,
        endpoint: Option<&EndpointDescriptor>,
    ) -> Result<(Slot, Option<BoxAsyncStream>), TransportError> {
        // Release streams and abort watches outside the lock, even if a
        // replacement arrives before the invalidation task gets to run.
        let mut retired = Vec::new();
        let mut entries = self.entries.lock().expect("HTTP pool lock poisoned");
        retired.extend(entries.extract_if(
            ..,
            |entry| matches!(&entry.connection, Connection::Session(s) if !s.validity.is_current()),
        ));
        if let Some(endpoint) = endpoint {
            for entry in entries.iter_mut() {
                if entry.id.peer == *peer
                    && let Connection::Endpoint(address, stream) = &mut entry.connection
                    && address == endpoint
                    && stream.is_some()
                {
                    return Ok((Slot::new(entry.id.clone()), stream.take()));
                }
            }
        }
        let peer_full = entries.iter().filter(|e| e.id.peer == *peer).count() >= self.per_peer;
        if peer_full || entries.len() >= self.total {
            // At the peer cap an eviction elsewhere cannot free this slot.
            let index = entries
                .iter()
                .position(|e| e.connection.idle() && (!peer_full || e.id.peer == *peer))
                .ok_or(TransportError::Overloaded)?;
            retired.push(entries.remove(index));
        }
        let id = Arc::new(Reservation {
            entries: Arc::downgrade(&self.entries),
            peer: peer.clone(),
        });
        entries.push(Entry {
            id: id.clone(),
            connection: match endpoint {
                Some(address) => Connection::Endpoint(address.clone(), None),
                None => Connection::Verifying,
            },
        });
        Ok((Slot::new(id), None))
    }
}

/// The dial, channel, watch and active exchange all fail closed on drop.
/// Returning a clean exchange releases only that guard, not the others.
pub(super) struct Slot {
    id: Arc<Reservation>,
    call: Option<SessionCall>,
    returned: bool,
}

impl Slot {
    fn new(id: Arc<Reservation>) -> Self {
        Self {
            id,
            call: None,
            returned: false,
        }
    }

    fn index(&self, entries: &[Entry]) -> Option<usize> {
        entries.iter().position(|e| Arc::ptr_eq(&e.id, &self.id))
    }

    pub(super) fn establish(
        &self,
        stream: BoxAsyncStream,
        validity: &SessionValidity,
        disconnected: CancellationToken,
        tasks: &TaskGroupHandle,
    ) -> Result<(), TransportError> {
        let validity = validity.clone().cancelled_by(tasks.cancellation_token());
        let guard = Self::new(self.id.clone());
        let lease = validity.clone();
        let watch = tasks
            .spawn(async move {
                lease.invalidated().await;
                drop(guard);
            })
            .map_err(|_| TransportError::Cancelled)?;
        let session = Session {
            stream: Arc::new(Mutex::new(stream)),
            validity,
            disconnected,
            watch,
            busy: false,
        };
        let pool = self.id.entries.upgrade().ok_or(TransportError::Cancelled)?;
        let mut entries = pool.lock().expect("HTTP pool lock poisoned");
        let index = self.index(&entries).ok_or(TransportError::Cancelled)?;
        if !matches!(entries[index].connection, Connection::Verifying) {
            return Err(TransportError::Rejected);
        }
        session.validity.check()?;
        entries[index].connection = Connection::Session(session);
        Ok(())
    }

    pub(super) fn checkout(
        &self,
        call: &SessionCall,
    ) -> Result<(Slot, BoxAsyncStream), TransportError> {
        let pool = self.id.entries.upgrade().ok_or(TransportError::Cancelled)?;
        let mut entries = pool.lock().expect("HTTP pool lock poisoned");
        let index = self.index(&entries).ok_or(TransportError::Unreachable)?;
        let Connection::Session(session) = &mut entries[index].connection else {
            return Err(TransportError::Rejected);
        };
        session.validity.check()?;
        call.validity().check()?;
        if session.busy {
            return Err(TransportError::Overloaded);
        }
        session.busy = true;
        let mut slot = Self::new(self.id.clone());
        slot.call = Some(call.clone());
        Ok((slot, scoped::borrow(&session.stream, call)))
    }

    pub(super) fn recycle(mut self, stream: BoxAsyncStream) -> Result<(), TransportError> {
        let pool = self.id.entries.upgrade().ok_or(TransportError::Cancelled)?;
        let mut entries = pool.lock().expect("HTTP pool lock poisoned");
        let index = self.index(&entries).ok_or(TransportError::Cancelled)?;
        match (&mut entries[index].connection, &self.call) {
            (Connection::Endpoint(_, idle), None) => *idle = Some(stream),
            (Connection::Session(session), Some(call)) => {
                session.validity.check()?;
                call.validity().check()?;
                session.busy = false;
            }
            _ => return Err(TransportError::Rejected),
        }
        let entry = entries.remove(index);
        entries.push(entry);
        self.returned = true;
        Ok(())
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        if self.returned {
            return;
        }
        if let Some(call) = &self.call {
            call.retire_channel();
        }
        let Some(pool) = self.id.entries.upgrade() else {
            return;
        };
        let mut entries = pool.lock().expect("HTTP pool lock poisoned");
        let removed = self.index(&entries).map(|index| entries.remove(index));
        drop(entries);
        drop(removed);
    }
}
