//! Outbound isolation handles. Only the adapter knows the corresponding
//! ephemeral credentials; these random handles are not keys or proofs.

use std::sync::Arc;

use collective_runtime::{
    CancellationToken, Clock, CryptoRngStream, DeterministicRngExt, DropGuard, DurationNs,
};

use super::{Permission, SessionValidity};
use crate::{Bytes, PeerId, ScopedPeer};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientRole {
    Reader,
    Publisher,
}

/// A temporary name. The verifier must check its binding to the client's
/// temporary key, never accept a serving key for either outbound role.
#[derive(Clone, PartialEq, Eq)]
pub struct ClientIdentity {
    pub role: ClientRole,
    pub peer_id: PeerId,
}

/// Keep the owner for the duration of the publication or browsing window.
/// Neither a pending dial nor a connected transport keeps the owner alive.
#[derive(Clone)]
pub struct ClientWindow {
    pub(crate) server: ScopedPeer,
    pub(crate) collection: Bytes,
    pub(crate) identity: ClientIdentity,
    pub(crate) validity: SessionValidity,
    reset: CancellationToken,
    _owner: Arc<DropGuard>,
}

impl ClientWindow {
    #[must_use]
    pub fn identity(&self) -> &ClientIdentity {
        &self.identity
    }

    #[must_use]
    pub fn validity(&self) -> &SessionValidity {
        &self.validity
    }

    /// End just this reader or publication, including outstanding attempts.
    pub fn reset(&self) {
        self.reset.cancel();
    }
}

/// One independent reader and any number of separate publication events.
/// Supply a distinct, long-lived random stream for each owner. The local
/// collection handle is never passed to the dialer or sent as proof.
pub struct ClientWindows {
    clock: Arc<dyn Clock>,
    random: CryptoRngStream,
    lifetime: DurationNs,
    idle: DurationNs,
    reader: Option<ClientWindow>,
}

impl ClientWindows {
    #[must_use]
    pub fn new(
        clock: Arc<dyn Clock>,
        random: CryptoRngStream,
        lifetime: DurationNs,
        idle: DurationNs,
    ) -> Self {
        Self {
            clock,
            random,
            lifetime,
            idle,
            reader: None,
        }
    }

    fn fresh(&mut self, role: ClientRole, collection: &[u8], server: &ScopedPeer) -> ClientWindow {
        let reset = CancellationToken::new();
        let grant = Permission {
            until: self.clock.now().saturating_add(self.lifetime),
            revoked: reset.clone(),
        };
        let mut validity = SessionValidity::new(self.clock.clone(), grant);
        if role == ClientRole::Reader {
            validity = validity.with_idle(self.idle);
        }
        ClientWindow {
            server: server.clone(),
            collection: Bytes::copy_from_slice(collection),
            identity: ClientIdentity {
                role,
                peer_id: PeerId::new(self.random.fill_array::<32>().to_vec()),
            },
            validity,
            _owner: Arc::new(reset.drop_guard()),
            reset,
        }
    }

    /// Switching collection, pool, serving role or destination retires the
    /// prior reader, even when another consumer still holds a clone.
    pub fn reader(&mut self, collection: &[u8], server: &ScopedPeer) -> ClientWindow {
        if let Some(window) = &self.reader
            && window.server == *server
            && window.collection == collection
            && window.validity.is_current()
        {
            return window.clone();
        }
        self.reset_reader();
        let window = self.fresh(ClientRole::Reader, collection, server);
        self.reader = Some(window.clone());
        window
    }

    pub fn reset_reader(&mut self) {
        if let Some(window) = self.reader.take() {
            window.reset();
        }
    }

    /// Never consult or disturb a reader or another publication.
    pub fn publication(&mut self, collection: &[u8], server: &ScopedPeer) -> ClientWindow {
        self.fresh(ClientRole::Publisher, collection, server)
    }
}

impl Drop for ClientWindows {
    fn drop(&mut self) {
        self.reset_reader();
    }
}
