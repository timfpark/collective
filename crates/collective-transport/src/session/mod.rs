//! Scoped, connection-bound identity (ADR 0021). The channel supplies fresh
//! evidence, membership supplies revocable decisions (ADR 0020), and the
//! application separately authorizes each operation. No production verifier
//! or fallback handshake is provided.

mod client;
mod validity;

use std::sync::{Arc, OnceLock};

use collective_runtime::{CancellationToken, DropGuard};

use crate::{
    Bytes, ContactEndpoint, ContactRevision, ContactScope, PeerId, ScopedPeer, SessionRoute,
    TransportError,
};

pub use client::{ClientIdentity, ClientRole, ClientWindow, ClientWindows};
pub use validity::{Permission, SessionValidity};

/// Selected locally, not taken from a handshake message.
#[derive(Clone, PartialEq, Eq)]
pub struct SessionTarget {
    pub server: ScopedPeer,
    pub revision: ContactRevision,
    pub endpoint: ContactEndpoint,
}

impl SessionTarget {
    pub(crate) fn select(route: &SessionRoute, index: usize) -> Result<Self, TransportError> {
        if !route.is_current() {
            return Err(TransportError::Cancelled);
        }
        Ok(Self {
            server: route.peer().clone(),
            revision: route.record().accepted.clone(),
            endpoint: route
                .endpoints()
                .get(index)
                .ok_or(TransportError::Rejected)?
                .clone(),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProofDirection {
    ServerToClient,
    ClientToServer,
}

/// The full transcript expected in *each* direction. This is not a wire
/// encoding. In particular, `connection` is local channel-binding material,
/// not a connection number supplied by a requester.
#[derive(Clone, PartialEq, Eq)]
pub struct SessionBinding {
    pub target: SessionTarget,
    pub client: ClientIdentity,
    pub connection: Bytes,
}

/// Local observations from one encrypted connection, **never** taken from
/// the offered proofs. The adapter supplies a fresh binding for each
/// connection and signals disconnect even when no calls are pending.
pub struct ChannelBinding {
    pub endpoint: ContactEndpoint,
    pub connection: Bytes,
    pub disconnected: CancellationToken,
}

/// Opaque evidence presented to the injected verifier.
pub struct SessionProofs {
    pub server_proof: Bytes,
    /// Only `None` means no proof was attempted. Failure is terminal.
    pub caller_proof: Option<Bytes>,
}

pub trait SessionVerifier: Send + Sync {
    /// Require fresh possession of the named party's key on this channel,
    /// covering the entire binding and direction. Reject replay, shared
    /// keys across roles/scopes, and credentials outside their lifetime.
    /// Return the credential's exclusive deadline and revocation signal.
    fn verify(
        &self,
        binding: &SessionBinding,
        direction: ProofDirection,
        proof: &[u8],
    ) -> Option<Permission>;
}

/// Local, synchronous decisions supplied by membership. No lookup, invitation
/// secret, content key or I/O belongs here. Cancel each permission on change.
pub trait SessionAdmission: Send + Sync {
    /// Authorize this private introduction *before* contacting the endpoint.
    fn introduction(&self, target: &SessionTarget, client: &ClientIdentity) -> Option<Permission>;

    /// Confirm the named party's admission in this pool and role, on this
    /// connection. The client must be admitted under its temporary key.
    /// This is a repeatable local query at handshake and dispatch, not a
    /// replay of a one-time invitation.
    fn confirm(&self, binding: &SessionBinding, direction: ProofDirection) -> Option<Permission>;
}

#[derive(Clone)]
pub struct SessionPolicy {
    verifier: Arc<dyn SessionVerifier>,
    admission: Option<Arc<dyn SessionAdmission>>,
}

impl SessionPolicy {
    /// Without a membership provider private sessions are unavailable.
    #[must_use]
    pub fn new(verifier: Arc<dyn SessionVerifier>) -> Self {
        Self {
            verifier,
            admission: None,
        }
    }

    #[must_use]
    pub fn with_admission(mut self, admission: Arc<dyn SessionAdmission>) -> Self {
        self.admission = Some(admission);
        self
    }

    pub(crate) fn before_dial(
        &self,
        target: &SessionTarget,
        client: &ClientIdentity,
        mut validity: SessionValidity,
    ) -> Result<SessionValidity, TransportError> {
        validity.check()?;
        if target.server.peer_id == client.peer_id {
            return Err(TransportError::Rejected);
        }
        if matches!(target.server.scope, ContactScope::Private(_)) {
            let permit = self
                .admission
                .as_ref()
                .and_then(|a| a.introduction(target, client))
                .ok_or(TransportError::Rejected)?;
            validity = validity.limited_by(permit);
            validity.check()?;
        }
        Ok(validity)
    }

    fn mutual_admission(
        &self,
        binding: &SessionBinding,
        mut validity: SessionValidity,
    ) -> Result<SessionValidity, TransportError> {
        if matches!(binding.target.server.scope, ContactScope::Private(_)) {
            let admission = self.admission.as_ref().ok_or(TransportError::Rejected)?;
            for direction in [
                ProofDirection::ServerToClient,
                ProofDirection::ClientToServer,
            ] {
                let permit = admission
                    .confirm(binding, direction)
                    .ok_or(TransportError::Rejected)?;
                validity = validity.limited_by(permit);
            }
        }
        validity.check()?;
        Ok(validity)
    }

    pub(crate) fn verify(
        &self,
        route: &SessionRoute,
        target: SessionTarget,
        client: ClientIdentity,
        channel: &ChannelBinding,
        proofs: &SessionProofs,
        validity: SessionValidity,
    ) -> Result<VerifiedSession, TransportError> {
        let failed = channel.disconnected.drop_guard();
        let private = matches!(target.server.scope, ContactScope::Private(_));
        if channel.endpoint != target.endpoint
            || channel.connection.is_empty()
            || proofs.server_proof.is_empty()
            || target.server.peer_id == client.peer_id
            || (proofs.caller_proof.is_none() && (private || client.role != ClientRole::Reader))
        {
            return Err(TransportError::Rejected);
        }
        let binding = SessionBinding {
            target,
            client,
            connection: channel.connection.clone(),
        };
        let mut validity = validity.cancelled_by(channel.disconnected.clone());
        validity.check()?;
        let verify = |direction, proof: &[u8]| {
            self.verifier
                .verify(&binding, direction, proof)
                .ok_or(TransportError::Rejected)
        };
        validity = validity.limited_by(verify(
            ProofDirection::ServerToClient,
            &proofs.server_proof,
        )?);
        if let Some(proof) = &proofs.caller_proof {
            if proof.is_empty() {
                return Err(TransportError::Rejected);
            }
            validity = validity.limited_by(verify(ProofDirection::ClientToServer, proof)?);
        }
        validity.check()?;
        let validity = self.mutual_admission(&binding, validity)?;
        let session = VerifiedSession(Arc::new(Verified {
            binding,
            caller_proved: proofs.caller_proof.is_some(),
            policy: self.clone(),
            disconnected: channel.disconnected.clone(),
            route: route.clone(),
            validity,
        }));
        session.check()?;
        let _ = failed.disarm();
        Ok(session)
    }
}

struct Verified {
    binding: SessionBinding,
    caller_proved: bool,
    policy: SessionPolicy,
    disconnected: CancellationToken,
    route: SessionRoute,
    validity: SessionValidity,
}

/// Evidence for exactly one connection, never a grant to a replacement.
#[derive(Clone)]
pub struct VerifiedSession(Arc<Verified>);

impl VerifiedSession {
    #[must_use]
    pub fn server(&self) -> &ScopedPeer {
        &self.0.binding.target.server
    }

    #[must_use]
    pub fn revision(&self) -> &ContactRevision {
        &self.0.binding.target.revision
    }

    #[must_use]
    pub fn client_role(&self) -> ClientRole {
        self.0.binding.client.role
    }

    #[must_use]
    pub fn caller(&self) -> Option<&PeerId> {
        self.0
            .caller_proved
            .then_some(&self.0.binding.client.peer_id)
    }

    #[must_use]
    pub fn validity(&self) -> &SessionValidity {
        &self.0.validity
    }

    #[must_use]
    pub fn uses(&self, route: &SessionRoute) -> bool {
        self.0.route.same_generation(route) && route.is_current() && self.check().is_ok()
    }

    /// Recheck the original live decisions; a new credential for the same
    /// name cannot substitute for a revoked one.
    pub fn check(&self) -> Result<(), TransportError> {
        if !self.0.route.is_current() {
            return Err(TransportError::Cancelled);
        }
        self.0.validity.check()
    }

    /// Refresh the local decision for one dispatch without replacing the
    /// original grants. A denial ends reuse even if admission later returns.
    pub fn for_call(&self) -> Result<SessionValidity, TransportError> {
        self.check()?;
        self.0
            .policy
            .mutual_admission(&self.0.binding, self.0.validity.clone())
            .inspect_err(|_| self.0.disconnected.cancel())
    }
}

/// One dispatch by a [`crate::RoutedSession`], including any narrower
/// admission decisions made for this operation. Never retain it for reuse.
#[derive(Clone)]
pub struct SessionCall(Arc<Call>);

struct Call {
    session: VerifiedSession,
    validity: SessionValidity,
    retire: OnceLock<DropGuard>,
}

impl SessionCall {
    pub(crate) fn new(
        session: &VerifiedSession,
        cancel: &CancellationToken,
    ) -> Result<Self, TransportError> {
        Ok(Self(Arc::new(Call {
            session: session.clone(),
            validity: session.for_call()?.cancelled_by(cancel.clone()),
            retire: OnceLock::new(),
        })))
    }

    #[must_use]
    pub fn validity(&self) -> &SessionValidity {
        &self.0.validity
    }

    /// Recheck the selected contact as well as the per-call lease.
    pub fn check(&self) -> Result<(), TransportError> {
        self.0.session.check()?;
        self.0.validity.check()
    }

    /// Discard a non-reusable channel. The router holds this call through
    /// the final validity check so local close cannot turn a complete reply,
    /// EOF or the original transport failure into a spurious cancellation.
    /// External revocations still take effect immediately.
    pub fn retire_channel(&self) {
        let session = &self.0.session;
        self.0
            .retire
            .get_or_init(|| session.0.disconnected.drop_guard());
    }
}

/// Local accepting authority for one listener and contact generation.
/// Clones identify the same authority, not merely a matching peer name.
#[derive(Clone)]
pub struct SessionAcceptor(Arc<Listener>);

struct Listener {
    route: SessionRoute,
    target: SessionTarget,
    policy: SessionPolicy,
    withdrawn: CancellationToken,
}

impl SessionAcceptor {
    pub fn new(
        route: SessionRoute,
        endpoint: usize,
        policy: SessionPolicy,
    ) -> Result<Self, TransportError> {
        let target = SessionTarget::select(&route, endpoint)?;
        let withdrawn = CancellationToken::new();
        Ok(Self(Arc::new(Listener {
            route: route.cancelled_by(withdrawn.clone()),
            target,
            policy,
            withdrawn,
        })))
    }

    #[must_use]
    pub fn server(&self) -> &ScopedPeer {
        &self.0.target.server
    }

    /// The listener's own selection, independent of the dialer's expectation.
    #[must_use]
    pub fn target(&self) -> &SessionTarget {
        &self.0.target
    }

    /// Watch for withdrawal or contact expiry while accepting a connection.
    /// After acceptance watch the narrower verified session instead.
    #[must_use]
    pub fn validity(&self) -> &SessionValidity {
        self.0.route.validity()
    }

    /// Stop accepting and invalidate existing connections synchronously.
    pub fn withdraw(&self) {
        self.0.withdrawn.cancel();
    }

    pub(crate) fn same_listener(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Also used by message-oriented adapters without an `AcceptedStream`.
    pub fn accept(
        &self,
        client: ClientIdentity,
        channel: &ChannelBinding,
        proofs: &SessionProofs,
        cancel: CancellationToken,
    ) -> Result<crate::PeerContext, TransportError> {
        let listener = &self.0;
        let session = listener.policy.verify(
            &listener.route,
            listener.target.clone(),
            client,
            channel,
            proofs,
            listener.route.validity.clone(),
        )?;
        Ok(crate::PeerContext::verified(self.clone(), session, cancel))
    }
}
