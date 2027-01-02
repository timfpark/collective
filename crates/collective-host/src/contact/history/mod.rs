//! Local decisions for one pool and serving role (ADR 0021). This experiment
//! has no listener, signing keys or network access. The host remembers names,
//! not addresses, across a test-store restart. Neither a name nor an observed
//! service establishes an independent disk, a grant, a balance or a replica.

mod changes;
mod metadata;

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use collective_runtime::CancellationToken;
use collective_storage::LocalStoreError;
use collective_transport::{
    Bytes, ContactEndpoint, ContactError, ContactLimits, ContactRecord, ContactRevision,
    ContactRoutes, ContactScope, ContactTimeNs, ContactVerifier, Freshness, PeerId, RoutedSession,
    ScopedPeer, ServingRole, SessionRoute,
};

use crate::{Host, PublishError};

pub use changes::{Decision, SignedUpdate, Transition};
pub use metadata::{CONTACT_HISTORY, Recovery};

/// Injected local checks, not a handshake or a choice of signature algorithm.
pub trait IdentityVerifier: ContactVerifier {
    /// Check independent confirmation of this fingerprint, including the
    /// exact competing transitions if a previously followed branch froze.
    fn confirmed(&self, peer: &ScopedPeer, key: &[u8], dispute: Option<&ContactRecord>) -> bool;

    /// Verify `signer_key`'s signature on the entire transition, including
    /// purpose, both bindings, revision and times. Return the stable ID of
    /// that body, independent of signer and signature.
    fn verify_transition(
        &self,
        transition: &Transition,
        signer_key: &[u8],
        signature: &[u8],
    ) -> Option<Bytes>;
}

/// Both checks must concern the same fresh connection for this exact
/// attempt, not merely a matching name and revision. Public admission can
/// be open; private admission must be current and session-bound.
pub trait SessionEvidence: Send + Sync {
    fn verified(&self, route: &Route) -> bool;
    fn admitted(&self, route: &Route) -> bool;
}

impl SessionEvidence for RoutedSession {
    fn verified(&self, route: &Route) -> bool {
        self.verified().uses(route.session_route())
    }

    fn admitted(&self, route: &Route) -> bool {
        self.verified().uses(route.session_route()) && self.verified().for_call().is_ok()
    }
}

#[derive(Clone, Copy)]
pub struct HistoryLimits {
    pub contact: ContactLimits,
    /// Includes tombstones. Never discard an old decision to fit a new name.
    pub max_keys: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Owner {
    Local,
    Remote,
}

/// Local evidence or trusted notice, never inferred from a timeout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyLoss {
    Lost,
    SuspectedCompromise,
    StaleBackup,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyStatus {
    AwaitingContact,
    Active,
    Disputed {
        predecessor: PeerId,
    },
    Rotated {
        successor: PeerId,
        competing: Option<PeerId>,
    },
    Retired(KeyLoss),
    Withdrawn,
}

/// Local comparison evidence, not routing or authorization state.
pub struct Identity {
    pub owner: Owner,
    pub status: KeyStatus,
    /// Highest accepted statement, including the final rotation or withdrawal.
    pub record: Option<ContactRecord>,
    pub lineage: PeerId,
    /// Absolute observation time. A move or rotation never resets its age.
    pub last_service: Option<ContactTimeNs>,
    verification_key: Bytes,
    since: ContactTimeNs,
}

/// A route to try, not a session. Recheck admission before dialing and
/// identity and permissions before dispatch. End work by `valid_until` even
/// if there are no further calls into the history.
pub struct Route {
    pub peer: ScopedPeer,
    pub revision: ContactRevision,
    pub endpoints: Vec<ContactEndpoint>,
    pub valid_until: ContactTimeNs,
    session: SessionRoute,
}

impl Route {
    /// Cancellation of one attempt does not cancel other attempts.
    #[must_use]
    pub fn cancellation(&self) -> CancellationToken {
        self.session.cancellation()
    }

    /// The router consumes the immutable selection, never caller-editable
    /// copies of the address, identity or revision.
    #[must_use]
    pub fn session_route(&self) -> &SessionRoute {
        &self.session
    }
}

/// Open with [`Host::contact_history`]. Only the address-free comparison
/// state survives. Dropping the handle cancels outstanding work and consent.
pub struct ContactHistory<'a> {
    host: &'a Host,
    recovery: &'a mut Recovery,
    scope: ContactScope,
    role: ServingRole,
    limits: HistoryLimits,
    verifier: Arc<dyn IdentityVerifier>,
    identities: BTreeMap<PeerId, Identity>,
    routes: ContactRoutes,
    serving: Option<(PeerId, CancellationToken)>,
    closed: CancellationToken,
}

impl Drop for ContactHistory<'_> {
    fn drop(&mut self) {
        self.closed.cancel();
    }
}

impl ContactHistory<'_> {
    fn check_open(&self) -> Result<(), HistoryError> {
        if self.host.is_shut_down() {
            return Err(PublishError::ShutDown.into());
        }
        if self.closed.is_cancelled() {
            return Err(HistoryError::RecoveryRequired);
        }
        Ok(())
    }

    fn check_scope(&self, peer: &ScopedPeer) -> Result<(), HistoryError> {
        self.check_open()?;
        if self.scope != peer.scope || self.role != peer.role {
            return Err(ContactError::WrongSubject.into());
        }
        Ok(())
    }

    /// Inspect even expired, disputed or retired names without consulting
    /// addresses. An unknown name needs a separate introduction.
    pub fn identity(&self, peer: &ScopedPeer) -> Result<&Identity, HistoryError> {
        self.check_scope(peer)?;
        self.identities
            .get(&peer.peer_id)
            .ok_or(HistoryError::ConfirmationRequired)
    }

    fn active(&self, peer: &ScopedPeer, owner: Owner) -> Result<&Identity, HistoryError> {
        let identity = self.identity(peer)?;
        if identity.owner != owner {
            return Err(ContactError::WrongSubject.into());
        }
        match identity.status {
            KeyStatus::AwaitingContact | KeyStatus::Active => Ok(identity),
            KeyStatus::Disputed { .. } => Err(HistoryError::ConfirmationRequired),
            _ => Err(HistoryError::Retired),
        }
    }

    /// Record a local fingerprint decision. Neither forwarded hints nor
    /// self-signatures introduce a *named* branch. A separately confirmed
    /// replacement starts without credit; no retired name can be confirmed.
    pub async fn introduce(
        &mut self,
        peer: &ScopedPeer,
        key: Bytes,
        owner: Owner,
        time: Freshness,
    ) -> Result<(), HistoryError> {
        self.decide(time, |book, now| {
            book.check_scope(peer)?;
            let dispute = match book.identities.get(&peer.peer_id) {
                Some(Identity {
                    status: KeyStatus::Disputed { predecessor },
                    ..
                }) => Some(
                    book.identities
                        .get(predecessor)
                        .and_then(|old| old.record.as_ref())
                        .ok_or(HistoryError::RecoveryRequired)?,
                ),
                Some(_) => return Err(HistoryError::AlreadyKnown),
                None => book.competing_proof(&peer.peer_id),
            };
            book.check_key(peer, &key)?;
            if !book.verifier.confirmed(peer, &key, dispute) {
                return Err(HistoryError::ConfirmationRequired);
            }
            let since = if dispute.is_some() {
                now
            } else {
                ContactTimeNs(0)
            };
            if let Some(known) = book.identities.get_mut(&peer.peer_id) {
                if known.owner != owner || known.verification_key != key {
                    return Err(ContactError::InactiveKey.into());
                }
                known.status = KeyStatus::AwaitingContact;
                known.lineage = peer.peer_id.clone();
                known.since = since;
            } else {
                book.insert(
                    peer,
                    Identity {
                        owner,
                        verification_key: key,
                        status: KeyStatus::AwaitingContact,
                        record: None,
                        lineage: peer.peer_id.clone(),
                        last_service: None,
                        since,
                    },
                )?;
            }
            Ok(())
        })
        .await
    }

    fn competing_proof(&self, peer: &PeerId) -> Option<&ContactRecord> {
        self.identities
            .values()
            .find_map(|identity| match &identity.status {
                KeyStatus::Rotated {
                    successor,
                    competing,
                } if successor == peer || competing.as_ref() == Some(peer) => {
                    identity.record.as_ref().filter(|r| r.conflicting.is_some())
                }
                _ => None,
            })
    }

    fn check_key(&self, peer: &ScopedPeer, key: &[u8]) -> Result<(), HistoryError> {
        self.limits
            .contact
            .check_fields([peer.peer_id.as_bytes(), key])?;
        if !self.verifier.active_key(peer, key) {
            return Err(ContactError::InactiveKey.into());
        }
        Ok(())
    }

    fn insert(&mut self, peer: &ScopedPeer, identity: Identity) -> Result<(), HistoryError> {
        if self.identities.contains_key(&peer.peer_id)
            || self
                .identities
                .values()
                .any(|known| known.verification_key == identity.verification_key)
        {
            return Err(HistoryError::AlreadyKnown);
        }
        if self.identities.len() >= self.limits.max_keys {
            return Err(HistoryError::Full);
        }
        self.identities.insert(peer.peer_id.clone(), identity);
        Ok(())
    }

    /// Stop trusting this key even offline, without requiring a clock or a
    /// final signature. A later owner signature cannot undo this decision.
    pub async fn retire(&mut self, peer: &ScopedPeer, loss: KeyLoss) -> Result<(), HistoryError> {
        self.check_scope(peer)?;
        let known = self
            .identities
            .get_mut(&peer.peer_id)
            .ok_or(HistoryError::ConfirmationRequired)?;
        match known.status {
            KeyStatus::Active | KeyStatus::AwaitingContact | KeyStatus::Disputed { .. } => {}
            _ => return Err(HistoryError::Retired),
        }
        known.status = KeyStatus::Retired(loss);
        known.last_service = None;
        self.invalidate(peer);
        self.commit().await
    }

    /// Local, process-only opt-in for one issuer. This installs no listener
    /// and is never inferred from an introduction, issued revision or restart.
    pub async fn consent_to_serve(
        &mut self,
        issuer: &ScopedPeer,
        time: Freshness,
    ) -> Result<CancellationToken, HistoryError> {
        self.decide(time, |book, _| {
            let identity = book.active(issuer, Owner::Local)?;
            book.check_key(issuer, &identity.verification_key)?;
            book.stop_serving();
            let consent = book.closed.child_token();
            book.serving = Some((issuer.peer_id.clone(), consent.clone()));
            Ok(consent)
        })
        .await
    }

    /// Synchronous, even offline or with a failed store. Not key retirement.
    pub fn stop_serving(&mut self) {
        if let Some((peer_id, consent)) = self.serving.take() {
            consent.cancel();
            self.routes.evict_addresses(&ScopedPeer {
                scope: self.scope,
                role: self.role,
                peer_id,
            });
        }
    }

    /// Evict on a timeout or cache pressure without forgetting the binding.
    pub fn evict(&mut self, peer: &ScopedPeer) -> Result<(), HistoryError> {
        self.check_scope(peer)?;
        self.routes.evict_addresses(peer);
        Ok(())
    }

    fn invalidate(&mut self, peer: &ScopedPeer) {
        self.routes.evict_addresses(peer);
        if self
            .serving
            .as_ref()
            .is_some_and(|(id, _)| id == &peer.peer_id)
        {
            self.stop_serving();
        }
    }

    /// Return only freshly checked addresses. In particular, a binding that
    /// stops verifying ends the prior generation even if it later recovers.
    pub async fn resolve(
        &mut self,
        peer: &ScopedPeer,
        time: Freshness,
    ) -> Result<Route, HistoryError> {
        self.decide(time, |book, _| book.current_route(peer, time))
            .await
    }

    fn current_route(&mut self, peer: &ScopedPeer, time: Freshness) -> Result<Route, HistoryError> {
        if self.active(peer, Owner::Remote)?.status != KeyStatus::Active {
            return Err(ContactError::FreshEvidenceRequired.into());
        }
        let session = self
            .routes
            .session_route(peer, time, self.host.clock().clone())?;
        Ok(Route {
            peer: peer.clone(),
            revision: session.record().accepted.clone(),
            endpoints: session.endpoints().to_vec(),
            valid_until: session.record().valid_until,
            session,
        })
    }

    /// Select the locally issued contact for a listener. Losing consent
    /// invalidates even an otherwise current contact and all its sessions.
    pub async fn serving_route(
        &mut self,
        peer: &ScopedPeer,
        time: Freshness,
    ) -> Result<SessionRoute, HistoryError> {
        self.decide(time, |book, _| {
            book.active(peer, Owner::Local)?;
            let (_, consent) = book
                .serving
                .as_ref()
                .filter(|(id, token)| id == &peer.peer_id && !token.is_cancelled())
                .ok_or(HistoryError::NoConsent)?;
            Ok(book
                .routes
                .session_route(peer, time, book.host.clock().clone())?
                .cancelled_by(consent.clone()))
        })
        .await
    }

    /// Credit only the time of an observed service, after rechecking the
    /// exact route generation and both independent proofs. Never save either.
    pub async fn record_service(
        &mut self,
        route: &Route,
        session: &dyn SessionEvidence,
        time: Freshness,
    ) -> Result<(), HistoryError> {
        self.decide(time, |book, now| {
            let peer = &route.peer;
            let current = book.current_route(peer, time)?;
            if !current.session.same_generation(&route.session)
                || current.revision != route.revision
                || current.endpoints != route.endpoints
                || current.valid_until != route.valid_until
                || !session.verified(route)
            {
                return Err(HistoryError::SessionRequired);
            }
            if !session.admitted(route) {
                return Err(HistoryError::AdmissionRequired);
            }
            book.identities.get_mut(&peer.peer_id).unwrap().last_service = Some(now);
            Ok(())
        })
        .await
    }

    /// Report a clock interruption even when there are no deliveries.
    pub async fn observe_time(&mut self, time: Freshness) -> Result<(), HistoryError> {
        self.decide(time, |_, _| Ok(())).await
    }

    async fn decide<T>(
        &mut self,
        time: Freshness,
        apply: impl FnOnce(&mut Self, ContactTimeNs) -> Result<T, HistoryError>,
    ) -> Result<T, HistoryError> {
        self.check_open()?;
        let decision = match self.routes.observe_time(time) {
            Ok(now) => apply(self, now),
            Err(error) => {
                self.stop_serving();
                Err(error.into())
            }
        };
        // Even a rejection can observe a clock rollback or freeze a lineage.
        self.commit().await?;
        decision
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HistoryError {
    Contact(ContactError),
    Storage(PublishError),
    RecoveryRequired,
    ConfirmationRequired,
    AlreadyKnown,
    Retired,
    /// No room for a new name. A verified final rotation still retires
    /// the predecessor; the successor needs an independent introduction.
    Full,
    NotNext,
    NoConsent,
    SessionRequired,
    AdmissionRequired,
}

impl From<ContactError> for HistoryError {
    fn from(error: ContactError) -> Self {
        Self::Contact(error)
    }
}

impl From<PublishError> for HistoryError {
    fn from(error: PublishError) -> Self {
        Self::Storage(error)
    }
}

impl From<LocalStoreError> for HistoryError {
    fn from(error: LocalStoreError) -> Self {
        Self::Storage(error.into())
    }
}

impl fmt::Display for HistoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Contact(error) => return error.fmt(f),
            Self::Storage(error) => return error.fmt(f),
            Self::RecoveryRequired => "cannot establish current contact history",
            Self::ConfirmationRequired => "independent fingerprint confirmation required",
            Self::AlreadyKnown => "serving name or key already known",
            Self::Retired => "serving key permanently retired",
            Self::Full => "contact history full",
            Self::NotNext => "expected the next issuer revision",
            Self::NoConsent => "no current consent to serve",
            Self::SessionRequired => "fresh verified session required",
            Self::AdmissionRequired => "fresh session admission required",
        })
    }
}

impl std::error::Error for HistoryError {}
