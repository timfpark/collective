//! Opt-in first-peer policy and [serving key history](history) for ADRs
//! 0020 and 0021. Neither constructing a policy nor starting a host
//! performs discovery. After a local miss, ask
//! [`ContactPolicy::search`] for neighbors, **not** providers. The caller
//! still needs authorization for any subsequent lookup and must verify the
//! cited root separately. Nothing here changes [`Host::known_peers`].
//!
//! The session and admission seams are for doubles. No address resolution,
//! authentication protocol, listener or wire format is installed here.

pub mod history;
mod incoming;
mod search;

use std::sync::Arc;

use collective_runtime::{BoxFuture, CancellationToken, Clock, DurationNs, InstantNs};
use collective_transport::{EndpointDescriptor, PeerId, RoutingPolicy, TransportError};

use crate::Host;

pub use incoming::{IncomingLimits, Introducer};
pub use search::{ContactPolicy, Neighbor, SearchLimits, SearchOutcome, SearchReport, SourceUsage};

/// `Private` carries a local handle for one invited community, not a read
/// capability. Private and Tor-only public contacts always use separate pools.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pool {
    Public,
    TorOnly,
    Private(u64),
}

/// Combine all restrictions once, before touching even a saved contact.
/// `Public` imposes no additional lock. A private scope needs a matching
/// invitation *and* live approval from [`Admission`].
#[derive(Clone, Copy, Debug)]
pub struct Restrictions {
    pub local: Pool,
    pub link: Pool,
    pub invitation: Option<Pool>,
}

impl Restrictions {
    pub fn resolve(self) -> Result<Pool, TransportError> {
        let mut pool = self.invitation.unwrap_or(Pool::Public);
        for constraint in [self.local, self.link] {
            match constraint {
                Pool::Private(_) if constraint != pool => return Err(TransportError::Rejected),
                Pool::TorOnly if pool == Pool::Public => pool = Pool::TorOnly,
                _ => {}
            }
        }
        Ok(pool)
    }
}

/// A suggestion for one serving peer and one opaque route. Times refer to
/// the issuer's original statement, never the receipt of a forwarded copy.
#[derive(Clone, PartialEq, Eq)]
pub struct Contact {
    pub pool: Pool,
    pub peer: PeerId,
    pub endpoint: EndpointDescriptor,
    pub issued_at: InstantNs,
    pub expires_at: InstantNs,
}

impl Contact {
    /// Simulation accounting, not a wire specification: pool tag and handle,
    /// peer length, route tag and length, two timestamps and both byte strings.
    #[must_use]
    pub fn control_bytes(&self) -> usize {
        const HEADER: usize = 1 + 8 + 2 + 1 + 4 + 8 + 8;
        (HEADER + self.peer.len()).saturating_add(self.endpoint.as_bytes().len())
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ContactBounds {
    pub max_contact_bytes: usize,
    pub max_referrals: usize,
    /// Maximum age measured from issue, including time spent offline.
    pub lifetime: DurationNs,
}

/// A local authorization or a session-bound proof. Cancel `revoked` when
/// learning of a withdrawal, changed binding or loss of admission. The
/// signal belongs to this permission, not every role on the machine.
#[derive(Clone)]
pub struct Permission {
    pub until: InstantNs,
    pub revoked: CancellationToken,
}

impl Permission {
    fn current(&self, now: InstantNs) -> bool {
        now < self.until && !self.revoked.is_cancelled()
    }
}

#[derive(Clone, Copy)]
pub enum Action<'a> {
    /// The local outbound reader, including its private invitation if needed.
    Search,
    /// Current eligibility of this exact peer and binding in this pool.
    Contact(&'a Contact),
    /// Separate local permission to introduce, and the authenticated caller's
    /// admission. Only public requests may have no caller identity.
    IntroduceTo(Option<&'a PeerId>),
}

/// Local-only checks. These must not resolve addresses or perform I/O.
/// A private contact requires an authorized introduction before any dial.
pub trait Admission: Send + Sync {
    fn permit(&self, pool: Pool, action: Action<'_>) -> Option<Permission>;

    /// The edge checks the opaque destination, including local control
    /// addresses, and rejects stale, conflicting or unconfirmed bindings.
    fn safe_route(&self, contact: &Contact) -> bool;

    /// Verify current owner consent to pass on this recently confirmed
    /// serving contact. Never infer it from a connection or a referrer's claim.
    fn consented(&self, contact: &Contact) -> bool;
}

/// One attempt, including any introduction request on the same connection.
/// Enforce the non-contact byte allowance even on failed paths. Referral
/// bytes are metered separately by [`Referrals`].
pub struct ContactCall {
    pub deadline: InstantNs,
    pub cancel: CancellationToken,
    pub attempt_bytes: usize,
}

/// Open a fresh outbound reader session. Never publish a local identity or
/// endpoint, reuse a serving identity, or fall back outside `expected.pool`.
/// Dropping a future or session must stop its work.
pub trait ScopedSessions: Send + Sync {
    fn open<'a>(
        &'a self,
        expected: &'a Contact,
        call: &'a ContactCall,
    ) -> BoxFuture<'a, Result<Box<dyn ScopedSession>, TransportError>>;
}

pub trait ScopedSession: Send {
    /// Fresh live proof on *this* channel, not the proposed contact. Return
    /// `None` if the binding can no longer be verified.
    fn verified_contact(&self) -> Option<&Contact>;

    /// Mutual admission on this connection, including the session window.
    fn admission(&self) -> Option<Permission>;

    /// Ask only for introductions. No target, holdings or caller address.
    fn introductions<'a>(
        &'a mut self,
        call: &'a ContactCall,
        reply: &'a mut Referrals,
    ) -> BoxFuture<'a, Result<(), TransportError>>;
}

/// Bounded intake shared by the session double and the volunteer. Check the
/// remaining allowances before receiving more; even discarded entries cost
/// bytes and a contact slot. The adapter cannot install an unbounded list.
pub struct Referrals {
    contacts: Vec<Contact>,
    received: usize,
    max_contacts: usize,
    max_contact_bytes: usize,
    max_bytes: usize,
    bytes: usize,
}

impl Referrals {
    fn new(max_contacts: usize, max_bytes: usize, bounds: ContactBounds) -> Self {
        Self {
            contacts: Vec::new(),
            received: 0,
            max_contacts: max_contacts.min(bounds.max_referrals),
            max_contact_bytes: bounds.max_contact_bytes,
            max_bytes,
            bytes: 0,
        }
    }

    #[must_use]
    pub fn remaining_contacts(&self) -> usize {
        self.max_contacts - self.received
    }

    #[must_use]
    pub fn remaining_bytes(&self) -> usize {
        self.max_bytes - self.bytes
    }

    /// Charge before filtering. Discard an overlong endpoint without
    /// retaining it. An overrun of the reply allowance ends the exchange.
    pub fn push(&mut self, contact: Contact) -> Result<(), TransportError> {
        if self.remaining_contacts() == 0 {
            return Err(TransportError::MalformedResponse);
        }
        self.received += 1;
        let size = contact.control_bytes();
        if size > self.remaining_bytes() {
            self.bytes = self.max_bytes;
            return Err(TransportError::MalformedResponse);
        }
        self.bytes += size;
        if size <= self.max_contact_bytes {
            self.contacts.push(contact);
        }
        Ok(())
    }
}

/// Each instance belongs to exactly one pool and one independently
/// withdrawable role. It has no access to the host's store or peer handler.
struct Context {
    local: PeerId,
    pool: Pool,
    routes: RoutingPolicy,
    clock: Arc<dyn Clock>,
    admission: Arc<dyn Admission>,
    bounds: ContactBounds,
    withdrawn: CancellationToken,
}

impl Context {
    fn new(
        host: &Host,
        restrictions: Restrictions,
        bounds: ContactBounds,
        admission: Arc<dyn Admission>,
    ) -> Result<Self, TransportError> {
        let pool = restrictions.resolve()?;
        Ok(Self {
            local: host.peer_id().clone(),
            pool,
            routes: match pool {
                Pool::Public => RoutingPolicy::direct_only(),
                Pool::TorOnly | Pool::Private(_) => RoutingPolicy::tor_only(),
            },
            clock: Arc::clone(host.clock()),
            admission,
            bounds,
            withdrawn: host.cancellation_token().child_token(),
        })
    }

    fn permit(&self, action: Action<'_>) -> Option<Permission> {
        self.admission
            .permit(self.pool, action)
            .filter(|grant| grant.current(self.clock.now()))
    }

    fn expiry(&self, contact: &Contact) -> InstantNs {
        contact
            .expires_at
            .min(contact.issued_at.saturating_add(self.bounds.lifetime))
    }

    fn check(&self, contact: &Contact, referred: bool) -> Result<Permission, Exclusion> {
        let now = self.clock.now();
        let until = self.expiry(contact);
        if contact.pool != self.pool
            || contact.peer == self.local
            || contact.issued_at > now
            || now >= until
            || contact.endpoint.as_bytes().is_empty()
            || contact.control_bytes() > self.bounds.max_contact_bytes
            || !self.routes.allows(contact.endpoint.kind())
            || !self.admission.safe_route(contact)
            || (referred && !self.admission.consented(contact))
        {
            return Err(Exclusion::Filtered);
        }
        let mut grant = self
            .permit(Action::Contact(contact))
            .ok_or(Exclusion::Denied)?;
        grant.until = grant.until.min(until);
        Ok(grant)
    }
}

enum Exclusion {
    Filtered,
    Denied,
}
