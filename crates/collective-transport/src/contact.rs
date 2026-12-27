//! Owner-signed, complete route replacements for one serving identity (ADR 0021).
//!
//! The caller selects the expected peer independently of the candidate. A
//! forwarder supplies no authority or time evidence. These routes never enter
//! the configured `PeerId` table, authenticate a channel, admit a member, or
//! grant consent to serve.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use collective_runtime::{CancellationToken, Clock, DurationNs, InstantNs};

use crate::address::{EndpointDescriptor, PeerId, TransportKind};
use crate::router::RoutingPolicy;
use crate::session::{Permission, SessionValidity};

/// The private handle names one invited pool, not an admission or read key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ContactScope {
    PublicDirect,
    PublicTorOnly,
    Private(u64),
}

impl ContactScope {
    pub(crate) fn transport(self) -> TransportKind {
        match self {
            Self::PublicDirect => TransportKind::DirectTcp,
            Self::PublicTorOnly | Self::Private(_) => TransportKind::Tor,
        }
    }
}

/// Outbound readers and publishers have no serving contacts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ServingRole {
    Server,
    BlindHelper,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ScopedPeer {
    pub scope: ContactScope,
    pub role: ServingRole,
    pub peer_id: PeerId,
}

/// Only `Contact` can be used to install routes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContactPurpose {
    Contact,
    Rotation,
    Withdrawal,
}

/// Nanoseconds on the issuer's and verifier's shared time scale, including
/// elapsed time offline. Neither a process `InstantNs` nor display time.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct ContactTimeNs(pub u64);

/// Inject a fresh local observation on every update and lookup. Report
/// `Unavailable` whenever elapsed time is uncertain, including after restart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Freshness {
    Trusted(ContactTimeNs),
    Unavailable,
}

/// Comparison state only. Restoring it is not a new time observation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ContactClock {
    /// Last trusted observation, including during a rejected update.
    pub latest: Option<ContactTimeNs>,
    /// Recovery requires advancing strictly past `latest`.
    pub time_lost: bool,
    /// Earliest acceptable issue time after recovery.
    pub fresh_from: ContactTimeNs,
}

#[derive(Clone, PartialEq, Eq)]
pub struct ContactEndpoint {
    pub descriptor: EndpointDescriptor,
    /// Expected adapter identity, if required by this route.
    pub adapter_id: Option<Bytes>,
}

/// The complete authenticated body. Endpoint order is signed; never repair,
/// deduplicate or merge this list before checking it. The signature itself
/// and the forwarding path are not part of the body identity.
#[derive(Clone, PartialEq, Eq)]
pub struct ContactBody {
    pub purpose: ContactPurpose,
    pub subject: ScopedPeer,
    pub verification_key: Bytes,
    pub revision: u64,
    pub issued_at: ContactTimeNs,
    pub expires_at: ContactTimeNs,
    pub endpoints: Vec<ContactEndpoint>,
}

#[derive(Clone, Copy, Debug)]
pub struct ContactLimits {
    pub max_endpoints: usize,
    /// Aggregate limit for all variable-length fields, including the peer
    /// name, verification key, addresses, adapter identities and signature.
    pub max_bytes: usize,
    pub max_lifetime: DurationNs,
}

impl ContactLimits {
    /// Charge all variable-length fields of one statement together,
    /// including both names, keys and signatures for a rotation.
    pub fn check_fields<'a>(
        &self,
        fields: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<(), ContactError> {
        let mut remaining = self.max_bytes;
        for field in fields {
            if field.is_empty() {
                return Err(ContactError::InvalidBounds);
            }
            remaining = remaining
                .checked_sub(field.len())
                .ok_or(ContactError::InvalidBounds)?;
        }
        Ok(())
    }

    /// The same exclusive, issue-relative deadline applies to contacts,
    /// withdrawals and key transitions.
    pub fn deadline(
        &self,
        body: &ContactBody,
        now: ContactTimeNs,
    ) -> Result<ContactTimeNs, ContactError> {
        if body.issued_at > now {
            return Err(ContactError::Future);
        }
        let cap = ContactTimeNs(
            body.issued_at
                .0
                .saturating_add(self.max_lifetime.as_nanos()),
        );
        let until = body.expires_at.min(cap);
        if now >= until {
            return Err(ContactError::Expired);
        }
        Ok(until)
    }
}

/// Local, deterministic checks. No I/O, clock reads or production encoding
/// are implied by this interface.
pub trait ContactVerifier: Send + Sync {
    /// Check that the scoped name commits to this active serving key, not a
    /// key shared across pools. A valid self-signature alone is insufficient.
    fn active_key(&self, peer: &ScopedPeer, key: &[u8]) -> bool;

    /// Check that this endpoint and exact adapter identity belong to this
    /// scope, including whether an identity may be absent. Only the adapter
    /// interprets address bytes.
    fn adapter_matches(&self, peer: &ScopedPeer, endpoint: &ContactEndpoint) -> bool;

    /// Verify the owner's signature over **every** field and return a stable,
    /// unique identifier for the authenticated body, not the signature.
    fn verify_owner(&self, body: &ContactBody, signature: &[u8]) -> Option<Bytes>;

    /// Require independent, out-of-band confirmation of this exact newer
    /// revision for this peer and conflict. Without such evidence return false.
    fn independently_confirmed(
        &self,
        peer: &ScopedPeer,
        frozen: &ContactRecord,
        replacement: &ContactRevision,
    ) -> bool;
}

#[derive(Clone, PartialEq, Eq)]
pub struct ContactRevision {
    pub revision: u64,
    pub body_id: Bytes,
}

impl fmt::Debug for ContactRevision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ContactRevision")
            .field("revision", &self.revision)
            .finish_non_exhaustive()
    }
}

/// Retained comparison evidence, **not** permission to use a route.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContactRecord {
    pub accepted: ContactRevision,
    /// Exclusive, locally capped deadline, even if the owner signed a later one.
    pub valid_until: ContactTimeNs,
    pub conflicting: Option<ContactRevision>,
}

/// Invalidate work tied to the old revision before using any replacement.
#[derive(Clone, Debug, PartialEq, Eq)]
#[must_use]
pub enum ContactUpdate {
    Installed {
        invalidated: Option<ContactRevision>,
    },
    Unchanged,
    Frozen {
        invalidated: ContactRevision,
    },
}

/// A route to try, not a verified session. Recheck the revision, time and
/// separate permissions before dispatch, including after an in-flight dial.
pub struct ResolvedContact<'a> {
    pub record: &'a ContactRecord,
    pub endpoints: &'a [ContactEndpoint],
}

/// Candidate rejection does not invalidate a good route. `UntrustedTime`
/// suspends **all** routes, even when observed during an update. A failed
/// lookup never permits continued use of an earlier result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContactError {
    WrongPurpose,
    WrongSubject,
    InvalidBounds,
    DuplicateEndpoint,
    DisallowedTransport,
    InactiveKey,
    AdapterMismatch,
    InvalidSignature,
    Future,
    Expired,
    OlderRevision,
    Frozen,
    UntrustedTime,
    FreshEvidenceRequired,
    UnknownPeer,
    NoBackend,
}

impl fmt::Display for ContactError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::WrongPurpose => "not a contact statement",
            Self::WrongSubject => "wrong contact scope, role or peer",
            Self::InvalidBounds => "empty or oversized contact field or endpoint set",
            Self::DuplicateEndpoint => "duplicate contact endpoint",
            Self::DisallowedTransport => "transport forbidden for this contact",
            Self::InactiveKey => "key is not active for this scoped peer",
            Self::AdapterMismatch => "contact adapter identity mismatch",
            Self::InvalidSignature => "invalid contact owner signature",
            Self::Future => "contact not yet valid",
            Self::Expired => "contact expired",
            Self::OlderRevision => "older contact revision",
            Self::Frozen => "conflicting contacts require independent confirmation",
            Self::UntrustedTime => "contact time unavailable or rolled back",
            Self::FreshEvidenceRequired => "new contact required after time loss",
            Self::UnknownPeer => "no contact for this scoped peer",
            Self::NoBackend => "no registered backend for this contact",
        })
    }
}

impl std::error::Error for ContactError {}

struct Entry {
    record: ContactRecord,
    verification_key: Bytes,
    body: Option<Arc<ContactBody>>,
    generation: Option<Arc<Generation>>,
}

struct Generation {
    changed: CancellationToken,
    deadline: InstantNs,
}

impl Entry {
    fn invalidate(&mut self) {
        if let Some(generation) = self.generation.take() {
            generation.changed.cancel();
        }
    }
}

impl Drop for Entry {
    fn drop(&mut self) {
        self.invalidate();
    }
}

/// Owned, immutable selection from the signed table. A fresh resolution of
/// the same revision after eviction is a *different* generation.
#[derive(Clone)]
pub struct SessionRoute {
    body: Arc<ContactBody>,
    record: ContactRecord,
    verifier: Arc<dyn ContactVerifier>,
    generation: Arc<Generation>,
    pub(crate) validity: SessionValidity,
}

impl SessionRoute {
    #[must_use]
    pub fn peer(&self) -> &ScopedPeer {
        &self.body.subject
    }

    #[must_use]
    pub fn record(&self) -> &ContactRecord {
        &self.record
    }

    #[must_use]
    pub fn endpoints(&self) -> &[ContactEndpoint] {
        &self.body.endpoints
    }

    #[must_use]
    pub fn same_generation(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.generation, &other.generation)
    }

    /// A child of the revision signal for an individual attempt. This
    /// alone does not watch deadlines or additional serving consent.
    #[must_use]
    pub fn cancellation(&self) -> CancellationToken {
        self.generation.changed.child_token()
    }

    /// Only the route lifetime. A connection must also watch its own
    /// [`crate::VerifiedSession::validity`].
    #[must_use]
    pub fn validity(&self) -> &SessionValidity {
        &self.validity
    }

    /// Further constrain a local route, for example to the lifetime of
    /// consent to serve. This never grants a new generation.
    #[must_use]
    pub fn cancelled_by(mut self, token: CancellationToken) -> Self {
        self.validity = self.validity.cancelled_by(token);
        self
    }

    #[must_use]
    pub fn is_current(&self) -> bool {
        if !self.validity.is_current() {
            return false;
        }
        if !self
            .verifier
            .active_key(self.peer(), &self.body.verification_key)
            || self
                .endpoints()
                .iter()
                .any(|e| !self.verifier.adapter_matches(self.peer(), e))
        {
            self.generation.changed.cancel();
        }
        self.validity.is_current()
    }
}

/// In-memory route decisions for one local policy and trusted time source.
/// Keep this table across deliveries; it is not a persistent restart store.
pub struct ContactRoutes {
    policy: RoutingPolicy,
    limits: ContactLimits,
    verifier: Arc<dyn ContactVerifier>,
    entries: BTreeMap<ScopedPeer, Entry>,
    clock: ContactClock,
    lifetime: CancellationToken,
    next_expiry: Option<ContactTimeNs>,
}

impl ContactRoutes {
    #[must_use]
    pub fn new(
        policy: RoutingPolicy,
        limits: ContactLimits,
        verifier: Arc<dyn ContactVerifier>,
    ) -> Self {
        Self::from_history(
            policy,
            limits,
            verifier,
            ContactClock::default(),
            BTreeMap::new(),
        )
    }

    /// Restore trusted local comparison evidence, never endpoints. The host
    /// must establish that the snapshot is current and exclude retired keys.
    /// Even the identical body must pass all checks again before use.
    #[must_use]
    pub fn from_history(
        policy: RoutingPolicy,
        limits: ContactLimits,
        verifier: Arc<dyn ContactVerifier>,
        clock: ContactClock,
        records: BTreeMap<ScopedPeer, (Bytes, ContactRecord)>,
    ) -> Self {
        let entries = records
            .into_iter()
            .map(|(peer, (verification_key, record))| {
                (
                    peer,
                    Entry {
                        record,
                        verification_key,
                        body: None,
                        generation: None,
                    },
                )
            })
            .collect();
        Self {
            policy,
            limits,
            verifier,
            entries,
            clock,
            lifetime: CancellationToken::new(),
            next_expiry: None,
        }
    }

    /// Tie live work to the owning host or recovery checkpoint.
    #[must_use]
    pub fn with_lifetime(mut self, lifetime: CancellationToken) -> Self {
        for entry in self.entries.values_mut() {
            entry.invalidate();
        }
        self.lifetime = lifetime;
        self
    }

    #[must_use]
    pub fn clock(&self) -> ContactClock {
        self.clock
    }

    /// Drop the entire address set without lowering the revision floor.
    pub fn evict_addresses(&mut self, peer: &ScopedPeer) {
        if let Some(entry) = self.entries.get_mut(peer) {
            entry.body = None;
            entry.invalidate();
        }
    }

    /// Inspect the revision floor and any conflict even while use is suspended.
    #[must_use]
    pub fn record(&self, peer: &ScopedPeer) -> Option<&ContactRecord> {
        self.entries.get(peer).map(|entry| &entry.record)
    }

    /// Report clock interruptions even if no contact is being looked up.
    /// Recovery requires a trusted observation past the last known time,
    /// then a statement issued at or after recovery for each affected peer.
    pub fn observe_time(&mut self, time: Freshness) -> Result<ContactTimeNs, ContactError> {
        let observed = self.advance_clock(time);
        // Ordinary lookups need not walk the table. Eviction or replacement
        // can leave a conservative early deadline, never a late one.
        if observed.is_ok_and(|now| self.next_expiry.is_none_or(|until| now < until)) {
            return observed;
        }
        self.next_expiry = None;
        for entry in self.entries.values_mut() {
            if !observed.is_ok_and(|now| now < entry.record.valid_until) {
                entry.invalidate();
            } else if entry.generation.is_some() {
                let until = entry.record.valid_until;
                self.next_expiry = Some(self.next_expiry.unwrap_or(until).min(until));
            }
        }
        observed
    }

    fn advance_clock(&mut self, time: Freshness) -> Result<ContactTimeNs, ContactError> {
        let clock = &mut self.clock;
        let Freshness::Trusted(now) = time else {
            clock.time_lost = true;
            return Err(ContactError::UntrustedTime);
        };
        if let Some(last) = clock.latest
            && (now < last || (clock.time_lost && now == last))
        {
            clock.time_lost = true;
            return Err(ContactError::UntrustedTime);
        }
        if clock.time_lost {
            clock.fresh_from = now;
            clock.time_lost = false;
        }
        clock.latest = Some(now);
        Ok(now)
    }

    /// Check one complete statement. Time evidence is local and independent
    /// of the candidate. No rejected candidate changes a revision or endpoint.
    pub fn update(
        &mut self,
        expected: &ScopedPeer,
        body: ContactBody,
        signature: &[u8],
        time: Freshness,
    ) -> Result<ContactUpdate, ContactError> {
        let now = self.observe_time(time)?;
        let candidate = self.verify(expected, &body, signature, now)?;

        if let Some(entry) = self.entries.get_mut(expected) {
            let record = &mut entry.record;
            if body.verification_key != entry.verification_key {
                return Err(ContactError::InactiveKey);
            }
            if body.revision < record.accepted.revision {
                return Err(ContactError::OlderRevision);
            }
            if record.conflicting.is_some() {
                if body.revision == record.accepted.revision
                    || !self
                        .verifier
                        .independently_confirmed(expected, record, &candidate.accepted)
                {
                    return Err(ContactError::Frozen);
                }
            } else if body.revision == record.accepted.revision {
                if candidate.accepted == record.accepted
                    && entry.body.as_deref().is_none_or(|cached| cached == &body)
                {
                    if now >= record.valid_until {
                        return Err(ContactError::Expired);
                    }
                    if entry.body.is_none() && body.issued_at < self.clock.fresh_from {
                        return Err(ContactError::FreshEvidenceRequired);
                    }
                    // A change in local limits can shorten but never renew a lease.
                    record.valid_until = record.valid_until.min(candidate.valid_until);
                    entry.body = Some(Arc::new(body));
                    return Ok(ContactUpdate::Unchanged);
                }
                record.conflicting = Some(candidate.accepted);
                let invalidated = record.accepted.clone();
                entry.invalidate();
                return Ok(ContactUpdate::Frozen { invalidated });
            }
        }
        // Pre-interruption evidence can still prove a conflict, never resume routing.
        if body.issued_at < self.clock.fresh_from {
            return Err(ContactError::FreshEvidenceRequired);
        }
        let old = self.entries.insert(
            expected.clone(),
            Entry {
                record: candidate,
                verification_key: body.verification_key.clone(),
                body: Some(Arc::new(body)),
                generation: None,
            },
        );
        Ok(ContactUpdate::Installed {
            invalidated: old.map(|entry| entry.record.accepted.clone()),
        })
    }

    /// Record a verified conflicting statement at the same revision (such as a
    /// withdrawal or rotation) so routing stays frozen until an independently
    /// confirmed higher contact revision arrives.
    pub fn record_conflict(
        &mut self,
        peer: &ScopedPeer,
        candidate: ContactRevision,
    ) -> Result<ContactUpdate, ContactError> {
        if candidate.body_id.is_empty() || candidate.body_id.len() > self.limits.max_bytes {
            return Err(ContactError::InvalidBounds);
        }
        let entry = self
            .entries
            .get_mut(peer)
            .ok_or(ContactError::UnknownPeer)?;
        let record = &mut entry.record;
        if candidate.revision < record.accepted.revision {
            return Err(ContactError::OlderRevision);
        }
        if candidate.revision != record.accepted.revision {
            return Err(ContactError::InvalidBounds);
        }
        if record.conflicting.is_some() {
            return Err(ContactError::Frozen);
        }
        if candidate == record.accepted {
            return Ok(ContactUpdate::Unchanged);
        }
        entry.body = None;
        record.conflicting = Some(candidate);
        let invalidated = record.accepted.clone();
        entry.invalidate();
        Ok(ContactUpdate::Frozen { invalidated })
    }

    /// Verify a contact statement against a previously trusted key binding
    /// without requiring `active_key` or updating routes, for detecting
    /// equivocation by a retired key at its final revision.
    pub fn verify_for_conflict(
        &self,
        expected: &ScopedPeer,
        body: &ContactBody,
        signature: &[u8],
        now: ContactTimeNs,
    ) -> Result<ContactRecord, ContactError> {
        self.verify_body(expected, body, signature, now, false)
    }

    /// Return the exact signed routes, without consulting configured peers.
    pub fn resolve(
        &mut self,
        peer: &ScopedPeer,
        time: Freshness,
    ) -> Result<ResolvedContact<'_>, ContactError> {
        let now = self.observe_time(time)?;
        let entry = self.entries.get(peer).ok_or(ContactError::UnknownPeer)?;
        if entry.record.conflicting.is_some() {
            return Err(ContactError::Frozen);
        }
        if now >= entry.record.valid_until {
            return Err(ContactError::Expired);
        }
        let body = entry
            .body
            .as_ref()
            .ok_or(ContactError::FreshEvidenceRequired)?;
        if body.issued_at < self.clock.fresh_from {
            return Err(ContactError::FreshEvidenceRequired);
        }
        self.check_bindings(body, true).inspect_err(|_| {
            if let Some(generation) = &entry.generation {
                generation.changed.cancel();
            }
        })?;
        Ok(ResolvedContact {
            record: &entry.record,
            endpoints: &body.endpoints,
        })
    }

    /// Convert the remaining *trusted* contact lifetime to an exclusive
    /// monotonic deadline at resolution, not when a dial finishes. Use the
    /// same clock domain throughout the lifetime of the table.
    pub fn session_route(
        &mut self,
        peer: &ScopedPeer,
        time: Freshness,
        clock: Arc<dyn Clock>,
    ) -> Result<SessionRoute, ContactError> {
        let start = clock.now();
        self.resolve(peer, time)?;
        let now = self.clock.latest.expect("resolved with trusted time");
        let entry = self.entries.get_mut(peer).expect("resolved contact");
        let until = entry.record.valid_until;
        self.next_expiry = Some(self.next_expiry.unwrap_or(until).min(until));
        let deadline = start.saturating_add(DurationNs(until.0 - now.0));
        if entry
            .generation
            .as_ref()
            .is_some_and(|g| g.changed.is_cancelled())
        {
            entry.invalidate();
        }
        let generation = entry.generation.get_or_insert_with(|| {
            Arc::new(Generation {
                changed: self.lifetime.child_token(),
                deadline,
            })
        });
        let permission = Permission {
            until: deadline.min(generation.deadline),
            revoked: generation.changed.clone(),
        };
        if !permission.current(clock.now()) {
            return Err(ContactError::Expired);
        }
        Ok(SessionRoute {
            body: entry.body.as_ref().expect("resolved body").clone(),
            record: entry.record.clone(),
            verifier: self.verifier.clone(),
            generation: generation.clone(),
            validity: SessionValidity::new(clock, permission),
        })
    }

    fn verify(
        &self,
        expected: &ScopedPeer,
        body: &ContactBody,
        signature: &[u8],
        now: ContactTimeNs,
    ) -> Result<ContactRecord, ContactError> {
        self.verify_body(expected, body, signature, now, true)
    }

    fn verify_body(
        &self,
        expected: &ScopedPeer,
        body: &ContactBody,
        signature: &[u8],
        now: ContactTimeNs,
        check_active: bool,
    ) -> Result<ContactRecord, ContactError> {
        if body.purpose != ContactPurpose::Contact {
            return Err(ContactError::WrongPurpose);
        }
        if body.subject != *expected
            || (expected.role == ServingRole::BlindHelper
                && !matches!(expected.scope, ContactScope::Private(_)))
        {
            return Err(ContactError::WrongSubject);
        }
        if body.endpoints.is_empty() || body.endpoints.len() > self.limits.max_endpoints {
            return Err(ContactError::InvalidBounds);
        }
        let fields = [
            expected.peer_id.as_bytes(),
            &body.verification_key,
            signature,
        ];
        let addresses = body.endpoints.iter().flat_map(|endpoint| {
            std::iter::once(endpoint.descriptor.as_bytes()).chain(endpoint.adapter_id.as_deref())
        });
        self.limits
            .check_fields(fields.into_iter().chain(addresses))?;
        let mut seen = BTreeSet::new();
        for endpoint in &body.endpoints {
            let kind = endpoint.descriptor.kind();
            if kind != expected.scope.transport() || !self.policy.allows(kind) {
                return Err(ContactError::DisallowedTransport);
            }
            if !seen.insert(&endpoint.descriptor) {
                return Err(ContactError::DuplicateEndpoint);
            }
        }
        let valid_until = self.limits.deadline(body, now)?;
        self.check_bindings(body, check_active)?;
        let body_id = self
            .verifier
            .verify_owner(body, signature)
            .ok_or(ContactError::InvalidSignature)?;
        if body_id.is_empty() || body_id.len() > self.limits.max_bytes {
            return Err(ContactError::InvalidBounds);
        }
        Ok(ContactRecord {
            accepted: ContactRevision {
                revision: body.revision,
                body_id,
            },
            valid_until,
            conflicting: None,
        })
    }

    fn check_bindings(&self, body: &ContactBody, check_active: bool) -> Result<(), ContactError> {
        if check_active
            && !self
                .verifier
                .active_key(&body.subject, &body.verification_key)
        {
            return Err(ContactError::InactiveKey);
        }
        for endpoint in &body.endpoints {
            if !self.verifier.adapter_matches(&body.subject, endpoint) {
                return Err(ContactError::AdapterMismatch);
            }
        }
        Ok(())
    }
}
