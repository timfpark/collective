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
use collective_runtime::DurationNs;

use crate::address::{EndpointDescriptor, PeerId, TransportKind};
use crate::router::RoutingPolicy;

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
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ContactTimeNs(pub u64);

/// Inject a fresh local observation on every update and lookup. Report
/// `Unavailable` whenever elapsed time is uncertain, including after restart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Freshness {
    Trusted(ContactTimeNs),
    Unavailable,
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
    body: ContactBody,
}

/// In-memory route decisions for one local policy and trusted time source.
/// Keep this table across deliveries; it is not a persistent restart store.
pub struct ContactRoutes {
    policy: RoutingPolicy,
    limits: ContactLimits,
    verifier: Arc<dyn ContactVerifier>,
    entries: BTreeMap<ScopedPeer, Entry>,
    latest_time: Option<ContactTimeNs>,
    time_lost: bool,
    fresh_from: ContactTimeNs,
}

impl ContactRoutes {
    #[must_use]
    pub fn new(
        policy: RoutingPolicy,
        limits: ContactLimits,
        verifier: Arc<dyn ContactVerifier>,
    ) -> Self {
        Self {
            policy,
            limits,
            verifier,
            entries: BTreeMap::new(),
            latest_time: None,
            time_lost: false,
            fresh_from: ContactTimeNs(0),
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
        let Freshness::Trusted(now) = time else {
            self.time_lost = true;
            return Err(ContactError::UntrustedTime);
        };
        if let Some(last) = self.latest_time
            && (now < last || (self.time_lost && now == last))
        {
            self.time_lost = true;
            return Err(ContactError::UntrustedTime);
        }
        if self.time_lost {
            self.fresh_from = now;
            self.time_lost = false;
        }
        self.latest_time = Some(now);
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
            if body.verification_key != entry.body.verification_key {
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
                if body == entry.body {
                    return Ok(ContactUpdate::Unchanged);
                }
                record.conflicting = Some(candidate.accepted);
                return Ok(ContactUpdate::Frozen {
                    invalidated: record.accepted.clone(),
                });
            }
        }
        // Pre-interruption evidence can still prove a conflict, never resume routing.
        if body.issued_at < self.fresh_from {
            return Err(ContactError::FreshEvidenceRequired);
        }
        let old = self.entries.insert(
            expected.clone(),
            Entry {
                record: candidate,
                body,
            },
        );
        Ok(ContactUpdate::Installed {
            invalidated: old.map(|entry| entry.record.accepted),
        })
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
        if entry.body.issued_at < self.fresh_from {
            return Err(ContactError::FreshEvidenceRequired);
        }
        self.check_bindings(&entry.body)?;
        Ok(ResolvedContact {
            record: &entry.record,
            endpoints: &entry.body.endpoints,
        })
    }

    fn verify(
        &self,
        expected: &ScopedPeer,
        body: &ContactBody,
        signature: &[u8],
        now: ContactTimeNs,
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
        let mut remaining = self.limits.max_bytes;
        let mut charge = |bytes: &[u8]| {
            if bytes.is_empty() {
                return Err(ContactError::InvalidBounds);
            }
            remaining = remaining
                .checked_sub(bytes.len())
                .ok_or(ContactError::InvalidBounds)?;
            Ok(())
        };
        charge(expected.peer_id.as_bytes())?;
        charge(&body.verification_key)?;
        charge(signature)?;
        let mut seen = BTreeSet::new();
        for endpoint in &body.endpoints {
            charge(endpoint.descriptor.as_bytes())?;
            if let Some(id) = &endpoint.adapter_id {
                charge(id)?;
            }
            let kind = endpoint.descriptor.kind();
            if kind != expected.scope.transport() || !self.policy.allows(kind) {
                return Err(ContactError::DisallowedTransport);
            }
            if !seen.insert(&endpoint.descriptor) {
                return Err(ContactError::DuplicateEndpoint);
            }
        }
        if body.issued_at > now {
            return Err(ContactError::Future);
        }
        let lifetime = self.limits.max_lifetime.as_nanos();
        let cap = ContactTimeNs(body.issued_at.0.saturating_add(lifetime));
        let valid_until = body.expires_at.min(cap);
        if now >= valid_until {
            return Err(ContactError::Expired);
        }
        self.check_bindings(body)?;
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

    fn check_bindings(&self, body: &ContactBody) -> Result<(), ContactError> {
        if !self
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
