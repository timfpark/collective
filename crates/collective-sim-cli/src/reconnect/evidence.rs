//! Fixture-only evidence. Owner tickets cover complete statements; channel
//! tickets cover one direction of one fresh transcript. Neither is a proposed
//! signature scheme, handshake or durable format.

use std::sync::{Arc, Mutex};

use collective_host::contact::history::{IdentityVerifier, SignedUpdate, Transition};
use collective_runtime::{CancellationToken, InstantNs};
use collective_transport::{
    Bytes, ClientIdentity, ClientRole, ContactBody, ContactEndpoint, ContactPurpose, ContactRecord,
    ContactRevision, ContactScope, ContactTimeNs, ContactVerifier, EndpointDescriptor, PeerId,
    Permission, ProofDirection, ScopedPeer, ServingRole, SessionAdmission, SessionBinding,
    SessionPolicy, SessionTarget, SessionVerifier, TransportKind,
};
use sha2::{Digest, Sha256};

use super::{END, FORWARDER};

pub(super) fn transport(scope: ContactScope) -> TransportKind {
    match scope {
        ContactScope::PublicDirect => TransportKind::DirectTcp,
        ContactScope::PublicTorOnly | ContactScope::Private(_) => TransportKind::Tor,
    }
}

fn pool(scope: ContactScope) -> Vec<u8> {
    match scope {
        ContactScope::PublicDirect => vec![0],
        ContactScope::PublicTorOnly => vec![1],
        ContactScope::Private(n) => [&[2][..], &n.to_be_bytes()].concat(),
    }
}

pub(super) fn peer(scope: ContactScope, slot: u8) -> ScopedPeer {
    let role = if matches!(scope, ContactScope::Private(_)) && slot != FORWARDER {
        ServingRole::BlindHelper
    } else {
        ServingRole::Server
    };
    let mut name = pool(scope);
    name.extend([role as u8, slot]);
    ScopedPeer {
        scope,
        role,
        peer_id: PeerId::new(name),
    }
}

fn key(peer: &ScopedPeer) -> Bytes {
    Bytes::from([b"key:", peer.peer_id.as_bytes()].concat())
}

pub(super) enum Change {
    Contact(u8),
    Rotate(ScopedPeer),
    Withdraw,
}

pub(super) struct Notice {
    pub update: SignedUpdate,
    pub frame: Bytes,
    pub id: Bytes,
}

impl Notice {
    pub fn body(&self) -> &ContactBody {
        match &self.update {
            SignedUpdate::Owner { body, .. } => body,
            SignedUpdate::Rotation { transition, .. } => &transition.predecessor,
        }
    }
}

/// The small, closed fixture alphabet lets us decode by exact frame match.
/// Send the full statement, not an index into the simulator's contact list.
pub(super) struct Statements {
    pub introductions: Vec<ScopedPeer>,
    pub issued: Vec<Arc<Notice>>,
}

impl Statements {
    pub fn new(initial: &ScopedPeer) -> Self {
        Self {
            introductions: vec![initial.clone()],
            issued: Vec::new(),
        }
    }

    pub fn issue(
        &mut self,
        subject: &ScopedPeer,
        revision: u64,
        issued: InstantNs,
        expires: InstantNs,
        change: Change,
    ) -> Arc<Notice> {
        let mut body = ContactBody {
            purpose: ContactPurpose::Contact,
            subject: subject.clone(),
            verification_key: key(subject),
            revision,
            issued_at: ContactTimeNs(issued.0),
            expires_at: ContactTimeNs(expires.0),
            endpoints: Vec::new(),
        };
        let mut bytes = pool(subject.scope);
        bytes.push(subject.role as u8);
        bytes.extend(subject.peer_id.as_bytes());
        bytes.extend(&body.verification_key);
        bytes.extend(revision.to_be_bytes());
        bytes.extend(issued.0.to_be_bytes());
        bytes.extend(expires.0.to_be_bytes());
        let ticket = |side: u64| {
            Bytes::copy_from_slice(&(2 * self.issued.len() as u64 + side).to_be_bytes())
        };
        let update = match change {
            Change::Rotate(successor) => {
                body.purpose = ContactPurpose::Rotation;
                bytes.push(body.purpose as u8);
                bytes.extend(successor.peer_id.as_bytes());
                bytes.extend(key(&successor));
                SignedUpdate::Rotation {
                    transition: Transition {
                        predecessor: body,
                        successor_key: key(&successor),
                        successor,
                    },
                    old_signature: ticket(0),
                    new_signature: ticket(1),
                }
            }
            Change::Contact(_) | Change::Withdraw => {
                if let Change::Contact(address) = change {
                    let kind = transport(subject.scope);
                    let mut endpoint = pool(subject.scope);
                    endpoint.push(address);
                    bytes.extend([body.purpose as u8, u8::from(kind == TransportKind::Tor)]);
                    bytes.extend(&endpoint);
                    body.endpoints.push(ContactEndpoint {
                        descriptor: EndpointDescriptor::new(kind, endpoint),
                        adapter_id: None,
                    });
                } else {
                    body.purpose = ContactPurpose::Withdrawal;
                    bytes.push(body.purpose as u8);
                }
                SignedUpdate::Owner {
                    body,
                    signature: ticket(0),
                }
            }
        };
        let id = Bytes::copy_from_slice(&Sha256::digest(&bytes));
        match &update {
            SignedUpdate::Owner { signature, .. } => bytes.extend(signature),
            SignedUpdate::Rotation {
                old_signature,
                new_signature,
                ..
            } => {
                bytes.extend(old_signature);
                bytes.extend(new_signature);
            }
        }
        let notice = Arc::new(Notice {
            update,
            frame: bytes.into(),
            id,
        });
        self.issued.push(notice.clone());
        notice
    }

    pub fn decode(&self, frame: &[u8]) -> Option<&SignedUpdate> {
        self.issued
            .iter()
            .find(|n| n.frame == frame)
            .map(|n| &n.update)
    }
}

impl ContactVerifier for Statements {
    fn active_key(&self, peer: &ScopedPeer, candidate: &[u8]) -> bool {
        self.issued
            .iter()
            .any(|n| &n.body().subject == peer && n.body().verification_key == candidate)
    }

    fn adapter_matches(&self, peer: &ScopedPeer, endpoint: &ContactEndpoint) -> bool {
        endpoint.adapter_id.is_none()
            && endpoint.descriptor.kind() == transport(peer.scope)
            && endpoint
                .descriptor
                .as_bytes()
                .starts_with(&pool(peer.scope))
    }

    fn verify_owner(&self, body: &ContactBody, signature: &[u8]) -> Option<Bytes> {
        self.issued.iter().find_map(|n| match &n.update {
            SignedUpdate::Owner {
                body: signed,
                signature: ticket,
            } if body == signed && ticket == signature => Some(n.id.clone()),
            _ => None,
        })
    }

    fn independently_confirmed(
        &self,
        _: &ScopedPeer,
        _: &ContactRecord,
        _: &ContactRevision,
    ) -> bool {
        false
    }
}

impl IdentityVerifier for Statements {
    fn confirmed(
        &self,
        peer: &ScopedPeer,
        candidate: &[u8],
        dispute: Option<&ContactRecord>,
    ) -> bool {
        dispute.is_none() && self.introductions.contains(peer) && key(peer) == candidate
    }

    fn verify_transition(
        &self,
        change: &Transition,
        signer: &[u8],
        signature: &[u8],
    ) -> Option<Bytes> {
        self.issued.iter().find_map(|n| match &n.update {
            SignedUpdate::Rotation {
                transition,
                old_signature,
                new_signature,
            } if change == transition
                && ((signer == change.predecessor.verification_key
                    && signature == old_signature)
                    || (signer == change.successor_key && signature == new_signature)) =>
            {
                Some(n.id.clone())
            }
            _ => None,
        })
    }
}

pub(super) struct Channels {
    admitted: Vec<ScopedPeer>,
    pub issued: Mutex<Vec<(ProofDirection, SessionBinding)>>,
}

impl Channels {
    pub fn new(admitted: Vec<ScopedPeer>) -> Arc<Self> {
        Arc::new(Self {
            admitted,
            issued: Mutex::default(),
        })
    }

    pub fn policy(self: &Arc<Self>) -> SessionPolicy {
        SessionPolicy::new(self.clone()).with_admission(self.clone())
    }

    pub fn prove(&self, direction: ProofDirection, binding: &SessionBinding) -> Bytes {
        let mut tickets = self.issued.lock().expect("channel tickets");
        let ticket = Bytes::copy_from_slice(&(tickets.len() as u64).to_be_bytes());
        tickets.push((direction, binding.clone()));
        ticket
    }
}

fn permission() -> Permission {
    Permission {
        until: END,
        revoked: CancellationToken::new(),
    }
}

impl SessionVerifier for Channels {
    fn verify(
        &self,
        binding: &SessionBinding,
        direction: ProofDirection,
        proof: &[u8],
    ) -> Option<Permission> {
        let index = usize::try_from(u64::from_be_bytes(proof.try_into().ok()?)).ok()?;
        let tickets = self.issued.lock().expect("channel tickets");
        let (side, issued) = tickets.get(index)?;
        (*side == direction && issued == binding).then(permission)
    }
}

impl SessionAdmission for Channels {
    fn introduction(&self, target: &SessionTarget, client: &ClientIdentity) -> Option<Permission> {
        (client.role == ClientRole::Reader && self.admitted.contains(&target.server))
            .then(permission)
    }

    fn confirm(&self, binding: &SessionBinding, direction: ProofDirection) -> Option<Permission> {
        self.introduction(&binding.target, &binding.client)?;
        self.issued
            .lock()
            .expect("channel tickets")
            .iter()
            .any(|(side, ticket)| *side == direction && ticket == binding)
            .then(permission)
    }
}
