#[path = "contacts/sessions.rs"]
mod sessions;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use collective_runtime::{DurationNs, ManualClock};
use collective_transport::{
    Bytes, ContactBody, ContactEndpoint, ContactError, ContactLimits, ContactPurpose,
    ContactRecord, ContactRevision, ContactRoutes, ContactScope, ContactTimeNs, ContactUpdate,
    ContactVerifier, EndpointDescriptor, Freshness, LoopbackPeerTransport, PeerId,
    PeerTransportBackend, ReachabilityMode, RoutingPolicy, ScopedPeer, ServingRole, TransportKind,
    TransportRouter,
};

const LIMITS: ContactLimits = ContactLimits {
    max_endpoints: 2,
    max_bytes: 128,
    max_lifetime: DurationNs::from_nanos(50),
};

fn trusted(now: u64) -> Freshness {
    Freshness::Trusted(ContactTimeNs(now))
}

fn cedar(scope: ContactScope) -> ScopedPeer {
    ScopedPeer {
        scope,
        role: ServingRole::Server,
        peer_id: PeerId::from_static(b"cedar"),
    }
}

fn key(peer: &ScopedPeer) -> Bytes {
    Bytes::from(format!("{:?}/{:?}/{}", peer.scope, peer.role, peer.peer_id))
}

fn endpoint(kind: TransportKind, address: &'static [u8]) -> ContactEndpoint {
    ContactEndpoint {
        descriptor: EndpointDescriptor::from_static(kind, address),
        adapter_id: Some(Bytes::from([b"adapter:".as_slice(), address].concat())),
    }
}

fn contact(peer: &ScopedPeer, revision: u64, address: &'static [u8]) -> ContactBody {
    let kind = match peer.scope {
        ContactScope::PublicDirect => TransportKind::DirectTcp,
        _ => TransportKind::Tor,
    };
    ContactBody {
        purpose: ContactPurpose::Contact,
        subject: peer.clone(),
        verification_key: key(peer),
        revision,
        issued_at: ContactTimeNs(10),
        expires_at: ContactTimeNs(100),
        endpoints: vec![endpoint(kind, address)],
    }
}

// A signature is a ticket for an exact body. Multiple tickets may authenticate
// the same body; only the first ticket identifies it.
#[derive(Default)]
struct Evidence {
    signed: Mutex<Vec<ContactBody>>,
    inactive: AtomicBool,
    confirmation: Mutex<Option<(ScopedPeer, ContactRecord, ContactRevision)>>,
}

impl Evidence {
    fn sign(&self, body: &ContactBody) -> [u8; 1] {
        let mut signed = self.signed.lock().unwrap();
        let ticket = u8::try_from(signed.len()).unwrap();
        signed.push(body.clone());
        [ticket]
    }

    fn install(&self, routes: &mut ContactRoutes, body: &ContactBody, time: u64) {
        assert_eq!(
            routes.update(&body.subject, body.clone(), &self.sign(body), trusted(time)),
            Ok(ContactUpdate::Installed { invalidated: None })
        );
    }
}

impl ContactVerifier for Evidence {
    fn active_key(&self, peer: &ScopedPeer, candidate: &[u8]) -> bool {
        !self.inactive.load(Ordering::Relaxed) && candidate == key(peer)
    }

    fn adapter_matches(&self, _: &ScopedPeer, endpoint: &ContactEndpoint) -> bool {
        let expected = [b"adapter:".as_slice(), endpoint.descriptor.as_bytes()].concat();
        endpoint.adapter_id.as_deref() == Some(expected.as_slice())
    }

    fn verify_owner(&self, body: &ContactBody, signature: &[u8]) -> Option<Bytes> {
        let [ticket] = signature else { return None };
        let signed = self.signed.lock().unwrap();
        if signed.get(usize::from(*ticket))? != body {
            return None;
        }
        let id = signed.iter().position(|other| other == body)?;
        Some(Bytes::from(vec![b'b', u8::try_from(id).unwrap()]))
    }

    fn independently_confirmed(
        &self,
        peer: &ScopedPeer,
        frozen: &ContactRecord,
        replacement: &ContactRevision,
    ) -> bool {
        self.confirmation.lock().unwrap().as_ref()
            == Some(&(peer.clone(), frozen.clone(), replacement.clone()))
    }
}

fn fixture() -> (Arc<Evidence>, ContactRoutes) {
    let evidence = Arc::new(Evidence::default());
    let routes = ContactRoutes::new(
        RoutingPolicy::dual_prefer_direct(),
        LIMITS,
        evidence.clone(),
    );
    (evidence, routes)
}

#[test]
fn a_move_replaces_every_route_and_forwarding_cannot_refresh_it() {
    let (proof, mut routes) = fixture();
    let peer = cedar(ContactScope::PublicDirect);
    let mut old = contact(&peer, 7, b"old");
    old.endpoints
        .push(endpoint(TransportKind::DirectTcp, b"fallback"));
    proof.install(&mut routes, &old, 11);
    let original = routes.record(&peer).unwrap().accepted.clone();

    let moved = contact(&peer, 8, b"new");
    let signature = proof.sign(&moved);
    assert_eq!(
        routes.update(&peer, moved.clone(), &signature, trusted(30)),
        Ok(ContactUpdate::Installed {
            invalidated: Some(original)
        })
    );
    let saved = routes.record(&peer).unwrap().clone();
    assert_eq!(saved.accepted.revision, 8);
    assert_eq!(
        saved.accepted.body_id,
        proof.verify_owner(&moved, &signature).unwrap()
    );
    assert_eq!(saved.valid_until, ContactTimeNs(60));
    assert_eq!(
        routes.update(&peer, old.clone(), &proof.sign(&old), trusted(31)),
        Err(ContactError::OlderRevision)
    );
    for forwarded in [signature, proof.sign(&moved)] {
        assert_eq!(
            routes.update(&peer, moved.clone(), &forwarded, trusted(59)),
            Ok(ContactUpdate::Unchanged)
        );
    }
    let current = routes.resolve(&peer, trusted(59)).unwrap();
    assert_eq!(current.record, &saved);
    assert!(current.endpoints == moved.endpoints);
    assert_eq!(
        routes.resolve(&peer, trusted(60)).err(),
        Some(ContactError::Expired)
    );
    assert_eq!(routes.record(&peer), Some(&saved));

    let mut restarted = ContactRoutes::new(RoutingPolicy::direct_only(), LIMITS, proof);
    assert_eq!(
        restarted.update(&peer, moved.clone(), &signature, Freshness::Unavailable),
        Err(ContactError::UntrustedTime)
    );
    assert_eq!(
        restarted.update(&peer, moved.clone(), &signature, trusted(40)),
        Err(ContactError::FreshEvidenceRequired)
    );
    assert_eq!(
        restarted.update(&peer, moved, &signature, trusted(60)),
        Err(ContactError::Expired)
    );
    assert!(restarted.record(&peer).is_none());
}

#[test]
fn restoring_a_floor_requires_the_exact_signed_body_and_never_extends_the_old_cap() {
    let (proof, mut routes) = fixture();
    let peer = cedar(ContactScope::PublicDirect);
    let current = contact(&peer, 7, b"current");
    proof.install(&mut routes, &current, 11);
    let floor = routes.record(&peer).unwrap().clone();
    let mut restored = ContactRoutes::from_history(
        RoutingPolicy::direct_only(),
        ContactLimits {
            max_lifetime: DurationNs(100),
            ..LIMITS
        },
        proof.clone(),
        routes.clock(),
        [(peer.clone(), (key(&peer), floor.clone()))].into(),
    );
    assert_eq!(
        restored.resolve(&peer, trusted(12)).err(),
        Some(ContactError::FreshEvidenceRequired)
    );
    let signature = proof.sign(&current);
    let other = contact(&peer, 7, b"other");
    assert_eq!(
        restored.update(&peer, other.clone(), &signature, trusted(13)),
        Err(ContactError::InvalidSignature)
    );
    assert_eq!(
        restored.update(&peer, current.clone(), &signature, trusted(14)),
        Ok(ContactUpdate::Unchanged)
    );
    assert!(restored.resolve(&peer, trusted(14)).unwrap().endpoints == current.endpoints);
    restored.evict_addresses(&peer);
    assert_eq!(
        restored.update(&peer, current, &signature, trusted(60)),
        Err(ContactError::Expired)
    );
    assert_eq!(restored.record(&peer), Some(&floor));
    assert_eq!(
        restored.update(&peer, other.clone(), &proof.sign(&other), trusted(60)),
        Ok(ContactUpdate::Frozen {
            invalidated: floor.accepted
        })
    );
}

#[test]
fn external_conflict_and_retired_key_verification_freeze_without_restoring_routes() {
    let (proof, mut routes) = fixture();
    let peer = cedar(ContactScope::PublicTorOnly);
    let current = contact(&peer, 7, b"cedar");
    proof.install(&mut routes, &current, 11);
    let accepted = routes.record(&peer).unwrap().accepted.clone();

    assert_eq!(
        routes.record_conflict(
            &peer,
            ContactRevision {
                revision: 6,
                body_id: Bytes::from_static(b"old"),
            }
        ),
        Err(ContactError::OlderRevision)
    );
    assert_eq!(
        routes.record_conflict(
            &peer,
            ContactRevision {
                revision: 8,
                body_id: Bytes::from_static(b"future"),
            }
        ),
        Err(ContactError::InvalidBounds)
    );
    let conflict = ContactRevision {
        revision: 7,
        body_id: Bytes::from_static(b"withdrawal-body"),
    };
    assert_eq!(
        routes.record_conflict(&peer, conflict.clone()),
        Ok(ContactUpdate::Frozen {
            invalidated: accepted
        })
    );
    assert_eq!(routes.record(&peer).unwrap().conflicting, Some(conflict));
    assert_eq!(
        routes.resolve(&peer, trusted(12)).err(),
        Some(ContactError::Frozen)
    );
    assert_eq!(
        routes.record_conflict(
            &peer,
            ContactRevision {
                revision: 7,
                body_id: Bytes::from_static(b"another"),
            }
        ),
        Err(ContactError::Frozen)
    );

    proof.inactive.store(true, Ordering::Relaxed);
    let retired_contact = contact(&peer, 7, b"retired-rival");
    let signature = proof.sign(&retired_contact);
    let verified = routes
        .verify_for_conflict(&peer, &retired_contact, &signature, ContactTimeNs(12))
        .unwrap();
    assert_eq!(verified.accepted.revision, 7);
    assert_eq!(
        routes.verify_for_conflict(&peer, &retired_contact, b"bad", ContactTimeNs(12)),
        Err(ContactError::InvalidSignature)
    );
}

#[test]
fn invalid_statements_cannot_replace_or_freeze_a_good_contact() {
    let (proof, mut routes) = fixture();
    let peer = cedar(ContactScope::Private(1));
    let good = contact(&peer, 7, b"current");
    proof.install(&mut routes, &good, 20);
    let saved = routes.record(&peer).unwrap().clone();

    // Even correctly signed candidates must satisfy all the other checks.
    let mut reject = |change: fn(&mut ContactBody), reason| {
        let mut candidate = contact(&peer, 8, b"new");
        change(&mut candidate);
        let signature = proof.sign(&candidate);
        assert_eq!(
            routes.update(&peer, candidate, &signature, trusted(20)),
            Err(reason)
        );
        let current = routes.resolve(&peer, trusted(20)).unwrap();
        assert_eq!(current.record, &saved);
        assert!(current.endpoints == good.endpoints);
    };
    reject(
        |b| b.purpose = ContactPurpose::Rotation,
        ContactError::WrongPurpose,
    );
    reject(
        |b| b.purpose = ContactPurpose::Withdrawal,
        ContactError::WrongPurpose,
    );
    reject(
        |b| b.subject.scope = ContactScope::Private(2),
        ContactError::WrongSubject,
    );
    reject(
        |b| b.subject.role = ServingRole::BlindHelper,
        ContactError::WrongSubject,
    );
    reject(
        |b| b.subject.peer_id = PeerId::from_u64(2),
        ContactError::WrongSubject,
    );
    reject(
        |b| b.verification_key = Bytes::from_static(b"other"),
        ContactError::InactiveKey,
    );
    reject(|b| b.issued_at = ContactTimeNs(21), ContactError::Future);
    reject(|b| b.expires_at = ContactTimeNs(20), ContactError::Expired);
    reject(|b| b.endpoints.clear(), ContactError::InvalidBounds);
    reject(
        |b| b.endpoints[0].descriptor.bytes = Bytes::new(),
        ContactError::InvalidBounds,
    );
    reject(
        |b| b.endpoints[0].adapter_id = Some(Bytes::new()),
        ContactError::InvalidBounds,
    );
    reject(
        |b| b.endpoints[0].adapter_id = None,
        ContactError::AdapterMismatch,
    );
    reject(
        |b| b.endpoints[0].adapter_id = Some(Bytes::from_static(b"adapter:other")),
        ContactError::AdapterMismatch,
    );
    reject(
        |b| {
            b.endpoints
                .push(endpoint(TransportKind::DirectTcp, b"direct"))
        },
        ContactError::DisallowedTransport,
    );
    reject(
        |b| b.endpoints.push(b.endpoints[0].clone()),
        ContactError::DuplicateEndpoint,
    );
    reject(
        |b| {
            b.endpoints.extend([
                endpoint(TransportKind::Tor, b"a"),
                endpoint(TransportKind::Tor, b"b"),
            ])
        },
        ContactError::InvalidBounds,
    );
    reject(
        |b| b.endpoints.push(endpoint(TransportKind::Tor, &[1; 64])),
        ContactError::InvalidBounds,
    );

    let substituted = contact(&peer, 7, b"unsigned");
    assert_eq!(
        routes.update(&peer, substituted, &proof.sign(&good), trusted(20)),
        Err(ContactError::InvalidSignature)
    );
    assert_eq!(routes.record(&peer), Some(&saved));
    proof.inactive.store(true, Ordering::Relaxed);
    let next = contact(&peer, 9, b"retired");
    assert_eq!(
        routes.update(&peer, next.clone(), &proof.sign(&next), trusted(20)),
        Err(ContactError::InactiveKey)
    );
    assert_eq!(
        routes.resolve(&peer, trusted(20)).err(),
        Some(ContactError::InactiveKey)
    );
    assert_eq!(routes.record(&peer), Some(&saved));
}

#[test]
fn either_delivery_order_freezes_both_bodies_until_independently_confirmed() {
    let peer = cedar(ContactScope::PublicTorOnly);
    let left = contact(&peer, 7, b"cedar");
    let mut right = left.clone();
    // A change to signed expiry is a different body even under the same cap.
    right.expires_at = ContactTimeNs(99);
    for (first, second) in [(&left, &right), (&right, &left)] {
        let (proof, mut routes) = fixture();
        proof.install(&mut routes, first, 11);
        let accepted = routes.record(&peer).unwrap().accepted.clone();
        let other = proof.sign(second);
        assert_eq!(
            routes.update(&peer, second.clone(), &other, trusted(12)),
            Ok(ContactUpdate::Frozen {
                invalidated: accepted.clone()
            })
        );
        let frozen = routes.record(&peer).unwrap().clone();
        assert_eq!(frozen.accepted, accepted);
        assert_eq!(
            frozen.conflicting.as_ref().unwrap().body_id,
            proof.verify_owner(second, &other).unwrap()
        );
        let newer = contact(&peer, 8, b"new");
        for replay in [first, second, &newer] {
            assert_eq!(
                routes.update(&peer, replay.clone(), &proof.sign(replay), trusted(13)),
                Err(ContactError::Frozen)
            );
            assert_eq!(
                routes.resolve(&peer, trusted(13)).err(),
                Some(ContactError::Frozen)
            );
            assert_eq!(routes.record(&peer), Some(&frozen));
        }
        let signature = proof.sign(&newer);
        let confirmed = ContactRevision {
            revision: 8,
            body_id: proof.verify_owner(&newer, &signature).unwrap(),
        };
        *proof.confirmation.lock().unwrap() = Some((peer.clone(), frozen, confirmed.clone()));
        let different = contact(&peer, 8, b"other");
        assert_eq!(
            routes.update(
                &peer,
                different.clone(),
                &proof.sign(&different),
                trusted(14)
            ),
            Err(ContactError::Frozen)
        );
        assert_eq!(
            routes.update(&peer, newer, &signature, trusted(14)),
            Ok(ContactUpdate::Installed {
                invalidated: Some(accepted)
            })
        );
        assert_eq!(
            routes.resolve(&peer, trusted(14)).unwrap().record.accepted,
            confirmed
        );
    }
}

#[test]
fn clock_loss_and_rollback_suspend_every_route_until_fresh_owner_evidence() {
    let direct = cedar(ContactScope::PublicDirect);
    let private = cedar(ContactScope::Private(1));
    for interruption in [Freshness::Unavailable, trusted(19)] {
        let (proof, mut routes) = fixture();
        let old = contact(&direct, 7, b"old");
        proof.install(&mut routes, &old, 20);
        proof.install(&mut routes, &contact(&private, 3, b"private"), 20);
        let mut next = contact(&direct, 8, b"new");
        let signature = proof.sign(&next);
        assert_eq!(
            routes.update(&direct, next.clone(), &signature, interruption),
            Err(ContactError::UntrustedTime)
        );
        assert_eq!(
            routes.resolve(&private, trusted(20)).err(),
            Some(ContactError::UntrustedTime)
        );
        assert_eq!(
            routes.resolve(&direct, trusted(25)).err(),
            Some(ContactError::FreshEvidenceRequired)
        );
        assert_eq!(
            routes.update(&direct, old.clone(), &proof.sign(&old), trusted(25)),
            Ok(ContactUpdate::Unchanged)
        );
        assert_eq!(
            routes.update(&direct, next.clone(), &signature, trusted(25)),
            Err(ContactError::FreshEvidenceRequired)
        );
        assert_eq!(
            routes.resolve(&direct, trusted(25)).err(),
            Some(ContactError::FreshEvidenceRequired)
        );
        let old_revision = routes.record(&direct).unwrap().accepted.clone();
        next.issued_at = ContactTimeNs(25);
        assert_eq!(
            routes.update(&direct, next.clone(), &proof.sign(&next), trusted(26)),
            Ok(ContactUpdate::Installed {
                invalidated: Some(old_revision)
            })
        );
        assert!(routes.resolve(&direct, trusted(26)).unwrap().endpoints == next.endpoints);
        assert_eq!(
            routes.resolve(&private, trusted(26)).err(),
            Some(ContactError::FreshEvidenceRequired)
        );
    }
}

#[test]
fn expiry_keeps_the_revision_floor_and_neither_time_nor_revisions_wrap() {
    let (proof, mut routes) = fixture();
    let peer = cedar(ContactScope::PublicDirect);
    let mut old = contact(&peer, 7, b"old");
    old.expires_at = ContactTimeNs(12);
    proof.install(&mut routes, &old, 10);
    assert_eq!(
        routes.resolve(&peer, trusted(12)).err(),
        Some(ContactError::Expired)
    );
    let mut latest = contact(&peer, u64::MAX, b"last");
    latest.issued_at = ContactTimeNs(u64::MAX - 2);
    latest.expires_at = ContactTimeNs(u64::MAX);
    let now = trusted(u64::MAX - 1);
    let mut stale = latest.clone();
    stale.revision = 6;
    assert_eq!(
        routes.update(&peer, stale.clone(), &proof.sign(&stale), now),
        Err(ContactError::OlderRevision)
    );
    assert!(matches!(
        routes.update(&peer, latest.clone(), &proof.sign(&latest), now),
        Ok(ContactUpdate::Installed {
            invalidated: Some(_)
        })
    ));
    stale.revision = 0;
    assert_eq!(
        routes.update(&peer, stale.clone(), &proof.sign(&stale), now),
        Err(ContactError::OlderRevision)
    );
    assert_eq!(
        routes.resolve(&peer, now).unwrap().record.valid_until,
        ContactTimeNs(u64::MAX)
    );
    assert_eq!(
        routes.resolve(&peer, trusted(u64::MAX)).err(),
        Some(ContactError::Expired)
    );
}

#[test]
fn scoped_routes_never_fall_back_to_another_pool_role_or_configured_peer() {
    let (proof, mut routes) = fixture();
    let clock = Arc::new(ManualClock::new());
    let router = TransportRouter::new(
        RoutingPolicy::dual_prefer_direct(),
        ReachabilityMode::TorEnabled,
        clock.clone(),
    );
    let direct = cedar(ContactScope::PublicDirect);
    let tor = cedar(ContactScope::PublicTorOnly);
    let private = cedar(ContactScope::Private(1));
    let helper = ScopedPeer {
        role: ServingRole::BlindHelper,
        ..private.clone()
    };
    let configured = EndpointDescriptor::from_static(TransportKind::DirectTcp, b"configured");
    router.set_peer_endpoints(direct.peer_id.clone(), vec![configured.clone()]);
    let backend = |kind| {
        Arc::new(PeerTransportBackend::new(
            kind,
            LoopbackPeerTransport::new(clock.clone()).with_transport_kind(kind),
        ))
    };
    router
        .register_backend(backend(TransportKind::DirectTcp))
        .unwrap();
    let contacts = [
        contact(&direct, 7, b"direct"),
        contact(&tor, 7, b"tor"),
        contact(&private, 7, b"private"),
        contact(&helper, 7, b"helper"),
    ];
    for body in &contacts {
        proof.install(&mut routes, body, 20);
    }
    let now = trusted(20);
    assert_eq!(
        router.resolve_contact(&mut routes, &tor, now).err(),
        Some(ContactError::NoBackend)
    );
    router
        .register_backend(backend(TransportKind::Tor))
        .unwrap();
    let _ = clock.advance(DurationNs::from_hours(1));
    for body in &contacts {
        let selected = router
            .resolve_contact(&mut routes, &body.subject, now)
            .unwrap();
        assert!(selected.endpoints == body.endpoints);
    }
    let unknown = cedar(ContactScope::Private(2));
    assert_eq!(
        router.resolve_contact(&mut routes, &unknown, now).err(),
        Some(ContactError::UnknownPeer)
    );
    let mut only_tor = ContactRoutes::new(RoutingPolicy::tor_only(), LIMITS, proof.clone());
    assert_eq!(
        only_tor.update(&direct, contacts[0].clone(), &proof.sign(&contacts[0]), now),
        Err(ContactError::DisallowedTransport)
    );
    let locked = TransportRouter::tor_only(clock);
    assert_eq!(
        locked.resolve_contact(&mut routes, &direct, now).err(),
        Some(ContactError::DisallowedTransport)
    );
    let public_helper = ScopedPeer {
        role: ServingRole::BlindHelper,
        ..tor.clone()
    };
    let invalid = contact(&public_helper, 1, b"out-of-scope");
    assert_eq!(
        routes.update(&public_helper, invalid.clone(), &proof.sign(&invalid), now),
        Err(ContactError::WrongSubject)
    );
    assert_eq!(router.resolve_endpoints(&direct.peer_id), vec![configured]);
    router.remove_peer(&direct.peer_id);
    assert!(router.resolve_endpoints(&direct.peer_id).is_empty());
    assert!(router.resolve_contact(&mut routes, &direct, now).is_ok());
}
