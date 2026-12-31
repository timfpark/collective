//! ADR 0021 restart tests. The independent witness and the test signers
//! survive a crash; the host, routes, sessions and serving consent do not.

use std::cell::Cell;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Waker};

use collective_host::contact::history::{
    CONTACT_HISTORY, ContactHistory, Decision, HistoryError, HistoryLimits, IdentityVerifier,
    KeyLoss, KeyStatus, Owner, Recovery, Route, SessionEvidence, SignedUpdate, Transition,
};
use collective_host::{Host, HostConfig, PublishError};
use collective_runtime::DurationNs;
use collective_storage::{LocalStore, LocalStoreError, MemoryLocalStore};
use collective_transport::{
    BoxChunkStream, Bytes, ContactBody, ContactEndpoint, ContactError, ContactLimits,
    ContactPurpose, ContactRecord, ContactRevision, ContactScope, ContactTimeNs, ContactUpdate,
    ContactVerifier, EndpointDescriptor, Freshness, PeerId, ScopedPeer, ServingRole,
    TransportError, TransportKind,
};

use crate::harness::{ControllableStore, TestNet, block_on_ready};

const LIMITS: HistoryLimits = HistoryLimits {
    contact: ContactLimits {
        max_endpoints: 2,
        max_bytes: 512,
        max_lifetime: DurationNs(50),
    },
    max_keys: 10,
};

fn time(t: u64) -> Freshness {
    Freshness::Trusted(ContactTimeNs(t))
}

fn peer(n: u64) -> ScopedPeer {
    ScopedPeer {
        scope: ContactScope::Private(5),
        role: ServingRole::Server,
        peer_id: PeerId::from_u64(n),
    }
}

fn key(peer: &ScopedPeer) -> Bytes {
    Bytes::from(format!("{:?}/{:?}/{}", peer.scope, peer.role, peer.peer_id))
}

fn body(peer: &ScopedPeer, revision: u64, issued: u64, purpose: ContactPurpose) -> ContactBody {
    ContactBody {
        purpose,
        subject: peer.clone(),
        verification_key: key(peer),
        revision,
        issued_at: ContactTimeNs(issued),
        expires_at: ContactTimeNs(issued + 200),
        endpoints: vec![],
    }
}

#[derive(Clone, PartialEq, Eq)]
enum Document {
    Statement(ContactBody),
    Rotation(Transition),
}

#[derive(Default)]
struct Evidence {
    documents: Mutex<Vec<Document>>,
    introduction: Mutex<Option<(ScopedPeer, Option<ContactRecord>)>>,
    replacement: Mutex<Option<(ScopedPeer, ContactRecord, ContactRevision)>>,
    retired: Mutex<Option<ScopedPeer>>,
}

impl Evidence {
    // A ticket binds one signer to an exact registered document. The
    // document index alone is the body ID for either signature.
    fn sign(&self, doc: Document, signer: &[u8]) -> Bytes {
        let mut docs = self.documents.lock().unwrap();
        let index = docs.iter().position(|d| *d == doc).unwrap_or_else(|| {
            docs.push(doc);
            docs.len() - 1
        });
        Bytes::from([&[u8::try_from(index).unwrap()][..], signer].concat())
    }

    fn verify(&self, doc: Document, signer: &[u8], ticket: &[u8]) -> Option<Bytes> {
        let (&id, signed_by) = ticket.split_first()?;
        (signed_by == signer && self.documents.lock().unwrap().get(usize::from(id)) == Some(&doc))
            .then(|| Bytes::from(vec![id]))
    }

    fn signed(&self, body: ContactBody) -> SignedUpdate {
        let signature = self.sign(Document::Statement(body.clone()), &body.verification_key);
        SignedUpdate::Owner { body, signature }
    }

    fn contact(
        &self,
        peer: &ScopedPeer,
        rev: u64,
        at: u64,
        address: &'static [u8],
    ) -> SignedUpdate {
        let mut body = body(peer, rev, at, ContactPurpose::Contact);
        let kind = match peer.scope {
            ContactScope::PublicDirect => TransportKind::DirectTcp,
            _ => TransportKind::Tor,
        };
        body.endpoints.push(ContactEndpoint {
            descriptor: EndpointDescriptor::from_static(kind, address),
            adapter_id: None,
        });
        self.signed(body)
    }

    fn rotate(&self, old: &ScopedPeer, new: &ScopedPeer, rev: u64, at: u64) -> SignedUpdate {
        let transition = Transition {
            predecessor: body(old, rev, at, ContactPurpose::Rotation),
            successor: new.clone(),
            successor_key: key(new),
        };
        let doc = Document::Rotation(transition.clone());
        SignedUpdate::Rotation {
            old_signature: self.sign(doc.clone(), &key(old)),
            new_signature: self.sign(doc, &key(new)),
            transition,
        }
    }

    async fn open<'a>(
        self: &Arc<Self>,
        host: &'a Host,
        peer: &ScopedPeer,
        witness: &'a mut Recovery,
    ) -> ContactHistory<'a> {
        host.contact_history(peer.scope, peer.role, LIMITS, self.clone(), witness)
            .await
            .unwrap()
    }

    async fn introduce(
        &self,
        book: &mut ContactHistory<'_>,
        peer: &ScopedPeer,
        owner: Owner,
        at: u64,
    ) {
        *self.introduction.lock().unwrap() = Some((peer.clone(), None));
        book.introduce(peer, key(peer), owner, time(at))
            .await
            .unwrap();
    }

    async fn start(&self, book: &mut ContactHistory<'_>, peer: &ScopedPeer, at: u64) -> Route {
        self.introduce(book, peer, Owner::Remote, at).await;
        book.receive(peer, &self.contact(peer, 7, at, b"old-address"), time(at))
            .await
            .unwrap();
        book.resolve(peer, time(at)).await.unwrap()
    }
}

impl ContactVerifier for Evidence {
    fn active_key(&self, peer: &ScopedPeer, candidate: &[u8]) -> bool {
        candidate == key(peer) && self.retired.lock().unwrap().as_ref() != Some(peer)
    }

    fn adapter_matches(&self, _: &ScopedPeer, endpoint: &ContactEndpoint) -> bool {
        endpoint.adapter_id.is_none()
    }

    fn verify_owner(&self, body: &ContactBody, signature: &[u8]) -> Option<Bytes> {
        self.verify(
            Document::Statement(body.clone()),
            &body.verification_key,
            signature,
        )
    }

    fn independently_confirmed(
        &self,
        peer: &ScopedPeer,
        frozen: &ContactRecord,
        replacement: &ContactRevision,
    ) -> bool {
        self.replacement.lock().unwrap().as_ref()
            == Some(&(peer.clone(), frozen.clone(), replacement.clone()))
    }
}

impl IdentityVerifier for Evidence {
    fn confirmed(
        &self,
        peer: &ScopedPeer,
        candidate: &[u8],
        dispute: Option<&ContactRecord>,
    ) -> bool {
        candidate == key(peer)
            && self.introduction.lock().unwrap().take() == Some((peer.clone(), dispute.cloned()))
    }

    fn verify_transition(
        &self,
        change: &Transition,
        signer: &[u8],
        signature: &[u8],
    ) -> Option<Bytes> {
        self.verify(Document::Rotation(change.clone()), signer, signature)
    }
}

struct Session<'a> {
    live: &'a Route,
    grant: &'a Route,
}

impl<'a> Session<'a> {
    fn new(route: &'a Route) -> Self {
        Self {
            live: route,
            grant: route,
        }
    }
}

impl SessionEvidence for Session<'_> {
    fn verified(&self, route: &Route) -> bool {
        std::ptr::eq(self.live, route)
    }

    fn admitted(&self, route: &Route) -> bool {
        std::ptr::eq(self.grant, route)
    }
}

fn host(net: &TestNet, store: &Arc<impl LocalStore + 'static>) -> Host {
    net.host(HostConfig::new(PeerId::from_u64(99)), 100, store.clone())
}

async fn row(store: &MemoryLocalStore) -> (Arc<[u8]>, Arc<[u8]>) {
    let keys = store.list_metadata_keys(&CONTACT_HISTORY).await.unwrap();
    assert_eq!(keys.len(), 1);
    let key = &keys[0];
    assert!(
        store
            .is_metadata_durable(&CONTACT_HISTORY, key)
            .await
            .unwrap()
    );
    (
        key.clone(),
        store
            .get_metadata(&CONTACT_HISTORY, key)
            .await
            .unwrap()
            .unwrap(),
    )
}

#[test]
fn an_evicted_move_and_its_conflict_survive_without_addresses_or_session_rights() {
    block_on_ready(async {
        let net = TestNet::new();
        let store = Arc::new(MemoryLocalStore::unlimited());
        let proof = Arc::new(Evidence::default());
        let cedar = peer(1);
        let mut witness = Recovery::New;
        let first = host(&net, &store);
        let mut book = proof.open(&first, &cedar, &mut witness).await;
        let old = proof.start(&mut book, &cedar, 10).await;
        book.record_service(&old, &Session::new(&old), time(12))
            .await
            .unwrap();
        let moved = proof.contact(&cedar, 8, 20, b"new-address");
        assert_eq!(
            book.receive(&cedar, &moved, time(21)).await,
            Ok(Decision::Contact(ContactUpdate::Installed {
                invalidated: Some(old.revision.clone())
            }))
        );
        assert!(old.cancellation().is_cancelled());
        let current = book.resolve(&cedar, time(22)).await.unwrap();
        assert_eq!(current.endpoints[0].descriptor.as_bytes(), b"new-address");
        assert_eq!(
            book.identity(&cedar).unwrap().last_service,
            Some(ContactTimeNs(12))
        );
        let (_, bytes) = row(&store).await;
        assert!(!bytes.windows(b"address".len()).any(|w| w == b"address"));
        book.evict(&cedar).unwrap();
        assert!(current.cancellation().is_cancelled());
        assert_eq!(
            book.resolve(&cedar, time(22)).await.err(),
            Some(ContactError::FreshEvidenceRequired.into())
        );
        drop(book);
        store.simulate_crash();

        let second = host(&net, &store);
        let mut book = proof.open(&second, &cedar, &mut witness).await;
        let accepted = &book
            .identity(&cedar)
            .unwrap()
            .record
            .as_ref()
            .unwrap()
            .accepted;
        assert_eq!(accepted, &current.revision);
        assert_eq!(
            book.resolve(&cedar, time(23)).await.err(),
            Some(ContactError::FreshEvidenceRequired.into())
        );
        let delayed = proof.contact(&cedar, 7, 10, b"old-address");
        assert_eq!(
            book.receive(&cedar, &delayed, time(23)).await,
            Err(ContactError::OlderRevision.into())
        );
        assert_eq!(
            book.receive(&cedar, &moved, time(23)).await,
            Ok(Decision::Contact(ContactUpdate::Unchanged))
        );
        let restored = book.resolve(&cedar, time(24)).await.unwrap();
        assert_eq!(restored.valid_until, ContactTimeNs(70));
        assert_eq!(
            book.record_service(&current, &Session::new(&current), time(24))
                .await,
            Err(HistoryError::SessionRequired)
        );
        let rival = proof.contact(&cedar, 8, 20, b"third-address");
        assert_eq!(
            book.receive(&cedar, &rival, time(25)).await,
            Ok(Decision::Contact(ContactUpdate::Frozen {
                invalidated: current.revision
            }))
        );
        assert!(restored.cancellation().is_cancelled());
        let conflict = book.identity(&cedar).unwrap().record.clone().unwrap();
        assert_ne!(
            conflict.conflicting.as_ref().unwrap().body_id,
            conflict.accepted.body_id
        );
        drop(book);
        store.simulate_crash();

        let third = host(&net, &store);
        let mut book = proof.open(&third, &cedar, &mut witness).await;
        assert_eq!(
            book.identity(&cedar).unwrap().record.as_ref(),
            Some(&conflict)
        );
        let newer = proof.contact(&cedar, 9, 26, b"confirmed");
        for candidate in [&moved, &rival, &newer] {
            assert_eq!(
                book.receive(&cedar, candidate, time(26)).await,
                Err(ContactError::Frozen.into())
            );
        }
        assert_eq!(
            book.resolve(&cedar, time(26)).await.err(),
            Some(ContactError::Frozen.into())
        );
        let SignedUpdate::Owner { body, signature } = &newer else {
            unreachable!()
        };
        let revision = ContactRevision {
            revision: 9,
            body_id: proof.verify_owner(body, signature).unwrap(),
        };
        *proof.replacement.lock().unwrap() = Some((cedar.clone(), conflict, revision.clone()));
        book.receive(&cedar, &newer, time(27)).await.unwrap();
        let active = book.resolve(&cedar, time(27)).await.unwrap();
        assert_eq!(active.revision, revision);
        *proof.retired.lock().unwrap() = Some(cedar.clone());
        assert_eq!(
            book.resolve(&cedar, time(28)).await.err(),
            Some(ContactError::InactiveKey.into())
        );
        assert!(active.cancellation().is_cancelled());
    });
}

#[test]
fn expiry_and_timeout_do_not_retire_but_clock_loss_requires_new_evidence_even_after_restart() {
    block_on_ready(async {
        let net = TestNet::new();
        let store = Arc::new(MemoryLocalStore::unlimited());
        let proof = Arc::new(Evidence::default());
        let mut witness = Recovery::New;
        let cedar = peer(1);
        let first = host(&net, &store);
        let mut book = proof.open(&first, &cedar, &mut witness).await;
        let route = proof.start(&mut book, &cedar, 10).await;
        assert_eq!(
            book.resolve(&cedar, time(60)).await.err(),
            Some(ContactError::Expired.into())
        );
        assert!(route.cancellation().is_cancelled());
        book.evict(&cedar).unwrap();
        let next = proof.contact(&cedar, 8, 61, b"back");
        book.receive(&cedar, &next, time(61)).await.unwrap();
        let lease = book.resolve(&cedar, time(62)).await.unwrap().cancellation();
        assert_eq!(
            book.observe_time(Freshness::Unavailable).await,
            Err(ContactError::UntrustedTime.into())
        );
        assert!(lease.is_cancelled());
        drop(book);
        store.simulate_crash();

        let second = host(&net, &store);
        let mut book = proof.open(&second, &cedar, &mut witness).await;
        for t in [61, 62] {
            assert_eq!(
                book.receive(&cedar, &next, time(t)).await,
                Err(ContactError::UntrustedTime.into())
            );
        }
        book.observe_time(time(70)).await.unwrap();
        drop(book);
        store.simulate_crash();
        let third = host(&net, &store);
        let mut book = proof.open(&third, &cedar, &mut witness).await;
        let before_recovery = proof.contact(&cedar, 9, 69, b"early");
        for old in [&next, &before_recovery] {
            assert_eq!(
                book.receive(&cedar, old, time(71)).await,
                Err(ContactError::FreshEvidenceRequired.into())
            );
        }
        let fresh = proof.contact(&cedar, u64::MAX, 70, b"fresh");
        book.receive(&cedar, &fresh, time(71)).await.unwrap();
        let wrapped = proof.rotate(&cedar, &peer(2), 0, 71);
        assert_eq!(
            book.receive(&cedar, &wrapped, time(71)).await,
            Err(HistoryError::ConfirmationRequired)
        );
        let live = book.resolve(&cedar, time(71)).await.unwrap();
        assert_eq!(
            book.resolve(&cedar, time(70)).await.err(),
            Some(ContactError::UntrustedTime.into())
        );
        assert!(live.cancellation().is_cancelled());
    });
}

#[test]
fn only_one_dual_signed_next_step_can_move_a_lineage_and_never_its_grants() {
    block_on_ready(async {
        let net = TestNet::new();
        let (first, store, edition) = net.publish_sample_public(PeerId::from_u64(99), 100, false);
        let root = edition.published.root_ref.cid();
        let original = store.get_object(root).await.unwrap();
        let objects = store.list_object_cids().await.unwrap();
        let proof = Arc::new(Evidence::default());
        let (old, successor) = (peer(1), peer(2));
        let other_pool = ScopedPeer {
            scope: ContactScope::Private(6),
            ..old.clone()
        };
        let other_role = ScopedPeer {
            role: ServingRole::BlindHelper,
            ..old.clone()
        };
        let (mut witness, mut pool, mut role) = (Recovery::New, Recovery::New, Recovery::New);
        let mut book = proof.open(&first, &old, &mut witness).await;
        let mut other = proof.open(&first, &other_pool, &mut pool).await;
        let mut helper = proof.open(&first, &other_role, &mut role).await;
        let unaffected = proof.start(&mut other, &other_pool, 75).await;
        let helping = proof.start(&mut helper, &other_role, 75).await;
        let route = proof.start(&mut book, &old, 75).await;
        book.record_service(&route, &Session::new(&route), time(76))
            .await
            .unwrap();
        for target in [&old, &other_pool, &other_role] {
            let invalid = proof.rotate(&old, target, 8, 80);
            assert_eq!(
                book.receive(&old, &invalid, time(80)).await,
                Err(ContactError::WrongSubject.into())
            );
        }
        for candidate in [
            proof.rotate(&old, &successor, 9, 80),
            proof.rotate(&old, &successor, 8, 30),
            proof.rotate(&peer(3), &successor, 1, 80),
        ] {
            let SignedUpdate::Rotation { transition, .. } = &candidate else {
                unreachable!()
            };
            assert_eq!(
                book.receive(&transition.predecessor.subject, &candidate, time(80))
                    .await,
                Err(HistoryError::ConfirmationRequired)
            );
        }
        let mut wrong_old = proof.rotate(&old, &successor, 8, 80);
        let mut wrong_new = proof.rotate(&old, &successor, 8, 80);
        let SignedUpdate::Rotation {
            old_signature,
            new_signature,
            ..
        } = proof.rotate(&old, &successor, 8, 81)
        else {
            unreachable!()
        };
        if let SignedUpdate::Rotation {
            old_signature: sig, ..
        } = &mut wrong_old
        {
            *sig = old_signature;
        }
        if let SignedUpdate::Rotation {
            new_signature: sig, ..
        } = &mut wrong_new
        {
            *sig = new_signature;
        }
        for spliced in [wrong_old, wrong_new] {
            assert_eq!(
                book.receive(&old, &spliced, time(81)).await,
                Err(ContactError::InvalidSignature.into())
            );
        }
        assert!(!route.cancellation().is_cancelled());
        let mut stream =
            route
                .session_route()
                .validity()
                .clone()
                .guard_stream(BoxChunkStream::from_chunks([Ok(Bytes::from_static(
                    b"pending",
                ))]));
        let rotation = proof.rotate(&old, &successor, 8, 82);
        assert_eq!(
            book.receive(&old, &rotation, time(82)).await,
            Ok(Decision::Rotated)
        );
        assert!(route.cancellation().is_cancelled());
        assert_eq!(
            stream.next_chunk().await,
            Some(Err(TransportError::Cancelled))
        );
        assert!(unaffected.session_route().is_current());
        assert!(helping.session_route().is_current());
        assert_eq!(book.identity(&old).unwrap().last_service, None);
        assert_eq!(
            book.identity(&successor).unwrap().last_service,
            Some(ContactTimeNs(76))
        );
        assert_eq!(
            book.resolve(&successor, time(83)).await.err(),
            Some(ContactError::FreshEvidenceRequired.into())
        );
        assert!(!unaffected.cancellation().is_cancelled());
        assert!(!helping.cancellation().is_cancelled());
        assert!(helper.resolve(&other_role, time(83)).await.is_ok());
        assert!(other.resolve(&other_pool, time(83)).await.is_ok());
        drop((book, other, helper));
        store.simulate_crash();

        let second = host(&net, &store);
        assert!(second.track_root(root.clone()));
        for (peer, checkpoint) in [(&other_role, &mut role), (&other_pool, &mut pool)] {
            let unchanged = proof.open(&second, peer, checkpoint).await;
            assert_eq!(unchanged.identity(peer).unwrap().status, KeyStatus::Active);
        }
        let mut book = proof.open(&second, &old, &mut witness).await;
        let previous = book.identity(&old).unwrap();
        assert_eq!(previous.record.as_ref().unwrap().accepted.revision, 8);
        assert_eq!(
            previous.status,
            KeyStatus::Rotated {
                successor: successor.peer_id.clone(),
                competing: None
            }
        );
        assert_eq!(book.identity(&successor).unwrap().lineage, old.peer_id);
        assert_eq!(
            book.identity(&successor).unwrap().last_service,
            Some(ContactTimeNs(76))
        );
        assert_eq!(
            book.receive(&old, &rotation, time(84)).await,
            Err(HistoryError::Retired)
        );
        assert_eq!(
            book.receive(&old, &proof.contact(&old, 99, 84, b"back"), time(84))
                .await,
            Err(HistoryError::Retired)
        );
        let stale = proof.contact(&successor, 1, 81, b"old-address");
        assert_eq!(
            book.receive(&successor, &stale, time(84)).await,
            Err(ContactError::FreshEvidenceRequired.into())
        );
        let fresh = proof.contact(&successor, 1, 85, b"old-address");
        book.receive(&successor, &fresh, time(85)).await.unwrap();
        let new = book.resolve(&successor, time(85)).await.unwrap();
        assert_eq!(
            book.record_service(&new, &Session::new(&route), time(86))
                .await,
            Err(HistoryError::SessionRequired)
        );
        let old_grant = Session {
            live: &new,
            grant: &route,
        };
        assert_eq!(
            book.record_service(&new, &old_grant, time(86)).await,
            Err(HistoryError::AdmissionRequired)
        );
        assert_eq!(
            book.identity(&successor).unwrap().last_service,
            Some(ContactTimeNs(76))
        );
        book.record_service(&new, &Session::new(&new), time(86))
            .await
            .unwrap();

        let alias = peer(3);
        let alias_route = proof.start(&mut book, &alias, 87).await;
        assert_eq!(book.identity(&alias).unwrap().last_service, None);
        assert_eq!(book.identity(&alias).unwrap().lineage, alias.peer_id);
        assert!(alias_route.endpoints == new.endpoints);
        book.record_service(&alias_route, &Session::new(&alias_route), time(88))
            .await
            .unwrap();
        let report = second.reconcile_once().await.unwrap();
        assert_eq!(&report.roots[0].root_cid, root);
        assert_eq!(report.roots[0].peer_complete_copies, 0);
        assert_eq!(report.roots[0].total_complete_copies, 1);
        assert!(second.known_peers().is_empty());
        assert_eq!(store.list_object_cids().await.unwrap(), objects);
        assert_eq!(store.get_object(root).await.unwrap(), original);
        assert!(store.is_pinned(root).await.unwrap());
        assert!(net.transport.recorded_calls().is_empty());
    });
}

#[test]
fn a_late_competing_successor_freezes_the_live_tip_until_independent_confirmation() {
    block_on_ready(async {
        let net = TestNet::new();
        let store = Arc::new(MemoryLocalStore::unlimited());
        let proof = Arc::new(Evidence::default());
        let mut witness = Recovery::New;
        let (a, b, c, d) = (peer(1), peer(2), peer(3), peer(4));
        let first = host(&net, &store);
        let mut book = proof.open(&first, &a, &mut witness).await;
        proof.start(&mut book, &a, 10).await;
        book.receive(&a, &proof.rotate(&a, &b, 8, 11), time(11))
            .await
            .unwrap();
        book.receive(&b, &proof.contact(&b, 1, 12, b"b"), time(12))
            .await
            .unwrap();
        book.receive(&b, &proof.rotate(&b, &c, 2, 13), time(13))
            .await
            .unwrap();
        let contact = proof.contact(&c, 1, 14, b"c");
        book.receive(&c, &contact, time(14)).await.unwrap();
        drop(book);
        store.simulate_crash();

        let second = host(&net, &store);
        let mut book = proof.open(&second, &a, &mut witness).await;
        book.receive(&c, &contact, time(15)).await.unwrap();
        let tip = book.resolve(&c, time(15)).await.unwrap();
        book.record_service(&tip, &Session::new(&tip), time(15))
            .await
            .unwrap();
        *proof.retired.lock().unwrap() = Some(a.clone());
        let competing = proof.rotate(&a, &d, 8, 11);
        assert_eq!(
            book.receive(&a, &competing, time(16)).await,
            Err(HistoryError::ConfirmationRequired)
        );
        assert!(tip.cancellation().is_cancelled());
        let dispute = book.identity(&a).unwrap().record.clone().unwrap();
        assert!(dispute.conflicting.is_some());
        drop(book);
        store.simulate_crash();

        let third = host(&net, &store);
        let mut book = proof.open(&third, &a, &mut witness).await;
        assert_eq!(book.identity(&a).unwrap().record.as_ref(), Some(&dispute));
        assert_eq!(
            book.identity(&a).unwrap().status,
            KeyStatus::Rotated {
                successor: b.peer_id.clone(),
                competing: Some(d.peer_id.clone()),
            }
        );
        assert_eq!(book.identity(&c).unwrap().last_service, None);
        for target in [&c, &d] {
            let next = proof.contact(target, 2, 17, b"candidate");
            assert_eq!(
                book.receive(target, &next, time(17)).await,
                Err(HistoryError::ConfirmationRequired)
            );
            assert_eq!(
                book.introduce(target, key(target), Owner::Remote, time(17))
                    .await,
                Err(HistoryError::ConfirmationRequired)
            );
        }
        *proof.introduction.lock().unwrap() = Some((c.clone(), Some(dispute)));
        book.introduce(&c, key(&c), Owner::Remote, time(18))
            .await
            .unwrap();
        assert_eq!(book.identity(&c).unwrap().lineage, c.peer_id);
        assert_eq!(
            book.receive(&c, &contact, time(18)).await,
            Err(ContactError::FreshEvidenceRequired.into())
        );
        book.receive(&c, &proof.contact(&c, 2, 19, b"new"), time(19))
            .await
            .unwrap();
        assert!(book.resolve(&c, time(19)).await.is_ok());
        assert_eq!(
            book.resolve(&a, time(19)).await.err(),
            Some(HistoryError::Retired)
        );
    });
}

#[test]
fn retirement_survives_eviction_replay_and_a_replacement_at_the_same_address() {
    block_on_ready(async {
        for loss in [
            Some(KeyLoss::Lost),
            Some(KeyLoss::SuspectedCompromise),
            Some(KeyLoss::StaleBackup),
            None,
        ] {
            let net = TestNet::new();
            let store = Arc::new(MemoryLocalStore::unlimited());
            let proof = Arc::new(Evidence::default());
            let mut witness = Recovery::New;
            let (old, new) = (peer(1), peer(2));
            let first = host(&net, &store);
            let mut book = proof.open(&first, &old, &mut witness).await;
            let route = proof.start(&mut book, &old, 10).await;
            book.record_service(&route, &Session::new(&route), time(11))
                .await
                .unwrap();
            let withdrawal = proof.signed(body(&old, 8, 12, ContactPurpose::Withdrawal));
            let status = if let Some(reason) = loss {
                book.retire(&old, reason).await.unwrap();
                KeyStatus::Retired(reason)
            } else {
                let mut forged = proof.contact(&old, 8, 12, b"not-withdrawn");
                if let SignedUpdate::Owner { body, .. } = &mut forged {
                    body.purpose = ContactPurpose::Withdrawal;
                    body.endpoints.clear();
                }
                assert_eq!(
                    book.receive(&old, &forged, time(12)).await,
                    Err(ContactError::InvalidSignature.into())
                );
                assert!(!route.cancellation().is_cancelled());
                assert_eq!(
                    book.receive(&old, &withdrawal, time(12)).await,
                    Ok(Decision::Withdrawn)
                );
                KeyStatus::Withdrawn
            };
            assert!(route.cancellation().is_cancelled());
            book.evict(&old).unwrap();
            drop(book);
            store.simulate_crash();

            let second = host(&net, &store);
            let mut book = proof.open(&second, &old, &mut witness).await;
            assert_eq!(book.identity(&old).unwrap().status, status);
            for message in [
                proof.contact(&old, 7, 10, b"old-address"),
                proof.contact(&old, u64::MAX, 13, b"late"),
                proof.rotate(&old, &new, 8, 12),
                withdrawal,
            ] {
                assert_eq!(
                    book.receive(&old, &message, time(13)).await,
                    Err(HistoryError::Retired)
                );
            }
            assert_eq!(
                book.introduce(&old, key(&old), Owner::Remote, time(13))
                    .await,
                Err(HistoryError::AlreadyKnown)
            );
            let candidate = proof.contact(&new, 7, 14, b"old-address");
            assert_eq!(
                book.receive(&new, &candidate, time(14)).await,
                Err(HistoryError::ConfirmationRequired)
            );
            proof.start(&mut book, &new, 14).await;
            assert_eq!(book.identity(&new).unwrap().last_service, None);
            assert_eq!(book.identity(&new).unwrap().lineage, new.peer_id);
            assert_eq!(
                book.resolve(&old, time(100)).await.err(),
                Some(HistoryError::Retired)
            );
        }
    });
}

#[test]
fn issuance_waits_for_flush_and_consent_never_returns_on_restart_or_rotation() {
    block_on_ready(async {
        let net = TestNet::new();
        let memory = Arc::new(MemoryLocalStore::unlimited());
        let store = Arc::new(ControllableStore::new(memory.clone()));
        let proof = Arc::new(Evidence::default());
        let mut witness = Recovery::New;
        let (old, new) = (peer(1), peer(2));
        let first = host(&net, &store);
        let mut book = proof.open(&first, &old, &mut witness).await;
        proof.introduce(&mut book, &old, Owner::Local, 10).await;
        let consent = book.consent_to_serve(&old, time(10)).await.unwrap();
        let emitted = Cell::new(false);
        {
            let gate = store.gate_next_flush();
            let mut issue =
                pin!(
                    book.issue(&old, proof.contact(&old, 1, 10, b"local"), time(10), |_| {
                        assert!(!memory.usage_snapshot().has_unflushed_changes);
                        emitted.set(true);
                    })
                );
            let mut cx = Context::from_waker(Waker::noop());
            assert!(issue.as_mut().poll(&mut cx).is_pending());
            assert!(gate.is_entered());
            assert!(!emitted.get());
            gate.release_ok();
            issue.await.unwrap();
        }
        assert!(emitted.get());
        let serving = book.serving_route(&old, time(10)).await.unwrap();
        assert!(serving.is_current());
        book.stop_serving();
        assert!(consent.is_cancelled());
        assert!(!serving.is_current());
        assert_eq!(
            book.serving_route(&old, time(10)).await.err(),
            Some(HistoryError::NoConsent)
        );
        drop(book);
        memory.simulate_crash();

        let second = host(&net, &store);
        let mut book = proof.open(&second, &old, &mut witness).await;
        assert_eq!(
            book.identity(&old)
                .unwrap()
                .record
                .as_ref()
                .unwrap()
                .accepted
                .revision,
            1
        );
        assert_eq!(
            book.issue(
                &old,
                proof.contact(&old, 2, 11, b"new"),
                time(11),
                |_| panic!()
            )
            .await,
            Err(HistoryError::NoConsent)
        );
        let consent = book.consent_to_serve(&old, time(12)).await.unwrap();
        assert_eq!(
            book.serving_route(&old, time(12)).await.err(),
            Some(ContactError::FreshEvidenceRequired.into()),
        );
        assert_eq!(
            book.issue(
                &old,
                proof.contact(&old, 1, 12, b"reused"),
                time(12),
                |_| panic!()
            )
            .await,
            Err(HistoryError::NotNext)
        );
        book.issue(&old, proof.rotate(&old, &new, 2, 13), time(13), |_| {})
            .await
            .unwrap();
        assert!(consent.is_cancelled());
        assert_eq!(
            book.issue(
                &new,
                proof.contact(&new, 1, 14, b"local"),
                time(14),
                |_| panic!()
            )
            .await,
            Err(HistoryError::NoConsent)
        );
        let consent = book.consent_to_serve(&new, time(15)).await.unwrap();
        book.issue(&new, proof.contact(&new, 1, 15, b"local"), time(15), |_| {})
            .await
            .unwrap();
        book.stop_serving();
        assert!(consent.is_cancelled());
        let withdrawal = proof.signed(body(&new, 2, 16, ContactPurpose::Withdrawal));
        assert_eq!(
            book.issue(&new, withdrawal, time(16), |_| {}).await,
            Ok(Decision::Withdrawn)
        );
        assert_eq!(
            book.consent_to_serve(&new, time(16)).await.err(),
            Some(HistoryError::Retired)
        );
    });
}

#[test]
fn failed_flush_emits_nothing_and_blocks_uncertain_recovery() {
    block_on_ready(async {
        let net = TestNet::new();
        let memory = Arc::new(MemoryLocalStore::unlimited());
        let store = Arc::new(ControllableStore::new(memory.clone()));
        let proof = Arc::new(Evidence::default());
        let mut witness = Recovery::New;
        let issuer = peer(1);
        let first = host(&net, &store);
        let mut book = proof.open(&first, &issuer, &mut witness).await;
        proof.introduce(&mut book, &issuer, Owner::Local, 10).await;
        let consent = book.consent_to_serve(&issuer, time(10)).await.unwrap();
        let before = row(&memory).await;
        let failure = LocalStoreError::Io("lost flush".into());
        store.fail_next_flush(failure.clone());
        let statement = proof.contact(&issuer, 1, 10, b"local");
        assert_eq!(
            book.issue(&issuer, statement, time(10), |_| panic!()).await,
            Err(HistoryError::Storage(PublishError::LocalStore(failure)))
        );
        assert!(consent.is_cancelled());
        assert_eq!(
            book.consent_to_serve(&issuer, time(11)).await.err(),
            Some(HistoryError::RecoveryRequired)
        );
        assert_eq!(row(&memory).await, before);
        drop(book);
        memory.simulate_crash();
        assert!(matches!(witness, Recovery::Uncertain));
        let second = host(&net, &store);
        assert_eq!(
            second
                .contact_history(issuer.scope, issuer.role, LIMITS, proof, &mut witness)
                .await
                .err(),
            Some(HistoryError::RecoveryRequired)
        );
    });
}

#[test]
fn an_interrupted_rotation_cannot_leave_either_name_usable() {
    block_on_ready(async {
        let net = TestNet::new();
        let memory = Arc::new(MemoryLocalStore::unlimited());
        let store = Arc::new(ControllableStore::new(memory.clone()));
        let proof = Arc::new(Evidence::default());
        let (old, next) = (peer(1), peer(2));
        let mut witness = Recovery::New;
        let first = host(&net, &store);
        let mut book = proof.open(&first, &old, &mut witness).await;
        let route = proof.start(&mut book, &old, 10).await;
        let before = row(&memory).await;
        let change = proof.rotate(&old, &next, 8, 11);
        {
            let gate = store.gate_next_flush();
            let mut rotation = pin!(book.receive(&old, &change, time(11)));
            assert!(
                rotation
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            assert!(gate.is_entered());
            assert!(route.cancellation().is_cancelled());
        }
        for peer in [&old, &next] {
            assert_eq!(
                book.resolve(peer, time(12)).await.err(),
                Some(HistoryError::RecoveryRequired)
            );
        }
        drop(book);
        memory.simulate_crash();
        assert_eq!(row(&memory).await, before);
        assert!(matches!(witness, Recovery::Uncertain));
    });
}

#[test]
fn a_full_history_preserves_retirement_instead_of_evicting_a_floor() {
    block_on_ready(async {
        let net = TestNet::new();
        let store = Arc::new(MemoryLocalStore::unlimited());
        let proof = Arc::new(Evidence::default());
        let (old, next) = (peer(1), peer(2));
        let mut witness = Recovery::New;
        let first = host(&net, &store);
        let limits = HistoryLimits {
            max_keys: 1,
            ..LIMITS
        };
        let mut book = first
            .contact_history(old.scope, old.role, limits, proof.clone(), &mut witness)
            .await
            .unwrap();
        let route = proof.start(&mut book, &old, 10).await;
        let change = proof.rotate(&old, &next, 8, 11);
        assert_eq!(
            book.receive(&old, &change, time(11)).await,
            Err(HistoryError::Full)
        );
        assert!(route.cancellation().is_cancelled());
        drop(book);
        store.simulate_crash();
        let second = host(&net, &store);
        let mut book = proof.open(&second, &old, &mut witness).await;
        assert_eq!(
            book.resolve(&old, time(12)).await.err(),
            Some(HistoryError::Retired)
        );
        assert_eq!(
            book.resolve(&next, time(12)).await.err(),
            Some(HistoryError::ConfirmationRequired)
        );
    });
}

#[test]
fn a_flushed_but_stale_backup_cannot_reset_the_issuer_counter() {
    block_on_ready(async {
        let net = TestNet::new();
        let store = Arc::new(MemoryLocalStore::unlimited());
        let proof = Arc::new(Evidence::default());
        let mut witness = Recovery::New;
        let issuer = ScopedPeer {
            scope: ContactScope::PublicDirect,
            ..peer(1)
        };
        let first = host(&net, &store);
        let mut book = proof.open(&first, &issuer, &mut witness).await;
        proof.introduce(&mut book, &issuer, Owner::Local, 10).await;
        let consent = book.consent_to_serve(&issuer, time(10)).await.unwrap();
        book.issue(
            &issuer,
            proof.contact(&issuer, 1, 10, b"one"),
            time(10),
            |_| {},
        )
        .await
        .unwrap();
        let (key, backup) = row(&store).await;
        book.issue(
            &issuer,
            proof.contact(&issuer, 2, 10, b"two"),
            time(10),
            |_| {},
        )
        .await
        .unwrap();
        drop(book);
        assert!(consent.is_cancelled());
        store
            .put_metadata(&CONTACT_HISTORY, &key, backup)
            .await
            .unwrap();
        store.flush().await.unwrap();
        store.simulate_crash();
        let second = host(&net, &store);
        for recovery in [&mut witness, &mut Recovery::New] {
            assert_eq!(
                second
                    .contact_history(issuer.scope, issuer.role, LIMITS, proof.clone(), recovery)
                    .await
                    .err(),
                Some(HistoryError::RecoveryRequired)
            );
        }
    });
}

#[test]
fn cross_purpose_same_revision_conflicts_freeze_active_keys_and_rotated_lineages_across_restart() {
    block_on_ready(async {
        // 1a. Active Contact at rev 8, then valid Withdrawal at rev 8 -> Frozen across restart.
        {
            let net = TestNet::new();
            let store = Arc::new(MemoryLocalStore::unlimited());
            let proof = Arc::new(Evidence::default());
            let mut witness = Recovery::New;
            let cedar = peer(1);
            let first = host(&net, &store);
            let mut book = proof.open(&first, &cedar, &mut witness).await;
            proof.start(&mut book, &cedar, 10).await;
            let moved = proof.contact(&cedar, 8, 12, b"addr-8");
            book.receive(&cedar, &moved, time(12)).await.unwrap();
            let route = book.resolve(&cedar, time(13)).await.unwrap();

            let mut forged = proof.signed(body(&cedar, 8, 13, ContactPurpose::Withdrawal));
            if let SignedUpdate::Owner { signature, .. } = &mut forged {
                *signature = Bytes::from_static(b"bad-sig");
            }
            assert_eq!(
                book.receive(&cedar, &forged, time(13)).await,
                Err(ContactError::InvalidSignature.into())
            );
            assert!(!route.cancellation().is_cancelled());

            let withdrawal = proof.signed(body(&cedar, 8, 13, ContactPurpose::Withdrawal));
            assert_eq!(
                book.receive(&cedar, &withdrawal, time(14)).await,
                Err(ContactError::Frozen.into())
            );
            assert!(route.cancellation().is_cancelled());
            assert_eq!(
                book.resolve(&cedar, time(14)).await.err(),
                Some(ContactError::Frozen.into())
            );
            let conflict = book.identity(&cedar).unwrap().record.clone().unwrap();
            assert_eq!(conflict.accepted.revision, 8);
            assert_eq!(conflict.conflicting.as_ref().unwrap().revision, 8);
            assert_ne!(
                conflict.conflicting.as_ref().unwrap().body_id,
                conflict.accepted.body_id
            );
            let newer = proof.contact(&cedar, 9, 15, b"confirmed-9");
            assert_eq!(
                book.receive(&cedar, &newer, time(15)).await,
                Err(ContactError::Frozen.into())
            );
            drop(book);
            store.simulate_crash();

            let second = host(&net, &store);
            let mut book = proof.open(&second, &cedar, &mut witness).await;
            assert_eq!(
                book.identity(&cedar).unwrap().record.as_ref(),
                Some(&conflict)
            );
            assert_eq!(
                book.resolve(&cedar, time(16)).await.err(),
                Some(ContactError::Frozen.into())
            );
            for candidate in [&moved, &withdrawal, &newer] {
                assert_eq!(
                    book.receive(&cedar, candidate, time(16)).await,
                    Err(ContactError::Frozen.into())
                );
            }
            let SignedUpdate::Owner { body, signature } = &newer else {
                unreachable!()
            };
            let revision = ContactRevision {
                revision: 9,
                body_id: proof.verify_owner(body, signature).unwrap(),
            };
            *proof.replacement.lock().unwrap() = Some((cedar.clone(), conflict, revision.clone()));
            book.receive(&cedar, &newer, time(16)).await.unwrap();
            assert_eq!(
                book.resolve(&cedar, time(16)).await.unwrap().revision,
                revision
            );
        }

        // 1b. Withdrawal at rev 8 first, then Contact at rev 8 -> stays permanently retired.
        {
            let net = TestNet::new();
            let store = Arc::new(MemoryLocalStore::unlimited());
            let proof = Arc::new(Evidence::default());
            let mut witness = Recovery::New;
            let cedar = peer(1);
            let first = host(&net, &store);
            let mut book = proof.open(&first, &cedar, &mut witness).await;
            let route = proof.start(&mut book, &cedar, 10).await;
            let withdrawal = proof.signed(body(&cedar, 8, 12, ContactPurpose::Withdrawal));
            assert_eq!(
                book.receive(&cedar, &withdrawal, time(12)).await,
                Ok(Decision::Withdrawn)
            );
            assert!(route.cancellation().is_cancelled());
            let contact_8 = proof.contact(&cedar, 8, 12, b"addr-8");
            assert_eq!(
                book.receive(&cedar, &contact_8, time(13)).await,
                Err(HistoryError::Retired)
            );
            drop(book);
            store.simulate_crash();

            let second = host(&net, &store);
            let mut book = proof.open(&second, &cedar, &mut witness).await;
            assert_eq!(book.identity(&cedar).unwrap().status, KeyStatus::Withdrawn);
            assert_eq!(
                book.resolve(&cedar, time(14)).await.err(),
                Some(HistoryError::Retired)
            );
            assert_eq!(
                book.receive(&cedar, &contact_8, time(14)).await,
                Err(HistoryError::Retired)
            );
        }

        // 2a. Active Contact at rev 8, then Rotation at rev 8 -> cancels live route & freezes.
        {
            let net = TestNet::new();
            let store = Arc::new(MemoryLocalStore::unlimited());
            let proof = Arc::new(Evidence::default());
            let mut witness = Recovery::New;
            let (a, b) = (peer(1), peer(2));
            let first = host(&net, &store);
            let mut book = proof.open(&first, &a, &mut witness).await;
            proof.start(&mut book, &a, 10).await;
            let moved = proof.contact(&a, 8, 12, b"addr-8");
            book.receive(&a, &moved, time(12)).await.unwrap();
            let route = book.resolve(&a, time(13)).await.unwrap();
            let rotation = proof.rotate(&a, &b, 8, 14);
            assert_eq!(
                book.receive(&a, &rotation, time(14)).await,
                Err(ContactError::Frozen.into())
            );
            assert!(route.cancellation().is_cancelled());
            let conflict = book.identity(&a).unwrap().record.clone().unwrap();
            assert!(conflict.conflicting.is_some());
            assert_eq!(
                book.identity(&b).err(),
                Some(HistoryError::ConfirmationRequired)
            );
            assert_eq!(
                book.resolve(&a, time(14)).await.err(),
                Some(ContactError::Frozen.into())
            );
            drop(book);
            store.simulate_crash();

            let second = host(&net, &store);
            let mut book = proof.open(&second, &a, &mut witness).await;
            assert_eq!(book.identity(&a).unwrap().record.as_ref(), Some(&conflict));
            assert_eq!(
                book.resolve(&a, time(15)).await.err(),
                Some(ContactError::Frozen.into())
            );
            let newer = proof.contact(&a, 9, 15, b"confirmed-9");
            assert_eq!(
                book.receive(&a, &newer, time(15)).await,
                Err(ContactError::Frozen.into())
            );
            let SignedUpdate::Owner { body, signature } = &newer else {
                unreachable!()
            };
            let revision = ContactRevision {
                revision: 9,
                body_id: proof.verify_owner(body, signature).unwrap(),
            };
            *proof.replacement.lock().unwrap() = Some((a.clone(), conflict, revision.clone()));
            book.receive(&a, &newer, time(15)).await.unwrap();
            assert_eq!(book.resolve(&a, time(15)).await.unwrap().revision, revision);
        }

        // Pre-interruption cross-purpose conflict at rev 8 still freezes before `fresh_from`.
        {
            let net = TestNet::new();
            let store = Arc::new(MemoryLocalStore::unlimited());
            let proof = Arc::new(Evidence::default());
            let mut witness = Recovery::New;
            let (a, b) = (peer(1), peer(2));
            let first = host(&net, &store);
            let mut book = proof.open(&first, &a, &mut witness).await;
            proof.start(&mut book, &a, 10).await;
            book.receive(&a, &proof.contact(&a, 8, 12, b"addr-8"), time(12))
                .await
                .unwrap();
            assert_eq!(
                book.observe_time(Freshness::Unavailable).await,
                Err(ContactError::UntrustedTime.into())
            );
            book.observe_time(time(20)).await.unwrap();
            assert_eq!(
                book.receive(&a, &proof.rotate(&a, &b, 8, 15), time(21))
                    .await,
                Err(ContactError::Frozen.into())
            );
            assert!(
                book.identity(&a)
                    .unwrap()
                    .record
                    .as_ref()
                    .unwrap()
                    .conflicting
                    .is_some()
            );
            assert_eq!(
                book.resolve(&a, time(21)).await.err(),
                Some(ContactError::Frozen.into())
            );
        }

        // 2b & 3. Rotated at rev 8, then valid Contact or Withdrawal at rev 8 -> suspends live tip.
        for rival_is_contact in [true, false] {
            let net = TestNet::new();
            let store = Arc::new(MemoryLocalStore::unlimited());
            let proof = Arc::new(Evidence::default());
            let mut witness = Recovery::New;
            let (a, b, c) = (peer(1), peer(2), peer(3));
            let first = host(&net, &store);
            let mut book = proof.open(&first, &a, &mut witness).await;
            proof.start(&mut book, &a, 10).await;
            book.receive(&a, &proof.rotate(&a, &b, 8, 11), time(11))
                .await
                .unwrap();
            book.receive(&b, &proof.contact(&b, 1, 12, b"b"), time(12))
                .await
                .unwrap();
            book.receive(&b, &proof.rotate(&b, &c, 2, 13), time(13))
                .await
                .unwrap();
            let contact_c = proof.contact(&c, 1, 14, b"c");
            book.receive(&c, &contact_c, time(14)).await.unwrap();
            let tip = book.resolve(&c, time(15)).await.unwrap();
            book.record_service(&tip, &Session::new(&tip), time(15))
                .await
                .unwrap();
            // Even after the rotated predecessor is marked inactive, its signature suspends the tip.
            *proof.retired.lock().unwrap() = Some(a.clone());

            let mut bad_contact = proof.contact(&a, 8, 11, b"bad");
            if let SignedUpdate::Owner { signature, .. } = &mut bad_contact {
                *signature = Bytes::from_static(b"invalid");
            }
            assert_eq!(
                book.receive(&a, &bad_contact, time(16)).await,
                Err(ContactError::InvalidSignature.into())
            );
            assert!(!tip.cancellation().is_cancelled());

            let rival = if rival_is_contact {
                proof.contact(&a, 8, 11, b"stale-backup")
            } else {
                proof.signed(body(&a, 8, 11, ContactPurpose::Withdrawal))
            };
            assert_eq!(
                book.receive(&a, &rival, time(16)).await,
                Err(HistoryError::ConfirmationRequired)
            );
            assert!(tip.cancellation().is_cancelled());
            let dispute = book.identity(&a).unwrap().record.clone().unwrap();
            assert!(dispute.conflicting.is_some());
            assert_eq!(
                book.identity(&c).unwrap().status,
                KeyStatus::Disputed {
                    predecessor: a.peer_id.clone(),
                }
            );
            assert_eq!(book.identity(&c).unwrap().last_service, None);
            drop(book);
            store.simulate_crash();

            let second = host(&net, &store);
            let mut book = proof.open(&second, &a, &mut witness).await;
            assert_eq!(book.identity(&a).unwrap().record.as_ref(), Some(&dispute));
            assert_eq!(
                book.resolve(&c, time(17)).await.err(),
                Some(HistoryError::ConfirmationRequired)
            );
            assert_eq!(
                book.receive(&c, &proof.contact(&c, 2, 17, b"unconfirmed"), time(17))
                    .await,
                Err(HistoryError::ConfirmationRequired)
            );
            *proof.introduction.lock().unwrap() = Some((c.clone(), None));
            assert_eq!(
                book.introduce(&c, key(&c), Owner::Remote, time(17)).await,
                Err(HistoryError::ConfirmationRequired)
            );
            *proof.introduction.lock().unwrap() = Some((c.clone(), Some(dispute)));
            book.introduce(&c, key(&c), Owner::Remote, time(18))
                .await
                .unwrap();
            assert_eq!(
                book.receive(&c, &proof.contact(&c, 2, 17, b"pre-confirm"), time(18))
                    .await,
                Err(ContactError::FreshEvidenceRequired.into())
            );
            book.receive(&c, &proof.contact(&c, 2, 18, b"fresh"), time(18))
                .await
                .unwrap();
            assert!(book.resolve(&c, time(18)).await.is_ok());
        }
    });
}

#[test]
fn a_disputed_uninserted_successor_still_requires_conflict_confirmation_after_reopen() {
    block_on_ready(async {
        for rival_is_rotation in [true, false] {
            let net = TestNet::new();
            let store = Arc::new(MemoryLocalStore::unlimited());
            let proof = Arc::new(Evidence::default());
            let (a, b, d, x) = (peer(1), peer(2), peer(4), peer(5));
            let mut witness = Recovery::New;
            let first = host(&net, &store);
            let tight = HistoryLimits {
                max_keys: 1,
                ..LIMITS
            };
            let mut book = first
                .contact_history(a.scope, a.role, tight, proof.clone(), &mut witness)
                .await
                .unwrap();
            let route = proof.start(&mut book, &a, 10).await;
            assert_eq!(
                book.receive(&a, &proof.rotate(&a, &b, 8, 11), time(11))
                    .await,
                Err(HistoryError::Full)
            );
            assert!(route.cancellation().is_cancelled());
            let rival = if rival_is_rotation {
                proof.rotate(&a, &d, 8, 11)
            } else {
                proof.contact(&a, 8, 11, b"stale-contact")
            };
            assert_eq!(
                book.receive(&a, &rival, time(12)).await,
                Err(HistoryError::ConfirmationRequired)
            );
            let dispute = book.identity(&a).unwrap().record.clone().unwrap();
            assert!(dispute.conflicting.is_some());
            drop(book);
            store.simulate_crash();

            let second = host(&net, &store);
            let mut book = proof.open(&second, &a, &mut witness).await;
            assert_eq!(
                book.identity(&b).err(),
                Some(HistoryError::ConfirmationRequired)
            );
            // Another peer cannot bypass the dispute guard by rotating to `b`.
            proof.start(&mut book, &x, 13).await;
            assert_eq!(
                book.receive(&x, &proof.rotate(&x, &b, 8, 14), time(14))
                    .await,
                Err(HistoryError::ConfirmationRequired)
            );
            assert!(book.resolve(&x, time(14)).await.is_ok());

            // Introducing `b` without the recorded conflict fails.
            *proof.introduction.lock().unwrap() = Some((b.clone(), None));
            assert_eq!(
                book.introduce(&b, key(&b), Owner::Remote, time(15)).await,
                Err(HistoryError::ConfirmationRequired)
            );

            // Confirming `b` with the dispute succeeds and requires fresh post-confirmation evidence.
            *proof.introduction.lock().unwrap() = Some((b.clone(), Some(dispute)));
            book.introduce(&b, key(&b), Owner::Remote, time(16))
                .await
                .unwrap();
            assert_eq!(
                book.receive(&b, &proof.contact(&b, 1, 15, b"pre-dispute"), time(16))
                    .await,
                Err(ContactError::FreshEvidenceRequired.into())
            );
            book.receive(&b, &proof.contact(&b, 1, 16, b"fresh-b"), time(16))
                .await
                .unwrap();
            assert!(book.resolve(&b, time(16)).await.is_ok());
        }
    });
}
