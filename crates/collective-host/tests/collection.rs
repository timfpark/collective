//! ADR 0013 local state transitions against crashable contract doubles.

#[path = "collection/conflicts.rs"]
mod conflicts;
#[path = "collection/resolution.rs"]
mod resolution;
#[path = "collection/wire.rs"]
mod wire;

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use collective_host::{
    CollectionStateError, CollectionVerifier, Commit, CommitBounds, CommitOptions, CommitParentRef,
    DraftAccessGrantResolver, HeadDurability, HeadFlushConfirmation, HeadRejection, Host,
    HostCapabilities, HostConfig, ObjectEncryption, PublishAccessEnvelope, PublishError,
    PublishedCommit, ReadError,
};
use collective_object::{
    Cid, CollectionBounds, CollectionError, CollectionId, CollectionIdVersion, CompressionCodec,
    EndorsementVersion, FormatPolicy, GenesisCidFormat, GovernancePublicKey, GovernanceSignature,
    HeadConflictClassification, HeadHash, HeadOrdering, HeadPosition, HeadVersion, ObjectBounds,
    ObjectKey, ObjectRef, PolicyAnchor, PolicyChainInput, PolicyChainStep, PolicyEndorsement,
    PolicyFormatSpec, PolicyLinkage, PolicyRecord, PolicyRecordParams, PolicySchema,
    PublisherPublicKey, PublisherSignature, SignatureBytes, SignedHead, SignedHeadParams,
    ThresholdRole, compute_signed_head_hash, encode_genesis_policy_object,
    encode_successor_policy_object, policy_endorsement_signing_transcript,
    signed_head_signing_transcript,
};
use collective_runtime::{
    BoxFuture, ChaCha20RngSource, DurationNs, InstantNs, ManualClock, SpawnError, TaskAbortHandle,
    TaskGroup, TaskSpawner, WallClockEpoch,
};
use collective_storage::{LocalStore, LocalStoreError, MemoryLocalStore, MetadataNamespace};
use collective_transport::{LoopbackPeerTransport, PeerId, TransportError};

const BOUNDS: CollectionBounds = CollectionBounds::DRAFT_DEFAULT;
const OBJECTS: ObjectBounds = ObjectBounds::DRAFT_DEFAULT;
const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;

fn run(future: impl Future<Output = ()> + Send) {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(future.as_mut().poll(&mut cx), Poll::Ready(()));
}

struct Offline;

impl TaskSpawner for Offline {
    fn spawn_boxed(
        &self,
        _: BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
        panic!("local collection operations should not spawn tasks")
    }
}

struct Fixture {
    clock: Arc<ManualClock>,
    store: Arc<MemoryLocalStore>,
    network: Arc<LoopbackPeerTransport>,
    genesis: Epoch,
    bounds: CommitBounds,
}

impl Fixture {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::with_wall_clock_epoch(
            WallClockEpoch::from_unix_secs(InstantNs::ZERO, 100),
        ));
        Self {
            network: Arc::new(LoopbackPeerTransport::new(clock.clone())),
            clock,
            store: Arc::new(MemoryLocalStore::unlimited()),
            genesis: Epoch::new(None, 1),
            bounds: CommitBounds::DRAFT_DEFAULT,
        }
    }

    fn capabilities(&self) -> HostCapabilities {
        HostCapabilities::new(
            self.clock.clone(),
            Arc::new(ChaCha20RngSource::new(7)),
            TaskGroup::new(Arc::new(Offline)),
            self.network.clone(),
            self.store.clone(),
        )
    }

    fn host(&self) -> Host {
        Host::new(
            HostConfig::new(PeerId::new("local"))
                .with_known_peers([PeerId::new("unscoped")])
                .with_commit_bounds(self.bounds),
            self.capabilities(),
        )
    }

    async fn join(&self) -> Host {
        let host = self.host();
        host.accept_policy_chain(
            &self.genesis.id,
            PolicyChainInput::genesis_only(&self.genesis.raw),
            &Verify,
        )
        .await
        .unwrap();
        host
    }

    fn restart(&self) -> Host {
        self.store.simulate_crash();
        self.host()
    }
}

// Test signatures bind the signer's public bytes and the role-specific
// transcript supplied by collective-object.
fn sign(key: &[u8], transcript: &[u8]) -> SignatureBytes {
    let digest = Cid::from_draft_sha256(&[key, transcript].concat());
    SignatureBytes::from_slice(digest.digest(), &BOUNDS).unwrap()
}

struct Verify;

impl CollectionVerifier for Verify {
    fn verify_governance(&self, key: &GovernancePublicKey, body: &[u8], sig: &[u8]) -> bool {
        sign(key.as_bytes(), body).as_bytes() == sig
    }

    fn verify_publisher(&self, key: &PublisherPublicKey, body: &[u8], sig: &[u8]) -> bool {
        sign(key.as_bytes(), body).as_bytes() == sig
    }
}

fn steward(byte: u8) -> GovernancePublicKey {
    GovernancePublicKey::from_slice(&[byte], &BOUNDS).unwrap()
}

fn publisher(byte: u8) -> PublisherPublicKey {
    PublisherPublicKey::from_slice(&[byte], &BOUNDS).unwrap()
}

struct Epoch {
    id: CollectionId,
    seq: u64,
    cid: Cid,
    raw: Vec<u8>,
}

impl Epoch {
    fn new(parent: Option<&Self>, min_head_seq: u64) -> Self {
        let publishers = if parent.is_none() { 10..=12 } else { 20..=21 };
        Self::with_keys(parent, min_head_seq, 2, publishers)
    }

    fn with_keys(
        parent: Option<&Self>,
        min_head_seq: u64,
        governance_threshold: u16,
        publishers: std::ops::RangeInclusive<u8>,
    ) -> Self {
        let seq = parent.map_or(0, |p| p.seq + 1);
        let linkage = match parent {
            None => PolicyLinkage::Genesis {
                genesis_salt: [9; 32],
                genesis_cid_format: GenesisCidFormat::DRAFT_V1_SHA256,
            },
            Some(p) => PolicyLinkage::Successor {
                collection_id: p.id.clone(),
                prev_policy_cid: p.cid.clone(),
            },
        };
        let policy = PolicyRecord::new(
            PolicyRecordParams {
                policy_schema: PolicySchema::V1,
                policy_seq: seq,
                linkage,
                next_policy_format: PolicyFormatSpec::NAMESPACED_V1_SHA512,
                governance_threshold,
                governance_keys: vec![steward(1), steward(2), steward(3)],
                publisher_threshold: 1,
                publisher_keys: publishers.map(publisher).collect(),
                min_head_seq,
            },
            &BOUNDS,
            DRAFT,
        )
        .unwrap();
        match parent {
            None => {
                let g = encode_genesis_policy_object(
                    &policy,
                    CollectionIdVersion::DRAFT_V1,
                    &OBJECTS,
                    &BOUNDS,
                    DRAFT,
                )
                .unwrap();
                Self {
                    id: g.collection_id,
                    seq,
                    cid: g.policy_cid,
                    raw: g.raw_bytes,
                }
            }
            Some(p) => {
                let step = encode_successor_policy_object(
                    &policy,
                    PolicyFormatSpec::NAMESPACED_V1_SHA512,
                    &OBJECTS,
                    &BOUNDS,
                    DRAFT,
                )
                .unwrap();
                Self {
                    id: p.id.clone(),
                    seq,
                    cid: step.policy_cid,
                    raw: step.raw_bytes,
                }
            }
        }
    }

    fn endorse(&self, keys: &[u8]) -> PolicyEndorsement {
        let body = policy_endorsement_signing_transcript(&self.id, self.seq, &self.cid);
        let signatures = keys
            .iter()
            .map(|&key| GovernanceSignature {
                public_key: steward(key),
                signature: sign(&[key], &body),
            })
            .collect();
        PolicyEndorsement::new(
            EndorsementVersion::DRAFT_V1,
            self.id.clone(),
            self.seq,
            self.cid.clone(),
            signatures,
            &BOUNDS,
            DRAFT,
        )
        .unwrap()
    }

    fn step<'a>(&'a self, endorsement: &'a PolicyEndorsement) -> PolicyChainStep<'a> {
        PolicyChainStep {
            raw_policy_bytes: &self.raw,
            endorsement,
        }
    }

    fn hash(&self, head: &SignedHead) -> HeadHash {
        compute_signed_head_hash(head, self.cid.hash_algorithm(), DRAFT).unwrap()
    }

    fn head(
        &self,
        seq: u64,
        target: &Cid,
        previous: Option<&SignedHead>,
        signer: u8,
    ) -> SignedHead {
        signed(self.params(seq, target, previous), signer)
    }

    fn params(&self, seq: u64, target: &Cid, previous: Option<&SignedHead>) -> SignedHeadParams {
        SignedHeadParams {
            head_version: HeadVersion::DRAFT_V1,
            collection_id: self.id.clone(),
            policy_seq: self.seq,
            policy_cid: self.cid.clone(),
            seq,
            target_cid: target.clone(),
            prev_head_hash: previous.map(|head| self.hash(head)),
            history_index: None,
            issued_at: Some(100),
            valid_until: Some(110),
            publisher_signatures: Vec::new(),
        }
    }
}

fn signed(mut params: SignedHeadParams, signer: u8) -> SignedHead {
    params.publisher_signatures = vec![PublisherSignature {
        public_key: publisher(signer),
        signature: sign(&[signer], &[]),
    }];
    let draft = SignedHead::new(params.clone(), &BOUNDS, DRAFT).unwrap();
    params.publisher_signatures[0].signature =
        sign(&[signer], &signed_head_signing_transcript(&draft));
    SignedHead::new(params, &BOUNDS, DRAFT).unwrap()
}

async fn observe_conflict(host: &Host, heads: &[SignedHead]) {
    assert!(heads.len() >= 2);
    for (i, head) in heads.iter().enumerate() {
        let result = host.accept_head(head.collection_id(), head, &Verify).await;
        if i == 0 {
            assert_eq!(result, Ok(HeadOrdering::Advances));
        } else {
            assert_eq!(
                result,
                Err(CollectionStateError::Head(HeadRejection::Conflict))
            );
        }
    }
}

async fn save(
    host: &Host,
    parent: Option<&Cid>,
    label: &str,
    options: &CommitOptions,
) -> PublishedCommit {
    let root = host
        .write_object(
            &[],
            label.as_bytes(),
            CompressionCodec::NONE,
            ObjectEncryption::Public,
            false,
        )
        .await
        .unwrap();
    let parents = parent
        .cloned()
        .map(CommitParentRef::bare)
        .into_iter()
        .collect();
    host.commit_edition(parents, root.object_ref, label, options)
        .await
        .unwrap()
}

async fn must_not_advertise(_: &SignedHead) -> Result<Vec<HeadFlushConfirmation>, TransportError> {
    panic!("rejected publication reached the advertiser")
}

#[test]
fn restart_preserves_policy_chain_signer_unions_and_epoch_recovery() {
    run(async {
        let f = Fixture::new();
        let host = f.join().await;
        let p0 = &f.genesis;
        let id = &p0.id;
        host.set_collection_petname("county", id).await.unwrap();
        let c1 = save(&host, None, "first", &CommitOptions::new()).await;
        let exhausted = p0.head(u64::MAX, c1.target_cid(), None, 10);
        host.accept_head(id, &exhausted, &Verify).await.unwrap();
        host.promote_readable_head(id, &Verify, None).await.unwrap();

        let p1 = Epoch::new(Some(p0), 1);
        let ab = p1.endorse(&[1, 2]);
        let ac = p1.endorse(&[1, 3]);
        let anchor = host
            .accept_policy_chain(id, PolicyChainInput::new(&p0.raw, &[p1.step(&ab)]), &Verify)
            .await
            .unwrap();
        assert_eq!(anchor, PolicyAnchor::new(1, p1.cid.clone()));
        let host = f.restart();
        assert_eq!(
            host.resolve_collection_petname("county")
                .await
                .unwrap()
                .as_ref(),
            Some(id)
        );
        let state = host.collection_state(id, &Verify).await.unwrap();
        assert_eq!(state.policy_chain.as_anchor(), anchor);
        assert_eq!(state.local_head_pos(), Some(HeadPosition::new(0, u64::MAX)));
        assert_eq!(state.active_readable_head.as_ref(), Some(&exhausted));
        assert!(matches!(
            host.accept_head(id, &exhausted, &Verify).await,
            Err(CollectionStateError::Head(HeadRejection::Rollback { .. }))
        ));

        let recovered = p1.head(1, c1.target_cid(), Some(&exhausted), 20);
        let result = host
            .publish_head(id, &recovered, None, &Verify, None, async |_| {
                Err(TransportError::Unreachable)
            })
            .await
            .unwrap();
        assert_eq!(
            result,
            HeadDurability::LocalOnly {
                advertisement_error: Some(TransportError::Unreachable)
            }
        );
        let second_signature = p1.head(1, c1.target_cid(), Some(&exhausted), 21);
        assert_eq!(
            host.accept_head(id, &second_signature, &Verify)
                .await
                .unwrap(),
            HeadOrdering::Equal
        );

        let p2 = Epoch::new(Some(&p1), 4);
        let bc = p2.endorse(&[2, 3]);
        host.accept_policy_chain(
            id,
            PolicyChainInput::new(&p0.raw, &[p1.step(&ab), p2.step(&bc)]),
            &Verify,
        )
        .await
        .unwrap();
        let anchor = host
            .accept_policy_chain(
                id,
                PolicyChainInput::new(&p0.raw, &[p1.step(&ab), p2.step(&p2.endorse(&[1, 2]))]),
                &Verify,
            )
            .await
            .unwrap();
        assert_eq!(anchor, PolicyAnchor::new(2, p2.cid.clone()));
        // Even a stale prefix contributes a verified new signer on P1.
        assert!(matches!(
            host.accept_policy_chain(id, PolicyChainInput::new(&p0.raw, &[p1.step(&ac)]), &Verify)
                .await,
            Err(CollectionStateError::Verification(
                CollectionError::PolicyRollback { .. }
            ))
        ));
        let host = f.restart();
        let state = host.collection_state(id, &Verify).await.unwrap();
        assert_eq!(
            state.policy_chain.as_anchor(),
            PolicyAnchor::new(2, p2.cid.clone())
        );
        assert_eq!(
            state.endorsements,
            [p1.endorse(&[1, 2, 3]), p2.endorse(&[1, 2, 3])]
        );
        assert_eq!(state.local_head_pos(), Some(HeadPosition::new(1, 1)));
        assert_eq!(state.active_readable_head, state.latest_verified_head);
        assert_eq!(
            state
                .latest_verified_head
                .unwrap()
                .publisher_signatures()
                .len(),
            2
        );
        assert!(f.store.durable_pinned_cids().contains(&p2.cid));
        for p in [p0, &p1, &p2] {
            assert_eq!(
                f.store.get_durable_object(&p.cid).as_deref(),
                Some(p.raw.as_slice())
            );
        }
        let below_minimum = p2.head(3, c1.target_cid(), None, 20);
        assert!(matches!(
            host.accept_head(id, &below_minimum, &Verify).await,
            Err(CollectionStateError::Head(HeadRejection::Rollback {
                floor: HeadPosition {
                    policy_seq: 2,
                    seq: 4
                },
                ..
            }))
        ));
    });
}

#[test]
fn unavailable_and_malformed_targets_raise_only_the_floor_and_staleness_never_locks_reads() {
    run(async {
        let f = Fixture::new();
        let host = f.join().await;
        let p = &f.genesis;
        let id = &p.id;
        let c1 = save(
            &host,
            None,
            "first",
            &CommitOptions::new().with_pin_roots(false),
        )
        .await;
        let h1 = p.head(1, c1.target_cid(), None, 10);
        host.accept_head(id, &h1, &Verify).await.unwrap();
        assert!(
            host.collection_state(id, &Verify)
                .await
                .unwrap()
                .active_readable_head
                .is_none()
        );
        host.promote_readable_head(id, &Verify, None).await.unwrap();
        assert!(f.store.durable_pinned_cids().contains(h1.target_cid()));

        let missing = p.head(3, &Cid::from_draft_sha256(b"not retained"), None, 10);
        host.accept_head(id, &missing, &Verify).await.unwrap();
        assert!(matches!(
            host.promote_readable_head(id, &Verify, None).await,
            Err(CollectionStateError::Target(
                ReadError::UnavailableLocally { .. }
            ))
        ));
        let host = f.restart();
        let state = host.collection_state(id, &Verify).await.unwrap();
        assert_eq!(state.latest_verified_head.as_ref(), Some(&missing));
        assert_eq!(state.active_readable_head.as_ref(), Some(&h1));

        // The data object hashes correctly, but is not a commit.
        let malformed = p.head(4, c1.commit.data_root().cid(), None, 10);
        host.accept_head(id, &malformed, &Verify).await.unwrap();
        assert!(matches!(
            host.promote_readable_head(id, &Verify, None).await,
            Err(CollectionStateError::Target(ReadError::Object { .. }))
        ));
        let host = f.restart();
        let unauthorized = p.head(2, c1.target_cid(), None, 99);
        assert!(matches!(
            host.accept_head(id, &unauthorized, &Verify).await,
            Err(CollectionStateError::Verification(
                CollectionError::UnauthorizedSigner {
                    role: ThresholdRole::Publisher,
                    ..
                }
            ))
        ));
        assert_eq!(
            host.accept_head(id, &missing, &Verify).await.unwrap_err(),
            CollectionStateError::Head(HeadRejection::Rollback {
                incoming: missing.position(),
                floor: malformed.position()
            })
        );
        let state = host.collection_state(id, &Verify).await.unwrap();
        assert_eq!(state.latest_verified_head.as_ref(), Some(&malformed));
        let active = state.active_readable_head.unwrap();
        assert_eq!(active, h1);
        f.clock.advance(DurationNs::from_secs(10));
        assert!(!host.head_freshness(&active).unwrap().is_stale());
        f.clock.advance(DurationNs::from_secs(1));
        assert_eq!(
            host.head_freshness(&active).unwrap().warning_banner(),
            Some("STALE HEAD WARNING")
        );
        let read = host
            .read_commit(&ObjectRef::public(active.target_cid().clone()))
            .await
            .unwrap();
        assert_eq!(read.commit, c1.commit);
        let commit = Commit::new(
            c1.commit.data_root().clone(),
            vec![CommitParentRef::bare(c1.target_cid().clone())],
            None,
            "corrected",
            None,
            &host.config().commit_bounds,
        )
        .unwrap();
        let (bytes, _) = host
            .encode_commit(&commit, CompressionCodec::NONE, ObjectEncryption::Public)
            .unwrap();
        let corrected = p.head(5, bytes.cid(), None, 10);
        host.accept_head(id, &corrected, &Verify).await.unwrap();
        assert!(matches!(
            host.promote_readable_head(id, &Verify, None).await,
            Err(CollectionStateError::Target(
                ReadError::UnavailableLocally { .. }
            ))
        ));
        // A scoped fetch has now supplied the bytes, but not yet flushed them.
        f.store
            .put_object(bytes.cid(), bytes.raw_bytes().into())
            .await
            .unwrap();
        assert!(!f.store.is_object_durable(bytes.cid()).await.unwrap());
        assert_eq!(
            host.promote_readable_head(id, &Verify, None).await.unwrap(),
            corrected
        );
        let host = f.restart();
        assert!(f.store.is_object_durable(bytes.cid()).await.unwrap());
        assert_eq!(
            host.collection_state(id, &Verify)
                .await
                .unwrap()
                .active_readable_head,
            Some(corrected)
        );
        assert!(f.network.recorded_calls().is_empty());
    });
}

#[test]
fn offline_stacks_publish_only_authorized_descendants_after_the_local_flush() {
    run(async {
        let f = Fixture::new();
        let host = f.join().await;
        let p = &f.genesis;
        let id = &p.id;
        let key = id.as_canonical_bytes();
        let options = CommitOptions::new().with_local_tip_key(key);
        let c1 = save(&host, None, "first", &options).await;
        let h1 = p.head(1, c1.target_cid(), None, 10);

        // A failed metadata transaction must restore even the live pending tip.
        f.store
            .set_budget(f.store.usage_snapshot().live_bytes())
            .unwrap();
        assert!(matches!(
            host.publish_head(id, &h1, Some(key), &Verify, None, must_not_advertise)
                .await,
            Err(CollectionStateError::Storage(PublishError::LocalStore(
                LocalStoreError::CapacityExceeded { .. }
            )))
        ));
        assert_eq!(
            host.pending_local_commit(key)
                .await
                .unwrap()
                .unwrap()
                .commit_cid,
            *c1.target_cid()
        );
        assert!(
            host.collection_state(id, &Verify)
                .await
                .unwrap()
                .local_head_pos()
                .is_none()
        );
        f.store.set_budget(u64::MAX).unwrap();
        let result = host
            .publish_head(id, &h1, Some(key), &Verify, None, async |advertised| {
                assert_eq!(advertised, &h1);
                assert!(
                    f.store
                        .is_metadata_durable(&MetadataNamespace::COLLECTION_HEADS, key)
                        .await
                        .unwrap()
                );
                assert!(host.pending_local_commit(key).await.unwrap().is_none());
                Ok(Vec::new())
            })
            .await
            .unwrap();
        assert_eq!(
            result,
            HeadDurability::LocalOnly {
                advertisement_error: None
            }
        );

        let c2 = save(&host, Some(c1.target_cid()), "second", &options).await;
        let c3 = save(&host, Some(c2.target_cid()), "third", &options).await;
        let host = f.restart();
        assert_eq!(
            host.pending_local_commit(key)
                .await
                .unwrap()
                .unwrap()
                .commit_cid,
            *c3.target_cid()
        );
        assert_eq!(
            host.collection_state(id, &Verify)
                .await
                .unwrap()
                .latest_verified_head
                .as_ref(),
            Some(&h1)
        );
        assert!(host.tracked_roots().is_empty());
        assert!(f.network.recorded_calls().is_empty());

        let unauthorized = p.head(2, c3.target_cid(), Some(&h1), 99);
        assert!(matches!(
            host.publish_head(
                id,
                &unauthorized,
                Some(key),
                &Verify,
                None,
                must_not_advertise
            )
            .await,
            Err(CollectionStateError::Verification(
                CollectionError::UnauthorizedSigner { .. }
            ))
        ));
        let stale = p.head(2, c3.target_cid(), None, 10);
        assert_eq!(
            host.publish_head(id, &stale, Some(key), &Verify, None, must_not_advertise)
                .await,
            Err(CollectionStateError::Head(HeadRejection::NotNext))
        );
        let sibling = save(
            &host,
            None,
            "unrelated",
            &CommitOptions::new().with_local_tip_key(b"other"),
        )
        .await;
        let unrelated = p.head(2, sibling.target_cid(), Some(&h1), 10);
        assert_eq!(
            host.publish_head(
                id,
                &unrelated,
                Some(b"other"),
                &Verify,
                None,
                must_not_advertise
            )
            .await,
            Err(CollectionStateError::Head(HeadRejection::NotDescendant))
        );

        let next = p.head(2, c3.target_cid(), Some(&h1), 10);
        let peer = PeerId::new("other-branch");
        let result = host
            .publish_head(id, &next, Some(key), &Verify, None, async |advertised| {
                let observed = host.collection_state(id, &Verify).await.unwrap();
                assert_eq!(observed.active_readable_head.as_ref(), Some(advertised));
                assert_eq!(observed.latest_verified_head, observed.active_readable_head);
                let receipt = HeadFlushConfirmation {
                    peer: peer.clone(),
                    head_hash: p.hash(advertised),
                };
                Ok(vec![
                    receipt.clone(),
                    receipt,
                    HeadFlushConfirmation {
                        peer: PeerId::new("stale"),
                        head_hash: p.hash(&h1),
                    },
                    HeadFlushConfirmation {
                        peer: host.peer_id().clone(),
                        head_hash: p.hash(advertised),
                    },
                ])
            })
            .await
            .unwrap();
        assert_eq!(
            result,
            HeadDurability::Confirmed {
                peers: [peer].into()
            }
        );
        let host = f.restart();
        assert!(host.pending_local_commit(key).await.unwrap().is_none());
        assert!(host.pending_local_commit(b"other").await.unwrap().is_some());
        assert_eq!(
            host.collection_state(id, &Verify)
                .await
                .unwrap()
                .active_readable_head,
            Some(next)
        );
    });
}

#[test]
fn wrapped_promotion_requires_permission_and_publication_follows_the_commit_not_its_envelope() {
    run(async {
        let f = Fixture::new();
        let host = f.join().await;
        let p = &f.genesis;
        let id = &p.id;
        let options = |recipient| {
            CommitOptions::new()
                .with_local_tip_key(b"private")
                .with_encryption(ObjectEncryption::Keyed)
                .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([recipient]))
        };
        let old_key = ObjectKey::from_array([4; 32]);
        let new_key = ObjectKey::from_array([5; 32]);
        let c1 = save(&host, None, "private 1", &options(old_key.clone())).await;
        let h1 = p.head(1, c1.target_cid(), None, 10);
        host.accept_head(id, &h1, &Verify).await.unwrap();
        let new_reader = DraftAccessGrantResolver::new(new_key.clone());
        assert!(matches!(
            host.promote_readable_head(id, &Verify, Some(&new_reader))
                .await,
            Err(CollectionStateError::Target(ReadError::Object {
                source: collective_object::ObjectError::MissingPermission,
                ..
            }))
        ));
        assert!(
            host.collection_state(id, &Verify)
                .await
                .unwrap()
                .active_readable_head
                .is_none()
        );
        host.promote_readable_head(id, &Verify, Some(&DraftAccessGrantResolver::new(old_key)))
            .await
            .unwrap();

        let c2 = save(
            &host,
            Some(c1.commit_ref.cid()),
            "private 2",
            &options(new_key),
        )
        .await;
        let h2 = p.head(2, c2.target_cid(), Some(&h1), 10);
        host.publish_head(
            id,
            &h2,
            Some(b"private"),
            &Verify,
            Some(&new_reader),
            async |advertised| {
                assert_eq!(advertised.target_cid(), c2.target_cid());
                assert_ne!(advertised.target_cid(), c2.commit_ref.cid());
                Ok(Vec::new())
            },
        )
        .await
        .unwrap();
        let host = f.restart();
        assert_eq!(
            host.collection_state(id, &Verify)
                .await
                .unwrap()
                .active_readable_head,
            Some(h2)
        );
        assert!(f.network.recorded_calls().is_empty());
    });
}

#[test]
fn competing_bodies_survive_restart_and_late_signer_overlap_freezes_only_that_epoch() {
    run(async {
        let f = Fixture::new();
        let host = f.join().await;
        let p = &f.genesis;
        let id = &p.id;
        let c1 = save(&host, None, "first", &CommitOptions::new()).await;
        let h1 = p.head(1, c1.target_cid(), None, 10);
        host.accept_head(id, &h1, &Verify).await.unwrap();
        host.promote_readable_head(id, &Verify, None).await.unwrap();
        let rival = p.head(1, &Cid::from_draft_sha256(b"rival"), None, 11);
        assert_eq!(
            host.accept_head(id, &rival, &Verify).await,
            Err(CollectionStateError::Head(HeadRejection::Conflict))
        );
        let host = f.restart();
        let state = host.collection_state(id, &Verify).await.unwrap();
        assert_eq!(state.latest_verified_head.as_ref(), Some(&h1));
        assert_eq!(state.active_readable_head.as_ref(), Some(&h1));
        assert!(matches!(
            state.head_conflict,
            Some(HeadConflictClassification::Concurrent { .. })
        ));

        let overlap = p.head(1, c1.target_cid(), None, 11);
        assert_eq!(
            host.accept_head(id, &overlap, &Verify).await,
            Err(CollectionStateError::Head(HeadRejection::Conflict))
        );
        let host = f.restart();
        let higher = p.head(2, c1.target_cid(), Some(&h1), 12);
        assert_eq!(
            host.accept_head(id, &higher, &Verify).await,
            Err(CollectionStateError::Head(HeadRejection::EpochFrozen))
        );
        let state = host.collection_state(id, &Verify).await.unwrap();
        assert!(matches!(
            state.head_conflict,
            Some(HeadConflictClassification::Equivocation { .. })
        ));
        assert_eq!(
            state
                .latest_verified_head
                .unwrap()
                .publisher_signatures()
                .len(),
            2
        );

        let p1 = Epoch::new(Some(p), 1);
        host.accept_policy_chain(
            id,
            PolicyChainInput::new(&p.raw, &[p1.step(&p1.endorse(&[1, 2]))]),
            &Verify,
        )
        .await
        .unwrap();
        let clean = p1.head(1, c1.target_cid(), None, 20);
        assert_eq!(
            host.accept_head(id, &clean, &Verify).await.unwrap(),
            HeadOrdering::Advances
        );
    });
}

#[test]
fn policy_format_is_checked_before_a_real_governance_divergence_freezes_advancement() {
    run(async {
        let f = Fixture::new();
        let host = f.join().await;
        let p = &f.genesis;
        let id = &p.id;
        let accepted = Epoch::new(Some(p), 1);
        let cert = accepted.endorse(&[1, 2]);
        host.accept_policy_chain(
            id,
            PolicyChainInput::new(&p.raw, &[accepted.step(&cert)]),
            &Verify,
        )
        .await
        .unwrap();

        let wrong_hash = Epoch {
            id: id.clone(),
            seq: 1,
            cid: Cid::from_draft_sha256(&accepted.raw),
            raw: accepted.raw.clone(),
        };
        let result = host
            .accept_policy_chain(
                id,
                PolicyChainInput::new(&p.raw, &[wrong_hash.step(&wrong_hash.endorse(&[1, 3]))]),
                &Verify,
            )
            .await;
        assert!(matches!(
            result,
            Err(CollectionStateError::Verification(
                CollectionError::NonCanonicalFormat { .. }
            ))
        ));
        let h = accepted.head(1, &Cid::from_draft_sha256(b"first"), None, 20);
        host.accept_head(id, &h, &Verify).await.unwrap();
        let rival = Epoch::new(Some(p), 5);
        let result = host
            .accept_policy_chain(
                id,
                PolicyChainInput::new(&p.raw, &[rival.step(&rival.endorse(&[1, 3]))]),
                &Verify,
            )
            .await;
        assert_eq!(result, Err(CollectionStateError::GovernanceFrozen));
        let host = f.restart();
        let next = accepted.head(2, &Cid::from_draft_sha256(b"second"), Some(&h), 21);
        assert_eq!(
            host.accept_head(id, &next, &Verify).await,
            Err(CollectionStateError::GovernanceFrozen)
        );
        let extension = Epoch::new(Some(&accepted), 1);
        assert_eq!(
            host.accept_policy_chain(
                id,
                PolicyChainInput::new(
                    &p.raw,
                    &[
                        accepted.step(&cert),
                        extension.step(&extension.endorse(&[1, 3]))
                    ],
                ),
                &Verify
            )
            .await,
            Err(CollectionStateError::GovernanceFrozen)
        );
        let state = host.collection_state(id, &Verify).await.unwrap();
        assert_eq!(state.policy_chain.active_policy_cid(), &accepted.cid);
        assert_eq!(state.latest_verified_head, Some(h));
        assert!(state.governance_conflict.is_some());
    });
}
