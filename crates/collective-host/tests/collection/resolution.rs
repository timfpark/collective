//! Local publisher and authorized reader views of the same retained bodies.

use std::collections::BTreeSet;

use collective_host::{
    AccessGrantResolver, ConflictAccess, ConflictAudit, HeadResolution, HistoryIndexOptions,
    HistoryIndexWalkOptions, HistoryWalkOptions, ReaderRoster, ResolutionOptions, RosterResolver,
};
use collective_object::{
    AccessEnvelope, CoreFormat, DRAFT_AEAD_NONCE_LEN, FaultAttribution, ObjectError,
    decrypt_draft_aead_v1, encrypt_draft_aead_v1,
};

use super::*;

async fn publish(host: &Host, plan: &HeadResolution, access: ConflictAccess<'_>) -> SignedHead {
    let head = signed(plan.head_params(), 10);
    host.publish_head_resolution(plan, &head, &Verify, access, async |installed| {
        assert_eq!(installed, &head);
        let state = host
            .collection_state(head.collection_id(), &Verify)
            .await
            .unwrap();
        assert_eq!(state.active_readable_head.as_ref(), Some(&head));
        assert_eq!(state.superseded.len(), 1);
        Ok(Vec::new())
    })
    .await
    .unwrap();
    head
}

async fn audit(host: &Host, id: &CollectionId, access: ConflictAccess<'_>) -> ConflictAudit {
    let state = host.collection_state(id, &Verify).await.unwrap();
    assert_eq!(state.superseded.len(), 1);
    host.audit_conflict_resolution(&state.superseded[0], &Verify, access)
        .await
        .unwrap()
}

async fn remove(f: &Fixture, cid: &Cid) {
    f.store.unpin_object(cid).await.unwrap();
    f.store.delete_object(cid).await.unwrap();
    f.store.flush().await.unwrap();
}

async fn index(host: &Host, label: u8) -> Cid {
    host.write_rolling_history_index(
        vec![Cid::from_draft_sha256(&[label])],
        1,
        &HistoryIndexOptions::new(),
    )
    .await
    .unwrap()
    .cid
}

#[test]
fn metadata_only_reconciliation_keeps_every_body_until_explicit_acknowledgment() {
    run(async {
        let mut f = Fixture::new();
        f.genesis = Epoch::with_keys(None, 1, 2, 10..=13);
        f.bounds.max_history_index_entries = 1;
        let host = f.join().await;
        let p = &f.genesis;
        let id = &p.id;
        let saved = save(&host, None, "heartbeat", &CommitOptions::new()).await;
        let prev = p.head(1, saved.target_cid(), None, 10);
        host.accept_head(id, &prev, &Verify).await.unwrap();
        host.promote_readable_head(id, &Verify, None).await.unwrap();
        let mut a = p.params(2, saved.target_cid(), Some(&prev));
        a.history_index = Some(index(&host, 1).await);
        a.valid_until = Some(199);
        let mut b = p.params(2, saved.target_cid(), None);
        b.history_index = Some(index(&host, 2).await);
        let mut c = p.params(2, saved.target_cid(), Some(&prev));
        c.issued_at = Some(120);
        c.valid_until = Some(132);
        let heads = [signed(a.clone(), 10), signed(b, 11), signed(c, 12)];
        observe_conflict(&host, &heads[..2]).await;
        let public = ConflictAccess::default();
        let options = ResolutionOptions::default();
        let stale = host
            .prepare_head_resolution(id, &Verify, public, &options)
            .await
            .unwrap();
        for extra in [heads[2].clone(), signed(a, 13)] {
            assert_eq!(
                host.accept_head(id, &extra, &Verify).await,
                Err(CollectionStateError::Head(HeadRejection::Conflict))
            );
        }
        assert_eq!(
            host.publish_head_resolution(
                &stale,
                &signed(stale.head_params(), 10),
                &Verify,
                public,
                must_not_advertise
            )
            .await,
            Err(CollectionStateError::StaleResolution)
        );
        let host = f.restart();
        let expected = host
            .collection_state(id, &Verify)
            .await
            .unwrap()
            .head_conflict
            .unwrap();
        assert_eq!(expected.candidates().len(), 3);
        for head in &heads {
            let retained = expected
                .candidates()
                .iter()
                .find(|c| c.head_hash == p.hash(head))
                .unwrap();
            assert_eq!(
                collective_object::encode_signed_head_body(&retained.head),
                collective_object::encode_signed_head_body(head)
            );
            if head == &heads[0] {
                assert_eq!(
                    retained.verified_signers,
                    [publisher(10), publisher(13)].into()
                );
            }
        }
        let plan = host
            .prepare_head_resolution(id, &Verify, public, &options)
            .await
            .unwrap();
        assert_eq!(plan.commits_written(), 0);
        let params = plan.head_params();
        assert_eq!(&params.target_cid, saved.target_cid());
        assert_eq!(
            (params.seq, params.issued_at, params.valid_until),
            (3, Some(120), Some(199))
        );
        let history = host
            .walk_history_index(
                params.history_index.as_ref().unwrap(),
                &HistoryIndexWalkOptions::new(),
            )
            .await
            .unwrap();
        assert_eq!(history.pages.len(), 2);
        assert_eq!(
            history.entries.into_iter().collect::<BTreeSet<_>>(),
            [Cid::from_draft_sha256(&[1]), Cid::from_draft_sha256(&[2])].into()
        );
        let mut changed = params;
        changed.valid_until = None;
        assert_eq!(
            host.publish_head_resolution(
                &plan,
                &signed(changed, 10),
                &Verify,
                public,
                must_not_advertise
            )
            .await,
            Err(CollectionStateError::StaleResolution)
        );
        let successor = publish(&host, &plan, public).await;
        let later = p.head(4, saved.target_cid(), Some(&successor), 10);
        host.accept_head(id, &later, &Verify).await.unwrap();
        let host = f.restart();
        let report = audit(&host, id, public).await;
        assert!(report.warnings().is_empty(), "{report}");
        assert_eq!(report.conflict().superseded_by, successor);
        assert_eq!(report.conflict().candidates, expected.candidates());
        let host = f.restart();
        host.acknowledge_conflict_audit(&report, &Verify)
            .await
            .unwrap();
        let state = f.restart().collection_state(id, &Verify).await.unwrap();
        assert!(state.superseded.is_empty());
        assert_eq!(state.latest_verified_head, Some(later));
        assert!(f.network.recorded_calls().is_empty());
    });
}

#[test]
fn reader_warns_for_each_regressed_deadline_and_dropped_or_unverifiable_archive() {
    run(async {
        for omit in [false, true] {
            let f = Fixture::new();
            let p = &f.genesis;
            let id = &p.id;
            let host = f.join().await;
            let saved = save(&host, None, "same tip", &CommitOptions::new()).await;
            let mut heads = Vec::new();
            for i in 0..3 {
                let mut params = p.params(1, saved.target_cid(), None);
                params.history_index = Some(index(&host, i).await);
                params.issued_at = Some(110 + u64::from(i));
                params.valid_until = Some(200 + u64::from(i));
                heads.push(signed(params, 10 + i));
            }
            observe_conflict(&host, &heads).await;
            let mut params = p.params(2, saved.target_cid(), None);
            if omit {
                params.valid_until = None;
                params.issued_at = None;
            } else {
                params.history_index = heads[0].history_index().cloned();
            }
            let successor = signed(params, 10);
            host.accept_head(id, &successor, &Verify).await.unwrap();
            remove(&f, heads[2].history_index().unwrap()).await;
            let host = f.restart();
            let err = host
                .promote_readable_head(id, &Verify, None)
                .await
                .unwrap_err();
            assert!(err.to_string().contains("CONFLICT RESOLUTION WARNING"));
            let (active, reviews) = host
                .promote_readable_head_with_audits(id, &Verify, ConflictAccess::default())
                .await
                .unwrap();
            assert_eq!(active, successor);
            let report = &reviews[0];
            for (i, head) in heads.iter().enumerate() {
                let fields: BTreeSet<_> = report
                    .warnings()
                    .iter()
                    .filter(|w| w.head_hash == p.hash(head))
                    .map(|w| w.field)
                    .collect();
                assert!(fields.contains("valid_until") && fields.contains("issued_at"));
                assert_eq!(fields.contains("history_index"), omit || i != 0);
                assert!(report.to_string().contains(&p.hash(head).to_hex()));
            }
            assert!(report.to_string().contains("unverifiable"));
            assert_eq!(
                f.restart()
                    .collection_state(id, &Verify)
                    .await
                    .unwrap()
                    .superseded
                    .len(),
                1
            );
        }
    });
}

#[test]
fn direct_merge_elides_only_proven_ancestors_and_omitted_tips_are_named() {
    run(async {
        for omit in [false, true] {
            let mut f = Fixture::new();
            f.bounds.max_commit_parents = 2;
            let host = f.join().await;
            let p = &f.genesis;
            let options = CommitOptions::new();
            let a = save(&host, None, "base", &options).await;
            let b = save(&host, None, "second", &options).await;
            let c = save(&host, Some(a.target_cid()), "third", &options).await;
            let heads = [
                p.head(1, a.target_cid(), None, 10),
                p.head(1, b.target_cid(), None, 11),
                p.head(1, c.target_cid(), None, 12),
            ];
            observe_conflict(&host, &heads).await;
            let public = ConflictAccess::default();
            if omit {
                let partial = save(&host, Some(a.target_cid()), "lost two", &options).await;
                host.accept_head(&p.id, &p.head(2, partial.target_cid(), None, 10), &Verify)
                    .await
                    .unwrap();
                let report = audit(&f.restart(), &p.id, public).await;
                assert_eq!(report.warnings().len(), 2);
                for head in &heads[1..] {
                    let warning = report
                        .warnings()
                        .iter()
                        .find(|w| w.head_hash == p.hash(head))
                        .unwrap();
                    assert_eq!(warning.field, "commit_ancestry");
                    assert_eq!(&warning.target_cid, head.target_cid());
                    assert_eq!(warning.commit_cid.as_ref(), Some(head.target_cid()));
                    assert!(
                        warning
                            .to_string()
                            .contains(&format!("commit_cid={}", head.target_cid()))
                    );
                }
            } else {
                let options = ResolutionOptions {
                    merged_data_root: Some(c.commit.data_root().clone()),
                    ..Default::default()
                };
                let plan = host
                    .prepare_head_resolution(&p.id, &Verify, public, &options)
                    .await
                    .unwrap();
                assert_eq!(plan.commits_written(), 1);
                let merged = host
                    .read_commit(&ObjectRef::public(plan.commit_cid().clone()))
                    .await
                    .unwrap();
                let parents: BTreeSet<_> = merged
                    .commit
                    .parents()
                    .iter()
                    .map(CommitParentRef::cid)
                    .collect();
                assert_eq!(parents, [b.target_cid(), c.target_cid()].into());
                publish(&host, &plan, public).await;
                let report = audit(&f.restart(), &p.id, public).await;
                assert!(report.warnings().is_empty(), "{report}");
            }
            assert!(f.network.recorded_calls().is_empty());
        }
    });
}

#[test]
fn audit_limits_staging_hops_and_acknowledges_only_the_reviewed_position() {
    run(async {
        let mut f = Fixture::new();
        f.bounds.max_commit_parents = 2;
        let host = f.join().await;
        let p = &f.genesis;
        let options = CommitOptions::new();
        let a = save(&host, None, "a", &options).await;
        let b = save(&host, None, "b", &options).await;
        let c = save(&host, None, "c", &options).await;
        let heads = [
            p.head(1, a.target_cid(), None, 10),
            p.head(1, b.target_cid(), None, 11),
            p.head(1, c.target_cid(), None, 12),
        ];
        observe_conflict(&host, &heads).await;
        let pair = |x: &PublishedCommit, y: &PublishedCommit| {
            vec![
                CommitParentRef::bare(x.target_cid().clone()),
                CommitParentRef::bare(y.target_cid().clone()),
            ]
        };
        let ab = host
            .commit_edition(pair(&a, &b), a.commit.data_root().clone(), "ab", &options)
            .await
            .unwrap();
        let extra = save(&host, Some(ab.target_cid()), "unnecessary layer", &options).await;
        let deep = host
            .commit_edition(
                pair(&extra, &c),
                c.commit.data_root().clone(),
                "deep",
                &options,
            )
            .await
            .unwrap();
        let next = p.head(2, deep.target_cid(), None, 10);
        f.store
            .set_budget(f.store.usage_snapshot().live_bytes())
            .unwrap();
        assert!(matches!(
            host.accept_head(&p.id, &next, &Verify).await,
            Err(CollectionStateError::Storage(PublishError::LocalStore(
                LocalStoreError::CapacityExceeded { .. }
            )))
        ));
        let state = host.collection_state(&p.id, &Verify).await.unwrap();
        assert_eq!(state.head_conflict.as_ref().unwrap().candidates().len(), 3);
        assert_eq!(state.local_head_pos(), Some(heads[0].position()));
        f.store.set_budget(u64::MAX).unwrap();
        let mut heartbeat = p.params(2, deep.target_cid(), None);
        heartbeat.valid_until = Some(130);
        observe_conflict(&host, &[next, signed(heartbeat.clone(), 11)]).await;
        heartbeat.seq = 3;
        host.accept_head(&p.id, &signed(heartbeat, 10), &Verify)
            .await
            .unwrap();
        let host = f.restart();
        let state = host.collection_state(&p.id, &Verify).await.unwrap();
        assert_eq!(state.superseded.len(), 2);
        let public = ConflictAccess::default();
        let second = host
            .audit_conflict_resolution(&state.superseded[1], &Verify, public)
            .await
            .unwrap();
        assert!(second.warnings().is_empty(), "{second}");
        host.acknowledge_conflict_audit(&second, &Verify)
            .await
            .unwrap();
        let first = audit(&f.restart(), &p.id, public).await;
        assert_eq!(first.warnings().len(), 2, "{first}");
        assert_eq!(
            first
                .warnings()
                .iter()
                .map(|w| &w.target_cid)
                .collect::<BTreeSet<_>>(),
            [a.target_cid(), b.target_cid()].into()
        );
    });
}

// A test-only encrypted editor view. Each nonzero reader handle has a
// matching draft slot key. The host never interprets these roster bytes.
struct Editor;

fn key(id: u8) -> ObjectKey {
    ObjectKey::from_array([id; 32])
}

fn membership(nonce: u8, members: &[u8], revoked: &[u8]) -> (ReaderRoster, PublishAccessEnvelope) {
    let bytes = [members, &[0], revoked].concat();
    let roster =
        encrypt_draft_aead_v1(&key(99), [nonce; DRAFT_AEAD_NONCE_LEN], b"editor", &bytes).unwrap();
    let spec = PublishAccessEnvelope::for_draft_recipients(members.iter().copied().map(key))
        .with_roster(roster);
    (
        ReaderRoster {
            members: members.iter().copied().map(u64::from).collect(),
            revoked: revoked.iter().copied().map(u64::from).collect(),
        },
        spec,
    )
}

impl RosterResolver for Editor {
    fn resolve_roster(&self, envelope: &AccessEnvelope) -> Result<ReaderRoster, ObjectError> {
        let bytes = decrypt_draft_aead_v1(&key(99), b"editor", envelope.roster().unwrap())?;
        let (members, revoked) = bytes.split_at(bytes.iter().position(|id| *id == 0).unwrap());
        assert_eq!(members.len(), envelope.slots().len());
        for id in members {
            assert!(
                DraftAccessGrantResolver::new(key(*id))
                    .resolve_envelope(envelope)?
                    .is_some()
            );
        }
        Ok(ReaderRoster {
            members: members.iter().copied().map(u64::from).collect(),
            revoked: revoked[1..].iter().copied().map(u64::from).collect(),
        })
    }
}

fn editor(grants: &DraftAccessGrantResolver) -> ConflictAccess<'_> {
    ConflictAccess {
        grants: Some(grants),
        rosters: Some(&Editor),
        grant_keyed_history: false,
    }
}

async fn wrap(host: &Host, reference: &ObjectRef, spec: PublishAccessEnvelope) -> Cid {
    let (encoded, published) = host.encode_access_envelope(reference, &spec).unwrap();
    host.write_objects([encoded], &[]).await.unwrap();
    published.cid
}

fn mixed_host(f: &Fixture) -> Host {
    Host::new(
        HostConfig::new(PeerId::new("editor"))
            .with_known_peers([PeerId::new("unscoped")])
            .with_history_format(CoreFormat::NamespacedV1)
            .with_access_envelope_format(CoreFormat::NamespacedV1),
        f.capabilities(),
    )
}

#[test]
fn resolves_and_audits_mixed_commits_and_independently_versioned_envelopes() {
    run(async {
        for private in [false, true] {
            let f = Fixture::new();
            let legacy = f.join().await;
            let host = mixed_host(&f);
            let p = &f.genesis;
            let options = if private {
                CommitOptions::new().with_encryption(ObjectEncryption::Keyed)
            } else {
                CommitOptions::new()
            };
            let old = save(&legacy, None, "original", &options).await;
            let raw =
                include_bytes!("../../../../spec/vectors/draft-entity-v0/valid/address-v1.bin");
            let root = ObjectRef::public(Cid::from_draft_sha256(raw));
            f.store
                .put_object(root.cid(), Arc::from(raw.as_slice()))
                .await
                .unwrap();
            let new = host
                .commit_edition(vec![], root.clone(), "new", &options)
                .await
                .unwrap();
            let grants = DraftAccessGrantResolver::new(key(1));
            let (targets, access) = if private {
                // Each envelope wraps a commit in the opposite layout.
                let a = wrap(&host, &old.commit_ref, membership(1, &[1, 2], &[]).1).await;
                let b = wrap(&legacy, &new.commit_ref, membership(2, &[1, 3], &[]).1).await;
                ([a, b], editor(&grants))
            } else {
                (
                    [old.target_cid().clone(), new.target_cid().clone()],
                    ConflictAccess::default(),
                )
            };
            observe_conflict(
                &host,
                &[
                    p.head(1, &targets[0], None, 10),
                    p.head(1, &targets[1], None, 11),
                ],
            )
            .await;
            let merge = ResolutionOptions {
                merged_data_root: Some(root.clone()),
                membership: private.then(|| membership(3, &[1, 2, 3], &[])),
                ..Default::default()
            };
            if private {
                let outsider = DraftAccessGrantResolver::new(key(4));
                assert!(matches!(
                    host.prepare_head_resolution(&p.id, &Verify, editor(&outsider), &merge)
                        .await,
                    Err(CollectionStateError::Storage(PublishError::Object(
                        ObjectError::MissingPermission
                    )))
                ));
            }
            let plan = host
                .prepare_head_resolution(&p.id, &Verify, access, &merge)
                .await
                .unwrap();
            let head = publish(&host, &plan, access).await;
            let read = if private {
                let resolved = host
                    .resolve_access_envelope(head.target_cid(), &grants)
                    .await
                    .unwrap();
                assert_eq!(resolved.envelope.format(), CoreFormat::NamespacedV1);
                assert_eq!(resolved.envelope.target_cid(), plan.commit_cid());
                host.read_commit_via_envelope(head.target_cid(), &grants)
                    .await
                    .unwrap()
            } else {
                host.read_commit(&ObjectRef::public(head.target_cid().clone()))
                    .await
                    .unwrap()
            };
            assert_eq!(read.encrypted, private);
            assert_eq!(read.commit.format(), CoreFormat::NamespacedV1);
            assert_eq!(read.commit.data_root(), &root);
            let parents: BTreeSet<_> = read
                .commit
                .parents()
                .iter()
                .map(CommitParentRef::cid)
                .collect();
            assert_eq!(parents, [old.commit_ref.cid(), new.commit_ref.cid()].into());
            assert!(!read.commit.has_keyed_parents());
            let report = audit(&host, &p.id, access).await;
            assert!(report.warnings().is_empty(), "{report}");
            assert!(f.network.recorded_calls().is_empty());
        }
    });
}

async fn metadata_conflict(host: &Host, p: &Epoch, cid: &Cid) {
    let mut later = p.params(1, cid, None);
    later.valid_until = Some(155);
    observe_conflict(host, &[p.head(1, cid, None, 10), signed(later, 11)]).await;
}

#[test]
fn conflict_targets_reject_unrecognized_identities_and_invalid_fields_before_grants() {
    run(async {
        let cases: &[&[u8]] = &[
            include_bytes!(
                "../../../../spec/vectors/draft-namespaced-access-envelope-v0/malformed/tag-shaped-uuid.bin"
            ),
            include_bytes!(
                "../../../../spec/vectors/draft-namespaced-access-envelope-v0/malformed/unknown-version.bin"
            ),
            include_bytes!(
                "../../../../spec/vectors/draft-namespaced-access-envelope-v0/malformed/truncated-uuid.bin"
            ),
            include_bytes!(
                "../../../../spec/vectors/draft-namespaced-access-envelope-v0/malformed/keyed-target.bin"
            ),
            include_bytes!(
                "../../../../spec/vectors/draft-namespaced-access-envelope-v0/malformed/substituted-links.bin"
            ),
        ];
        for &raw in cases {
            let f = Fixture::new();
            let blind = f.join().await;
            let cid = Cid::from_draft_sha256(raw);
            f.store.put_object(&cid, Arc::from(raw)).await.unwrap();
            f.store.flush().await.unwrap();
            assert_eq!(
                blind
                    .fetch_object_bytes(&cid)
                    .await
                    .unwrap()
                    .raw_bytes
                    .as_ref(),
                raw
            );
            let host = mixed_host(&f);
            metadata_conflict(&host, &f.genesis, &cid).await;
            let error = host
                .prepare_head_resolution(
                    &f.genesis.id,
                    &Verify,
                    ConflictAccess::default(),
                    &ResolutionOptions::default(),
                )
                .await
                .unwrap_err();
            let CollectionStateError::Target(ReadError::Object {
                cid: failed,
                source,
                ..
            }) = error
            else {
                panic!("unexpected target failure: {error}");
            };
            assert_eq!(failed, cid);
            assert_eq!(source.fault_attribution(), FaultAttribution::PostCid);
            // The standalone reader is checked against each vector's exact error.
            let expected = CoreFormat::NamespacedV1
                .decode_access_envelope_object(&cid, raw, 1, &OBJECTS, DRAFT)
                .unwrap_err();
            assert_eq!(source, expected);
            assert!(f.network.recorded_calls().is_empty());
        }
    });
}

#[test]
fn a_namespaced_envelope_cannot_turn_a_plaintext_commit_into_a_private_one() {
    run(async {
        let f = Fixture::new();
        let legacy = f.join().await;
        let host = mixed_host(&f);
        let public = save(&legacy, None, "public", &CommitOptions::new()).await;
        let false_grant = ObjectRef::keyed(public.target_cid().clone(), key(7));
        let wrapped = wrap(&host, &false_grant, membership(1, &[1], &[]).1).await;
        metadata_conflict(&host, &f.genesis, &wrapped).await;
        let grants = DraftAccessGrantResolver::new(key(1));
        assert!(matches!(
            host.prepare_head_resolution(
                &f.genesis.id, &Verify, editor(&grants), &ResolutionOptions::default()
            ).await,
            Err(CollectionStateError::Target(ReadError::Object {
                cid, source: ObjectError::ReferenceCodecMismatch, ..
            })) if &cid == public.target_cid()
        ));
        assert!(f.network.recorded_calls().is_empty());
    });
}

#[test]
fn envelope_only_variants_rewrap_only_when_rosters_and_keyed_history_permit_it() {
    run(async {
        for (revoke, withhold) in [(false, false), (true, false), (false, true)] {
            let f = Fixture::new();
            let host = f.join().await;
            let p = &f.genesis;
            let old = save(
                &host,
                None,
                "private",
                &CommitOptions::new().with_encryption(ObjectEncryption::Keyed),
            )
            .await;
            let parent = CommitParentRef::keyed(
                old.commit_ref.cid().clone(),
                old.commit_ref.key().unwrap().clone(),
            );
            let tip = host
                .commit_edition(
                    vec![parent],
                    old.commit.data_root().clone(),
                    "keyed history",
                    &CommitOptions::new(),
                )
                .await
                .unwrap();
            let mut heads = Vec::new();
            for i in 0..3 {
                let cid = wrap(&host, &tip.commit_ref, membership(i, &[1, 2 + i], &[]).1).await;
                let mut params = p.params(1, &cid, None);
                params.valid_until = Some(150 + u64::from(i));
                heads.push(signed(params, 10 + i));
            }
            observe_conflict(&host, &heads).await;
            let host = f.restart();
            let grants = DraftAccessGrantResolver::new(key(1));
            let access = ConflictAccess {
                grant_keyed_history: !withhold,
                ..editor(&grants)
            };
            let mut options = ResolutionOptions {
                membership: Some(membership(4, &[1, 2, 3], &[])),
                ..Default::default()
            };
            assert!(matches!(
                host.prepare_head_resolution(&p.id, &Verify, access, &options)
                    .await,
                Err(CollectionStateError::InvalidResolution(_))
            ));
            options.membership = Some(if revoke {
                membership(5, &[1, 2, 3], &[4])
            } else {
                membership(5, &[1, 2, 3, 4], &[])
            });
            let plan = host
                .prepare_head_resolution(&p.id, &Verify, access, &options)
                .await
                .unwrap();
            let fresh = revoke || withhold;
            assert_eq!(plan.commits_written(), usize::from(fresh));
            assert_eq!(plan.commit_cid() != tip.commit_ref.cid(), fresh);
            let merged = publish(&host, &plan, access).await;
            assert_eq!(merged.valid_until(), Some(152));
            let host = f.restart();
            let read = host
                .read_commit_via_envelope(merged.target_cid(), &grants)
                .await
                .unwrap();
            assert!(read.encrypted);
            assert_eq!(read.commit.data_root(), tip.commit.data_root());
            if fresh {
                assert_eq!(
                    read.commit.parents(),
                    &[CommitParentRef::bare(tip.commit_ref.cid().clone())]
                );
                let resolved = host
                    .resolve_access_envelope(merged.target_cid(), &grants)
                    .await
                    .unwrap();
                assert_ne!(resolved.root_ref.key(), tip.commit_ref.key());
                assert_ne!(resolved.root_ref.key(), old.commit_ref.key());
                if revoke {
                    let removed = DraftAccessGrantResolver::new(key(4));
                    assert!(
                        removed
                            .resolve_envelope(&resolved.envelope)
                            .unwrap()
                            .is_none()
                    );
                }
            }
            let report = audit(&host, &p.id, access).await;
            assert!(report.warnings().is_empty(), "{report}");
            let reader = ConflictAccess {
                rosters: None,
                ..access
            };
            let unverified = audit(&host, &p.id, reader).await;
            assert_eq!(
                unverified
                    .warnings()
                    .iter()
                    .filter(|w| w.field == "roster")
                    .count(),
                heads.len()
            );
            assert!(f.network.recorded_calls().is_empty());
        }
    });
}

#[test]
fn dropped_revocation_missing_envelope_and_mixed_metadata_are_not_silent() {
    run(async {
        let mut f = Fixture::new();
        f.genesis = Epoch::with_keys(None, 1, 2, 10..=13);
        let host = f.join().await;
        let p = &f.genesis;
        let tip = save(
            &host,
            None,
            "private",
            &CommitOptions::new().with_encryption(ObjectEncryption::Keyed),
        )
        .await;
        let a = wrap(&host, &tip.commit_ref, membership(1, &[1, 2], &[]).1).await;
        let b = wrap(&host, &tip.commit_ref, membership(2, &[1, 3], &[2]).1).await;
        let c = wrap(&host, &tip.commit_ref, membership(3, &[1, 4], &[]).1).await;
        let mut variant = p.params(1, &b, None);
        variant.valid_until = Some(300);
        variant.history_index = Some(index(&host, 9).await);
        let heads = [
            p.head(1, &a, None, 10),
            p.head(1, &b, None, 11),
            p.head(1, &c, None, 12),
            signed(variant, 13),
        ];
        observe_conflict(&host, &heads).await;
        let grants = DraftAccessGrantResolver::new(key(1));
        let access = editor(&grants);
        let options = ResolutionOptions {
            membership: Some(membership(4, &[1, 2, 3, 4], &[])),
            ..Default::default()
        };
        assert!(matches!(
            host.prepare_head_resolution(&p.id, &Verify, access, &options)
                .await,
            Err(CollectionStateError::InvalidResolution(_))
        ));
        host.accept_head(&p.id, &p.head(2, &a, None, 10), &Verify)
            .await
            .unwrap();
        remove(&f, &c).await;
        let report = audit(&f.restart(), &p.id, access).await;
        let fields = |i| {
            report
                .warnings()
                .iter()
                .filter(|w| w.head_hash == p.hash(&heads[i]))
                .map(|w| w.field)
                .collect::<BTreeSet<_>>()
        };
        for i in [1, 3] {
            assert!(fields(i).contains("roster.revocations"));
            assert!(fields(i).contains("roster.enrollments"));
        }
        assert!(fields(2).contains("access_envelope") && fields(2).contains("roster"));
        assert!(fields(3).contains("valid_until") && fields(3).contains("history_index"));
        assert!(
            report
                .to_string()
                .contains(&format!("target_cid={c} commit_cid=unknown"))
        );
        assert!(f.network.recorded_calls().is_empty());
    });
}

#[test]
fn bounded_private_tree_reveals_only_new_stage_keys_and_audits_missing_subtrees() {
    run(async {
        let mut f = Fixture::new();
        f.genesis = Epoch::with_keys(None, 1, 2, 10..=14);
        f.bounds.max_commit_parents = 2;
        let host = f.join().await;
        let p = &f.genesis;
        let mut tips = BTreeSet::new();
        let mut heads = Vec::new();
        for i in 0..5 {
            let spec = if i == 4 {
                membership(i, &[1], &[2])
            } else {
                membership(i, &[1, 2], &[])
            };
            let options = CommitOptions::new()
                .with_encryption(ObjectEncryption::Keyed)
                .with_access_envelope(spec.1);
            let tip = save(&host, None, &format!("tip {i}"), &options).await;
            tips.insert(tip.commit_ref.cid().clone());
            heads.push(p.head(1, tip.target_cid(), None, 10 + i));
        }
        observe_conflict(&host, &heads).await;
        let root = host
            .write_object(
                &[],
                b"merged dataset",
                CompressionCodec::NONE,
                ObjectEncryption::Keyed,
                false,
            )
            .await
            .unwrap()
            .object_ref;
        let grants = DraftAccessGrantResolver::new(key(1));
        let access = ConflictAccess {
            grant_keyed_history: true,
            ..editor(&grants)
        };
        let options = ResolutionOptions {
            merged_data_root: Some(root.clone()),
            membership: Some(membership(6, &[1], &[2])),
            message: "combine".into(),
        };
        let before = f.store.durable_object_cids();
        f.store
            .set_budget(f.store.usage_snapshot().live_bytes() + 500)
            .unwrap();
        assert!(matches!(
            host.prepare_head_resolution(&p.id, &Verify, access, &options)
                .await,
            Err(CollectionStateError::Storage(PublishError::LocalStore(
                LocalStoreError::CapacityExceeded { .. }
            )))
        ));
        assert_eq!(
            f.store
                .list_object_cids()
                .await
                .unwrap()
                .into_iter()
                .collect::<BTreeSet<_>>(),
            before
        );
        f.store.set_budget(u64::MAX).unwrap();
        let plan = host
            .prepare_head_resolution(&p.id, &Verify, access, &options)
            .await
            .unwrap();
        assert_eq!(plan.staging_commits().len(), 3);
        assert!(
            plan.staging_commits()
                .iter()
                .all(|cid| f.store.contains_durable_object(cid))
        );
        assert_eq!(
            host.collection_state(&p.id, &Verify)
                .await
                .unwrap()
                .local_head_pos(),
            Some(HeadPosition::new(0, 1))
        );
        assert!(host.tracked_roots().is_empty());
        let merged = publish(&f.restart(), &plan, access).await;
        let host = f.restart();
        let walk = host
            .walk_commit_history_via_envelope(
                merged.target_cid(),
                &grants,
                &HistoryWalkOptions::new(),
            )
            .await
            .unwrap();
        assert_eq!(walk.entries.len(), 4);
        assert_eq!(walk.entries.iter().map(|e| e.depth).max(), Some(2));
        assert_eq!(
            walk.missing_permission_parents()
                .into_iter()
                .cloned()
                .collect::<BTreeSet<_>>(),
            tips
        );
        for entry in &walk.entries {
            assert!(entry.encrypted);
            assert_eq!(entry.commit.data_root(), &root);
            assert_eq!(entry.commit.parents().len(), 2);
            assert_ne!(
                entry.commit.parents()[0].cid(),
                entry.commit.parents()[1].cid()
            );
            for parent in entry.commit.parents() {
                assert_eq!(parent.is_bare(), tips.contains(parent.cid()));
                assert_eq!(
                    parent.is_keyed(),
                    plan.staging_commits().contains(parent.cid())
                );
            }
        }
        let report = audit(&host, &p.id, access).await;
        assert!(report.warnings().is_empty(), "{report}");
        let missing = &plan.staging_commits()[0];
        remove(&f, missing).await;
        let report = audit(&f.restart(), &p.id, access).await;
        assert_eq!(report.warnings().len(), 2, "{report}");
        for w in report.warnings() {
            assert_eq!(w.field, "commit_ancestry");
            assert!(w.reason.contains(&missing.to_string()));
            assert!(tips.contains(w.commit_cid.as_ref().unwrap()));
        }
        assert!(f.network.recorded_calls().is_empty());
    });
}

#[test]
fn audit_verifies_bare_parent_private_merge_when_retired_tip_commit_is_unavailable() {
    run(async {
        for omit in [false, true] {
            let f = Fixture::new();
            let host = f.join().await;
            let p = &f.genesis;
            let c1 = save(
                &host,
                None,
                "branch one",
                &CommitOptions::new()
                    .with_encryption(ObjectEncryption::Keyed)
                    .with_access_envelope(membership(1, &[1, 2], &[]).1),
            )
            .await;
            let c2 = save(
                &host,
                None,
                "branch two",
                &CommitOptions::new()
                    .with_encryption(ObjectEncryption::Keyed)
                    .with_access_envelope(membership(2, &[1, 2], &[]).1),
            )
            .await;
            let heads = [
                p.head(1, c1.target_cid(), None, 10),
                p.head(1, c2.target_cid(), None, 11),
            ];
            observe_conflict(&host, &heads).await;
            let root = host
                .write_object(
                    &[],
                    b"merged private dataset",
                    CompressionCodec::NONE,
                    ObjectEncryption::Keyed,
                    false,
                )
                .await
                .unwrap()
                .object_ref;
            let existing = DraftAccessGrantResolver::new(key(1));
            let access = editor(&existing);
            let reconciled = membership(3, &[1, 3], &[2]);
            if omit {
                let partial = host
                    .commit_edition(
                        vec![CommitParentRef::bare(c1.commit_ref.cid().clone())],
                        root,
                        "omits second branch",
                        &CommitOptions::new()
                            .with_encryption(ObjectEncryption::Keyed)
                            .with_access_envelope(reconciled.1),
                    )
                    .await
                    .unwrap();
                host.accept_head(&p.id, &p.head(2, partial.target_cid(), None, 10), &Verify)
                    .await
                    .unwrap();
            } else {
                let options = ResolutionOptions {
                    merged_data_root: Some(root),
                    membership: Some(reconciled),
                    message: "complete bare-parent merge".into(),
                };
                let plan = host
                    .prepare_head_resolution(&p.id, &Verify, access, &options)
                    .await
                    .unwrap();
                publish(&host, &plan, access).await;
            }
            // Pre-merge commits are not retained by visible links; E_1 stays local.
            remove(&f, c1.commit_ref.cid()).await;
            let host = f.restart();
            let report = audit(&host, &p.id, access).await;
            if omit {
                assert_eq!(report.warnings().len(), 1, "{report}");
                let warning = &report.warnings()[0];
                assert_eq!(warning.head_hash, p.hash(&heads[1]));
                assert_eq!(&warning.target_cid, heads[1].target_cid());
                assert_eq!(warning.commit_cid.as_ref(), Some(c2.commit_ref.cid()));
                assert_eq!(warning.field, "commit_ancestry");
                assert!(warning.reason.contains("omitted"), "{warning}");
                let err = host
                    .promote_readable_head(&p.id, &Verify, Some(&existing))
                    .await
                    .unwrap_err();
                assert!(err.to_string().contains("CONFLICT RESOLUTION WARNING"));
            } else {
                assert!(report.warnings().is_empty(), "{report}");
                let enrolled = DraftAccessGrantResolver::new(key(3));
                let enrolled_report = audit(&host, &p.id, editor(&enrolled)).await;
                assert!(enrolled_report.warnings().is_empty(), "{enrolled_report}");
            }
            assert!(f.network.recorded_calls().is_empty());
        }
    });
}

#[test]
fn private_conflict_resolves_across_policy_rotation_with_clean_audit() {
    run(async {
        let f = Fixture::new();
        let host = f.join().await;
        let p0 = &f.genesis;
        let id = &p0.id;
        let base = save(
            &host,
            None,
            "base private",
            &CommitOptions::new()
                .with_encryption(ObjectEncryption::Keyed)
                .with_access_envelope(membership(0, &[1, 2], &[]).1),
        )
        .await;
        let prev = p0.head(1, base.target_cid(), None, 10);
        host.accept_head(id, &prev, &Verify).await.unwrap();
        let grants = DraftAccessGrantResolver::new(key(1));
        host.promote_readable_head(id, &Verify, Some(&grants))
            .await
            .unwrap();

        let c1 = save(
            &host,
            Some(base.commit_ref.cid()),
            "private branch one",
            &CommitOptions::new()
                .with_encryption(ObjectEncryption::Keyed)
                .with_access_envelope(membership(1, &[1, 2], &[]).1),
        )
        .await;
        let c2 = save(
            &host,
            Some(base.commit_ref.cid()),
            "private branch two",
            &CommitOptions::new()
                .with_encryption(ObjectEncryption::Keyed)
                .with_access_envelope(membership(2, &[1, 3], &[2]).1),
        )
        .await;
        let mut h1 = p0.params(2, c1.target_cid(), Some(&prev));
        h1.valid_until = Some(210);
        let mut h2 = p0.params(2, c2.target_cid(), Some(&prev));
        h2.valid_until = Some(240);
        let heads = [signed(h1, 10), signed(h2, 11)];
        observe_conflict(&host, &heads).await;

        let p1 = Epoch::new(Some(p0), 3);
        let cert = p1.endorse(&[1, 2]);
        host.accept_policy_chain(
            id,
            PolicyChainInput::new(&p0.raw, &[p1.step(&cert)]),
            &Verify,
        )
        .await
        .unwrap();
        let host = f.restart();

        let root = host
            .write_object(
                &[],
                b"reconciled across epoch",
                CompressionCodec::NONE,
                ObjectEncryption::Keyed,
                false,
            )
            .await
            .unwrap()
            .object_ref;
        let access = editor(&grants);
        let options = ResolutionOptions {
            merged_data_root: Some(root.clone()),
            membership: Some(membership(4, &[1, 3], &[2])),
            message: "resolve after policy rotation".into(),
        };
        let plan = host
            .prepare_head_resolution(id, &Verify, access, &options)
            .await
            .unwrap();
        let params = plan.head_params();
        assert_eq!(params.policy_seq, p1.seq);
        assert_eq!(params.policy_cid, p1.cid);
        assert_eq!(params.seq, 3);
        assert_eq!(params.prev_head_hash, None);
        assert_eq!(params.valid_until, Some(240));

        let merged = signed(params, 20);
        host.publish_head_resolution(&plan, &merged, &Verify, access, async |installed| {
            assert_eq!(installed, &merged);
            Ok(Vec::new())
        })
        .await
        .unwrap();

        let host = f.restart();
        let state = host.collection_state(id, &Verify).await.unwrap();
        assert_eq!(state.latest_verified_head.as_ref(), Some(&merged));
        assert_eq!(state.active_readable_head.as_ref(), Some(&merged));
        assert!(state.head_conflict.is_none());
        assert_eq!(state.superseded.len(), 1);

        let read = host
            .read_commit_via_envelope(merged.target_cid(), &grants)
            .await
            .unwrap();
        assert!(read.encrypted);
        assert_eq!(read.commit.data_root(), &root);
        let parents: BTreeSet<_> = read
            .commit
            .parents()
            .iter()
            .map(CommitParentRef::cid)
            .collect();
        assert_eq!(parents, [c1.commit_ref.cid(), c2.commit_ref.cid()].into());
        assert!(read.commit.parents().iter().all(CommitParentRef::is_bare));

        let report = audit(&host, id, access).await;
        assert!(report.warnings().is_empty(), "{report}");
        host.acknowledge_conflict_audit(&report, &Verify)
            .await
            .unwrap();
        assert!(
            f.restart()
                .collection_state(id, &Verify)
                .await
                .unwrap()
                .superseded
                .is_empty()
        );
        assert!(f.network.recorded_calls().is_empty());
    });
}
