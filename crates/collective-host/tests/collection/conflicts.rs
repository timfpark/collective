//! Reordering, crash recovery and operator decisions on signed evidence.

use collective_host::ConflictAccess;
use collective_object::{
    ConflictBounds, ConflictVersion, EquivocationProof, GovernanceForkConflict,
    PolicyConflictClassification, PolicyEquivocationProof, encode_signed_head_body,
};

use super::*;

async fn endorse_chain(
    host: &Host,
    genesis: &Epoch,
    steps: &[(&Epoch, &[u8])],
) -> Result<PolicyAnchor, CollectionStateError> {
    let certs: Vec<_> = steps
        .iter()
        .map(|(epoch, keys)| epoch.endorse(keys))
        .collect();
    let input: Vec<_> = steps
        .iter()
        .zip(&certs)
        .map(|((epoch, _), cert)| epoch.step(cert))
        .collect();
    host.accept_policy_chain(
        &genesis.id,
        PolicyChainInput::new(&genesis.raw, &input),
        &Verify,
    )
    .await
}

#[test]
fn disjoint_forks_and_late_governance_overlap_require_a_permanent_local_choice() {
    run(async {
        for select_rival in [false, true] {
            let mut f = Fixture::new();
            f.genesis = Epoch::with_keys(None, 1, 1, 10..=12);
            let p = &f.genesis;
            let id = &p.id;
            let host = f.join().await;
            let a = Epoch::new(Some(p), 1);
            let b = Epoch::with_keys(Some(p), 1, 2, 30..=31);
            let c = Epoch::new(Some(p), 3);
            let a2 = Epoch::new(Some(&a), 1);
            let b2 = Epoch::new(Some(&b), 2);
            let b3 = Epoch::new(Some(&b2), 1);
            let a_path: &[(&Epoch, &[u8])] = &[(&a, &[1]), (&a2, &[1, 2])];
            let b_path: &[(&Epoch, &[u8])] = &[(&b, &[2]), (&b2, &[2, 3]), (&b3, &[1, 3])];
            endorse_chain(&host, p, a_path).await.unwrap();
            let saved = save(&host, None, "offline edition", &CommitOptions::new()).await;
            let active = a2.head(9, saved.target_cid(), None, 20);
            host.accept_head(id, &active, &Verify).await.unwrap();
            host.promote_readable_head(id, &Verify, None).await.unwrap();

            assert_eq!(
                endorse_chain(&host, p, b_path).await,
                Err(CollectionStateError::GovernanceFrozen)
            );
            assert_eq!(
                endorse_chain(&host, p, &[(&c, &[3])]).await,
                Err(CollectionStateError::GovernanceFrozen)
            );
            let host = f.restart();
            let state = host.collection_state(id, &Verify).await.unwrap();
            assert_eq!(state.policy_chain.active_policy_cid(), &a2.cid);
            assert!(!f.store.contains_durable_object(&b2.cid));
            assert!(matches!(state.governance_conflict,
                Some(PolicyConflictClassification::GovernanceFork { ref candidates, .. }) if candidates.len() == 3));
            assert!(state.quarantined_governors.is_empty());
            assert_eq!(state.active_readable_head.as_ref(), Some(&active));
            assert_eq!(
                host.trust_policy(id, &b3.cid, &Verify).await,
                Err(CollectionStateError::UntrustedPolicy)
            );
            let a3 = Epoch::new(Some(&a2), 1);
            assert_eq!(
                endorse_chain(&host, p, &[(&a, &[1]), (&a2, &[1, 2]), (&a3, &[1, 2])]).await,
                Err(CollectionStateError::GovernanceFrozen)
            );
            assert_eq!(
                host.accept_head(id, &a2.head(10, saved.target_cid(), None, 21), &Verify)
                    .await,
                Err(CollectionStateError::GovernanceFrozen)
            );
            if select_rival {
                // A late endorsement of B reveals double-signing with A.
                assert_eq!(
                    endorse_chain(&host, p, &[(&b, &[1])]).await,
                    Err(CollectionStateError::GovernanceFrozen)
                );
                let state = f.restart().collection_state(id, &Verify).await.unwrap();
                assert_eq!(state.quarantined_governors, [steward(1)].into());
                assert!(matches!(state.governance_conflict,
                    Some(PolicyConflictClassification::Equivocation { ref candidates, .. }) if candidates.len() == 3));
            }
            let host = f.restart();
            let chosen = if select_rival { &b } else { &a };
            let pin = host.trust_policy(id, &chosen.cid, &Verify).await.unwrap();
            assert_eq!(pin, PolicyAnchor::new(1, chosen.cid.clone()));
            let host = f.restart();
            let rejected = if select_rival { a_path } else { b_path };
            assert_eq!(
                endorse_chain(&host, p, rejected).await,
                Err(CollectionStateError::UntrustedPolicy)
            );
            let state = host.collection_state(id, &Verify).await.unwrap();
            assert_eq!(state.trusted_policy.as_ref(), Some(&pin));
            assert!(state.governance_conflict.is_none());
            assert_eq!(state.active_readable_head.as_ref(), Some(&active));
            assert_eq!(
                host.read_commit(&ObjectRef::public(active.target_cid().clone()))
                    .await
                    .unwrap()
                    .commit,
                saved.commit
            );
            let next = if select_rival {
                assert_eq!(state.policy_chain.active_policy_cid(), &b.cid);
                assert_eq!(state.endorsements, [b.endorse(&[1, 2])]);
                assert!(state.local_head_pos().is_none());
                b.head(1, saved.target_cid(), None, 30)
            } else {
                assert_eq!(state.local_head_pos(), Some(active.position()));
                a2.head(10, saved.target_cid(), None, 21)
            };
            host.accept_head(id, &next, &Verify).await.unwrap();
            assert_eq!(
                f.restart()
                    .promote_readable_head(id, &Verify, None)
                    .await
                    .unwrap(),
                next
            );
            assert!(f.network.recorded_calls().is_empty());
        }
    });
}

#[test]
fn a_direct_governance_proof_cannot_choose_a_branch_or_refreeze_an_operator_pin() {
    run(async {
        let mut f = Fixture::new();
        f.genesis = Epoch::with_keys(None, 1, 1, 10..=12);
        let host = f.join().await;
        let p = &f.genesis;
        let id = &p.id;
        let mut branches = [Epoch::new(Some(p), 1), Epoch::new(Some(p), 2)];
        branches.sort_by_key(|e| e.cid.clone());
        let [a, b] = branches;
        let bounds = ConflictBounds::DRAFT_DEFAULT;
        let fork = GovernanceForkConflict::new(
            ConflictVersion::DRAFT_V1,
            p.cid.clone(),
            vec![a.endorse(&[1]), b.endorse(&[2])],
            &BOUNDS,
            &bounds,
            DRAFT,
        )
        .unwrap();
        assert!(
            host.accept_governance_fork_conflict(id, &fork, &[&b.raw, &a.raw], &Verify)
                .await
                .is_err()
        );
        assert!(
            host.collection_state(id, &Verify)
                .await
                .unwrap()
                .governance_conflict
                .is_none()
        );
        host.accept_governance_fork_conflict(id, &fork, &[&a.raw, &b.raw], &Verify)
            .await
            .unwrap();
        let host = f.restart();
        assert_eq!(
            endorse_chain(&host, p, &[(&a, &[3])]).await,
            Err(CollectionStateError::GovernanceFrozen)
        );
        let proof = PolicyEquivocationProof::new(
            ConflictVersion::DRAFT_V1,
            p.cid.clone(),
            a.endorse(&[2]),
            b.endorse(&[2]),
            &BOUNDS,
            &bounds,
            DRAFT,
        )
        .unwrap();
        host.accept_policy_equivocation_proof(id, &proof, &a.raw, &b.raw, &Verify)
            .await
            .unwrap();
        let host = f.restart();
        let state = host.collection_state(id, &Verify).await.unwrap();
        assert_eq!(state.policy_chain.active_policy_cid(), &p.cid);
        assert_eq!(state.quarantined_governors, [steward(2)].into());
        host.trust_policy(id, &a.cid, &Verify).await.unwrap();
        let host = f.restart();
        assert_eq!(
            host.accept_policy_equivocation_proof(id, &proof, &a.raw, &b.raw, &Verify)
                .await,
            Err(CollectionStateError::UntrustedPolicy)
        );
        let state = host.collection_state(id, &Verify).await.unwrap();
        assert_eq!(state.endorsements, [a.endorse(&[1, 2, 3])]);
        assert!(state.governance_conflict.is_none());
    });
}

#[test]
fn publisher_overlap_is_order_independent_and_recovery_must_replace_quarantined_keys() {
    run(async {
        let mut expected = None;
        for order in [[0, 1, 2, 3, 4], [2, 1, 0, 4, 3], [3, 1, 4, 0, 2]] {
            let f = Fixture::new();
            let p = &f.genesis;
            let id = &p.id;
            let host = f.join().await;
            let saved = save(&host, None, "last clean", &CommitOptions::new()).await;
            let active = p.head(1, saved.target_cid(), None, 10);
            host.accept_head(id, &active, &Verify).await.unwrap();
            host.promote_readable_head(id, &Verify, None).await.unwrap();
            let h = |target, key| p.head(2, &Cid::from_draft_sha256(&[target]), Some(&active), key);
            let arrivals = [h(1, 10), h(2, 11), h(3, 12), h(3, 10), h(1, 11)];
            let ordered = order.map(|i| arrivals[i].clone());
            observe_conflict(&host, &ordered).await;
            let host = f.restart();
            let state = host.collection_state(id, &Verify).await.unwrap();
            assert_eq!(
                state.quarantined_publishers,
                [publisher(10), publisher(11)].into()
            );
            assert_eq!(state.active_readable_head.as_ref(), Some(&active));
            let conflict = state.head_conflict.unwrap();
            assert_eq!(conflict.candidates().len(), 3);
            assert_eq!(expected.get_or_insert_with(|| conflict.clone()), &conflict);
            assert_eq!(
                host.accept_head(id, &p.head(u64::MAX, saved.target_cid(), None, 12), &Verify)
                    .await,
                Err(CollectionStateError::Head(HeadRejection::EpochFrozen))
            );
            for invalid in [
                Epoch::new(Some(p), 7),
                Epoch::with_keys(Some(p), 1, 2, 11..=13),
            ] {
                assert_eq!(
                    endorse_chain(&host, p, &[(&invalid, &[1, 2])]).await,
                    Err(CollectionStateError::Head(HeadRejection::EpochFrozen))
                );
            }
            let recovery = Epoch::new(Some(p), 1);
            endorse_chain(&host, p, &[(&recovery, &[1, 2])])
                .await
                .unwrap();
            let host = f.restart();
            let clean = recovery.head(1, saved.target_cid(), Some(&active), 20);
            host.accept_head(id, &clean, &Verify).await.unwrap();
            let state = f.restart().collection_state(id, &Verify).await.unwrap();
            assert!(state.quarantined_publishers.is_empty());
            assert_eq!(state.latest_verified_head, Some(clean));
            assert_eq!(state.active_readable_head, Some(active));
        }
    });
}

#[test]
fn late_evidence_at_a_superseded_position_invalidates_audit_but_not_the_floor() {
    run(async {
        let f = Fixture::new();
        let p = &f.genesis;
        let id = &p.id;
        let host = f.join().await;
        let saved = save(&host, None, "active", &CommitOptions::new()).await;
        let a = p.head(3, saved.target_cid(), None, 10);
        let mut params = p.params(3, saved.target_cid(), None);
        params.valid_until = Some(125);
        let b = signed(params.clone(), 11);
        observe_conflict(&host, &[a, b]).await;
        let next = p.head(4, saved.target_cid(), None, 12);
        host.accept_head(id, &next, &Verify).await.unwrap();
        let state = host.collection_state(id, &Verify).await.unwrap();
        let audit = host
            .audit_conflict_resolution(&state.superseded[0], &Verify, ConflictAccess::default())
            .await
            .unwrap();
        assert!(matches!(
            host.accept_head(id, &signed(params, 10), &Verify).await,
            Err(CollectionStateError::Head(HeadRejection::Rollback { .. }))
        ));
        assert_eq!(
            host.acknowledge_conflict_audit(&audit, &Verify).await,
            Err(CollectionStateError::StaleResolution)
        );
        let state = host.collection_state(id, &Verify).await.unwrap();
        let audit = host
            .audit_conflict_resolution(&state.superseded[0], &Verify, ConflictAccess::default())
            .await
            .unwrap();
        host.acknowledge_conflict_audit(&audit, &Verify)
            .await
            .unwrap();

        // An independently supplied proof at an even older position also counts.
        let mut pair = [
            p.head(1, saved.target_cid(), None, 11),
            p.head(1, &Cid::from_draft_sha256(b"other"), None, 11),
        ];
        pair.sort_by_key(encode_signed_head_body);
        let [a, b] = pair;
        let proof = EquivocationProof::new(
            ConflictVersion::DRAFT_V1,
            a,
            b,
            &BOUNDS,
            &ConflictBounds::DRAFT_DEFAULT,
            DRAFT,
        )
        .unwrap();
        host.accept_equivocation_proof(id, &proof, &Verify)
            .await
            .unwrap();
        let host = f.restart();
        let state = host.collection_state(id, &Verify).await.unwrap();
        assert_eq!(state.latest_verified_head, Some(next));
        assert!(state.superseded.is_empty());
        assert_eq!(
            state.quarantined_publishers,
            [publisher(10), publisher(11)].into()
        );
        assert_eq!(
            host.accept_head(id, &p.head(5, saved.target_cid(), None, 12), &Verify)
                .await,
            Err(CollectionStateError::Head(HeadRejection::EpochFrozen))
        );
    });
}
