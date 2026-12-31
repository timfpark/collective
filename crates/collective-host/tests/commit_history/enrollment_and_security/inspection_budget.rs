//! Ancestor inspection limits for history withholding and grant-all enrollment.

use std::sync::Arc;

use collective_host::{
    Commit, CommitBounds, CommitOptions, CommitParentRef, EnrollmentError, EnrollmentHistoryPolicy,
    EnrollmentOptions, HostConfig, ObjectEncryption, PublishAccessEnvelope, RetireOptions,
    UnauthorizedHistoryAction,
};
use collective_object::{Cid, CompressionCodec, ObjectError};
use collective_storage::MemoryLocalStore;
use collective_transport::PeerId;

use crate::harness::{CountingGetStore, TestNet, block_on_ready, key_from_byte, write_sample_tree};

#[test]
fn enrollment_inspection_budget_bounds_mixed_authorized_and_unauthorized_reads() {
    let net = TestNet::new();
    let raw_store = Arc::new(MemoryLocalStore::unlimited());
    let counting_store = Arc::new(CountingGetStore::new(Arc::clone(&raw_store)));
    let host = net.host(
        HostConfig::new(PeerId::new("budget-steward")),
        95,
        Arc::clone(&counting_store),
    );

    let r_keyed = write_sample_tree(&host, ObjectEncryption::Keyed, b"budget-data").root_ref;
    let g_auth = block_on_ready(host.commit_edition(
        Vec::new(),
        r_keyed.clone(),
        "g_auth",
        &CommitOptions::new(),
    ))
    .unwrap();
    let g_unauth = block_on_ready(host.commit_edition(
        Vec::new(),
        r_keyed.clone(),
        "g_unauth",
        &CommitOptions::new(),
    ))
    .unwrap();
    let p_unauth_1 = block_on_ready(host.commit_edition(
        Vec::new(),
        r_keyed.clone(),
        "p_unauth_1",
        &CommitOptions::new(),
    ))
    .unwrap();
    let p_unauth_2 = block_on_ready(host.commit_edition(
        Vec::new(),
        r_keyed.clone(),
        "p_unauth_2",
        &CommitOptions::new(),
    ))
    .unwrap();
    let p_auth = block_on_ready(host.commit_edition(
        vec![
            CommitParentRef::keyed(
                g_auth.commit_ref.cid().clone(),
                g_auth.commit_ref.key().unwrap().clone(),
            ),
            CommitParentRef::keyed(
                g_unauth.commit_ref.cid().clone(),
                g_unauth.commit_ref.key().unwrap().clone(),
            ),
        ],
        r_keyed.clone(),
        "p_auth",
        &CommitOptions::new(),
    ))
    .unwrap();
    let tip = block_on_ready(host.commit_edition(
        vec![
            CommitParentRef::keyed(
                p_unauth_1.commit_ref.cid().clone(),
                p_unauth_1.commit_ref.key().unwrap().clone(),
            ),
            CommitParentRef::keyed(
                p_auth.commit_ref.cid().clone(),
                p_auth.commit_ref.key().unwrap().clone(),
            ),
            CommitParentRef::keyed(
                p_unauth_2.commit_ref.cid().clone(),
                p_unauth_2.commit_ref.key().unwrap().clone(),
            ),
        ],
        r_keyed.clone(),
        "mixed tip",
        &CommitOptions::new(),
    ))
    .unwrap();

    let allowed = [
        p_auth.commit_ref.cid().clone(),
        g_auth.commit_ref.cid().clone(),
    ];
    let ancestor_reads = |reads: &[Cid]| -> Vec<Cid> {
        reads
            .iter()
            .filter(|cid| *cid != tip.commit_ref.cid() && *cid != r_keyed.cid())
            .cloned()
            .collect()
    };

    // 10a. max_ancestors_checked = 0: zero ancestor reads, even for unauthorized
    //      direct parents; all direct parents classified without storage lookups.
    counting_store.clear_reads();
    let err_zero = block_on_ready(
        host.enroll_commit_readers(
            &tip.commit_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0xAA)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_unless_authorized(
                allowed.clone(),
                UnauthorizedHistoryAction::Reject,
            ))
            .with_max_ancestors_checked(0),
        ),
    )
    .unwrap_err();
    let mut expected_unauth_direct = vec![
        p_unauth_1.commit_ref.cid().clone(),
        p_unauth_2.commit_ref.cid().clone(),
    ];
    expected_unauth_direct.sort();
    assert_eq!(
        err_zero,
        EnrollmentError::HistoryWithholdingRequired {
            commit_cid: tip.commit_ref.cid().clone(),
            unauthorized_keyed_ancestors: expected_unauth_direct.clone(),
            unverified_keyed_ancestors: vec![p_auth.commit_ref.cid().clone()],
        }
    );
    assert!(ancestor_reads(&counting_store.reads()).is_empty());

    // 10b. max_ancestors_checked = 0 with AuthorBareParentCommit: fails closed
    //      into authoring a fresh Bare-parent commit with zero ancestor reads.
    counting_store.clear_reads();
    let fresh_zero = block_on_ready(
        host.enroll_commit_readers(
            &tip.commit_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0xAA)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_unless_authorized(
                allowed.clone(),
                UnauthorizedHistoryAction::AuthorBareParentCommit {
                    committed_at: None,
                    message: "budget-zero bare-parent enroll".to_owned(),
                    author: None,
                },
            ))
            .with_max_ancestors_checked(0)
            .with_record_local_tip(false),
        ),
    )
    .unwrap();
    assert!(fresh_zero.is_fresh_commit());
    assert!(ancestor_reads(&counting_store.reads()).is_empty());

    // 10c. max_ancestors_checked = 1: inspects strictly 1 ancestor (p_unauth_1)
    //      and classifies p_auth + p_unauth_2 without further storage reads.
    counting_store.clear_reads();
    let err_one = block_on_ready(
        host.enroll_commit_readers(
            &tip.commit_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0xAA)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_unless_authorized(
                allowed.clone(),
                UnauthorizedHistoryAction::Reject,
            ))
            .with_max_ancestors_checked(1),
        ),
    )
    .unwrap_err();
    assert_eq!(
        err_one,
        EnrollmentError::HistoryWithholdingRequired {
            commit_cid: tip.commit_ref.cid().clone(),
            unauthorized_keyed_ancestors: expected_unauth_direct,
            unverified_keyed_ancestors: vec![p_auth.commit_ref.cid().clone()],
        }
    );
    assert_eq!(
        ancestor_reads(&counting_store.reads()),
        vec![p_unauth_1.commit_ref.cid().clone()]
    );

    // 10d. max_ancestors_checked = 2: inspects strictly 2 ancestors (p_unauth_1
    //      and p_auth), enqueues p_auth's grandparents, then stops before
    //      reading p_unauth_2, g_auth, or g_unauth.
    counting_store.clear_reads();
    let err_two = block_on_ready(
        host.enroll_commit_readers(
            &tip.commit_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0xAA)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_unless_authorized(
                allowed,
                UnauthorizedHistoryAction::Reject,
            ))
            .with_max_ancestors_checked(2),
        ),
    )
    .unwrap_err();
    let mut expected_unauth_two = vec![
        p_unauth_1.commit_ref.cid().clone(),
        p_unauth_2.commit_ref.cid().clone(),
        g_unauth.commit_ref.cid().clone(),
    ];
    expected_unauth_two.sort();
    assert_eq!(
        err_two,
        EnrollmentError::HistoryWithholdingRequired {
            commit_cid: tip.commit_ref.cid().clone(),
            unauthorized_keyed_ancestors: expected_unauth_two,
            unverified_keyed_ancestors: vec![g_auth.commit_ref.cid().clone()],
        }
    );
    assert_eq!(
        ancestor_reads(&counting_store.reads()),
        vec![
            p_unauth_1.commit_ref.cid().clone(),
            p_auth.commit_ref.cid().clone(),
        ]
    );
}

#[test]
fn grant_all_enrollment_fails_closed_on_budget_exhaustion_for_direct_and_transitive_downgrades() {
    let net = TestNet::new();
    let raw_store = Arc::new(MemoryLocalStore::unlimited());
    let counting_store = Arc::new(CountingGetStore::new(Arc::clone(&raw_store)));
    let host = net.host(
        HostConfig::new(PeerId::new("grant-all-budget")),
        96,
        Arc::clone(&counting_store),
    );

    let pub_tree = write_sample_tree(&host, ObjectEncryption::Public, b"pub-budget");
    let key_tree = write_sample_tree(&host, ObjectEncryption::Keyed, b"key-budget");
    let plain_c1 = block_on_ready(host.commit_edition(
        Vec::new(),
        pub_tree.root_ref,
        "plaintext parent",
        &CommitOptions::new().with_record_local_tip(false),
    ))
    .unwrap();

    // Direct downgrade: encrypted commit referencing plaintext plain_c1 as Keyed.
    let direct_downgrade_commit = Commit::new(
        key_tree.root_ref.clone(),
        vec![CommitParentRef::keyed(
            plain_c1.commit_ref.cid().clone(),
            key_from_byte(0x44),
        )],
        None,
        "direct downgrade",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    let (direct_obj, direct_ref) = host
        .encode_commit(
            &direct_downgrade_commit,
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    block_on_ready(host.write_objects([direct_obj], &[])).unwrap();

    // Transitive downgrade: valid encrypted outer commit -> Keyed(direct_ref) -> Keyed(plain_c1).
    let transitive_commit = Commit::new(
        key_tree.root_ref.clone(),
        vec![CommitParentRef::keyed(
            direct_ref.cid().clone(),
            direct_ref.key().unwrap().clone(),
        )],
        None,
        "transitive downgrade",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    let (transitive_obj, transitive_ref) = host
        .encode_commit(
            &transitive_commit,
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    block_on_ready(host.write_objects([transitive_obj], &[])).unwrap();

    let ancestor_reads = |reads: &[Cid], tip: &Cid| -> Vec<Cid> {
        reads
            .iter()
            .filter(|cid| *cid != tip && *cid != key_tree.root_ref.cid())
            .cloned()
            .collect()
    };

    let usage_before = raw_store.usage_snapshot();
    let tips_before = block_on_ready(host.pending_local_commits()).unwrap();

    // Direct downgrade with max_ancestors_checked = 0: must fail closed with
    // zero ancestor lookups and write no envelope or pending tip.
    counting_store.clear_reads();
    let direct_zero_err = block_on_ready(
        host.enroll_commit_readers(
            &direct_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x55)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history())
                .with_max_ancestors_checked(0)
                .with_local_tip_key(b"grant-all-direct-zero"),
        ),
    )
    .unwrap_err();
    assert_eq!(
        direct_zero_err,
        EnrollmentError::InspectionLimitExceeded {
            commit_cid: direct_ref.cid().clone(),
            max_ancestors_checked: 0,
            unchecked_keyed_ancestors: vec![plain_c1.commit_ref.cid().clone()],
        }
    );
    assert!(ancestor_reads(&counting_store.reads(), direct_ref.cid()).is_empty());
    assert_eq!(raw_store.usage_snapshot(), usage_before);
    assert_eq!(
        block_on_ready(host.pending_local_commit(b"grant-all-direct-zero")).unwrap(),
        None
    );
    assert_eq!(
        block_on_ready(host.pending_local_commits()).unwrap(),
        tips_before
    );

    // Transitive downgrade with max_ancestors_checked = 0: zero ancestor reads,
    // fails closed before rewrapping.
    counting_store.clear_reads();
    let trans_zero_err = block_on_ready(
        host.enroll_commit_readers(
            &transitive_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x55)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history())
                .with_max_ancestors_checked(0)
                .with_local_tip_key(b"grant-all-trans-zero"),
        ),
    )
    .unwrap_err();
    assert_eq!(
        trans_zero_err,
        EnrollmentError::InspectionLimitExceeded {
            commit_cid: transitive_ref.cid().clone(),
            max_ancestors_checked: 0,
            unchecked_keyed_ancestors: vec![direct_ref.cid().clone()],
        }
    );
    assert!(ancestor_reads(&counting_store.reads(), transitive_ref.cid()).is_empty());
    assert_eq!(raw_store.usage_snapshot(), usage_before);
    assert_eq!(
        block_on_ready(host.pending_local_commit(b"grant-all-trans-zero")).unwrap(),
        None
    );

    // Transitive downgrade with insufficient budget max_ancestors_checked = 1:
    // reads strictly direct_ref (1 lookup), skips plain_c1, and fails closed.
    counting_store.clear_reads();
    let trans_one_err = block_on_ready(
        host.enroll_commit_readers(
            &transitive_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x55)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history())
                .with_max_ancestors_checked(1)
                .with_local_tip_key(b"grant-all-trans-one"),
        ),
    )
    .unwrap_err();
    assert_eq!(
        trans_one_err,
        EnrollmentError::InspectionLimitExceeded {
            commit_cid: transitive_ref.cid().clone(),
            max_ancestors_checked: 1,
            unchecked_keyed_ancestors: vec![plain_c1.commit_ref.cid().clone()],
        }
    );
    assert_eq!(
        ancestor_reads(&counting_store.reads(), transitive_ref.cid()),
        vec![direct_ref.cid().clone()]
    );
    assert_eq!(raw_store.usage_snapshot(), usage_before);
    assert_eq!(
        block_on_ready(host.pending_local_commit(b"grant-all-trans-one")).unwrap(),
        None
    );

    // Sufficient budget (2): inspects both ancestors and catches the downgrade.
    counting_store.clear_reads();
    let trans_two_err = block_on_ready(
        host.enroll_commit_readers(
            &transitive_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x55)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history())
                .with_max_ancestors_checked(2)
                .with_local_tip_key(b"grant-all-trans-two"),
        ),
    )
    .unwrap_err();
    assert_eq!(
        trans_two_err,
        EnrollmentError::Object {
            cid: plain_c1.commit_ref.cid().clone(),
            source: ObjectError::ReferenceCodecMismatch,
        }
    );
    assert_eq!(
        ancestor_reads(&counting_store.reads(), transitive_ref.cid()),
        vec![direct_ref.cid().clone(), plain_c1.commit_ref.cid().clone()]
    );
    assert_eq!(raw_store.usage_snapshot(), usage_before);
    assert_eq!(
        block_on_ready(host.pending_local_commits()).unwrap(),
        tips_before
    );

    // Distinguish genuinely unavailable retired history from budget exhaustion:
    // grant-all still allows rewrap once the retired parent is confirmed
    // UnavailableLocally, but fails closed if budget prevents checking it or a
    // sibling parent.
    let retired_parent = block_on_ready(host.commit_edition(
        Vec::new(),
        key_tree.root_ref.clone(),
        "retired parent",
        &CommitOptions::new().with_record_local_tip(false),
    ))
    .unwrap();
    let valid_parent = block_on_ready(host.commit_edition(
        Vec::new(),
        key_tree.root_ref.clone(),
        "valid parent",
        &CommitOptions::new().with_record_local_tip(false),
    ))
    .unwrap();
    let tip_retired_only = block_on_ready(host.commit_edition(
        vec![CommitParentRef::keyed(
            retired_parent.commit_ref.cid().clone(),
            retired_parent.commit_ref.key().unwrap().clone(),
        )],
        key_tree.root_ref.clone(),
        "tip with retired parent",
        &CommitOptions::new().with_record_local_tip(false),
    ))
    .unwrap();
    let tip_retired_and_valid = block_on_ready(host.commit_edition(
        vec![
            CommitParentRef::keyed(
                retired_parent.commit_ref.cid().clone(),
                retired_parent.commit_ref.key().unwrap().clone(),
            ),
            CommitParentRef::keyed(
                valid_parent.commit_ref.cid().clone(),
                valid_parent.commit_ref.key().unwrap().clone(),
            ),
        ],
        key_tree.root_ref.clone(),
        "tip with retired + valid parent",
        &CommitOptions::new().with_record_local_tip(false),
    ))
    .unwrap();
    block_on_ready(host.retire_roots(
        &[retired_parent.commit_ref.cid().clone()],
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap();

    let usage_after_retire = raw_store.usage_snapshot();
    counting_store.clear_reads();
    let mixed_budget_err = block_on_ready(
        host.enroll_commit_readers(
            &tip_retired_and_valid.commit_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x56)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history())
                .with_max_ancestors_checked(1)
                .with_local_tip_key(b"grant-all-mixed-budget"),
        ),
    )
    .unwrap_err();
    assert_eq!(
        mixed_budget_err,
        EnrollmentError::InspectionLimitExceeded {
            commit_cid: tip_retired_and_valid.commit_ref.cid().clone(),
            max_ancestors_checked: 1,
            unchecked_keyed_ancestors: vec![valid_parent.commit_ref.cid().clone()],
        }
    );
    assert_eq!(
        ancestor_reads(
            &counting_store.reads(),
            tip_retired_and_valid.commit_ref.cid()
        ),
        vec![retired_parent.commit_ref.cid().clone()]
    );
    assert_eq!(raw_store.usage_snapshot(), usage_after_retire);
    assert_eq!(
        block_on_ready(host.pending_local_commit(b"grant-all-mixed-budget")).unwrap(),
        None
    );

    // Budget = 1 on tip_retired_only confirms retired_parent is UnavailableLocally
    // and permits membership-only rewrap!
    counting_store.clear_reads();
    let rewrapped = block_on_ready(
        host.enroll_commit_readers(
            &tip_retired_only.commit_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x56)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history())
                .with_max_ancestors_checked(1)
                .with_record_local_tip(false),
        ),
    )
    .unwrap();
    assert!(rewrapped.is_rewrapped());
    assert_eq!(
        ancestor_reads(&counting_store.reads(), tip_retired_only.commit_ref.cid()),
        vec![retired_parent.commit_ref.cid().clone()]
    );
}
