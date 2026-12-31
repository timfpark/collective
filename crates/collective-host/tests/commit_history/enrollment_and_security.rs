//! Encrypted commit envelopes, history withholding, revocation, and downgrade rejection.

mod inspection_budget;

use std::sync::Arc;

use collective_host::{
    CachePolicy, Commit, CommitAuthor, CommitBounds, CommitOptions, CommitParentRef, DagNodeEdit,
    DraftAccessGrantResolver, EditOptions, EnrollmentError, EnrollmentHistoryPolicy,
    EnrollmentOptions, EnrollmentOutcome, HistoryWalkOptions, HostConfig, ObjectEncryption,
    PublishAccessEnvelope, PublishError, ReadError, ReplicationConfig, RetireOptions,
    UnauthorizedHistoryAction,
};
use collective_object::{
    Cid, CompressionCodec, EncryptionCodec, FormatPolicy, ObjectBounds, ObjectError, ObjectRef,
    WriteEncryption, decode_envelope, decode_payload_codec_header, encode_commit, encode_object,
};
use collective_storage::{CompletenessStatus, LocalStore, MemoryLocalStore};
use collective_transport::PeerId;

use crate::harness::{
    TestNet, block_on_ready, check_completeness, key_from_byte, write_sample_tree,
};

#[test]
fn private_and_capability_encrypted_e_c_r_composition_uses_fresh_keys_and_no_compression() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("composer")),
        50,
        Arc::clone(&store),
    );

    let alice_key = key_from_byte(0x11);
    let bob_key = key_from_byte(0x22);
    let carol_key = key_from_byte(0x33);
    let open_bundle_key = key_from_byte(0x44);

    let r1 = write_sample_tree(&host, ObjectEncryption::Keyed, b"secret-content").root_ref;

    // Two identical encrypted commits over the same R1 MUST mint distinct
    // random K_Ci keys and distinct CIDs, both with compression = none!
    let c1_first = block_on_ready(host.commit_edition(
        Vec::new(),
        r1.clone(),
        "same message",
        &CommitOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            alice_key.clone(),
            bob_key.clone(),
        ])),
    ))
    .unwrap();
    let c1_second = block_on_ready(host.commit_edition(
        Vec::new(),
        r1.clone(),
        "same message",
        &CommitOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            open_bundle_key.clone(),
        ])),
    ))
    .unwrap();

    assert_ne!(c1_first.commit_ref.key(), c1_second.commit_ref.key());
    assert_ne!(c1_first.commit_ref.cid(), c1_second.commit_ref.cid());

    // Inspect raw wire header of C1: encryption = DRAFT_AEAD_V1, compression = NONE,
    // visible links == [R1], and E1 visible links == [C1].
    let raw_c1 = store.get_durable_object(c1_first.commit_ref.cid()).unwrap();
    let env_c1 = decode_envelope(
        &raw_c1,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert_eq!(env_c1.links(), &[r1.cid().clone()]);
    let (codec_c1, _) = decode_payload_codec_header(env_c1.payload_section()).unwrap();
    assert_eq!(codec_c1.compression(), CompressionCodec::NONE);
    assert_eq!(codec_c1.encryption(), EncryptionCodec::DRAFT_AEAD_V1);

    let e1_priv_cid = c1_first.access_envelope.as_ref().unwrap().cid.clone();
    let raw_e1 = store.get_durable_object(&e1_priv_cid).unwrap();
    let env_e1 = decode_envelope(
        &raw_e1,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    assert_eq!(env_e1.links(), &[c1_first.commit_ref.cid().clone()]);

    // Private Community readers: Alice & Bob succeed, Carol fails with MissingPermission.
    let alice_read = block_on_ready(
        host.read_commit_via_envelope(&e1_priv_cid, &DraftAccessGrantResolver::new(alice_key)),
    )
    .unwrap();
    assert!(alice_read.encrypted);
    assert_eq!(alice_read.commit.data_root(), &r1);
    let alice_root_node =
        block_on_ready(host.read_dag_node(alice_read.commit.data_root())).unwrap();
    assert!(alice_root_node.node.is_branch());

    let bob_read = block_on_ready(
        host.read_commit_via_envelope(&e1_priv_cid, &DraftAccessGrantResolver::new(bob_key)),
    )
    .unwrap();
    assert_eq!(bob_read.commit, alice_read.commit);

    assert!(matches!(
        block_on_ready(
            host.read_commit_via_envelope(&e1_priv_cid, &DraftAccessGrantResolver::new(carol_key))
        ),
        Err(ReadError::Object {
            source: ObjectError::MissingPermission,
            ..
        })
    ));

    // Capability-encrypted public living collection: any bundle holder with
    // open_bundle_key unwraps E_bundle -> C1_second -> R1 cleanly.
    let e1_bundle_cid = c1_second.access_envelope.as_ref().unwrap().cid.clone();
    let bundle_read = block_on_ready(host.read_commit_via_envelope(
        &e1_bundle_cid,
        &DraftAccessGrantResolver::new(open_bundle_key),
    ))
    .unwrap();
    assert!(bundle_read.encrypted);
    assert_eq!(bundle_read.commit.data_root(), &r1);
}

#[test]
fn enrollment_guard_enforces_safe_rewrap_transitive_withholding_rejection_and_fresh_commit() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("steward"))
            .with_replication(ReplicationConfig::new().with_auto_track_published_roots(true)),
        60,
        Arc::clone(&store),
    );

    let alice_key = key_from_byte(0xA0);
    let bob_key = key_from_byte(0xB0);
    let carol_key = key_from_byte(0xC0);
    let alice_resolver = DraftAccessGrantResolver::new(alice_key.clone());
    let carol_resolver = DraftAccessGrantResolver::new(carol_key.clone());

    // Build 3-commit encrypted history:
    //   C1 (genesis, R1)
    //   C2 (parents = [Keyed(C1, K_C1)], R2)
    //   C3 (parents = [Keyed(C2, K_C2)], R3) wrapped in E3 for [Alice]
    let r1 = write_sample_tree(&host, ObjectEncryption::Keyed, b"r1").root_ref;
    let c1 = block_on_ready(host.commit_edition(
        Vec::new(),
        r1.clone(),
        "c1 genesis",
        &CommitOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            alice_key.clone(),
        ])),
    ))
    .unwrap();
    let e1_cid = c1.access_envelope.as_ref().unwrap().cid.clone();

    let r2 = block_on_ready(host.edit_dag_node(
        &r1,
        DagNodeEdit::set_leaf(["a"], b"r2"),
        &EditOptions::new(),
    ))
    .unwrap()
    .root_ref;
    let c2 = block_on_ready(host.commit_edition(
        vec![CommitParentRef::keyed(
            c1.commit_ref.cid().clone(),
            c1.commit_ref.key().unwrap().clone(),
        )],
        r2.clone(),
        "c2 keyed parent c1",
        &CommitOptions::new(),
    ))
    .unwrap();

    let r3 = block_on_ready(host.edit_dag_node(
        &r2,
        DagNodeEdit::set_leaf(["a"], b"r3"),
        &EditOptions::new(),
    ))
    .unwrap()
    .root_ref;
    let c3 = block_on_ready(host.commit_edition(
        vec![CommitParentRef::keyed(
            c2.commit_ref.cid().clone(),
            c2.commit_ref.key().unwrap().clone(),
        )],
        r3.clone(),
        "c3 keyed parent c2",
        &CommitOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            alice_key.clone(),
        ])),
    ))
    .unwrap();
    let e3_cid = c3.access_envelope.as_ref().unwrap().cid.clone();

    // 6a. Safe membership-only rewrap on genesis commit C1 (zero keyed parents)
    //     succeeds under strict default withhold_all_reject!
    let rewrap_c1 = block_on_ready(host.enroll_commit_readers_via_envelope(
        &e1_cid,
        &alice_resolver,
        PublishAccessEnvelope::for_draft_recipients([alice_key.clone(), bob_key.clone()]),
        &EnrollmentOptions::default(),
    ))
    .unwrap();
    assert!(rewrap_c1.is_rewrapped());
    assert_eq!(rewrap_c1.objects_written(), 1);
    assert_eq!(rewrap_c1.commit_ref().cid(), c1.commit_ref.cid());
    assert_eq!(rewrap_c1.commit().data_root(), &r1);
    let bob_reads_c1 = block_on_ready(host.read_commit_via_envelope(
        rewrap_c1.target_cid(),
        &DraftAccessGrantResolver::new(bob_key),
    ))
    .unwrap();
    assert_eq!(bob_reads_c1.cid, *c1.commit_ref.cid());

    // 6b. Strict withhold_all_reject on C3 (which carries Keyed(C2)) MUST
    //     reject without touching LocalStore!
    let usage_before = store.usage_snapshot();
    let err_reject = block_on_ready(host.enroll_commit_readers_via_envelope(
        &e3_cid,
        &alice_resolver,
        PublishAccessEnvelope::for_draft_recipients([alice_key.clone(), carol_key.clone()]),
        &EnrollmentOptions::default(),
    ))
    .unwrap_err();
    assert_eq!(
        err_reject,
        EnrollmentError::HistoryWithholdingRequired {
            commit_cid: c3.commit_ref.cid().clone(),
            unauthorized_keyed_ancestors: vec![c2.commit_ref.cid().clone()],
            unverified_keyed_ancestors: Vec::new(),
        }
    );
    assert_eq!(store.usage_snapshot(), usage_before);

    // 6c. Transitive leak detection: authorizing ONLY C2 (omitting C1!) MUST
    //     still reject because C2 embeds Keyed(C1, K_C1)!
    let err_transitive = block_on_ready(host.enroll_commit_readers(
        &c3.commit_ref,
        PublishAccessEnvelope::for_draft_recipients([alice_key.clone(), carol_key.clone()]),
        &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_unless_authorized(
            [c2.commit_ref.cid().clone()],
            UnauthorizedHistoryAction::Reject,
        )),
    ))
    .unwrap_err();
    assert_eq!(
        err_transitive,
        EnrollmentError::HistoryWithholdingRequired {
            commit_cid: c3.commit_ref.cid().clone(),
            unauthorized_keyed_ancestors: vec![c1.commit_ref.cid().clone()],
            unverified_keyed_ancestors: Vec::new(),
        }
    );
    assert_eq!(store.usage_snapshot(), usage_before);

    // 6d. Authorizing BOTH C2 and C1 allows safe membership-only rewrap E3 -> E3'!
    let rewrap_c3_authorized = block_on_ready(host.enroll_commit_readers(
        &c3.commit_ref,
        PublishAccessEnvelope::for_draft_recipients([alice_key.clone(), carol_key.clone()]),
        &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_unless_authorized(
            [c2.commit_ref.cid().clone(), c1.commit_ref.cid().clone()],
            UnauthorizedHistoryAction::Reject,
        )),
    ))
    .unwrap();
    assert!(rewrap_c3_authorized.is_rewrapped());
    assert_eq!(rewrap_c3_authorized.objects_written(), 1);
    assert_eq!(rewrap_c3_authorized.commit_ref().cid(), c3.commit_ref.cid());
    // Carol can now walk C3 -> C2 -> C1 via E3'!
    let carol_full_walk = block_on_ready(host.walk_commit_history_via_envelope(
        rewrap_c3_authorized.target_cid(),
        &carol_resolver,
        &HistoryWalkOptions::new(),
    ))
    .unwrap();
    assert_eq!(
        carol_full_walk.visited_cids(),
        vec![
            c3.commit_ref.cid().clone(),
            c2.commit_ref.cid().clone(),
            c1.commit_ref.cid().clone(),
        ]
    );

    // 6e. Fail-closed on max_ancestors_checked ceiling!
    let err_cap = block_on_ready(
        host.enroll_commit_readers(
            &c3.commit_ref,
            PublishAccessEnvelope::for_draft_recipients([alice_key.clone(), carol_key.clone()]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_unless_authorized(
                [c2.commit_ref.cid().clone(), c1.commit_ref.cid().clone()],
                UnauthorizedHistoryAction::Reject,
            ))
            .with_max_ancestors_checked(1),
        ),
    )
    .unwrap_err();
    assert_eq!(
        err_cap,
        EnrollmentError::HistoryWithholdingRequired {
            commit_cid: c3.commit_ref.cid().clone(),
            unauthorized_keyed_ancestors: Vec::new(),
            unverified_keyed_ancestors: vec![c1.commit_ref.cid().clone()],
        }
    );

    // 6f. History-withholding fresh Bare-parent commit (AuthorBareParentCommit):
    //     authors C4 over UNCHANGED R3 with parents = [Bare(C3)] and fresh K_C4,
    //     wrapped in E4 for [Alice, Carol]!
    let fresh = block_on_ready(
        host.enroll_commit_readers_via_envelope(
            &e3_cid,
            &alice_resolver,
            PublishAccessEnvelope::for_draft_recipients([alice_key.clone(), carol_key.clone()]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_all_author_bare_parent(
                Some(1_735_001_000),
                "Enroll Carol without pre-join history",
                Some(CommitAuthor::advisory_label("Steward Alice").unwrap()),
            ))
            .with_local_tip_key(b"private-col"),
        ),
    )
    .unwrap();
    assert!(fresh.is_fresh_commit());
    assert_eq!(fresh.objects_written(), 2); // Only C4 + E4; ZERO data objects!
    let EnrollmentOutcome::FreshBareParentCommit {
        previous_commit_cid,
        published: c4,
    } = fresh
    else {
        unreachable!();
    };
    assert_eq!(previous_commit_cid, *c3.commit_ref.cid());
    assert_eq!(c4.commit.data_root(), &r3); // R3 CID unchanged!
    assert_eq!(
        c4.commit.parents(),
        &[CommitParentRef::bare(c3.commit_ref.cid().clone())]
    );
    assert_ne!(c4.commit_ref.key(), c3.commit_ref.key()); // Fresh random K_C4!
    let e4_cid = c4.access_envelope.as_ref().unwrap().cid.clone();

    // Carol reads C4 and R3 via E4, but walking history stops at C3 with
    // MissingPermission (cannot access C3, C2, or C1)!
    let carol_walk_c4 = block_on_ready(host.walk_commit_history_via_envelope(
        &e4_cid,
        &carol_resolver,
        &HistoryWalkOptions::new(),
    ))
    .unwrap();
    assert_eq!(
        carol_walk_c4.visited_cids(),
        vec![c4.commit_ref.cid().clone()]
    );
    assert_eq!(
        carol_walk_c4.missing_permission_parents(),
        vec![c3.commit_ref.cid()]
    );
    assert!(
        block_on_ready(host.read_dag_node(carol_walk_c4.entries[0].commit.data_root())).is_ok()
    );

    // Alice (holding K_C3 from E3) walks C4 -> C3 -> C2 -> C1 seamlessly!
    let alice_walk_c4 = block_on_ready(host.walk_commit_history_via_envelope(
        &e4_cid,
        &alice_resolver,
        &HistoryWalkOptions::new().with_extra_commit_key(
            c3.commit_ref.cid().clone(),
            c3.commit_ref.key().unwrap().clone(),
        ),
    ))
    .unwrap();
    assert_eq!(
        alice_walk_c4.visited_cids(),
        vec![
            c4.commit_ref.cid().clone(),
            c3.commit_ref.cid().clone(),
            c2.commit_ref.cid().clone(),
            c1.commit_ref.cid().clone(),
        ]
    );

    // Subsequent enrollment on C4 (whose parent is Bare(C3)) now allows a
    // safe 1-object membership-only rewrap E4 -> E4'!
    let rewrap_c4 = block_on_ready(host.enroll_commit_readers_via_envelope(
        &e4_cid,
        &alice_resolver,
        PublishAccessEnvelope::for_draft_recipients([alice_key.clone(), carol_key.clone()]),
        &EnrollmentOptions::default(),
    ))
    .unwrap();
    assert!(rewrap_c4.is_rewrapped());
    assert_eq!(rewrap_c4.objects_written(), 1);
    assert_eq!(rewrap_c4.commit_ref().cid(), c4.commit_ref.cid());

    // 6g. Retire C2 locally: authorized_ancestors = {C2} MUST fail closed
    //     (unverified_keyed_ancestors = [C2]), whereas GrantAllReachableKeyedHistory
    //     still succeeds on a shard host!
    block_on_ready(host.retire_roots(
        &[c2.commit_ref.cid().clone()],
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap();
    let err_unverified = block_on_ready(host.enroll_commit_readers(
        &c3.commit_ref,
        PublishAccessEnvelope::for_draft_recipients([alice_key.clone(), carol_key.clone()]),
        &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_unless_authorized(
            [c2.commit_ref.cid().clone(), c1.commit_ref.cid().clone()],
            UnauthorizedHistoryAction::Reject,
        )),
    ))
    .unwrap_err();
    assert_eq!(
        err_unverified,
        EnrollmentError::HistoryWithholdingRequired {
            commit_cid: c3.commit_ref.cid().clone(),
            unauthorized_keyed_ancestors: Vec::new(),
            unverified_keyed_ancestors: vec![c2.commit_ref.cid().clone()],
        }
    );

    let rewrap_grant_all = block_on_ready(host.enroll_commit_readers(
        &c3.commit_ref,
        PublishAccessEnvelope::for_draft_recipients([alice_key, carol_key]),
        &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history()),
    ))
    .unwrap();
    assert!(rewrap_grant_all.is_rewrapped());

    // Zero peer traffic and zero automatic OP_LIST_ROOTS advertisements!
    assert_eq!(net.total_peer_calls(), 0);
    assert!(host.tracked_roots().is_empty());
}

#[test]
fn eager_revocation_enforces_bare_parents_and_retires_old_editions_cleanly() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("oak-steward")),
        70,
        Arc::clone(&store),
    );

    let alice_key = key_from_byte(0xE1);
    let bob_key = key_from_byte(0xE2);
    let alice_resolver = DraftAccessGrantResolver::new(alice_key.clone());
    let bob_resolver = DraftAccessGrantResolver::new(bob_key.clone());

    let tree1 = write_sample_tree(&host, ObjectEncryption::Keyed, b"sensitive-doc");
    let c1 = block_on_ready(host.commit_edition(
        Vec::new(),
        tree1.root_ref.clone(),
        "initial with Alice & Bob",
        &CommitOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            alice_key.clone(),
            bob_key,
        ])),
    ))
    .unwrap();
    let e1_cid = c1.access_envelope.as_ref().unwrap().cid.clone();

    // Eagerly re-encrypt both leaves into a fresh R2 under fresh random keys.
    let reenc_edit = block_on_ready(host.edit_dag_nodes(
        &tree1.root_ref,
        vec![
            DagNodeEdit::set_leaf(["a"], b"sensitive-doc"),
            DagNodeEdit::set_leaf(["q"], b"shared-leaf-q"),
        ],
        &EditOptions::new().with_reencrypt_unchanged(true),
    ))
    .unwrap();
    let r2 = reenc_edit.root_ref.clone();
    assert_ne!(r2.cid(), tree1.root_ref.cid());

    // Attempting write_commit with a Keyed parent under eager_revocation = true
    // MUST be rejected before touching LocalStore!
    let bad_eager = Commit::new(
        r2.clone(),
        vec![CommitParentRef::keyed(
            c1.commit_ref.cid().clone(),
            c1.commit_ref.key().unwrap().clone(),
        )],
        None,
        "accidentally leaked retired key",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    assert!(matches!(
        block_on_ready(
            host.write_commit(
                bad_eager,
                &CommitOptions::new()
                    .with_eager_revocation(true)
                    .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
                        alice_key.clone()
                    ])),
            )
        ),
        Err(PublishError::Object(ObjectError::MalformedEncoding { .. }))
    ));

    // Proper eager revocation via commit_eager_revocation writes Bare(C1) only!
    let c2 = block_on_ready(
        host.commit_eager_revocation(
            [c1.commit_ref.cid().clone()],
            r2.clone(),
            None,
            "Eagerly revoke Bob",
            None,
            &CommitOptions::new()
                .with_access_envelope(PublishAccessEnvelope::for_draft_recipients([alice_key])),
        ),
    )
    .unwrap();
    let e2_cid = c2.access_envelope.as_ref().unwrap().cid.clone();
    assert_eq!(
        c2.commit.parents(),
        &[CommitParentRef::bare(c1.commit_ref.cid().clone())]
    );
    assert!(!c2.commit.has_keyed_parents());
    assert_ne!(c2.commit_ref.key(), c1.commit_ref.key());

    // Unpin and GC retired E1, C1, and R1!
    let retired = block_on_ready(host.retire_roots(
        &[
            e1_cid.clone(),
            c1.commit_ref.cid().clone(),
            tree1.root_ref.cid().clone(),
        ],
        &RetireOptions::collect_unreferenced(),
    ))
    .unwrap();
    assert!(retired.deleted_cids.contains(&e1_cid));
    assert!(retired.deleted_cids.contains(c1.commit_ref.cid()));
    assert!(retired.deleted_cids.contains(tree1.root_ref.cid()));
    assert!(retired.deleted_cids.contains(tree1.leaf_a.cid()));
    assert!(retired.deleted_cids.contains(tree1.leaf_shared.cid()));

    // E2 and C2 remain 100% CompleteCopy!
    assert_eq!(
        check_completeness(&store, &e2_cid),
        CompletenessStatus::CompleteCopy
    );
    assert_eq!(
        check_completeness(&store, c2.commit_ref.cid()),
        CompletenessStatus::CompleteCopy
    );

    // Alice opens E2 -> C2 -> R2 and walks history reporting C1 UnavailableLocally.
    let alice_walk = block_on_ready(host.walk_commit_history_via_envelope(
        &e2_cid,
        &alice_resolver,
        &HistoryWalkOptions::new(),
    ))
    .unwrap();
    assert_eq!(alice_walk.visited_cids(), vec![c2.commit_ref.cid().clone()]);
    assert_eq!(alice_walk.unavailable_parents(), vec![c1.commit_ref.cid()]);
    assert!(block_on_ready(host.read_dag_node(&r2)).is_ok());

    // Revoked Bob gets MissingPermission on E2 and UnavailableLocally on retired E1!
    assert!(matches!(
        block_on_ready(host.read_commit_via_envelope(&e2_cid, &bob_resolver)),
        Err(ReadError::Object {
            source: ObjectError::MissingPermission,
            ..
        })
    ));
    assert!(matches!(
        block_on_ready(host.read_commit_via_envelope(&e1_cid, &bob_resolver)),
        Err(ReadError::UnavailableLocally { .. })
    ));
    assert_eq!(net.total_peer_calls(), 0);
}

#[test]
fn rejects_keys_in_plaintext_and_confidentiality_downgrades_on_data_root_and_parents() {
    let net = TestNet::new();
    let origin_id = PeerId::new("malicious-origin");
    let origin_store = Arc::new(MemoryLocalStore::unlimited());
    let _origin = net.register_host(
        HostConfig::new(origin_id.clone()),
        80,
        Arc::clone(&origin_store),
    );

    let reader_store = Arc::new(MemoryLocalStore::unlimited());
    let reader = net.register_host(
        HostConfig::new(PeerId::new("reader"))
            .with_known_peers([origin_id])
            .with_cache_policy(CachePolicy::OpportunisticDurable),
        81,
        Arc::clone(&reader_store),
    );

    // Store a plaintext data root and a plaintext commit locally on reader.
    let plain_tree = write_sample_tree(&reader, ObjectEncryption::Public, b"plain-data");
    let plain_c1 = block_on_ready(reader.commit_edition(
        Vec::new(),
        plain_tree.root_ref.clone(),
        "plaintext parent commit",
        &CommitOptions::new(),
    ))
    .unwrap();

    // 8a. KeyInPlaintext: unencrypted Commit carrying a CommitParentRef::Keyed
    //     parent (even with Public data_root!) MUST be rejected on encode,
    //     write, and remote read (without caching)!
    let fake_key = key_from_byte(0x99);
    let commit_with_keyed_parent = Commit::new(
        plain_tree.root_ref.clone(),
        vec![CommitParentRef::keyed(
            Cid::from_draft_sha256(b"some-encrypted-parent"),
            fake_key.clone(),
        )],
        None,
        "keyed parent in plaintext",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    assert_eq!(
        reader.encode_commit(
            &commit_with_keyed_parent,
            CompressionCodec::NONE,
            ObjectEncryption::Public,
        ),
        Err(ObjectError::KeyInPlaintext)
    );
    assert_eq!(
        block_on_ready(reader.write_commit(
            commit_with_keyed_parent.clone(),
            &CommitOptions::new().with_encryption(ObjectEncryption::Public),
        )),
        Err(PublishError::Object(ObjectError::KeyInPlaintext))
    );

    // Craft the raw plaintext object bypassing encode_commit_object and serve from origin.
    let bad_plaintext_commit_obj = encode_object(
        &commit_with_keyed_parent.required_links(),
        &encode_commit(&commit_with_keyed_parent),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    block_on_ready(origin_store.put_object(
        bad_plaintext_commit_obj.cid(),
        Arc::from(bad_plaintext_commit_obj.raw_bytes()),
    ))
    .unwrap();
    block_on_ready(origin_store.flush()).unwrap();

    let remote_kp_err =
        block_on_ready(reader.read_commit(&bad_plaintext_commit_obj.public_ref())).unwrap_err();
    assert!(matches!(
        remote_kp_err,
        ReadError::Object {
            source: ObjectError::KeyInPlaintext,
            ..
        }
    ));
    assert!(!block_on_ready(reader_store.contains_object(bad_plaintext_commit_obj.cid())).unwrap());

    // 8b. Confidentiality downgrade on data_root: ObjectRef::Keyed pointing to
    //     plaintext R1 MUST fail write_commit with ReferenceCodecMismatch!
    let downgraded_data_root =
        ObjectRef::keyed(plain_tree.root_ref.cid().clone(), fake_key.clone());
    assert_eq!(
        block_on_ready(reader.commit_edition(
            Vec::new(),
            downgraded_data_root,
            "downgraded data_root",
            &CommitOptions::new(),
        )),
        Err(PublishError::Object(ObjectError::ReferenceCodecMismatch))
    );

    // 8c. Confidentiality downgrade on CommitParentRef::Keyed pointing to a
    //     locally present plaintext parent commit MUST fail write_commit with
    //     ReferenceCodecMismatch!
    let key_tree = write_sample_tree(&reader, ObjectEncryption::Keyed, b"real-keyed-data");
    let downgraded_parent_commit = Commit::new(
        key_tree.root_ref.clone(),
        vec![CommitParentRef::keyed(
            plain_c1.commit_ref.cid().clone(),
            fake_key.clone(),
        )],
        None,
        "downgraded keyed parent",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    assert_eq!(
        block_on_ready(
            reader.write_commit(downgraded_parent_commit.clone(), &CommitOptions::new(),)
        ),
        Err(PublishError::Object(ObjectError::ReferenceCodecMismatch))
    );

    // 8d. If an encrypted commit carrying a Keyed ref to plaintext plain_c1 is
    //     stored (e.g. received from a hostile writer), BOTH walk_commit_history
    //     and enroll_commit_readers MUST hard-fail with ReferenceCodecMismatch!
    let (downgraded_commit_obj, downgraded_commit_ref) = reader
        .encode_commit(
            &downgraded_parent_commit,
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    block_on_ready(reader.write_objects([downgraded_commit_obj], &[])).unwrap();

    let walk_downgrade_err = block_on_ready(
        reader.walk_commit_history(&downgraded_commit_ref, &HistoryWalkOptions::new()),
    )
    .unwrap_err();
    assert!(matches!(
        walk_downgrade_err,
        ReadError::Object {
            cid,
            source: ObjectError::ReferenceCodecMismatch,
            ..
        } if cid == *plain_c1.commit_ref.cid()
    ));

    let enroll_downgrade_err = block_on_ready(reader.enroll_commit_readers(
        &downgraded_commit_ref,
        PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x55)]),
        &EnrollmentOptions::default(),
    ))
    .unwrap_err();
    assert_eq!(
        enroll_downgrade_err,
        EnrollmentError::Object {
            cid: plain_c1.commit_ref.cid().clone(),
            source: ObjectError::ReferenceCodecMismatch,
        }
    );

    // GrantAllReachableKeyedHistory MUST NOT bypass confidentiality-downgrade
    // validation on either direct or transitive locally retained keyed parents,
    // and must leave LocalStore (envelopes and pending tips) untouched.
    let usage_before_grant_all = reader_store.usage_snapshot();
    let tips_before_grant_all = block_on_ready(reader.pending_local_commits()).unwrap();
    let grant_all_direct_err = block_on_ready(
        reader.enroll_commit_readers(
            &downgraded_commit_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x55)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history())
                .with_local_tip_key(b"grant-all-direct-downgrade"),
        ),
    )
    .unwrap_err();
    assert_eq!(
        grant_all_direct_err,
        EnrollmentError::Object {
            cid: plain_c1.commit_ref.cid().clone(),
            source: ObjectError::ReferenceCodecMismatch,
        }
    );
    assert_eq!(reader_store.usage_snapshot(), usage_before_grant_all);
    assert_eq!(
        block_on_ready(reader.pending_local_commit(b"grant-all-direct-downgrade")).unwrap(),
        None
    );
    assert_eq!(
        block_on_ready(reader.pending_local_commits()).unwrap(),
        tips_before_grant_all
    );

    // Also test a transitive downgrade: valid outer commit -> Keyed(downgraded_commit) -> Keyed(plain_c1).
    let transitive_outer_commit = Commit::new(
        key_tree.root_ref,
        vec![CommitParentRef::keyed(
            downgraded_commit_ref.cid().clone(),
            downgraded_commit_ref.key().unwrap().clone(),
        )],
        None,
        "outer commit referencing downgraded ancestor",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    let (transitive_outer_obj, transitive_outer_ref) = reader
        .encode_commit(
            &transitive_outer_commit,
            CompressionCodec::NONE,
            ObjectEncryption::Keyed,
        )
        .unwrap();
    block_on_ready(reader.write_objects([transitive_outer_obj], &[])).unwrap();

    let usage_before_transitive = reader_store.usage_snapshot();
    let grant_all_transitive_err = block_on_ready(
        reader.enroll_commit_readers(
            &transitive_outer_ref,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x55)]),
            &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history())
                .with_local_tip_key(b"grant-all-transitive-downgrade"),
        ),
    )
    .unwrap_err();
    assert_eq!(
        grant_all_transitive_err,
        EnrollmentError::Object {
            cid: plain_c1.commit_ref.cid().clone(),
            source: ObjectError::ReferenceCodecMismatch,
        }
    );
    assert_eq!(reader_store.usage_snapshot(), usage_before_transitive);
    assert_eq!(
        block_on_ready(reader.pending_local_commit(b"grant-all-transitive-downgrade")).unwrap(),
        None
    );
    assert_eq!(
        block_on_ready(reader.pending_local_commits()).unwrap(),
        tips_before_grant_all
    );

    // 8e. Confidentiality downgrade on AccessEnvelope wrapping a Keyed ref to
    //     a plaintext Commit MUST fail read_commit_via_envelope and
    //     enroll_commit_readers_via_envelope with ReferenceCodecMismatch!
    let reader_wrap_key = key_from_byte(0x66);
    let downgraded_commit_cap = ObjectRef::keyed(plain_c1.commit_ref.cid().clone(), fake_key);
    let (bad_env_obj, bad_env) = reader
        .encode_access_envelope(
            &downgraded_commit_cap,
            &PublishAccessEnvelope::for_draft_recipients([reader_wrap_key.clone()]),
        )
        .unwrap();
    block_on_ready(reader.write_objects([bad_env_obj], &[])).unwrap();

    let resolver = DraftAccessGrantResolver::new(reader_wrap_key);
    assert!(matches!(
        block_on_ready(reader.read_commit_via_envelope(&bad_env.cid, &resolver)),
        Err(ReadError::Object {
            source: ObjectError::ReferenceCodecMismatch,
            ..
        })
    ));
    assert_eq!(
        block_on_ready(reader.enroll_commit_readers_via_envelope(
            &bad_env.cid,
            &resolver,
            PublishAccessEnvelope::for_draft_recipients([key_from_byte(0x77)]),
            &EnrollmentOptions::default(),
        )),
        Err(EnrollmentError::Object {
            cid: plain_c1.commit_ref.cid().clone(),
            source: ObjectError::ReferenceCodecMismatch,
        })
    );
}
