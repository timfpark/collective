//! Mixed citations and opt-in ADR 0016 history operations.

use std::sync::Arc;

use collective_host::{
    AuthorVerificationStatus, Commit, CommitBounds, CommitOptions, CommitParentRef,
    DraftAccessGrantResolver, EnrollmentHistoryPolicy, EnrollmentOptions, HistoryFormat,
    HistoryIndexOptions, HistoryIndexWalkOptions, HistoryWalkOptions, HostConfig, ObjectEncryption,
    PublishAccessEnvelope, ReadError,
};
use collective_object::{Cid, CodecStage, CompressionCodec, ObjectError, ObjectRef};
use collective_storage::{LocalStore, MemoryLocalStore};
use collective_transport::PeerId;

use crate::harness::{
    TestNet, block_on_ready, key_from_byte, test_sign, test_verify, write_sample_tree,
};

const NEW: HistoryFormat = HistoryFormat::NamespacedV1;

#[test]
fn mixed_walks_resolve_each_citation_and_keep_original_bytes() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let legacy = net.host(HostConfig::new(PeerId::new("legacy")), 1, store.clone());
    let root = write_sample_tree(&legacy, ObjectEncryption::Public, b"original").root_ref;
    let old = block_on_ready(legacy.commit_edition(
        vec![],
        root.clone(),
        "original",
        &CommitOptions::new(),
    ))
    .unwrap();
    let old_cid = old.commit_ref.cid();
    let old_raw = store.get_durable_object(old_cid).unwrap();
    let old_page = block_on_ready(legacy.write_rolling_history_index(
        vec![old_cid.clone()],
        1,
        &HistoryIndexOptions::new(),
    ))
    .unwrap();

    let id = PeerId::new("editor");
    let editor = net.register_host(
        HostConfig::new(id.clone()).with_history_format(NEW),
        2,
        store.clone(),
    );
    let key = b"fixture author";
    let signed = Commit::new_with_format(
        NEW,
        root,
        vec![CommitParentRef::bare(old_cid.clone())],
        Some(7),
        "correction",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap()
    .sign_author(
        key.to_vec(),
        |bytes| test_sign(key, bytes),
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    let tip = block_on_ready(editor.write_commit(
        signed,
        &CommitOptions::new().with_compression(CompressionCodec::DRAFT_V1),
    ))
    .unwrap();
    let expected = vec![tip.commit_ref.cid().clone(), old_cid.clone()];
    let chain = block_on_ready(editor.write_paged_history_index_chain(
        expected.clone(),
        2,
        Some(old_page.cid.clone()),
        &HistoryIndexOptions::new(),
    ))
    .unwrap();
    assert_eq!(net.total_peer_calls(), 0);
    assert!(matches!(
        legacy.encode_commit(
            &tip.commit,
            CompressionCodec::NONE,
            ObjectEncryption::Public
        ),
        Err(ObjectError::UnsupportedCodec {
            stage: CodecStage::Serialization,
            id: 0x82,
            ..
        })
    ));
    assert!(matches!(
        block_on_ready(legacy.read_commit(&tip.commit_ref)),
        Err(ReadError::Object {
            source: ObjectError::UnsupportedCodec {
                stage: CodecStage::Serialization,
                id: 0x82,
                ..
            },
            ..
        })
    ));

    let cache = Arc::new(MemoryLocalStore::unlimited());
    let reader = net.host(
        HostConfig::new(PeerId::new("reader"))
            .with_known_peers([id])
            .with_history_format(NEW),
        3,
        cache.clone(),
    );
    let read = block_on_ready(reader.read_commit(&tip.commit_ref)).unwrap();
    assert_eq!(
        read.verify_author_signature(test_verify),
        Ok(AuthorVerificationStatus::SignedVerified)
    );
    for remote in [true, false] {
        let commits = block_on_ready(reader.walk_commit_history(
            &tip.commit_ref,
            &HistoryWalkOptions::new().with_allow_remote_fetch(remote),
        ))
        .unwrap();
        assert_eq!(commits.visited_cids(), expected);
        assert_eq!(commits.entries[0].commit, tip.commit);
        assert_eq!(commits.entries[1].commit, old.commit);
        let pages = block_on_ready(reader.walk_history_index(
            &chain.head_cid,
            &HistoryIndexWalkOptions::new().with_allow_remote_fetch(remote),
        ))
        .unwrap();
        assert_eq!(pages.entries, expected); // Repeated across pages, not within a page.
        assert_eq!(pages.pages[0].index.format(), NEW);
        assert_eq!(pages.pages[1].index, old_page.index);
        assert_eq!(pages.pages[1].index.format(), HistoryFormat::Legacy);
    }
    assert_eq!(block_on_ready(cache.get_object(old_cid)).unwrap(), old_raw);
    assert_eq!(store.get_durable_object(old_cid).unwrap(), old_raw);

    let raw = include_bytes!(
        "../../../../spec/vectors/draft-namespaced-commit-v0/malformed/unknown-version.bin"
    );
    let unknown = ObjectRef::public(Cid::from_draft_sha256(raw));
    block_on_ready(store.put_object(unknown.cid(), Arc::from(raw.as_slice()))).unwrap();
    block_on_ready(store.flush()).unwrap();
    assert!(matches!(
        block_on_ready(reader.read_commit(&unknown)),
        Err(ReadError::Object { source: ObjectError::UnsupportedSchema(schema), .. })
            if schema.cid == *unknown.cid() && schema.schema_version == 128
    ));
    assert!(!block_on_ready(cache.contains_object(unknown.cid())).unwrap());
}

#[test]
fn keyed_history_checks_the_root_and_retained_parents_without_changing_envelopes() {
    let net = TestNet::new();
    let store = Arc::new(MemoryLocalStore::unlimited());
    let host = net.host(
        HostConfig::new(PeerId::new("private")).with_history_format(NEW),
        4,
        store.clone(),
    );
    let raw = include_bytes!("../../../../spec/vectors/draft-entity-v0/valid/encrypted-leaf.bin");
    let root = ObjectRef::keyed(Cid::from_draft_sha256(raw), key_from_byte(0));
    block_on_ready(store.put_object(root.cid(), Arc::from(raw.as_slice()))).unwrap();
    block_on_ready(store.flush()).unwrap();
    let first =
        block_on_ready(host.commit_edition(vec![], root.clone(), "one", &CommitOptions::new()))
            .unwrap();
    assert_eq!(first.commit.format(), NEW);
    let parent = CommitParentRef::keyed(
        first.commit_ref.cid().clone(),
        first.commit_ref.key().unwrap().clone(),
    );
    let next =
        block_on_ready(host.commit_edition(vec![parent], root, "two", &CommitOptions::new()))
            .unwrap();
    let reader = key_from_byte(5);
    let grant = block_on_ready(host.enroll_commit_readers(
        &next.commit_ref,
        PublishAccessEnvelope::for_draft_recipients([reader.clone()]),
        &EnrollmentOptions::new(EnrollmentHistoryPolicy::grant_all_reachable_keyed_history()),
    ))
    .unwrap();
    assert_eq!(
        grant.access_envelope().envelope.format(),
        HistoryFormat::Legacy
    );
    let walk = block_on_ready(host.walk_commit_history_via_envelope(
        grant.target_cid(),
        &DraftAccessGrantResolver::new(reader),
        &HistoryWalkOptions::new(),
    ))
    .unwrap();
    assert_eq!(
        walk.visited_cids(),
        [next.commit_ref.into_cid(), first.commit_ref.into_cid()]
    );
    assert!(walk.entries.iter().all(|entry| entry.encrypted));
    assert_eq!(net.total_peer_calls(), 0);
}

#[test]
fn envelope_opt_in_preserves_legacy_commits_through_enrollment_and_peer_reads() {
    let net = TestNet::new();
    let writer_id = PeerId::new("writer");
    let writer = net.register_host(
        HostConfig::new(writer_id.clone()).with_access_envelope_format(NEW),
        1,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    let root = write_sample_tree(&writer, ObjectEncryption::Keyed, b"private").root_ref;
    let saved = block_on_ready(writer.commit_edition(
        vec![],
        root,
        "first",
        &CommitOptions::new().with_access_envelope(PublishAccessEnvelope::for_draft_recipients([
            key_from_byte(1),
        ])),
    ))
    .unwrap();
    assert_eq!(saved.commit.format(), HistoryFormat::Legacy);
    let rewrapped = block_on_ready(writer.enroll_commit_readers_via_envelope(
        saved.target_cid(),
        &DraftAccessGrantResolver::new(key_from_byte(1)),
        PublishAccessEnvelope::for_draft_recipients([key_from_byte(2)]),
        &EnrollmentOptions::new(EnrollmentHistoryPolicy::withhold_all_reject()),
    ))
    .unwrap();
    assert_eq!(rewrapped.commit_ref(), &saved.commit_ref);
    assert_eq!(rewrapped.access_envelope().envelope.format(), NEW);
    assert_eq!(net.total_peer_calls(), 0);

    let cid = rewrapped.target_cid();
    let grants = DraftAccessGrantResolver::new(key_from_byte(2));
    let cache = Arc::new(MemoryLocalStore::unlimited());
    let config = HostConfig::new(PeerId::new("reader")).with_known_peers([writer_id]);
    let old = net.host(config.clone().with_history_format(NEW), 2, cache.clone());
    assert!(matches!(
        block_on_ready(old.read_commit_via_envelope(cid, &grants)),
        Err(ReadError::Object {
            source: ObjectError::UnsupportedCodec {
                stage: CodecStage::Serialization,
                id: 0x82,
                ..
            },
            ..
        })
    ));
    assert!(!block_on_ready(cache.contains_object(cid)).unwrap());
    let reader = net.host(config.with_access_envelope_format(NEW), 3, cache.clone());
    let opened = block_on_ready(reader.read_commit_via_envelope(cid, &grants)).unwrap();
    assert_eq!(opened.commit, saved.commit);
    assert!(opened.encrypted);
    assert!(block_on_ready(cache.contains_object(cid)).unwrap());
}
