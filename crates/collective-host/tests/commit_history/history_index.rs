//! Rolling windows and paged history indexes for blind archival.

use std::sync::Arc;

use collective_host::{
    CommitBounds, CommitOptions, CommitParentRef, HistoryIndex, HistoryIndexOptions,
    HistoryIndexWalkOptions, HistoryParentStopReason, HostConfig, ObjectEncryption,
    PublishAccessEnvelope, PublishError, ReadError,
};
use collective_object::{
    BoundKind, Cid, CompressionCodec, FormatPolicy, ObjectBounds, ObjectError, WriteEncryption,
    decode_envelope, encode_history_index, encode_object,
};
use collective_storage::{CompletenessStatus, LocalStore, MemoryLocalStore};
use collective_transport::PeerId;

use crate::harness::{
    TestNet, block_on_ready, check_completeness, key_from_byte, write_sample_tree,
};

#[test]
fn history_index_rolling_window_and_paged_chain_round_trips_and_blind_archival() {
    let net = TestNet::new();
    let pub_store = Arc::new(MemoryLocalStore::unlimited());
    let pub_id = PeerId::new("publisher");
    let publisher = net.register_host(HostConfig::new(pub_id.clone()), 40, Arc::clone(&pub_store));

    let blind_store = Arc::new(MemoryLocalStore::unlimited());
    let blind_archivist = net.register_host(
        HostConfig::new(PeerId::new("blind-archivist")).with_known_peers([pub_id]),
        41,
        Arc::clone(&blind_store),
    );

    // Create 5 encrypted committed editions E1..E5 (with Alice's key).
    let alice_key = key_from_byte(0xAA);
    let mut envelope_cids = Vec::new();
    let mut commit_cids = Vec::new();
    let mut data_roots = Vec::new();
    let mut prev_commit_cid: Option<Cid> = None;

    for i in 1u8..=5 {
        let tree = write_sample_tree(
            &publisher,
            ObjectEncryption::Keyed,
            format!("edition-payload-{i}").as_bytes(),
        );
        let parents = prev_commit_cid
            .iter()
            .cloned()
            .map(CommitParentRef::bare)
            .collect();
        let published = block_on_ready(publisher.commit_edition(
            parents,
            tree.root_ref.clone(),
            format!("Edition {i}"),
            &CommitOptions::new().with_access_envelope(
                PublishAccessEnvelope::for_draft_recipients([alice_key.clone()]),
            ),
        ))
        .unwrap();
        let env_cid = published.access_envelope.as_ref().unwrap().cid.clone();
        prev_commit_cid = Some(published.commit_ref.cid().clone());
        data_roots.push(tree.root_ref.cid().clone());
        commit_cids.push(published.commit_ref.cid().clone());
        envelope_cids.push(env_cid);
    }

    // Newest-to-oldest order [E5, E4, E3, E2, E1].
    let newest_first: Vec<Cid> = envelope_cids.iter().rev().cloned().collect();

    // 4a. Rolling 3-edition window (prev_index = None).
    net.clear_peer_calls();
    let rolling = block_on_ready(publisher.write_rolling_history_index(
        newest_first.clone(),
        3,
        &HistoryIndexOptions::new().with_verify_entries_local(true),
    ))
    .unwrap();
    assert_eq!(rolling.index.entries(), &newest_first[..3]);
    assert_eq!(rolling.index.prev_index(), None);
    assert_eq!(net.total_peer_calls(), 0);
    assert!(publisher.tracked_roots().is_empty());

    // Verify rolling index is strictly outside R5, C5, E5 visible links!
    for cid in [&data_roots[4], &commit_cids[4], &envelope_cids[4]] {
        let raw = pub_store.get_durable_object(cid).unwrap();
        let env =
            decode_envelope(&raw, &ObjectBounds::DRAFT_DEFAULT, FormatPolicy::AllowDraft).unwrap();
        assert!(!env.links().contains(&rolling.cid));
    }

    // Round-trip rolling index via read_history_index (blind, zero keys).
    let read_rolling = block_on_ready(blind_archivist.read_history_index(&rolling.cid)).unwrap();
    assert_eq!(read_rolling.index, rolling.index);
    assert_eq!(read_rolling.telemetry.remote_fetches, 1);

    // 4b. Bounded paged chain (page_size = 2 over 5 entries -> 3 pages: [E5,E4] -> [E3,E2] -> [E1]).
    let chain = block_on_ready(publisher.write_paged_history_index_chain(
        newest_first.clone(),
        2,
        None,
        &HistoryIndexOptions::new().with_verify_entries_local(true),
    ))
    .unwrap();
    assert_eq!(chain.objects_written, 3);
    assert_eq!(chain.pages.len(), 3);
    assert_eq!(chain.pages[0].cid, chain.head_cid);
    assert_eq!(chain.pages[0].index.entries(), &newest_first[0..2]);
    assert_eq!(chain.pages[0].index.prev_index(), Some(&chain.pages[1].cid));
    assert_eq!(chain.pages[1].index.entries(), &newest_first[2..4]);
    assert_eq!(chain.pages[1].index.prev_index(), Some(&chain.pages[2].cid));
    assert_eq!(chain.pages[2].index.entries(), &newest_first[4..5]);
    assert_eq!(chain.pages[2].index.prev_index(), None);

    // Walk full paged chain locally on publisher -> exact newest-to-oldest round-trip.
    let local_walk = block_on_ready(
        publisher.walk_history_index(&chain.head_cid, &HistoryIndexWalkOptions::new()),
    )
    .unwrap();
    assert_eq!(local_walk.pages.len(), 3);
    assert_eq!(local_walk.entries, newest_first);
    assert_eq!(local_walk.stopped_prev_index, None);
    assert!(!local_walk.truncated);

    // Bounded max_pages = 2 stops cleanly with truncated = true.
    let bounded_walk = block_on_ready(publisher.walk_history_index(
        &chain.head_cid,
        &HistoryIndexWalkOptions::new().with_max_pages(2),
    ))
    .unwrap();
    assert_eq!(bounded_walk.pages.len(), 2);
    assert_eq!(bounded_walk.entries, newest_first[0..4]);
    assert!(bounded_walk.truncated);

    // Blind archival host fetches the entire subtree rooted at chain.head_cid
    // using ONLY bare CIDs and visible links (ZERO decryption keys!).
    let subtree =
        block_on_ready(blind_archivist.fetch_dag_subtree_bytes(&chain.head_cid, None)).unwrap();
    assert!(subtree.complete);
    block_on_ready(blind_store.flush()).unwrap();
    assert_eq!(
        check_completeness(&blind_store, &chain.head_cid),
        CompletenessStatus::CompleteCopy
    );
    // Every single archived edition envelope, commit, and data root is now
    // durably complete on the blind archivist without holding Alice's key!
    for env_cid in &envelope_cids {
        assert_eq!(
            check_completeness(&blind_store, env_cid),
            CompletenessStatus::CompleteCopy
        );
    }

    // Retiring the oldest page H_0 locally cleanly reports stopped_prev_index
    // on offline walk_history_index without invalidating H_2 and H_1.
    block_on_ready(blind_store.delete_object(&chain.pages[2].cid)).unwrap();
    block_on_ready(blind_store.flush()).unwrap();
    let partial_walk = block_on_ready(
        blind_archivist.walk_history_index(&chain.head_cid, &HistoryIndexWalkOptions::new()),
    )
    .unwrap();
    assert_eq!(partial_walk.pages.len(), 2);
    assert_eq!(
        partial_walk.stopped_prev_index,
        Some((
            chain.pages[2].cid.clone(),
            HistoryParentStopReason::UnavailableLocally
        ))
    );
    assert!(!partial_walk.truncated);

    // 4c. Remote writer-fault HistoryIndex (outer-encrypted or link-mismatched)
    //     MUST be rejected BEFORE caching into LocalStore!
    let idx =
        HistoryIndex::rolling_window(vec![envelope_cids[4].clone()], &CommitBounds::DRAFT_DEFAULT)
            .unwrap();
    let bad_enc_key = key_from_byte(0x77);
    let outer_enc_idx = encode_object(
        &idx.required_links(),
        &encode_history_index(&idx),
        CompressionCodec::NONE,
        WriteEncryption::DraftAeadV1 {
            key: &bad_enc_key,
            nonce: [7u8; 16],
        },
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    block_on_ready(pub_store.put_object(outer_enc_idx.cid(), Arc::from(outer_enc_idx.raw_bytes())))
        .unwrap();
    block_on_ready(pub_store.flush()).unwrap();

    let err_enc =
        block_on_ready(blind_archivist.read_history_index(outer_enc_idx.cid())).unwrap_err();
    assert!(matches!(
        err_enc,
        ReadError::Object {
            source: ObjectError::MalformedEncoding { .. },
            ..
        }
    ));
    assert!(!block_on_ready(blind_store.contains_object(outer_enc_idx.cid())).unwrap());

    let bad_links_idx = encode_object(
        &[], // missing required entry link!
        &encode_history_index(&idx),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    block_on_ready(pub_store.put_object(bad_links_idx.cid(), Arc::from(bad_links_idx.raw_bytes())))
        .unwrap();
    block_on_ready(pub_store.flush()).unwrap();

    let err_links =
        block_on_ready(blind_archivist.read_history_index(bad_links_idx.cid())).unwrap_err();
    assert!(matches!(
        err_links,
        ReadError::Object {
            source: ObjectError::LinkMismatch { .. },
            ..
        }
    ));
    assert!(!block_on_ready(blind_store.contains_object(bad_links_idx.cid())).unwrap());

    // Invalid inputs rejected before mutating LocalStore.
    assert!(matches!(
        block_on_ready(publisher.write_rolling_history_index(
            newest_first.clone(),
            0,
            &HistoryIndexOptions::new(),
        )),
        Err(PublishError::Object(ObjectError::MalformedEncoding { .. }))
    ));
    assert!(matches!(
        block_on_ready(publisher.write_paged_history_index_chain(
            newest_first,
            CommitBounds::DRAFT_DEFAULT.max_history_index_entries + 1,
            None,
            &HistoryIndexOptions::new(),
        )),
        Err(PublishError::Object(ObjectError::BoundsExceeded {
            kind: BoundKind::HistoryIndexEntries,
            ..
        }))
    ));
}
