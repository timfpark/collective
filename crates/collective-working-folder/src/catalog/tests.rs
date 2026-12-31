use std::path::PathBuf;
use std::task::{Context, Poll, Waker};

use collective_object::{
    Commit, CommitParentRef, CompressionCodec, ObjectRef, Schema, WriteEncryption,
    encode_commit_object, encode_object,
};
use collective_runtime::ChaCha20Rng;
use collective_storage::protection::scripted::{ScriptedEntropy, ScriptedKeyProvider};
use collective_storage::{ProtectedMemoryStore, ProtectionCut};

use super::*;

fn run(future: impl Future<Output = ()>) {
    let mut future = std::pin::pin!(future);
    assert_eq!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(())
    );
}

// The memory double never writes either directory.
async fn fixture() -> (ProtectedMemoryStore, PathBuf, Directory) {
    let owner = ProtectedMemoryStore::with_policy(
        1 << 20,
        Arc::new(ScriptedKeyProvider::new(ScriptedEntropy::new(349))),
        FormatPolicy::DurableOnly,
    );
    owner.create().unwrap();
    let root = std::env::current_dir().unwrap();
    let account = root.join("docs");
    Catalog::register(
        &account,
        &mut owner.store(),
        Directory::open(&root.join("src")).unwrap(),
        &["notes"],
        &mut ChaCha20Rng::from_seed_u64(349),
    )
    .await
    .unwrap();
    (
        owner,
        account,
        Directory::open(&root.join("src/catalog")).unwrap(),
    )
}

fn objects(parent: Option<&Cid>, message: &str) -> [EncodedObject; 2] {
    let mut entity = Vec::new();
    Schema {
        namespace_uuid: 0x04c2ee80_579f_4c70_befa_10aa016c4ce9_u128.to_be_bytes(),
        entity_type: "page",
        schema_version: 1,
    }
    .encode_prefix(&mut entity)
    .unwrap();
    entity.extend(message.as_bytes());
    let data = encode_object(
        &[],
        &entity,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::PUBLIC_V1,
        FormatPolicy::DurableOnly,
    )
    .unwrap();
    let commit = Commit::new(
        ObjectRef::public(data.cid().clone()),
        parent
            .cloned()
            .map(CommitParentRef::bare)
            .into_iter()
            .collect(),
        None,
        message,
        None,
        &CommitBounds::PUBLIC_V1,
    )
    .unwrap();
    let encoded = encode_commit_object(
        &commit,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::PUBLIC_V1,
        &CommitBounds::PUBLIC_V1,
        FormatPolicy::DurableOnly,
    )
    .unwrap();
    [data, encoded]
}

async fn stage(store: &dyn LocalStore, objects: &[EncodedObject], changes: SaveMutations) {
    for object in objects {
        store
            .put_object(object.cid(), object.raw_bytes().into())
            .await
            .unwrap();
    }
    store.pin_object(&changes.pin).await.unwrap();
    for put in changes.puts {
        store
            .put_metadata(&put.namespace, &put.key, put.value)
            .await
            .unwrap();
    }
}

#[test]
fn one_barrier_binds_the_reply_to_the_reviewed_operation_and_never_replays_it() {
    run(async {
        let (owner, account, caller) = fixture().await;
        let store = owner.store();
        let first = objects(None, "first");
        let rival = objects(None, "rival");
        let old = Catalog::open(&account, &store).await.unwrap();
        let history = old.history(&caller).unwrap();
        let request = history.propose([1; 16], 1, &first[1]).unwrap();
        let other = history.propose([2; 16], 1, &rival[1]).unwrap();
        let reused = history.propose([1; 16], 1, &rival[1]).unwrap();
        for cut in [ProtectionCut::BeforeFlush, ProtectionCut::AfterFlush] {
            let changes = Catalog::prepare_save(&account, &store, &caller, &request)
                .await
                .unwrap();
            assert!(!store.storage_usage().await.unwrap().has_unflushed_changes);
            stage(&store, &first, changes).await;
            assert!(!store.is_object_durable(first[1].cid()).await.unwrap());
            assert!(matches!(
                Catalog::open(&account, &store).await,
                Err(Error::Storage(LocalStoreError::Busy))
            ));
            owner.inject_cut(cut);
            assert_eq!(store.flush().await, Err(LocalStoreError::OutcomeUnknown));
            owner.simulate_crash();
            owner.recover().unwrap();
            let reopened = Catalog::open(&account, &store).await.unwrap();
            let history = reopened.history(&caller).unwrap();
            let result = history.outcome(&request).unwrap();
            if cut == ProtectionCut::BeforeFlush {
                assert!(result.is_none());
                assert!(store.pinned_cids().await.unwrap().is_empty());
                assert!(store.list_object_cids().await.unwrap().is_empty());
            } else {
                assert_eq!(&result.unwrap().commit, first[1].cid());
                assert_eq!(history.next_number().unwrap(), 2);
                assert!(matches!(
                    history.outcome(&reused),
                    Err(Error::OperationConflict)
                ));
                assert!(matches!(
                    history.propose([3; 16], 2, &rival[1]),
                    Err(Error::InvalidCommit)
                ));
            }
        }
        assert!(matches!(
            Catalog::prepare_save(&account, &store, &caller, &request).await,
            Err(Error::OperationConflict)
        ));
        assert!(matches!(
            Catalog::prepare_save(&account, &store, &caller, &other).await,
            Err(Error::BaseChanged(_))
        ));
        assert!(!store.storage_usage().await.unwrap().has_unflushed_changes);
    });
}

#[test]
fn missing_retained_claims_or_data_are_not_numbering_gaps() {
    run(async {
        let (owner, account, caller) = fixture().await;
        let store = owner.store();
        let first = objects(None, "first");
        let next = objects(Some(first[1].cid()), "second");
        let last = objects(Some(next[1].cid()), "third");
        let mut requests = Vec::new();
        for (number, objects) in [(1, &first), (3, &next), (4, &last)] {
            let view = Catalog::open(&account, &store).await.unwrap();
            let request = view
                .history(&caller)
                .unwrap()
                .propose([number as u8; 16], number, &objects[1])
                .unwrap();
            let changes = Catalog::prepare_save(&account, &store, &caller, &request)
                .await
                .unwrap();
            stage(&store, objects, changes).await;
            store.flush().await.unwrap();
            requests.push(request);
        }
        let view = Catalog::open(&account, &store).await.unwrap();
        let history = view.history(&caller).unwrap();
        assert_eq!(history.edition(2), Err(LocalStoreError::UnavailableLocally));
        assert_eq!(history.next_number().unwrap(), 5);
        for (request, number) in requests.iter().zip([1, 3, 4]) {
            assert_eq!(history.outcome(request).unwrap().unwrap().number, number);
        }
        assert!(matches!(
            history.propose([4; 16], 2, &next[1]),
            Err(Error::InvalidEditionNumber)
        ));
        let proposed = objects(Some(last[1].cid()), "fourth");
        let request = history.propose([5; 16], 5, &proposed[1]).unwrap();
        let damaged = async || {
            store.flush().await.unwrap();
            assert!(matches!(
                Catalog::open(&account, &store).await,
                Err(Error::Storage(LocalStoreError::CorruptLocalData(_)))
            ));
            assert!(matches!(
                Catalog::prepare_save(&account, &store, &caller, &request).await,
                Err(Error::Storage(LocalStoreError::CorruptLocalData(_)))
            ));
        };
        let labels = store.list_metadata_keys(&EDITIONS).await.unwrap();
        let key = history.key();
        let tip = store
            .get_metadata(&LOCAL_COMMITS_NAMESPACE, key.as_bytes())
            .await
            .unwrap()
            .unwrap();
        let stale = PendingLocalCommitTip::new(first[1].cid().clone(), None);
        store
            .put_metadata(
                &LOCAL_COMMITS_NAMESPACE,
                key.as_bytes(),
                encode_pending_local_commit_tip(&stale).into(),
            )
            .await
            .unwrap();
        damaged().await;
        store
            .put_metadata(&LOCAL_COMMITS_NAMESPACE, key.as_bytes(), tip)
            .await
            .unwrap();
        for (namespace, name) in [
            (&EDITIONS, labels[0].as_ref()),
            (&LOCAL_COMMITS_NAMESPACE, key.as_bytes()),
        ] {
            let original = store.get_metadata(namespace, name).await.unwrap().unwrap();
            store.delete_metadata(namespace, name).await.unwrap();
            damaged().await;
            store.put_metadata(namespace, name, original).await.unwrap();
        }
        store.unpin_object(first[1].cid()).await.unwrap();
        damaged().await;
        store.pin_object(first[1].cid()).await.unwrap();
        store.delete_object(first[0].cid()).await.unwrap();
        damaged().await;
    });
}

#[test]
fn classification_rejects_unknown_layouts_and_draft_or_wrapped_folder_tips() {
    run(async {
        let (owner, account, caller) = fixture().await;
        let store = owner.store();
        let [data, commit] = objects(None, "page");
        let view = Catalog::open(&account, &store).await.unwrap();
        let history = view.history(&caller).unwrap();
        let request = history.propose([1; 16], 1, &commit).unwrap();
        let changes = Catalog::prepare_save(&account, &store, &caller, &request)
            .await
            .unwrap();
        for put in changes.puts {
            let classify = |bytes| metadata_retention(&put.namespace, &put.key, bytes);
            assert_eq!(
                classify(&put.value).unwrap(),
                [GcRetention::Root(commit.cid().clone())]
            );
            assert!(classify(&put.value[..put.value.len() - 1]).is_err());
            let mut invalid = put.value.to_vec();
            invalid[0] = 2;
            assert!(classify(&invalid).is_err());
            assert!(
                metadata_retention(&put.namespace, &put.key[..put.key.len() - 1], &put.value)
                    .is_err()
            );
        }
        let key = history.key();
        let draft = PendingLocalCommitTip::new(Cid::from_draft_sha256(b"draft"), None);
        let wrapped = PendingLocalCommitTip::new(commit.cid().clone(), Some(data.cid().clone()));
        for tip in [&draft, &wrapped] {
            assert!(
                metadata_retention(
                    &LOCAL_COMMITS_NAMESPACE,
                    key.as_bytes(),
                    &encode_pending_local_commit_tip(tip)
                )
                .is_err()
            );
        }
        assert!(metadata_retention(&MetadataNamespace::COLLECTION_HEADS, b"other", &[]).is_err());
    });
}
