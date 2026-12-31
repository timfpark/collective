use std::cell::Cell;
use std::io;
use std::path::PathBuf;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, SystemTime};

use collective_object::{
    Commit, CommitParentRef, CompressionCodec, ObjectRef, Schema, WriteEncryption,
    encode_commit_object, encode_object,
};
use collective_runtime::ChaCha20Rng;
use collective_storage::protection::scripted::{ScriptedEntropy, ScriptedKeyProvider};
use collective_storage::{ProtectedMemoryStore, ProtectionCut};

use super::*;
use crate::Identity;

fn run(future: impl Future<Output = ()>) {
    let mut future = std::pin::pin!(future);
    assert_eq!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(())
    );
}

fn new_owner() -> ProtectedMemoryStore {
    let owner = ProtectedMemoryStore::with_policy(
        1 << 20,
        Arc::new(ScriptedKeyProvider::new(ScriptedEntropy::new(349))),
        FormatPolicy::DurableOnly,
    );
    owner.create().unwrap();
    owner
}

async fn register(
    owner: &ProtectedMemoryStore,
    account: &Path,
    root: &Path,
) -> Result<FolderKey, Error> {
    Catalog::register(
        account,
        &mut owner.store(),
        Directory::open(root)?,
        &["notes"],
        &mut ChaCha20Rng::from_seed_u64(349),
    )
    .await
}

// The memory double never writes either directory.
async fn fixture() -> (ProtectedMemoryStore, PathBuf, Directory) {
    let owner = new_owner();
    let root = std::env::current_dir().unwrap();
    let account = root.join("docs");
    register(&owner, &account, &root.join("src")).await.unwrap();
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

#[derive(Clone, Copy, Debug)]
enum VolumeChange {
    Device,
    Inode,
    CreationTime,
    NoCreationTime,
}

// Only replace the OS observations, never the binding or the comparison.
// `run` completes the whole probe in one poll on this thread.
thread_local! {
    static CHANGE: Cell<Option<VolumeChange>> = const { Cell::new(None) };
}

fn simulate(change: VolumeChange) -> impl Drop {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            CHANGE.set(None);
        }
    }
    assert!(CHANGE.replace(Some(change)).is_none());
    Reset
}

pub(super) fn observed_identity((device, inode): Identity) -> Identity {
    match CHANGE.get() {
        Some(VolumeChange::Device) => (device ^ 1, inode),
        Some(VolumeChange::Inode) => (device, inode ^ 1),
        _ => (device, inode),
    }
}

pub(super) fn observed_creation(created: io::Result<SystemTime>) -> io::Result<SystemTime> {
    match CHANGE.get() {
        Some(VolumeChange::NoCreationTime) => Err(io::ErrorKind::Unsupported.into()),
        Some(VolumeChange::CreationTime) => created.map(|time| time + Duration::from_nanos(1)),
        _ => created,
    }
}

#[test]
fn unavailable_creation_time_prevents_first_registration() {
    run(async {
        let owner = new_owner();
        let before = owner.recover().unwrap();
        let root = std::env::current_dir().unwrap();
        let _change = simulate(VolumeChange::NoCreationTime);
        let result = register(&owner, &root.join("docs"), &root.join("src")).await;
        assert!(matches!(result, Err(Error::Inaccessible { path, source })
            if path == root.join("src") && source.kind() == io::ErrorKind::Unsupported));
        let store = owner.store();
        assert!(store.list_metadata_keys(&FOLDERS).await.unwrap().is_empty());
        assert!(!store.storage_usage().await.unwrap().has_unflushed_changes);
        assert_eq!(owner.recover().unwrap(), before);
    });
}

#[test]
fn remount_requires_the_original_device_inode_and_creation_time() {
    run(async {
        let (owner, account, caller) = fixture().await;
        let store = owner.store();
        let first = objects(None, "saved");
        let view = Catalog::open(&account, &store).await.unwrap();
        let history = view.history(&caller).unwrap();
        let saved = history.propose([1; 16], 1, &first[1]).unwrap();
        let changes = Catalog::prepare_save(&account, &store, &caller, &saved)
            .await
            .unwrap();
        stage(&store, &first, changes).await;
        store.flush().await.unwrap();
        let checkpoint = owner.recover().unwrap();
        let view = Catalog::open(&account, &store).await.unwrap();
        let root = view.registry().require(&caller).unwrap().root().to_owned();
        let next = objects(Some(first[1].cid()), "next");
        let request = view
            .history(&caller)
            .unwrap()
            .propose([2; 16], 2, &next[1])
            .unwrap();

        let inventory = async || {
            let mut rows = Vec::new();
            for ns in [FOLDERS, EDITIONS, LOCAL_COMMITS_NAMESPACE] {
                for key in store.list_metadata_keys(&ns).await.unwrap() {
                    let value = required(&store, &ns, &key).await.unwrap();
                    rows.push((ns.clone(), key, value));
                }
            }
            (rows, store.pinned_cids().await.unwrap())
        };
        let before = inventory().await;
        for change in [
            VolumeChange::Device,
            VolumeChange::Inode,
            VolumeChange::CreationTime,
            VolumeChange::NoCreationTime,
        ] {
            let refused = |error| match change {
                VolumeChange::NoCreationTime => {
                    matches!(error, Error::Inaccessible { path, source }
                        if path == root && source.kind() == io::ErrorKind::Unsupported)
                }
                _ => matches!(error, Error::Changed(path) if path == root),
            };
            let probe = simulate(change);
            assert!(
                Catalog::open(&account, &store).await.is_err_and(refused),
                "{change:?}"
            );
            assert!(
                Catalog::prepare_save(&account, &store, &caller, &request)
                    .await
                    .is_err_and(refused),
                "{change:?}"
            );
            assert!(
                register(&owner, &account, &root).await.is_err_and(refused),
                "{change:?}"
            );
            assert!(inventory().await == before, "{change:?}");
            assert!(!store.storage_usage().await.unwrap().has_unflushed_changes);
            drop(probe);

            assert_eq!(owner.recover().unwrap(), checkpoint);
            let restored = Catalog::open(&account, &store).await.unwrap();
            let history = restored.history(&caller).unwrap();
            assert_eq!(history.edition(1).unwrap(), first[1].cid());
            assert!(history.saved_base() == history.outcome(&saved).unwrap());
            assert_eq!(
                Catalog::prepare_save(&account, &store, &caller, &request)
                    .await
                    .unwrap()
                    .pin,
                *next[1].cid()
            );
        }
    });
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
