use std::fs;
use std::sync::Arc;

use collective_object::{Cid, CidVersion, FormatPolicy::DurableOnly, HashAlgorithm};
use collective_runtime::ChaCha20Rng;
use collective_storage::protection::scripted::{ScriptedEntropy, ScriptedKeyProvider};
use collective_storage::{MetadataNamespace, ProtectedMemoryStore};
use collective_working_folder::{Catalog, Directory};

use super::*;
use crate::control::PrivateDir;

fn memory() -> ProtectedMemoryStore {
    let owner = ProtectedMemoryStore::with_policy(
        1 << 20,
        Arc::new(ScriptedKeyProvider::new(ScriptedEntropy::new(384))),
        DurableOnly,
    );
    owner.create().unwrap();
    owner
}

#[tokio::test]
async fn review_reports_each_binding_but_never_rebinds_or_repairs_a_missing_tree() {
    let dir = PrivateDir::new();
    let account = dir.0.join("account");
    let root = dir.0.join("working");
    let other = dir.0.join("other");
    for path in [&account, &root, &other] {
        fs::create_dir(path).unwrap();
    }
    fs::write(root.join("file"), b"unsaved work").unwrap();
    let owner = memory();
    let mut store = owner.store();
    let mut rng = ChaCha20Rng::from_seed_u64(384);
    for path in [&root, &other] {
        Catalog::register(
            &account,
            &mut store,
            Directory::open(path).unwrap(),
            &[],
            &mut rng,
        )
        .await
        .unwrap();
    }
    let inspect = || audit::inspect(store.as_ref(), &account);
    assert!(inspect().await.unwrap().ready);
    assert_eq!(
        audit::check_destination(store.as_ref(), &root.join("archive")).await,
        Err(Failure::Archive)
    );
    let target = Target {
        account: root.join("new-account"),
        #[cfg(target_os = "linux")]
        enrollment: dir.0.join("settings"),
    };
    let mut rejected = 0;
    for key in store.list_metadata_keys(&FOLDERS).await.unwrap() {
        let value = store.get_metadata(&FOLDERS, &key).await.unwrap().unwrap();
        rejected += usize::from(check_binding(&target, &FOLDERS, &key, &value).is_err());
    }
    assert_eq!(rejected, 1);
    let moved = dir.0.join("disconnected");
    fs::rename(&root, &moved).unwrap();
    let report = inspect().await.unwrap();
    assert!(!report.ready && report.text.contains("missing or inaccessible"));
    assert!(report.text.contains("matched") && !root.exists());
    fs::create_dir(&root).unwrap();
    let report = inspect().await.unwrap();
    assert!(!report.ready && report.text.contains("changed"));
    assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
    fs::remove_dir(&root).unwrap();
    fs::rename(moved, &root).unwrap();
    assert!(inspect().await.unwrap().ready);
    assert_eq!(fs::read(root.join("file")).unwrap(), b"unsaved work");
}

#[tokio::test]
async fn rollback_review_requires_the_bound_policy_signed_head_and_commit_without_conflicts() {
    const ID: &[u8] =
        include_bytes!("../../../../../../spec/vectors/public-collection-v1/valid/binary-id.bin");
    const GENESIS: &[u8] =
        include_bytes!("../../../../../../spec/vectors/public-collection-v1/valid/genesis.bin");
    const HEAD: &[u8] =
        include_bytes!("../../../../../../spec/vectors/public-collection-v1/valid/h1.bin");
    const COMMIT: &[u8] =
        include_bytes!("../../../../../../spec/vectors/public-collection-v1/valid/p1.bin");
    let dir = PrivateDir::new();
    let owner = memory();
    let store = owner.store();
    let inspect = || audit::inspect(store.as_ref(), &dir.0);
    let cid =
        |bytes: &[u8]| Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, bytes).unwrap();
    let policy = cid(GENESIS);
    let anchor = [&[0][..], policy.as_canonical_bytes()].concat();
    let policies = MetadataNamespace::COLLECTION_POLICIES;
    store.put_object(&policy, GENESIS.into()).await.unwrap();
    store
        .put_metadata(&policies, ID, anchor.into())
        .await
        .unwrap();
    store
        .put_metadata(
            &policies,
            &[ID, &[0; 8]].concat(),
            policy.as_canonical_bytes().into(),
        )
        .await
        .unwrap();
    store
        .put_metadata(&MetadataNamespace::COLLECTION_HEADS, ID, HEAD.into())
        .await
        .unwrap();
    store.flush().await.unwrap();
    let report = inspect().await.unwrap();
    assert!(!report.ready && report.text.contains("missing or conflicting proof"));
    store.put_object(&cid(COMMIT), COMMIT.into()).await.unwrap();
    store.flush().await.unwrap();
    let report = inspect().await.unwrap();
    assert!(
        report.ready && report.text.contains("policy 0") && report.text.contains("latest head 0:1"),
        "{}",
        report.text
    );
    store
        .put_metadata(
            &MetadataNamespace::COLLECTION_EQUIVOCATIONS,
            ID,
            HEAD.into(),
        )
        .await
        .unwrap();
    store.flush().await.unwrap();
    assert!(!inspect().await.unwrap().ready);
}
