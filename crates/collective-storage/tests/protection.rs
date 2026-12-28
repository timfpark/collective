use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use collective_object::Cid;
use collective_storage::protection::scripted::{KeyAccess, ScriptedEntropy, ScriptedKeyProvider};
use collective_storage::{
    CheckpointId, GcStorePlanError, LocalStore, LocalStoreError, MetadataNamespace,
    ProtectedMemoryStore, ProtectionCut, ProtectionError, RecordContext, RecordKey, RecordPurpose,
    RecoveryOutcome, SealedInventory, StoreKeyProvider, StoreRecord, plan_gc_sweep_in_store,
};

const CATALOG: MetadataNamespace = MetadataNamespace::from_static("catalog");

fn run(future: impl Future<Output = ()>) {
    let mut future = std::pin::pin!(future);
    assert_eq!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(())
    );
}

fn provider(seed: u64) -> Arc<ScriptedKeyProvider> {
    Arc::new(ScriptedKeyProvider::new(ScriptedEntropy::new(seed)))
}

async fn stage(store: &dyn LocalStore, bytes: &[u8]) -> Cid {
    let cid = Cid::from_draft_sha256(bytes);
    store.put_object(&cid, Arc::from(bytes)).await.unwrap();
    store.pin_object(&cid).await.unwrap();
    store
        .put_metadata(&CATALOG, b"tip", Arc::from(cid.as_canonical_bytes()))
        .await
        .unwrap();
    cid
}

#[test]
fn tickets_are_repeatable_but_bind_the_exact_record_location_and_inventory() {
    let keys = provider(7);
    let protection = keys.provision(None).unwrap();
    let identity = protection.identity();
    let checkpoint = CheckpointId {
        identity,
        revision: 9,
    };
    let record = StoreRecord {
        key: RecordKey::Metadata(CATALOG, b"tip".as_slice().into()),
        value: Arc::from(b"unchanged".as_slice()),
    };
    let token = protection.lookup_token(&record.key).unwrap();
    let other = RecordKey::Metadata(
        MetadataNamespace::from_static("catalogt"),
        b"ip".as_slice().into(),
    );
    let other_token = protection.lookup_token(&other).unwrap();
    assert_ne!(token, other_token);
    let context = RecordContext {
        checkpoint,
        purpose: RecordPurpose::Metadata,
        token,
    };
    let sealed = protection.seal(context, &record).unwrap();
    let retry = protection.seal(context, &record).unwrap();
    assert_ne!(sealed, retry);
    let reopened = keys.unlock(identity).unwrap();
    assert!(reopened.open(context, &sealed).unwrap() == record);
    assert_eq!(reopened.lookup_token(&record.key).unwrap(), token);

    let replay = provider(7).provision(None).unwrap();
    assert_eq!(replay.lookup_token(&record.key).unwrap(), token);
    assert_eq!(replay.seal(context, &record).unwrap(), sealed);
    let independent = provider(8).provision(None).unwrap();
    assert_ne!(independent.lookup_token(&record.key).unwrap(), token);
    assert!(independent.open(context, &sealed).is_err());

    let mut version = identity;
    version.format_version += 1;
    let mut store = identity;
    store.store[0] ^= 1;
    let mut generation = identity;
    generation.generation[0] ^= 1;
    let inventory = SealedInventory::from([(token, sealed.clone())]);
    let proof = protection.seal_checkpoint(checkpoint, &inventory).unwrap();
    reopened
        .verify_checkpoint(checkpoint, &inventory, &proof)
        .unwrap();
    for changed in [
        CheckpointId {
            identity: version,
            ..checkpoint
        },
        CheckpointId {
            identity: store,
            ..checkpoint
        },
        CheckpointId {
            identity: generation,
            ..checkpoint
        },
        CheckpointId {
            revision: 8,
            ..checkpoint
        },
    ] {
        assert!(
            protection
                .open(
                    RecordContext {
                        checkpoint: changed,
                        ..context
                    },
                    &sealed
                )
                .is_err()
        );
        assert_eq!(
            protection.verify_checkpoint(changed, &inventory, &proof),
            Err(ProtectionError::CannotVerifyStore.into())
        );
    }
    for changed in [
        RecordContext {
            purpose: RecordPurpose::Control,
            ..context
        },
        RecordContext {
            token: other_token,
            ..context
        },
    ] {
        assert!(matches!(
            protection.open(changed, &sealed),
            Err(LocalStoreError::CorruptLocalData(_))
        ));
    }
    assert!(matches!(
        protection.open(context, &sealed[1..]),
        Err(LocalStoreError::CorruptLocalData(_))
    ));
    for changed in [
        SealedInventory::new(),
        SealedInventory::from([(token, retry)]),
        SealedInventory::from([(other_token, sealed)]),
    ] {
        assert!(matches!(
            protection.verify_checkpoint(checkpoint, &changed, &proof),
            Err(LocalStoreError::CorruptLocalData(_))
        ));
    }
}

#[test]
fn losing_access_invalidates_the_lease_and_never_looks_like_absence() {
    run(async {
        let keys = provider(11);
        let owner = ProtectedMemoryStore::new(512, keys.clone());
        let store = owner.store();
        let first = owner.create().unwrap();
        let cid = stage(&store, b"retained").await;
        store.flush().await.unwrap();
        let committed = RecoveryOutcome::Selected(CheckpointId {
            revision: 1,
            ..first
        });
        let absent = Cid::from_draft_sha256(b"not retained");
        assert_eq!(
            store.get_object(&absent).await,
            Err(LocalStoreError::UnavailableLocally)
        );

        for (access, error) in [
            (KeyAccess::Denied, ProtectionError::Denied.into()),
            (KeyAccess::Locked, ProtectionError::Locked.into()),
            (KeyAccess::Unavailable, ProtectionError::Unavailable.into()),
            (KeyAccess::Missing, ProtectionError::MissingKey.into()),
            (KeyAccess::Wrong, ProtectionError::CannotVerifyStore.into()),
            (KeyAccess::Busy, LocalStoreError::Busy),
        ] {
            keys.set_access(access);
            assert_eq!(store.get_object(&absent).await, Err(error.clone()));
            assert_eq!(owner.recover(), Err(error));
            keys.set_access(KeyAccess::Unlocked);
            assert_eq!(store.flush().await, Err(ProtectionError::Locked.into()));
            assert_eq!(owner.recover(), Ok(committed));
        }

        let lease = keys.unlock(first.identity).unwrap();
        keys.script_rechecks([KeyAccess::Unlocked, KeyAccess::Locked]);
        assert_eq!(
            store.unpin_object(&cid).await,
            Err(ProtectionError::Locked.into())
        );
        keys.set_access(KeyAccess::Unlocked);
        assert_eq!(lease.recheck(), Err(ProtectionError::Locked.into()));
        keys.reject_next_checkpoint();
        assert_eq!(
            owner.recover(),
            Err(ProtectionError::CannotVerifyStore.into())
        );
        assert_eq!(owner.recover(), Ok(committed));
        keys.reject_next_record();
        assert!(matches!(
            store.get_object(&cid).await,
            Err(LocalStoreError::CorruptLocalData(_))
        ));
        assert!(store.unpin_object(&cid).await.is_err());
        assert_eq!(owner.recover(), Ok(committed));
        assert!(store.is_pinned(&cid).await.unwrap());
        assert_eq!(store.get_object(&cid).await.unwrap().as_ref(), b"retained");
        drop(owner);
        assert_eq!(
            store.get_object(&cid).await,
            Err(ProtectionError::Locked.into())
        );
    });
}

#[test]
fn lookup_collisions_and_failed_sealing_cannot_replace_committed_rows() {
    run(async {
        let keys = provider(13);
        let owner = ProtectedMemoryStore::new(512, keys.clone());
        let store = owner.store();
        keys.fail_entropy_after(0);
        assert_eq!(
            owner.create(),
            Err(ProtectionError::EntropyUnavailable.into())
        );
        owner.create().unwrap();
        let cid = stage(&store, b"original").await;
        keys.collide(
            RecordKey::Metadata(CATALOG, b"alias".as_slice().into()),
            RecordKey::Metadata(CATALOG, b"tip".as_slice().into()),
        );
        let collision = LocalStoreError::Protection(ProtectionError::LookupCollision);
        assert_eq!(
            store.put_metadata(&CATALOG, b"alias", Arc::from([])).await,
            Err(collision.clone())
        );
        store.flush().await.unwrap();
        let before = store.storage_usage().await.unwrap();
        assert_eq!(
            store.get_metadata(&CATALOG, b"alias").await,
            Err(collision.clone())
        );
        assert_eq!(
            store.delete_metadata(&CATALOG, b"alias").await,
            Err(collision)
        );
        assert_eq!(store.storage_usage().await.unwrap(), before);

        stage(&store, b"abandoned").await;
        keys.fail_entropy_after(1);
        assert_eq!(
            store.flush().await,
            Err(ProtectionError::EntropyUnavailable.into())
        );
        assert!(store.flush().await.is_err());
        owner.recover().unwrap();
        assert_eq!(store.storage_usage().await.unwrap(), before);
        assert_eq!(
            store.get_metadata(&CATALOG, b"tip").await.unwrap(),
            Some(Arc::from(cid.as_canonical_bytes()))
        );
    });
}

#[test]
fn uncertain_flush_fences_mutation_and_gc_until_the_entire_decision_is_verified() {
    run(async {
        for cut in [ProtectionCut::BeforeFlush, ProtectionCut::AfterFlush] {
            let keys = provider(17);
            let owner = ProtectedMemoryStore::new(512, keys.clone());
            let store = owner.store();
            let first = owner.create().unwrap();
            let old = stage(&store, b"old").await;
            store.flush().await.unwrap();
            store.unpin_object(&old).await.unwrap();
            store.delete_object(&old).await.unwrap();
            let new = stage(&store, b"replacement").await;
            owner.inject_cut(cut);
            assert_eq!(store.flush().await, Err(LocalStoreError::OutcomeUnknown));
            assert_eq!(store.flush().await, Err(LocalStoreError::OutcomeUnknown));
            owner.simulate_crash();
            keys.reject_next_checkpoint();
            assert_eq!(
                owner.recover(),
                Err(ProtectionError::CannotVerifyStore.into())
            );
            for attempted in [
                store.pin_object(&old).await,
                store.unpin_object(&new).await,
                store.delete_object(&old).await,
                store.put_object(&old, Arc::from(b"old".as_slice())).await,
                store.put_metadata(&CATALOG, b"tip", Arc::from([])).await,
                store.delete_metadata(&CATALOG, b"tip").await,
            ] {
                assert_eq!(attempted, Err(LocalStoreError::OutcomeUnknown));
            }
            assert_eq!(owner.rotate(), Err(LocalStoreError::OutcomeUnknown));
            assert_eq!(
                plan_gc_sweep_in_store(&store, &BTreeSet::new(), &[]).await,
                Err(GcStorePlanError::LocalStore(
                    LocalStoreError::OutcomeUnknown
                ))
            );

            let (cid, bytes, revision) = if cut == ProtectionCut::BeforeFlush {
                (old, b"old".as_slice(), 1)
            } else {
                (new, b"replacement".as_slice(), 2)
            };
            let selected = RecoveryOutcome::Selected(CheckpointId { revision, ..first });
            assert_eq!(owner.recover(), Ok(selected));
            assert_eq!(owner.recover(), Ok(selected));
            assert_eq!(store.list_object_cids().await.unwrap(), vec![cid.clone()]);
            assert_eq!(store.get_object(&cid).await.unwrap().as_ref(), bytes);
            assert_eq!(
                store.get_metadata(&CATALOG, b"tip").await.unwrap(),
                Some(Arc::from(cid.as_canonical_bytes()))
            );
            let usage = store.storage_usage().await.unwrap();
            assert_eq!(usage.durable_object_bytes, bytes.len() as u64);
            assert_eq!(
                usage.durable_pinned_object_bytes,
                usage.durable_object_bytes
            );
            assert!(!usage.has_unflushed_changes);
            assert_eq!(
                store.pinned_cids().await.unwrap(),
                BTreeSet::from([cid.clone()])
            );
            store.unpin_object(&cid).await.unwrap();
        }
    });
}

#[test]
fn first_use_never_replaces_an_orphan_or_opens_an_unverified_empty_store() {
    use ProtectionCut::*;
    run(async {
        for cut in [
            BeforeCreate,
            AfterCreate,
            BeforeFlush,
            AfterFlush,
            BeforeSwitch,
            AfterSwitch,
        ] {
            let keys = provider(19);
            let owner = ProtectedMemoryStore::new(512, keys.clone());
            let store = owner.store();
            assert!(store.list_object_cids().await.is_err());
            owner.inject_cut(cut);
            assert_eq!(owner.create(), Err(LocalStoreError::OutcomeUnknown));
            owner.simulate_crash();
            assert_eq!(owner.create(), Err(LocalStoreError::OutcomeUnknown));
            match cut {
                BeforeCreate => {
                    keys.set_access(KeyAccess::Unavailable);
                    assert_eq!(owner.recover(), Err(ProtectionError::Unavailable.into()));
                    keys.set_access(KeyAccess::Unlocked);
                    assert_eq!(owner.recover(), Ok(RecoveryOutcome::NotCreated));
                    owner.create().unwrap();
                }
                AfterCreate | BeforeFlush => {
                    assert_eq!(
                        owner.recover(),
                        Err(ProtectionError::IncompleteCreation.into())
                    );
                    assert_eq!(store.flush().await, Err(LocalStoreError::OutcomeUnknown));
                    assert_eq!(owner.create(), Err(LocalStoreError::OutcomeUnknown));
                }
                _ => {
                    keys.reject_next_checkpoint();
                    assert_eq!(
                        owner.recover(),
                        Err(ProtectionError::CannotVerifyStore.into())
                    );
                    assert!(store.storage_usage().await.is_err());
                    assert!(matches!(owner.recover(), Ok(RecoveryOutcome::Selected(_))));
                    assert_eq!(store.storage_usage().await.unwrap().live_bytes(), 0);
                }
            }
        }
    });
}

#[test]
fn rotation_follows_only_the_verified_switch_and_resumes_retirement() {
    use ProtectionCut::*;
    run(async {
        for cut in [
            BeforeCreate,
            AfterCreate,
            BeforeFlush,
            AfterFlush,
            BeforeSwitch,
            AfterSwitch,
            BeforeRetire,
            AfterRetire,
        ] {
            let keys = provider(23);
            let owner = ProtectedMemoryStore::new(512, keys.clone());
            let original = owner.create().unwrap();
            let store = owner.store();
            let cid = stage(&store, b"shared").await;
            store.flush().await.unwrap();
            let usage = store.storage_usage().await.unwrap();
            let name = RecordKey::Object(cid.clone());
            let old = keys.unlock(original.identity).unwrap();
            let old_token = old.lookup_token(&name).unwrap();
            owner.inject_cut(cut);
            assert_eq!(owner.rotate(), Err(LocalStoreError::OutcomeUnknown));
            owner.simulate_crash();
            keys.reject_next_checkpoint();
            assert_eq!(
                owner.recover(),
                Err(ProtectionError::CannotVerifyStore.into())
            );
            assert_eq!(
                store.unpin_object(&cid).await,
                Err(LocalStoreError::OutcomeUnknown)
            );
            assert_eq!(old.recheck().is_ok(), cut != AfterRetire);

            let RecoveryOutcome::Selected(selected) = owner.recover().unwrap() else {
                panic!("a committed store must survive rotation");
            };
            let switched = matches!(cut, AfterSwitch | BeforeRetire | AfterRetire);
            assert_eq!(selected.identity.store, original.identity.store);
            assert_eq!(selected.identity != original.identity, switched);
            let token = keys
                .unlock(selected.identity)
                .unwrap()
                .lookup_token(&name)
                .unwrap();
            assert_eq!(token != old_token, switched);
            assert_eq!(old.recheck().is_err(), switched);
            assert_eq!(store.get_object(&cid).await.unwrap().as_ref(), b"shared");
            assert!(store.is_pinned(&cid).await.unwrap());
            assert_eq!(store.storage_usage().await.unwrap(), usage);
            assert_eq!(owner.recover(), Ok(RecoveryOutcome::Selected(selected)));
        }
    });
}
