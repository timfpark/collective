use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_io::block_on;
use collective_object::{CidVersion, HashAlgorithm};
use collective_storage::LocalStore;

use super::*;
use crate::keychain::tests::provider;
use crate::objects::tests::{LIMITS, linked, object, with_account};
use crate::objects::{FsLocalStore, ObjectStore};

const TIP: MetadataNamespace = MetadataNamespace::COLLECTION_LOCAL_COMMITS;
const HISTORY: MetadataNamespace = MetadataNamespace::COLLECTION_HISTORY_PINS;
const PLACEMENT: MetadataNamespace = MetadataNamespace::from_static("synthetic.placement");

struct Claims {
    stop: Cid,
    reader: Cid,
}

impl RetentionSource for Claims {
    fn metadata(&self, ns: &MetadataNamespace, _: &[u8], value: &[u8]) -> Result<Vec<GcRetention>> {
        let cid = Cid::from_canonical_bytes_with_policy(value, FormatPolicy::DurableOnly)
            .map_err(|_| corrupt())?;
        if *ns == PLACEMENT {
            Ok(vec![GcRetention::bounded_root(cid, [self.stop.clone()])])
        } else if *ns == TIP || *ns == HISTORY {
            Ok(vec![GcRetention::root(cid)])
        } else {
            Err(corrupt())
        }
    }

    fn active(&self) -> Result<Vec<GcRetention>> {
        Ok(vec![GcRetention::exact_cids([self.reader.clone()])])
    }
}

#[test]
fn release_then_sweep_keeps_shared_children_history_tips_partial_placements_and_readers() {
    with_account(|account, path| {
        block_on(async {
            let keys = provider();
            let (shared, bytes) = object(b"shared");
            let (stop, _) = object(b"outside the placement");
            let (reader, cached) = object(b"held by reader");
            let root = |label: &[u8]| linked(std::slice::from_ref(&shared), label);
            let (retired, large) = root(&vec![4; 256 * 1024]);
            let (kept, pinned) = object(b"another pin");
            let (tip, newest) = root(b"tip");
            let (history, archive) = root(b"history");
            let (placement, partial) = linked(std::slice::from_ref(&stop), b"placement");
            let claims = || Claims {
                stop: stop.clone(),
                reader: reader.clone(),
            };
            let store =
                FsLocalStore::new(ObjectStore::create_confirmed(account, &keys, LIMITS).unwrap())
                    .with_retention_source(claims());
            for (cid, raw) in [
                (&shared, bytes.clone()),
                (&reader, cached),
                (&retired, large.clone()),
                (&kept, pinned),
                (&tip, newest),
                (&history, archive),
                (&placement, partial),
            ] {
                store.put_object(cid, raw).await.unwrap();
            }
            for (ns, cid) in [(TIP, &tip), (HISTORY, &history), (PLACEMENT, &placement)] {
                store
                    .put_metadata(&ns, b"claim", cid.as_canonical_bytes().into())
                    .await
                    .unwrap();
            }
            store.pin_object(&retired).await.unwrap();
            store.pin_object(&kept).await.unwrap();
            store.flush().await.unwrap();
            store.unpin_object(&retired).await.unwrap();
            assert_eq!(store.collect_garbage(), Err(LocalStoreError::Busy));
            assert_eq!(
                store.delete_object(&retired).await,
                Err(LocalStoreError::Pinned(retired.clone()))
            );
            store.flush().await.unwrap();
            drop(store);

            let store = FsLocalStore::new(ObjectStore::open(account, &keys).unwrap())
                .with_retention_source(claims());
            for cid in [&kept, &tip, &history, &shared, &placement, &reader] {
                assert_eq!(
                    store.delete_object(cid).await,
                    Err(LocalStoreError::Pinned(cid.clone()))
                );
            }
            let before = store.storage_usage().await.unwrap();
            let size = || path.join("data").metadata().unwrap().len();
            let allocated = size();
            let after = store.collect_garbage().unwrap();
            assert!(size() < allocated);
            assert_eq!(
                before.durable_bytes() - after.durable_bytes(),
                large.len() as u64
            );
            assert_eq!(after.live_bytes(), after.durable_bytes());
            assert_eq!(after.pinned_count, 1);
            assert!(!after.has_unflushed_changes);
            assert!(!store.contains_object(&retired).await.unwrap());
            assert_eq!(store.get_object(&shared).await.unwrap(), bytes);
            store.delete_metadata(&TIP, b"claim").await.unwrap();
            assert_eq!(
                store.delete_object(&tip).await,
                Err(LocalStoreError::Pinned(tip.clone()))
            );
            store.flush().await.unwrap();
            let saved = store.collect_garbage().unwrap();
            let id = store.checkpoint().unwrap();
            assert_eq!(store.collect_garbage().unwrap(), saved);
            assert_eq!(store.checkpoint().unwrap(), id);
            drop(store);
            let store = FsLocalStore::new(ObjectStore::open(account, &keys).unwrap());
            assert_eq!(store.storage_usage().await.unwrap(), saved);
            assert!(!store.contains_object(&tip).await.unwrap());
            for cid in [&kept, &shared, &history, &placement, &reader] {
                assert!(store.is_object_durable(cid).await.unwrap());
            }
        })
    });
}

struct LateClaim(Cid, AtomicBool);

impl RetentionSource for LateClaim {
    fn metadata(&self, _: &MetadataNamespace, _: &[u8], _: &[u8]) -> Result<Vec<GcRetention>> {
        Err(corrupt())
    }

    fn active(&self) -> Result<Vec<GcRetention>> {
        Ok(if self.1.swap(true, Ordering::SeqCst) {
            vec![GcRetention::root(self.0.clone())]
        } else {
            Vec::new()
        })
    }
}

#[test]
fn late_claims_discard_the_entire_sweep_or_explicit_deletion_before_commit() {
    for sweep in [false, true] {
        with_account(|account, _| {
            block_on(async {
                let keys = provider();
                let (cid, raw) = object(b"became retained");
                let (other, bytes) = object(b"another candidate");
                let store = FsLocalStore::new(
                    ObjectStore::create_confirmed(account, &keys, LIMITS).unwrap(),
                )
                .with_retention_source(LateClaim(cid.clone(), AtomicBool::new(false)));
                store.put_object(&cid, raw).await.unwrap();
                store.put_object(&other, bytes).await.unwrap();
                store.flush().await.unwrap();
                let before = store.storage_usage().await.unwrap();
                let error = if sweep {
                    store.collect_garbage().unwrap_err()
                } else {
                    store.delete_object(&cid).await.unwrap();
                    store.flush().await.unwrap_err()
                };
                assert_eq!(error, LocalStoreError::Pinned(cid.clone()));
                assert_eq!(store.storage_usage().await.unwrap(), before);
                store.flush().await.unwrap();
                drop(store);
                let store = FsLocalStore::new(ObjectStore::open(account, &keys).unwrap());
                assert!(store.is_object_durable(&cid).await.unwrap());
                assert!(store.is_object_durable(&other).await.unwrap());
            })
        });
    }
}

#[test]
fn incomplete_unknown_and_unclassified_retention_never_authorize_deletion() {
    with_account(|account, _| {
        block_on(async {
            let keys = provider();
            let store =
                FsLocalStore::new(ObjectStore::create_confirmed(account, &keys, LIMITS).unwrap());
            let (orphan, bytes) = object(b"must not sweep");
            store.put_object(&orphan, bytes).await.unwrap();
            let unknown: Arc<[u8]> = Arc::from([0x7f, 0]);
            let cid = Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, &unknown).unwrap();
            assert!(
                store
                    .put_object(&cid, unknown)
                    .await
                    .unwrap_err()
                    .is_corrupt_local_data()
            );
            let (pin, raw) = linked(&[cid], b"missing child");
            store.put_object(&pin, raw).await.unwrap();
            store.pin_object(&pin).await.unwrap();
            store.flush().await.unwrap();
            assert_eq!(
                store.collect_garbage(),
                Err(LocalStoreError::UnavailableLocally)
            );
            assert!(store.is_object_durable(&orphan).await.unwrap());
            store.unpin_object(&pin).await.unwrap();
            store
                .put_metadata(&PLACEMENT, b"holding", orphan.as_canonical_bytes().into())
                .await
                .unwrap();
            store.flush().await.unwrap();
            assert!(store.collect_garbage().is_err());
            drop(store);
            let store = FsLocalStore::new(ObjectStore::open(account, &keys).unwrap());
            assert!(store.is_object_durable(&orphan).await.unwrap());
            assert!(store.is_object_durable(&pin).await.unwrap());
        })
    });
}

#[test]
fn unclassified_metadata_refusal_keeps_session_lock_and_operations_intact() {
    with_account(|account, _| {
        block_on(async {
            let keys = provider();
            let store =
                FsLocalStore::new(ObjectStore::create_confirmed(account, &keys, LIMITS).unwrap());
            let (kept, bytes) = object(b"retained beside opaque metadata");
            let (added, more) = object(b"written after refusal");
            store.put_object(&kept, bytes.clone()).await.unwrap();
            store
                .put_metadata(&PLACEMENT, b"holding", kept.as_canonical_bytes().into())
                .await
                .unwrap();
            store.flush().await.unwrap();

            assert!(store.collect_garbage().unwrap_err().is_io());
            assert_eq!(
                ObjectStore::open(account, &keys).err(),
                Some(LocalStoreError::Busy)
            );
            assert_eq!(store.get_object(&kept).await.unwrap(), bytes);
            assert!(store.is_object_durable(&kept).await.unwrap());
            let usage = store.storage_usage().await.unwrap();
            assert!(!usage.has_unflushed_changes);

            assert!(store.delete_object(&kept).await.unwrap_err().is_io());
            assert_eq!(
                ObjectStore::open(account, &keys).err(),
                Some(LocalStoreError::Busy)
            );
            assert_eq!(store.get_object(&kept).await.unwrap(), bytes);

            store.put_object(&added, more.clone()).await.unwrap();
            store.flush().await.unwrap();
            assert!(store.is_object_durable(&added).await.unwrap());

            // Staging a deletion before introducing metadata in the same batch
            // refuses at flush, discards the batch, and leaves the handle live.
            store.delete_metadata(&PLACEMENT, b"holding").await.unwrap();
            store.flush().await.unwrap();
            store.delete_object(&kept).await.unwrap();
            store
                .put_metadata(&PLACEMENT, b"holding", kept.as_canonical_bytes().into())
                .await
                .unwrap();
            assert!(store.flush().await.unwrap_err().is_io());
            assert_eq!(
                ObjectStore::open(account, &keys).err(),
                Some(LocalStoreError::Busy)
            );
            assert_eq!(store.get_object(&kept).await.unwrap(), bytes);
            assert!(store.is_object_durable(&kept).await.unwrap());
            assert_eq!(
                store.get_metadata(&PLACEMENT, b"holding").await.unwrap(),
                None
            );
            store
                .put_metadata(&PLACEMENT, b"saved", added.as_canonical_bytes().into())
                .await
                .unwrap();
            store.flush().await.unwrap();
            assert!(
                store
                    .is_metadata_durable(&PLACEMENT, b"saved")
                    .await
                    .unwrap()
            );

            drop(store);
            let reopened = FsLocalStore::new(ObjectStore::open(account, &keys).unwrap());
            assert_eq!(reopened.get_object(&kept).await.unwrap(), bytes);
            assert_eq!(reopened.get_object(&added).await.unwrap(), more);
            assert!(
                reopened
                    .is_metadata_durable(&PLACEMENT, b"saved")
                    .await
                    .unwrap()
            );
        })
    });
}

#[test]
fn damaged_inventory_still_fences_unbound_reclamation_check() {
    with_account(|account, _| {
        block_on(async {
            let keys = provider();
            let mut raw = ObjectStore::create_confirmed(account, &keys, LIMITS).unwrap();
            let (cid, bytes) = object(b"corrupted before gc");
            raw.put_object(&cid, bytes).unwrap();
            raw.put_metadata(&PLACEMENT, b"holding", cid.as_canonical_bytes().into())
                .unwrap();
            raw.flush().unwrap();
            let db = &raw.0.as_ref().unwrap().db.conn;
            // Corrupt a stored row without changing row count or root so
            // `Session::check` passes and `Session::mark`'s `verify_rows` catches it.
            db.execute("UPDATE kv SET v=zeroblob(length(v)) WHERE k<>x''", [])
                .unwrap();

            let store = FsLocalStore::new(raw);
            assert!(store.collect_garbage().unwrap_err().is_corrupt_local_data());
            assert!(
                store
                    .storage_usage()
                    .await
                    .unwrap_err()
                    .is_corrupt_local_data()
            );
        })
    });
}
