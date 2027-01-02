use std::fs::{self, Permissions};
use std::io::Write;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::Path;

use collective_object::{
    CidVersion, CompressionCodec, HashAlgorithm, Schema, WriteEncryption, encode_object,
};
use collective_storage::{metadata_entry_bytes, pin_record_bytes};
use sha2::{Digest, Sha256};

use super::*;
use crate::keychain::tests::provider;

pub(crate) const LIMITS: Limits = Limits::new(64 << 20, 256 << 20);

pub(crate) fn with_account(test: impl FnOnce(&PrivateDirectory, &Path)) {
    let temp = tempfile::Builder::new()
        .permissions(Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let path = temp.path().canonicalize().unwrap();
    let trusted = File::open(&path).unwrap();
    let account = PrivateDirectory::anchor(&path, &trusted);
    #[cfg(target_os = "linux")]
    if matches!(
        nix::sys::statfs::fstatfs(&trusted)
            .unwrap()
            .filesystem_type(),
        nix::sys::statfs::OVERLAYFS_SUPER_MAGIC | nix::sys::statfs::TMPFS_MAGIC
    ) {
        assert!(account.is_err_and(|e| e.kind() == ErrorKind::Unsupported));
        return;
    }
    test(&account.unwrap(), &path.join(STORE));
}

pub(crate) fn object(payload: &[u8]) -> (Cid, Arc<[u8]>) {
    linked(&[], payload)
}

pub(super) fn linked(links: &[Cid], payload: &[u8]) -> (Cid, Arc<[u8]>) {
    let mut entity = Vec::new();
    Schema {
        namespace_uuid: 0xc15d1f01_42a3_469c_a501_f98d57154a67_u128.to_be_bytes(),
        entity_type: "sample",
        schema_version: 1,
    }
    .encode_prefix(&mut entity)
    .unwrap();
    entity.extend_from_slice(payload);
    let (cid, raw) = encode_object(
        links,
        &entity,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::PUBLIC_V1,
        FormatPolicy::DurableOnly,
    )
    .unwrap()
    .into_parts();
    (cid, raw.into())
}

fn only_row(store: &ObjectStore) -> (Vec<u8>, Vec<u8>) {
    let db = &store.0.as_ref().unwrap().db.conn;
    db.query_row("SELECT k,v FROM kv WHERE k <> x''", [], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })
    .unwrap()
}

#[test]
fn rotation_at_the_logical_ceiling_reblinds_every_name_and_preserves_the_batch() {
    use async_io::block_on;
    use collective_storage::LocalStore;

    with_account(|account, path| {
        let keys = provider();
        let (cid, data) = object(b"retained object");
        let ns = MetadataNamespace::from_static("catalog");
        let note = b"this local draft is not published";
        let logical = data.len() as u64
            + pin_record_bytes(&cid)
            + metadata_entry_bytes(&ns, b"tip", note).unwrap();
        let limits = Limits::new(logical, 4 << 20);
        let mut store = ObjectStore::create_confirmed(account, &keys, limits).unwrap();
        store.put_object(&cid, data.clone()).unwrap();
        store.pin_object(&cid).unwrap();
        store.flush().unwrap();
        store
            .put_metadata(&ns, b"tip", Arc::from(note.as_slice()))
            .unwrap();
        let store = FsLocalStore::new(store);
        let id = store.checkpoint().unwrap().identity;
        assert_eq!(store.rotate(&keys).unwrap(), Rotation::Rotated);
        assert_eq!(store.checkpoint().unwrap().revision, 2);
        assert_eq!(
            keys.unlock(id).err(),
            Some(ProtectionError::MissingKey.into())
        );
        assert!(!path.join("data").exists() && !path.join("data-wal").exists());
        assert_eq!(
            block_on(store.storage_usage()).unwrap().durable_bytes(),
            logical
        );
        drop(store);

        let mut store = ObjectStore::open(account, &keys).unwrap();
        let rows = |store: &ObjectStore| {
            let session = store.0.as_ref().unwrap();
            let tokens: BTreeSet<_> = session.flushed.pages.keys().copied().collect();
            let mut sealed = BTreeSet::from([session.root.clone()]);
            for token in &tokens {
                sealed.insert(read(&session.db.conn, &token.0).unwrap().unwrap());
            }
            (tokens, sealed, session.db.files.name.clone())
        };
        let (tokens, sealed, name) = rows(&store);
        let usage = store.storage_usage().unwrap();
        assert_eq!(tokens.len(), 3);
        assert_eq!(store.rotate(&keys).unwrap(), Rotation::Rotated);
        let (next_tokens, next_sealed, next_name) = rows(&store);
        assert!(tokens.is_disjoint(&next_tokens) && sealed.is_disjoint(&next_sealed));
        assert_ne!(name, next_name);
        assert!(!path.join(name).exists() && path.join(next_name).exists());
        assert_eq!(store.storage_usage().unwrap(), usage);
        assert_eq!(store.get_object(&cid).unwrap(), data);
        assert_eq!(
            store.get_metadata(&ns, b"tip").unwrap().as_deref(),
            Some(note.as_slice())
        );
        assert!(store.is_pinned(&cid).unwrap());
        store
            .put_metadata(&ns, b"tip", Arc::from(&b"edited"[..]))
            .unwrap();
        store.flush().unwrap();
        drop(store);
        let mut reopened = ObjectStore::open(account, &keys).unwrap();
        assert_eq!(
            reopened.get_metadata(&ns, b"tip").unwrap().as_deref(),
            Some(&b"edited"[..])
        );
        assert!(reopened.is_pinned(&cid).unwrap());
    });
}

#[test]
fn rotation_reserves_the_intact_old_image_before_provisioning_or_evicting() {
    with_account(|account, path| {
        let keys = provider();
        let limits = Limits::new(1 << 20, 4352 << 10);
        let mut store = ObjectStore::create_confirmed(account, &keys, limits).unwrap();
        let (cid, data) = object(&vec![4; 900 << 10]);
        store.put_object(&cid, data.clone()).unwrap();
        store.pin_object(&cid).unwrap();
        store.flush().unwrap();
        let old = fs::read(path.join(HEAD)).unwrap();
        let usage = store.storage_usage().unwrap();
        assert!(store.rotate(&keys).unwrap_err().is_capacity_exceeded());
        assert_eq!(fs::read(path.join(HEAD)).unwrap(), old);
        assert_eq!(fs::read_dir(path).unwrap().count(), 3);
        assert_eq!(store.storage_usage().unwrap(), usage);
        assert!(store.is_pinned(&cid).unwrap());
        assert_eq!(store.get_object(&cid).unwrap(), data);
    });
}

#[test]
fn closing_an_owner_releases_the_lock_even_with_an_inherited_descriptor() {
    with_account(|account, _| {
        let keys = provider();
        let owner = ObjectStore::create_confirmed(account, &keys, LIMITS).unwrap();
        let inherited = owner.0.as_ref().unwrap().owner.file.try_clone().unwrap();
        assert_eq!(
            ObjectStore::open(account, &keys).err(),
            Some(LocalStoreError::Busy)
        );
        drop(owner);
        let next = ObjectStore::open(account, &keys).unwrap();
        drop(inherited);
        assert_eq!(
            ObjectStore::open(account, &keys).err(),
            Some(LocalStoreError::Busy)
        );
        drop(next);
    });
}

#[test]
fn cancelling_an_owner_fences_its_handle_and_preserves_the_previous_store() {
    with_account(|account, _| {
        let keys = provider();
        let owner = lock(account).unwrap();
        let cancel = owner.cancel.clone();
        let mut store = ObjectStore::create_locked(account, owner, &keys, LIMITS).unwrap();
        let (cid, bytes) = object(b"one durable row");
        store.put_object(&cid, bytes.clone()).unwrap();
        store.flush().unwrap();
        cancel.cancel();
        assert_eq!(
            store.list_object_cids(),
            Err(ProtectionError::Cancelled.into())
        );
        assert_eq!(store.get_object(&cid), Err(ProtectionError::Locked.into()));
        let mut reopened = ObjectStore::open(account, &keys).unwrap();
        assert_eq!(reopened.get_object(&cid).unwrap(), bytes);
    });
}

#[test]
fn independent_stores_reblind_records_and_leave_no_clear_data_in_the_wal_or_database() {
    let canary = b"generated opaque data for two distinct accounts";
    let (cid, bytes) = object(canary);
    let ns = MetadataNamespace::from_static("synthetic.placements");
    let key = b"/generated/folder/label";
    let value = b"generated placement records and notes";
    let limits = Limits::new(
        u64::from_be_bytes(*b"budget-a"),
        u64::from_be_bytes(*b"budget-b"),
    );
    let mut captures = Vec::new();
    for _ in 0..2 {
        with_account(|account, path| {
            let provider = provider();
            let mut store = ObjectStore::create_confirmed(account, &provider, limits).unwrap();
            assert_eq!(
                store.get_object(&cid),
                Err(LocalStoreError::UnavailableLocally)
            );
            assert_eq!(
                ObjectStore::open(account, &provider).err(),
                Some(LocalStoreError::Busy)
            );
            store.put_object(&cid, bytes.clone()).unwrap();
            store.flush().unwrap();
            let before = only_row(&store);
            let wal = fs::read(path.join("data-wal")).unwrap();
            assert!(wal.is_empty());
            store.put_object(&cid, bytes.clone()).unwrap();
            store.flush().unwrap();
            assert_eq!(before, only_row(&store));
            assert_eq!(wal, fs::read(path.join("data-wal")).unwrap());
            captures.push(before);
            store.pin_object(&cid).unwrap();
            store
                .put_metadata(&ns, key, Arc::from(value.as_slice()))
                .unwrap();
            store.flush().unwrap();
            let inspect = || {
                assert_eq!(
                    path.metadata().unwrap().permissions().mode() & 0o7777,
                    0o700
                );
                for file in fs::read_dir(path).unwrap() {
                    let file = file.unwrap();
                    assert!(matches!(
                        file.file_name().to_str().unwrap(),
                        "head" | "data" | "data-wal"
                    ));
                    assert_eq!(
                        file.metadata().unwrap().permissions().mode() & 0o7777,
                        0o600
                    );
                    let data = fs::read(file.path()).unwrap();
                    for mark in [
                        canary.as_slice(),
                        cid.digest(),
                        cid.as_canonical_bytes(),
                        cid.to_text().as_bytes(),
                        ns.as_str().as_bytes(),
                        key,
                        value,
                        b"budget-a",
                        b"budget-b",
                    ] {
                        assert!(!data.windows(mark.len()).any(|part| part == mark));
                    }
                }
            };
            inspect();
            store.delete_metadata(&ns, key).unwrap();
            store.flush().unwrap();
            inspect();
            drop(store);
            inspect();
            let mut reopened = ObjectStore::open(account, &provider).unwrap();
            assert_eq!(reopened.get_object(&cid).unwrap(), bytes);
            assert!(reopened.is_pinned(&cid).unwrap());
            assert_eq!(reopened.get_metadata(&ns, key).unwrap(), None);
            if let [first, second] = captures.as_slice() {
                assert_ne!(first.0, second.0);
                assert_ne!(first.1, second.1);
            }
        });
    }
}

#[test]
fn preflight_charges_the_whole_batch_without_staging_a_prefix() {
    use async_io::block_on;
    use collective_storage::{LocalStore, StoreRecord};

    let (cid, value) = object(&vec![1; 300 << 10]);
    let ns = MetadataNamespace::from_static("catalog");
    let limit = value.len() as u64
        + pin_record_bytes(&cid)
        + metadata_entry_bytes(&ns, b"tip", b"new").unwrap();
    let puts = [
        StoreRecord {
            key: RecordKey::Object(cid.clone()),
            value: value.clone(),
        },
        StoreRecord {
            key: RecordKey::Pin(cid.clone()),
            value: Arc::from([]),
        },
        StoreRecord {
            key: RecordKey::Metadata(ns.clone(), b"tip".as_slice().into()),
            value: b"new".as_slice().into(),
        },
    ];
    with_account(|account, _| {
        let keys = provider();
        let mut store =
            ObjectStore::create_confirmed(account, &keys, Limits::new(limit, 4 << 20)).unwrap();
        store.put_object(&cid, value.clone()).unwrap();
        store
            .put_metadata(&ns, b"tip", b"x".as_slice().into())
            .unwrap();
        store.flush().unwrap();
        let store = FsLocalStore::new(store);
        let before = block_on(store.storage_usage()).unwrap();
        store.preflight_puts(&puts).unwrap();
        let mut over = puts.clone();
        over[2].value = b"new!".as_slice().into();
        assert!(matches!(
            store.preflight_puts(&over),
            Err(LocalStoreError::CapacityExceeded { budget_bytes, .. }) if budget_bytes == limit
        ));
        assert_eq!(block_on(store.storage_usage()).unwrap(), before);
        assert!(!block_on(store.is_pinned(&cid)).unwrap());
    });
    with_account(|account, _| {
        let keys = provider();
        let limits = Limits::new(16 << 20, 2 << 20);
        let store =
            FsLocalStore::new(ObjectStore::create_confirmed(account, &keys, limits).unwrap());
        store.preflight_puts(&puts).unwrap();
        let (other, value) = object(&vec![2; 300 << 10]);
        let mut both = puts.to_vec();
        both.push(StoreRecord {
            key: RecordKey::Object(other),
            value,
        });
        assert!(matches!(
            store.preflight_puts(&both),
            Err(LocalStoreError::CapacityExceeded { budget_bytes, .. }) if budget_bytes == limits.disk.budget_bytes()
        ));
        assert!(
            !block_on(store.storage_usage())
                .unwrap()
                .has_unflushed_changes
        );
    });
}

#[test]
fn exact_logical_budget_counts_a_future_pin_one_shared_object_and_net_metadata_growth() {
    with_account(|account, _| {
        let provider = provider();
        let (cid, bytes) = object(b"shared by both retained roots");
        let ns = MetadataNamespace::from_static("placement");
        let key = b"owner";
        let raw = bytes.len() as u64;
        let pin = pin_record_bytes(&cid);
        let metadata = metadata_entry_bytes(&ns, key, b"new").unwrap();
        let limit = pin + raw + metadata;
        let limits = Limits::new(limit, LIMITS.disk.budget_bytes());
        let mut store = ObjectStore::create_confirmed(account, &provider, limits).unwrap();
        store.pin_object(&cid).unwrap();
        store.pin_object(&cid).unwrap();
        assert_eq!(
            store.delete_object(&cid),
            Err(LocalStoreError::Pinned(cid.clone()))
        );
        assert!(!store.contains_object(&cid).unwrap());
        let future = store.storage_usage().unwrap();
        assert_eq!((future.pinned_count, future.pinned_object_bytes), (1, 0));
        assert_eq!(future.volatile_metadata_bytes, pin);
        store.flush().unwrap();
        drop(store);

        let mut store = ObjectStore::open(account, &provider).unwrap();
        assert!(store.is_pinned(&cid).unwrap());
        assert!(!store.is_object_durable(&cid).unwrap());
        store.put_object(&cid, bytes.clone()).unwrap();
        store.put_object(&cid, bytes.clone()).unwrap();
        assert!(store.contains_object(&cid).unwrap());
        assert_eq!(store.object_size(&cid).unwrap(), raw);
        assert!(!store.is_object_durable(&cid).unwrap());
        store.put_metadata(&ns, key, Arc::from(&b"v"[..])).unwrap();
        store
            .put_metadata(&ns, key, Arc::from(&b"new"[..]))
            .unwrap();
        assert!(!store.is_metadata_durable(&ns, key).unwrap());
        assert_eq!(store.metadata_size(&ns, key).unwrap(), Some(metadata));
        let full = store.storage_usage().unwrap();
        assert_eq!((full.live_bytes(), full.durable_bytes()), (limit, pin));
        assert_eq!(
            (full.volatile_object_bytes, full.volatile_metadata_bytes),
            (raw, metadata)
        );
        assert_eq!(
            (full.pinned_object_bytes, full.durable_pinned_object_bytes),
            (raw, 0)
        );
        assert_eq!(
            store.put_metadata(&ns, key, Arc::from(&b"new!"[..])),
            Err(LocalStoreError::CapacityExceeded {
                requested_bytes: 1,
                available_bytes: 0,
                budget_bytes: limit,
            })
        );
        let (other, other_raw) = object(b"refused");
        assert!(store.pin_object(&other).unwrap_err().is_capacity_exceeded());
        assert!(
            store
                .put_object(&other, other_raw)
                .unwrap_err()
                .is_capacity_exceeded()
        );
        assert_eq!(store.storage_usage().unwrap(), full);
        assert_eq!(
            store.get_metadata(&ns, key).unwrap().unwrap().as_ref(),
            b"new"
        );
        store.flush().unwrap();
        assert!(store.is_object_durable(&cid).unwrap());
        assert!(store.is_metadata_durable(&ns, key).unwrap());
        let saved = store.storage_usage().unwrap();
        assert_eq!(saved.durable_bytes(), limit);
        assert_eq!(saved.durable_pinned_object_bytes, raw);
        assert_eq!(saved.volatile_bytes(), 0);
        assert!(!saved.has_unflushed_changes);
        drop(store);

        let mut store = ObjectStore::open(account, &provider).unwrap();
        assert_eq!(store.storage_usage().unwrap(), saved);
        store.put_object(&cid, bytes.clone()).unwrap();
        store.pin_object(&cid).unwrap();
        store
            .put_metadata(&ns, key, Arc::from(&b"old"[..]))
            .unwrap();
        assert!(!store.is_metadata_durable(&ns, key).unwrap());
        assert_eq!(
            store.storage_usage().unwrap().volatile_metadata_bytes,
            metadata
        );
        store
            .put_metadata(&ns, key, Arc::from(&b"new"[..]))
            .unwrap();
        assert!(store.is_metadata_durable(&ns, key).unwrap());
        assert_eq!(store.storage_usage().unwrap(), saved);
        store.put_metadata(&ns, key, Arc::from(&b"x"[..])).unwrap();
        store.flush().unwrap();
        drop(store);
        let mut store = ObjectStore::open(account, &provider).unwrap();
        assert_eq!(store.storage_usage().unwrap().durable_bytes(), limit - 2);
        assert_eq!(
            store.get_metadata(&ns, key).unwrap().unwrap().as_ref(),
            b"x"
        );
    });
}

#[test]
fn deletions_release_only_live_charges_until_the_whole_batch_is_flushed() {
    with_account(|account, _| {
        let provider = provider();
        let (cid, bytes) = object(b"retained");
        let ns = MetadataNamespace::from_static("opaque");
        let key = b"key";
        let mut store = ObjectStore::create_confirmed(account, &provider, LIMITS).unwrap();
        store.put_object(&cid, bytes.clone()).unwrap();
        store.pin_object(&cid).unwrap();
        store
            .put_metadata(&ns, key, Arc::from(&b"saved"[..]))
            .unwrap();
        store.flush().unwrap();
        let saved = store.storage_usage().unwrap();
        store.unpin_object(&cid).unwrap();
        store.unpin_object(&cid).unwrap();
        store.delete_object(&cid).unwrap();
        store.delete_object(&cid).unwrap();
        store.delete_metadata(&ns, key).unwrap();
        store.delete_metadata(&ns, key).unwrap();
        assert!(!store.is_object_durable(&cid).unwrap());
        assert!(!store.is_metadata_durable(&ns, key).unwrap());
        let removed = store.storage_usage().unwrap();
        assert!(removed.has_unflushed_changes);
        assert_eq!((removed.live_bytes(), removed.volatile_bytes()), (0, 0));
        assert_eq!(removed.durable_bytes(), saved.durable_bytes());
        drop(store);

        let mut store = ObjectStore::open(account, &provider).unwrap();
        assert_eq!(store.storage_usage().unwrap(), saved);
        assert_eq!(store.get_object(&cid).unwrap(), bytes);
        assert_eq!(
            store.delete_object(&cid),
            Err(LocalStoreError::Pinned(cid.clone()))
        );
        store.unpin_object(&cid).unwrap();
        store.delete_object(&cid).unwrap();
        store.delete_metadata(&ns, key).unwrap();
        store.flush().unwrap();
        drop(store);
        let mut store = ObjectStore::open(account, &provider).unwrap();
        assert_eq!(store.storage_usage().unwrap().durable_bytes(), 0);
        assert_eq!(store.metadata_size(&ns, key).unwrap(), None);
        assert_eq!(
            store.object_size(&cid),
            Err(LocalStoreError::UnavailableLocally)
        );
        assert!(!store.is_pinned(&cid).unwrap());
    });
}

#[test]
fn enumeration_merges_live_edits_in_unsigned_name_order_with_namespace_isolation() {
    with_account(|account, _| {
        let provider = provider();
        let mut store = ObjectStore::create_confirmed(account, &provider, LIMITS).unwrap();
        let ns = MetadataNamespace::from_static("a");
        let other = MetadataNamespace::from_static("ab");
        let keys: Vec<Arc<[u8]>> = [
            b"".as_slice(),
            b"\0",
            b"\0\xff",
            b"b",
            b"\x7f",
            b"\x80",
            b"\xff",
        ]
        .into_iter()
        .map(Arc::from)
        .collect();
        let mut cids = BTreeSet::new();
        for (i, key) in keys.iter().rev().enumerate() {
            if i == 3 {
                store.flush().unwrap();
            }
            store.put_metadata(&ns, key, key.clone()).unwrap();
            let (cid, bytes) = object(key);
            store.put_object(&cid, bytes).unwrap();
            store.pin_object(&cid).unwrap();
            cids.insert(cid);
        }
        store
            .put_metadata(&other, b"", Arc::from(&b"separate"[..]))
            .unwrap();
        store.delete_metadata(&ns, b"\x80").unwrap();
        let removed = cids.pop_first().unwrap();
        store.unpin_object(&removed).unwrap();
        store.delete_object(&removed).unwrap();
        let expected: Vec<_> = keys
            .into_iter()
            .filter(|key| key.as_ref() != b"\x80")
            .collect();
        let check = |store: &mut ObjectStore| {
            assert_eq!(store.list_metadata_keys(&ns).unwrap(), expected);
            assert_eq!(
                store.list_metadata_keys(&other).unwrap(),
                vec![Arc::<[u8]>::from([])]
            );
            assert_eq!(
                store.get_metadata(&other, b"").unwrap().unwrap().as_ref(),
                b"separate"
            );
            assert_eq!(
                store.get_metadata(&ns, b"b").unwrap().unwrap().as_ref(),
                b"b"
            );
            assert_eq!(store.pinned_cids().unwrap(), cids);
            assert_eq!(
                store.list_object_cids().unwrap(),
                cids.iter().cloned().collect::<Vec<_>>()
            );
        };
        check(&mut store);
        store.flush().unwrap();
        drop(store);
        check(&mut ObjectStore::open(account, &provider).unwrap());
    });
}

#[test]
fn rejects_draft_cids_envelopes_links_and_wrong_bytes_without_changing_the_inventory() {
    with_account(|account, _| {
        let provider = provider();
        let mut store = ObjectStore::create_confirmed(account, &provider, LIMITS).unwrap();
        let (cid, bytes) = object(b"unchanged");
        let draft = Cid::from_draft_sha256(&bytes);
        assert!(
            store
                .get_object(&draft)
                .unwrap_err()
                .is_corrupt_local_data()
        );
        assert!(
            store
                .pin_object(&draft)
                .unwrap_err()
                .is_corrupt_local_data()
        );
        assert!(
            store
                .put_object(&draft, bytes.clone())
                .unwrap_err()
                .is_corrupt_local_data()
        );
        for raw in [
            vec![0x81, 0],
            [&[1, 1][..], draft.as_canonical_bytes()].concat(),
        ] {
            let name = Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, &raw).unwrap();
            assert!(
                store
                    .put_object(&name, raw.into())
                    .unwrap_err()
                    .is_corrupt_local_data()
            );
        }
        let (other, wrong) = object(b"different");
        assert!(
            store
                .put_object(&cid, wrong.clone())
                .unwrap_err()
                .is_corrupt_local_data()
        );
        assert_eq!(
            store.get_object(&cid),
            Err(LocalStoreError::UnavailableLocally)
        );
        store.put_object(&cid, bytes.clone()).unwrap();
        store.put_object(&other, wrong.clone()).unwrap();
        store.flush().unwrap();
        assert!(
            store
                .put_object(&cid, wrong.clone())
                .unwrap_err()
                .is_corrupt_local_data()
        );
        drop(store);
        let mut store = ObjectStore::open(account, &provider).unwrap();
        assert_eq!(store.get_object(&other).unwrap(), wrong);
        assert_eq!(store.get_object(&cid).unwrap(), bytes);
    });
}

#[test]
fn header_changes_and_incomplete_creation_cannot_select_a_store() {
    with_account(|account, path| {
        let provider = provider();
        assert!(ObjectStore::open(account, &provider).is_err());
        assert!(!path.exists());
        provider.verify_uninitialized().unwrap();
        drop(ObjectStore::create_confirmed(account, &provider, LIMITS).unwrap());
        let original = fs::read(path.join(HEAD)).unwrap();
        for i in [0, SELECTORS, original.len() - 1] {
            let mut changed = original.clone();
            changed[i] ^= 1;
            fs::write(path.join(HEAD), &changed).unwrap();
            assert_eq!(
                ObjectStore::open(account, &provider).err(),
                Some(ProtectionError::CannotVerifyStore.into())
            );
            assert!(ObjectStore::create_confirmed(account, &provider, LIMITS).is_err());
            assert_eq!(fs::read(path.join(HEAD)).unwrap(), changed);
        }
        fs::remove_file(path.join(HEAD)).unwrap();
        assert_eq!(
            ObjectStore::open(account, &provider).err(),
            Some(ProtectionError::IncompleteCreation.into())
        );
        assert!(ObjectStore::create_confirmed(account, &provider, LIMITS).is_err());
        assert!(!path.join(HEAD).exists());
    });
}

#[test]
fn damaged_pages_never_become_misses_or_get_replaced_by_duplicate_puts() {
    for damage in ["body", "tag", "missing", "checkpoint", "index"] {
        with_account(|account, path| {
            let provider = provider();
            let mut store = ObjectStore::create_confirmed(account, &provider, LIMITS).unwrap();
            let (cid, bytes) = object(b"immutable");
            store.put_object(&cid, bytes.clone()).unwrap();
            store.flush().unwrap();
            let (mut token, mut row) = only_row(&store);
            let session = store.0.as_ref().unwrap();
            let conn = &session.db.conn;
            match damage {
                "body" => {
                    let middle = row.len() / 2;
                    row[middle] ^= 1;
                }
                "tag" => *row.last_mut().unwrap() ^= 1,
                "missing" => {
                    conn.execute("DELETE FROM kv WHERE k=?1", [&token]).unwrap();
                }
                _ => {
                    token.clear();
                    row = session.root.to_vec();
                    let offset = if damage == "checkpoint" {
                        8
                    } else {
                        row.len() - 1
                    };
                    row[offset] ^= 1;
                }
            }
            if damage != "missing" {
                conn.execute("UPDATE kv SET v=?1 WHERE k=?2", [&row, &token])
                    .unwrap();
            }
            assert!(
                store
                    .put_object(&cid, bytes)
                    .unwrap_err()
                    .is_corrupt_local_data()
            );
            drop(store);
            let original = fs::read(path.join("data")).unwrap();
            let wal = fs::read(path.join("data-wal")).unwrap();
            let result = ObjectStore::open(account, &provider);
            match damage {
                "checkpoint" => assert_eq!(
                    result.err(),
                    Some(ProtectionError::CannotVerifyStore.into())
                ),
                _ => assert!(result.err().unwrap().is_corrupt_local_data()),
            }
            assert_eq!(fs::read(path.join("data")).unwrap(), original);
            assert_eq!(fs::read(path.join("data-wal")).unwrap(), wal);
        });
    }
}

#[test]
fn unchanged_checkpoint_cannot_attest_to_a_damaged_object_row() {
    use async_io::block_on;
    use collective_storage::LocalStore;

    with_account(|account, _| {
        let keys = provider();
        let mut store = ObjectStore::create_confirmed(account, &keys, LIMITS).unwrap();
        let (cid, bytes) = object(b"retained");
        store.put_object(&cid, bytes).unwrap();
        store.flush().unwrap();
        let (token, mut row) = only_row(&store);
        row[0] ^= 1;
        let session = store.0.as_ref().unwrap();
        session
            .db
            .conn
            .execute("UPDATE kv SET v=?1 WHERE k=?2", [&row, &token])
            .unwrap();
        session
            .db
            .barrier(session.head.decision.base_pages())
            .unwrap();

        let store = FsLocalStore::new(store);
        store.checkpoint().unwrap();
        assert!(block_on(store.verified_generation()).is_err_and(|e| e.is_corrupt_local_data()));
        assert!(store.checkpoint().unwrap_err().is_corrupt_local_data());
    });
}

#[test]
fn damaged_inventory_is_not_durable_and_fences_reads_writes_and_gc() {
    use async_io::block_on;
    use collective_storage::LocalStore;

    with_account(|account, _| {
        let keys = provider();
        let mut store = ObjectStore::create_confirmed(account, &keys, LIMITS).unwrap();
        let (cid, raw) = object(b"sealed");
        let ns = MetadataNamespace::from_static("sample");
        store.put_object(&cid, raw).unwrap();
        store
            .put_metadata(&ns, b"k", Arc::from(&b"value"[..]))
            .unwrap();
        store.flush().unwrap();
        let db = &store.0.as_ref().unwrap().db.conn;
        db.execute("DELETE FROM kv WHERE k<>x''", []).unwrap();
        let store = FsLocalStore::new(store);
        assert!(!block_on(store.is_object_durable(&cid)).unwrap());
        assert!(!block_on(store.is_metadata_durable(&ns, b"k")).unwrap());
        assert!(
            block_on(store.get_object(&cid))
                .unwrap_err()
                .is_corrupt_local_data()
        );
        assert!(block_on(store.flush()).unwrap_err().is_corrupt_local_data());
        assert!(store.collect_garbage().unwrap_err().is_corrupt_local_data());
    });
}

#[test]
fn stale_metadata_a_dropped_pin_and_inconsistent_sealed_usage_block_the_store() {
    for damage in ["replay", "pin", "usage"] {
        with_account(|account, _| {
            let provider = provider();
            let mut store = ObjectStore::create_confirmed(account, &provider, LIMITS).unwrap();
            let ns = MetadataNamespace::from_static("opaque");
            let (cid, bytes) = object(b"protected");
            store
                .put_metadata(&ns, b"k", Arc::from(&b"one"[..]))
                .unwrap();
            store.flush().unwrap();
            let (token, old) = only_row(&store);
            store
                .put_metadata(&ns, b"k", Arc::from(&b"two"[..]))
                .unwrap();
            store.pin_object(&cid).unwrap();
            store.put_object(&cid, bytes).unwrap();
            store.flush().unwrap();
            let session = store.0.as_ref().unwrap();
            let conn = &session.db.conn;
            match damage {
                "replay" => {
                    conn.execute("UPDATE kv SET v=?1 WHERE k=?2", [&old, &token])
                        .unwrap();
                    assert!(
                        store
                            .get_metadata(&ns, b"k")
                            .unwrap_err()
                            .is_corrupt_local_data()
                    );
                }
                "pin" => {
                    let token = session
                        .lease
                        .lookup_token(&RecordKey::Pin(cid.clone()))
                        .unwrap();
                    conn.execute("DELETE FROM kv WHERE k=?1", [&token.0[..]])
                        .unwrap();
                    assert!(
                        store
                            .delete_object(&cid)
                            .unwrap_err()
                            .is_corrupt_local_data()
                    );
                }
                _ => {
                    let mut wrong = session.flushed.clone();
                    wrong.charges.metadata -= 1;
                    let sealed = wrong.seal(session.lease.as_ref()).unwrap();
                    conn.execute("UPDATE kv SET v=?1 WHERE k=x''", [sealed.as_ref()])
                        .unwrap();
                }
            }
            drop(store);
            assert!(
                ObjectStore::open(account, &provider)
                    .err()
                    .unwrap()
                    .is_corrupt_local_data()
            );
        });
    }
}

#[test]
fn a_token_match_cannot_replace_a_different_logical_name() {
    with_account(|account, _| {
        let provider = provider();
        let mut store = ObjectStore::create_confirmed(account, &provider, LIMITS).unwrap();
        let ns = MetadataNamespace::from_static("example");
        store
            .put_metadata(&ns, b"k", Arc::from(&b"original"[..]))
            .unwrap();
        let collision = RecordKey::Metadata(ns.clone(), b"other".as_slice().into());
        let session = store.0.as_ref().unwrap();
        let (&token, row) = session.staged.first_key_value().unwrap();
        let error = session
            .live
            .value(session.lease.as_ref(), token, &collision, Some(row.clone()))
            .err();
        assert_eq!(error, Some(ProtectionError::LookupCollision.into()));
        store.flush().unwrap();
        store.delete_metadata(&ns, b"k").unwrap();
        let session = store.0.as_ref().unwrap();
        let row = read(&session.db.conn, &token.0).unwrap();
        let error = session
            .flushed
            .value(session.lease.as_ref(), token, &collision, row)
            .err();
        assert_eq!(error, Some(ProtectionError::LookupCollision.into()));
    });
}

#[test]
fn refuses_insecure_files_redirected_sidecars_and_unexpected_wal() {
    with_account(|account, path| {
        let provider = provider();
        drop(ObjectStore::create_confirmed(account, &provider, LIMITS).unwrap());
        fs::remove_file(path.join("data-wal")).unwrap();
        for name in ["data-wal", "data-shm", "data-journal"] {
            symlink("head", path.join(name)).unwrap();
            assert!(ObjectStore::open(account, &provider).is_err());
            fs::remove_file(path.join(name)).unwrap();
        }
        let dir = account.open_dir(STORE).unwrap();
        dir.create_file("data-wal")
            .unwrap()
            .write_all(b"unresolved")
            .unwrap();
        assert_eq!(
            ObjectStore::open(account, &provider).err(),
            Some(LocalStoreError::OutcomeUnknown)
        );
        assert_eq!(fs::read(path.join("data-wal")).unwrap(), b"unresolved");
        fs::remove_file(path.join("data-wal")).unwrap();
        fs::set_permissions(path.join("data"), Permissions::from_mode(0o640)).unwrap();
        assert!(ObjectStore::open(account, &provider).is_err());
    });
}

#[test]
fn losing_the_wal_name_blocks_access_without_removing_the_replacement() {
    with_account(|account, path| {
        let provider = provider();
        let mut store = ObjectStore::create_confirmed(account, &provider, LIMITS).unwrap();
        let (cid, bytes) = object(b"original");
        store.put_object(&cid, bytes).unwrap();
        store.flush().unwrap();
        fs::rename(path.join("data-wal"), path.join("displaced")).unwrap();
        account
            .open_dir(STORE)
            .unwrap()
            .create_file("data-wal")
            .unwrap()
            .write_all(b"replacement")
            .unwrap();
        assert!(store.get_object(&cid).unwrap_err().is_io());
        assert_eq!(fs::read(path.join("data-wal")).unwrap(), b"replacement");
    });
}

#[test]
fn a_weakened_connection_cannot_commit() {
    with_account(|account, _| {
        let provider = provider();
        let mut store = ObjectStore::create_confirmed(account, &provider, LIMITS).unwrap();
        let (cid, bytes) = object(b"never written");
        store
            .0
            .as_ref()
            .unwrap()
            .db
            .conn
            .execute_batch("PRAGMA synchronous=NORMAL;")
            .unwrap();
        assert!(store.put_object(&cid, bytes).unwrap_err().is_io());
        let mut reopened = ObjectStore::open(account, &provider).unwrap();
        assert_eq!(
            reopened.get_object(&cid),
            Err(LocalStoreError::UnavailableLocally)
        );
    });
}

#[test]
fn physical_limit_includes_pending_rows_unused_space_and_unreleased_versions() {
    with_account(|account, path| {
        let provider = provider();
        assert!(
            ObjectStore::create_confirmed(account, &provider, Limits::new(1, 1))
                .err()
                .unwrap()
                .is_capacity_exceeded()
        );
        assert!(!path.exists());
        provider.verify_uninitialized().unwrap();
        let limits = Limits::new(16 << 20, 2 << 20);
        let mut store = ObjectStore::create_confirmed(account, &provider, limits).unwrap();
        let (shared, a) = object(&vec![1; 300 << 10]);
        let (other, b) = object(&vec![2; 300 << 10]);
        store.put_object(&shared, a.clone()).unwrap();
        store.pin_object(&shared).unwrap();
        let staged = store.storage_usage().unwrap();
        store.put_object(&shared, a.clone()).unwrap();
        let error = store.put_object(&other, b.clone()).unwrap_err();
        assert!(
            matches!(error, LocalStoreError::CapacityExceeded { budget_bytes, .. }
            if budget_bytes == limits.disk.budget_bytes())
        );
        assert_eq!(store.storage_usage().unwrap(), staged);
        assert!(!store.contains_object(&other).unwrap());
        store.flush().unwrap();
        drop(store);

        let mut store = ObjectStore::open(account, &provider).unwrap();
        let saved = store.storage_usage().unwrap();
        store.unpin_object(&shared).unwrap();
        store.delete_object(&shared).unwrap();
        assert_eq!(store.storage_usage().unwrap().live_bytes(), 0);
        assert!(
            store
                .put_object(&other, b)
                .unwrap_err()
                .is_capacity_exceeded()
        );
        drop(store);

        let mut store = ObjectStore::open(account, &provider).unwrap();
        assert_eq!(store.storage_usage().unwrap(), saved);
        let dir = account.open_dir(STORE).unwrap();
        store.pin_object(&other).unwrap();
        let mut leftover = dir.create_file("leftover").unwrap();
        leftover.write_all(&vec![0x55; 1 << 20]).unwrap();
        leftover.sync_all().unwrap();
        assert!(store.flush().unwrap_err().is_capacity_exceeded());
        assert!(store.pin_object(&other).unwrap_err().is_capacity_exceeded());
        store.put_object(&shared, a).unwrap();
        assert_eq!(store.storage_usage().unwrap(), saved);
        drop(leftover);
        fs::remove_file(path.join("leftover")).unwrap();
        store.pin_object(&other).unwrap();
    });
}

#[test]
fn bounded_objects_and_failed_sqlite_writes_leave_the_previous_checkpoint_intact() {
    with_account(|account, _| {
        let provider = provider();
        let mut store = ObjectStore::create_confirmed(account, &provider, LIMITS).unwrap();
        let (cid, bytes) = object(b"previous");
        store.put_object(&cid, bytes.clone()).unwrap();
        store.pin_object(&cid).unwrap();
        store.flush().unwrap();
        let max = ObjectBounds::PUBLIC_V1.max_raw_object_bytes;
        let (large, raw) = object(&vec![42; max - object(&[]).1.len()]);
        let mut oversized = raw.to_vec();
        oversized.push(42);
        let oversized_cid = Cid::from_parts(
            CidVersion::V1,
            HashAlgorithm::SHA256,
            &Sha256::digest(&oversized),
        )
        .unwrap();
        assert!(
            store
                .put_object(&oversized_cid, oversized.into())
                .unwrap_err()
                .is_corrupt_local_data()
        );
        let conn = &store.0.as_ref().unwrap().db.conn;
        let pages: i64 = conn
            .pragma_query_value(None, "page_count", |row| row.get(0))
            .unwrap();
        conn.pragma_update(None, "max_page_count", pages).unwrap();
        store.unpin_object(&cid).unwrap();
        store.delete_object(&cid).unwrap();
        store.put_object(&large, raw.clone()).unwrap();
        assert!(store.flush().unwrap_err().is_capacity_exceeded());
        assert!(store.is_pinned(&cid).unwrap());
        assert!(!store.storage_usage().unwrap().has_unflushed_changes);
        store.flush().unwrap();
        drop(store);
        let mut reopened = ObjectStore::open(account, &provider).unwrap();
        assert_eq!(reopened.get_object(&cid).unwrap(), bytes);
        assert!(reopened.is_pinned(&cid).unwrap());
        assert_eq!(
            reopened.get_object(&large),
            Err(LocalStoreError::UnavailableLocally)
        );
        reopened.put_object(&large, raw.clone()).unwrap();
        reopened.flush().unwrap();
        drop(reopened);
        let mut reopened = ObjectStore::open(account, &provider).unwrap();
        assert!(reopened.get_object(&large).unwrap() == raw);
    });
}
