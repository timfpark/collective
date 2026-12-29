use std::fs::{self, Permissions};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::Path;

use collective_object::{
    CidVersion, CompressionCodec, HashAlgorithm, Schema, WriteEncryption, encode_object,
};
use sha2::{Digest, Sha256};

use super::*;
use crate::keychain::tests::provider;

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
        &[],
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
fn independent_stores_reblind_the_same_object_and_leave_no_clear_data_in_the_wal_or_database() {
    let canary = b"generated opaque data for two distinct accounts";
    let (cid, bytes) = object(canary);
    let mut captures = Vec::new();
    for _ in 0..2 {
        with_account(|account, path| {
            let provider = provider();
            let mut store = ObjectStore::create_confirmed(account, &provider).unwrap();
            assert_eq!(store.get(&cid), Err(LocalStoreError::UnavailableLocally));
            assert_eq!(
                ObjectStore::open(account, &provider).err(),
                Some(LocalStoreError::Busy)
            );
            store.put(&cid, bytes.clone()).unwrap();
            let before = only_row(&store);
            let wal = fs::read(path.join("data-wal")).unwrap();
            assert!(!wal.is_empty());
            store.put(&cid, bytes.clone()).unwrap();
            assert_eq!(before, only_row(&store));
            assert_eq!(wal, fs::read(path.join("data-wal")).unwrap());
            captures.push(before);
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
                    ] {
                        assert!(!data.windows(mark.len()).any(|part| part == mark));
                    }
                }
            };
            inspect();
            drop(store);
            inspect();
            let mut reopened = ObjectStore::open(account, &provider).unwrap();
            assert_eq!(reopened.get(&cid).unwrap(), bytes);
            if let [first, second] = captures.as_slice() {
                assert_ne!(first.0, second.0);
                assert_ne!(first.1, second.1);
            }
        });
    }
}

#[test]
fn rejects_draft_cids_envelopes_links_and_wrong_bytes_without_changing_the_inventory() {
    with_account(|account, _| {
        let provider = provider();
        let mut store = ObjectStore::create_confirmed(account, &provider).unwrap();
        let (cid, bytes) = object(b"unchanged");
        let draft = Cid::from_draft_sha256(&bytes);
        assert!(store.get(&draft).unwrap_err().is_corrupt_local_data());
        assert!(
            store
                .put(&draft, bytes.clone())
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
                    .put(&name, raw.into())
                    .unwrap_err()
                    .is_corrupt_local_data()
            );
        }
        let (other, wrong) = object(b"different");
        assert!(
            store
                .put(&cid, wrong.clone())
                .unwrap_err()
                .is_corrupt_local_data()
        );
        assert_eq!(store.get(&cid), Err(LocalStoreError::UnavailableLocally));
        store.put(&cid, bytes.clone()).unwrap();
        store.put(&other, wrong.clone()).unwrap();
        assert!(
            store
                .put(&cid, wrong.clone())
                .unwrap_err()
                .is_corrupt_local_data()
        );
        drop(store);
        let mut store = ObjectStore::open(account, &provider).unwrap();
        assert_eq!(store.get(&other).unwrap(), wrong);
        assert_eq!(store.get(&cid).unwrap(), bytes);
    });
}

#[test]
fn header_changes_and_incomplete_creation_cannot_select_a_store() {
    with_account(|account, path| {
        let provider = provider();
        assert!(ObjectStore::open(account, &provider).is_err());
        assert!(!path.exists());
        provider.verify_uninitialized().unwrap();
        drop(ObjectStore::create_confirmed(account, &provider).unwrap());
        let original = fs::read(path.join(HEAD)).unwrap();
        for i in [0, SELECTORS, original.len() - 1] {
            let mut changed = original.clone();
            changed[i] ^= 1;
            fs::write(path.join(HEAD), &changed).unwrap();
            assert_eq!(
                ObjectStore::open(account, &provider).err(),
                Some(ProtectionError::CannotVerifyStore.into())
            );
            assert!(ObjectStore::create_confirmed(account, &provider).is_err());
            assert_eq!(fs::read(path.join(HEAD)).unwrap(), changed);
        }
        fs::remove_file(path.join(HEAD)).unwrap();
        assert_eq!(
            ObjectStore::open(account, &provider).err(),
            Some(ProtectionError::IncompleteCreation.into())
        );
        assert!(ObjectStore::create_confirmed(account, &provider).is_err());
        assert!(!path.join(HEAD).exists());
    });
}

#[test]
fn damaged_pages_never_become_misses_or_get_replaced_by_duplicate_puts() {
    for damage in ["body", "tag", "missing", "checkpoint", "index"] {
        with_account(|account, path| {
            let provider = provider();
            let mut store = ObjectStore::create_confirmed(account, &provider).unwrap();
            let (cid, bytes) = object(b"immutable");
            store.put(&cid, bytes.clone()).unwrap();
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
            drop(store);
            let original = fs::read(path.join("data")).unwrap();
            let result = ObjectStore::open(account, &provider);
            match damage {
                "body" | "tag" => {
                    let mut store = result.unwrap();
                    assert!(store.get(&cid).unwrap_err().is_corrupt_local_data());
                    let mut store = ObjectStore::open(account, &provider).unwrap();
                    assert!(store.put(&cid, bytes).unwrap_err().is_corrupt_local_data());
                }
                "checkpoint" => assert_eq!(
                    result.err(),
                    Some(ProtectionError::CannotVerifyStore.into())
                ),
                _ => assert!(result.err().unwrap().is_corrupt_local_data()),
            }
            assert_eq!(fs::read(path.join("data")).unwrap(), original);
        });
    }
}

#[test]
fn refuses_insecure_files_redirected_sidecars_and_unrecovered_wal() {
    with_account(|account, path| {
        let provider = provider();
        drop(ObjectStore::create_confirmed(account, &provider).unwrap());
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
        let mut store = ObjectStore::create_confirmed(account, &provider).unwrap();
        let (cid, bytes) = object(b"original");
        store.put(&cid, bytes).unwrap();
        fs::rename(path.join("data-wal"), path.join("displaced")).unwrap();
        account
            .open_dir(STORE)
            .unwrap()
            .create_file("data-wal")
            .unwrap()
            .write_all(b"replacement")
            .unwrap();
        assert!(store.get(&cid).unwrap_err().is_io());
        assert_eq!(fs::read(path.join("data-wal")).unwrap(), b"replacement");
    });
}

#[test]
fn a_weakened_connection_cannot_commit() {
    with_account(|account, _| {
        let provider = provider();
        let mut store = ObjectStore::create_confirmed(account, &provider).unwrap();
        let (cid, bytes) = object(b"never written");
        store
            .0
            .as_ref()
            .unwrap()
            .db
            .conn
            .execute_batch("PRAGMA synchronous=NORMAL;")
            .unwrap();
        assert!(store.put(&cid, bytes).unwrap_err().is_io());
        let mut reopened = ObjectStore::open(account, &provider).unwrap();
        assert_eq!(reopened.get(&cid), Err(LocalStoreError::UnavailableLocally));
    });
}

#[test]
fn bounded_objects_and_failed_sqlite_writes_leave_the_previous_checkpoint_intact() {
    with_account(|account, _| {
        let provider = provider();
        let mut store = ObjectStore::create_confirmed(account, &provider).unwrap();
        let (cid, bytes) = object(b"previous");
        store.put(&cid, bytes.clone()).unwrap();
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
                .put(&oversized_cid, oversized.into())
                .unwrap_err()
                .is_corrupt_local_data()
        );
        let conn = &store.0.as_ref().unwrap().db.conn;
        let pages: i64 = conn
            .pragma_query_value(None, "page_count", |row| row.get(0))
            .unwrap();
        conn.pragma_update(None, "max_page_count", pages).unwrap();
        assert!(store.put(&large, raw.clone()).unwrap_err().is_io());
        let mut reopened = ObjectStore::open(account, &provider).unwrap();
        assert_eq!(reopened.get(&cid).unwrap(), bytes);
        assert_eq!(
            reopened.get(&large),
            Err(LocalStoreError::UnavailableLocally)
        );
        reopened.put(&large, raw.clone()).unwrap();
        drop(reopened);
        let mut reopened = ObjectStore::open(account, &provider).unwrap();
        assert!(reopened.get(&large).unwrap() == raw);
    });
}
