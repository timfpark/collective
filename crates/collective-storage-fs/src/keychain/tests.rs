use std::collections::{BTreeMap, VecDeque, btree_map::Entry};
use std::sync::Mutex;

use collective_storage::{CheckpointId, LookupToken, RecordKey, SealedInventory, StoreRecord};
use zeroize::Zeroizing;

use super::*;
use crate::GenerationKey;
use crate::signing::Role;

#[derive(Default)]
struct Items {
    login: i32,
    probe: i32,
    add: i32,
    reads: VecDeque<i32>,
    read_count: usize,
    entries: BTreeMap<String, Zeroizing<Vec<u8>>>,
    daily: BTreeMap<String, Zeroizing<Vec<u8>>>,
    substitute: bool,
    keep_deleted: bool,
}

pub(crate) fn provider() -> MacKeychain {
    MacKeychain::connect(Arc::new(Mutex::new(Items::default()))).unwrap()
}

pub(crate) fn observed_provider() -> (MacKeychain, impl Fn(&[u8]) -> bool) {
    let items = Arc::new(Mutex::new(Items::default()));
    let provider = MacKeychain::connect(items.clone()).unwrap();
    (provider, move |bytes| {
        items
            .lock()
            .unwrap()
            .entries
            .values()
            .any(|key| bytes.windows(key.len()).any(|part| part == key.as_slice()))
    })
}

#[test]
fn a_wrong_or_missing_item_never_reinitializes_the_database() {
    use crate::objects::{
        ObjectStore,
        tests::{LIMITS, with_account},
    };

    with_account(|account, path| {
        let items = Arc::new(Mutex::new(Items::default()));
        let keychain = MacKeychain::connect(items.clone()).unwrap();
        drop(ObjectStore::create_confirmed(account, &keychain, LIMITS).unwrap());
        let data = std::fs::read(path.join("data")).unwrap();
        let missing = provider();
        assert_eq!(
            ObjectStore::open(account, &missing).err(),
            Some(ProtectionError::MissingKey.into())
        );
        missing.verify_uninitialized().unwrap();
        items.lock().unwrap().substitute = true;
        assert_eq!(
            ObjectStore::open(account, &keychain).err(),
            Some(ProtectionError::CannotVerifyStore.into())
        );
        assert_eq!(std::fs::read(path.join("data")).unwrap(), data);
        assert_eq!(items.lock().unwrap().entries.len(), 1);
        items.lock().unwrap().substitute = false;
        ObjectStore::open(account, &keychain).unwrap();
    });
}

#[test]
fn lease_loss_discards_the_live_batch_and_unavailable_custody_cannot_reopen_it() {
    use crate::objects::{ObjectStore, tests};
    use collective_storage::MetadataNamespace;

    tests::with_account(|account, _| {
        let items = Arc::new(Mutex::new(Items::default()));
        let keychain = MacKeychain::connect(items.clone()).unwrap();
        let mut store = ObjectStore::create_confirmed(account, &keychain, tests::LIMITS).unwrap();
        let (cid, _) = tests::object(b"retained");
        let ns = MetadataNamespace::from_static("sample");
        store.pin_object(&cid).unwrap();
        store
            .put_metadata(&ns, b"k", Arc::from(&b"saved"[..]))
            .unwrap();
        store.flush().unwrap();
        store.unpin_object(&cid).unwrap();
        store.delete_metadata(&ns, b"k").unwrap();
        items.lock().unwrap().reads.push_back(-25308);
        assert_eq!(store.flush(), Err(ProtectionError::Locked.into()));
        assert_eq!(store.storage_usage(), Err(ProtectionError::Locked.into()));
        items.lock().unwrap().reads.push_back(-25291);
        assert_eq!(
            ObjectStore::open(account, &keychain).err(),
            Some(ProtectionError::Unavailable.into())
        );
        let mut reopened = ObjectStore::open(account, &keychain).unwrap();
        assert!(reopened.is_pinned(&cid).unwrap());
        assert_eq!(
            reopened.get_metadata(&ns, b"k").unwrap().unwrap().as_ref(),
            b"saved"
        );
        assert_eq!(items.lock().unwrap().entries.len(), 1);
    });
}

impl SecItem for Mutex<Items> {
    fn check_login(&self) -> i32 {
        self.lock().unwrap().login
    }

    fn probe(&self, account: Option<&str>) -> i32 {
        let state = self.lock().unwrap();
        if state.probe != 0 {
            return state.probe;
        }
        if state
            .entries
            .keys()
            .any(|id| account.is_none_or(|name| name == id))
        {
            0
        } else {
            NOT_FOUND
        }
    }

    fn add(&self, item: Item<'_>, key: &[u8]) -> i32 {
        let mut state = self.lock().unwrap();
        if state.add != 0 {
            return state.add;
        }
        let (entries, account) = match item {
            Item::Storage(name) => (&mut state.entries, name),
            Item::Daily(name) => (&mut state.daily, name),
        };
        let Entry::Vacant(slot) = entries.entry(account.to_owned()) else {
            return -25299;
        };
        slot.insert(Zeroizing::new(key.to_vec()));
        0
    }

    fn read(&self, item: Item<'_>, key: &mut [u8]) -> i32 {
        let mut state = self.lock().unwrap();
        state.read_count += 1;
        let value = match item {
            Item::Storage(name) => state.entries.get(name),
            Item::Daily(name) => state.daily.get(name),
        };
        let Some(value) = value else {
            return NOT_FOUND;
        };
        key.copy_from_slice(value);
        if state.substitute {
            key[0] ^= 1;
        }
        state.reads.pop_front().unwrap_or(0)
    }

    fn delete(&self, account: &str) -> i32 {
        let mut state = self.lock().unwrap();
        if !state.keep_deleted {
            state.entries.remove(account);
        }
        0
    }
}

#[test]
fn storage_setup_and_retirement_cannot_open_or_remove_a_daily_key() {
    let items = Arc::new(Mutex::new(Items::default()));
    let provider = MacKeychain::connect(items.clone()).unwrap();
    let signer = DailyKey::generate(Role::Publisher).unwrap();
    let (id, public) = (signer.lookup(), signer.public());
    provider.insert(signer).unwrap();
    provider.verify_uninitialized().unwrap();
    let store = provider.provision(None).unwrap().identity();
    assert_eq!(
        provider.verify_uninitialized(),
        Err(ProtectionError::IncompleteCreation.into())
    );
    provider.retire(store).unwrap();
    provider.verify_uninitialized().unwrap();
    assert_eq!(
        provider.with_key(&id, |key| key.check(Role::Governance, &public)),
        Err(ProtectionError::Denied.into())
    );
    provider
        .with_key(&id, |key| key.check(Role::Publisher, &public))
        .unwrap();
    items.lock().unwrap().reads.extend([0, -25308]);
    assert_eq!(
        provider.with_key(&id, |_| Ok(())),
        Err(ProtectionError::Locked.into())
    );
    items
        .lock()
        .unwrap()
        .entries
        .insert("orphan".into(), Zeroizing::default());
    assert_eq!(
        provider.verify_uninitialized(),
        Err(ProtectionError::IncompleteCreation.into())
    );
}

#[test]
fn setup_refuses_an_untrusted_process_or_inaccessible_keychain() {
    for (login, probe, expected, guidance) in [
        (-67062, 0, MacKeychainError::UntrustedBundle, "signed"),
        (-60500, 0, MacKeychainError::LoginRequired, "login session"),
        (
            0,
            -34018,
            MacKeychainError::MissingEntitlement,
            "private Keychain",
        ),
        (0, -128, MacKeychainError::Cancelled, "cancelled"),
    ] {
        let items = Items {
            login,
            probe,
            ..Items::default()
        };
        let result = MacKeychain::connect(Arc::new(Mutex::new(items)));
        assert_eq!(result.err(), Some(expected));
        assert!(expected.to_string().contains(guidance));
    }
}

#[test]
fn creation_requires_absence_and_a_matching_persisted_readback() {
    let items = Arc::new(Mutex::new(Items::default()));
    let provider = MacKeychain::connect(items.clone()).unwrap();
    items.lock().unwrap().probe = -25291;
    assert_eq!(
        provider.provision(None).err(),
        Some(ProtectionError::Unavailable.into())
    );
    items.lock().unwrap().probe = 0;
    items.lock().unwrap().add = -25299;
    assert_eq!(
        provider.provision(None).err(),
        Some(ProtectionError::IncompleteCreation.into())
    );
    items.lock().unwrap().add = 0;
    items.lock().unwrap().substitute = true;
    assert_eq!(
        provider.provision(None).err(),
        Some(ProtectionError::CannotVerifyStore.into())
    );
    let orphan = LocalStoreError::Protection(ProtectionError::IncompleteCreation);
    assert_eq!(provider.verify_uninitialized(), Err(orphan.clone()));
    assert_eq!(provider.provision(None).err(), Some(orphan));
    items.lock().unwrap().add = -25299;
    assert_eq!(
        provider.provision_restore().err(),
        Some(ProtectionError::IncompleteCreation.into())
    );
    assert_eq!(items.lock().unwrap().entries.len(), 1);
}

#[test]
fn reopens_the_checkpoint_and_retires_only_the_named_generation() {
    let items = Arc::new(Mutex::new(Items::default()));
    let provider = MacKeychain::connect(items.clone()).unwrap();
    let first = provider.provision(None).unwrap();
    let identity = first.identity();
    let id = CheckpointId {
        identity,
        revision: 1,
    };
    let rows = SealedInventory::new();
    let proof = first.seal_checkpoint(id, &rows).unwrap();
    drop(first);
    let mut wrong_store = identity;
    wrong_store.store[0] ^= 1;
    assert_eq!(
        provider.unlock(wrong_store).err(),
        Some(ProtectionError::MissingKey.into())
    );
    let reopened = provider.unlock(identity).unwrap();
    reopened.verify_checkpoint(id, &rows, &proof).unwrap();
    let next = provider.provision(Some(identity)).unwrap();
    assert_eq!(identity.store, next.identity().store);
    assert_ne!(identity.generation, next.identity().generation);
    assert_eq!(items.lock().unwrap().entries.len(), 2);

    items.lock().unwrap().reads.push_back(-25308);
    assert_eq!(
        provider.retire(identity),
        Err(ProtectionError::Locked.into())
    );
    reopened.recheck().unwrap();
    items.lock().unwrap().keep_deleted = true;
    assert_eq!(
        provider.retire(identity),
        Err(LocalStoreError::OutcomeUnknown)
    );
    items.lock().unwrap().keep_deleted = false;
    provider.retire(identity).unwrap();
    provider.retire(identity).unwrap();
    assert_eq!(reopened.recheck(), Err(ProtectionError::MissingKey.into()));
    assert_eq!(
        provider.unlock(identity).err(),
        Some(ProtectionError::MissingKey.into())
    );
    assert_eq!(
        provider.provision(Some(identity)).err(),
        Some(ProtectionError::MissingKey.into())
    );
    assert_eq!(items.lock().unwrap().entries.len(), 1);
    next.recheck().unwrap();
}

#[test]
fn failed_removal_survives_normal_saves_and_explicit_retirement_is_scoped() {
    use crate::objects::{FsLocalStore, ObjectStore, PendingRotation, Rotation, tests};
    use collective_storage::MetadataNamespace;

    tests::with_account(|dir, path| {
        let items = Arc::new(Mutex::new(Items::default()));
        let keys = MacKeychain::connect(items.clone()).unwrap();
        let store =
            FsLocalStore::new(ObjectStore::create_confirmed(dir, &keys, tests::LIMITS).unwrap());
        let first = store.checkpoint().unwrap().identity;
        items.lock().unwrap().keep_deleted = true;
        assert_eq!(store.rotate(&keys), Err(LocalStoreError::OutcomeUnknown));
        let mut recovered = ObjectStore::open(dir, &keys).unwrap();
        let ns = MetadataNamespace::from_static("draft");
        recovered
            .put_metadata(&ns, b"note", b"keep".as_slice().into())
            .unwrap();
        recovered.flush().unwrap();
        drop(recovered);
        let open = || FsLocalStore::new(ObjectStore::open(dir, &keys).unwrap());
        let store = open();
        let selected = store.checkpoint().unwrap();
        assert_ne!(selected.identity, first);
        let pending = PendingRotation::ReplacementSelected;
        assert_eq!(store.pending_rotation().unwrap(), Some(pending));
        assert_eq!(items.lock().unwrap().entries.len(), 2);
        items.lock().unwrap().keep_deleted = false;
        assert_eq!(store.rotate(&keys).unwrap(), Rotation::Cleaned(pending));
        assert_eq!(store.checkpoint().unwrap(), selected);
        assert_eq!(
            keys.unlock(first).err(),
            Some(ProtectionError::MissingKey.into())
        );

        let unrelated = keys.provision(Some(selected.identity)).unwrap();
        let untouched = path.with_file_name("other");
        std::fs::write(&untouched, b"unrelated file").unwrap();
        store.retire(&keys).unwrap();
        assert!(!path.exists());
        unrelated.recheck().unwrap();
        assert_eq!(items.lock().unwrap().entries.len(), 1);
        assert_eq!(std::fs::read(untouched).unwrap(), b"unrelated file");
    });
}

#[test]
fn inventory_scans_batch_keychain_reads_and_stop_on_revocation() {
    // Entry and exit, plus eight 256-row batches or two cumulative MiB.
    for (count, size, expected_reads) in [(2049_u32, 32, 10), (5, 512 * 1024, 4)] {
        let items = Arc::new(Mutex::new(Items::default()));
        let provider = MacKeychain::connect(items.clone()).unwrap();
        let lease = provider.provision(None).unwrap();
        let id = CheckpointId {
            identity: lease.identity(),
            revision: 1,
        };
        let load = {
            let items = items.clone();
            move |id, key: &mut GenerationKey<'_>| {
                access(items.read(Item::Storage(&account(id)), key.as_bytes_mut()))
            }
        };
        let protection = SodiumProtection::unlock(id.identity, &load, provider.session()).unwrap();
        let mut rows = SealedInventory::new();
        let value: Arc<[u8]> = vec![0; size].into();
        for i in 0..count {
            let record = StoreRecord {
                key: RecordKey::Control(Box::new(i.to_be_bytes())),
                value: value.clone(),
            };
            protection.insert_new(id, &mut rows, &record).unwrap();
        }
        let protection = protection.require_reopen(load).unwrap();
        let reads = || items.lock().unwrap().read_count;
        let before = reads();
        let proof = lease.seal_checkpoint(id, &rows).unwrap();
        assert_eq!(reads() - before, expected_reads);
        let before = reads();
        let inventory = protection.verify_inventory(id, &rows, &proof).unwrap();
        assert_eq!(reads() - before, expected_reads);
        let before = reads();
        assert_eq!(inventory.keys().unwrap().len(), rows.len());
        assert_eq!(reads() - before, expected_reads);

        // Revoke on the second mid-scan read, before either exit check.
        items.lock().unwrap().reads.extend([0, 0, -25293]);
        assert_eq!(
            lease.verify_checkpoint(id, &rows, &proof),
            Err(ProtectionError::Denied.into())
        );
        assert_eq!(lease.recheck(), Err(ProtectionError::Locked.into()));
        items.lock().unwrap().reads.extend([0, 0, -25293]);
        assert_eq!(inventory.keys().err(), Some(ProtectionError::Denied.into()));
        assert_eq!(protection.recheck(), Err(ProtectionError::Locked.into()));
    }
}

#[test]
fn lost_access_during_a_checkpoint_or_a_replaced_item_kills_the_lease() {
    let items = Arc::new(Mutex::new(Items::default()));
    let provider = MacKeychain::connect(items.clone()).unwrap();
    let identity = provider.provision(None).unwrap().identity();
    let id = CheckpointId {
        identity,
        revision: 7,
    };
    let rows = SealedInventory::from([(
        LookupToken([0; 32]),
        Arc::from(vec![1; 2 * 1024 * 1024 + 1]),
    )]);
    for (status, error) in [
        (-25308, ProtectionError::Locked),
        (-25293, ProtectionError::Denied),
        (-128, ProtectionError::Denied),
        (-34018, ProtectionError::Denied),
        (-26275, ProtectionError::CannotVerifyStore),
        (-1, ProtectionError::Unavailable),
    ] {
        let lease = provider.unlock(identity).unwrap();
        items.lock().unwrap().reads.extend([0, 0, status]);
        assert_eq!(lease.seal_checkpoint(id, &rows), Err(error.into()));
        assert_eq!(lease.recheck(), Err(ProtectionError::Locked.into()));
    }
    let lease = provider.unlock(identity).unwrap();
    items.lock().unwrap().substitute = true;
    let error = lease.recheck().unwrap_err();
    assert_eq!(error, ProtectionError::CannotVerifyStore.into());
    assert_eq!(
        format!("{error:?}: {error}"),
        "Protection(CannotVerifyStore): Cannot verify this store with this key."
    );
    items.lock().unwrap().substitute = false;
    assert_eq!(lease.recheck(), Err(ProtectionError::Locked.into()));
    provider.unlock(identity).unwrap().recheck().unwrap();
}

#[cfg(target_os = "macos")]
#[test]
fn a_bare_test_binary_cannot_reach_secitem() {
    assert_eq!(
        MacKeychain::new().err(),
        Some(MacKeychainError::UntrustedBundle)
    );
}
