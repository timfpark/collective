#![cfg(any(target_os = "linux", target_os = "macos"))]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use collective_object::{Cid, CidVersion, HashAlgorithm};
use collective_storage::{
    CheckpointId, LocalStoreError, MetadataNamespace, ProtectionError, RecordContext, RecordKey,
    RecordPurpose, SealedInventory, StoreIdentity, StoreProtection, StoreRecord,
};
use collective_storage_fs::SodiumProtection;
use zeroize::Zeroizing;

// Stand in for a provider item. No key or draft object reaches a filesystem.
struct Item {
    identity: StoreIdentity,
    bytes: Zeroizing<Vec<u8>>,
}

impl Item {
    fn provision(previous: Option<StoreIdentity>) -> (Self, SodiumProtection) {
        let mut bytes = Zeroizing::new(vec![0; 32]);
        let protection = SodiumProtection::provision(
            previous,
            |_, key| {
                assert!(
                    format!("{key:?} {key}")
                        == "GenerationKey(<redacted>) GenerationKey(<redacted>)"
                );
                bytes.copy_from_slice(key.as_bytes());
                Ok(())
            },
            || Ok(()),
        )
        .unwrap();
        (
            Self {
                identity: protection.identity(),
                bytes,
            },
            protection,
        )
    }

    fn unlock(&self) -> SodiumProtection {
        SodiumProtection::unlock(
            self.identity,
            |_, key| {
                key.as_bytes_mut().copy_from_slice(&self.bytes);
                Ok(())
            },
            || Ok(()),
        )
        .unwrap()
    }

    fn id(&self, revision: u64) -> CheckpointId {
        CheckpointId {
            identity: self.identity,
            revision,
        }
    }
}

fn metadata(ns: &str, name: &[u8]) -> StoreRecord {
    StoreRecord {
        key: RecordKey::Metadata(MetadataNamespace::new(ns), name.into()),
        value: Arc::from(b"private note".as_slice()),
    }
}

fn context(protection: &dyn StoreProtection, record: &StoreRecord) -> RecordContext {
    RecordContext {
        checkpoint: CheckpointId {
            identity: protection.identity(),
            revision: 3,
        },
        token: protection.lookup_token(&record.key).unwrap(),
        purpose: record.key.purpose(),
    }
}

#[test]
fn independent_stores_and_rotations_reblind_identical_bytes_and_reject_the_wrong_key() {
    let (item, first) = Item::provision(None);
    let (mut other, second) = Item::provision(None);
    let (next, rotated) = Item::provision(Some(item.identity));
    assert_ne!(item.identity.store, other.identity.store);
    assert_eq!(item.identity.store, next.identity.store);
    assert_ne!(item.identity.generation, next.identity.generation);

    let bytes = b"retained verbatim";
    let cid = Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, bytes).unwrap();
    let object = StoreRecord {
        key: RecordKey::Object(cid.clone()),
        value: Arc::from(bytes.as_slice()),
    };
    let location = context(&first, &object);
    let sealed = first.seal(location, &object).unwrap();
    let retry = first.seal(location, &object).unwrap();
    // Each retry must refresh both nonces, not just the 9-byte locator's.
    let locator_len = 24 + 9 + 16;
    for offset in [0, locator_len] {
        assert_ne!(&sealed[offset..offset + 24], &retry[offset..offset + 24]);
    }
    let mut spliced = sealed.to_vec();
    spliced[..locator_len].copy_from_slice(&retry[..locator_len]);
    assert!(matches!(
        item.unlock().open(location, &spliced),
        Err(LocalStoreError::CorruptLocalData(_))
    ));
    assert!(!sealed.windows(bytes.len()).any(|part| part == bytes));
    assert!(
        !sealed
            .windows(cid.as_canonical_bytes().len())
            .any(|part| part == cid.as_canonical_bytes())
    );
    assert_ne!(
        first.lookup_token(&RecordKey::Pin(cid)).unwrap(),
        location.token
    );
    for independent in [&second, &rotated] {
        let other_location = context(independent, &object);
        assert_ne!(other_location.token, location.token);
        assert_ne!(independent.seal(other_location, &object).unwrap(), sealed);
    }
    let reopened = item.unlock();
    assert_eq!(reopened.lookup_token(&object.key).unwrap(), location.token);
    assert!(reopened.open(location, &sealed).unwrap() == object);

    // Use the original public selectors, so only the key differs.
    other.identity = item.identity;
    assert!(matches!(
        other.unlock().open(location, &sealed),
        Err(LocalStoreError::CorruptLocalData(_))
    ));
    let rows = SealedInventory::new();
    let proof = first.seal_checkpoint(item.id(0), &rows).unwrap();
    assert_eq!(
        other.unlock().verify_checkpoint(item.id(0), &rows, &proof),
        Err(ProtectionError::CannotVerifyStore.into())
    );
    reopened
        .verify_checkpoint(item.id(0), &rows, &proof)
        .unwrap();
    let bad = StoreRecord {
        value: Arc::from(b"different".as_slice()),
        ..object
    };
    assert!(matches!(
        first.seal(location, &bad),
        Err(LocalStoreError::CorruptLocalData(_))
    ));
}

#[test]
fn records_authenticate_the_expected_location_and_do_not_report_secrets() {
    let (mut item, protection) = Item::provision(None);
    let record = metadata("catalog", b"secret-path");
    let expected = context(&protection, &record);
    let other = context(&protection, &metadata("catalogs", b"ecret-path"));
    assert_ne!(expected.token, other.token);
    let row = protection.seal(expected, &record).unwrap();
    for secret in [
        b"catalog".as_slice(),
        b"secret-path",
        b"private note",
        item.bytes.as_slice(),
    ] {
        assert!(!row.windows(secret.len()).any(|part| part == secret));
    }
    for changed in [
        other,
        RecordContext {
            purpose: RecordPurpose::Pin,
            ..expected
        },
        RecordContext {
            checkpoint: item.id(4),
            ..expected
        },
    ] {
        assert!(matches!(
            item.unlock().open(changed, &row),
            Err(LocalStoreError::CorruptLocalData(_))
        ));
    }
    assert!(protection.seal(other, &record).is_err());
    let mut flipped = row.to_vec();
    *flipped.last_mut().unwrap() ^= 1;
    for altered in [&flipped[..], &row[..row.len() - 1], &row[..7], &[]] {
        let session = item.unlock();
        let Err(error) = session.open(expected, altered) else {
            panic!("released unauthenticated bytes")
        };
        assert!(error.is_corrupt_local_data());
        assert_eq!(format!("{session:?}"), "SodiumProtection(<redacted>)");
        assert_eq!(
            format!("{error:?}"),
            "CorruptLocalData(\"record authentication failed\")"
        );
        assert_eq!(
            error.to_string(),
            "corrupt local storage data: record authentication failed"
        );
        assert_eq!(session.recheck(), Err(ProtectionError::Locked.into()));
    }
    let original = item.identity;
    item.identity.store[0] ^= 1;
    let wrong_store = RecordContext {
        checkpoint: item.id(3),
        ..expected
    };
    assert!(item.unlock().open(wrong_store, &row).is_err());
    item.identity = original;
    item.identity.generation[0] ^= 1;
    let wrong_generation = RecordContext {
        checkpoint: item.id(3),
        ..expected
    };
    assert!(item.unlock().open(wrong_generation, &row).is_err());
    item.identity.format_version += 1;
    assert!(matches!(
        SodiumProtection::unlock(
            item.identity,
            |_, _| panic!("loaded unsupported format"),
            || Ok(())
        ),
        Err(LocalStoreError::Protection(
            ProtectionError::CannotVerifyStore
        ))
    ));
}

#[test]
fn checkpoint_rejects_omission_insertion_swaps_retries_and_replay_before_lookup() {
    let (item, protection) = Item::provision(None);
    let mut rows = SealedInventory::new();
    let record = metadata("catalog", b"tip");
    let a = protection
        .insert_new(item.id(3), &mut rows, &record)
        .unwrap();
    let b = protection
        .insert_new(item.id(2), &mut rows, &metadata("catalog", b"pin"))
        .unwrap();
    let proof = protection.seal_checkpoint(item.id(3), &rows).unwrap();
    assert_ne!(
        &proof[..24],
        &protection.seal_checkpoint(item.id(3), &rows).unwrap()[..24]
    );
    let mut missing = rows.clone();
    missing.remove(&b);
    let mut extra = rows.clone();
    protection
        .insert_new(item.id(3), &mut extra, &metadata("other", b"tip"))
        .unwrap();
    let swapped = SealedInventory::from([(a, rows[&b].clone()), (b, rows[&a].clone())]);
    for changed in [missing, extra, swapped, SealedInventory::new()] {
        assert!(matches!(
            item.unlock().verify_inventory(item.id(3), &changed, &proof),
            Err(LocalStoreError::CorruptLocalData(_))
        ));
    }
    for revision in [1, 3] {
        let mut replaced = rows.clone();
        replaced.remove(&a);
        protection
            .insert_new(item.id(revision), &mut replaced, &record)
            .unwrap();
        assert!(matches!(
            item.unlock()
                .verify_checkpoint(item.id(3), &replaced, &proof),
            Err(LocalStoreError::CorruptLocalData(_))
        ));
    }
    let mut damaged = proof.to_vec();
    damaged[0] ^= 1;
    for (id, invalid) in [
        (item.id(2), &proof[..]),
        (item.id(3), &damaged),
        (item.id(3), &proof[1..]),
    ] {
        assert_eq!(
            item.unlock().verify_checkpoint(id, &rows, invalid),
            Err(ProtectionError::CannotVerifyStore.into())
        );
    }
    let checked = protection
        .verify_inventory(item.id(3), &rows, &proof)
        .unwrap();
    assert!(checked.get(&record.key).unwrap() == Some(record));
    assert!(
        checked
            .get(&metadata("catalog", b"missing").key)
            .unwrap()
            .is_none()
    );
}

#[test]
fn staging_refuses_an_occupied_token_and_enumeration_orders_logical_names_across_revisions() {
    let (item, protection) = Item::provision(None);
    let cid = Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, b"object").unwrap();
    let records = [
        StoreRecord {
            key: RecordKey::Object(cid.clone()),
            value: Arc::from(b"object".as_slice()),
        },
        metadata("a", b""),
        metadata("a", b"a-long-key"),
        metadata("a", b"b"),
        metadata("aa", b"\0"),
        metadata("z", b"b"),
        StoreRecord {
            key: RecordKey::Pin(cid),
            value: Arc::from([]),
        },
        StoreRecord {
            key: RecordKey::Control(b"header".as_slice().into()),
            value: Arc::from(b"opaque".as_slice()),
        },
    ];
    let mut rows = SealedInventory::new();
    for (revision, record) in records.iter().rev().enumerate() {
        protection
            .insert_new(item.id(revision as u64), &mut rows, record)
            .unwrap();
    }
    let latest = item.id(8);
    let collision = metadata("aa", b"alias");
    let token = protection.lookup_token(&collision.key).unwrap();
    let existing = rows.first_key_value().unwrap().1.clone();
    let mut occupied = SealedInventory::from([(token, existing.clone())]);
    assert_eq!(
        protection.insert_new(latest, &mut occupied, &collision),
        Err(ProtectionError::LookupCollision.into())
    );
    assert_eq!(occupied[&token], existing);
    let proof = protection.seal_checkpoint(latest, &rows).unwrap();
    let checked = protection.verify_inventory(latest, &rows, &proof).unwrap();
    assert!(
        checked
            .keys()
            .unwrap()
            .iter()
            .eq(records.iter().map(|r| &r.key))
    );
    for record in &records {
        assert!(checked.get(&record.key).unwrap().as_ref() == Some(record));
    }
}

#[test]
fn revocation_during_open_discards_plaintext_and_requires_a_fresh_lease() {
    let budget = Arc::new(AtomicUsize::new(100));
    let remaining = budget.clone();
    let protection = SodiumProtection::provision(
        None,
        |_, _| Ok(()),
        move || {
            remaining
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .map(|_| ())
                .map_err(|_| ProtectionError::Denied)
        },
    )
    .unwrap();
    assert_eq!(
        rustix::process::getrlimit(rustix::process::Resource::Core).maximum,
        Some(0)
    );
    let record = metadata("notes", b"secret-path");
    let expected = context(&protection, &record);
    let sealed = protection.seal(expected, &record).unwrap();
    budget.store(1, Ordering::SeqCst);
    assert!(matches!(
        protection.open(expected, &sealed),
        Err(LocalStoreError::Protection(ProtectionError::Denied))
    ));
    // The access callback can own an authorized provider connection.
    assert_eq!(Arc::strong_count(&budget), 1);
    budget.store(100, Ordering::SeqCst);
    assert_eq!(
        protection.lookup_token(&record.key),
        Err(ProtectionError::Locked.into())
    );
    let (_, reopened) = Item::provision(None);
    reopened.close();
    assert_eq!(reopened.recheck(), Err(ProtectionError::Locked.into()));
    assert!(matches!(
        SodiumProtection::unlock(reopened.identity(), |_, _| Ok(()), || Ok(())),
        Err(LocalStoreError::Protection(ProtectionError::MissingKey))
    ));
    assert!(matches!(
        SodiumProtection::unlock(
            reopened.identity(),
            |_, _| panic!("loaded a key while locked"),
            || Err(ProtectionError::Locked)
        ),
        Err(LocalStoreError::Protection(ProtectionError::Locked))
    ));
}
