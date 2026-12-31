use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use collective_object::{
    Cid, CidVersion, CompressionCodec, EncryptionCodec, EnvelopeVersion, FormatPolicy,
    HashAlgorithm, LinkOrderViolation, ObjectBounds, ObjectEnvelope, ObjectError,
    PayloadCodecHeader, PayloadCodecVersion, SerializationCodec, canonicalize_links,
};
use collective_storage::{
    CapacityBudget, CompletenessError, CompletenessStatus, EvictionCandidate, EvictionPlan,
    FnEnvelopeLookup, InvalidMetadataNamespace, LocalStore, LocalStoreError,
    MAX_METADATA_NAMESPACE_BYTES, MemoryLocalStore, MetadataNamespace, StorageUsage,
    evaluate_completeness, evaluate_completeness_with_policy, inspect_link_graph,
    metadata_entry_bytes, pin_record_bytes, validate_delete_allowed,
};

fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let mut fut = std::pin::pin!(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("contract double future unexpectedly returned Poll::Pending"),
    }
}

fn make_object(data: &[u8]) -> (Cid, Arc<[u8]>) {
    let bytes: Arc<[u8]> = Arc::from(data);
    let cid = Cid::from_draft_sha256(&bytes);
    (cid, bytes)
}

fn make_envelope(links: impl IntoIterator<Item = Cid>, opaque_payload: &[u8]) -> ObjectEnvelope {
    ObjectEnvelope::new(
        EnvelopeVersion::DRAFT_V1,
        canonicalize_links(links),
        opaque_payload.to_vec(),
    )
    .expect("canonical draft envelope must be valid")
}

fn assert_send_sync<T: Send + Sync>() {}

fn assert_object_safe_store(store: &dyn LocalStore, cid: &Cid) -> bool {
    block_on_ready(store.contains_object(cid)).expect("object-safe contains_object must succeed")
}

#[test]
fn local_store_is_object_safe_send_sync_and_futures_are_lazy() {
    assert_send_sync::<MemoryLocalStore>();
    assert_send_sync::<Arc<dyn LocalStore>>();
    assert_send_sync::<Box<dyn LocalStore>>();

    let store = MemoryLocalStore::unlimited();
    let (cid, bytes) = make_object(b"lazy-put-bytes");

    // Dropping an unpolled future must not mutate the store.
    let unpolled = store.put_object(&cid, Arc::clone(&bytes));
    drop(unpolled);
    assert!(!assert_object_safe_store(&store, &cid));

    // Verify &, Box<dyn LocalStore>, and Arc<dyn LocalStore> blanket impls.
    let store_ref: &MemoryLocalStore = &store;
    block_on_ready(store_ref.put_object(&cid, Arc::clone(&bytes))).unwrap();
    block_on_ready(store_ref.flush()).unwrap();

    let boxed: Box<dyn LocalStore> = Box::new(MemoryLocalStore::unlimited());
    block_on_ready(boxed.put_object(&cid, Arc::clone(&bytes))).unwrap();
    assert_eq!(block_on_ready(boxed.get_object(&cid)).unwrap(), bytes);

    let shared: Arc<dyn LocalStore> = Arc::new(store);
    assert!(assert_object_safe_store(shared.as_ref(), &cid));
    assert_eq!(
        block_on_ready(shared.object_size(&cid)).unwrap(),
        bytes.len() as u64
    );
    assert_eq!(block_on_ready(shared.get_object(&cid)).unwrap(), bytes);
}

#[test]
fn object_operations_cover_unavailable_locally_corrupt_local_data_and_io_errors() {
    let store = MemoryLocalStore::unlimited();
    let (cid_a, bytes_a) = make_object(b"page-7-1890");
    let (cid_empty, bytes_empty) = make_object(b"");

    // Unretained objects return UnavailableLocally (never "missing from collection").
    assert!(!block_on_ready(store.contains_object(&cid_a)).unwrap());
    let get_err = block_on_ready(store.get_object(&cid_a)).unwrap_err();
    assert_eq!(get_err, LocalStoreError::UnavailableLocally);
    assert!(get_err.is_unavailable_locally());
    assert!(get_err.to_string().contains("unavailable locally"));

    let size_err = block_on_ready(store.object_size(&cid_a)).unwrap_err();
    assert_eq!(size_err, LocalStoreError::UnavailableLocally);

    // Mismatched bytes on put_object are rejected as CorruptLocalData without storing.
    let mismatched_err =
        block_on_ready(store.put_object(&cid_a, Arc::from(b"tampered".as_slice()))).unwrap_err();
    assert!(mismatched_err.is_corrupt_local_data());
    assert!(!block_on_ready(store.contains_object(&cid_a)).unwrap());

    // Unverifiable hash algorithm is rejected rather than retained as verified (ADR 0003).
    let foreign_cid = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::from_u8(0x02),
        &[0xAA; 32],
    )
    .unwrap();
    let unverifiable_err =
        block_on_ready(store.put_object(&foreign_cid, Arc::from(b"opaque".as_slice())))
            .unwrap_err();
    assert!(unverifiable_err.is_corrupt_local_data());
    assert!(!block_on_ready(store.contains_object(&foreign_cid)).unwrap());

    // Store valid non-empty and empty objects, flush, then simulate bit-rot.
    block_on_ready(store.put_object(&cid_a, Arc::clone(&bytes_a))).unwrap();
    block_on_ready(store.put_object(&cid_empty, Arc::clone(&bytes_empty))).unwrap();
    block_on_ready(store.flush()).unwrap();

    assert!(store.corrupt_stored_object(&cid_a));
    // Corrupting a second time remains idempotently corrupt (does not flip bit back).
    assert!(store.corrupt_stored_object(&cid_a));
    assert!(store.corrupt_stored_object(&cid_empty));
    assert!(!store.corrupt_stored_object(&foreign_cid));

    assert!(
        block_on_ready(store.get_object(&cid_a))
            .unwrap_err()
            .is_corrupt_local_data()
    );
    assert!(
        block_on_ready(store.get_object(&cid_empty))
            .unwrap_err()
            .is_corrupt_local_data()
    );

    // Corruption on flushed objects persists across crash until repaired and flushed.
    store.simulate_crash();
    assert!(
        block_on_ready(store.get_object(&cid_a))
            .unwrap_err()
            .is_corrupt_local_data()
    );

    // Repairing a pinned corrupt object via put_object + flush succeeds (ADR 0011).
    block_on_ready(store.pin_object(&cid_a)).unwrap();
    block_on_ready(store.put_object(&cid_a, Arc::clone(&bytes_a))).unwrap();
    block_on_ready(store.put_object(&cid_empty, Arc::clone(&bytes_empty))).unwrap();
    assert_eq!(block_on_ready(store.get_object(&cid_a)).unwrap(), bytes_a);
    assert_eq!(
        block_on_ready(store.get_object(&cid_empty)).unwrap(),
        bytes_empty
    );
    assert!(store.usage_snapshot().has_unflushed_changes);
    block_on_ready(store.flush()).unwrap();
    store.simulate_crash();
    assert_eq!(block_on_ready(store.get_object(&cid_a)).unwrap(), bytes_a);
    assert_eq!(
        block_on_ready(store.get_object(&cid_empty)).unwrap(),
        bytes_empty
    );

    // One-shot I/O fault injection works in FIFO order and does not corrupt state on failed flush.
    let (cid_b, bytes_b) = make_object(b"unflushed-b");
    block_on_ready(store.put_object(&cid_b, Arc::clone(&bytes_b))).unwrap();
    store.inject_next_io_error("disk read timeout");
    store.inject_next_io_error("fsync failed");

    let io_err_1 = block_on_ready(store.get_object(&cid_a)).unwrap_err();
    assert!(io_err_1.is_io());
    assert_eq!(io_err_1, LocalStoreError::Io("disk read timeout".into()));

    let io_err_2 = block_on_ready(store.flush()).unwrap_err();
    assert_eq!(io_err_2, LocalStoreError::Io("fsync failed".into()));
    assert!(!store.contains_durable_object(&cid_b));

    // Subsequent flush succeeds cleanly.
    block_on_ready(store.flush()).unwrap();
    assert!(store.contains_durable_object(&cid_b));
}

#[test]
fn metadata_namespaces_validate_and_isolate_mutable_local_state() {
    const PINS: MetadataNamespace = MetadataNamespace::from_static("pins");
    const SHARDS: MetadataNamespace = MetadataNamespace::from_static("shards.v1_local-0");

    assert_eq!(PINS.as_str(), "pins");
    assert_eq!(PINS.len(), 4);
    assert!(!PINS.is_empty());
    assert_eq!(SHARDS.as_str(), "shards.v1_local-0");
    assert_eq!(
        MetadataNamespace::try_from("routing").unwrap().as_str(),
        "routing"
    );
    assert_eq!(
        MetadataNamespace::try_from(String::from("drafts"))
            .unwrap()
            .as_str(),
        "drafts"
    );

    assert_eq!(
        MetadataNamespace::try_new(""),
        Err(InvalidMetadataNamespace::Empty)
    );
    assert_eq!(
        MetadataNamespace::try_new("a".repeat(MAX_METADATA_NAMESPACE_BYTES + 1)),
        Err(InvalidMetadataNamespace::TooLong {
            len: MAX_METADATA_NAMESPACE_BYTES + 1,
            max: MAX_METADATA_NAMESPACE_BYTES,
        })
    );
    for invalid in [
        "Pins",
        "-leading",
        "_leading",
        ".leading",
        "a..b",
        "path/traversal",
        "has space",
    ] {
        assert_eq!(
            MetadataNamespace::try_new(invalid),
            Err(InvalidMetadataNamespace::InvalidFormat),
            "expected `{invalid}` to be rejected"
        );
    }

    let store = MemoryLocalStore::unlimited();
    assert_eq!(
        block_on_ready(store.get_metadata(&PINS, b"k1")).unwrap(),
        None
    );

    block_on_ready(store.put_metadata(&PINS, b"z", Arc::from(b"val-z".as_slice()))).unwrap();
    block_on_ready(store.put_metadata(&PINS, b"a", Arc::from(b"val-a".as_slice()))).unwrap();
    block_on_ready(store.put_metadata(&SHARDS, b"a", Arc::from(b"shard-a".as_slice()))).unwrap();

    // Namespaces stay completely isolated even with identical keys.
    assert_eq!(
        block_on_ready(store.get_metadata(&PINS, b"a")).unwrap(),
        Some(Arc::from(b"val-a".as_slice()))
    );
    assert_eq!(
        block_on_ready(store.get_metadata(&SHARDS, b"a")).unwrap(),
        Some(Arc::from(b"shard-a".as_slice()))
    );

    // Keys list deterministically in canonical unsigned-byte lexicographic order.
    let pin_keys = block_on_ready(store.list_metadata_keys(&PINS)).unwrap();
    assert_eq!(
        pin_keys,
        vec![Arc::from(b"a".as_slice()), Arc::from(b"z".as_slice())]
    );

    // Corrupt metadata returns CorruptLocalData until overwritten or deleted.
    assert!(store.corrupt_metadata(&PINS, b"a"));
    assert!(
        block_on_ready(store.get_metadata(&PINS, b"a"))
            .unwrap_err()
            .is_corrupt_local_data()
    );
    block_on_ready(store.put_metadata(&PINS, b"a", Arc::from(b"repaired".as_slice()))).unwrap();
    assert_eq!(
        block_on_ready(store.get_metadata(&PINS, b"a")).unwrap(),
        Some(Arc::from(b"repaired".as_slice()))
    );

    // Delete is idempotent and cleans up empty namespaces.
    block_on_ready(store.delete_metadata(&SHARDS, b"a")).unwrap();
    block_on_ready(store.delete_metadata(&SHARDS, b"nonexistent")).unwrap();
    assert!(
        block_on_ready(store.list_metadata_keys(&SHARDS))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn capacity_budget_enforces_exact_object_plus_metadata_accounting_and_overflow_safety() {
    const META: MetadataNamespace = MetadataNamespace::from_static("meta");

    let (cid_a, bytes_a) = make_object(&[b'a'; 60]);
    let (cid_b, bytes_b) = make_object(&[b'b'; 30]);
    let meta_key = b"head"; // 4 bytes
    let meta_val: Arc<[u8]> = Arc::from(b"123456".as_slice()); // 6 bytes
    // Exact metadata entry cost: "meta" (4) + "head" (4) + "123456" (6) = 14 bytes.
    let meta_cost = metadata_entry_bytes(&META, meta_key, &meta_val).unwrap();
    assert_eq!(meta_cost, 14);

    // Total budget = 60 + 14 = 74 bytes.
    let store = MemoryLocalStore::new(74);
    block_on_ready(store.put_object(&cid_a, Arc::clone(&bytes_a))).unwrap();
    block_on_ready(store.put_metadata(&META, meta_key, Arc::clone(&meta_val))).unwrap();

    let usage = block_on_ready(store.storage_usage()).unwrap();
    assert_eq!(usage.budget_bytes, 74);
    assert_eq!(usage.live_object_bytes, 60);
    assert_eq!(usage.live_metadata_bytes, 14);
    assert_eq!(usage.live_bytes(), 74);
    assert_eq!(usage.available_bytes(), 0);
    assert_eq!(usage.durable_bytes(), 0);
    assert_eq!(usage.volatile_bytes(), 74);
    assert!(usage.is_within_budget());

    // Idempotent re-put of an existing object succeeds at 0 headroom without double-charging.
    block_on_ready(store.put_object(&cid_a, Arc::clone(&bytes_a))).unwrap();
    assert_eq!(store.usage_snapshot().live_bytes(), 74);

    // Exceeding budget with another object fails cleanly without mutating state.
    let err = block_on_ready(store.put_object(&cid_b, Arc::clone(&bytes_b))).unwrap_err();
    assert_eq!(
        err,
        LocalStoreError::CapacityExceeded {
            requested_bytes: 30,
            available_bytes: 0,
            budget_bytes: 74,
        }
    );
    assert!(err.is_capacity_exceeded());
    assert!(!block_on_ready(store.contains_object(&cid_b)).unwrap());
    assert_eq!(store.usage_snapshot().live_bytes(), 74);

    // Growing existing metadata by 1 byte fails cleanly and preserves old value.
    let meta_grow_err =
        block_on_ready(store.put_metadata(&META, meta_key, Arc::from(b"1234567".as_slice())))
            .unwrap_err();
    assert_eq!(
        meta_grow_err,
        LocalStoreError::CapacityExceeded {
            requested_bytes: 1,
            available_bytes: 0,
            budget_bytes: 74,
        }
    );
    assert_eq!(
        block_on_ready(store.get_metadata(&META, meta_key)).unwrap(),
        Some(Arc::clone(&meta_val))
    );

    // Shrinking metadata frees exact headroom.
    block_on_ready(store.put_metadata(&META, meta_key, Arc::from(b"12".as_slice()))).unwrap();
    assert_eq!(store.usage_snapshot().available_bytes(), 4);

    // Pure CapacityBudget math handles u64::MAX boundary without overflow.
    let max_budget = CapacityBudget::new(u64::MAX);
    assert_eq!(max_budget.check_addition(u64::MAX, 0), Ok(u64::MAX));
    assert_eq!(
        max_budget.check_addition(u64::MAX, 1),
        Err(LocalStoreError::CapacityExceeded {
            requested_bytes: 1,
            available_bytes: 0,
            budget_bytes: u64::MAX,
        })
    );
    assert_eq!(max_budget.check_replacement(u64::MAX, 10, 10), Ok(u64::MAX));
    assert_eq!(
        max_budget.check_replacement(u64::MAX, 10, 11),
        Err(LocalStoreError::CapacityExceeded {
            requested_bytes: 1,
            available_bytes: 0,
            budget_bytes: u64::MAX,
        })
    );
    assert!(
        max_budget
            .check_replacement(5, 10, 1)
            .unwrap_err()
            .is_corrupt_local_data()
    );

    // StorageUsage::is_within_budget() uses exact overflow-safe addition (never saturates).
    let exact_max_usage = StorageUsage {
        budget_bytes: u64::MAX,
        durable_object_bytes: u64::MAX - 10,
        durable_metadata_bytes: 10,
        live_object_bytes: u64::MAX - 10,
        live_metadata_bytes: 10,
        ..StorageUsage::default()
    };
    assert!(exact_max_usage.is_within_budget());
    assert_eq!(exact_max_usage.checked_durable_bytes(), Some(u64::MAX));
    assert_eq!(exact_max_usage.checked_live_bytes(), Some(u64::MAX));
    assert_eq!(exact_max_usage.available_bytes(), 0);
    assert_eq!(exact_max_usage.durable_utilization_bps(), Some(10_000));

    let overflowing_durable = StorageUsage {
        budget_bytes: u64::MAX,
        durable_object_bytes: u64::MAX,
        durable_metadata_bytes: 1,
        ..StorageUsage::default()
    };
    assert!(!overflowing_durable.is_within_budget());
    assert_eq!(overflowing_durable.checked_durable_bytes(), None);

    let overflowing_live = StorageUsage {
        budget_bytes: u64::MAX,
        live_object_bytes: u64::MAX,
        live_metadata_bytes: 1,
        ..StorageUsage::default()
    };
    assert!(!overflowing_live.is_within_budget());
    assert_eq!(overflowing_live.checked_live_bytes(), None);
    assert_eq!(overflowing_live.available_bytes(), 0);

    let double_max_durable = StorageUsage {
        budget_bytes: u64::MAX,
        durable_object_bytes: u64::MAX,
        durable_metadata_bytes: u64::MAX,
        ..StorageUsage::default()
    };
    assert!(!double_max_durable.is_within_budget());
    assert_eq!(double_max_durable.durable_utilization_bps(), Some(20_000));

    // Deficit and utilization calculations.
    let budget = CapacityBudget::new(100);
    assert_eq!(budget.deficit_for_write(90, 20, 35), Ok(5));
    assert_eq!(budget.deficit_for_write(90, 20, 30), Ok(0));

    let zero_budget_usage = StorageUsage {
        budget_bytes: 0,
        ..StorageUsage::default()
    };
    assert_eq!(zero_budget_usage.durable_utilization_bps(), None);

    block_on_ready(store.flush()).unwrap();
    // Flushed: 60 object + 10 metadata = 70 of 74 bytes => floor(70 * 10_000 / 74) = 9459 bps.
    assert_eq!(
        store.usage_snapshot().durable_utilization_bps(),
        Some(9_459)
    );
}

#[test]
fn pin_records_are_charged_against_storage_budget_and_crash_recovered() {
    let (cid_a, _) = make_object(b"pin-accounting-a");
    let (cid_b, _) = make_object(b"pin-accounting-b");
    let pin_bytes = pin_record_bytes(&cid_a);
    assert_eq!(pin_bytes, cid_a.as_canonical_bytes().len() as u64);
    assert_eq!(pin_bytes, 35); // 3-byte header + 32-byte SHA-256 digest

    // Zero-budget store (read-only patron) cannot persist pin records.
    let zero_store = MemoryLocalStore::new(0);
    let zero_err = block_on_ready(zero_store.pin_object(&cid_a)).unwrap_err();
    assert_eq!(
        zero_err,
        LocalStoreError::CapacityExceeded {
            requested_bytes: pin_bytes,
            available_bytes: 0,
            budget_bytes: 0,
        }
    );
    assert!(!block_on_ready(zero_store.is_pinned(&cid_a)).unwrap());
    let zero_usage = zero_store.usage_snapshot();
    assert_eq!(zero_usage.live_bytes(), 0);
    assert_eq!(zero_usage.durable_bytes(), 0);
    assert_eq!(zero_usage.pinned_count, 0);
    assert!(!zero_usage.has_unflushed_changes);

    // Exact-budget store fits one pin record, allows duplicate pin idempotently, and rejects a second.
    let store = MemoryLocalStore::new(pin_bytes);
    block_on_ready(store.pin_object(&cid_a)).unwrap();
    let live_only = store.usage_snapshot();
    assert_eq!(live_only.live_metadata_bytes, pin_bytes);
    assert_eq!(live_only.volatile_metadata_bytes, pin_bytes);
    assert_eq!(live_only.durable_metadata_bytes, 0);
    assert_eq!(live_only.available_bytes(), 0);
    assert!(live_only.has_unflushed_changes);

    // Duplicate pin at 0 headroom is idempotent without double-charging.
    block_on_ready(store.pin_object(&cid_a)).unwrap();
    assert_eq!(store.usage_snapshot().live_metadata_bytes, pin_bytes);
    assert_eq!(store.usage_snapshot().pinned_count, 1);

    // Distinct second pin fails cleanly without mutating pins or metadata accounting.
    let second_err = block_on_ready(store.pin_object(&cid_b)).unwrap_err();
    assert_eq!(
        second_err,
        LocalStoreError::CapacityExceeded {
            requested_bytes: pin_bytes,
            available_bytes: 0,
            budget_bytes: pin_bytes,
        }
    );
    assert!(!block_on_ready(store.is_pinned(&cid_b)).unwrap());
    assert_eq!(store.usage_snapshot().pinned_count, 1);
    assert_eq!(store.usage_snapshot().live_metadata_bytes, pin_bytes);

    // Unflushed pin and its metadata charge are discarded on abrupt crash.
    store.simulate_crash();
    assert!(!block_on_ready(store.is_pinned(&cid_a)).unwrap());
    assert_eq!(store.usage_snapshot().live_metadata_bytes, 0);
    assert_eq!(store.usage_snapshot().volatile_metadata_bytes, 0);
    assert!(!store.usage_snapshot().has_unflushed_changes);

    // Re-pin and flush: pin charge becomes crash-durable and guards budget shrinking.
    block_on_ready(store.pin_object(&cid_a)).unwrap();
    block_on_ready(store.flush()).unwrap();
    let flushed = store.usage_snapshot();
    assert_eq!(flushed.durable_metadata_bytes, pin_bytes);
    assert_eq!(flushed.live_metadata_bytes, pin_bytes);
    assert_eq!(flushed.volatile_metadata_bytes, 0);
    assert!(!flushed.has_unflushed_changes);

    assert_eq!(
        store.set_budget(pin_bytes - 1),
        Err(LocalStoreError::CapacityExceeded {
            requested_bytes: pin_bytes,
            available_bytes: pin_bytes - 1,
            budget_bytes: pin_bytes - 1,
        })
    );

    // Unflushed unpin frees live metadata headroom while durable charge persists until flush.
    block_on_ready(store.unpin_object(&cid_a)).unwrap();
    assert_eq!(store.usage_snapshot().live_metadata_bytes, 0);
    assert_eq!(store.usage_snapshot().durable_metadata_bytes, pin_bytes);
    assert!(store.set_budget(pin_bytes - 1).is_err());

    // Crash before flush restores the durable pin and its byte charge.
    store.simulate_crash();
    assert!(block_on_ready(store.is_pinned(&cid_a)).unwrap());
    assert_eq!(store.usage_snapshot().live_metadata_bytes, pin_bytes);

    // Unpin + flush permanently releases the charge and allows shrinking budget to 0.
    block_on_ready(store.unpin_object(&cid_a)).unwrap();
    block_on_ready(store.flush()).unwrap();
    store.simulate_crash();
    assert!(!block_on_ready(store.is_pinned(&cid_a)).unwrap());
    assert_eq!(store.usage_snapshot().durable_bytes(), 0);
    store.set_budget(0).unwrap();
    assert_eq!(store.budget_bytes(), 0);
}

#[test]
fn pinned_objects_cannot_be_deleted_or_evicted_under_storage_pressure() {
    let (cid_pinned, bytes_pinned) = make_object(&[1u8; 60]);
    let (cid_unpinned_1, bytes_unpinned_1) = make_object(&[2u8; 25]);
    let (cid_unpinned_2, bytes_unpinned_2) = make_object(&[3u8; 15]);
    let (cid_incoming, bytes_incoming) = make_object(&[4u8; 30]);
    let (cid_future_pin, _) = make_object(b"not-fetched-yet");

    let two_pin_bytes = pin_record_bytes(&cid_future_pin) + pin_record_bytes(&cid_pinned);
    let total_budget = 100 + two_pin_bytes;
    let store = MemoryLocalStore::new(total_budget);

    // Pinning a CID before its bytes arrive is allowed (ADR 0011) and protects it immediately.
    block_on_ready(store.pin_object(&cid_future_pin)).unwrap();
    assert!(block_on_ready(store.is_pinned(&cid_future_pin)).unwrap());
    assert_eq!(
        block_on_ready(store.delete_object(&cid_future_pin)).unwrap_err(),
        LocalStoreError::Pinned(cid_future_pin.clone())
    );

    block_on_ready(store.put_object(&cid_pinned, Arc::clone(&bytes_pinned))).unwrap();
    block_on_ready(store.pin_object(&cid_pinned)).unwrap();
    block_on_ready(store.put_object(&cid_unpinned_1, Arc::clone(&bytes_unpinned_1))).unwrap();
    block_on_ready(store.put_object(&cid_unpinned_2, Arc::clone(&bytes_unpinned_2))).unwrap();
    block_on_ready(store.flush()).unwrap();

    let usage = store.usage_snapshot();
    assert_eq!(usage.durable_object_bytes, 100);
    assert_eq!(usage.durable_metadata_bytes, two_pin_bytes);
    assert_eq!(usage.durable_bytes(), total_budget);
    assert_eq!(usage.pinned_object_bytes, 60);
    assert_eq!(usage.durable_pinned_object_bytes, 60);
    assert_eq!(usage.unpinned_object_bytes(), 40);
    assert_eq!(usage.pinned_count, 2);

    // Direct deletion of a pinned object is rejected and leaves bytes intact.
    let pin_err = block_on_ready(store.delete_object(&cid_pinned)).unwrap_err();
    assert_eq!(pin_err, LocalStoreError::Pinned(cid_pinned.clone()));
    assert!(pin_err.is_pinned());
    let other_pin = LocalStoreError::Pinned(cid_future_pin.clone());
    assert_eq!(pin_err.to_string(), other_pin.to_string());
    assert_eq!(format!("{pin_err:?}"), format!("{other_pin:?}"));
    assert_eq!(
        block_on_ready(store.get_object(&cid_pinned)).unwrap(),
        bytes_pinned
    );

    // Pure guard matches LocalStore enforcement.
    let pinned = block_on_ready(store.pinned_cids()).unwrap();
    assert_eq!(
        validate_delete_allowed(&cid_pinned, &pinned),
        Err(LocalStoreError::Pinned(cid_pinned.clone()))
    );
    assert_eq!(validate_delete_allowed(&cid_unpinned_1, &pinned), Ok(()));

    // Incoming 30-byte write hits CapacityExceeded at full budget.
    assert!(
        block_on_ready(store.put_object(&cid_incoming, Arc::clone(&bytes_incoming)))
            .unwrap_err()
            .is_capacity_exceeded()
    );

    // Pure eviction planner skips pinned CIDs and deduplicates repeated candidates.
    let budget = CapacityBudget::new(100);
    let candidates = vec![
        EvictionCandidate::new(cid_pinned.clone(), 60),
        EvictionCandidate::new(cid_unpinned_1.clone(), 25),
        EvictionCandidate::new(cid_unpinned_1.clone(), 25), // duplicate ignored
        EvictionCandidate::new(cid_unpinned_2.clone(), 15),
    ];

    // Asking to free 50 bytes fails because only 40 unpinned bytes exist; pinned 60B is never touched.
    assert_eq!(
        budget.plan_eviction(candidates.clone(), &pinned, 50),
        Err(LocalStoreError::CapacityExceeded {
            requested_bytes: 50,
            available_bytes: 40,
            budget_bytes: 100,
        })
    );

    // Asking to free 30 bytes selects only unpinned victims in caller priority order.
    let plan = budget.plan_eviction(candidates, &pinned, 30).unwrap();
    assert_eq!(
        plan,
        EvictionPlan {
            victims: vec![cid_unpinned_1.clone(), cid_unpinned_2.clone()],
            reclaimed_bytes: 40,
        }
    );
    assert!(!plan.victims.contains(&cid_pinned));

    // Execute eviction plan, store incoming object, and flush within budget while pinned stays safe.
    for victim in &plan.victims {
        block_on_ready(store.delete_object(victim)).unwrap();
    }
    block_on_ready(store.put_object(&cid_incoming, Arc::clone(&bytes_incoming))).unwrap();
    block_on_ready(store.flush()).unwrap();

    let after = store.usage_snapshot();
    assert_eq!(after.durable_object_bytes, 90);
    assert_eq!(after.durable_metadata_bytes, two_pin_bytes);
    assert_eq!(after.durable_bytes(), 90 + two_pin_bytes);
    assert_eq!(after.pinned_object_bytes, 60);
    assert!(after.is_within_budget());
    assert_eq!(
        block_on_ready(store.get_object(&cid_pinned)).unwrap(),
        bytes_pinned
    );
    assert_eq!(
        block_on_ready(store.get_object(&cid_incoming)).unwrap(),
        bytes_incoming
    );

    // Explicit unpin permits deletion afterward and releases its pin metadata charge.
    block_on_ready(store.unpin_object(&cid_pinned)).unwrap();
    assert!(!block_on_ready(store.is_pinned(&cid_pinned)).unwrap());
    assert_eq!(
        store.usage_snapshot().live_metadata_bytes,
        pin_record_bytes(&cid_future_pin)
    );
    block_on_ready(store.delete_object(&cid_pinned)).unwrap();
    assert!(!block_on_ready(store.contains_object(&cid_pinned)).unwrap());
}

#[test]
fn flush_barrier_separates_volatile_and_crash_durable_state() {
    const SHARDS: MetadataNamespace = MetadataNamespace::from_static("shards");

    let (cid_a, bytes_a) = make_object(&[0x11; 40]);
    let (cid_b, bytes_b) = make_object(&[0x22; 60]);
    let pin_a_bytes = pin_record_bytes(&cid_a);
    let shard_meta_bytes: u64 = 14; // "shards"(6) + "r1"(2) + "stop:A"(6)
    let total_a_bytes = 40 + shard_meta_bytes + pin_a_bytes;
    let store = MemoryLocalStore::new(100);

    // Unflushed writes are visible live, reported as volatile, and lost on abrupt crash (ADR 0005).
    block_on_ready(store.put_object(&cid_a, Arc::clone(&bytes_a))).unwrap();
    block_on_ready(store.put_metadata(&SHARDS, b"r1", Arc::from(b"stop:A".as_slice()))).unwrap();
    block_on_ready(store.pin_object(&cid_a)).unwrap();

    let pre_crash = store.usage_snapshot();
    assert_eq!(pre_crash.durable_bytes(), 0);
    assert_eq!(pre_crash.volatile_object_bytes, 40);
    assert_eq!(
        pre_crash.volatile_metadata_bytes,
        shard_meta_bytes + pin_a_bytes
    );
    assert_eq!(pre_crash.live_bytes(), total_a_bytes);
    assert!(pre_crash.has_unflushed_changes);
    assert!(!store.contains_durable_object(&cid_a));

    store.simulate_crash();
    assert!(!block_on_ready(store.contains_object(&cid_a)).unwrap());
    assert_eq!(
        block_on_ready(store.get_metadata(&SHARDS, b"r1")).unwrap(),
        None
    );
    assert!(!block_on_ready(store.is_pinned(&cid_a)).unwrap());
    assert_eq!(store.usage_snapshot().live_bytes(), 0);
    assert!(!store.usage_snapshot().has_unflushed_changes);

    // Re-write and flush: state becomes crash-durable.
    block_on_ready(store.put_object(&cid_a, Arc::clone(&bytes_a))).unwrap();
    block_on_ready(store.put_metadata(&SHARDS, b"r1", Arc::from(b"stop:A".as_slice()))).unwrap();
    block_on_ready(store.pin_object(&cid_a)).unwrap();
    block_on_ready(store.flush()).unwrap();

    let flushed = store.usage_snapshot();
    assert_eq!(flushed.durable_bytes(), total_a_bytes);
    assert_eq!(flushed.live_bytes(), total_a_bytes);
    assert_eq!(flushed.volatile_bytes(), 0);
    assert!(!flushed.has_unflushed_changes);
    assert!(store.contains_durable_object(&cid_a));
    assert_eq!(store.get_durable_object(&cid_a), Some(Arc::clone(&bytes_a)));

    // Unflushed unpin + delete frees live headroom for a replacement write before flush,
    // while durable bytes still reflect A and its pin until flush commits!
    block_on_ready(store.unpin_object(&cid_a)).unwrap();
    block_on_ready(store.delete_object(&cid_a)).unwrap();

    let pending_delete = store.usage_snapshot();
    assert_eq!(pending_delete.durable_bytes(), total_a_bytes);
    assert_eq!(pending_delete.live_bytes(), shard_meta_bytes);
    assert_eq!(pending_delete.volatile_bytes(), 0);
    assert!(pending_delete.has_unflushed_changes);

    // Cannot shrink budget below durable_bytes while delete is still unflushed.
    assert_eq!(
        store.set_budget(20),
        Err(LocalStoreError::CapacityExceeded {
            requested_bytes: total_a_bytes,
            available_bytes: 20,
            budget_bytes: 20,
        })
    );

    // Replacement write fits within live budget (14 + 60 = 74 <= 100) before flush.
    block_on_ready(store.put_object(&cid_b, Arc::clone(&bytes_b))).unwrap();
    assert_eq!(store.usage_snapshot().live_bytes(), 74);
    assert_eq!(store.usage_snapshot().volatile_object_bytes, 60);

    // Abrupt crash before flush restores A (and its pin) and discards B.
    store.simulate_crash();
    assert!(block_on_ready(store.contains_object(&cid_a)).unwrap());
    assert!(block_on_ready(store.is_pinned(&cid_a)).unwrap());
    assert!(!block_on_ready(store.contains_object(&cid_b)).unwrap());
    assert_eq!(store.usage_snapshot().durable_bytes(), total_a_bytes);

    // Graceful delete + replace + flush commits B durably and removes A durably.
    block_on_ready(store.unpin_object(&cid_a)).unwrap();
    block_on_ready(store.delete_object(&cid_a)).unwrap();
    block_on_ready(store.put_object(&cid_b, Arc::clone(&bytes_b))).unwrap();
    block_on_ready(store.flush()).unwrap();

    store.simulate_crash();
    assert!(!block_on_ready(store.contains_object(&cid_a)).unwrap());
    assert!(block_on_ready(store.contains_object(&cid_b)).unwrap());
    assert!(store.durable_pinned_cids().is_empty());
    assert_eq!(store.durable_object_cids(), BTreeSet::from([cid_b.clone()]));
    assert_eq!(store.live_object_cids(), BTreeSet::from([cid_b]));
    assert_eq!(store.usage_snapshot().durable_bytes(), 74);

    // Now shrinking budget to exact durable/live size (74) succeeds.
    store.set_budget(74).unwrap();
    assert_eq!(store.budget_bytes(), 74);
}

#[test]
fn is_object_durable_tracks_per_cid_durability_across_mixed_volatile_corrupt_and_delete() {
    let (cid_a, bytes_a) = make_object(b"durable-object-a");
    let (cid_b, bytes_b) = make_object(b"volatile-object-b");
    let store = MemoryLocalStore::unlimited();

    // Absent object is not durable.
    assert!(!block_on_ready(store.is_object_durable(&cid_a)).unwrap());

    // Volatile write is visible live, not durable.
    block_on_ready(store.put_object(&cid_a, Arc::clone(&bytes_a))).unwrap();
    assert!(block_on_ready(store.contains_object(&cid_a)).unwrap());
    assert!(!block_on_ready(store.is_object_durable(&cid_a)).unwrap());

    // Flushing A makes A durable; putting unrelated B without flushing leaves B non-durable.
    block_on_ready(store.flush()).unwrap();
    block_on_ready(store.put_object(&cid_b, Arc::clone(&bytes_b))).unwrap();
    assert!(block_on_ready(store.is_object_durable(&cid_a)).unwrap());
    assert!(!block_on_ready(store.is_object_durable(&cid_b)).unwrap());

    // Corrupting durable A makes it non-durable; repairing via live put without flush
    // keeps it non-durable until flush commits the repaired bytes.
    assert!(store.corrupt_stored_object(&cid_a));
    assert!(!block_on_ready(store.is_object_durable(&cid_a)).unwrap());
    block_on_ready(store.put_object(&cid_a, Arc::clone(&bytes_a))).unwrap();
    assert!(!block_on_ready(store.is_object_durable(&cid_a)).unwrap());
    block_on_ready(store.flush()).unwrap();
    assert!(block_on_ready(store.is_object_durable(&cid_a)).unwrap());
    assert!(block_on_ready(store.is_object_durable(&cid_b)).unwrap());

    // Pending (unflushed) deletion marks A non-durable immediately in live view.
    block_on_ready(store.delete_object(&cid_a)).unwrap();
    assert!(!block_on_ready(store.is_object_durable(&cid_a)).unwrap());
    assert!(block_on_ready(store.is_object_durable(&cid_b)).unwrap());

    // Crash before flush restores durable A.
    store.simulate_crash();
    assert!(block_on_ready(store.is_object_durable(&cid_a)).unwrap());
}

#[test]
fn is_metadata_durable_and_metadata_size_track_volatile_corrupt_and_delete() {
    const SHARDS: MetadataNamespace = MetadataNamespace::from_static("shard.test");
    let store = MemoryLocalStore::unlimited();
    let key_a = b"shard-a";
    let key_b = b"shard-b";
    let val_a = Arc::<[u8]>::from(b"descriptor-a".as_slice());
    let val_a_v2 = Arc::<[u8]>::from(b"descriptor-a-updated".as_slice());
    let val_b = Arc::<[u8]>::from(b"descriptor-b".as_slice());
    let expected_a_bytes = metadata_entry_bytes(&SHARDS, key_a, &val_a).unwrap();

    // Absent entry is neither durable nor sized.
    assert!(!block_on_ready(store.is_metadata_durable(&SHARDS, key_a)).unwrap());
    assert_eq!(
        block_on_ready(store.metadata_size(&SHARDS, key_a)).unwrap(),
        None
    );

    // Volatile write has exact live charged size, but is not yet durable.
    block_on_ready(store.put_metadata(&SHARDS, key_a, Arc::clone(&val_a))).unwrap();
    assert_eq!(
        block_on_ready(store.metadata_size(&SHARDS, key_a)).unwrap(),
        Some(expected_a_bytes)
    );
    assert!(!block_on_ready(store.is_metadata_durable(&SHARDS, key_a)).unwrap());

    // Flush commits A durably; unrelated volatile B remains non-durable.
    block_on_ready(store.flush()).unwrap();
    block_on_ready(store.put_metadata(&SHARDS, key_b, Arc::clone(&val_b))).unwrap();
    assert!(block_on_ready(store.is_metadata_durable(&SHARDS, key_a)).unwrap());
    assert!(!block_on_ready(store.is_metadata_durable(&SHARDS, key_b)).unwrap());

    // Corrupting A preserves its charged metadata_size while marking it non-durable.
    assert!(store.corrupt_metadata(&SHARDS, key_a));
    assert!(!block_on_ready(store.is_metadata_durable(&SHARDS, key_a)).unwrap());
    assert_eq!(
        block_on_ready(store.metadata_size(&SHARDS, key_a)).unwrap(),
        Some(expected_a_bytes)
    );
    assert!(matches!(
        block_on_ready(store.get_metadata(&SHARDS, key_a)),
        Err(LocalStoreError::CorruptLocalData(_))
    ));

    // Overwriting A without flush clears live corruption but stays non-durable until flush.
    block_on_ready(store.put_metadata(&SHARDS, key_a, Arc::clone(&val_a))).unwrap();
    assert!(!block_on_ready(store.is_metadata_durable(&SHARDS, key_a)).unwrap());
    block_on_ready(store.flush()).unwrap();
    assert!(block_on_ready(store.is_metadata_durable(&SHARDS, key_a)).unwrap());
    assert!(block_on_ready(store.is_metadata_durable(&SHARDS, key_b)).unwrap());

    // Unflushed value modification or deletion marks A non-durable immediately.
    block_on_ready(store.put_metadata(&SHARDS, key_a, Arc::clone(&val_a_v2))).unwrap();
    assert!(!block_on_ready(store.is_metadata_durable(&SHARDS, key_a)).unwrap());
    block_on_ready(store.delete_metadata(&SHARDS, key_a)).unwrap();
    assert!(!block_on_ready(store.is_metadata_durable(&SHARDS, key_a)).unwrap());
    assert_eq!(
        block_on_ready(store.metadata_size(&SHARDS, key_a)).unwrap(),
        None
    );

    // Crash before flush restores durable A.
    store.simulate_crash();
    assert!(block_on_ready(store.is_metadata_durable(&SHARDS, key_a)).unwrap());
    assert_eq!(
        block_on_ready(store.metadata_size(&SHARDS, key_a)).unwrap(),
        Some(expected_a_bytes)
    );
}

#[test]
fn link_graph_completeness_classifies_all_four_adr0003_outcomes_without_keys() {
    // Model ADR 0003's town history collection with opaque encrypted payloads:
    //   R1 -> [A (atlas), B1 (book)]
    //   B1 -> [P1 (page 7), Q (page 8)]
    //   A  -> [M1 (map)]
    let encrypted_header = PayloadCodecHeader::new(
        PayloadCodecVersion::DRAFT_V1,
        SerializationCodec::DRAFT_NAMESPACED_V1,
        CompressionCodec::DRAFT_V1,
        EncryptionCodec::DRAFT_AEAD_V1,
    )
    .unwrap()
    .to_bytes();

    let mut opaque_ciphertext = encrypted_header.to_vec();
    opaque_ciphertext.extend_from_slice(b"ciphertext-unreadable-by-host");

    let cid_p1 = Cid::from_draft_sha256(b"P1");
    let cid_q = Cid::from_draft_sha256(b"Q");
    let cid_m1 = Cid::from_draft_sha256(b"M1");
    let cid_b1 = Cid::from_draft_sha256(b"B1");
    let cid_a = Cid::from_draft_sha256(b"A");
    let cid_r1 = Cid::from_draft_sha256(b"R1");

    let env_p1 = make_envelope([], &opaque_ciphertext);
    let env_q = make_envelope([], &opaque_ciphertext);
    let env_m1 = make_envelope([], &opaque_ciphertext);
    let env_b1 = make_envelope([cid_p1.clone(), cid_q.clone()], &opaque_ciphertext);
    let env_a = make_envelope([cid_m1.clone()], &opaque_ciphertext);
    let env_r1 = make_envelope([cid_a.clone(), cid_b1.clone()], &opaque_ciphertext);

    // 1. CompleteCopy: every reachable object present, no stop-set boundaries hit.
    let mut full_map = BTreeMap::new();
    full_map.insert(cid_r1.clone(), env_r1.clone());
    full_map.insert(cid_a.clone(), env_a.clone());
    full_map.insert(cid_b1.clone(), env_b1.clone());
    full_map.insert(cid_p1.clone(), env_p1.clone());
    full_map.insert(cid_q.clone(), env_q.clone());
    full_map.insert(cid_m1.clone(), env_m1.clone());

    let status_full = evaluate_completeness(&cid_r1, None, &full_map).unwrap();
    assert_eq!(status_full, CompletenessStatus::CompleteCopy);
    assert!(status_full.is_complete_copy());
    assert!(status_full.is_complete_for_retention());

    // 2. WholeShard: branch retains R1, B1, P1, Q and stops explicitly at atlas A.
    let mut shard_map = BTreeMap::new();
    shard_map.insert(cid_r1.clone(), env_r1.clone());
    shard_map.insert(cid_b1.clone(), env_b1.clone());
    shard_map.insert(cid_p1.clone(), env_p1.clone());
    shard_map.insert(cid_q.clone(), env_q.clone());

    let stop_at_a = BTreeSet::from([cid_a.clone()]);
    let status_shard = evaluate_completeness(&cid_r1, Some(&stop_at_a), &shard_map).unwrap();
    assert_eq!(
        status_shard,
        CompletenessStatus::WholeShard {
            boundaries: vec![cid_a.clone()],
        }
    );
    assert!(status_shard.is_whole_shard());
    assert!(status_shard.is_complete_for_retention());
    assert_eq!(status_shard.boundaries(), std::slice::from_ref(&cid_a));

    // Unreached stop-set entries do not turn a complete book copy (B1) into a shard.
    let status_book = evaluate_completeness(&cid_b1, Some(&stop_at_a), &shard_map).unwrap();
    assert_eq!(status_book, CompletenessStatus::CompleteCopy);

    // Stopping at the root itself yields a WholeShard bounded at root.
    let stop_at_root = BTreeSet::from([cid_r1.clone()]);
    assert_eq!(
        evaluate_completeness(
            &cid_r1,
            Some(&stop_at_root),
            &BTreeMap::<Cid, ObjectEnvelope>::new()
        )
        .unwrap(),
        CompletenessStatus::WholeShard {
            boundaries: vec![cid_r1.clone()],
        }
    );

    // 3. Incomplete: Q is missing locally (even with stop_set at A).
    let mut incomplete_map = shard_map.clone();
    incomplete_map.remove(&cid_q);
    let status_missing_q =
        evaluate_completeness(&cid_r1, Some(&stop_at_a), &incomplete_map).unwrap();
    assert_eq!(
        status_missing_q,
        CompletenessStatus::Incomplete {
            missing: vec![cid_q.clone()],
        }
    );
    assert!(!status_missing_q.is_complete_for_retention());
    assert_eq!(
        status_missing_q.missing_cids(),
        std::slice::from_ref(&cid_q)
    );

    // Without stop_set, both A and Q are reported missing in canonical sorted order.
    let status_missing_both = evaluate_completeness(&cid_r1, None, &incomplete_map).unwrap();
    let expected_missing = canonicalize_links([cid_a.clone(), cid_q.clone()]);
    assert_eq!(
        status_missing_both,
        CompletenessStatus::Incomplete {
            missing: expected_missing,
        }
    );

    // Missing root itself reports Incomplete { missing: [root] }.
    assert_eq!(
        evaluate_completeness(&cid_r1, None, &BTreeMap::<Cid, ObjectEnvelope>::new()).unwrap(),
        CompletenessStatus::Incomplete {
            missing: vec![cid_r1.clone()],
        }
    );

    // 4. UnknownChildren: unfamiliar envelope version (e.g., envelope-v2) at B1.
    let mut unknown_map: BTreeMap<Cid, Result<ObjectEnvelope, ObjectError>> = BTreeMap::new();
    unknown_map.insert(cid_r1.clone(), Ok(env_r1.clone()));
    unknown_map.insert(
        cid_b1.clone(),
        Err(ObjectError::UnknownEnvelopeVersion {
            version: EnvelopeVersion::from_u8(0x02),
        }),
    );
    // Even if sibling A is absent (without stop-set), UnknownChildren reports that
    // B1's required children cannot be enumerated rather than assuming empty links.
    let status_unknown = evaluate_completeness(&cid_r1, None, &unknown_map).unwrap();
    assert_eq!(
        status_unknown,
        CompletenessStatus::UnknownChildren { at: cid_b1.clone() }
    );
    assert_eq!(status_unknown.unknown_at(), Some(&cid_b1));
    assert!(!status_unknown.is_complete_for_retention());

    // Under FormatPolicy::DurableOnly, Stage 1 draft root CIDs are rejected at Step 1 as
    // unverifiable (ADR 0009).
    let durable_err = evaluate_completeness_with_policy(
        &cid_r1,
        Some(&stop_at_a),
        &shard_map,
        &ObjectBounds::DRAFT_DEFAULT,
        FormatPolicy::DurableOnly,
    )
    .unwrap_err();
    assert_eq!(
        durable_err,
        CompletenessError {
            at: cid_r1.clone(),
            error: ObjectError::UnsupportedCidVersion {
                version: CidVersion::DRAFT_V1,
            },
        }
    );
}

#[test]
fn link_graph_completeness_handles_diamonds_cycles_and_hard_rejections() {
    // Shared child diamond: R -> [B1, B2], both B1 and B2 -> [Q, A(stop)].
    let cid_q = Cid::from_draft_sha256(b"shared-Q");
    let cid_a = Cid::from_draft_sha256(b"shared-A-boundary");
    let cid_b1 = Cid::from_draft_sha256(b"diamond-B1");
    let cid_b2 = Cid::from_draft_sha256(b"diamond-B2");
    let cid_r = Cid::from_draft_sha256(b"diamond-R");

    let mut envelopes = BTreeMap::new();
    envelopes.insert(
        cid_r.clone(),
        make_envelope([cid_b1.clone(), cid_b2.clone()], b"r"),
    );
    envelopes.insert(
        cid_b1.clone(),
        make_envelope([cid_q.clone(), cid_a.clone()], b"b1"),
    );
    envelopes.insert(
        cid_b2.clone(),
        make_envelope([cid_q.clone(), cid_a.clone()], b"b2"),
    );
    envelopes.insert(cid_q.clone(), make_envelope([], b"q"));

    let lookup_calls = AtomicUsize::new(0);
    let counting_lookup = FnEnvelopeLookup(|cid: &Cid| {
        lookup_calls.fetch_add(1, Ordering::Relaxed);
        Ok(envelopes.get(cid).cloned())
    });

    let stop_set = BTreeSet::from([cid_a.clone()]);
    let report = inspect_link_graph(&cid_r, Some(&stop_set), &counting_lookup).unwrap();
    assert_eq!(
        report.status,
        CompletenessStatus::WholeShard {
            boundaries: vec![cid_a.clone()],
        }
    );
    // Shared child Q is looked up exactly once, and boundary A is never looked up.
    assert_eq!(lookup_calls.load(Ordering::Relaxed), 4);
    assert_eq!(
        report.reachable_present,
        BTreeSet::from([cid_r.clone(), cid_b1.clone(), cid_b2.clone(), cid_q.clone()])
    );
    assert_eq!(report.boundaries, BTreeSet::from([cid_a.clone()]));
    assert!(report.missing.is_empty());
    assert!(report.unknown_children.is_empty());

    // Synthetic cycle in a mock lookup terminates safely without infinite recursion.
    let cid_x = Cid::from_draft_sha256(b"cycle-X");
    let cid_y = Cid::from_draft_sha256(b"cycle-Y");
    let mut cyclic = BTreeMap::new();
    cyclic.insert(cid_x.clone(), make_envelope([cid_y.clone()], b"x"));
    cyclic.insert(cid_y.clone(), make_envelope([cid_x.clone()], b"y"));
    assert_eq!(
        evaluate_completeness(&cid_x, None, &cyclic).unwrap(),
        CompletenessStatus::CompleteCopy
    );

    // Malformed / non-canonical / unverifiable / oversized objects return Err(CompletenessError).
    let mut malformed: BTreeMap<Cid, Result<ObjectEnvelope, ObjectError>> = BTreeMap::new();
    malformed.insert(cid_r.clone(), Ok(envelopes[&cid_r].clone()));
    malformed.insert(
        cid_b1.clone(),
        Err(ObjectError::UnsortedOrDuplicateLinks {
            index: 1,
            kind: LinkOrderViolation::Unsorted,
        }),
    );
    let err = evaluate_completeness(&cid_r, Some(&stop_set), &malformed).unwrap_err();
    assert_eq!(
        err,
        CompletenessError {
            at: cid_b1.clone(),
            error: ObjectError::UnsortedOrDuplicateLinks {
                index: 1,
                kind: LinkOrderViolation::Unsorted,
            },
        }
    );
    let store_err: LocalStoreError = err.into();
    assert!(store_err.is_corrupt_local_data());

    // Tight ObjectBounds enforces max_links during completeness evaluation.
    let tight_bounds = ObjectBounds {
        max_links: 1,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    let bounds_err = evaluate_completeness_with_policy(
        &cid_r,
        Some(&stop_set),
        &envelopes,
        &tight_bounds,
        FormatPolicy::AllowDraft,
    )
    .unwrap_err();
    assert_eq!(bounds_err.at, cid_r);
    assert!(matches!(
        bounds_err.error,
        ObjectError::BoundsExceeded { .. }
    ));

    // Verify &T blanket EnvelopeLookup works cleanly.
    let ref_lookup: &BTreeMap<Cid, ObjectEnvelope> = &envelopes;
    assert_eq!(
        evaluate_completeness(&cid_q, None, &ref_lookup).unwrap(),
        CompletenessStatus::CompleteCopy
    );

    // Stopping at an unfamiliar-envelope boundary does not fail an older host's shard.
    let mut mixed: BTreeMap<Cid, Result<ObjectEnvelope, ObjectError>> = BTreeMap::new();
    mixed.insert(cid_r.clone(), Ok(envelopes[&cid_r].clone()));
    mixed.insert(cid_b1.clone(), Ok(envelopes[&cid_b1].clone()));
    mixed.insert(cid_q.clone(), Ok(envelopes[&cid_q].clone()));
    mixed.insert(
        cid_b2.clone(),
        Err(ObjectError::UnknownEnvelopeVersion {
            version: EnvelopeVersion::from_u8(0x02),
        }),
    );
    let stop_at_a_and_b2 = BTreeSet::from([cid_a.clone(), cid_b2.clone()]);
    assert_eq!(
        evaluate_completeness(&cid_r, Some(&stop_at_a_and_b2), &mixed).unwrap(),
        CompletenessStatus::WholeShard {
            boundaries: canonicalize_links([cid_a.clone(), cid_b2.clone()]),
        }
    );

    // Hard integrity/malformed errors take precedence over sibling UnknownChildren.
    let mut unknown_and_corrupt: BTreeMap<Cid, Result<ObjectEnvelope, ObjectError>> =
        BTreeMap::new();
    unknown_and_corrupt.insert(cid_r.clone(), Ok(envelopes[&cid_r].clone()));
    unknown_and_corrupt.insert(
        cid_b1.clone(),
        Err(ObjectError::UnknownEnvelopeVersion {
            version: EnvelopeVersion::from_u8(0x02),
        }),
    );
    unknown_and_corrupt.insert(
        cid_b2.clone(),
        Err(ObjectError::CidMismatch {
            expected: cid_b2.clone(),
            actual: cid_q.clone(),
        }),
    );
    let hard_err = evaluate_completeness(&cid_r, None, &unknown_and_corrupt).unwrap_err();
    assert_eq!(hard_err.at, cid_b2);
    assert!(matches!(hard_err.error, ObjectError::CidMismatch { .. }));
}

#[test]
fn link_graph_completeness_skips_unverifiable_children_and_traverses_siblings() {
    let cid_h1_root = Cid::from_draft_sha256(b"mixed-root");
    let cid_h1_sibling = Cid::from_draft_sha256(b"supported-sibling");
    let cid_h1_leaf = Cid::from_draft_sha256(b"supported-sibling-leaf");
    let cid_h1_absent = Cid::from_draft_sha256(b"absent-sibling");
    let cid_bogus_grandchild = Cid::from_draft_sha256(b"must-not-be-visited");

    // Real unfamiliar child CIDs: one unsupported hash algorithm (H2) and one unsupported CID version (v2).
    let cid_h2_child = Cid::from_parts(
        CidVersion::DRAFT_V1,
        HashAlgorithm::from_u8(0x02),
        &[0xA2; 48],
    )
    .unwrap();
    let cid_v2_child = Cid::from_parts(
        CidVersion::from_u8(0x02),
        HashAlgorithm::SHA256,
        &[0xB2; 32],
    )
    .unwrap();

    // Even if a caller's map contains entries under unfamiliar CIDs, traversal must not accept
    // them as verified or follow their links (ADR 0009).
    let mut mixed_map = BTreeMap::new();
    mixed_map.insert(
        cid_h1_root.clone(),
        make_envelope(
            [
                cid_h1_sibling.clone(),
                cid_h2_child.clone(),
                cid_v2_child.clone(),
            ],
            b"root",
        ),
    );
    mixed_map.insert(
        cid_h1_sibling.clone(),
        make_envelope([cid_h1_leaf.clone()], b"sibling"),
    );
    mixed_map.insert(cid_h1_leaf.clone(), make_envelope([], b"leaf"));
    mixed_map.insert(
        cid_h2_child.clone(),
        make_envelope([cid_bogus_grandchild.clone()], b"unverifiable-h2"),
    );
    mixed_map.insert(cid_v2_child.clone(), make_envelope([], b"unverifiable-v2"));

    let report = inspect_link_graph(&cid_h1_root, None, &mixed_map).unwrap();
    assert_eq!(
        report.status,
        CompletenessStatus::Incomplete {
            missing: canonicalize_links([cid_h2_child.clone(), cid_v2_child.clone()]),
        }
    );
    assert_eq!(
        report.reachable_present,
        BTreeSet::from([
            cid_h1_root.clone(),
            cid_h1_sibling.clone(),
            cid_h1_leaf.clone(),
        ])
    );
    assert_eq!(
        report.unverifiable,
        BTreeSet::from([cid_h2_child.clone(), cid_v2_child.clone()])
    );
    assert!(report.missing.is_empty());
    assert!(report.boundaries.is_empty());
    assert!(report.unknown_children.is_empty());

    // When an absent supported sibling is also present, missing and unverifiable remain distinct
    // in LinkGraphReport and combine canonically in CompletenessStatus::Incomplete.
    let mut with_absent = mixed_map.clone();
    with_absent.insert(
        cid_h1_root.clone(),
        make_envelope(
            [
                cid_h1_sibling.clone(),
                cid_h1_absent.clone(),
                cid_h2_child.clone(),
                cid_v2_child.clone(),
            ],
            b"root-with-absent",
        ),
    );
    let report_with_absent = inspect_link_graph(&cid_h1_root, None, &with_absent).unwrap();
    assert_eq!(
        report_with_absent.missing,
        BTreeSet::from([cid_h1_absent.clone()])
    );
    assert_eq!(
        report_with_absent.unverifiable,
        BTreeSet::from([cid_h2_child.clone(), cid_v2_child.clone()])
    );
    assert_eq!(
        report_with_absent.status,
        CompletenessStatus::Incomplete {
            missing: canonicalize_links([
                cid_h1_absent.clone(),
                cid_h2_child.clone(),
                cid_v2_child.clone(),
            ]),
        }
    );

    // Explicit shard boundaries at unfamiliar child CIDs allow an older host to retain a WholeShard.
    let stop_at_unfamiliar = BTreeSet::from([cid_h2_child.clone(), cid_v2_child.clone()]);
    let shard_report =
        inspect_link_graph(&cid_h1_root, Some(&stop_at_unfamiliar), &mixed_map).unwrap();
    assert_eq!(
        shard_report.status,
        CompletenessStatus::WholeShard {
            boundaries: canonicalize_links([cid_h2_child.clone(), cid_v2_child.clone()]),
        }
    );
    assert!(shard_report.unverifiable.is_empty());
    assert_eq!(
        shard_report.reachable_present,
        BTreeSet::from([
            cid_h1_root.clone(),
            cid_h1_sibling.clone(),
            cid_h1_leaf.clone(),
        ])
    );

    // Lookup returning UnsupportedHashAlgorithm / UnsupportedCidVersion for a child skips it
    // instead of aborting traversal, while still traversing siblings.
    let cid_err_h2 = Cid::from_draft_sha256(b"lookup-err-h2");
    let cid_err_v2 = Cid::from_draft_sha256(b"lookup-err-v2");
    let mut lookup_errors: BTreeMap<Cid, Result<ObjectEnvelope, ObjectError>> = BTreeMap::new();
    lookup_errors.insert(
        cid_h1_root.clone(),
        Ok(make_envelope(
            [
                cid_h1_sibling.clone(),
                cid_err_h2.clone(),
                cid_err_v2.clone(),
            ],
            b"root",
        )),
    );
    lookup_errors.insert(
        cid_h1_sibling.clone(),
        Ok(make_envelope([cid_h1_leaf.clone()], b"sibling")),
    );
    lookup_errors.insert(cid_h1_leaf.clone(), Ok(make_envelope([], b"leaf")));
    lookup_errors.insert(
        cid_err_h2.clone(),
        Err(ObjectError::UnsupportedHashAlgorithm {
            algorithm: HashAlgorithm::from_u8(0x02),
        }),
    );
    lookup_errors.insert(
        cid_err_v2.clone(),
        Err(ObjectError::UnsupportedCidVersion {
            version: CidVersion::from_u8(0x02),
        }),
    );

    let err_report = inspect_link_graph(&cid_h1_root, None, &lookup_errors).unwrap();
    assert_eq!(
        err_report.status,
        CompletenessStatus::Incomplete {
            missing: canonicalize_links([cid_err_h2.clone(), cid_err_v2.clone()]),
        }
    );
    assert_eq!(
        err_report.unverifiable,
        BTreeSet::from([cid_err_h2, cid_err_v2])
    );
    assert!(err_report.reachable_present.contains(&cid_h1_sibling));
    assert!(err_report.reachable_present.contains(&cid_h1_leaf));

    // Unverifiable root itself (outside stop_set) is rejected as unverifiable (ADR 0009),
    // whereas stopping at the root yields WholeShard.
    let h2_root_err = evaluate_completeness(&cid_h2_child, None, &mixed_map).unwrap_err();
    assert_eq!(
        h2_root_err,
        CompletenessError {
            at: cid_h2_child.clone(),
            error: ObjectError::UnsupportedHashAlgorithm {
                algorithm: HashAlgorithm::from_u8(0x02),
            },
        }
    );
    let v2_root_err = evaluate_completeness(&cid_v2_child, None, &mixed_map).unwrap_err();
    assert_eq!(
        v2_root_err,
        CompletenessError {
            at: cid_v2_child.clone(),
            error: ObjectError::UnsupportedCidVersion {
                version: CidVersion::from_u8(0x02),
            },
        }
    );
    assert_eq!(
        evaluate_completeness(
            &cid_h2_child,
            Some(&BTreeSet::from([cid_h2_child.clone()])),
            &mixed_map
        )
        .unwrap(),
        CompletenessStatus::WholeShard {
            boundaries: vec![cid_h2_child],
        }
    );
}
