//! Unit tests for the internal Stage 1 library fixture module (`fixture.rs`)
//! covering canonical wire encoding, ADR 0003/0009/0010 six-step decoding,
//! blind-host boundaries, and end-to-end layering over `collective-host`'s
//! generic Merkle DAG APIs.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use collective_host::{
    DraftAccessGrantResolver, Host, HostCapabilities, HostConfig, HostPeerHandler, PeerClient,
    PublishAccessEnvelope,
};
use collective_object::{
    BoundKind, Cid, CompressionCodec, DRAFT_ACCESS_ENVELOPE_ENTITY_TYPE, DRAFT_AEAD_NONCE_LEN,
    FormatPolicy, LinkOrderViolation, ObjectBounds, ObjectError, ObjectKey, ObjectRef,
    WriteEncryption, canonicalize_links, decode_envelope, encode_envelope, encode_object,
    encode_object_ref_into, encode_uvarint,
};
use collective_runtime::{
    CancellationToken, ChaCha20RngSource, Clock, DeterministicRng, ManualClock, RngSource,
    SpawnError, TaskAbortHandle, TaskGroup, TaskSpawner,
};
use collective_storage::{LocalStore, MemoryLocalStore};
use collective_transport::{LoopbackPeerTransport, PeerId, PeerTransport};

use crate::fixture::{
    Book, BookDraft, Collection, CollectionDraft, CollectionPublishOptions, DRAFT_BOOK_ENTITY_TYPE,
    DRAFT_BOOK_SCHEMA_VERSION_V1, DRAFT_COLLECTION_ENTITY_TYPE, DRAFT_COLLECTION_SCHEMA_VERSION_V1,
    DRAFT_PAGE_ENTITY_TYPE, DRAFT_PAGE_SCHEMA_VERSION_V1, LibraryEntity, LibraryNavError, Page,
    decode_book, decode_book_object, decode_collection, decode_collection_object,
    decode_library_entity, decode_library_entity_object, decode_page, decode_page_object,
    encode_book, encode_book_object, encode_collection, encode_collection_object,
    encode_library_entity_object, encode_page, publish_collection,
    read_page_via_envelope_with_cancel, read_page_with_cancel,
};

fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("future unexpectedly returned Poll::Pending"),
    }
}

fn next_key_and_nonce(rng: &mut impl DeterministicRng) -> (ObjectKey, [u8; DRAFT_AEAD_NONCE_LEN]) {
    let mut key_bytes = [0u8; 32];
    let mut nonce = [0u8; DRAFT_AEAD_NONCE_LEN];
    rng.fill_bytes(&mut key_bytes);
    rng.fill_bytes(&mut nonce);
    (ObjectKey::from_array(key_bytes), nonce)
}

struct NoopSpawner;

impl TaskSpawner for NoopSpawner {
    fn spawn_boxed(
        &self,
        _future: collective_runtime::BoxFuture<'static, ()>,
    ) -> Result<Box<dyn TaskAbortHandle>, SpawnError> {
        Err(SpawnError::Closed)
    }
}

#[test]
fn public_library_dag_round_trip_dedup_links_and_non_required_mentions() {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;

    let p1 = Page::from_text("1890");
    let q = Page::from_text("page 8 text — naïve café 日本語");
    let empty_page = Page::new(Vec::new());

    let p1_obj = p1
        .encode_object(
            CompressionCodec::NONE,
            WriteEncryption::None,
            &bounds,
            policy,
        )
        .unwrap();
    let q_obj = q
        .encode_object(
            CompressionCodec::DRAFT_V1,
            WriteEncryption::None,
            &bounds,
            policy,
        )
        .unwrap();
    let empty_obj = empty_page
        .encode_draft_object(WriteEncryption::None)
        .unwrap();

    // Leaf pages have zero visible links.
    let (decoded_p1, parsed_p1) =
        decode_page_object(&p1_obj.public_ref(), p1_obj.raw_bytes(), &bounds, policy).unwrap();
    assert!(decoded_p1.links().is_empty());
    assert_eq!(parsed_p1, p1);
    assert_eq!(parsed_p1.as_utf8().unwrap(), "1890");

    let (decoded_q, parsed_q) =
        decode_page_object(&q_obj.public_ref(), q_obj.raw_bytes(), &bounds, policy).unwrap();
    assert_eq!(
        decoded_q.codec_header().compression(),
        CompressionCodec::DRAFT_V1
    );
    assert_eq!(parsed_q, q);

    let (_, parsed_empty) = decode_page_object(
        &empty_obj.public_ref(),
        empty_obj.raw_bytes(),
        &bounds,
        policy,
    )
    .unwrap();
    assert!(parsed_empty.content().is_empty());

    // Separate atlas book A (referenced as a non-required mention from B1).
    let atlas = Book::new("Town Atlas", BTreeMap::new());
    let atlas_obj = atlas.encode_draft_object(WriteEncryption::None).unwrap();

    // Book B1 shares P1 across two page numbers (7 and 9) and mentions Atlas A.
    let mut b1_pages = BTreeMap::new();
    b1_pages.insert(7, p1_obj.public_ref());
    b1_pages.insert(8, q_obj.public_ref());
    b1_pages.insert(9, p1_obj.public_ref());
    let b1 = Book::new("Town History", b1_pages).with_mention(atlas_obj.cid().clone());
    let b1_obj = b1.encode_draft_object(WriteEncryption::None).unwrap();

    // Visible links on B1 must contain deduplicated sorted [P1, Q] and MUST NOT
    // include non-required mention atlas_obj.cid().
    let expected_b1_links = canonicalize_links([p1_obj.cid().clone(), q_obj.cid().clone()]);
    let (decoded_b1, parsed_b1) =
        decode_book_object(&b1_obj.public_ref(), b1_obj.raw_bytes(), &bounds, policy).unwrap();
    assert_eq!(decoded_b1.links(), expected_b1_links.as_slice());
    assert!(!decoded_b1.links().contains(atlas_obj.cid()));
    assert_eq!(parsed_b1, b1);
    assert_eq!(parsed_b1.mentions(), &[atlas_obj.cid().clone()]);

    // Collection R1 catalogs both books in canonical UTF-8 title order.
    let r1 = Collection::empty()
        .with_book("Town History", b1_obj.public_ref())
        .with_book("Town Atlas", atlas_obj.public_ref());
    let r1_obj = r1.encode_draft_object(WriteEncryption::None).unwrap();
    let expected_r1_links = canonicalize_links([atlas_obj.cid().clone(), b1_obj.cid().clone()]);

    let (decoded_r1, parsed_r1) =
        decode_collection_object(&r1_obj.public_ref(), r1_obj.raw_bytes(), &bounds, policy)
            .unwrap();
    assert_eq!(decoded_r1.links(), expected_r1_links.as_slice());
    assert_eq!(parsed_r1, r1);

    // Generic LibraryEntity dispatch decodes all three entity variants identically.
    let (_, entity_p1) =
        decode_library_entity_object(&p1_obj.public_ref(), p1_obj.raw_bytes(), &bounds, policy)
            .unwrap();
    assert_eq!(entity_p1, LibraryEntity::Page(p1));
    let (_, entity_b1) =
        decode_library_entity_object(&b1_obj.public_ref(), b1_obj.raw_bytes(), &bounds, policy)
            .unwrap();
    assert_eq!(entity_b1, LibraryEntity::Book(b1));
    let (_, entity_r1) =
        decode_library_entity_object(&r1_obj.public_ref(), r1_obj.raw_bytes(), &bounds, policy)
            .unwrap();
    assert_eq!(entity_r1, LibraryEntity::Collection(r1));
}

#[test]
fn keyed_encrypted_entities_round_trip_redaction_and_ad_binding() {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;
    let rng_source = ChaCha20RngSource::new(0xC011_EC71_0001);
    let mut rng = rng_source.crypto_stream("fixture-entity-keys");

    let (k_p1, n_p1) = next_key_and_nonce(&mut rng);
    let (k_b1, n_b1) = next_key_and_nonce(&mut rng);
    let (k_r1, n_r1) = next_key_and_nonce(&mut rng);
    let (wrong_key, _) = next_key_and_nonce(&mut rng);

    let p1 = Page::from_text("private page 7: 1890");
    let p1_obj = p1
        .encode_draft_object(WriteEncryption::DraftAeadV1 {
            key: &k_p1,
            nonce: n_p1,
        })
        .unwrap();
    let p1_ref = ObjectRef::keyed(p1_obj.cid().clone(), k_p1.clone());

    let public_q = Page::from_text("public appendix");
    let q_obj = public_q.encode_draft_object(WriteEncryption::None).unwrap();
    let q_ref = q_obj.public_ref();

    let restricted_atlas_mention = Cid::from_draft_sha256(b"restricted-atlas-cid");
    let b1 = Book::new("Private Town History", BTreeMap::new())
        .with_page(7, p1_ref.clone())
        .with_page(8, q_ref)
        .with_mention(restricted_atlas_mention.clone());
    let b1_obj = b1
        .encode_draft_object(WriteEncryption::DraftAeadV1 {
            key: &k_b1,
            nonce: n_b1,
        })
        .unwrap();
    let b1_ref = ObjectRef::keyed(b1_obj.cid().clone(), k_b1.clone());

    let r1 = Collection::empty().with_book("Private Town History", b1_ref.clone());
    let r1_obj = r1
        .encode_draft_object(WriteEncryption::DraftAeadV1 {
            key: &k_r1,
            nonce: n_r1,
        })
        .unwrap();
    let r1_ref = ObjectRef::keyed(r1_obj.cid().clone(), k_r1.clone());

    let key_hex: String = k_p1.as_bytes().iter().map(|b| format!("{b:02x}")).collect();
    let book_debug = format!("{b1:?}");
    let coll_debug = format!("{r1:?}");
    assert!(book_debug.contains("[REDACTED]"));
    assert!(coll_debug.contains("[REDACTED]"));
    assert!(!book_debug.contains(&key_hex));
    assert!(!coll_debug.contains(&key_hex));

    let (_, decoded_r1) =
        decode_collection_object(&r1_ref, r1_obj.raw_bytes(), &bounds, policy).unwrap();
    assert_eq!(decoded_r1, r1);
    let (_, decoded_b1) = decode_book_object(&b1_ref, b1_obj.raw_bytes(), &bounds, policy).unwrap();
    assert_eq!(decoded_b1, b1);
    assert_eq!(decoded_b1.mentions(), &[restricted_atlas_mention]);
    let (_, decoded_p1) = decode_page_object(&p1_ref, p1_obj.raw_bytes(), &bounds, policy).unwrap();
    assert_eq!(decoded_p1, p1);

    let wrong_ref = ObjectRef::keyed(b1_obj.cid().clone(), wrong_key);
    assert_eq!(
        decode_book_object(&wrong_ref, b1_obj.raw_bytes(), &bounds, policy),
        Err(ObjectError::DecryptionFailed)
    );

    let orig_env = decode_envelope(b1_obj.raw_bytes(), &bounds, policy).unwrap();
    let extra_cid = Cid::from_draft_sha256(b"injected-link");
    let tampered_links = canonicalize_links(
        orig_env
            .links()
            .iter()
            .cloned()
            .chain(std::iter::once(extra_cid)),
    );
    let tampered_env = collective_object::ObjectEnvelope::new(
        orig_env.version(),
        tampered_links,
        orig_env.payload_section().to_vec(),
    )
    .unwrap();
    let tampered_raw = encode_envelope(&tampered_env);
    let tampered_cid = Cid::from_draft_sha256(&tampered_raw);
    let tampered_ref = ObjectRef::keyed(tampered_cid, k_b1);
    assert_eq!(
        decode_book_object(&tampered_ref, &tampered_raw, &bounds, policy),
        Err(ObjectError::DecryptionFailed)
    );
}

#[test]
fn downgrade_and_missing_permission_rejected_per_adr0010() {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;
    let key = ObjectKey::from_array([0x7A; 32]);
    let nonce = [0x99; DRAFT_AEAD_NONCE_LEN];

    let page = Page::from_text("plaintext-page");
    let book = Book::new("Plaintext Book", BTreeMap::new());
    let collection = Collection::empty();

    let plain_page = page.encode_draft_object(WriteEncryption::None).unwrap();
    let plain_book = book.encode_draft_object(WriteEncryption::None).unwrap();
    let plain_coll = collection
        .encode_draft_object(WriteEncryption::None)
        .unwrap();

    assert_eq!(
        decode_page_object(
            &ObjectRef::keyed(plain_page.cid().clone(), key.clone()),
            plain_page.raw_bytes(),
            &bounds,
            policy,
        ),
        Err(ObjectError::ReferenceCodecMismatch)
    );
    assert_eq!(
        decode_book_object(
            &ObjectRef::keyed(plain_book.cid().clone(), key.clone()),
            plain_book.raw_bytes(),
            &bounds,
            policy,
        ),
        Err(ObjectError::ReferenceCodecMismatch)
    );
    assert_eq!(
        decode_collection_object(
            &ObjectRef::keyed(plain_coll.cid().clone(), key.clone()),
            plain_coll.raw_bytes(),
            &bounds,
            policy,
        ),
        Err(ObjectError::ReferenceCodecMismatch)
    );

    let enc_page = page
        .encode_draft_object(WriteEncryption::DraftAeadV1 { key: &key, nonce })
        .unwrap();
    let enc_book = book
        .encode_draft_object(WriteEncryption::DraftAeadV1 { key: &key, nonce })
        .unwrap();
    let enc_coll = collection
        .encode_draft_object(WriteEncryption::DraftAeadV1 { key: &key, nonce })
        .unwrap();

    assert_eq!(
        decode_page_object(
            &enc_page.public_ref(),
            enc_page.raw_bytes(),
            &bounds,
            policy
        ),
        Err(ObjectError::MissingPermission)
    );
    assert_eq!(
        decode_book_object(
            &enc_book.public_ref(),
            enc_book.raw_bytes(),
            &bounds,
            policy
        ),
        Err(ObjectError::MissingPermission)
    );
    assert_eq!(
        decode_collection_object(
            &enc_coll.public_ref(),
            enc_coll.raw_bytes(),
            &bounds,
            policy
        ),
        Err(ObjectError::MissingPermission)
    );
}

#[test]
fn link_omission_extra_link_and_leaked_mention_detected_in_step_6() {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;

    let cid_p1 = Cid::from_draft_sha256(b"p1");
    let cid_q = Cid::from_draft_sha256(b"q");
    let cid_atlas = Cid::from_draft_sha256(b"atlas");

    let book = Book::new("Town History", BTreeMap::new())
        .with_page(1, ObjectRef::public(cid_p1.clone()))
        .with_page(2, ObjectRef::public(cid_q.clone()));
    let omitted_obj = encode_object(
        std::slice::from_ref(&cid_p1),
        &encode_book(&book),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &bounds,
        policy,
    )
    .unwrap();
    assert_eq!(
        decode_book_object(
            &omitted_obj.public_ref(),
            omitted_obj.raw_bytes(),
            &bounds,
            policy
        ),
        Err(ObjectError::LinkMismatch {
            missing: vec![cid_q.clone()],
            extra: vec![],
        })
    );

    let book_with_mention = Book::new("Town History", BTreeMap::new())
        .with_page(1, ObjectRef::public(cid_p1.clone()))
        .with_mention(cid_atlas.clone());
    let leaked_links = canonicalize_links([cid_p1.clone(), cid_atlas.clone()]);
    let leaked_obj = encode_object(
        &leaked_links,
        &encode_book(&book_with_mention),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &bounds,
        policy,
    )
    .unwrap();
    assert_eq!(
        decode_book_object(
            &leaked_obj.public_ref(),
            leaked_obj.raw_bytes(),
            &bounds,
            policy
        ),
        Err(ObjectError::LinkMismatch {
            missing: vec![],
            extra: vec![cid_atlas.clone()],
        })
    );

    let page_extra_obj = encode_object(
        std::slice::from_ref(&cid_q),
        &encode_page(&Page::from_text("leaf")),
        CompressionCodec::NONE,
        WriteEncryption::None,
        &bounds,
        policy,
    )
    .unwrap();
    assert_eq!(
        decode_page_object(
            &page_extra_obj.public_ref(),
            page_extra_obj.raw_bytes(),
            &bounds,
            policy,
        ),
        Err(ObjectError::LinkMismatch {
            missing: vec![],
            extra: vec![cid_q],
        })
    );

    let key = ObjectKey::from_array([0x33; 32]);
    let nonce = [0x44; DRAFT_AEAD_NONCE_LEN];
    let coll = Collection::empty().with_book("History", ObjectRef::public(cid_p1.clone()));
    let coll_mismatch_obj = encode_object(
        std::slice::from_ref(&cid_atlas),
        &encode_collection(&coll),
        CompressionCodec::NONE,
        WriteEncryption::DraftAeadV1 { key: &key, nonce },
        &bounds,
        policy,
    )
    .unwrap();
    let coll_keyed_ref = ObjectRef::keyed(coll_mismatch_obj.cid().clone(), key);
    assert_eq!(
        decode_collection_object(
            &coll_keyed_ref,
            coll_mismatch_obj.raw_bytes(),
            &bounds,
            policy
        ),
        Err(ObjectError::LinkMismatch {
            missing: vec![cid_p1],
            extra: vec![cid_atlas],
        })
    );
}

#[test]
fn entity_wire_canonicality_bounds_and_durable_policy_checks() {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let allow = FormatPolicy::AllowDraft;
    let durable = FormatPolicy::DurableOnly;

    let page_bytes = encode_page(&Page::from_text("hello"));
    let book_bytes = encode_book(&Book::new("Title", BTreeMap::new()));
    let coll_bytes = encode_collection(&Collection::empty());

    assert!(matches!(
        decode_page(&page_bytes, &bounds, durable),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert!(matches!(
        decode_book(&book_bytes, &bounds, durable),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert!(matches!(
        decode_collection(&coll_bytes, &bounds, durable),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    assert!(matches!(
        decode_page(&book_bytes, &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert!(matches!(
        decode_book(&coll_bytes, &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert!(matches!(
        decode_library_entity(&[DRAFT_ACCESS_ENVELOPE_ENTITY_TYPE, 0x81], &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    let mut bad_ver = page_bytes.clone();
    bad_ver[1] = 0x82;
    assert!(matches!(
        decode_page(&bad_ver, &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    for (mut raw, expected) in [
        (page_bytes.clone(), "page"),
        (book_bytes, "book"),
        (coll_bytes, "collection"),
    ] {
        raw.push(0x00);
        let res = decode_library_entity(&raw, &bounds, allow);
        assert!(
            matches!(res, Err(ObjectError::MalformedEncoding { .. })),
            "expected MalformedEncoding for trailing byte on {expected}, got {res:?}"
        );
    }

    let noncanonical_page = [
        DRAFT_PAGE_ENTITY_TYPE,
        DRAFT_PAGE_SCHEMA_VERSION_V1,
        0x80,
        0x00,
    ];
    assert!(matches!(
        decode_page(&noncanonical_page, &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    let cid_a = Cid::from_draft_sha256(b"a");
    let cid_b = Cid::from_draft_sha256(b"b");
    let (cid_lo, cid_hi) = if cid_a < cid_b {
        (cid_a, cid_b)
    } else {
        (cid_b, cid_a)
    };

    let mut unsorted_pages_book = vec![DRAFT_BOOK_ENTITY_TYPE, DRAFT_BOOK_SCHEMA_VERSION_V1];
    encode_uvarint(1, &mut unsorted_pages_book);
    unsorted_pages_book.push(b'T');
    encode_uvarint(2, &mut unsorted_pages_book);
    encode_uvarint(5, &mut unsorted_pages_book);
    encode_object_ref_into(&ObjectRef::public(cid_lo.clone()), &mut unsorted_pages_book);
    encode_uvarint(5, &mut unsorted_pages_book);
    encode_object_ref_into(&ObjectRef::public(cid_hi.clone()), &mut unsorted_pages_book);
    encode_uvarint(0, &mut unsorted_pages_book);
    assert!(matches!(
        decode_book(&unsorted_pages_book, &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    let mut unsorted_mentions_book = vec![DRAFT_BOOK_ENTITY_TYPE, DRAFT_BOOK_SCHEMA_VERSION_V1];
    encode_uvarint(1, &mut unsorted_mentions_book);
    unsorted_mentions_book.push(b'T');
    encode_uvarint(0, &mut unsorted_mentions_book);
    encode_uvarint(2, &mut unsorted_mentions_book);
    unsorted_mentions_book.extend_from_slice(cid_hi.as_canonical_bytes());
    unsorted_mentions_book.extend_from_slice(cid_lo.as_canonical_bytes());
    assert_eq!(
        decode_book(&unsorted_mentions_book, &bounds, allow),
        Err(ObjectError::UnsortedOrDuplicateLinks {
            index: 1,
            kind: LinkOrderViolation::Unsorted,
        })
    );

    let mut unsorted_coll = vec![
        DRAFT_COLLECTION_ENTITY_TYPE,
        DRAFT_COLLECTION_SCHEMA_VERSION_V1,
    ];
    encode_uvarint(2, &mut unsorted_coll);
    encode_uvarint(1, &mut unsorted_coll);
    unsorted_coll.push(b'b');
    encode_object_ref_into(&ObjectRef::public(cid_lo.clone()), &mut unsorted_coll);
    encode_uvarint(1, &mut unsorted_coll);
    unsorted_coll.push(b'a');
    encode_object_ref_into(&ObjectRef::public(cid_hi.clone()), &mut unsorted_coll);
    assert!(matches!(
        decode_collection(&unsorted_coll, &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    let invalid_utf8_book = [
        DRAFT_BOOK_ENTITY_TYPE,
        DRAFT_BOOK_SCHEMA_VERSION_V1,
        0x01,
        0xFF,
        0x00,
        0x00,
    ];
    assert!(matches!(
        decode_book(&invalid_utf8_book, &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    let mut huge_count_coll = vec![
        DRAFT_COLLECTION_ENTITY_TYPE,
        DRAFT_COLLECTION_SCHEMA_VERSION_V1,
    ];
    encode_uvarint(u64::MAX, &mut huge_count_coll);
    assert!(matches!(
        decode_collection(&huge_count_coll, &bounds, allow),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    let tight_bounds = ObjectBounds {
        max_decompressed_bytes: 4,
        max_links: 1,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    assert_eq!(
        decode_page(&page_bytes, &tight_bounds, allow),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::DecompressedBytes,
            actual: page_bytes.len(),
            limit: 4,
        })
    );

    let two_book_coll = Collection::empty()
        .with_book("A", ObjectRef::public(cid_lo))
        .with_book("B", ObjectRef::public(cid_hi));
    let two_book_bytes = encode_collection(&two_book_coll);
    let tight_links_bounds = ObjectBounds {
        max_links: 1,
        ..ObjectBounds::DRAFT_DEFAULT
    };
    assert_eq!(
        decode_collection(&two_book_bytes, &tight_links_bounds, allow),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::LinkCount,
            actual: 2,
            limit: 1,
        })
    );
}

#[test]
fn end_to_end_encrypted_library_traversal_over_peer_transport_without_host_keys() {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;
    let rng_source = ChaCha20RngSource::new(0x0001_0002_0003);
    let mut rng = rng_source.crypto_stream("e2e-private-library");

    let (k_p1, n_p1) = next_key_and_nonce(&mut rng);
    let (k_b1, n_b1) = next_key_and_nonce(&mut rng);
    let (k_r1, n_r1) = next_key_and_nonce(&mut rng);

    let p1 = Page::from_text("1890");
    let p1_obj = p1
        .encode_draft_object(WriteEncryption::DraftAeadV1 {
            key: &k_p1,
            nonce: n_p1,
        })
        .unwrap();
    let p1_ref = ObjectRef::keyed(p1_obj.cid().clone(), k_p1);

    let b1 = Book::new("Town History", BTreeMap::new()).with_page(7, p1_ref);
    let b1_obj = b1
        .encode_draft_object(WriteEncryption::DraftAeadV1 {
            key: &k_b1,
            nonce: n_b1,
        })
        .unwrap();
    let b1_ref = ObjectRef::keyed(b1_obj.cid().clone(), k_b1);

    let r1 = Collection::empty().with_book("Town History", b1_ref);
    let r1_obj = r1
        .encode_draft_object(WriteEncryption::DraftAeadV1 {
            key: &k_r1,
            nonce: n_r1,
        })
        .unwrap();
    let r1_ref = ObjectRef::keyed(r1_obj.cid().clone(), k_r1);

    let cedar_store = Arc::new(MemoryLocalStore::unlimited());
    for obj in [&p1_obj, &b1_obj, &r1_obj] {
        block_on_ready(cedar_store.put_object(obj.cid(), Arc::from(obj.raw_bytes()))).unwrap();
    }
    block_on_ready(cedar_store.flush()).unwrap();

    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(clock));
    let cedar = PeerId::from_static(b"cedar");
    transport.register_peer(
        cedar.clone(),
        Arc::new(HostPeerHandler::new(Arc::clone(&cedar_store))),
    );

    let pine_store = MemoryLocalStore::unlimited();
    let client = PeerClient::new(Arc::clone(&transport));

    let r1_raw =
        block_on_ready(client.get_object_into_store(&pine_store, &cedar, r1_ref.cid())).unwrap();
    let (_, fetched_r1) = decode_collection_object(&r1_ref, &r1_raw, &bounds, policy).unwrap();
    let fetched_b1_ref = fetched_r1.book("Town History").unwrap();

    let b1_raw =
        block_on_ready(client.get_object_into_store(&pine_store, &cedar, fetched_b1_ref.cid()))
            .unwrap();
    let (_, fetched_b1) = decode_book_object(fetched_b1_ref, &b1_raw, &bounds, policy).unwrap();
    let fetched_p1_ref = fetched_b1.page(7).unwrap();

    let p1_raw =
        block_on_ready(client.get_object_into_store(&pine_store, &cedar, fetched_p1_ref.cid()))
            .unwrap();
    let (_, fetched_p1) = decode_page_object(fetched_p1_ref, &p1_raw, &bounds, policy).unwrap();
    assert_eq!(fetched_p1.as_utf8().unwrap(), "1890");

    block_on_ready(pine_store.flush()).unwrap();
    assert_eq!(pine_store.durable_object_cids().len(), 3);
}

#[test]
fn unencrypted_book_and_collection_reject_keyed_children_preserving_blind_host_boundary() {
    let bounds = ObjectBounds::DRAFT_DEFAULT;
    let policy = FormatPolicy::AllowDraft;
    let rng_source = ChaCha20RngSource::new(0x000A_D010_0001);
    let mut rng = rng_source.crypto_stream("blind-host-boundary");

    let (k_page, n_page) = next_key_and_nonce(&mut rng);
    let (k_book, n_book) = next_key_and_nonce(&mut rng);
    let (k_coll, n_coll) = next_key_and_nonce(&mut rng);

    let public_page = Page::from_text("public appendix")
        .encode_draft_object(WriteEncryption::None)
        .unwrap();
    let private_page = Page::from_text("private page")
        .encode_draft_object(WriteEncryption::DraftAeadV1 {
            key: &k_page,
            nonce: n_page,
        })
        .unwrap();
    let public_page_ref = public_page.public_ref();
    let keyed_page_ref = ObjectRef::keyed(private_page.cid().clone(), k_page);

    let mixed_book = Book::new("Mixed Book", BTreeMap::new())
        .with_page(1, public_page_ref.clone())
        .with_page(2, keyed_page_ref);
    assert!(matches!(
        mixed_book.encode_draft_object(WriteEncryption::None),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert!(matches!(
        encode_book_object(
            &mixed_book,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &bounds,
            policy,
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    let mixed_book_entity = LibraryEntity::Book(mixed_book.clone());
    assert!(matches!(
        encode_library_entity_object(
            &mixed_book_entity,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &bounds,
            policy,
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    let enc_mixed_book = mixed_book
        .encode_draft_object(WriteEncryption::DraftAeadV1 {
            key: &k_book,
            nonce: n_book,
        })
        .unwrap();
    let enc_mixed_book_ref = ObjectRef::keyed(enc_mixed_book.cid().clone(), k_book);
    let (_, decoded_book) = decode_book_object(
        &enc_mixed_book_ref,
        enc_mixed_book.raw_bytes(),
        &bounds,
        policy,
    )
    .unwrap();
    assert_eq!(decoded_book, mixed_book);

    let public_book = Book::new("Public Book", BTreeMap::new())
        .with_page(1, public_page_ref)
        .with_mention(private_page.cid().clone());
    let plain_book = public_book
        .encode_draft_object(WriteEncryption::None)
        .unwrap();

    let mixed_coll = Collection::empty()
        .with_book("Public Book", plain_book.public_ref())
        .with_book("Mixed Book", enc_mixed_book_ref);
    assert!(matches!(
        mixed_coll.encode_draft_object(WriteEncryption::None),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    assert!(matches!(
        encode_collection_object(
            &mixed_coll,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &bounds,
            policy,
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));
    let mixed_coll_entity = LibraryEntity::Collection(mixed_coll.clone());
    assert!(matches!(
        encode_library_entity_object(
            &mixed_coll_entity,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &bounds,
            policy,
        ),
        Err(ObjectError::MalformedEncoding { .. })
    ));

    let enc_mixed_coll = mixed_coll_entity
        .encode_draft_object(WriteEncryption::DraftAeadV1 {
            key: &k_coll,
            nonce: n_coll,
        })
        .unwrap();
    let enc_mixed_coll_ref = ObjectRef::keyed(enc_mixed_coll.cid().clone(), k_coll);
    let (_, decoded_coll) = decode_library_entity_object(
        &enc_mixed_coll_ref,
        enc_mixed_coll.raw_bytes(),
        &bounds,
        policy,
    )
    .unwrap();
    assert_eq!(decoded_coll, LibraryEntity::Collection(mixed_coll));
}

#[test]
fn fixture_publish_and_read_layer_cleanly_over_generic_host_dag_apis() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(
        Arc::clone(&clock) as Arc<dyn Clock>
    ));
    let oak_id = PeerId::from_static(b"oak");
    let pine_id = PeerId::from_static(b"pine");

    let make_host = |peer_id: PeerId, seed: u64, peers: Vec<PeerId>| {
        let store = Arc::new(MemoryLocalStore::unlimited());
        let rng: Arc<dyn RngSource> =
            Arc::new(ChaCha20RngSource::for_host_bytes(seed, peer_id.as_bytes()));
        let tasks = TaskGroup::new(Arc::new(NoopSpawner));
        Host::new(
            HostConfig::new(peer_id).with_known_peers(peers),
            HostCapabilities::new(
                Arc::clone(&clock) as Arc<dyn Clock>,
                rng,
                tasks,
                Arc::clone(&transport) as Arc<dyn PeerTransport>,
                store,
            ),
        )
    };

    let oak = make_host(oak_id.clone(), 7, Vec::new());
    transport.register_peer(oak_id.clone(), oak.peer_handler());
    let pine = make_host(pine_id, 8, vec![oak_id]);

    let draft = CollectionDraft::new().with_book(
        BookDraft::new("Town History")
            .with_page_text(7, "Oak Branch founded in 1890.")
            .with_page_text(8, "Cedar annex opened in 1894."),
    );

    let reader_key = ObjectKey::from_array([0x42; 32]);
    let options = CollectionPublishOptions::keyed_with_envelope(
        PublishAccessEnvelope::for_draft_recipients([reader_key.clone()]),
    )
    .with_page_compression(CompressionCodec::DRAFT_V1);

    let published = block_on_ready(publish_collection(&oak, &draft, &options)).unwrap();
    let env_cid = published.access_envelope.as_ref().unwrap().cid.clone();

    let via_env = block_on_ready(read_page_via_envelope_with_cancel(
        &pine,
        &env_cid,
        &DraftAccessGrantResolver::new(reader_key),
        "Town History",
        7,
        CancellationToken::new(),
    ))
    .unwrap();
    assert_eq!(via_env.bytes(), b"Oak Branch founded in 1890.");
    assert_eq!(via_env.root_cid, *published.root_ref.cid());
    assert_eq!(via_env.book_cid, *published.book_refs["Town History"].cid());
    assert_eq!(
        via_env.page_cid,
        *published.page_refs["Town History"][&7].cid()
    );
    assert_eq!(via_env.telemetry.remote_fetches, 4);

    // Missing book and missing page surface typed LibraryNavError via Callback.
    let no_book = block_on_ready(read_page_with_cancel(
        &pine,
        &published.root_ref,
        "Missing Book",
        1,
        CancellationToken::new(),
    ))
    .unwrap_err();
    assert!(matches!(
        no_book,
        collective_host::DagTraversalError::Callback {
            depth: 0,
            error: LibraryNavError::BookNotInCollection { ref title, .. },
            ..
        } if title == "Missing Book"
    ));

    let no_page = block_on_ready(read_page_with_cancel(
        &pine,
        &published.root_ref,
        "Town History",
        99,
        CancellationToken::new(),
    ))
    .unwrap_err();
    assert!(matches!(
        no_page,
        collective_host::DagTraversalError::Callback {
            depth: 1,
            error: LibraryNavError::PageNotInBook {
                page_number: 99,
                ..
            },
            ..
        }
    ));
}
