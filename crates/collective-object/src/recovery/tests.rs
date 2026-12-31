use super::*;
use crate::{BuiltShard, ManifestEntry, ShardError, ShardFormat, build_shard};

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const DURABLE: FormatPolicy = FormatPolicy::DurableOnly;

fn objects(count: u8) -> BTreeMap<Cid, Vec<u8>> {
    (0..count)
        .map(|i| {
            let mut raw = vec![0x81, 0, 0x81, 0x82, 0, 0];
            raw.extend(core::iter::repeat_n(i, 117 + usize::from(i)));
            let cid = if i % 2 == 0 {
                Cid::from_draft_sha256(&raw)
            } else {
                Cid::from_draft_sha512(&raw)
            };
            (cid, raw)
        })
        .collect()
}

fn shard(entries: impl IntoIterator<Item = ManifestEntry>) -> BuiltShard {
    let entries: Vec<_> = entries.into_iter().collect();
    let roots: Vec<_> = entries.iter().map(|e| e.object_cid().clone()).collect();
    build_shard(
        ShardFormat::DRAFT_V1,
        entries,
        roots,
        [],
        &ShardBounds::DRAFT_DEFAULT,
        DRAFT,
    )
    .unwrap()
}

fn build(objects: &BTreeMap<Cid, Vec<u8>>) -> BuiltShard {
    shard(
        objects
            .iter()
            .rev()
            .map(|(cid, raw)| ManifestEntry::from_raw_slice(cid.clone(), raw).unwrap()),
    )
}

fn inventory(shard: &BuiltShard) -> RecoveryInventory {
    RecoveryInventory::verify(
        shard.shard_id(),
        shard.descriptor_bytes(),
        shard.manifest().pages(),
        DRAFT,
    )
    .unwrap()
}

#[test]
fn canonical_across_page_boundaries_and_independent_of_redundancy() {
    let objects = objects(35);
    let original = build(&objects);
    let input = inventory(&original);
    let encode = |k, m| {
        input
            .encode(k, m, |cid| objects.get(cid).map(Vec::as_slice), DRAFT)
            .unwrap()
    };
    let encoded = encode(3, 2);
    assert_eq!(encoded, encode(3, 2));
    let more_parity = encode(3, 4);
    assert!(encoded.fragments().eq(more_parity.fragments().take(5)));
    for other in [more_parity, encode(4, 2)] {
        assert_eq!(other.record().shard_id(), original.shard_id());
        assert_ne!(other.record_cid(), encoded.record_cid());
    }
    let record =
        verify_and_decode_recovery_record(encoded.record_cid(), encoded.record_bytes(), DRAFT)
            .unwrap();
    assert_eq!(&record, encoded.record());
    assert_eq!(record.shard_id(), original.shard_id());
    let mut expected = Vec::new();
    for raw in objects.values() {
        crate::encode_uvarint(raw.len() as u64, &mut expected);
        expected.extend_from_slice(raw);
    }
    expected.resize(record.symbol_len() * record.k(), 0);
    for (index, raw) in encoded.fragments().take(record.k()).enumerate() {
        let direct = record.read_source_symbol(index, raw, DRAFT).unwrap();
        assert!(core::ptr::eq(direct, raw));
        assert_eq!(
            direct,
            expected
                .chunks_exact(record.symbol_len())
                .nth(index)
                .unwrap()
        );
    }
    let parity = encoded.fragments().nth(3).unwrap();
    assert_eq!(
        record.read_source_symbol(3, parity, DRAFT),
        Err(RecoveryError::InvalidFragmentIndex(3))
    );
}

#[test]
fn every_k_subset_including_parity_only_recovers_the_exact_objects() {
    let objects = objects(4);
    let input = inventory(&build(&objects));
    for (k, m) in [(1, 3), (2, 3), (3, 2), (4, 4), (5, 3)] {
        let encoded = input
            .encode(k, m, |cid| objects.get(cid).map(Vec::as_slice), DRAFT)
            .unwrap();
        for mask in 0u32..1 << (k + m) {
            if mask.count_ones() as usize != k {
                continue;
            }
            let received: Vec<_> = encoded
                .fragments()
                .enumerate()
                .rev()
                .filter(|(i, _)| mask & (1 << i) != 0)
                .collect();
            assert_eq!(
                input
                    .reconstruct(encoded.record(), &received, DRAFT)
                    .unwrap(),
                objects,
                "{k}+{m}, mask {mask:#b}"
            );
        }
    }
}

#[test]
fn reject_bad_indices_short_sets_and_corrupt_surplus_fragments() {
    let objects = objects(2);
    let input = inventory(&build(&objects));
    let encoded = input
        .encode(2, 2, |cid| objects.get(cid).map(Vec::as_slice), DRAFT)
        .unwrap();
    let symbols: Vec<_> = encoded.fragments().enumerate().collect();
    let recover =
        |received: &[(usize, &[u8])]| input.reconstruct(encoded.record(), received, DRAFT);
    assert_eq!(
        recover(&symbols[..1]),
        Err(RecoveryError::InsufficientFragments {
            required: 2,
            actual: 1
        })
    );
    assert_eq!(
        recover(&[symbols[1], symbols[1]]),
        Err(RecoveryError::DuplicateFragment(1))
    );
    assert_eq!(
        recover(&[(usize::MAX, &[])]),
        Err(RecoveryError::InvalidFragmentIndex(usize::MAX))
    );
    assert_eq!(recover(&symbols).unwrap(), objects);

    let mut corrupt = symbols[3].1.to_vec();
    corrupt[0] ^= 1;
    let err = recover(&[symbols[0], symbols[1], (3, &corrupt)]).unwrap_err();
    assert!(matches!(
        err,
        RecoveryError::Wire(ObjectError::CidMismatch { .. })
    ));
    assert_eq!(err.fault_attribution(), RecoveryFaultAttribution::Peer);
    assert!(matches!(
        encoded.record().read_source_symbol(0, &[], DRAFT),
        Err(RecoveryError::Wire(ObjectError::CidMismatch { .. }))
    ));
}

#[test]
fn recovery_requires_the_exact_shard_and_complete_verified_inputs() {
    let objects = objects(2);
    let original = build(&objects);
    let input = inventory(&original);
    let missing = BTreeMap::<Cid, Vec<u8>>::new();
    assert!(matches!(
        RecoveryInventory::verify(
            original.shard_id(),
            original.descriptor_bytes(),
            &missing,
            DRAFT
        ),
        Err(RecoveryError::MissingPages(_))
    ));
    assert!(matches!(
        RecoveryInventory::verify(original.shard_id(), b"not a descriptor", &missing, DRAFT),
        Err(RecoveryError::Shard(ShardError::IntegrityMismatch { .. }))
    ));
    assert!(matches!(
        input.encode(2, 1, |_| None, DRAFT),
        Err(RecoveryError::MissingObject(_))
    ));
    assert!(matches!(
        input.encode(2, 1, |_| Some(b"wrong"), DRAFT),
        Err(RecoveryError::Shard(ShardError::IntegrityMismatch { .. }))
    ));
    let encoded = input
        .encode(2, 1, |cid| objects.get(cid).map(Vec::as_slice), DRAFT)
        .unwrap();
    let other = inventory(&build(&BTreeMap::from([(
        Cid::from_draft_sha256(b"x"),
        vec![b'x'],
    )])));
    assert_eq!(
        other.reconstruct(encoded.record(), &[], DRAFT),
        Err(RecoveryError::WrongShard)
    );
}

#[test]
fn a_missing_source_must_also_match_its_commitment() {
    let objects = objects(1);
    let input = inventory(&build(&objects));
    let encoded = input
        .encode(2, 2, |cid| objects.get(cid).map(Vec::as_slice), DRAFT)
        .unwrap();
    let mut inconsistent = encoded.record().clone();
    inconsistent.fragment_cids[0] = Cid::from_draft_sha256(b"other source");
    let received: Vec<_> = encoded.fragments().enumerate().skip(1).collect();
    let err = input
        .reconstruct(&inconsistent, &received, DRAFT)
        .unwrap_err();
    assert_eq!(err, RecoveryError::InconsistentSource(0));
    assert_eq!(err.fault_attribution(), RecoveryFaultAttribution::Publisher);
}

#[test]
fn bounds_precede_object_lookups_and_record_parsing() {
    let big =
        shard((0..3).map(|i| ManifestEntry::new(Cid::from_draft_sha256(&[i]), 4_194_304).unwrap()));
    let input = inventory(&big);
    for (k, m) in [(0, 1), (1, 0), (255, 1), (usize::MAX, 1)] {
        assert!(matches!(
            input.encode(k, m, |_| unreachable!(), DRAFT),
            Err(RecoveryError::InvalidParameters { .. })
        ));
    }
    assert!(matches!(
        input.encode(10, 6, |_| unreachable!(), DRAFT),
        Err(RecoveryError::BoundsExceeded(_))
    ));
    let err = verify_and_decode_recovery_record(
        &Cid::from_draft_sha256(b""),
        &vec![0; MAX_RECOVERY_RECORD_BYTES + 1],
        DRAFT,
    )
    .unwrap_err();
    assert!(matches!(
        err,
        RecoveryError::Wire(ObjectError::RawObjectTooLarge { .. })
    ));
    assert_eq!(err.fault_attribution(), RecoveryFaultAttribution::Peer);
}

#[test]
fn durable_policy_rejects_even_previously_validated_draft_values() {
    let objects = objects(1);
    let original = build(&objects);
    let input = inventory(&original);
    let encoded = input
        .encode(1, 1, |cid| objects.get(cid).map(Vec::as_slice), DRAFT)
        .unwrap();
    let record = encoded.record();
    let raw = encoded.fragments().next().unwrap();
    for error in [
        RecoveryInventory::verify(
            original.shard_id(),
            original.descriptor_bytes(),
            original.manifest().pages(),
            DURABLE,
        )
        .unwrap_err(),
        input.encode(1, 1, |_| unreachable!(), DURABLE).unwrap_err(),
        encode_recovery_record(record, DURABLE).unwrap_err(),
        verify_and_decode_recovery_record(encoded.record_cid(), encoded.record_bytes(), DURABLE)
            .unwrap_err(),
        record.read_source_symbol(0, raw, DURABLE).unwrap_err(),
        input.reconstruct(record, &[(0, raw)], DURABLE).unwrap_err(),
    ] {
        assert_eq!(error, RecoveryError::DraftNotAllowed);
        assert_eq!(
            error.fault_attribution(),
            RecoveryFaultAttribution::PolicyGap
        );
    }
}
