use collective_fs::draft::file::File;
use collective_object::{
    Cid, EnvelopeVersion, ObjectEnvelope, ObjectKey, ObjectRef, encode_envelope,
    verify_and_decode_envelope,
};
use collective_runtime::{ChaCha20Rng, DeterministicRng};

use super::codec::{BOUNDS, LEAF_HEADER, MAX_ENTITY, SIZE};
use super::*;
use crate::filesystem::DRAFT;
use crate::filesystem::corpus::{Origin, Source, splice};

fn reference(raw: &[u8]) -> ObjectRef {
    ObjectRef::public(Cid::from_draft_sha256(raw))
}

#[test]
fn compression_rejects_malformed_frames_even_with_matching_cids() {
    let content = b"<article>Along the coast</article>\n".repeat(64);
    for codec in [Codec::Zstd, Codec::Lz4, Codec::Brotli] {
        let encoded = codec.encode(Leaf::Inline(&content)).unwrap();
        let raw = encoded.raw;
        assert_eq!(encoded.decision, "compressed");
        assert_eq!(
            codec.file(&reference(&raw), &raw).unwrap().inline_bytes(),
            Some(content.as_slice())
        );
        assert!(File::decode(&reference(&raw), &raw, DRAFT).is_err());
        assert!(Codec::None.file(&reference(&raw), &raw).is_err());
        let mut truncated = raw.clone();
        truncated.pop();
        let mut trailing = raw.clone();
        trailing.push(0);
        let mut too_small = raw.clone();
        too_small[LEAF_HEADER..LEAF_HEADER + SIZE].copy_from_slice(&1u32.to_le_bytes());
        let mut oversized = raw.clone();
        oversized[LEAF_HEADER..LEAF_HEADER + SIZE].copy_from_slice(&u32::MAX.to_le_bytes());
        let mut unknown = raw.clone();
        unknown[4] = 0xfe;
        for bad in [truncated, trailing, too_small, oversized, unknown] {
            assert!(codec.file(&reference(&bad), &bad).is_err(), "{codec:?}");
        }
    }
}

#[test]
fn compression_bounds_output_and_accepts_the_largest_data_object() {
    let data = vec![b'x'; MIB];
    for codec in Codec::ALL {
        let raw = codec.encode(Leaf::Data(&data)).unwrap().raw;
        assert_eq!(codec.data(&reference(&raw), &raw).unwrap().as_bytes(), data);
        assert!(codec.encode(Leaf::Data(&vec![0; MIB + 1])).is_err());
        if codec != Codec::None {
            let frame = &raw[LEAF_HEADER + SIZE..];
            assert!(codec.expand(frame, MAX_ENTITY + 1).is_err());
            assert!(codec.expand(frame, MAX_ENTITY - 1).is_err());
            assert!(codec.expand(&vec![0; codec::MAX_FRAME + 1], 1).is_err());
        }
    }
}

#[test]
fn compression_rejects_keyed_references_and_linked_frames() {
    let codec = Codec::Zstd;
    let raw = codec.encode(Leaf::Inline(&[b'a'; 4096])).unwrap().raw;
    let cid = Cid::from_draft_sha256(&raw);
    let keyed = ObjectRef::keyed(cid.clone(), ObjectKey::from_slice(&[0; 32]).unwrap());
    assert!(codec.file(&keyed, &raw).is_err());
    let envelope = verify_and_decode_envelope(&cid, &raw, &BOUNDS, DRAFT).unwrap();
    let linked = ObjectEnvelope::new(
        EnvelopeVersion::DRAFT_V1,
        vec![cid],
        envelope.payload_section().to_vec(),
    )
    .unwrap();
    let malformed = encode_envelope(&linked);
    assert!(codec.file(&reference(&malformed), &malformed).is_err());
}

#[test]
fn compression_history_failure_prevents_timing_and_expansion_vetoes_an_arm() {
    let case = Case::PersonalWeb { tiny: true };
    let mut w = Workload::default();
    let base = w
        .add(
            "post",
            Origin::Import(vec![("page", Source::Text("archive", 256))]),
        )
        .unwrap();
    let corrected = w
        .add(
            "correction",
            Origin::Change(base, splice("page", 1, 1, "A")),
        )
        .unwrap();
    w.schedule(case).unwrap();
    let links =
        Links::from_dir(&Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios/profiles"))
            .unwrap();
    let run = |w: &Workload, codec| arm(case, w, codec, &[1000], &links);
    let identity = run(&w, Codec::None).unwrap();
    let mut trial = run(&w, Codec::Lz4).unwrap();
    comparison::check(&identity, &trial, &[1000]).unwrap();
    assert!(comparison::check(&identity, &trial, &[1001]).is_err());
    let Json::Object(ref mut arm) = trial else {
        unreachable!()
    };
    let Json::Object(storage) = arm.get_mut("storage").unwrap() else {
        unreachable!()
    };
    let Json::Array(rows) = storage.get_mut("checkpoints").unwrap() else {
        unreachable!()
    };
    let Json::Object(row) = &mut rows[0] else {
        unreachable!()
    };
    row.insert("stored_bytes".into(), Json::uint(1_000_000));
    assert!(
        comparison::check(&identity, &trial, &[1000])
            .unwrap_err()
            .to_string()
            .contains("expanded")
    );
    w.checkpoints[corrected].same_as = Some(base);
    assert!(
        run(&w, Codec::Lz4)
            .unwrap_err()
            .to_string()
            .contains("ineligible")
    );
}

#[test]
fn compression_does_not_charge_a_frame_on_dense_small_or_unprofitable_data() {
    let mut noise = vec![0; 4096];
    ChaCha20Rng::from_seed_u64(205).fill_bytes(&mut noise);
    for codec in [Codec::Zstd, Codec::Lz4, Codec::Brotli] {
        for (bytes, reason) in [
            (&noise[..64], "small"),
            (&noise[..512], "below_margin"),
            (&noise[..], "dense"),
        ] {
            let encoded = codec.encode(Leaf::Inline(bytes)).unwrap();
            assert_eq!(encoded.decision, reason);
            assert_eq!(encoded.attempted_bytes.is_some(), reason == "below_margin");
            let file = File::decode(&reference(&encoded.raw), &encoded.raw, DRAFT).unwrap();
            assert_eq!(file.inline_bytes(), Some(bytes));
        }
    }
}
