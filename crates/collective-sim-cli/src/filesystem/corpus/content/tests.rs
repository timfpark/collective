use collective_host::OP_GET_OBJECT;
use collective_object::{
    Cid, CidVersion, CompressionCodec, HashAlgorithm, ObjectError, ObjectKey, ObjectRef,
    PayloadCodecHeader, WriteEncryption, decode_object_for_ref, encode_object,
    verify_and_decode_envelope,
};
use collective_runtime::{ChaCha20Rng, DeterministicRng};
use collective_sim::{HostConfig, SimFaultAction, Simulator};
use collective_transport::TransportKind;

use super::super::gate::observations::{field, list, number};
use super::fixture::PUBLIC;
use super::*;
use crate::cli::{CliCommand, parse_cli_args};
use crate::filesystem::DRAFT;

fn small(arm: Arm) -> Trial {
    Trial::new(arm, Arc::new(Workload::new(128).unwrap())).unwrap()
}

#[test]
fn fixed_inputs_pair_private_costs_with_the_original_public_control() -> Result<(), Error> {
    let command = "content-encryption-experiment";
    assert!(matches!(
        parse_cli_args([command, "--local"]),
        Ok(CliCommand::ContentEncryptionExperiment { local: true, .. })
    ));
    for flag in [
        "--seeds=1000",
        "--input=file",
        "--key=value",
        "--local=false",
    ] {
        assert!(parse_cli_args([command, flag]).is_err());
    }
    let result = case("small", 128, None)?;
    let fields = result.as_object().unwrap();
    assert_eq!(
        fields["control_roots_sha256"],
        Json::string("5c01346e6d2b779473af37c505af9102fc8147a3b2a8bb423884ca71d49d878c")
    );
    let storage = fields["public_v1"].as_object().unwrap()["storage"]
        .as_object()
        .unwrap();
    let initial = storage["initial"].as_object().unwrap();
    assert_eq!(initial["visible_links"], Json::uint(6));
    assert_eq!(initial["reference_occurrences"], Json::uint(7));
    let raw = |name: &str| {
        storage[name].as_object().unwrap()["raw_bytes"]
            .as_u64()
            .unwrap()
    };
    assert_eq!(
        raw("initial"),
        raw("replace_written") + raw("reused_each_edit")
    );
    assert_eq!(
        raw("retained"),
        raw("initial") + raw("replace_written") + raw("insert_written")
    );
    let control = field(&fields["public_v1"], "observations")?;
    for (id, nonce, tag) in [
        ("orion_ctx", 24, "commitment_tag_bytes"),
        ("aegis_256", 32, "authentication_tag_bytes"),
    ] {
        let arm = field(&fields["private"], id)?;
        let paired = field(&fields["paired_delta"], id)?;
        assert_eq!(field(arm, "experiment_only")?, &Json::Bool(true));
        assert_eq!(
            field(arm, "audit_status")?,
            &Json::string("unaudited_crate")
        );
        let retained = field(field(arm, "storage")?, "retained")?;
        assert_eq!(number(retained, "visible_links")?, 16);
        assert_eq!(number(retained, "reference_key_bytes")?, 19 * 32);
        assert_eq!(number(retained, "key_length_bytes")?, 19);
        assert_eq!(number(retained, tag)?, 15 * 32);
        let extra = 19 * 33 + 15 * (nonce + 32);
        assert_eq!(number(retained, "raw_bytes")?, raw("retained") + extra);
        assert_eq!(
            number(field(field(paired, "storage")?, "retained")?, "raw_bytes")?,
            extra
        );
        for op in ["initial", "whole", "range", "replace", "insert"] {
            let measured = field(field(arm, "observations")?, op)?;
            let change = field(field(paired, "observations")?, op)?;
            let p95 = |row| field(row, "wall_ns_p95").unwrap().as_f64().unwrap();
            assert_eq!(p95(change), p95(measured) - p95(field(control, op)?));
            assert_eq!(list(field(measured, "timing")?, "samples")?.len(), REPEATS);
        }
    }
    Ok(())
}

#[test]
fn range_skips_tail_and_helper_fetches_only_the_changed_path() {
    let trial = Arc::new(small(Arm::PublicV1));
    let run = |sim: &mut Simulator| {
        network::run(
            sim,
            &HostConfig::new(1 << 20),
            TransportKind::Sim,
            trial.clone(),
        )
    };
    let first = run(&mut Simulator::with_seed(1000)).unwrap();
    assert_eq!(first, run(&mut Simulator::with_seed(1000)).unwrap());
    let observations = first.as_object().unwrap()["observations"]
        .as_object()
        .unwrap();
    let metric = |phase: &str, key: &str| {
        observations[phase].as_object().unwrap()[key]
            .as_u64()
            .unwrap()
    };
    assert_eq!(metric("cold_whole", "requests"), 5);
    assert_eq!(metric("cold_range", "requests"), 4);
    assert_eq!(metric("retained_range", "wire_bytes"), 0);
    assert_eq!(metric("retained_whole", "wire_bytes"), 0);
    assert_eq!(
        metric("retained_range", "verified_raw_bytes"),
        metric("cold_range", "reply_bytes")
    );
    assert_eq!(metric("copy_initial", "requests"), 7);
    assert_eq!(metric("copy_replace", "requests"), 4);
    assert_eq!(metric("copy_insert", "requests"), 4);
    assert_eq!(
        metric("copy_insert", "reply_bytes"),
        metric("copy_replace", "reply_bytes") + 1
    );

    let mut damaged = Simulator::with_seed(1000);
    damaged.inject_next_fault(
        None,
        None,
        Some(OP_GET_OBJECT),
        SimFaultAction::bit_flip(0, 1),
    );
    let error = run(&mut damaged).unwrap_err();
    assert!(matches!(
        error.downcast_ref(),
        Some(ObjectError::CidMismatch { .. })
    ));
}

#[test]
fn private_traffic_is_paired_by_profile_seed_and_verified_path() -> Result<(), Error> {
    let links =
        Links::from_dir(&Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios/profiles"))?;
    let result = case("small", 128, Some(&links))?;
    for (id, whole, edit) in [("orion_ctx", 478, 422), ("aegis_256", 518, 454)] {
        let paired = field(field(field(&result, "paired_delta")?, id)?, "observations")?;
        for profile in ["direct", "tor"] {
            let rows = list(paired, profile)?;
            assert_eq!(rows.len(), 5);
            for (row, seed) in rows.iter().zip(1000..=1004) {
                assert_eq!(number(row, "seed")?, seed);
                let operations = field(row, "observations")?;
                for (op, bytes) in [
                    ("cold_whole", whole),
                    ("cold_range", edit),
                    ("retained_whole", 0),
                    ("retained_range", 0),
                    ("copy_replace", edit),
                    ("copy_insert", edit),
                ] {
                    let delta = field(operations, op)?;
                    assert_eq!(number(delta, "wire_bytes")?, bytes);
                    assert_eq!(number(delta, "requests")?, 0);
                }
            }
        }
    }
    Ok(())
}

fn reject_read(trial: &mut Trial, reference: ObjectRef, bytes: Arc<[u8]>) -> Error {
    trial.objects.insert(reference.cid().clone(), bytes);
    trial.editions[0].root = reference;
    match trial.local_read(&trial.objects, 0, Read::Whole) {
        Err(error) => error,
        Ok(_) => panic!("invalid object released file bytes"),
    }
}

#[test]
fn verified_bytes_still_require_matching_links_codec_and_reference() {
    let mut trial = small(Arm::PublicV1);
    let root = trial.editions[0].root.clone();
    let raw = trial.objects[root.cid()].clone();
    let mut reject = |reference, bytes| reject_read(&mut trial, reference, bytes);
    let public = |bytes: &[u8]| {
        ObjectRef::public(
            Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, bytes).unwrap(),
        )
    };
    let error = reject(
        root.clone(),
        vec![0; BOUNDS.max_raw_object_bytes + 1].into(),
    );
    assert!(matches!(
        error.downcast_ref(),
        Some(ObjectError::RawObjectTooLarge { .. })
    ));

    let mut mismatch = raw.to_vec();
    *mismatch.last_mut().unwrap() ^= 1;
    let error = reject(public(&mismatch), mismatch.into());
    assert!(matches!(
        error.downcast_ref(),
        Some(ObjectError::LinkMismatch { .. })
    ));

    let envelope = verify_and_decode_envelope(root.cid(), &raw, &BOUNDS, PUBLIC).unwrap();
    let mut embedded_key = raw.to_vec();
    let last_tag = raw.len() - root.cid().as_canonical_bytes().len() - 1;
    embedded_key[last_tag] = collective_object::OBJECT_REF_TAG_KEYED;
    let error = reject(public(&embedded_key), embedded_key.into());
    assert_eq!(error.downcast_ref(), Some(&ObjectError::KeyInPlaintext));

    let mut unsupported = raw.to_vec();
    let header = raw.len() - envelope.payload_section().len();
    unsupported[header + PayloadCodecHeader::WIRE_LEN - 1] = 0x81;
    let error = reject(public(&unsupported), unsupported.into());
    assert!(matches!(
        error.downcast_ref(),
        Some(ObjectError::UnsupportedCodec { .. })
    ));

    let mut marker = [0; ObjectKey::RECOMMENDED_LEN];
    ChaCha20Rng::from_seed_u64(543)
        .derive_substream("downgrade-only")
        .fill_bytes(&mut marker);
    let keyed = ObjectRef::keyed(root.into_cid(), ObjectKey::from_array(marker));
    let error = reject(keyed, raw);
    assert_eq!(
        error.downcast_ref(),
        Some(&ObjectError::ReferenceCodecMismatch)
    );
}

#[test]
fn private_editions_reuse_only_unchanged_capabilities_and_detect_a_visible_key() -> Result<(), Error>
{
    for suite in Suite::ALL {
        let mut trial = small(Arm::Private(suite));
        let audit = trial.audit_private()?;
        assert_eq!(number(&audit, "distinct_object_keys")?, 3 + 3 * 4);
        for i in 0..3 {
            for query in [Read::Whole, Read::Range, Read::Sibling] {
                let actual = trial.local_read(&trial.objects, i, query)?;
                assert!(actual == trial.workload.expected(i, query));
            }
        }
        let tail = trial.tail().clone();
        let mut leaked = trial.objects[&tail].to_vec();
        leaked.extend_from_slice(trial.editions[2].root.key().unwrap().as_bytes());
        trial.objects.insert(tail, leaked.into());
        assert_eq!(
            trial.audit_private().unwrap_err().to_string(),
            "private object key visible to host"
        );
    }
    Ok(())
}

#[test]
fn private_reads_check_cid_then_require_authority_and_authenticate_exact_framing()
-> Result<(), Error> {
    for suite in Suite::ALL {
        let mut trial = small(Arm::Private(suite));
        let root = trial.editions[0].root.clone();
        let raw = trial.objects[root.cid()].clone();
        let key = root.key().unwrap();
        let wrong = trial.editions[1].root.key().unwrap().clone();
        assert!(decode_object_for_ref(&root, &raw, &BOUNDS, PUBLIC).is_err());
        assert!(decode_object_for_ref(&root, &raw, &BOUNDS, DRAFT).is_err());

        let mut malformed = raw.to_vec();
        malformed[0] = 0;
        let error = reject_read(&mut trial, root.clone(), malformed.into());
        assert!(matches!(
            error.downcast_ref(),
            Some(ObjectError::CidMismatch { .. })
        ));
        let missing = ObjectRef::public(root.cid().clone());
        let error = reject_read(&mut trial, missing, raw.clone());
        assert_eq!(error.downcast_ref(), Some(&ObjectError::MissingPermission));
        let unauthorized = ObjectRef::keyed(root.cid().clone(), wrong);
        let error = reject_read(&mut trial, unauthorized, raw.clone());
        assert_eq!(error.downcast_ref(), Some(&ObjectError::DecryptionFailed));

        let envelope = verify_and_decode_envelope(root.cid(), &raw, &BOUNDS, DRAFT)?;
        let header = raw.len() - envelope.payload_section().len();
        let nonce = header + PayloadCodecHeader::WIRE_LEN;
        let mut recite = |bytes: Vec<u8>| {
            let updated = ObjectRef::keyed(Cid::from_draft_sha256(&bytes), key.clone());
            reject_read(&mut trial, updated, bytes.into())
        };
        for offset in [
            header - 1,
            nonce,
            nonce + suite.nonce_bytes(),
            raw.len() - 1,
        ] {
            let mut damaged = raw.to_vec();
            damaged[offset] ^= 1;
            let error = recite(damaged);
            assert_eq!(error.downcast_ref(), Some(&ObjectError::DecryptionFailed));
        }
        let mut changed = raw.to_vec();
        changed[header + 2] = 0x81;
        assert_eq!(
            recite(changed).to_string(),
            "outside the selected content encryption suite"
        );
        let error = recite(raw[..nonce + suite.nonce_bytes() + 31].to_vec());
        assert_eq!(error.downcast_ref(), Some(&ObjectError::DecryptionFailed));
        let plaintext = encode_object(
            &[],
            b"test",
            CompressionCodec::NONE,
            WriteEncryption::None,
            &BOUNDS,
            DRAFT,
        )?;
        let error = recite(plaintext.into_parts().1);
        assert_eq!(
            error.downcast_ref(),
            Some(&ObjectError::ReferenceCodecMismatch)
        );
    }
    Ok(())
}

#[test]
fn private_object_limit_includes_the_entire_authenticated_frame() -> Result<(), Error> {
    for suite in Suite::ALL {
        let arm = Arm::Private(suite);
        let mut writer = Writer::new(arm, 0, "bound");
        let max = BOUNDS.max_raw_object_bytes
            - 2
            - PayloadCodecHeader::WIRE_LEN
            - suite.nonce_bytes()
            - 32;
        let (reference, mut raw) = writer.encode(vec![], vec![0; max])?;
        assert_eq!(raw.len(), BOUNDS.max_raw_object_bytes);
        assert_eq!(arm.open(&reference, &raw)?.parts().1.len(), max);
        raw.push(0);
        assert!(matches!(arm.open(&reference, &raw), Err(e)
            if matches!(e.downcast_ref(), Some(ObjectError::RawObjectTooLarge { .. }))));
        let error = writer.encode(vec![], vec![0; max + 1]).unwrap_err();
        assert!(matches!(
            error.downcast_ref(),
            Some(ObjectError::RawObjectTooLarge { .. })
        ));
    }
    Ok(())
}
