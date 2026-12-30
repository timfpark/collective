use collective_host::OP_GET_OBJECT;
use collective_object::{
    Cid, CidVersion, HashAlgorithm, ObjectError, ObjectKey, ObjectRef, PayloadCodecHeader,
    verify_and_decode_envelope,
};
use collective_runtime::{ChaCha20Rng, DeterministicRng};
use collective_sim::{HostConfig, SimFaultAction, Simulator};
use collective_transport::TransportKind;

use super::fixture::PUBLIC;
use super::*;
use crate::cli::{CliCommand, parse_cli_args};

#[test]
fn fixed_inputs_only_and_no_private_cost_from_a_control() {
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
    let result = case("small", 128, None).unwrap();
    let fields = result.as_object().unwrap();
    assert_eq!(fields["private"], Json::Null);
    assert_eq!(fields["paired_delta"], Json::Null);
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
}

#[test]
fn range_skips_tail_and_helper_fetches_only_the_changed_path() {
    let trial = Arc::new(Trial::new(128).unwrap());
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
fn verified_bytes_still_require_matching_links_codec_and_reference() {
    let mut trial = Trial::new(128).unwrap();
    let root = trial.editions[0].root.clone();
    let raw = trial.objects[root.cid()].clone();
    let mut reject = |reference, bytes| {
        trial.editions[0].root = reference;
        trial
            .objects
            .insert(trial.editions[0].root.cid().clone(), bytes);
        trial
            .local_read(&trial.objects, 0, Read::Whole)
            .unwrap_err()
    };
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
