use std::path::Path;

use collective_fs::draft::directory::DIRECTORY_V1;
use collective_fs::draft::file::DATA_V1;
use collective_object::{ObjectRef, decode_payload_codec_header, verify_and_decode_envelope};
use collective_runtime::ChaCha20Rng;

use super::super::Draw;
use super::super::compression::Leaf;
use super::super::gate::observations::{field, number};
use super::*;
use crate::cli::{CliCommand, parse_cli_args};
use crate::filesystem::DRAFT;
use crate::read_sim::{Links, PROFILES};

#[test]
fn dpc_local_requires_exactly_one_matrix_arm() {
    let parse = |flags: &[&str]| {
        parse_cli_args(
            [
                "dpc-experiment",
                "--local",
                "--hardware=test",
                "--output=local.json",
            ]
            .into_iter()
            .chain(flags.iter().copied()),
        )
    };
    for expected in Arm::matrix() {
        let CliCommand::DpcExperiment(Args::Local { arm, .. }) =
            parse(&["--arm", &expected.id()]).unwrap()
        else {
            panic!("expected a local benchmark");
        };
        assert_eq!(arm, expected);
    }
    for flags in [
        &[][..],
        &["--arm=public-zstd"],
        &["--arm=orion_ctx-xwing-2-none"],
        &["--arm=public-none", "--arm=public-lz4"],
    ] {
        assert!(parse(flags).is_err());
    }
    assert!(
        parse_cli_args([
            "dpc-experiment",
            "smoke",
            "--run-dir=run",
            "--arm=public-none"
        ])
        .is_err()
    );
}

#[test]
fn dpc_replays_actual_private_reads_loss_repair_and_offline_recovery() -> Result<()> {
    let input = Arc::new(Inputs::new(true, Draw::default())?);
    let arm = Arm {
        codec: Codec::Lz4,
        recipients: Recipients::MlKem(1),
    };
    let graphs = input.public(arm.codec)?;
    let files = Files::build(&input, &graphs, arm.policy())?;
    let trial = Arc::new(Trial::build(arm, &input, &files, false)?);
    let links =
        Links::from_dir(&Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios/profiles"))?;
    let (name, transport) = PROFILES[0];
    let (_, config) = links.broadband(name, BUDGET)?;
    let run = || network::run(&trial, &config, transport, 1000);
    let first = run()?;
    assert_eq!(first, run()?);
    assert_eq!(
        number(&first, "recovered_requests")?,
        trial.input.w.requests.len() as u64
    );
    let categories = field(&first, "category_tx")?;
    for key in [
        "initial_placement",
        "user_read",
        "incremental_edit",
        "maintenance_repair",
    ] {
        assert!(number(categories, key)? > 0);
    }
    report::Observation::read(&trial, 1000, &first)?;
    let mut broken = first;
    if let Json::Object(fields) = &mut broken {
        fields.remove("recovered_requests");
    }
    assert!(report::Observation::read(&trial, 1000, &broken).is_err());
    Ok(())
}

#[test]
fn dpc_authenticates_compression_before_expansion_and_rejects_downgrades() -> Result<()> {
    let policy = Policy {
        codec: Codec::Brotli,
        private: true,
    };
    let mut rng = ChaCha20Rng::from_seed_u64(544);
    let leaf = Leaf::Data(&[42; 8192]);
    let encoded = policy.encode(leaf, &mut rng)?;
    let key = encoded.reference.key().unwrap();
    let cid = encoded.reference.cid();
    let envelope = verify_and_decode_envelope(cid, &encoded.raw, &BOUNDS, DRAFT)?;
    assert!(
        decode_payload_codec_header(envelope.payload_section())?
            .0
            .is_compressed()
    );
    assert!(
        policy
            .decode(&encoded.reference, &encoded.raw, &DIRECTORY_V1)
            .is_err()
    );
    let mut tampered = encoded.raw.clone();
    let header = tampered.len() - envelope.payload_section().len();
    tampered[header + 2] = 0;
    let altered = ObjectRef::keyed(Cid::from_draft_sha256(&tampered), key.clone());
    assert!(matches!(
        policy.decode(&altered, &tampered, &DATA_V1),
        Err(collective_fs::EntityError::Object(
            collective_object::ObjectError::DecryptionFailed
        ))
    ));
    let public = policy.codec.encode(leaf)?;
    let disguised = ObjectRef::keyed(Cid::from_draft_sha256(&public.raw), key.clone());
    assert!(policy.decode(&disguised, &public.raw, &DATA_V1).is_err());
    let visible = Objects::from([(cid.clone(), key.as_bytes().into())]);
    assert!(
        grants::audit_visible(
            &mut [*key.as_bytes().first_chunk().unwrap()],
            &visible,
            &Objects::new()
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn dpc_requires_real_pairs_and_guards_protected_inputs() -> Result<()> {
    assert!(!report::paired("tor", "small", &[100; 5], &[50; 5])?.1);
    assert!(!report::paired("tor", "noise", &[100; 20], &[96; 20])?.1);
    assert!(report::paired("tor", "margin", &[100; 20], &[95; 20])?.1);
    assert!(report::paired("tor", "gap", &[100; 20], &[95; 19]).is_err());
    assert!(
        parse_cli_args([
            "dpc-experiment",
            "holdout",
            "--run-dir",
            "run",
            "--extra-seeds",
            "96000..=96019"
        ])
        .is_err()
    );
    assert!(
        parse_cli_args([
            "dpc-experiment",
            "holdout",
            "--run-dir",
            "run",
            "--frozen-full",
            "full.json",
            "--extra-seeds",
            "90000..=90019"
        ])
        .is_err()
    );
    assert!(
        parse_cli_args([
            "dpc-experiment",
            "full",
            "--run-dir",
            "run",
            "--seeds",
            "90000"
        ])
        .is_err()
    );
    Ok(())
}
