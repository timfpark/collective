//! DPC-3b: measured, experiment-only private arms. The DPC-3 implementation
//! screen still excludes both crates from durable use.

pub(super) mod codec;
mod delta;
mod fixture;
mod network;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::Path;
use std::sync::Arc;

use super::benchmark::measure::repeat_bytes;
use super::{Error, Json, build_fingerprint, hash, object, sha256_hex};
use crate::evidence::save;
use crate::read_sim::{COHORT, Links};
use codec::{Arm, Suite, Writer};
use fixture::{BOUNDS, Read, Shared, Trial, Workload};

const REPEATS: usize = 20;
const CASES: [(&str, usize); 3] = [
    ("small", 128),
    ("typical", 64 * 1024),
    ("near-limit", BOUNDS.max_raw_object_bytes - 256),
];

fn durable_exclusions() -> Json {
    let screen = [
        ("AES-256-GCM", "aes-gcm 0.11.1", "no key commitment"),
        (
            "ChaCha20-Poly1305",
            "chacha20poly1305 0.11.0",
            "no key commitment",
        ),
        (
            "AEGIS-256, 256-bit tag",
            "aegis 0.9.23",
            "no independent implementation review verified",
        ),
        (
            "XChaCha20-Poly1305-BLAKE2b-256 CTX",
            "orion 0.18.2",
            "experimental and unaudited",
        ),
        (
            "CTX generic adapter",
            "caead 0.0.1",
            "no reviewed maintained instantiation verified",
        ),
        (
            "Cobblestone-128/256",
            "cobblestone 0.3.1",
            "unaudited implementation",
        ),
        (
            "Cobblestone-128/256",
            "purecrypto 0.10.9",
            "no independent human audit",
        ),
        (
            "UtC HKDF + XChaCha20-Poly1305",
            "cipherbird 2.0.3",
            "native engine, independent audit pending",
        ),
        (
            "AWS Encryption SDK 0x0478/0x0578",
            "aws-esdk 1.3.0",
            "includes wrapped data keys and message framing",
        ),
    ];
    Json::Array(
        screen
            .into_iter()
            .map(|(suite, library, reason)| {
                object([
                    ("suite", Json::string(suite)),
                    ("library", Json::string(library)),
                    ("excluded_because", Json::string(reason)),
                ])
            })
            .collect(),
    )
}

fn local(trial: &Trial) -> Result<Json, Error> {
    let input = &trial.workload;
    let mut writer = Writer::new(trial.arm, input.head(0).len(), "local");
    let import = repeat_bytes(
        REPEATS,
        input.useful_write_bytes(0),
        || Shared::import(&mut writer, input.head(0)),
        |(common, first)| trial.verify_write(0, common, first),
    )?;
    let mut edit = |i| {
        repeat_bytes(
            REPEATS,
            input.useful_write_bytes(i),
            || trial.shared.save(&mut writer, input.head(i)),
            |saved| trial.verify_write(i, &trial.shared, saved),
        )
    };
    let read = |query| {
        let expected = input.expected(0, query);
        repeat_bytes(
            REPEATS,
            expected.len(),
            || trial.local_read(&trial.objects, 0, query),
            |actual| {
                if actual != expected {
                    return Err("incorrect local read".into());
                }
                Ok(())
            },
        )
    };
    Ok(object([
        ("initial", import),
        ("whole", read(Read::Whole)?),
        ("range", read(Read::Range)?),
        ("replace", edit(1)?),
        ("insert", edit(2)?),
    ]))
}

fn case(name: &str, size: usize, links: Option<&Links>) -> Result<Json, Error> {
    let workload = Arc::new(Workload::new(size)?);
    let inputs = workload.inputs();
    let observe = |trial: &Arc<Trial>| match links {
        Some(links) => network::simulate(links, trial),
        None => local(trial),
    };
    let control = Arc::new(Trial::new(Arm::PublicV1, workload.clone())?);
    let roots: Vec<_> = control
        .editions
        .iter()
        .flat_map(|e| e.root.cid().as_canonical_bytes().iter().copied())
        .collect();
    let storage = control.storage()?;
    let observations = observe(&control)?;
    drop(control);

    let mut private = BTreeMap::new();
    let mut paired = BTreeMap::new();
    for suite in Suite::ALL {
        let trial = Arc::new(Trial::new(Arm::Private(suite), workload.clone())?);
        let safety = trial.audit_private()?;
        let stored = trial.storage()?;
        let samples = observe(&trial)?;
        let differences = match links {
            Some(_) => delta::simulated(&observations, &samples)?,
            None => delta::local(&observations, &samples)?,
        };
        paired.insert(
            suite.id().into(),
            object([
                ("storage", delta::storage(&storage, &stored)?),
                ("observations", differences),
            ]),
        );
        let (algorithm, library, commitment) = match suite {
            Suite::OrionCtx => ("XChaCha20-Poly1305-BLAKE2b-256 CTX", "orion 0.18.2", "full"),
            Suite::Aegis256 => (
                "AEGIS-256, 256-bit tag",
                "aegis 0.9.23 pure-rust",
                "receiver_binding_not_full_variable_aad",
            ),
        };
        private.insert(
            suite.id().into(),
            object([
                ("suite", Json::string(algorithm)),
                ("library", Json::string(library)),
                ("audit_status", Json::string("unaudited_crate")),
                ("experiment_only", Json::Bool(true)),
                ("commitment", Json::string(commitment)),
                ("safety", safety),
                ("storage", stored),
                ("observations", samples),
            ]),
        );
    }
    Ok(object([
        ("case", Json::string(name)),
        ("input_sha256", Json::string(hash(&inputs)?)),
        ("inputs", inputs),
        ("control_roots_sha256", Json::string(sha256_hex(&roots))),
        (
            "public_v1",
            object([("storage", storage), ("observations", observations)]),
        ),
        ("private", Json::Object(private)),
        ("paired_delta", Json::Object(paired)),
    ]))
}

pub(crate) fn execute(on_machine: bool, output: Option<&Path>) -> Result<(), Error> {
    let links = (!on_machine).then(Links::load).transpose()?;
    let mut cases = Vec::new();
    for (name, size) in CASES {
        cases.push(case(name, size, links.as_ref())?);
    }
    let measurement = match links {
        Some(links) => object([
            ("mode", Json::string("simulated")),
            ("cohort", Json::string(COHORT)),
            ("link_profiles_sha256", links.hashes()),
            ("passes_per_seed", Json::uint(2)),
        ]),
        None => object([
            ("mode", Json::string("local_resident")),
            ("warmups", Json::uint(1)),
            ("repeats", Json::uint(REPEATS as u64)),
            (
                "resources",
                Json::string("process CPU and lifetime peak RSS on Linux/macOS; null elsewhere"),
            ),
        ]),
    };
    let report = object([
        ("schema_version", Json::uint(2)),
        ("kind", Json::string("content_encryption_experiment")),
        ("build", build_fingerprint()?),
        ("compression", Json::string("none")),
        ("measurement", measurement),
        ("durable_exclusions", durable_exclusions()),
        ("outcome", Json::string("experiment_only")),
        (
            "reason",
            Json::string("independent_human_security_review_required"),
        ),
        ("cases", Json::Array(cases)),
    ])
    .to_canonical_pretty()?;
    if let Some(path) = output {
        save(path, &report)?;
        println!(
            "Experiment only: CTX and AEGIS-256 measured, not audited. Public v1 control only; no fallback."
        );
    } else {
        io::stdout().write_all(report.as_bytes())?;
    }
    Ok(())
}
