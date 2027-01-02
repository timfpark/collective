//! DPC-6a: only CIDs and synthetic draft objects cross the pipes, never credentials.

use std::convert::Infallible;
use std::io::{Read, Write};
use std::process::{Command, Stdio};

use collective_object::{Cid, ObjectRef};
use collective_runtime::ChaCha20Rng;
use hpke::{
    Deserializable, Kem, Serializable,
    kem::{MlKem768, XWing},
    rand_core::{SeedableRng, TryCryptoRng, TryRng, utils::next_word_via_fill},
};
use orion::hazardous::hash::sha3::shake128::Shake128;

use super::super::compression::{Codec, Leaf};
use super::{Policy, Result};
use crate::config::sha256_hex;
use crate::recipient::envelope;

// Only for injecting Appendix C's public encapsulation coins into the locked KEM.
struct VectorCoins<'a>(&'a [u8]);

impl TryCryptoRng for VectorCoins<'_> {}

impl TryRng for VectorCoins<'_> {
    type Error = Infallible;

    fn try_next_u32(&mut self) -> std::result::Result<u32, Infallible> {
        next_word_via_fill(self)
    }

    fn try_next_u64(&mut self) -> std::result::Result<u64, Infallible> {
        next_word_via_fill(self)
    }

    fn try_fill_bytes(&mut self, dst: &mut [u8]) -> std::result::Result<(), Infallible> {
        self.0.read_exact(dst).expect("exhausted Appendix C coins");
        Ok(())
    }
}

#[test]
fn xwing_matches_drafts_06_and_10() {
    // The three (seed, eseed) pairs are consecutive bytes of SHAKE128("").
    // These are serialized KEM seeds, not inputs to HPKE DeriveKeyPair.
    let mut inputs = Shake128::new();
    let mut transcript = Vec::new();
    for _ in 0..3 {
        let mut seed = [0; 32];
        let mut eseed = [0; 64];
        inputs.squeeze(&mut seed).unwrap();
        inputs.squeeze(&mut eseed).unwrap();
        let sk = <XWing as Kem>::PrivateKey::from_bytes(&seed).unwrap();
        let pk = XWing::sk_to_pk(&sk);
        let mut coins = VectorCoins(&eseed);
        let (sent, ct) = XWing::encap_with_rng(&pk, None, &mut coins).unwrap();
        assert!(coins.0.is_empty());
        let opened = XWing::decap(&sk, None, &ct).unwrap();
        assert!(sent.0 == opened.0);

        transcript.extend(seed);
        transcript.extend_from_slice(&sk.to_bytes());
        transcript.extend_from_slice(&pk.to_bytes());
        transcript.extend(eseed);
        transcript.extend_from_slice(&ct.to_bytes());
        transcript.extend_from_slice(&opened.0);
    }
    assert_eq!(
        sha256_hex(&transcript),
        "d8927a530f1621bfaaae93b831dbc1606fa537c8845aeef99e21789a6933d30f"
    );
}

const DATA: &[u8] = &[42; 8192];

// Each direction carries a draft SHA-256 CID followed by the exact raw object.
fn exchange(command: &mut Command, cid: &Cid, raw: &[u8]) -> Result<(Cid, Vec<u8>)> {
    let mut child = command
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let input = child.stdin.as_mut().unwrap();
    input.write_all(cid.as_canonical_bytes())?;
    input.write_all(raw)?;
    let output = child.wait_with_output()?;
    if !output.status.success() {
        return Err(format!("interop helper failed: {}", output.status).into());
    }
    let (cid, raw) = output.stdout.split_at_checked(35).ok_or("missing CID")?;
    Ok((Cid::from_canonical_bytes(cid)?, raw.to_vec()))
}

#[test]
fn brotli_leaf_with_node() -> Result<()> {
    let encoded = Codec::Brotli.encode(Leaf::Data(DATA))?;
    let (cid, raw) = exchange(
        Command::new("node").arg("tests/dpc/brotli.mjs"),
        &Cid::from_draft_sha256(&encoded.raw),
        &encoded.raw,
    )?;
    let data = Codec::Brotli.data(&ObjectRef::public(cid), &raw)?;
    assert_eq!(data.as_bytes(), DATA);
    println!(
        "Brotli Rust: {} B {}",
        encoded.raw.len(),
        sha256_hex(&encoded.raw)
    );
    println!("Brotli Node: {} B {}", raw.len(), sha256_hex(&raw));
    Ok(())
}

#[test]
#[ignore = "opt-in: requires Go with crypto/hpke"]
fn recipient_envelopes_with_go() -> Result<()> {
    fn check<K: Kem>(profile: &str, target: &ObjectRef) -> Result<()> {
        let (keys, cards): (Vec<_>, Vec<_>) = (1..=2).map(|i| K::derive_keypair(&[i; 64])).unzip();
        let seed = (u64::from(K::KEM_ID) << 32) | 637;
        let slots = envelope::wrap::<K>(
            target,
            &cards,
            &mut chacha20::ChaCha20Rng::seed_from_u64(seed),
        )?;
        let sent = envelope::encode(target.cid(), slots)?;
        let (cid, raw) = exchange(
            Command::new("go").args(["run", "tests/dpc/recipient.go", profile]),
            sent.cid(),
            sent.raw_bytes(),
        )?;
        assert_ne!(&cid, sent.cid(), "expected a fresh Go wrapping");
        for key in keys {
            let (opened, attempts) = envelope::scan::<K>(&cid, &raw, &key)?;
            assert_eq!(attempts, 2);
            assert!(opened.as_ref() == Some(target));
        }
        println!(
            "{profile} Rust: {} B {}",
            sent.raw_bytes().len(),
            sha256_hex(sent.raw_bytes())
        );
        Ok(())
    }

    let policy = Policy {
        codec: Codec::Brotli,
        private: true,
    };
    let leaf = Leaf::Data(DATA);
    let target = policy.encode(leaf, &mut ChaCha20Rng::from_seed_u64(637))?;
    assert_eq!(target.decision, "compressed");
    assert_eq!(policy.content(&target.reference, &target.raw, leaf)?, DATA);
    check::<MlKem768>("mlkem768", &target.reference)?;
    check::<XWing>("xwing", &target.reference)
}
