//! Strict verification of public test inputs, independent of any record format.

use aws_lc_rs::signature::{ED25519, UnparsedPublicKey};
use curve25519_dalek::edwards::CompressedEdwardsY;
use curve25519_dalek::scalar::Scalar;

pub fn canonical_point(bytes: &[u8; 32]) -> bool {
    let encoded = CompressedEdwardsY(*bytes);
    encoded
        .decompress()
        .is_some_and(|point| point.compress() == encoded && !point.is_small_order())
}

pub fn verify(key: &[u8; 32], input: &[u8], signature: &[u8; 64]) -> bool {
    let (r, s) = signature.split_at(32);
    canonical_point(key)
        && canonical_point(r.try_into().unwrap())
        && bool::from(Scalar::from_canonical_bytes(s.try_into().unwrap()).is_some())
        && UnparsedPublicKey::new(&ED25519, key)
            .verify(input, signature)
            .is_ok()
}
