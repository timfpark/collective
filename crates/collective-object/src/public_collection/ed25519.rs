//! RFC 8032 PureEd25519 verification. All inputs are public.

use super::{Key, Signature};
use curve25519_dalek::edwards::{CompressedEdwardsY, EdwardsPoint};
use curve25519_dalek::scalar::Scalar;
use sha2::{Digest, Sha512};

fn point(bytes: &[u8; 32]) -> Option<EdwardsPoint> {
    let encoded = CompressedEdwardsY(*bytes);
    encoded
        .decompress()
        .filter(|p| p.compress() == encoded && !p.is_small_order())
}

pub(super) fn valid_key(key: &Key) -> bool {
    point(key).is_some()
}

pub(super) fn verify(key: &Key, input: &[u8], signature: &Signature) -> bool {
    let (halves, _) = signature.as_chunks::<32>();
    let (Some(a), Some(r), Some(s)) = (
        point(key),
        point(&halves[0]),
        Option::<Scalar>::from(Scalar::from_canonical_bytes(halves[1])),
    ) else {
        return false;
    };
    let digest = Sha512::new()
        .chain_update(halves[0])
        .chain_update(key)
        .chain_update(input)
        .finalize();
    let k = Scalar::from_bytes_mod_order_wide(&digest.into());
    // Require [S]B - [k]A = R itself, not just equality after cofactoring.
    EdwardsPoint::vartime_double_scalar_mul_basepoint(&k, &-a, &s) == r
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn excludes_every_small_order_point() {
        for point in curve25519_dalek::constants::EIGHT_TORSION {
            assert!(!valid_key(point.compress().as_bytes()));
        }
    }
}
