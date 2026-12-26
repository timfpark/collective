//! RFC 5510 section 8, GF(256). Evaluating the interpolant through the
//! systematic points gives the same columns as `V(k,k)^-1 * V(k,n)`.

// Powers of x modulo x^8 + x^4 + x^3 + x^2 + 1, and their inverse table.
const EXP: [u8; 255] = {
    let mut powers = [1; 255];
    let mut i = 1;
    while i < powers.len() {
        let prev = powers[i - 1];
        powers[i] = (prev << 1) ^ if prev & 0x80 != 0 { 0x1d } else { 0 };
        i += 1;
    }
    powers
};

const LOG: [usize; 256] = {
    let mut logs = [0; 256];
    let mut i = 0;
    while i < EXP.len() {
        logs[EXP[i] as usize] = i;
        i += 1;
    }
    logs
};

/// Fill one absent symbol from k distinct known positions. The same
/// interpolation produces parity on write and missing sources on recovery.
pub(super) fn interpolate(known: &[(usize, &[u8])], target: usize, output: &mut [u8]) {
    output.fill(0);
    for &(i, symbol) in known {
        // Lagrange weight at x_target: product of (x_target + x_j)/(x_i + x_j)
        // for j != i. Distinct points ensure both operands are nonzero.
        let mut power = 0;
        for &(j, _) in known {
            if j != i {
                let numerator = EXP[target] ^ EXP[j];
                let denominator = EXP[i] ^ EXP[j];
                power += LOG[numerator as usize] + 255 - LOG[denominator as usize];
            }
        }
        let weight_log = power % 255;
        for (out, &byte) in output.iter_mut().zip(symbol) {
            if byte != 0 {
                *out ^= EXP[(weight_log + LOG[byte as usize]) % 255];
            }
        }
    }
}
