//! Exact arbitrary-precision integer, rational, decimal-bound, and paired-delta
//! arithmetic for lossless practical-effect and Wilcoxon tie comparisons.

use crate::scorecard::{RatioPairU128, nearest_rank_index};

use super::report_parser::RawPerSeedValues;
use super::{CompareError, MetricUnit, RawMetricKind};

/// Arbitrary-precision non-negative integer (little-endian base `2^64` limbs,
/// no trailing zero limbs) for exact decimal and rational practical-effect
/// comparisons without floating-point rounding drift.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct BigUint {
    limbs: Vec<u64>,
}

impl BigUint {
    fn zero() -> Self {
        Self { limbs: Vec::new() }
    }

    fn is_zero(&self) -> bool {
        self.limbs.is_empty()
    }

    fn trim(&mut self) {
        while self.limbs.last() == Some(&0) {
            self.limbs.pop();
        }
    }

    fn from_u64(v: u64) -> Self {
        if v == 0 {
            Self::zero()
        } else {
            Self { limbs: vec![v] }
        }
    }

    fn from_u128(v: u128) -> Self {
        let mut out = Self {
            limbs: vec![v as u64, (v >> 64) as u64],
        };
        out.trim();
        out
    }

    fn from_u256(v: [u64; 4]) -> Self {
        let mut out = Self { limbs: v.to_vec() };
        out.trim();
        out
    }

    fn mul_u64(&self, rhs: u64) -> Self {
        if self.is_zero() || rhs == 0 {
            return Self::zero();
        }
        let mut limbs = Vec::with_capacity(self.limbs.len() + 1);
        let mut carry = 0u128;
        for &limb in &self.limbs {
            let prod = u128::from(limb) * u128::from(rhs) + carry;
            limbs.push(prod as u64);
            carry = prod >> 64;
        }
        if carry > 0 {
            limbs.push(carry as u64);
        }
        Self { limbs }
    }

    fn add_u64(&mut self, rhs: u64) {
        if rhs == 0 {
            return;
        }
        let mut carry = u128::from(rhs);
        for limb in &mut self.limbs {
            let sum = u128::from(*limb) + carry;
            *limb = sum as u64;
            carry = sum >> 64;
            if carry == 0 {
                return;
            }
        }
        if carry > 0 {
            self.limbs.push(carry as u64);
        }
    }

    fn mul(&self, rhs: &Self) -> Self {
        if self.is_zero() || rhs.is_zero() {
            return Self::zero();
        }
        let mut limbs = vec![0u64; self.limbs.len() + rhs.limbs.len()];
        for (i, &a) in self.limbs.iter().enumerate() {
            let mut carry = 0u128;
            for (j, &b) in rhs.limbs.iter().enumerate() {
                let prod = u128::from(a) * u128::from(b) + u128::from(limbs[i + j]) + carry;
                limbs[i + j] = prod as u64;
                carry = prod >> 64;
            }
            limbs[i + rhs.limbs.len()] = carry as u64;
        }
        let mut out = Self { limbs };
        out.trim();
        out
    }

    fn pow10(mut exp: u32) -> Self {
        let mut result = Self::from_u64(1);
        let mut base = Self::from_u64(10);
        while exp > 0 {
            if exp & 1 == 1 {
                result = result.mul(&base);
            }
            exp >>= 1;
            if exp > 0 {
                base = base.mul(&base);
            }
        }
        result
    }

    /// Return `(mantissa, bit_exponent)` using the top 1–2 limbs so large
    /// integers convert to `f64` ratios without intermediate overflow.
    fn top_mantissa_and_exp2(&self) -> (f64, i32) {
        const TWO_64: f64 = 18_446_744_073_709_551_616.0;
        match self.limbs.len() {
            0 => (0.0, 0),
            1 => (self.limbs[0] as f64, 0),
            k => {
                let hi = self.limbs[k - 1] as f64;
                let lo = self.limbs[k - 2] as f64;
                (hi * TWO_64 + lo, ((k - 2) * 64) as i32)
            }
        }
    }
}

impl Ord for BigUint {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match self.limbs.len().cmp(&other.limbs.len()) {
            std::cmp::Ordering::Equal => {
                for idx in (0..self.limbs.len()).rev() {
                    match self.limbs[idx].cmp(&other.limbs[idx]) {
                        std::cmp::Ordering::Equal => {}
                        ord => return ord,
                    }
                }
                std::cmp::Ordering::Equal
            }
            ord => ord,
        }
    }
}

impl PartialOrd for BigUint {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Exact non-negative rational `num / den` (`den > 0`).
#[derive(Clone, Debug)]
pub(super) struct ExactNonNegRational {
    num: BigUint,
    den: BigUint,
}

impl ExactNonNegRational {
    pub(super) fn zero() -> Self {
        Self {
            num: BigUint::zero(),
            den: BigUint::from_u64(1),
        }
    }

    fn new(num: BigUint, den: BigUint) -> Self {
        debug_assert!(
            !den.is_zero(),
            "ExactNonNegRational denominator must be > 0"
        );
        if num.is_zero() {
            Self::zero()
        } else {
            Self { num, den }
        }
    }

    pub(super) fn is_zero(&self) -> bool {
        self.num.is_zero()
    }

    pub(super) fn mul(&self, other: &Self) -> Self {
        if self.is_zero() || other.is_zero() {
            Self::zero()
        } else {
            Self {
                num: self.num.mul(&other.num),
                den: self.den.mul(&other.den),
            }
        }
    }

    pub(super) fn cmp_val(&self, other: &Self) -> std::cmp::Ordering {
        self.num.mul(&other.den).cmp(&other.num.mul(&self.den))
    }

    pub(super) fn to_f64(&self) -> f64 {
        if self.num.is_zero() {
            return 0.0;
        }
        let (mn, en) = self.num.top_mantissa_and_exp2();
        let (md, ed) = self.den.top_mantissa_and_exp2();
        let ratio = mn / md;
        let exp_diff = en - ed;
        if exp_diff == 0 {
            ratio
        } else if exp_diff > 1100 {
            f64::INFINITY
        } else if exp_diff < -1150 {
            0.0
        } else {
            let half = exp_diff / 2;
            ratio * 2.0_f64.powi(half) * 2.0_f64.powi(exp_diff - half)
        }
    }
}

impl PartialEq for ExactNonNegRational {
    fn eq(&self, other: &Self) -> bool {
        self.cmp_val(other).is_eq()
    }
}

impl Eq for ExactNonNegRational {}

/// Non-negative configured decimal bound preserving both its exact rational
/// value for practical-effect clearance and its finite `f64` value for display
/// and canonical JSON serialization.
#[derive(Clone, Debug)]
pub struct DecimalBound {
    display: f64,
    pub(super) exact: ExactNonNegRational,
}

impl PartialEq for DecimalBound {
    fn eq(&self, other: &Self) -> bool {
        self.exact == other.exact
    }
}

impl DecimalBound {
    const MAX_DECIMAL_DIGITS: usize = 1024;
    const MAX_ABS_EXP10: i64 = 1024;

    /// Parse a non-negative RFC 8259 decimal literal into an exact rational
    /// bound paired with its display `f64`.
    pub fn from_decimal_str(raw: &str, display: f64, ctx: &str) -> Result<Self, CompareError> {
        if !display.is_finite() {
            return Err(CompareError::invalid(format!(
                "{ctx}: number must be finite"
            )));
        }
        let trimmed = raw.trim();
        let (negative, unsigned) = match trimmed.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, trimmed),
        };
        let (mantissa_str, exp_str) = match unsigned.find(['e', 'E']) {
            Some(pos) => (&unsigned[..pos], Some(&unsigned[pos + 1..])),
            None => (unsigned, None),
        };
        let (int_part, frac_part) = match mantissa_str.find('.') {
            Some(pos) => (&mantissa_str[..pos], &mantissa_str[pos + 1..]),
            None => (mantissa_str, ""),
        };
        if int_part.is_empty()
            || !int_part.bytes().all(|b| b.is_ascii_digit())
            || !frac_part.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(CompareError::invalid(format!(
                "{ctx}: invalid decimal literal '{raw}'"
            )));
        }

        let mut digits = Vec::with_capacity(int_part.len() + frac_part.len());
        digits.extend_from_slice(int_part.as_bytes());
        digits.extend_from_slice(frac_part.as_bytes());

        let first_nz = digits.iter().position(|&b| b != b'0');
        let Some(start) = first_nz else {
            // Exact zero (including "-0.0").
            return Ok(Self {
                display: 0.0,
                exact: ExactNonNegRational::zero(),
            });
        };
        if negative {
            return Err(CompareError::invalid(format!("{ctx} must be >= 0")));
        }

        let mut end = digits.len();
        let mut trailing_zeros = 0i64;
        while end > start && digits[end - 1] == b'0' {
            end -= 1;
            trailing_zeros += 1;
        }
        let sig_digits = &digits[start..end];
        if sig_digits.len() > Self::MAX_DECIMAL_DIGITS {
            return Err(CompareError::invalid(format!(
                "{ctx}: decimal literal '{raw}' exceeds maximum supported precision ({} digits)",
                Self::MAX_DECIMAL_DIGITS
            )));
        }

        let explicit_exp: i64 = match exp_str {
            Some(es) => es.parse::<i64>().map_err(|_| {
                CompareError::invalid(format!(
                    "{ctx}: invalid exponent in decimal literal '{raw}'"
                ))
            })?,
            None => 0,
        };
        let frac_len = i64::try_from(frac_part.len())
            .map_err(|_| CompareError::invalid(format!("{ctx}: exponent overflow in '{raw}'")))?;
        let total_exp = explicit_exp
            .checked_sub(frac_len)
            .and_then(|v| v.checked_add(trailing_zeros))
            .ok_or_else(|| CompareError::invalid(format!("{ctx}: exponent overflow in '{raw}'")))?;
        if !(-Self::MAX_ABS_EXP10..=Self::MAX_ABS_EXP10).contains(&total_exp) {
            return Err(CompareError::invalid(format!(
                "{ctx}: decimal exponent {total_exp} in '{raw}' exceeds supported range [-{}, {}]",
                Self::MAX_ABS_EXP10,
                Self::MAX_ABS_EXP10
            )));
        }

        let mut mantissa = BigUint::zero();
        for &b in sig_digits {
            mantissa = mantissa.mul_u64(10);
            mantissa.add_u64(u64::from(b - b'0'));
        }
        let exp_mag = total_exp.unsigned_abs() as u32;
        let exact = if total_exp >= 0 {
            ExactNonNegRational::new(mantissa.mul(&BigUint::pow10(exp_mag)), BigUint::from_u64(1))
        } else {
            ExactNonNegRational::new(mantissa, BigUint::pow10(exp_mag))
        };

        Ok(Self {
            display: if display == 0.0 { 0.0 } else { display },
            exact,
        })
    }

    #[cfg(test)]
    pub fn from_f64(value: f64) -> Result<Self, CompareError> {
        if !value.is_finite() {
            return Err(CompareError::invalid("decimal bound must be finite"));
        }
        if value < 0.0 {
            return Err(CompareError::invalid("decimal bound must be >= 0"));
        }
        let clean = if value == 0.0 { 0.0 } else { value };
        let raw = format!("{clean:e}");
        Self::from_decimal_str(&raw, clean, "decimal_bound")
    }

    #[must_use]
    pub const fn as_f64(&self) -> f64 {
        self.display
    }
}

/// Exact paired delta preserving lossless zero checks, signs, and magnitude
/// ordering for integers, 64-bit ratios, and 128-bit byte-ns ratios so
/// binary floating-point subtraction drift cannot split exact Wilcoxon ties.
#[derive(Clone, Copy, Debug)]
pub(super) enum ExactPairedDelta {
    Int128(i128),
    RatU128 {
        positive: bool,
        abs_num: u128,
        den: u128,
    },
    RatU256 {
        positive: bool,
        abs_num: [u64; 4],
        den: [u64; 4],
    },
    #[cfg(test)]
    Float(f64),
}

impl ExactPairedDelta {
    pub(super) fn is_zero(self) -> bool {
        match self {
            Self::Int128(d) => d == 0,
            Self::RatU128 { abs_num, .. } => abs_num == 0,
            Self::RatU256 { abs_num, .. } => abs_num == [0; 4],
            #[cfg(test)]
            Self::Float(d) => d == 0.0,
        }
    }

    pub(super) fn is_positive(self) -> bool {
        match self {
            Self::Int128(d) => d > 0,
            Self::RatU128 {
                positive, abs_num, ..
            } => abs_num > 0 && positive,
            Self::RatU256 {
                positive, abs_num, ..
            } => abs_num != [0; 4] && positive,
            #[cfg(test)]
            Self::Float(d) => d > 0.0,
        }
    }

    pub(super) fn is_negative(self) -> bool {
        !self.is_zero() && !self.is_positive()
    }

    pub(super) fn cmp_signed(self, other: Self) -> std::cmp::Ordering {
        let sign_rank = |d: Self| -> i8 {
            if d.is_negative() {
                -1
            } else if d.is_positive() {
                1
            } else {
                0
            }
        };
        match sign_rank(self).cmp(&sign_rank(other)) {
            std::cmp::Ordering::Equal => {
                if self.is_negative() {
                    other.cmp_abs(self)
                } else {
                    self.cmp_abs(other)
                }
            }
            ord => ord,
        }
    }

    pub(super) fn to_f64_raw(self, raw_kind: RawMetricKind) -> f64 {
        match self {
            Self::Int128(d) => match raw_kind {
                RawMetricKind::DurationNsMs => (d as f64) / 1_000_000.0,
                RawMetricKind::DurationNsSecs => (d as f64) / 1_000_000_000.0,
                _ => d as f64,
            },
            Self::RatU128 {
                positive,
                abs_num,
                den,
            } => {
                if abs_num == 0 {
                    0.0
                } else {
                    let mag = (abs_num as f64) / (den as f64);
                    if positive { mag } else { -mag }
                }
            }
            Self::RatU256 {
                positive,
                abs_num,
                den,
            } => {
                if abs_num == [0; 4] {
                    0.0
                } else {
                    let mag = u256_to_f64(abs_num) / u256_to_f64(den);
                    if positive { mag } else { -mag }
                }
            }
            #[cfg(test)]
            Self::Float(d) => d,
        }
    }

    pub(super) fn to_f64_display(self, raw_kind: RawMetricKind, unit: MetricUnit) -> f64 {
        match unit {
            MetricUnit::Rate => match self {
                Self::RatU128 {
                    positive,
                    abs_num,
                    den,
                } => {
                    if abs_num == 0 {
                        0.0
                    } else {
                        let mag = match abs_num.checked_mul(100) {
                            Some(scaled) => (scaled as f64) / (den as f64),
                            None => (abs_num as f64) * 100.0 / (den as f64),
                        };
                        if positive { mag } else { -mag }
                    }
                }
                _ => self.to_f64_raw(raw_kind) * 100.0,
            },
            _ => self.to_f64_raw(raw_kind),
        }
    }

    pub(super) fn abs_exact_raw(self, raw_kind: RawMetricKind) -> ExactNonNegRational {
        match self {
            Self::Int128(d) => {
                let scale = match raw_kind {
                    RawMetricKind::DurationNsMs => 1_000_000u64,
                    RawMetricKind::DurationNsSecs => 1_000_000_000u64,
                    _ => 1u64,
                };
                ExactNonNegRational::new(
                    BigUint::from_u128(d.unsigned_abs()),
                    BigUint::from_u64(scale),
                )
            }
            Self::RatU128 { abs_num, den, .. } => {
                ExactNonNegRational::new(BigUint::from_u128(abs_num), BigUint::from_u128(den))
            }
            Self::RatU256 { abs_num, den, .. } => {
                ExactNonNegRational::new(BigUint::from_u256(abs_num), BigUint::from_u256(den))
            }
            #[cfg(test)]
            Self::Float(d) => {
                DecimalBound::from_f64(d.abs())
                    .expect("finite test delta")
                    .exact
            }
        }
    }

    pub(super) fn cmp_abs(self, other: Self) -> std::cmp::Ordering {
        match (self, other) {
            (Self::Int128(a), Self::Int128(b)) => a.unsigned_abs().cmp(&b.unsigned_abs()),
            (
                Self::RatU128 {
                    abs_num: na,
                    den: da,
                    ..
                },
                Self::RatU128 {
                    abs_num: nb,
                    den: db,
                    ..
                },
            ) => RatioPairU128::new(na, da).cmp_valid(RatioPairU128::new(nb, db)),
            (
                Self::RatU256 {
                    abs_num: na,
                    den: da,
                    ..
                },
                Self::RatU256 {
                    abs_num: nb,
                    den: db,
                    ..
                },
            ) => cmp_u256_ratios(na, da, nb, db),
            #[cfg(test)]
            (Self::Float(a), Self::Float(b)) => a.abs().total_cmp(&b.abs()),
            _ => unreachable!("exact paired deltas in one metric share one representation"),
        }
    }
}

fn u256_to_f64(v: [u64; 4]) -> f64 {
    const TWO_64: f64 = 18_446_744_073_709_551_616.0;
    const TWO_128: f64 = TWO_64 * TWO_64;
    const TWO_192: f64 = TWO_128 * TWO_64;
    (v[3] as f64) * TWO_192 + (v[2] as f64) * TWO_128 + (v[1] as f64) * TWO_64 + (v[0] as f64)
}

fn u256_from_mul_u128(a: u128, b: u128) -> [u64; 4] {
    let al = [a as u64, (a >> 64) as u64];
    let bl = [b as u64, (b >> 64) as u64];
    let mut out = [0u64; 4];
    for i in 0..2 {
        let mut carry = 0u128;
        for j in 0..2 {
            let prod = u128::from(al[i]) * u128::from(bl[j]) + u128::from(out[i + j]) + carry;
            out[i + j] = prod as u64;
            carry = prod >> 64;
        }
        out[i + 2] = carry as u64;
    }
    out
}

fn u256_cmp(a: [u64; 4], b: [u64; 4]) -> std::cmp::Ordering {
    for idx in (0..4).rev() {
        match a[idx].cmp(&b[idx]) {
            std::cmp::Ordering::Equal => {}
            ord => return ord,
        }
    }
    std::cmp::Ordering::Equal
}

fn u256_sub(larger: [u64; 4], smaller: [u64; 4]) -> [u64; 4] {
    let mut out = [0u64; 4];
    let mut borrow = 0u64;
    for i in 0..4 {
        let (d1, b1) = larger[i].overflowing_sub(smaller[i]);
        let (d2, b2) = d1.overflowing_sub(borrow);
        out[i] = d2;
        borrow = u64::from(b1 || b2);
    }
    out
}

fn u512_from_mul_u256(a: [u64; 4], b: [u64; 4]) -> [u64; 8] {
    let mut out = [0u64; 8];
    for i in 0..4 {
        let mut carry = 0u128;
        for j in 0..4 {
            let prod = u128::from(a[i]) * u128::from(b[j]) + u128::from(out[i + j]) + carry;
            out[i + j] = prod as u64;
            carry = prod >> 64;
        }
        out[i + 4] = carry as u64;
    }
    out
}

fn cmp_u256_ratios(na: [u64; 4], da: [u64; 4], nb: [u64; 4], db: [u64; 4]) -> std::cmp::Ordering {
    let lhs = u512_from_mul_u256(na, db);
    let rhs = u512_from_mul_u256(nb, da);
    for idx in (0..8).rev() {
        match lhs[idx].cmp(&rhs[idx]) {
            std::cmp::Ordering::Equal => {}
            ord => return ord,
        }
    }
    std::cmp::Ordering::Equal
}

pub(super) fn build_exact_paired_deltas(
    base: &RawPerSeedValues,
    cand: &RawPerSeedValues,
) -> Option<Vec<ExactPairedDelta>> {
    match (base, cand) {
        (RawPerSeedValues::U64(bs), RawPerSeedValues::U64(cs)) if bs.len() == cs.len() => {
            let mut out = Vec::with_capacity(bs.len());
            for (&b, &c) in bs.iter().zip(cs.iter()) {
                let (Some(bv), Some(cv)) = (b, c) else {
                    return None;
                };
                out.push(ExactPairedDelta::Int128(i128::from(cv) - i128::from(bv)));
            }
            Some(out)
        }
        (RawPerSeedValues::RatioU64(bs), RawPerSeedValues::RatioU64(cs))
            if bs.len() == cs.len() =>
        {
            let mut out = Vec::with_capacity(bs.len());
            for (&b, &c) in bs.iter().zip(cs.iter()) {
                if b.denominator == 0 || c.denominator == 0 {
                    return None;
                }
                let c_cross = u128::from(c.numerator) * u128::from(b.denominator);
                let b_cross = u128::from(b.numerator) * u128::from(c.denominator);
                let den = u128::from(c.denominator) * u128::from(b.denominator);
                out.push(ExactPairedDelta::RatU128 {
                    positive: c_cross > b_cross,
                    abs_num: c_cross.abs_diff(b_cross),
                    den,
                });
            }
            Some(out)
        }
        (RawPerSeedValues::RatioU128(bs), RawPerSeedValues::RatioU128(cs))
            if bs.len() == cs.len() =>
        {
            let mut out = Vec::with_capacity(bs.len());
            for (&b, &c) in bs.iter().zip(cs.iter()) {
                if b.denominator == 0 || c.denominator == 0 {
                    return None;
                }
                let c_cross = u256_from_mul_u128(c.numerator, b.denominator);
                let b_cross = u256_from_mul_u128(b.numerator, c.denominator);
                let den = u256_from_mul_u128(c.denominator, b.denominator);
                let (positive, abs_num) = match u256_cmp(c_cross, b_cross) {
                    std::cmp::Ordering::Greater => (true, u256_sub(c_cross, b_cross)),
                    std::cmp::Ordering::Less => (false, u256_sub(b_cross, c_cross)),
                    std::cmp::Ordering::Equal => (false, [0; 4]),
                };
                out.push(ExactPairedDelta::RatU256 {
                    positive,
                    abs_num,
                    den,
                });
            }
            Some(out)
        }
        _ => None,
    }
}

pub(super) fn exact_baseline_median(
    raw: &RawPerSeedValues,
    raw_kind: RawMetricKind,
) -> Option<ExactNonNegRational> {
    match raw {
        RawPerSeedValues::U64(vals) if !vals.is_empty() => {
            let mut present = Vec::with_capacity(vals.len());
            for &v in vals {
                present.push(v?);
            }
            present.sort_unstable();
            let med = present[nearest_rank_index(present.len(), 50)];
            let scale = match raw_kind {
                RawMetricKind::DurationNsMs => 1_000_000u64,
                RawMetricKind::DurationNsSecs => 1_000_000_000u64,
                _ => 1u64,
            };
            Some(ExactNonNegRational::new(
                BigUint::from_u64(med),
                BigUint::from_u64(scale),
            ))
        }
        RawPerSeedValues::RatioU64(vals) if !vals.is_empty() => {
            if vals.iter().any(|p| p.denominator == 0) {
                return None;
            }
            let mut sorted = vals.clone();
            sorted.sort_by(|a, b| {
                (u128::from(a.numerator) * u128::from(b.denominator))
                    .cmp(&(u128::from(b.numerator) * u128::from(a.denominator)))
            });
            let med = sorted[nearest_rank_index(sorted.len(), 50)];
            Some(ExactNonNegRational::new(
                BigUint::from_u64(med.numerator),
                BigUint::from_u64(med.denominator),
            ))
        }
        RawPerSeedValues::RatioU128(vals) if !vals.is_empty() => {
            if vals.iter().any(|p| p.denominator == 0) {
                return None;
            }
            let mut sorted = vals.clone();
            sorted.sort_by(|a, b| a.cmp_valid(*b));
            let med = sorted[nearest_rank_index(sorted.len(), 50)];
            Some(ExactNonNegRational::new(
                BigUint::from_u128(med.numerator),
                BigUint::from_u128(med.denominator),
            ))
        }
        _ => None,
    }
}
