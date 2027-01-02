//! Paired per-seed delta summaries, deterministic ChaCha20 95% bootstrap
//! confidence intervals, exact two-sided paired Wilcoxon signed-rank tests,
//! and diagnostic exact paired sign tests.

use collective_runtime::{ChaCha20Rng, DeterministicRng};
use sha2::{Digest, Sha256};

use crate::scorecard::nearest_rank_index;

use super::exact::{
    DecimalBound, ExactNonNegRational, ExactPairedDelta, build_exact_paired_deltas,
    exact_baseline_median,
};
use super::report_parser::{ParsedMetricData, RawPerSeedValues};
use super::thresholds::MetricThreshold;
use super::{FULL_ADR_MIN_SEEDS, MetricDirection, MetricUnit, RawMetricKind, WILCOXON_ALPHA};

/// Exact 128-bit permutation DP ceiling for the Wilcoxon signed-rank test
/// (covers all PR Smoke `n = 5`, Holdout `n = 10..20`, and Full ADR
/// `n = 20..64` runs with exact mid-rank tie handling; larger `m` uses a
/// tie-corrected normal approximation with continuity correction).
const EXACT_WILCOXON_MAX_NONZERO: usize = 64;

/// Paired per-seed delta summary with deterministic 95% bootstrap CI.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PairedDeltaSummary {
    pub median_delta: f64,
    pub ci95_low: f64,
    pub ci95_high: f64,
}

/// Diagnostic Full ADR (`n >= 20`) paired statistical classification (ADR 0008).
///
/// Classifications are strictly diagnostic annotations and **never** change the
/// `compare` exit code (which is governed exclusively by input/coverage
/// validity, provenance, zero-tolerance safety/determinism invariants, and
/// metric floors).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatisticalClassification {
    /// `n >= 20`, 95% paired bootstrap CI excludes zero on the improving side,
    /// two-sided paired Wilcoxon signed-rank `p < 0.05`, and
    /// `|median_delta_raw| >= max(abs, rel * |baseline_median|)`.
    Improved,
    /// `n >= 20`, 95% paired bootstrap CI excludes zero on the regressing side,
    /// two-sided paired Wilcoxon signed-rank `p < 0.05`, and
    /// `|median_delta_raw| >= max(abs, rel * |baseline_median|)`.
    Regressed,
    /// `n >= 20`, but at least one of CI directionality, Wilcoxon `p < 0.05`,
    /// or practical-effect threshold was not cleared.
    Noise,
    /// Paired deltas exist, but `n < 20` (e.g., PR Smoke `n = 5`); Full ADR
    /// significance gating activates at `n >= 20`.
    InsufficientSeeds,
    /// Paired deltas could not be formed (unpaired seeds or unmeasurable seed).
    NotApplicable,
}

impl StatisticalClassification {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Improved => "IMPROVED",
            Self::Regressed => "REGRESSED",
            Self::Noise => "NOISE",
            Self::InsufficientSeeds => "INSUFFICIENT_SEEDS",
            Self::NotApplicable => "NOT_APPLICABLE",
        }
    }
}

/// Two-sided paired Wilcoxon signed-rank test outcome with explicit zero and
/// tie handling documentation.
///
/// Zero-difference pairs (`delta == 0.0`) are excluded prior to ranking
/// (`zero_handling = "exclude_zeros"`). Equal non-zero magnitudes `|delta|`
/// receive exact average mid-ranks. For `nonzero_count <= 64` (covering all
/// PR Smoke, Holdout, and Full ADR suites), the exact two-sided permutation
/// p-value is computed over the observed mid-rank multiset using exact 128-bit
/// integer dynamic programming (`method = "exact"`,
/// `tie_handling = "midrank_exact"`). For `nonzero_count > 64`, a tie-corrected
/// normal approximation with continuity correction is used.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct WilcoxonTestResult {
    pub nonzero_count: usize,
    pub zero_count: usize,
    pub has_ties: bool,
    pub w_plus: f64,
    pub w_minus: f64,
    pub w_stat: f64,
    pub p_value: f64,
    pub significant: bool,
    pub method: &'static str,
    pub tie_handling: &'static str,
    pub zero_handling: &'static str,
}

/// Exact two-sided paired sign test outcome (**diagnostic only**, never an
/// alternative gate to Wilcoxon `p < 0.05`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SignTestResult {
    pub positive_count: usize,
    pub negative_count: usize,
    pub zero_count: usize,
    pub nonzero_count: usize,
    pub p_value: f64,
}

/// Complete paired statistical diagnostics for one active metric row.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PairedStatisticalChecks {
    pub paired_seed_count: usize,
    pub median_delta_raw: f64,
    pub min_practical_effect_abs: Option<f64>,
    pub min_practical_effect_rel: Option<f64>,
    pub practical_effect_threshold_raw: f64,
    pub ci_excludes_zero_improving: bool,
    pub ci_excludes_zero_regressing: bool,
    pub clears_practical_effect: bool,
    pub wilcoxon: WilcoxonTestResult,
    pub sign_test: SignTestResult,
}

/// Compute exact paired per-seed deltas, deterministic 95% ChaCha20 bootstrap
/// CI, exact two-sided paired Wilcoxon signed-rank test (with exact raw
/// integer/rational tie and zero handling), diagnostic exact paired sign test,
/// practical-effect clearance (`max(abs, rel * |base|)` in raw metric units),
/// and Full ADR (`n >= 20`) diagnostic classification requiring directional
/// agreement between the bootstrap CI and Wilcoxon signed-rank test.
#[allow(clippy::too_many_arguments)]
pub(super) fn compute_paired_statistics(
    baseline: &ParsedMetricData,
    candidate: &ParsedMetricData,
    threshold: &MetricThreshold,
    resamples: usize,
    bootstrap_seed: u64,
    scenario: &str,
    profile: &str,
    dimension: &str,
    metric: &str,
) -> (
    Option<PairedDeltaSummary>,
    Option<PairedStatisticalChecks>,
    StatisticalClassification,
) {
    if baseline.per_seed.is_empty() || baseline.per_seed.len() != candidate.per_seed.len() {
        return (None, None, StatisticalClassification::NotApplicable);
    }

    paired_raw_statistics(
        &baseline.raw_per_seed,
        &candidate.raw_per_seed,
        PairedTest {
            raw_kind: baseline.raw_kind,
            unit: threshold.unit,
            direction: threshold.direction,
            min_abs: threshold.min_practical_effect_abs.as_ref(),
            min_rel: threshold.min_practical_effect_rel.as_ref(),
            resamples,
            bootstrap_seed,
            scenario,
            profile,
            dimension,
            metric,
        },
    )
}

/// The statistical test is independent of floor and target governance.
/// Supplemental workloads can use it without inventing scorecard thresholds.
pub(crate) struct PairedTest<'a> {
    pub raw_kind: RawMetricKind,
    pub unit: MetricUnit,
    pub direction: MetricDirection,
    pub min_abs: Option<&'a DecimalBound>,
    pub min_rel: Option<&'a DecimalBound>,
    pub resamples: usize,
    pub bootstrap_seed: u64,
    pub scenario: &'a str,
    pub profile: &'a str,
    pub dimension: &'a str,
    pub metric: &'a str,
}

pub(crate) fn paired_raw_statistics(
    baseline: &RawPerSeedValues,
    candidate: &RawPerSeedValues,
    test: PairedTest<'_>,
) -> (
    Option<PairedDeltaSummary>,
    Option<PairedStatisticalChecks>,
    StatisticalClassification,
) {
    let Some(exact_deltas) = build_exact_paired_deltas(baseline, candidate) else {
        return (None, None, StatisticalClassification::NotApplicable);
    };

    let Some((paired_delta, median_exact, ci95_low_exact, ci95_high_exact)) =
        compute_paired_delta_from_exact(
            &exact_deltas,
            test.raw_kind,
            test.unit,
            test.resamples,
            test.bootstrap_seed,
            test.scenario,
            test.profile,
            test.dimension,
            test.metric,
        )
    else {
        return (None, None, StatisticalClassification::NotApplicable);
    };

    let n = exact_deltas.len();
    let median_delta_raw = median_exact.to_f64_raw(test.raw_kind);

    let wilcoxon = compute_wilcoxon_from_exact(&exact_deltas);
    let sign_test = compute_sign_test_from_exact(&exact_deltas);

    let abs_median_exact = median_exact.abs_exact_raw(test.raw_kind);
    let base_median_exact =
        exact_baseline_median(baseline, test.raw_kind).unwrap_or_else(ExactNonNegRational::zero);

    let abs_bound_exact = test.min_abs.map(|b| &b.exact);
    let rel_bound_exact = test.min_rel.map(|b| b.exact.mul(&base_median_exact));

    let effective_threshold_exact = match (abs_bound_exact, rel_bound_exact) {
        (Some(abs), Some(rel)) => {
            if abs.cmp_val(&rel).is_ge() {
                abs.clone()
            } else {
                rel
            }
        }
        (Some(abs), None) => abs.clone(),
        (None, Some(rel)) => rel,
        (None, None) => ExactNonNegRational::zero(),
    };

    let practical_effect_threshold_raw = effective_threshold_exact.to_f64();
    let clears_practical_effect = if effective_threshold_exact.is_zero() {
        !median_exact.is_zero()
    } else {
        abs_median_exact.cmp_val(&effective_threshold_exact).is_ge()
    };

    let (ci_excludes_zero_improving, ci_excludes_zero_regressing) = match test.direction {
        MetricDirection::LowerIsBetter => {
            (ci95_high_exact.is_negative(), ci95_low_exact.is_positive())
        }
        MetricDirection::HigherIsBetter => {
            (ci95_low_exact.is_positive(), ci95_high_exact.is_negative())
        }
    };

    // Require Wilcoxon rank-sum direction (`W-` vs `W+`) to agree with the
    // claimed direction so skewed distributions with opposite-sign Wilcoxon
    // significance never misclassify a regression as an improvement.
    let (wilcoxon_improving, wilcoxon_regressing) = match test.direction {
        MetricDirection::LowerIsBetter => (
            wilcoxon.significant && wilcoxon.w_minus > wilcoxon.w_plus,
            wilcoxon.significant && wilcoxon.w_plus > wilcoxon.w_minus,
        ),
        MetricDirection::HigherIsBetter => (
            wilcoxon.significant && wilcoxon.w_plus > wilcoxon.w_minus,
            wilcoxon.significant && wilcoxon.w_minus > wilcoxon.w_plus,
        ),
    };

    let classification = if n < FULL_ADR_MIN_SEEDS {
        StatisticalClassification::InsufficientSeeds
    } else if ci_excludes_zero_improving && wilcoxon_improving && clears_practical_effect {
        StatisticalClassification::Improved
    } else if ci_excludes_zero_regressing && wilcoxon_regressing && clears_practical_effect {
        StatisticalClassification::Regressed
    } else {
        StatisticalClassification::Noise
    };

    let checks = PairedStatisticalChecks {
        paired_seed_count: n,
        median_delta_raw,
        min_practical_effect_abs: test.min_abs.map(DecimalBound::as_f64),
        min_practical_effect_rel: test.min_rel.map(DecimalBound::as_f64),
        practical_effect_threshold_raw,
        ci_excludes_zero_improving,
        ci_excludes_zero_regressing,
        clears_practical_effect,
        wilcoxon,
        sign_test,
    };

    (Some(paired_delta), Some(checks), classification)
}

/// Two-sided paired Wilcoxon signed-rank test on raw paired deltas.
///
/// - **Zero handling:** exact zero deltas are excluded before ranking
///   (`zero_handling = "exclude_zeros"`). If all deltas are zero, returns
///   `p_value = 1.0`.
/// - **Tie handling:** equal non-zero `|d|` values receive exact average
///   mid-ranks (`2 * rank` is always an exact integer).
/// - **p-value:** for `nonzero_count <= 64`, computes the exact two-sided
///   conditional permutation p-value over the observed mid-rank multiset via
///   exact 128-bit integer DP (`method = "exact"`,
///   `tie_handling = "midrank_exact"`). For `nonzero_count > 64`, computes the
///   tie-corrected normal approximation with continuity correction.
#[cfg(test)]
#[must_use]
pub fn compute_wilcoxon_signed_rank(raw_deltas: &[f64]) -> WilcoxonTestResult {
    let exact: Vec<ExactPairedDelta> = raw_deltas
        .iter()
        .copied()
        .map(ExactPairedDelta::Float)
        .collect();
    compute_wilcoxon_from_exact(&exact)
}

pub(super) fn compute_wilcoxon_from_exact(deltas: &[ExactPairedDelta]) -> WilcoxonTestResult {
    let mut nonzero: Vec<ExactPairedDelta> = Vec::with_capacity(deltas.len());
    let mut zero_count = 0usize;
    for &d in deltas {
        if d.is_zero() {
            zero_count += 1;
        } else {
            nonzero.push(d);
        }
    }

    let m = nonzero.len();
    if m == 0 {
        return WilcoxonTestResult {
            nonzero_count: 0,
            zero_count,
            has_ties: false,
            w_plus: 0.0,
            w_minus: 0.0,
            w_stat: 0.0,
            p_value: 1.0,
            significant: false,
            method: "exact",
            tie_handling: "midrank_exact",
            zero_handling: "exclude_zeros",
        };
    }

    nonzero.sort_by(|a, b| a.cmp_abs(*b));

    let mut two_ranks: Vec<usize> = Vec::with_capacity(m);
    let mut two_w_plus: usize = 0;
    let mut two_w_minus: usize = 0;
    let mut has_ties = false;
    let mut tie_group_sizes: Vec<usize> = Vec::new();

    let mut start = 0;
    while start < m {
        let mut end = start + 1;
        while end < m && nonzero[end].cmp_abs(nonzero[start]).is_eq() {
            end += 1;
        }
        let group_len = end - start;
        if group_len > 1 {
            has_ties = true;
            tie_group_sizes.push(group_len);
        }
        // 1-based ranks span (start + 1)..=end, so 2 * average_mid_rank is
        // exact integer `(start + 1) + end`.
        let two_mid_rank = (start + 1) + end;
        for &entry in &nonzero[start..end] {
            two_ranks.push(two_mid_rank);
            if entry.is_positive() {
                two_w_plus += two_mid_rank;
            } else {
                two_w_minus += two_mid_rank;
            }
        }
        start = end;
    }

    let w_plus = (two_w_plus as f64) / 2.0;
    let w_minus = (two_w_minus as f64) / 2.0;
    let two_w_min = two_w_plus.min(two_w_minus);
    let w_stat = (two_w_min as f64) / 2.0;
    let total_two_rank_sum = m * (m + 1);

    let (p_value, method, tie_handling) = if m <= EXACT_WILCOXON_MAX_NONZERO {
        let p = if 2 * two_w_min == total_two_rank_sum {
            1.0
        } else {
            let mut dp = vec![0u128; two_w_min + 1];
            dp[0] = 1;
            for &two_r in &two_ranks {
                if two_r <= two_w_min {
                    for s in (two_r..=two_w_min).rev() {
                        dp[s] += dp[s - two_r];
                    }
                }
            }
            let tail: u128 = dp.into_iter().sum();
            let total_outcomes: u128 = 1u128 << m;
            let two_tail = tail.saturating_mul(2).min(total_outcomes);
            ((two_tail as f64) / (total_outcomes as f64)).clamp(0.0, 1.0)
        };
        (p, "exact", "midrank_exact")
    } else {
        let mf = m as f64;
        let mean = mf * (mf + 1.0) / 4.0;
        let tie_corr: f64 = tie_group_sizes
            .iter()
            .map(|&t| {
                let tf = t as f64;
                (tf * tf * tf - tf) / 48.0
            })
            .sum();
        let variance = mf * (mf + 1.0) * (2.0 * mf + 1.0) / 24.0 - tie_corr;
        let p = if variance <= 0.0 {
            1.0
        } else {
            let z = ((w_stat - mean).abs() - 0.5).max(0.0) / variance.sqrt();
            erfc_approx(z / std::f64::consts::SQRT_2)
        };
        (p, "normal_approx", "midrank_tie_corrected")
    };

    WilcoxonTestResult {
        nonzero_count: m,
        zero_count,
        has_ties,
        w_plus,
        w_minus,
        w_stat,
        p_value,
        significant: p_value < WILCOXON_ALPHA,
        method,
        tie_handling,
        zero_handling: "exclude_zeros",
    }
}

/// Exact two-sided paired sign test on raw paired deltas (diagnostic only).
#[cfg(test)]
#[must_use]
pub fn compute_exact_sign_test(raw_deltas: &[f64]) -> SignTestResult {
    let exact: Vec<ExactPairedDelta> = raw_deltas
        .iter()
        .copied()
        .map(ExactPairedDelta::Float)
        .collect();
    compute_sign_test_from_exact(&exact)
}

fn compute_sign_test_from_exact(deltas: &[ExactPairedDelta]) -> SignTestResult {
    let mut positive_count = 0usize;
    let mut negative_count = 0usize;
    let mut zero_count = 0usize;
    for &d in deltas {
        if d.is_zero() {
            zero_count += 1;
        } else if d.is_positive() {
            positive_count += 1;
        } else {
            negative_count += 1;
        }
    }
    let m = positive_count + negative_count;
    let p_value = if m == 0 {
        1.0
    } else {
        let k = positive_count.min(negative_count);
        if 2 * k == m {
            1.0
        } else if m <= 100 {
            let mut coeff: u128 = 1;
            let mut tail: u128 = 1;
            for i in 1..=k {
                coeff = coeff * ((m - i + 1) as u128) / (i as u128);
                tail += coeff;
            }
            let total: u128 = 1u128 << m;
            let two_tail = tail.saturating_mul(2).min(total);
            ((two_tail as f64) / (total as f64)).clamp(0.0, 1.0)
        } else {
            exact_two_sided_binomial_tail_f64(m, k)
        }
    };

    SignTestResult {
        positive_count,
        negative_count,
        zero_count,
        nonzero_count: m,
        p_value,
    }
}

/// Normalize a positive finite `f64` into `[1.0, 2.0)` while accumulating the
/// exact binary exponent shift into `exp2` (zero rounding error).
fn normalize_mantissa(mut mant: f64, mut exp2: i64) -> (f64, i64) {
    if mant == 0.0 || !mant.is_finite() {
        return (mant, exp2);
    }
    let bits = mant.to_bits();
    let biased_exp = ((bits >> 52) & 0x7ff) as i64;
    if biased_exp == 0 {
        while mant < 1.0 {
            mant *= 2.0;
            exp2 -= 1;
        }
        return (mant, exp2);
    }
    let delta = biased_exp - 1023;
    if delta != 0 {
        let normalized_bits = (bits & !(0x7ffu64 << 52)) | (1023u64 << 52);
        mant = f64::from_bits(normalized_bits);
        exp2 += delta;
    }
    (mant, exp2)
}

/// Multiply `val` by `2^exp2` using exact power-of-2 IEEE 754 scaling,
/// preserving exact subnormal results and cleanly underflowing below `2^-1074`.
fn scale_by_pow2(mut val: f64, mut exp2: i64) -> f64 {
    if val == 0.0 || !val.is_finite() {
        return val;
    }
    while exp2 > 1023 {
        val *= f64::from_bits(2046u64 << 52);
        exp2 -= 1023;
    }
    while exp2 < -1022 {
        val *= f64::from_bits(1u64 << 52);
        exp2 += 1022;
        if val == 0.0 {
            return 0.0;
        }
    }
    let scale = f64::from_bits(((exp2 + 1023) as u64) << 52);
    val * scale
}

/// Numerically stable exact two-sided binomial tail
/// `2 * sum_{i=0..=k} C(m, i) * 2^{-m}` for `2 * k < m` and arbitrarily large
/// `m`, without overflow or normal-approximation drift.
pub(super) fn exact_two_sided_binomial_tail_f64(m: usize, k: usize) -> f64 {
    debug_assert!(2 * k < m);
    // Compute 2 * C(m, k) * 2^{-m} = C(m, k) * 2^{-(m - 1)} in normalized
    // `(mantissa, exp2)` form so intermediate binomial coefficients never
    // overflow `f64::MAX`.
    let mut mant = 1.0_f64;
    let mut exp2 = -(m as i64 - 1);
    for j in 1..=k {
        mant *= (m - k + j) as f64;
        mant /= j as f64;
        (mant, exp2) = normalize_mantissa(mant, exp2);
    }

    // Sum relative tail ratios `r_i = C(m, i) / C(m, k)` backwards from
    // `i = k` down to `0` (`r_k = 1.0`, `r_{i-1} = r_i * i / (m - i + 1)`),
    // which decrease strictly monotonically and never overflow.
    let mut term = 1.0_f64;
    let mut sum = 1.0_f64;
    let mut comp = 0.0_f64;
    for i in (1..=k).rev() {
        term *= (i as f64) / ((m - i + 1) as f64);
        if term == 0.0 || term < sum * 1e-18 {
            break;
        }
        let y = term - comp;
        let t = sum + y;
        comp = (t - sum) - y;
        sum = t;
    }

    mant *= sum;
    (mant, exp2) = normalize_mantissa(mant, exp2);
    scale_by_pow2(mant, exp2).clamp(0.0, 1.0)
}

/// Abramowitz & Stegun 7.1.26 complementary error function approximation
/// (`|error| <= 1.5e-7`) used only for the `m > 64` Wilcoxon normal fallback.
fn erfc_approx(x: f64) -> f64 {
    if x < 0.0 {
        return 2.0 - erfc_approx(-x);
    }
    let t = 1.0 / (1.0 + 0.327_591_1 * x);
    let poly = t
        * (0.254_829_592
            + t * (-0.284_496_736
                + t * (1.421_413_741 + t * (-1.453_152_027 + t * 1.061_405_429))));
    (poly * (-x * x).exp()).clamp(0.0, 1.0)
}

/// Compute the paired per-seed nearest-rank median delta and deterministic
/// 95% ChaCha20 bootstrap CI (`resamples` resamples with replacement) directly
/// on lossless [`ExactPairedDelta`] values, converting to display units only
/// after exact differences, median selection, and resampling complete.
#[allow(clippy::too_many_arguments)]
pub(super) fn compute_paired_delta_from_exact(
    exact_deltas: &[ExactPairedDelta],
    raw_kind: RawMetricKind,
    unit: MetricUnit,
    resamples: usize,
    bootstrap_seed: u64,
    scenario: &str,
    profile: &str,
    dimension: &str,
    metric: &str,
) -> Option<(
    PairedDeltaSummary,
    ExactPairedDelta,
    ExactPairedDelta,
    ExactPairedDelta,
)> {
    if exact_deltas.is_empty() {
        return None;
    }

    let n = exact_deltas.len();
    let median_idx = nearest_rank_index(n, 50);
    let mut sorted_deltas = exact_deltas.to_vec();
    sorted_deltas.sort_by(|a, b| a.cmp_signed(*b));
    let median_exact = sorted_deltas[median_idx];

    // Fast path when all exact paired deltas are identical (exact mathematical
    // equivalence with constant bootstrap resamples).
    if sorted_deltas[0].cmp_signed(sorted_deltas[n - 1]).is_eq() {
        let median_delta = median_exact.to_f64_display(raw_kind, unit);
        return Some((
            PairedDeltaSummary {
                median_delta,
                ci95_low: median_delta,
                ci95_high: median_delta,
            },
            median_exact,
            median_exact,
            median_exact,
        ));
    }

    let mut hasher = Sha256::new();
    hasher.update(b"collective-sim-cli:bootstrap-ci:v1\0");
    hasher.update(bootstrap_seed.to_le_bytes());
    hasher.update(scenario.as_bytes());
    hasher.update(b"\0");
    hasher.update(profile.as_bytes());
    hasher.update(b"\0");
    hasher.update(dimension.as_bytes());
    hasher.update(b"\0");
    hasher.update(metric.as_bytes());
    let seed_bytes: [u8; 32] = hasher.finalize().into();
    let mut rng = ChaCha20Rng::from_seed(seed_bytes);

    let mut boot_medians = Vec::with_capacity(resamples);
    let mut sample = vec![exact_deltas[0]; n];
    for _ in 0..resamples {
        for slot in &mut sample {
            let pick = rng.gen_range_usize(0, n);
            *slot = exact_deltas[pick];
        }
        sample.sort_by(|a, b| a.cmp_signed(*b));
        boot_medians.push(sample[median_idx]);
    }
    boot_medians.sort_by(|a, b| a.cmp_signed(*b));

    let low_idx = nearest_rank_permille_index(resamples, 25);
    let high_idx = nearest_rank_permille_index(resamples, 975);
    let ci95_low_exact = boot_medians[low_idx];
    let ci95_high_exact = boot_medians[high_idx];

    Some((
        PairedDeltaSummary {
            median_delta: median_exact.to_f64_display(raw_kind, unit),
            ci95_low: ci95_low_exact.to_f64_display(raw_kind, unit),
            ci95_high: ci95_high_exact.to_f64_display(raw_kind, unit),
        },
        median_exact,
        ci95_low_exact,
        ci95_high_exact,
    ))
}

fn nearest_rank_permille_index(len: usize, permille: u128) -> usize {
    let rank_1based = ((permille * (len as u128)).div_ceil(1000)) as usize;
    rank_1based.clamp(1, len) - 1
}
