//! Integer counters and exact ranks drive decisions. Percentages and rank
//! sums are converted to floating point only for display or probability.

use collective_runtime::{ChaCha20Rng, DeterministicRng};
use serde::Serialize;

use crate::schedule::REPETITIONS;

pub const ANALYSIS_SEED: u64 = 334;
pub const RESAMPLES: usize = 10_000;
pub type Samples = [u64; REPETITIONS as usize];

fn rank(n: usize, percent: usize) -> usize {
    (n * percent).div_ceil(100) - 1
}

pub fn percentiles(values: &[u64]) -> (u64, u64) {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    (
        sorted[rank(sorted.len(), 50)],
        sorted[rank(sorted.len(), 95)],
    )
}

#[derive(Debug, Serialize)]
pub struct Spread<T> {
    pub p25: T,
    pub median: T,
    pub p75: T,
    pub p95: T,
    pub worst: T,
    pub worst_seed: usize,
}

impl<T: Copy + Ord> Spread<T> {
    pub fn new(values: &[T], higher_is_better: bool) -> Self {
        let mut sorted = values.to_vec();
        sorted.sort_unstable();
        let worst = if higher_is_better {
            sorted[0]
        } else {
            sorted[sorted.len() - 1]
        };
        Self {
            p25: sorted[rank(sorted.len(), 25)],
            median: sorted[rank(sorted.len(), 50)],
            p75: sorted[rank(sorted.len(), 75)],
            p95: sorted[rank(sorted.len(), 95)],
            worst,
            worst_seed: 1 + values.iter().position(|v| *v == worst).unwrap(),
        }
    }
}

/// Median of paired ratios, not a ratio of medians. Equal zeros are neutral;
/// positive cost against zero is an unbounded increase, never a discarded pair.
fn median_ratio(candidate: &Samples, rival: &Samples, reduction: bool) -> (u64, u64) {
    let mut pairs: Vec<_> = candidate
        .iter()
        .zip(rival)
        .map(|(&a, &b)| if a == 0 && b == 0 { (1, 1) } else { (a, b) })
        .collect();
    pairs.sort_unstable_by(|&(a, b), &(c, d)| {
        let order = (u128::from(a) * u128::from(d)).cmp(&(u128::from(c) * u128::from(b)));
        if reduction { order.reverse() } else { order }
    });
    pairs[rank(pairs.len(), 50)]
}

fn differences(a: &Samples, b: &Samples) -> Vec<i128> {
    a.iter()
        .zip(b)
        .map(|(&a, &b)| i128::from(a) - i128::from(b))
        .collect()
}

#[derive(Debug, Serialize)]
pub struct Change {
    pub delta: Spread<i128>,
    pub median_percent: Option<f64>,
    pub over_ten_percent: bool,
}

/// Positive means an increase, including for protected minus control.
pub fn change(candidate: &Samples, baseline: &Samples, higher_is_better: bool) -> Change {
    let (a, b) = median_ratio(candidate, baseline, false);
    Change {
        delta: Spread::new(&differences(candidate, baseline), higher_is_better),
        median_percent: (b != 0).then(|| (i128::from(a) - i128::from(b)) as f64 * 100.0 / b as f64),
        over_ten_percent: u128::from(a) * 10 > u128::from(b) * 11,
    }
}

#[derive(Debug, Serialize)]
pub struct Primary {
    pub median_reduction_ns: i128,
    pub median_reduction_percent: Option<f64>,
    pub ci95_ns: [i128; 2],
    pub wilcoxon: Wilcoxon,
    pub qualifies: bool,
}

/// Use positive *reductions* for both practical thresholds. With even n the
/// nearest-rank median of -x need not equal the negative of the median of x.
pub fn primary(candidate: &Samples, rival: &Samples) -> Primary {
    let reductions = differences(rival, candidate);
    let median = Spread::new(&reductions, true).median;
    let (a, b) = median_ratio(candidate, rival, true);
    let ci95_ns = bootstrap(&reductions);
    let wilcoxon = signed_rank(&reductions);
    let qualifies = median >= 5_000_000
        && b != 0
        && u128::from(a) * 10 <= u128::from(b) * 9
        && ci95_ns[0] > 0
        && wilcoxon.p_two_sided < 0.05
        && wilcoxon.w_plus > wilcoxon.w_minus;
    Primary {
        median_reduction_ns: median,
        median_reduction_percent: (b != 0)
            .then(|| (i128::from(b) - i128::from(a)) as f64 * 100.0 / b as f64),
        ci95_ns,
        wilcoxon,
        qualifies,
    }
}

fn bootstrap(deltas: &[i128]) -> [i128; 2] {
    if deltas.iter().all(|&x| x == deltas[0]) {
        return [deltas[0]; 2];
    }
    let mut rng = ChaCha20Rng::from_seed_u64(ANALYSIS_SEED);
    let mut sample = vec![0; deltas.len()];
    let mut medians = Vec::with_capacity(RESAMPLES);
    for _ in 0..RESAMPLES {
        for value in &mut sample {
            *value = deltas[rng.gen_range_usize(0, deltas.len())];
        }
        medians.push(*sample.select_nth_unstable(rank(deltas.len(), 50)).1);
    }
    medians.sort_unstable();
    [25, 975].map(|p| medians[(p * RESAMPLES).div_ceil(1000) - 1])
}

#[derive(Debug, Serialize)]
pub struct Wilcoxon {
    method: &'static str,
    nonzero_pairs: usize,
    w_plus: f64,
    w_minus: f64,
    p_two_sided: f64,
}

/// Omit exact zeros. Double the midranks to keep ties integral, including in
/// the conditional permutation distribution. The 30-pair trial is always exact.
fn signed_rank(deltas: &[i128]) -> Wilcoxon {
    let mut nonzero: Vec<_> = deltas.iter().copied().filter(|&x| x != 0).collect();
    nonzero.sort_unstable_by_key(|x| x.unsigned_abs());
    let mut ranks = Vec::with_capacity(nonzero.len());
    let mut plus = 0;
    let mut minus = 0;
    for tie in nonzero.chunk_by(|a, b| a.unsigned_abs() == b.unsigned_abs()) {
        let rank = 2 * ranks.len() + tie.len() + 1;
        for &delta in tie {
            ranks.push(rank);
            if delta > 0 {
                plus += rank
            } else {
                minus += rank
            }
        }
    }
    let (method, p_two_sided) = if ranks.len() <= 64 {
        let tail = plus.min(minus);
        let mut counts = vec![0u128; tail + 1];
        counts[0] = 1;
        for &r in &ranks {
            for i in (r..=tail).rev() {
                counts[i] += counts[i - r];
            }
        }
        let two_tails = 2 * counts.into_iter().sum::<u128>();
        let outcomes = 1u128 << ranks.len();
        ("exact", two_tails.min(outcomes) as f64 / outcomes as f64)
    } else {
        // Var(W+) = sum(midrank^2)/4. In doubled units this accounts
        // for ties directly; subtract half a rank for continuity.
        let squares: f64 = ranks.iter().map(|&r| (r as f64).powi(2)).sum();
        let z = plus.abs_diff(minus).saturating_sub(2) as f64 / squares.sqrt();
        ("normal", erfc(z / std::f64::consts::SQRT_2))
    };
    Wilcoxon {
        method,
        nonzero_pairs: ranks.len(),
        w_plus: plus as f64 / 2.0,
        w_minus: minus as f64 / 2.0,
        p_two_sided,
    }
}

// Abramowitz & Stegun 7.1.26, as in the simulator's large-sample fallback.
fn erfc(x: f64) -> f64 {
    if x == 0.0 {
        return 1.0;
    }
    let t = 1.0 / (1.0 + 0.327_591_1 * x);
    let poly = t
        * (0.254_829_592
            + t * (-0.284_496_736
                + t * (1.421_413_741 + t * (-1.453_152_027 + t * 1.061_405_429))));
    poly * (-x * x).exp()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nearest_rank_and_paired_changes_do_not_average_or_pool() {
        let values: Vec<_> = (1..=100).rev().collect();
        assert_eq!(percentiles(&values), (50, 95));
        assert_eq!(percentiles(&[1, 10, 7, 4]), (4, 10));
        let candidate = std::array::from_fn(|i| [12, 87, 93][i % 3]);
        let rival = std::array::from_fn(|i| [10, 100, 90][i % 3]);
        let paired = change(&candidate, &rival, false);
        assert_eq!(paired.delta.median, 2);
        assert_eq!(paired.delta.worst_seed, 3);
        assert_eq!(change(&candidate, &rival, true).delta.worst_seed, 2);
        assert!(!paired.over_ten_percent);
        assert!(change(&[1; 30], &[0; 30], false).over_ten_percent);
        assert_eq!(change(&[0; 30], &[0; 30], false).median_percent, Some(0.0));
        let large = 1_000_000_000_000_000_000;
        assert!(!change(&[11 * large; 30], &[10 * large; 30], false).over_ten_percent);
        assert!(change(&[11 * large + 1; 30], &[10 * large; 30], false).over_ten_percent);
    }

    #[test]
    fn paired_bootstrap_is_reproducible_on_nonconstant_differences() {
        let deltas: Vec<_> = (-14..=15).collect();
        let bounds = bootstrap(&deltas);
        assert_eq!(bootstrap(&deltas), bounds);
        assert_eq!(bounds, [-5, 5]);
    }

    #[test]
    fn a_practical_reduction_needs_both_significance_checks() {
        let rival = [50_000_000; 30];
        let mut candidate = [40_000_000; 30];
        candidate[..10].fill(51_000_000);
        let uncertain_median = primary(&candidate, &rival);
        assert!(uncertain_median.wilcoxon.p_two_sided < 0.05);
        assert!(uncertain_median.ci95_ns[0] <= 0 && !uncertain_median.qualifies);

        candidate.fill(40_000_000);
        candidate[..8].fill(80_000_000);
        let uncertain_ranks = primary(&candidate, &rival);
        assert!(uncertain_ranks.ci95_ns[0] > 0);
        assert!(uncertain_ranks.wilcoxon.p_two_sided >= 0.05 && !uncertain_ranks.qualifies);
    }

    #[test]
    fn signed_rank_handles_ties_zeros_both_tails_and_large_samples() {
        let ties = signed_rank(&[0, 1, -1, 2, 3]);
        assert_eq!((ties.w_plus, ties.w_minus), (8.5, 1.5));
        assert_eq!(ties.p_two_sided, 6.0 / 16.0);
        assert_eq!(signed_rank(&[0; 30]).p_two_sided, 1.0);
        assert_eq!(signed_rank(&[-2; 30]).p_two_sided, 2f64.powi(-29));
        let mut large = [1; 65];
        large[..25].fill(-1);
        let normal = signed_rank(&large);
        assert_eq!(normal.method, "normal");
        assert!((0.063..0.064).contains(&normal.p_two_sided));
    }
}
