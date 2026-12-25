//! Exact integer percentile, ratio, duration, and scalar summary types for
//! ADR 0008 scorecard aggregation.
//!
//! All percentile indexing, censoring checks, and across-seed ordering use
//! exact integer arithmetic (`u64`/`u128` with 256-bit cross-multiplication)
//! so scores repeat bit-for-bit across CPUs and separate OS processes.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use crate::json::JsonValue;

use super::{BYTES_PER_DECIMAL_GB, NANOS_PER_DAY, NANOS_PER_SEC};

/// Compute exact nearest-rank percentile `p` in `1..=100` over a slice of
/// `u64` values (sorted internally ascending).
///
/// Per ADR 0008: for `N` values sorted ascending `x[1] <= ... <= x[N]` and
/// `p in (0, 100]`, selects `x[ceil((p / 100) * N)]` using exact integer
/// arithmetic. Returns `None` when `values` is empty.
#[must_use]
pub fn nearest_rank_u64(values: &[u64], p: u8) -> Option<u64> {
    assert!((1..=100).contains(&p), "percentile p must be in 1..=100");
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let idx = nearest_rank_index(sorted.len(), p);
    Some(sorted[idx])
}

/// Return the 0-based index selected by nearest-rank percentile `p` in
/// `1..=100` for `len > 0` sorted elements.
#[must_use]
pub fn nearest_rank_index(len: usize, p: u8) -> usize {
    assert!(len > 0, "nearest_rank_index requires len > 0");
    assert!((1..=100).contains(&p), "percentile p must be in 1..=100");
    let rank_1based = ((u128::from(p) * (len as u128)).div_ceil(100)) as usize;
    rank_1based.clamp(1, len) - 1
}

/// Exact integer check for ADR 0008 latency censoring: returns `true` iff
/// `read_success_rate < p / 100` (or `eligible == 0`).
#[must_use]
pub const fn is_percentile_censored(verified: u64, eligible: u64, p: u8) -> bool {
    if eligible == 0 {
        return true;
    }
    (verified as u128) * 100 < (p as u128) * (eligible as u128)
}

/// Convert exact integer nanoseconds to floating-point milliseconds for
/// display alongside raw integer nanosecond fields.
#[must_use]
pub fn nanos_to_ms(ns: u64) -> f64 {
    (ns as f64) / 1_000_000.0
}

/// Convert exact integer nanoseconds to floating-point virtual seconds for
/// display alongside raw integer nanosecond fields.
#[must_use]
pub fn nanos_to_secs(ns: u64) -> f64 {
    (ns as f64) / (NANOS_PER_SEC as f64)
}

/// Convert exact integer nanoseconds to floating-point virtual days.
#[must_use]
pub fn nanos_to_days(ns: u64) -> f64 {
    (ns as f64) / (NANOS_PER_DAY as f64)
}

/// Convert exact integer bytes to decimal gigabytes (`1 GB = 10^9 bytes`,
/// ADR 0008).
#[must_use]
pub fn bytes_to_decimal_gb(bytes: u64) -> f64 {
    (bytes as f64) / BYTES_PER_DECIMAL_GB
}

/// Across-seed latency summary (`median`, `p25`, `p75`, `worst`) with exact
/// raw integer nanosecond fields and censoring flags.
#[derive(Clone, Debug, PartialEq)]
pub struct LatencyMetricSummary {
    pub median_ns: Option<u64>,
    pub p25_ns: Option<u64>,
    pub p75_ns: Option<u64>,
    pub worst_ns: Option<u64>,
    pub censored: bool,
    pub unmeasurable: bool,
    pub per_seed_ns: Vec<Option<u64>>,
    pub per_seed_censored: Vec<bool>,
}

impl LatencyMetricSummary {
    /// Summarize per-seed latency values (lower is better; `None` sorts as
    /// `+infinity` so an unmeasurable seed always surfaces in `worst`).
    #[must_use]
    pub fn from_per_seed(per_seed_ns: Vec<Option<u64>>, per_seed_censored: Vec<bool>) -> Self {
        assert_eq!(per_seed_ns.len(), per_seed_censored.len());
        let mut sorted = per_seed_ns.clone();
        sorted.sort_by(|a, b| match (a, b) {
            (Some(x), Some(y)) => x.cmp(y),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        });

        let (p25_ns, median_ns, p75_ns, worst_ns) = if sorted.is_empty() {
            (None, None, None, None)
        } else {
            let n = sorted.len();
            (
                sorted[nearest_rank_index(n, 25)],
                sorted[nearest_rank_index(n, 50)],
                sorted[nearest_rank_index(n, 75)],
                sorted[n - 1],
            )
        };

        let censored = per_seed_censored.iter().any(|&c| c) || median_ns.is_none();
        let unmeasurable = median_ns.is_none();

        Self {
            median_ns,
            p25_ns,
            p75_ns,
            worst_ns,
            censored,
            unmeasurable,
            per_seed_ns,
            per_seed_censored,
        }
    }

    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        let mut obj = BTreeMap::new();
        obj.insert("censored".to_owned(), JsonValue::Bool(self.censored));
        obj.insert(
            "median".to_owned(),
            JsonValue::opt_float(self.median_ns.map(nanos_to_ms)),
        );
        obj.insert("median_ns".to_owned(), JsonValue::opt_uint(self.median_ns));
        obj.insert(
            "p25".to_owned(),
            JsonValue::opt_float(self.p25_ns.map(nanos_to_ms)),
        );
        obj.insert("p25_ns".to_owned(), JsonValue::opt_uint(self.p25_ns));
        obj.insert(
            "p75".to_owned(),
            JsonValue::opt_float(self.p75_ns.map(nanos_to_ms)),
        );
        obj.insert("p75_ns".to_owned(), JsonValue::opt_uint(self.p75_ns));
        obj.insert(
            "per_seed_censored".to_owned(),
            JsonValue::Array(
                self.per_seed_censored
                    .iter()
                    .copied()
                    .map(JsonValue::Bool)
                    .collect(),
            ),
        );
        obj.insert(
            "per_seed_ns".to_owned(),
            JsonValue::Array(
                self.per_seed_ns
                    .iter()
                    .copied()
                    .map(JsonValue::opt_uint)
                    .collect(),
            ),
        );
        obj.insert(
            "unmeasurable".to_owned(),
            JsonValue::Bool(self.unmeasurable),
        );
        obj.insert(
            "worst".to_owned(),
            JsonValue::opt_float(self.worst_ns.map(nanos_to_ms)),
        );
        obj.insert("worst_ns".to_owned(), JsonValue::opt_uint(self.worst_ns));
        JsonValue::Object(obj)
    }
}

/// Exact integer ratio `(numerator, denominator)` used for deterministic
/// across-seed ordering without floating-point drift.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RatioPair {
    pub numerator: u64,
    pub denominator: u64,
}

impl RatioPair {
    #[must_use]
    pub const fn new(numerator: u64, denominator: u64) -> Self {
        Self {
            numerator,
            denominator,
        }
    }

    #[must_use]
    pub fn as_f64(self) -> Option<f64> {
        if self.denominator == 0 {
            None
        } else {
            Some((self.numerator as f64) / (self.denominator as f64))
        }
    }

    pub(super) fn cmp_valid(self, other: Self) -> Ordering {
        let lhs = u128::from(self.numerator) * u128::from(other.denominator);
        let rhs = u128::from(other.numerator) * u128::from(self.denominator);
        lhs.cmp(&rhs)
    }
}

/// Across-seed summary for a ratio metric (`read_success_rate`,
/// `read_bandwidth_amplification`, or `local_hit_rate`).
#[derive(Clone, Debug, PartialEq)]
pub struct RatioMetricSummary {
    pub median: Option<f64>,
    pub p25: Option<f64>,
    pub p75: Option<f64>,
    pub worst: Option<f64>,
    pub unmeasurable: bool,
    pub per_seed_pairs: Vec<RatioPair>,
}

impl RatioMetricSummary {
    /// Summarize a **higher-is-better** ratio (such as `read_success_rate`).
    /// Undefined ratios (`denominator == 0`) sort as `-infinity` (worst).
    #[must_use]
    pub fn higher_is_better(per_seed_pairs: Vec<RatioPair>) -> Self {
        let mut sorted: Vec<Option<RatioPair>> = per_seed_pairs
            .iter()
            .copied()
            .map(|p| (p.denominator > 0).then_some(p))
            .collect();
        sorted.sort_by(|a, b| match (a, b) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
            (Some(x), Some(y)) => x.cmp_valid(*y),
        });

        let (p25, median, p75, worst) = if sorted.is_empty() {
            (None, None, None, None)
        } else {
            let n = sorted.len();
            (
                sorted[nearest_rank_index(n, 25)].and_then(RatioPair::as_f64),
                sorted[nearest_rank_index(n, 50)].and_then(RatioPair::as_f64),
                sorted[nearest_rank_index(n, 75)].and_then(RatioPair::as_f64),
                sorted[0].and_then(RatioPair::as_f64),
            )
        };

        Self {
            median,
            p25,
            p75,
            worst,
            unmeasurable: median.is_none(),
            per_seed_pairs,
        }
    }

    /// Summarize a **lower-is-better** ratio (such as
    /// `read_bandwidth_amplification`). Undefined ratios (`denominator == 0`)
    /// sort as `+infinity` (worst).
    #[must_use]
    pub fn lower_is_better(per_seed_pairs: Vec<RatioPair>) -> Self {
        let mut sorted: Vec<Option<RatioPair>> = per_seed_pairs
            .iter()
            .copied()
            .map(|p| (p.denominator > 0).then_some(p))
            .collect();
        sorted.sort_by(|a, b| match (a, b) {
            (None, None) => Ordering::Equal,
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (Some(x), Some(y)) => x.cmp_valid(*y),
        });

        let (p25, median, p75, worst) = if sorted.is_empty() {
            (None, None, None, None)
        } else {
            let n = sorted.len();
            (
                sorted[nearest_rank_index(n, 25)].and_then(RatioPair::as_f64),
                sorted[nearest_rank_index(n, 50)].and_then(RatioPair::as_f64),
                sorted[nearest_rank_index(n, 75)].and_then(RatioPair::as_f64),
                sorted[n - 1].and_then(RatioPair::as_f64),
            )
        };

        Self {
            median,
            p25,
            p75,
            worst,
            unmeasurable: median.is_none(),
            per_seed_pairs,
        }
    }

    #[must_use]
    pub fn to_json_map(&self, per_seed_field: &str) -> BTreeMap<String, JsonValue> {
        let mut obj = BTreeMap::new();
        obj.insert("median".to_owned(), JsonValue::opt_float(self.median));
        obj.insert("p25".to_owned(), JsonValue::opt_float(self.p25));
        obj.insert("p75".to_owned(), JsonValue::opt_float(self.p75));
        obj.insert(
            per_seed_field.to_owned(),
            JsonValue::Array(
                self.per_seed_pairs
                    .iter()
                    .map(|p| {
                        JsonValue::Array(vec![
                            JsonValue::uint(p.numerator),
                            JsonValue::uint(p.denominator),
                        ])
                    })
                    .collect(),
            ),
        );
        obj.insert(
            "unmeasurable".to_owned(),
            JsonValue::Bool(self.unmeasurable),
        );
        obj.insert("worst".to_owned(), JsonValue::opt_float(self.worst));
        obj
    }

    #[must_use]
    pub fn to_json(&self, per_seed_field: &str) -> JsonValue {
        JsonValue::Object(self.to_json_map(per_seed_field))
    }
}

/// Exact overflow-free 256-bit product `(hi, lo)` of two `u128` integers.
#[must_use]
const fn mul_u128_wide(x: u128, y: u128) -> (u128, u128) {
    let x_lo = (x as u64) as u128;
    let x_hi = x >> 64;
    let y_lo = (y as u64) as u128;
    let y_hi = y >> 64;

    let lo_lo = x_lo * y_lo;
    let hi_lo = x_hi * y_lo;
    let lo_hi = x_lo * y_hi;
    let hi_hi = x_hi * y_hi;

    let cross = (lo_lo >> 64) + ((hi_lo as u64) as u128) + ((lo_hi as u64) as u128);
    let lo = ((lo_lo as u64) as u128) | (cross << 64);
    let hi = hi_hi + (hi_lo >> 64) + (lo_hi >> 64) + (cross >> 64);
    (hi, lo)
}

/// Exact 128-bit integer ratio `(numerator, denominator)` used for
/// overflow-free across-seed ordering of byte-nanosecond integrals
/// (`storage_gb_per_useful_gb`, `traffic_gb_per_useful_gb`, and
/// `traffic_gb_per_useful_gb_per_day`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RatioPairU128 {
    pub numerator: u128,
    pub denominator: u128,
}

impl RatioPairU128 {
    #[must_use]
    pub const fn new(numerator: u128, denominator: u128) -> Self {
        Self {
            numerator,
            denominator,
        }
    }

    #[must_use]
    pub fn as_f64(self) -> Option<f64> {
        if self.denominator == 0 {
            None
        } else {
            Some((self.numerator as f64) / (self.denominator as f64))
        }
    }

    #[must_use]
    pub const fn cmp_valid(self, other: Self) -> Ordering {
        let lhs = mul_u128_wide(self.numerator, other.denominator);
        let rhs = mul_u128_wide(other.numerator, self.denominator);
        if lhs.0 < rhs.0 {
            Ordering::Less
        } else if lhs.0 > rhs.0 {
            Ordering::Greater
        } else if lhs.1 < rhs.1 {
            Ordering::Less
        } else if lhs.1 > rhs.1 {
            Ordering::Greater
        } else {
            Ordering::Equal
        }
    }
}

/// Across-seed summary for a 128-bit integer ratio metric (`storage_gb_per_useful_gb`,
/// `traffic_gb_per_useful_gb`, `traffic_gb_per_useful_gb_per_day`).
#[derive(Clone, Debug, PartialEq)]
pub struct WideRatioMetricSummary {
    pub median: Option<f64>,
    pub p25: Option<f64>,
    pub p75: Option<f64>,
    pub worst: Option<f64>,
    pub unmeasurable: bool,
    pub per_seed_pairs: Vec<RatioPairU128>,
}

impl WideRatioMetricSummary {
    /// Summarize a **lower-is-better** 128-bit ratio. Undefined ratios
    /// (`denominator == 0`) sort as `+infinity` (worst).
    #[must_use]
    pub fn lower_is_better(per_seed_pairs: Vec<RatioPairU128>) -> Self {
        let mut sorted: Vec<Option<RatioPairU128>> = per_seed_pairs
            .iter()
            .copied()
            .map(|p| (p.denominator > 0).then_some(p))
            .collect();
        sorted.sort_by(|a, b| match (a, b) {
            (None, None) => Ordering::Equal,
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (Some(x), Some(y)) => x.cmp_valid(*y),
        });

        let (p25, median, p75, worst) = if sorted.is_empty() {
            (None, None, None, None)
        } else {
            let n = sorted.len();
            (
                sorted[nearest_rank_index(n, 25)].and_then(RatioPairU128::as_f64),
                sorted[nearest_rank_index(n, 50)].and_then(RatioPairU128::as_f64),
                sorted[nearest_rank_index(n, 75)].and_then(RatioPairU128::as_f64),
                sorted[n - 1].and_then(RatioPairU128::as_f64),
            )
        };

        Self {
            median,
            p25,
            p75,
            worst,
            unmeasurable: median.is_none(),
            per_seed_pairs,
        }
    }

    #[must_use]
    pub fn to_json_map(&self, per_seed_field: &str) -> BTreeMap<String, JsonValue> {
        let mut obj = BTreeMap::new();
        obj.insert("median".to_owned(), JsonValue::opt_float(self.median));
        obj.insert("p25".to_owned(), JsonValue::opt_float(self.p25));
        obj.insert("p75".to_owned(), JsonValue::opt_float(self.p75));
        obj.insert(
            per_seed_field.to_owned(),
            JsonValue::Array(
                self.per_seed_pairs
                    .iter()
                    .map(|p| {
                        JsonValue::Array(vec![
                            JsonValue::uint128(p.numerator),
                            JsonValue::uint128(p.denominator),
                        ])
                    })
                    .collect(),
            ),
        );
        obj.insert(
            "unmeasurable".to_owned(),
            JsonValue::Bool(self.unmeasurable),
        );
        obj.insert("worst".to_owned(), JsonValue::opt_float(self.worst));
        obj
    }

    #[must_use]
    pub fn to_json(&self, per_seed_field: &str) -> JsonValue {
        JsonValue::Object(self.to_json_map(per_seed_field))
    }
}

/// Across-seed duration summary displayed in virtual seconds (`median`, `p25`,
/// `p75`, `worst`) alongside exact raw integer nanoseconds (`*_ns`).
#[derive(Clone, Debug, PartialEq)]
pub struct DurationSecondsMetricSummary {
    pub median_ns: Option<u64>,
    pub p25_ns: Option<u64>,
    pub p75_ns: Option<u64>,
    pub worst_ns: Option<u64>,
    pub unmeasurable: bool,
    pub per_seed_ns: Vec<Option<u64>>,
}

impl DurationSecondsMetricSummary {
    /// Summarize lower-is-better per-seed nanosecond durations (`None` sorts as
    /// `+infinity` so an unrecovered seed always surfaces in `worst`).
    #[must_use]
    pub fn from_per_seed(per_seed_ns: Vec<Option<u64>>) -> Self {
        let mut sorted = per_seed_ns.clone();
        sorted.sort_by(|a, b| match (a, b) {
            (Some(x), Some(y)) => x.cmp(y),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        });

        let (p25_ns, median_ns, p75_ns, worst_ns) = if sorted.is_empty() {
            (None, None, None, None)
        } else {
            let n = sorted.len();
            (
                sorted[nearest_rank_index(n, 25)],
                sorted[nearest_rank_index(n, 50)],
                sorted[nearest_rank_index(n, 75)],
                sorted[n - 1],
            )
        };

        Self {
            median_ns,
            p25_ns,
            p75_ns,
            worst_ns,
            unmeasurable: median_ns.is_none(),
            per_seed_ns,
        }
    }

    #[must_use]
    pub fn to_json_map(&self) -> BTreeMap<String, JsonValue> {
        let mut obj = BTreeMap::new();
        obj.insert(
            "median".to_owned(),
            JsonValue::opt_float(self.median_ns.map(nanos_to_secs)),
        );
        obj.insert("median_ns".to_owned(), JsonValue::opt_uint(self.median_ns));
        obj.insert(
            "p25".to_owned(),
            JsonValue::opt_float(self.p25_ns.map(nanos_to_secs)),
        );
        obj.insert("p25_ns".to_owned(), JsonValue::opt_uint(self.p25_ns));
        obj.insert(
            "p75".to_owned(),
            JsonValue::opt_float(self.p75_ns.map(nanos_to_secs)),
        );
        obj.insert("p75_ns".to_owned(), JsonValue::opt_uint(self.p75_ns));
        obj.insert(
            "per_seed_ns".to_owned(),
            JsonValue::Array(
                self.per_seed_ns
                    .iter()
                    .copied()
                    .map(JsonValue::opt_uint)
                    .collect(),
            ),
        );
        obj.insert(
            "unmeasurable".to_owned(),
            JsonValue::Bool(self.unmeasurable),
        );
        obj.insert(
            "worst".to_owned(),
            JsonValue::opt_float(self.worst_ns.map(nanos_to_secs)),
        );
        obj.insert("worst_ns".to_owned(), JsonValue::opt_uint(self.worst_ns));
        obj
    }
}

/// Across-seed summary for an exact lower-is-better integer count or byte
/// metric (`shards_changed_per_edit_*`, `bytes_sent_per_edit_*`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScalarU64MetricSummary {
    pub median: Option<u64>,
    pub p25: Option<u64>,
    pub p75: Option<u64>,
    pub worst: Option<u64>,
    pub unmeasurable: bool,
    pub per_seed: Vec<Option<u64>>,
}

impl ScalarU64MetricSummary {
    /// Summarize lower-is-better per-seed `u64` values (`None` sorts as
    /// `+infinity` so an unmeasurable/unconverged seed always surfaces in
    /// `worst`).
    #[must_use]
    pub fn from_per_seed(per_seed: Vec<Option<u64>>) -> Self {
        let mut sorted = per_seed.clone();
        sorted.sort_by(|a, b| match (a, b) {
            (Some(x), Some(y)) => x.cmp(y),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        });

        let (p25, median, p75, worst) = if sorted.is_empty() {
            (None, None, None, None)
        } else {
            let n = sorted.len();
            (
                sorted[nearest_rank_index(n, 25)],
                sorted[nearest_rank_index(n, 50)],
                sorted[nearest_rank_index(n, 75)],
                sorted[n - 1],
            )
        };

        Self {
            median,
            p25,
            p75,
            worst,
            unmeasurable: median.is_none(),
            per_seed,
        }
    }

    /// Summarize higher-is-better per-seed `u64` values (`None` sorts as
    /// `-infinity` so the lowest/missing seed always surfaces in `worst`).
    #[must_use]
    pub fn higher_is_better(per_seed: Vec<Option<u64>>) -> Self {
        let mut sorted = per_seed.clone();
        sorted.sort_by(|a, b| match (a, b) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
            (Some(x), Some(y)) => x.cmp(y),
        });

        let (p25, median, p75, worst) = if sorted.is_empty() {
            (None, None, None, None)
        } else {
            let n = sorted.len();
            (
                sorted[nearest_rank_index(n, 25)],
                sorted[nearest_rank_index(n, 50)],
                sorted[nearest_rank_index(n, 75)],
                sorted[0],
            )
        };

        Self {
            median,
            p25,
            p75,
            worst,
            unmeasurable: median.is_none(),
            per_seed,
        }
    }

    #[must_use]
    pub fn to_json_map(&self, per_seed_field: &str, unit: &str) -> BTreeMap<String, JsonValue> {
        let mut obj = BTreeMap::new();
        obj.insert("median".to_owned(), JsonValue::opt_uint(self.median));
        obj.insert("p25".to_owned(), JsonValue::opt_uint(self.p25));
        obj.insert("p75".to_owned(), JsonValue::opt_uint(self.p75));
        obj.insert(
            per_seed_field.to_owned(),
            JsonValue::Array(
                self.per_seed
                    .iter()
                    .copied()
                    .map(JsonValue::opt_uint)
                    .collect(),
            ),
        );
        obj.insert("unit".to_owned(), JsonValue::string(unit));
        obj.insert(
            "unmeasurable".to_owned(),
            JsonValue::Bool(self.unmeasurable),
        );
        obj.insert("worst".to_owned(), JsonValue::opt_uint(self.worst));
        obj
    }
}
