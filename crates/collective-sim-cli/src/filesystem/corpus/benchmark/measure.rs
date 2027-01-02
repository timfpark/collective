//! Real process counters, never simulator time. RSS is a lifetime high-water
//! mark, not an allocation delta. Keep the mark on entry as well as on exit.

use std::time::Instant;

use super::{Error, Json, object};
use crate::scorecard::nearest_rank_u64;

struct Usage {
    cpu_us: u64,
    peak_bytes: u64,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn usage() -> Result<Option<Usage>, Error> {
    use nix::sys::resource::{UsageWho, getrusage};
    use nix::sys::time::TimeValLike;

    let u = getrusage(UsageWho::RUSAGE_SELF)?;
    let cpu_us = u.user_time().num_microseconds() + u.system_time().num_microseconds();
    let rss_unit = if cfg!(target_os = "macos") { 1 } else { 1024 };
    Ok(Some(Usage {
        cpu_us: cpu_us.try_into()?,
        peak_bytes: u64::try_from(u.max_rss())? * rss_unit,
    }))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn usage() -> Result<Option<Usage>, Error> {
    Ok(None)
}

pub(crate) fn peak_rss_bytes() -> Result<Option<u64>, Error> {
    Ok(usage()?.map(|u| u.peak_bytes))
}

pub(crate) fn cpu_us() -> Result<Option<u64>, Error> {
    Ok(usage()?.map(|u| u.cpu_us))
}

pub struct Sample {
    wall_ns: u64,
    pub(crate) cpu_us: Option<u64>,
    peak_before: Option<u64>,
    pub(crate) peak_after: Option<u64>,
}

impl Sample {
    pub fn json(&self) -> Json {
        object([
            ("wall_ns", Json::uint(self.wall_ns)),
            ("cpu_us", Json::opt_uint(self.cpu_us)),
            (
                "process_peak_before_bytes",
                Json::opt_uint(self.peak_before),
            ),
            ("process_peak_rss_bytes", Json::opt_uint(self.peak_after)),
        ])
    }
}

pub fn time<T>(run: impl FnOnce() -> Result<T, Error>) -> Result<(T, Sample), Error> {
    let before = usage()?;
    let start = Instant::now();
    let result = run()?;
    let wall_ns = start.elapsed().as_nanos().try_into()?;
    let after = usage()?;
    let cpu_us = match (&before, &after) {
        (Some(a), Some(b)) => Some(
            b.cpu_us
                .checked_sub(a.cpu_us)
                .ok_or("CPU clock regressed")?,
        ),
        _ => None,
    };
    Ok((
        result,
        Sample {
            wall_ns,
            cpu_us,
            peak_before: before.map(|u| u.peak_bytes),
            peak_after: after.map(|u| u.peak_bytes),
        },
    ))
}

pub(in crate::filesystem::corpus) fn spread(values: &[u64]) -> Json {
    if values.is_empty() {
        return Json::Null;
    }
    object([
        ("min", Json::opt_uint(values.iter().min().copied())),
        ("p50", Json::opt_uint(nearest_rank_u64(values, 50))),
        ("max", Json::opt_uint(values.iter().max().copied())),
    ])
}

pub(super) fn summary(samples: &[Sample], unit: &str, count: u64) -> Json {
    let wall: Vec<_> = samples.iter().map(|s| s.wall_ns).collect();
    let cpu: Vec<_> = samples.iter().filter_map(|s| s.cpu_us).collect();
    let elapsed = wall.iter().sum::<u64>();
    let rate = (elapsed != 0).then(|| samples.len() as f64 * 1e9 / elapsed as f64);
    object([
        (
            "samples",
            Json::Array(samples.iter().map(Sample::json).collect()),
        ),
        ("wall_ns", spread(&wall)),
        ("cpu_us", spread(&cpu)),
        (
            "process_peak_rss_bytes",
            Json::opt_uint(samples.iter().filter_map(|s| s.peak_after).max()),
        ),
        ("operations_per_second", Json::opt_float(rate)),
        ("unit", Json::string(unit)),
        ("units_per_operation", Json::uint(count)),
        (
            "units_per_second",
            Json::opt_float(rate.map(|r| r * count as f64)),
        ),
    ])
}

/// Validate the warmup and every repetition outside the timed interval.
/// Keep only the final answer so an editor can branch from its actual parent.
pub fn repeat<T>(
    repeats: usize,
    unit: &str,
    count: u64,
    run: impl FnMut() -> Result<T, Error>,
    check: impl FnMut(&T) -> Result<(), Error>,
) -> Result<(T, Json), Error> {
    let (result, samples) = checked_samples(repeats, run, check)?;
    Ok((result, summary(&samples, unit, count)))
}

/// Normalize total process time by useful bytes, not encoded or wire bytes.
pub fn repeat_bytes<T>(
    repeats: usize,
    bytes: usize,
    run: impl FnMut() -> Result<T, Error>,
    check: impl FnMut(&T) -> Result<(), Error>,
) -> Result<Json, Error> {
    if bytes == 0 {
        return Err("missing useful byte denominator".into());
    }
    let (_, samples) = checked_samples(repeats, run, check)?;
    let wall: Vec<_> = samples.iter().map(|s| s.wall_ns).collect();
    let cpu: Option<u64> = samples.iter().map(|s| s.cpu_us).sum();
    Ok(object([
        ("timing", summary(&samples, "useful_bytes", bytes as u64)),
        ("wall_ns_p95", Json::opt_uint(nearest_rank_u64(&wall, 95))),
        (
            "cpu_ns_per_useful_byte",
            Json::opt_float(cpu.map(|us| us as f64 * 1000.0 / repeats as f64 / bytes as f64)),
        ),
    ]))
}

fn checked_samples<T>(
    repeats: usize,
    mut run: impl FnMut() -> Result<T, Error>,
    mut check: impl FnMut(&T) -> Result<(), Error>,
) -> Result<(T, Vec<Sample>), Error> {
    check(&run()?)?;
    let mut samples = Vec::with_capacity(repeats);
    for _ in 0..repeats {
        let (result, sample) = time(&mut run)?;
        check(&result)?;
        samples.push(sample);
        if samples.len() == repeats {
            return Ok((result, samples));
        }
    }
    Err("missing benchmark repetitions".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn throughput_counts_all_repetitions_without_turning_unsupported_counters_into_zero() {
        let sample = |wall_ns| Sample {
            wall_ns,
            cpu_us: None,
            peak_before: None,
            peak_after: None,
        };
        let observations = [
            sample(3_000_000_000),
            sample(1_000_000_000),
            sample(2_000_000_000),
        ];
        let report = summary(&observations, "returned_bytes", 100);
        let fields = report.as_object().unwrap();
        assert_eq!(fields["units_per_second"].as_f64(), Some(50.0));
        assert_eq!(
            fields["wall_ns"].as_object().unwrap()["p50"],
            Json::uint(2_000_000_000)
        );
        assert_eq!(fields["cpu_us"], Json::Null);
        assert_eq!(fields["process_peak_rss_bytes"], Json::Null);
        let zero = summary(&[sample(0)], "lookup", 1);
        assert_eq!(
            zero.as_object().unwrap()["operations_per_second"],
            Json::Null
        );
    }
}
