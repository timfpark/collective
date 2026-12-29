//! Phase-local counters and hard trial limits. Engines report high-water
//! marks, not just the (possibly much smaller) post-compaction footprint.

use serde::{Deserialize, Serialize};

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub mod disk;
#[cfg(target_os = "macos")]
mod macos_io;

#[derive(Serialize)]
pub struct Limits {
    pub logical_bytes: u64,
    pub disk_bytes: u64,
    pub cache_bytes: u64,
    pub rss_bytes: u64,
    pub phase_ns: u64,
}

pub const LIMITS: Limits = Limits {
    logical_bytes: 512 << 20,
    disk_bytes: 1 << 30,
    cache_bytes: 64 << 20,
    rss_bytes: 512 << 20,
    phase_ns: 120_000_000_000,
};

/// Record codes, never backend messages, filenames, payloads or credentials.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Failure {
    Protection,
    Durability,
    MixedGeneration,
    LostAcknowledgedData,
    StaleSave,
    DuplicateSave,
    CorruptAcceptance,
    PinEviction,
    UnexpectedNetwork,
    LogicalLimit,
    DiskLimit,
    CacheLimit,
    RssLimit,
    PhaseTimeout,
    AccountingOverflow,
    Reservation,
    CapacityExceeded,
    Busy,
    MissingKey,
    CorruptLocalData,
    FaultNotExercised,
    ScannerCalibration,
    ColdImageLeak,
    SharedProtection,
    IncorrectBytes,
    IncorrectInventory,
    IncorrectMetadata,
    IncorrectCharge,
    Io,
    CountersUnavailable,
    UnverifiedCache,
    Interrupted,
}

impl Failure {
    /// Incomplete measurement is not proof of a rival's infeasibility.
    pub fn vetoes(&self) -> bool {
        !matches!(
            self,
            Self::CountersUnavailable | Self::UnverifiedCache | Self::Io | Self::Interrupted
        )
    }
}

pub type Result<T> = std::result::Result<T, Failure>;

impl From<std::io::Error> for Failure {
    fn from(_: std::io::Error) -> Self {
        Self::Io
    }
}

/// Disjoint `st_blocks` totals at peak allocation. Include directories,
/// indexes, old generations and other managed allocations in `data`.
#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DiskBlocks {
    pub data: u64,
    pub temporary: u64,
    pub wal: u64,
    pub staging: u64,
}

impl DiskBlocks {
    pub fn allocated_bytes(self) -> Result<u64> {
        [self.data, self.temporary, self.wal, self.staging]
            .into_iter()
            .try_fold(0u64, u64::checked_add)
            .and_then(|blocks| blocks.checked_mul(512))
            .ok_or(Failure::AccountingOverflow)
    }
}

/// Independent high-water marks. These need not occur at the same time as
/// each other or as peak total allocation; never sum them for the disk limit.
#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AuxiliaryBytes {
    pub temporary: u64,
    pub wal: u64,
    pub staging: u64,
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EngineCounters {
    pub peak_logical_bytes: u64,
    pub peak_cache_bytes: u64,
    pub peak_disk_blocks: DiskBlocks,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_auxiliary_bytes: Option<AuxiliaryBytes>,
    /// Only actual per-process device counters qualify, not bytes requested
    /// from an API. No safe counter on this OS is `null`, not zero.
    pub device_read_bytes: Option<u64>,
    pub device_write_bytes: Option<u64>,
    pub sync_count: u64,
    pub sync_ns: u64,
    pub reclaimed_bytes: u64,
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Timings {
    pub restart_ns: Option<u64>,
    pub first_open_ns: Option<u64>,
    /// One elapsed time per sampled verified path or per acknowledged edit.
    /// The first open, absent probes and full scan are not path samples.
    pub operations_ns: Vec<u64>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Measurement {
    pub elapsed_ns: u64,
    pub cpu_ns: u64,
    pub peak_rss_bytes: u64,
    pub engine: EngineCounters,
    pub timings: Timings,
}

impl Measurement {
    fn breaches(&self) -> Vec<Failure> {
        let mut failures = Vec::new();
        if self.engine.peak_logical_bytes > LIMITS.logical_bytes {
            failures.push(Failure::LogicalLimit);
        }
        match self.engine.peak_disk_blocks.allocated_bytes() {
            Err(failure) => failures.push(failure),
            Ok(n) if n > LIMITS.disk_bytes => failures.push(Failure::DiskLimit),
            Ok(_) => {}
        }
        if self.engine.peak_cache_bytes > LIMITS.cache_bytes {
            failures.push(Failure::CacheLimit);
        }
        if self.peak_rss_bytes > LIMITS.rss_bytes {
            failures.push(Failure::RssLimit);
        }
        if self.elapsed_ns > LIMITS.phase_ns {
            failures.push(Failure::PhaseTimeout);
        }
        failures
    }
}

/// Even a failed operation can supply useful partial counters. Never turn an
/// interrupted run into a shorter, apparently successful distribution.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    pub measurement: Option<Measurement>,
    pub failures: Vec<Failure>,
}

impl Observation {
    pub fn failed(failure: Failure) -> Self {
        Self {
            measurement: None,
            failures: vec![failure],
        }
    }

    /// Recheck imported evidence too; a missing veto flag cannot waive a limit.
    pub fn enforce_limits(&mut self) {
        if let Some(measurement) = &self.measurement {
            for failure in measurement.breaches() {
                if !self.failures.contains(&failure) {
                    self.failures.push(failure);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_fit_passes_and_each_high_water_mark_can_veto_the_same_run() {
        let mut sample = Measurement {
            elapsed_ns: LIMITS.phase_ns,
            cpu_ns: 1,
            peak_rss_bytes: LIMITS.rss_bytes,
            engine: EngineCounters {
                peak_logical_bytes: LIMITS.logical_bytes,
                peak_cache_bytes: LIMITS.cache_bytes,
                peak_disk_blocks: DiskBlocks {
                    data: LIMITS.disk_bytes / 512 - 3,
                    temporary: 1,
                    wal: 1,
                    staging: 1,
                },
                ..Default::default()
            },
            timings: Timings::default(),
        };
        assert!(sample.breaches().is_empty());
        sample.engine.peak_disk_blocks.staging += 1;
        sample.engine.peak_logical_bytes += 1;
        sample.engine.peak_cache_bytes += 1;
        sample.peak_rss_bytes += 1;
        sample.elapsed_ns += 1;
        assert_eq!(
            sample.breaches(),
            [
                Failure::LogicalLimit,
                Failure::DiskLimit,
                Failure::CacheLimit,
                Failure::RssLimit,
                Failure::PhaseTimeout,
            ]
        );
        for data in [u64::MAX, u64::MAX / 512] {
            sample.engine.peak_disk_blocks.data = data;
            assert!(sample.breaches().contains(&Failure::AccountingOverflow));
        }
    }
}
