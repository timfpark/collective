//! A cache hint is not evidence. Bracket the actual ordered proxy read and
//! its immediate buffered repeat with the process's storage byte counter.

#[cfg(all(target_os = "macos", feature = "macos-cold-io"))]
mod macos;

use std::fs::File;
use std::io::{Seek, Write};
use std::path::Path;

use collective_runtime::{ChaCha20Rng, DeterministicRng};

use super::measure::{summary, time};
use super::{Error, Json, disk, object};

const BUFFER_SEED: u64 = 634;

pub(super) struct Method<C = fn() -> Option<u64>> {
    pub control: &'static str,
    pub counter: &'static str,
    before_write: fn(&File) -> bool,
    after_sync: fn(&File) -> bool,
    read_bytes: C,
}

#[cfg(any(target_os = "linux", test))]
fn linux_read_bytes(io: &str) -> Option<u64> {
    io.lines()
        .find_map(|line| line.strip_prefix("read_bytes:"))?
        .trim()
        .parse()
        .ok()
}

#[cfg(target_os = "linux")]
pub(super) fn native() -> Result<Method, Error> {
    use nix::fcntl::{PosixFadviseAdvice::POSIX_FADV_DONTNEED, posix_fadvise};

    Ok(Method {
        control: "POSIX_FADV_DONTNEED on the synced file",
        counter: "/proc/self/io read_bytes",
        before_write: |_| true,
        after_sync: |file| posix_fadvise(file, 0, 0, POSIX_FADV_DONTNEED).is_ok(),
        read_bytes: || linux_read_bytes(&std::fs::read_to_string("/proc/self/io").ok()?),
    })
}

#[cfg(all(target_os = "macos", feature = "macos-cold-io"))]
pub(super) fn native() -> Result<Method, Error> {
    Ok(Method {
        control: "F_NOCACHE for fresh aligned write only; restore caching after sync",
        counter: "proc_pid_rusage RUSAGE_INFO_V2 ri_diskio_bytesread",
        before_write: |file| macos::no_cache(file, true),
        after_sync: |file| macos::no_cache(file, false),
        read_bytes: macos::read_bytes,
    })
}

#[cfg(not(any(
    target_os = "linux",
    all(target_os = "macos", feature = "macos-cold-io")
)))]
pub(super) fn native() -> Result<Method, Error> {
    Err(
        "storage-cold probe unavailable: use Linux or build on macOS with --features macos-cold-io"
            .into(),
    )
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Status {
    Verified,
    Inconclusive,
    Unavailable,
}

impl Status {
    fn name(self) -> &'static str {
        match self {
            Self::Verified => "verified_storage_cold",
            Self::Inconclusive => "inconclusive",
            Self::Unavailable => "unavailable",
        }
    }
}

fn classify(expected: u64, counters: [Option<u64>; 3]) -> Status {
    let [Some(before), Some(after), Some(warm)] = counters else {
        return Status::Unavailable;
    };
    if expected > 0 && after.checked_sub(before) == Some(expected) && warm == after {
        Status::Verified
    } else {
        Status::Inconclusive
    }
}

impl<C: Fn() -> Option<u64>> Method<C> {
    pub(super) fn check_counter(&self) -> Result<(), Error> {
        if (self.read_bytes)().is_none() {
            return Err(
                format!("FSX-19 physical read counter unavailable: {}", self.counter).into(),
            );
        }
        Ok(())
    }

    /// One fresh file per attempt. Round only the preparation write to a
    /// whole page; replay the exact logical lengths in both timed reads.
    /// Even one uncertain pair withholds the entire cold summary.
    pub(super) fn probe(
        &self,
        dir: &Path,
        sizes: &[usize],
        page: usize,
        repeats: usize,
    ) -> Result<Json, Error> {
        let bytes = sizes.iter().sum::<usize>();
        let padded = bytes.next_multiple_of(page);
        let mut rng = ChaCha20Rng::from_seed_u64(BUFFER_SEED);
        let mut allocation = vec![0; padded + page];
        let start = allocation.as_ptr().align_offset(page);
        let source = &mut allocation[start..start + padded];
        let mut received = vec![0; bytes];
        let mut evidence = Vec::new();
        let (mut first, mut warm) = (Vec::new(), Vec::new());
        let mut status = Status::Verified;
        for i in 0..=repeats {
            rng.fill_bytes(source);
            let mut file = tempfile::tempfile_in(dir)?;
            let mut controlled = (self.before_write)(&file);
            if controlled {
                file.write_all(source)?;
                file.sync_all()?;
                controlled = (self.after_sync)(&file);
            }
            let mut counters = [None; 3];
            if controlled {
                file.rewind()?;
                received.fill(0);
                counters[0] = (self.read_bytes)();
                let (_, candidate) = time(|| disk::read_shape(&mut file, sizes, &mut received))?;
                counters[1] = (self.read_bytes)();
                if received != source[..bytes] {
                    return Err("cold proxy readback mismatch".into());
                }
                file.rewind()?;
                received.fill(0);
                let (_, negative) = time(|| disk::read_shape(&mut file, sizes, &mut received))?;
                counters[2] = (self.read_bytes)();
                if received != source[..bytes] {
                    return Err("warm negative control readback mismatch".into());
                }
                if i != 0 {
                    first.push(candidate);
                    warm.push(negative);
                }
            }
            let outcome = classify(padded as u64, counters);
            status = status.max(outcome);
            evidence.push(object([
                ("warmup", Json::Bool(i == 0)),
                ("cache_control_succeeded", Json::Bool(controlled)),
                ("physical_bytes_before", Json::opt_uint(counters[0])),
                ("physical_bytes_after_read", Json::opt_uint(counters[1])),
                ("physical_bytes_after_warm", Json::opt_uint(counters[2])),
                ("status", Json::string(outcome.name())),
            ]));
        }
        let timing = |samples: &[_]| {
            if status == Status::Verified {
                summary(samples, "bytes", bytes as u64)
            } else {
                Json::Null
            }
        };
        Ok(object([
            ("status", Json::string(status.name())),
            ("buffer_seed", Json::uint(BUFFER_SEED)),
            ("accesses", Json::uint(sizes.len() as u64)),
            ("bytes", Json::uint(bytes as u64)),
            ("expected_physical_bytes", Json::uint(padded as u64)),
            ("evidence", Json::Array(evidence)),
            ("cold_read", timing(&first)),
            ("warm_control", timing(&warm)),
        ]))
    }
}

#[cfg(test)]
mod tests;
