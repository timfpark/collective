//! A cache hint is not evidence. Bracket the actual ordered proxy read and
//! its immediate buffered repeat with the process's storage byte counter.

#[cfg(all(target_os = "macos", feature = "macos-cold-io"))]
mod macos;

use std::fs::File;
use std::io::Write;
use std::path::Path;

use collective_runtime::{ChaCha20Rng, DeterministicRng};

use super::cancel;
use super::measure::{summary, time};
use super::{Error, Json, object};

const BUFFER_SEED: u64 = 634;
const ACCESS_GEOMETRY: &str = "page_aligned_interleaved_slots_no_readahead";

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
    use nix::fcntl::{
        PosixFadviseAdvice::{POSIX_FADV_DONTNEED, POSIX_FADV_RANDOM},
        posix_fadvise,
    };

    Ok(Method {
        control: "POSIX_FADV_DONTNEED + POSIX_FADV_RANDOM on the synced file",
        counter: "/proc/self/io read_bytes",
        before_write: |_| true,
        after_sync: |file| {
            posix_fadvise(file, 0, 0, POSIX_FADV_DONTNEED).is_ok()
                && posix_fadvise(file, 0, 0, POSIX_FADV_RANDOM).is_ok()
        },
        read_bytes: || linux_read_bytes(&std::fs::read_to_string("/proc/self/io").ok()?),
    })
}

#[cfg(all(target_os = "macos", feature = "macos-cold-io"))]
pub(super) fn native() -> Result<Method, Error> {
    Ok(Method {
        control: "F_NOCACHE for fresh aligned write; restore caching and set F_RDAHEAD=0 after sync",
        counter: "proc_pid_rusage RUSAGE_INFO_V2 ri_diskio_bytesread",
        before_write: |file| macos::no_cache(file, true),
        after_sync: |file| macos::no_cache(file, false) && macos::read_ahead(file, false),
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Slot {
    file_offset: usize,
    dest_offset: usize,
    len: usize,
}

/// Place each lookup in its own page-aligned slot, interleaving odd lookup
/// indices before even indices so consecutive reads jump across the file and
/// never share a VM page or trigger forward-sequential coalescing.
fn slot_layout(sizes: &[usize], page: usize) -> Result<(usize, Vec<Slot>), Error> {
    if page == 0 || !page.is_power_of_two() || sizes.is_empty() {
        return Err("invalid cold probe page or access shape".into());
    }
    let mut offsets = vec![0usize; sizes.len()];
    let mut padded = 0usize;
    for index in (1..sizes.len())
        .step_by(2)
        .chain((0..sizes.len()).step_by(2))
    {
        let len = sizes[index];
        if len == 0 {
            return Err("zero-length cold probe access".into());
        }
        let slot_bytes = len
            .checked_next_multiple_of(page)
            .ok_or("cold probe slot overflow")?;
        offsets[index] = padded;
        padded = padded
            .checked_add(slot_bytes)
            .ok_or("cold probe file overflow")?;
    }
    let mut slots = Vec::with_capacity(sizes.len());
    let mut dest = 0usize;
    for (index, &len) in sizes.iter().enumerate() {
        slots.push(Slot {
            file_offset: offsets[index],
            dest_offset: dest,
            len,
        });
        dest = dest.checked_add(len).ok_or("cold probe buffer overflow")?;
    }
    Ok((padded, slots))
}

#[cfg(unix)]
fn read_slots(file: &File, slots: &[Slot], received: &mut [u8]) -> Result<(), Error> {
    use std::os::unix::fs::FileExt;

    for slot in slots {
        file.read_exact_at(
            &mut received[slot.dest_offset..slot.dest_offset + slot.len],
            slot.file_offset as u64,
        )?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn read_slots(file: &mut File, slots: &[Slot], received: &mut [u8]) -> Result<(), Error> {
    use std::io::{Read, Seek, SeekFrom};

    for slot in slots {
        file.seek(SeekFrom::Start(slot.file_offset as u64))?;
        file.read_exact(&mut received[slot.dest_offset..slot.dest_offset + slot.len])?;
    }
    Ok(())
}

fn verify_slots(source: &[u8], slots: &[Slot], received: &[u8]) -> bool {
    slots.iter().all(|slot| {
        received[slot.dest_offset..slot.dest_offset + slot.len]
            == source[slot.file_offset..slot.file_offset + slot.len]
    })
}

fn max_cold_bytes(expected: u64, page: usize) -> u64 {
    let allowance = (expected / 4).max(16 * page as u64);
    expected.saturating_add(allowance)
}

fn classify(expected: u64, max_expected: u64, counters: [Option<u64>; 3]) -> Status {
    let [Some(before), Some(after), Some(warm)] = counters else {
        return Status::Unavailable;
    };
    let Some(cold_delta) = after.checked_sub(before) else {
        return Status::Inconclusive;
    };
    if expected > 0 && cold_delta >= expected && cold_delta <= max_expected && warm == after {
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

    /// One fresh file per attempt with page-aligned, interleaved slots so each
    /// lookup incurs an independent cold access without sequential readahead.
    /// Warmup evidence is recorded separately; any uncertain measured pair
    /// withholds the entire cold and warm timing series.
    pub(super) fn probe(
        &self,
        dir: &Path,
        sizes: &[usize],
        page: usize,
        repeats: usize,
    ) -> Result<Json, Error> {
        let bytes = sizes
            .iter()
            .try_fold(0usize, |acc, &n| acc.checked_add(n))
            .ok_or("cold probe logical byte overflow")?;
        let (padded, slots) = slot_layout(sizes, page)?;
        let expected = padded as u64;
        let max_expected = max_cold_bytes(expected, page);
        let mut rng = ChaCha20Rng::from_seed_u64(BUFFER_SEED);
        let mut allocation = vec![0; padded + page];
        let start = allocation.as_ptr().align_offset(page);
        let source = &mut allocation[start..start + padded];
        let mut received = vec![0; bytes];
        let mut evidence = Vec::new();
        let (mut first, mut warm) = (Vec::new(), Vec::new());
        let mut status = if repeats == 0 {
            Status::Unavailable
        } else {
            Status::Verified
        };
        for i in 0..=repeats {
            cancel::check()?;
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
                received.fill(0);
                counters[0] = (self.read_bytes)();
                #[cfg(unix)]
                let (_, candidate) = time(|| read_slots(&file, &slots, &mut received))?;
                #[cfg(not(unix))]
                let (_, candidate) = time(|| read_slots(&mut file, &slots, &mut received))?;
                counters[1] = (self.read_bytes)();
                if !verify_slots(source, &slots, &received) {
                    return Err("cold proxy readback mismatch".into());
                }
                received.fill(0);
                #[cfg(unix)]
                let (_, negative) = time(|| read_slots(&file, &slots, &mut received))?;
                #[cfg(not(unix))]
                let (_, negative) = time(|| read_slots(&mut file, &slots, &mut received))?;
                counters[2] = (self.read_bytes)();
                if !verify_slots(source, &slots, &received) {
                    return Err("warm negative control readback mismatch".into());
                }
                if i != 0 {
                    first.push(candidate);
                    warm.push(negative);
                }
            }
            let outcome = classify(expected, max_expected, counters);
            if i > 0 {
                status = status.max(outcome);
            }
            let cold_delta = counters[0]
                .zip(counters[1])
                .and_then(|(b, a)| a.checked_sub(b));
            let warm_delta = counters[1]
                .zip(counters[2])
                .and_then(|(a, w)| w.checked_sub(a));
            let extra = cold_delta.and_then(|d| d.checked_sub(expected));
            evidence.push(object([
                ("warmup", Json::Bool(i == 0)),
                ("cache_control_succeeded", Json::Bool(controlled)),
                ("physical_bytes_before", Json::opt_uint(counters[0])),
                ("physical_bytes_after_read", Json::opt_uint(counters[1])),
                ("physical_bytes_after_warm", Json::opt_uint(counters[2])),
                ("cold_physical_bytes", Json::opt_uint(cold_delta)),
                ("extra_physical_bytes", Json::opt_uint(extra)),
                ("warm_physical_bytes", Json::opt_uint(warm_delta)),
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
            ("access_geometry", Json::string(ACCESS_GEOMETRY)),
            ("buffer_seed", Json::uint(BUFFER_SEED)),
            ("accesses", Json::uint(sizes.len() as u64)),
            ("bytes", Json::uint(bytes as u64)),
            ("expected_physical_bytes", Json::uint(expected)),
            ("max_physical_bytes", Json::uint(max_expected)),
            ("evidence", Json::Array(evidence)),
            ("cold_read", timing(&first)),
            ("warm_control", timing(&warm)),
        ]))
    }
}

#[cfg(test)]
mod tests;
