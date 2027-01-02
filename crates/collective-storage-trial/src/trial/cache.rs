//! A successful helper exit is not evidence of a cold cache. On the same
//! mount, require independent physical reads for a previously hot name
//! lookup and for its data, then a hot repeat. Never probe the measured tree.

use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use collective_storage_fs::PrivateDirectory;
use nix::sys::resource::{UsageWho, getrusage};

use crate::telemetry::{Failure, Result};

fn command(name: &str) -> Result<bool> {
    let executable = match name {
        #[cfg(target_os = "linux")]
        "linux-drop-caches" => {
            fs::OpenOptions::new()
                .write(true)
                .open("/proc/sys/vm/drop_caches")?
                .write_all(b"3\n")?;
            return Ok(true);
        }
        #[cfg(target_os = "macos")]
        "macos-purge" => "/usr/sbin/purge",
        #[cfg(target_os = "linux")]
        "macos-purge" => return Err(Failure::UnverifiedCache),
        #[cfg(target_os = "macos")]
        "linux-drop-caches" => return Err(Failure::UnverifiedCache),
        name => name,
    };
    let mut child = Command::new(executable)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    Ok(super::wait(&mut child, Duration::from_secs(120))?.success())
}

fn sync_and_evict(sync: impl FnOnce(), evict: impl FnOnce() -> Result<bool>) -> Result<()> {
    super::check_interrupt()?;
    sync();
    let outcome = super::check_interrupt().and_then(|()| evict());
    eprintln!("cold-cache sync=returned eviction={outcome:?}");
    match outcome {
        Ok(true) => Ok(()),
        Ok(false) | Err(Failure::Io | Failure::PhaseTimeout) => Err(Failure::UnverifiedCache),
        Err(error) => Err(error),
    }
}

#[derive(Clone, Copy, Debug, Default)]
enum Delta {
    #[default]
    NotAttempted,
    Unavailable,
    Decreased,
    Count(u64),
}

impl Delta {
    fn between(last: &mut Option<u64>, before: Option<u64>, after: Option<u64>) -> Self {
        let (Some(before), Some(after)) = (before, after) else {
            return Self::Unavailable;
        };
        // Check continuity, but never charge reads between probe windows.
        if last.replace(after).is_some_and(|n| before < n) || after < before {
            return Self::Decreased;
        }
        Self::Count(after - before)
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Counters<T> {
    #[cfg(target_os = "macos")]
    ri_diskio_bytesread: T,
    ru_inblock: T,
}

impl Counters<Option<u64>> {
    fn measure<T>(
        &mut self,
        deltas: &mut Counters<Delta>,
        operation: impl FnOnce() -> io::Result<T>,
    ) -> Result<T> {
        let blocks = || {
            getrusage(UsageWho::RUSAGE_SELF)
                .ok()
                .and_then(|usage| u64::try_from(usage.block_reads()).ok())
        };
        #[cfg(target_os = "macos")]
        let bytes = || {
            crate::telemetry::disk::device_bytes()
                .ok()
                .flatten()
                .map(|(read, _)| read)
        };

        let before_blocks = blocks();
        #[cfg(target_os = "macos")]
        let before_bytes = bytes();
        let result = operation();
        #[cfg(target_os = "macos")]
        let after_bytes = bytes();
        let after_blocks = blocks();

        #[cfg(target_os = "macos")]
        {
            deltas.ri_diskio_bytesread =
                Delta::between(&mut self.ri_diskio_bytesread, before_bytes, after_bytes);
        }
        deltas.ru_inblock = Delta::between(&mut self.ru_inblock, before_blocks, after_blocks);
        result.map_err(|_| Failure::UnverifiedCache)
    }
}

impl Counters<Delta> {
    fn matches(self, expect_miss: bool) -> bool {
        #[cfg(target_os = "macos")]
        let reads = self.ri_diskio_bytesread;
        #[cfg(target_os = "linux")]
        let reads = self.ru_inblock;
        matches!(reads, Delta::Count(n) if (n > 0) == expect_miss)
    }
}

#[derive(Default)]
struct Probe {
    directory: Counters<Delta>,
    data: Counters<Delta>,
}

fn verified<T>(
    root: T,
    mut probe: impl FnMut(&T, &mut Probe) -> Result<()>,
    evict: impl FnOnce(T) -> Result<T>,
) -> Result<T> {
    let mut check = |root: &T, stage: &str, expect_miss| {
        super::check_interrupt()?;
        let mut sample = Probe::default();
        let result = probe(root, &mut sample).and_then(|()| {
            if sample.directory.matches(expect_miss) && sample.data.matches(expect_miss) {
                Ok(())
            } else {
                Err(Failure::UnverifiedCache)
            }
        });
        eprintln!(
            "cold-cache stage={stage} directory={:?} data={:?} result={result:?}",
            sample.directory, sample.data
        );
        result
    };
    check(&root, "hot_precheck", false)?;
    let root = evict(root)?;
    check(&root, "post_eviction", true)?;
    check(&root, "hot_repeat", false)?;
    Ok(root)
}

pub(super) fn reset(
    root: &Path,
    private: PrivateDirectory,
    identity: (u64, u64),
    name: &str,
) -> Result<PrivateDirectory> {
    let directory = private.create_dir("probe")?;
    let path = root.join("probe").join("entry");
    let data = vec![0x5a; 128 * 1024];
    let mut file = directory.create_file("entry")?;
    file.write_all(&data)?;
    file.sync_all()?;
    drop(file);

    // Prime once, outside the hot pre-check.
    let mut bytes = vec![0; data.len()];
    fs::symlink_metadata(&path)?;
    directory
        .open_file("entry")
        .map_err(|_| Failure::Protection)?
        .read_exact(&mut bytes)?;
    drop(directory);
    if bytes != data {
        return Err(Failure::UnverifiedCache);
    }

    let mut counters = Counters::default();
    verified(
        private,
        |private, sample| {
            let metadata =
                counters.measure(&mut sample.directory, || fs::symlink_metadata(&path))?;
            if !metadata.is_file() || metadata.dev() != identity.0 {
                return Err(Failure::Protection);
            }
            if metadata.len() != data.len() as u64 {
                return Err(Failure::UnverifiedCache);
            }
            let mut file = private
                .open_dir("probe")
                .and_then(|dir| dir.open_file("entry"))
                .map_err(|_| Failure::Protection)?;
            counters.measure(&mut sample.data, || file.read_exact(&mut bytes))?;
            if bytes != data {
                return Err(Failure::UnverifiedCache);
            }
            Ok(())
        },
        |private| {
            #[cfg(target_os = "macos")]
            drop(private);
            sync_and_evict(rustix::fs::sync, || command(name))?;
            // Only re-anchor the root. The first lookup of probe/entry must
            // be the measured symlink_metadata, not part of reopening.
            #[cfg(target_os = "macos")]
            let private = super::reopen_root(root, identity)?;
            Ok(private)
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    type Window = (Option<u64>, Option<u64>);

    // Reads in the gaps (e.g. opening the file) are not probe evidence.
    const TRACE: [[Window; 2]; 3] = [
        [(Some(10), Some(10)), (Some(20), Some(20))],
        [(Some(30), Some(31)), (Some(40), Some(44))],
        [(Some(50), Some(50)), (Some(60), Some(60))],
    ];

    fn simulate(trace: [[Window; 2]; 3], evict: impl FnOnce() -> Result<bool>) -> Result<()> {
        let mut stages = trace.into_iter();
        let mut last = None;
        let synced = Cell::new(false);
        verified(
            (),
            |(), probe| {
                assert_eq!(synced.get(), stages.len() != 3);
                let [directory, data] = stages.next().unwrap().map(|(before, after)| {
                    let delta = Delta::between(&mut last, before, after);
                    Counters {
                        #[cfg(target_os = "macos")]
                        ri_diskio_bytesread: delta,
                        ru_inblock: delta,
                    }
                });
                *probe = Probe { directory, data };
                Ok(())
            },
            |()| {
                sync_and_evict(
                    || synced.set(true),
                    || {
                        assert!(synced.get());
                        evict()
                    },
                )
            },
        )
    }

    #[test]
    fn successful_noop_missing_program_and_unsuccessful_exit_are_not_cold() {
        let mut noop = TRACE;
        noop[1] = [(Some(30), Some(30)), (Some(40), Some(40))];
        assert_eq!(
            simulate(noop, || command("true")),
            Err(Failure::UnverifiedCache)
        );
        for executable in ["false", "collective-absent-eviction-hook"] {
            assert_eq!(
                simulate(TRACE, || command(executable)),
                Err(Failure::UnverifiedCache)
            );
        }
        for failure in [Failure::Interrupted, Failure::Protection] {
            assert_eq!(simulate(TRACE, || Err(failure)), Err(failure));
        }
    }

    #[test]
    fn each_window_requires_valid_hot_miss_hot_transitions() {
        assert_eq!(simulate(TRACE, || Ok(true)), Ok(()));
        for (stage, pair) in TRACE.iter().enumerate() {
            for (part, &(before, after)) in pair.iter().enumerate() {
                let start = before.unwrap();
                let wrong_end = if stage == 1 { start } else { start + 1 };
                for invalid in [
                    (before, Some(wrong_end)),
                    (None, after),
                    (before, None),
                    (None, None),
                    (before, Some(start - 1)),
                ] {
                    let mut trace = TRACE;
                    trace[stage][part] = invalid;
                    let result = simulate(trace, || {
                        assert_ne!(stage, 0, "failed pre-check must not evict");
                        Ok(true)
                    });
                    assert_eq!(
                        result,
                        Err(Failure::UnverifiedCache),
                        "stage {stage}, part {part}: {invalid:?}"
                    );
                }
            }
        }
        let mut reset = TRACE;
        reset[2][0] = (Some(0), Some(0));
        assert_eq!(simulate(reset, || Ok(true)), Err(Failure::UnverifiedCache));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn block_reads_can_neither_supply_nor_veto_native_evidence() {
        for expect_miss in [true, false] {
            let reads = |bytes, blocks| Counters {
                ri_diskio_bytesread: bytes,
                ru_inblock: blocks,
            };
            let expected = Delta::Count(u64::from(expect_miss));
            let opposite = Delta::Count(u64::from(!expect_miss));
            assert!(reads(expected, opposite).matches(expect_miss));
            assert!(reads(expected, Delta::Unavailable).matches(expect_miss));
            for invalid in [opposite, Delta::Unavailable, Delta::Decreased] {
                assert!(!reads(invalid, expected).matches(expect_miss));
            }
        }
    }
}
