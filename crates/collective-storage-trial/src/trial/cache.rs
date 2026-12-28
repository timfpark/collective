//! A successful helper exit is not evidence of a cold cache. On the same
//! mount, require independent physical reads for a previously hot name
//! lookup and for its data, then a hot repeat. Never probe the measured tree.

use std::fs;
use std::io::{Read, Write};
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

fn verified(
    sync: impl FnOnce(),
    evict: impl FnOnce() -> Result<bool>,
    mut probe: impl FnMut() -> Result<(bool, bool)>,
) -> Result<()> {
    if probe()? != (false, false) {
        return Err(Failure::UnverifiedCache);
    }
    sync();
    if !evict()? || probe()? != (true, true) || probe()? != (false, false) {
        return Err(Failure::UnverifiedCache);
    }
    Ok(())
}

pub(super) fn reset(root: &Path, private: &PrivateDirectory, name: &str) -> Result<()> {
    let directory = private.create_dir("probe")?;
    let path = root.join("probe").join("entry");
    let data = vec![0x5a; 128 * 1024];
    let mut file = directory.create_file("entry")?;
    file.write_all(&data)?;
    file.sync_all()?;
    drop(file);
    drop(directory);

    let blocks = || {
        getrusage(UsageWho::RUSAGE_SELF)
            .map(|u| u.block_reads())
            .map_err(|_| Failure::UnverifiedCache)
    };
    let mut bytes = vec![0; data.len()];
    let mut probe = || {
        let before = blocks()?;
        let metadata = fs::symlink_metadata(&path)?;
        let directory_miss = blocks()? > before;
        if !metadata.is_file() || metadata.len() != data.len() as u64 {
            return Err(Failure::UnverifiedCache);
        }
        let mut file = private.open_dir("probe")?.open_file("entry")?;
        let before = blocks()?;
        file.read_exact(&mut bytes)?;
        let data_miss = blocks()? > before;
        if bytes != data {
            return Err(Failure::UnverifiedCache);
        }
        Ok((directory_miss, data_miss))
    };
    probe()?;
    verified(rustix::fs::sync, || command(name), probe).map_err(|error| match error {
        Failure::Interrupted => error,
        _ => Failure::UnverifiedCache,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn successful_noop_missing_program_and_unsuccessful_exit_are_not_cold() {
        for executable in ["true", "false", "collective-absent-eviction-hook"] {
            let result = verified(|| {}, || command(executable), || Ok((false, false)));
            assert!(result.is_err());
        }
    }

    #[test]
    fn reset_requires_sync_success_two_misses_and_a_hot_repeat() {
        for (success, after, repeat, expected) in [
            (false, (true, true), (false, false), false),
            (true, (false, false), (false, false), false),
            (true, (true, false), (false, false), false),
            (true, (false, true), (false, false), false),
            (true, (true, true), (true, true), false),
            (true, (true, true), (false, false), true),
        ] {
            let synced = Cell::new(false);
            let mut samples = [(false, false), after, repeat].into_iter();
            let result = verified(
                || synced.set(true),
                || {
                    assert!(synced.get());
                    Ok(success)
                },
                || Ok(samples.next().unwrap()),
            );
            assert_eq!(
                result,
                if expected {
                    Ok(())
                } else {
                    Err(Failure::UnverifiedCache)
                }
            );
        }
    }
}
