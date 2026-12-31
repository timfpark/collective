//! Refuse before allocating the fixture; check the actual schedule again
//! before the first write. Only one unlinked scratch file is open at a time.

use std::path::Path;

use super::{Error, Json, REPEATS, object};

const MIB: u64 = 1 << 20;
const MEMORY: u64 = 1536 * MIB;
const FREE: u64 = 1024 * MIB;
const FILE: u64 = 10 * MIB;
const WRITES: u64 = 704 * MIB;

pub(super) struct Resources {
    pub page: usize,
    pub memory: u64,
    pub free: u64,
    pub filesystem: &'static str,
}

impl Resources {
    pub fn check(&self) -> Result<(), Error> {
        if !self.page.is_power_of_two() || !(4096..=65536).contains(&self.page) {
            return Err("FSX-19 unsupported page size".into());
        }
        if self.memory < MEMORY {
            return Err("FSX-19 requires at least 1536 MiB available memory".into());
        }
        if self.free < FREE {
            return Err("FSX-19 requires at least 1 GiB free in local scratch".into());
        }
        Ok(())
    }

    pub fn json(&self) -> Json {
        object([
            ("filesystem", Json::string(self.filesystem)),
            ("page_bytes", Json::uint(self.page as u64)),
            ("available_memory_bytes", Json::uint(self.memory)),
            ("minimum_memory_bytes", Json::uint(MEMORY)),
            ("free_bytes", Json::uint(self.free)),
            ("minimum_free_bytes", Json::uint(FREE)),
            ("max_scratch_file_bytes", Json::uint(FILE)),
            ("max_scratch_write_bytes", Json::uint(WRITES)),
        ])
    }
}

#[cfg(all(
    target_pointer_width = "64",
    any(target_os = "macos", target_os = "linux")
))]
pub(super) fn inspect(output: Option<&Path>) -> Result<Resources, Error> {
    use nix::sys::statvfs::{FsFlags, fstatvfs};
    use nix::unistd::{SysconfVar, Uid, sysconf};
    use std::os::unix::fs::MetadataExt;

    let tmp = std::env::temp_dir();
    let dir = std::fs::File::open(&tmp)?;
    let meta = dir.metadata()?;
    let user = Uid::effective();
    if user.is_root()
        || !tmp.is_absolute()
        || !meta.is_dir()
        || meta.uid() != user.as_raw()
        || meta.mode() & 0o077 != 0
    {
        return Err("FSX-19 requires an unprivileged user and private local TMPDIR".into());
    }
    if let Some(path) = output
        && (path.parent() != Some(tmp.as_path()) || path.try_exists()?)
    {
        return Err("use a new report filename directly in the private TMPDIR".into());
    }
    let fs = fstatvfs(&dir)?;
    if fs.flags().contains(FsFlags::ST_RDONLY) {
        return Err("FSX-19 scratch volume is read-only".into());
    }
    let page = usize::try_from(sysconf(SysconfVar::PAGE_SIZE)?.ok_or("page size unavailable")?)?;
    let (filesystem, memory) = platform(&dir, page)?;
    Ok(Resources {
        page,
        memory,
        filesystem,
        free: (u128::from(fs.blocks_available()) * u128::from(fs.fragment_size())).try_into()?,
    })
}

#[cfg(not(all(
    target_pointer_width = "64",
    any(target_os = "macos", target_os = "linux")
)))]
pub(super) fn inspect(_: Option<&Path>) -> Result<Resources, Error> {
    Err("FSX-19 requires 64-bit macOS/APFS or Linux/ext4".into())
}

#[cfg(target_os = "macos")]
fn platform(dir: &std::fs::File, page: usize) -> Result<(&'static str, u64), Error> {
    if nix::sys::statfs::fstatfs(dir)?.filesystem_type_name() != "apfs" {
        return Err("FSX-19 unsupported scratch: expected local APFS".into());
    }
    let stats = std::process::Command::new("/usr/bin/vm_stat").output()?;
    if !stats.status.success() {
        return Err("FSX-19 memory estimate unavailable".into());
    }
    let text = std::str::from_utf8(&stats.stdout)?;
    let pages = |label| {
        text.lines()
            .find_map(|line| line.strip_prefix(label))
            .and_then(|n| n.trim().trim_end_matches('.').parse::<u64>().ok())
    };
    let available = pages("Pages free:")
        .and_then(|n| n.checked_add(pages("Pages inactive:")?))
        .and_then(|n| n.checked_mul(page as u64))
        .ok_or("FSX-19 free and inactive pages unavailable")?;
    Ok(("apfs", available))
}

#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
fn platform(dir: &std::fs::File, _: usize) -> Result<(&'static str, u64), Error> {
    use nix::sys::stat::{major, minor};
    use std::os::unix::fs::MetadataExt;

    let dev = dir.metadata()?.dev();
    let id = format!("{}:{}", major(dev), minor(dev));
    if major(dev) == 0
        || !std::fs::read_to_string("/proc/self/mountinfo")?
            .lines()
            .any(|line| {
                line.split_ascii_whitespace().nth(2) == Some(id.as_str())
                    && line.contains(" - ext4 ")
            })
    {
        return Err("FSX-19 unsupported scratch: expected local block-backed ext4".into());
    }
    let available = std::fs::read_to_string("/proc/meminfo")?
        .lines()
        .find_map(|line| line.strip_prefix("MemAvailable:"))
        .and_then(|value| value.trim().strip_suffix(" kB"))
        .and_then(|kib| kib.parse::<u64>().ok())
        .and_then(|kib| kib.checked_mul(1024))
        .ok_or("FSX-19 MemAvailable unavailable")?;
    Ok(("ext4", available))
}

pub(super) fn budget<'a>(
    input: u64,
    buffered: &[Vec<usize>],
    cold: impl Iterator<Item = &'a [usize]>,
    page: usize,
) -> Result<u64, Error> {
    let mut total = input;
    if input > FILE {
        return Err("FSX-19 generated input exceeds scratch bound".into());
    }
    for (sizes, alignment) in buffered
        .iter()
        .map(|s| (s.as_slice(), 1))
        .chain(cold.map(|s| (s, page)))
    {
        let bytes = sizes
            .iter()
            .try_fold(0u64, |len, &n| len.checked_add(n as u64))
            .and_then(|len| len.checked_next_multiple_of(alignment as u64))
            .filter(|&n| (1..=FILE).contains(&n))
            .ok_or("FSX-19 proxy exceeds scratch bound")?;
        total += bytes * (1 + REPEATS as u64);
        if total > WRITES {
            return Err("FSX-19 write budget exceeded".into());
        }
    }
    Ok(total)
}
