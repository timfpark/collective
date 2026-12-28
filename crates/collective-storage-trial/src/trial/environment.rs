//! Only numeric host facts and the parsed public command go in a report.

use std::fs::File;
use std::path::Path;

use crate::report::{Architecture, Build, Host, Platform};
use crate::telemetry::{Failure, Result};
use crate::workload::digest;

const LOCK: &str = include_str!("../../../../Cargo.lock");

fn version(text: &str) -> Result<[u32; 3]> {
    let mut numbers = text.split('.');
    let mut result = [0; 3];
    for field in &mut result {
        let part = numbers.next().ok_or(Failure::CountersUnavailable)?;
        *field = part
            .split(|c: char| !c.is_ascii_digit())
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or(Failure::CountersUnavailable)?;
    }
    Ok(result)
}

fn locked(package: &str) -> Result<[u32; 3]> {
    let prefix = format!("[[package]]\nname = \"{package}\"\nversion = \"");
    let (_, value) = LOCK
        .split_once(&prefix)
        .ok_or(Failure::CountersUnavailable)?;
    version(value.split_once('"').ok_or(Failure::CountersUnavailable)?.0)
}

pub fn build(args: &[String]) -> Result<Build> {
    let revision = option_env!("TRIAL_REVISION").ok_or(Failure::CountersUnavailable)?;
    let mut git_commit = [0; 20];
    if revision.len() != 40 || !revision.is_ascii() {
        return Err(Failure::CountersUnavailable);
    }
    for (i, byte) in git_commit.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&revision[i * 2..i * 2 + 2], 16)
            .map_err(|_| Failure::CountersUnavailable)?;
    }
    let sodium = std::ffi::CStr::from_bytes_until_nul(alkali::SODIUM_VERSION_STRING)
        .ok()
        .and_then(|s| s.to_str().ok())
        .ok_or(Failure::CountersUnavailable)?;
    let mut command = vec!["collective-storage-trial".to_owned()];
    command.extend_from_slice(args);
    Ok(Build {
        git_commit,
        cargo_lock_sha256: digest(LOCK.as_bytes()),
        release: env!("TRIAL_PROFILE") == "release",
        rustc_version: version(env!("TRIAL_RUSTC"))?,
        sqlite_version: version(rusqlite::version())?,
        rusqlite_version: Some(locked("rusqlite")?),
        redb_version: locked("redb")?,
        libsodium_version: version(sodium)?,
        commands: vec![command],
    })
}

#[cfg(target_os = "linux")]
fn platform(file: &File) -> Result<Platform> {
    use rustix::fs::{AtFlags, StatxFlags, statx};
    // ext2/3/4 share a magic number. Match the actual mount by ID.
    let id = statx(file, "", AtFlags::EMPTY_PATH, StatxFlags::MNT_ID)
        .map_err(|_| Failure::CountersUnavailable)?
        .stx_mnt_id
        .to_string();
    let mounts = std::fs::read_to_string("/proc/self/mountinfo")?;
    if !mounts.lines().any(|line| {
        line.split_once(' ')
            .is_some_and(|(n, rest)| n == id && rest.contains(" - ext4 "))
    }) {
        return Err(Failure::Protection);
    }
    Ok(Platform::LinuxExt4)
}

#[cfg(target_os = "macos")]
fn platform(file: &File) -> Result<Platform> {
    let info = nix::sys::statfs::fstatfs(file).map_err(|_| Failure::CountersUnavailable)?;
    if info.filesystem_type_name() != "apfs" {
        return Err(Failure::Protection);
    }
    Ok(Platform::MacosApfs)
}

#[cfg(target_os = "linux")]
fn ram() -> Result<u64> {
    std::fs::read_to_string("/proc/meminfo")?
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))
        .and_then(|value| value.trim().strip_suffix(" kB"))
        .and_then(|kib| kib.parse::<u64>().ok())
        .and_then(|kib| kib.checked_mul(1024))
        .ok_or(Failure::CountersUnavailable)
}

#[cfg(target_os = "macos")]
fn ram() -> Result<u64> {
    let output = std::process::Command::new("/usr/sbin/sysctl")
        .args(["-n", "hw.memsize"])
        .output()?;
    if !output.status.success() {
        return Err(Failure::CountersUnavailable);
    }
    String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse()
        .map_err(|_| Failure::CountersUnavailable)
}

pub fn host(machine: u32, path: &Path) -> Result<Host> {
    let file = File::open(path)?;
    let fs = rustix::fs::fstatvfs(&file).map_err(|_| Failure::CountersUnavailable)?;
    let bytes = |blocks: u64| {
        blocks
            .checked_mul(fs.f_frsize)
            .ok_or(Failure::AccountingOverflow)
    };
    Ok(Host {
        machine,
        platform: platform(&file)?,
        os_version: version(
            rustix::system::uname()
                .release()
                .to_str()
                .map_err(|_| Failure::CountersUnavailable)?,
        )?,
        architecture: match std::env::consts::ARCH {
            "aarch64" => Architecture::Aarch64,
            "x86_64" => Architecture::X86_64,
            _ => return Err(Failure::CountersUnavailable),
        },
        cores: std::thread::available_parallelism()?
            .get()
            .try_into()
            .map_err(|_| Failure::AccountingOverflow)?,
        ram_bytes: ram()?,
        ssd_bytes: bytes(fs.f_blocks)?,
        starting_free_bytes: bytes(fs.f_bavail)?,
        filesystem_block_bytes: fs.f_frsize,
        #[cfg(target_os = "linux")]
        mount_flags: fs.f_flag.bits(),
        #[cfg(target_os = "macos")]
        mount_flags: u64::from(
            rustix::fs::fstatfs(&file)
                .map_err(|_| Failure::CountersUnavailable)?
                .f_flags,
        ),
    })
}
