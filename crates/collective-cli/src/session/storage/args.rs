use std::collections::BTreeSet;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use collective_storage_fs::{BackupPipe, Limits, account_home};
use serde::{Deserialize, Serialize};

#[cfg(target_os = "linux")]
use super::enrollment::Fields;
use super::{Change, Failure, Target, terminal};

const USAGE: &str = "Expected 'collective storage init', 'storage status', 'storage rotate', 'storage retire', 'storage backup <archive> --key-fd <fd>', 'storage restore <archive> --key-fd <fd> --store-dir <new-directory>' or 'storage reconcile' with valid storage options. Never supply a password, key or vault filename.";
const CREATE: &str = "Expected 'collective create [--exclude <relative-path>]... [--store-dir <absolute-directory>]'. Use exact, non-overlapping exclusions. Linux also accepts --enrollment-file <absolute-file>. Customize setup with 'collective storage init'.";
const SIZE: &str = "Use positive whole bytes, MiB or GiB. The disk limit must cover the logical limit and be at least 4 MiB. Check for overflow.";
const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;
const FLOOR: u64 = 4 * MIB;

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Ceilings {
    pub logical: u64,
    pub disk: u64,
}

impl Ceilings {
    fn new(logical: Option<u64>, disk: Option<u64>) -> Option<Self> {
        let logical = logical.unwrap_or(GIB);
        let disk = match disk {
            Some(bytes) => bytes,
            None => logical.checked_mul(6)?.max(FLOOR),
        };
        let limits = Self { logical, disk };
        limits.valid().then_some(limits)
    }

    pub(super) fn valid(self) -> bool {
        self.logical > 0 && self.disk >= self.logical.max(FLOOR)
    }
}

fn bytes(value: &str) -> Result<u64, &'static str> {
    let (digits, scale) = if let Some(n) = value.strip_suffix("MiB") {
        (n, MIB)
    } else if let Some(n) = value.strip_suffix("GiB") {
        (n, GIB)
    } else {
        (value, 1)
    };
    if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(SIZE);
    }
    digits
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(scale))
        .ok_or(SIZE)
}

pub(super) fn display_size(bytes: u64) -> String {
    if bytes.is_multiple_of(GIB) {
        format!("{} GiB", bytes / GIB)
    } else if bytes.is_multiple_of(MIB) {
        format!("{} MiB", bytes / MIB)
    } else {
        format!("{bytes} B")
    }
}

pub(super) fn visible(text: &str) -> bool {
    !text.trim().is_empty()
        && !text.chars().any(|c| {
            c.is_control() || matches!(c, '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        })
}

pub(super) fn valid_path(path: &Path) -> bool {
    path.to_str().is_some_and(|path| {
        path.starts_with('/')
            && path.len() <= 4096
            && visible(path)
            && path
                .split('/')
                .skip(1)
                .all(|part| !matches!(part, "" | "." | ".."))
    })
}

pub(super) struct Setup {
    pub limits: Ceilings,
    #[cfg(target_os = "linux")]
    pub fields: Fields,
}

pub(super) struct RestoreOptions {
    logical: Option<u64>,
    disk: Option<u64>,
    #[cfg(target_os = "linux")]
    pub fields: Fields,
}

impl RestoreOptions {
    pub fn limits(&self, archived: Limits) -> Result<Ceilings, Failure> {
        let limits = Ceilings {
            logical: self.logical.unwrap_or(archived.logical.budget_bytes()),
            disk: self.disk.unwrap_or(archived.disk.budget_bytes()),
        };
        limits.valid().then_some(limits).ok_or(Failure::Limits)
    }
}

// These operations never enter the serializable host request.
pub(super) enum Offline {
    Backup(PathBuf),
    Restore(PathBuf, RestoreOptions),
    Reconcile { known: Option<PathBuf> },
}

pub(super) enum Intent {
    Status,
    Init(Setup),
    Create(Setup, Vec<String>),
    Change(Change),
    Offline(Offline),
}

pub(crate) struct Command {
    account: Option<PathBuf>,
    #[cfg(target_os = "linux")]
    enrollment: Option<PathBuf>,
    pub(super) intent: Intent,
    pub(super) non_interactive: bool,
    key_fd: Option<i32>,
    pub(super) pipe: Option<BackupPipe>,
}

impl Command {
    pub(crate) fn create(args: impl Iterator<Item = OsString>) -> Result<Self, &'static str> {
        Self::options("create", None, args).map_err(|_| CREATE)
    }

    pub(crate) fn parse(mut args: impl Iterator<Item = OsString>) -> Result<Self, &'static str> {
        let verb = args.next().ok_or(USAGE)?;
        let verb = verb.to_str().ok_or(USAGE)?;
        let archive = match verb {
            "init" | "status" | "rotate" | "retire" | "reconcile" => None,
            "backup" | "restore" => {
                let path = args
                    .next()
                    .and_then(|v| v.into_string().ok())
                    .ok_or(USAGE)?;
                if path.starts_with('-') || !visible(&path) || path.contains("://") {
                    return Err(USAGE);
                }
                let path = std::path::absolute(path).map_err(|_| USAGE)?;
                if !valid_path(&path) {
                    return Err(USAGE);
                }
                Some(path)
            }
            _ => return Err(USAGE),
        };
        Self::options(verb, archive, args)
    }

    fn options(
        verb: &str,
        archive: Option<PathBuf>,
        mut args: impl Iterator<Item = OsString>,
    ) -> Result<Self, &'static str> {
        let provisioning = matches!(verb, "init" | "restore");
        let (mut account, mut non_interactive) = (None, false);
        let mut exclusions = Vec::new();
        let (mut logical, mut disk) = (None, None);
        let (mut key_fd, mut known) = (None, None);
        #[cfg(target_os = "linux")]
        let (mut enrollment, mut fields) = (None, Fields::default());
        let mut seen = BTreeSet::new();
        while let Some(option) = args.next() {
            if option != "--exclude" && !seen.insert(option.clone()) {
                return Err(USAGE);
            }
            if option == "--non-interactive" {
                if matches!(verb, "restore" | "reconcile") {
                    return Err(USAGE);
                }
                non_interactive = true;
                continue;
            }
            let value = args
                .next()
                .and_then(|v| v.into_string().ok())
                .ok_or(USAGE)?;
            if value.starts_with("--") || !visible(&value) {
                return Err(USAGE);
            }
            match option.to_str().ok_or(USAGE)? {
                "--exclude" if verb == "create" => exclusions.push(value),
                "--store-dir" if valid_path(Path::new(&value)) => account = Some(value.into()),
                "--key-fd" if archive.is_some() && value.bytes().all(|b| b.is_ascii_digit()) => {
                    key_fd = Some(value.parse::<i32>().ok().filter(|n| *n > 2).ok_or(USAGE)?);
                }
                "--known-store-dir" if verb == "reconcile" && valid_path(Path::new(&value)) => {
                    known = Some(value.into());
                }
                "--logical-limit" if provisioning => logical = Some(bytes(&value)?),
                "--disk-limit" if provisioning => disk = Some(bytes(&value)?),
                #[cfg(target_os = "linux")]
                "--enrollment-file" if super::enrollment::valid_file(Path::new(&value)) => {
                    enrollment = Some(value.into())
                }
                #[cfg(target_os = "linux")]
                name if provisioning => fields.set(name, value).ok_or(USAGE)?,
                _ => return Err(USAGE),
            }
        }
        if archive.is_some() != key_fd.is_some() || (verb == "restore" && account.is_none()) {
            return Err(USAGE);
        }
        if logical == Some(0) || disk.is_some_and(|n| n < FLOOR.max(logical.unwrap_or(0))) {
            return Err(SIZE);
        }
        let intent = match (verb, archive) {
            ("init" | "create", _) => {
                let setup = Setup {
                    limits: Ceilings::new(logical, disk).ok_or(SIZE)?,
                    #[cfg(target_os = "linux")]
                    fields,
                };
                if verb == "create" {
                    collective_working_folder::validate_exclusions(
                        &exclusions.iter().map(String::as_str).collect::<Vec<_>>(),
                    )
                    .map_err(|_| CREATE)?;
                    Intent::Create(setup, exclusions)
                } else {
                    Intent::Init(setup)
                }
            }
            ("status", _) => Intent::Status,
            ("rotate", _) => Intent::Change(Change::Rotate),
            ("retire", _) => Intent::Change(Change::Retire),
            ("backup", Some(path)) => Intent::Offline(Offline::Backup(path)),
            ("restore", Some(path)) => Intent::Offline(Offline::Restore(
                path,
                RestoreOptions {
                    logical,
                    disk,
                    #[cfg(target_os = "linux")]
                    fields,
                },
            )),
            ("reconcile", _) => Intent::Offline(Offline::Reconcile { known }),
            _ => return Err(USAGE),
        };
        Ok(Self {
            account,
            #[cfg(target_os = "linux")]
            enrollment,
            intent,
            non_interactive,
            key_fd,
            pipe: None,
        })
    }

    pub(super) fn take_offline(&mut self) -> Option<Offline> {
        if matches!(self.intent, Intent::Offline(_)) {
            let Intent::Offline(operation) = std::mem::replace(&mut self.intent, Intent::Status)
            else {
                unreachable!()
            };
            Some(operation)
        } else {
            None
        }
    }

    /// At process entry, before the runtime or the macOS getconf child can
    /// acquire or inherit a descriptor. Keep only the close-on-exec copy.
    pub(crate) fn capture_pipe(&mut self) -> Result<(), Failure> {
        if let Some(fd) = self.key_fd.take() {
            let pipe = BackupPipe::duplicate_inherited(fd).map_err(|_| Failure::KeyPipe)?;
            nix::unistd::close(fd).map_err(|_| Failure::KeyPipe)?;
            self.pipe = Some(pipe);
        }
        Ok(())
    }

    pub(crate) fn require_terminal(&self) -> Result<(), Failure> {
        match &self.intent {
            Intent::Status | Intent::Offline(Offline::Backup(_)) => {}
            Intent::Init(_) if self.non_interactive || !terminal() => {
                return Err(Failure::Terminal);
            }
            Intent::Create(..) if self.non_interactive || !terminal() => {
                return Err(Failure::CreateTerminal);
            }
            Intent::Change(_) if self.non_interactive || !terminal() => {
                return Err(Failure::ChangeTerminal);
            }
            Intent::Offline(Offline::Restore(..) | Offline::Reconcile { .. }) if !terminal() => {
                return Err(Failure::RecoveryTerminal);
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn default_account() -> Result<PathBuf, Failure> {
        let home = account_home().map_err(|_| Failure::Location)?;
        #[cfg(target_os = "linux")]
        let path = home.join(".local/share/collective");
        #[cfg(target_os = "macos")]
        let path = home.join("Library/Application Support/Collective");
        Ok(path)
    }

    pub(super) fn target(&self) -> Result<Target, Failure> {
        Ok(Target {
            account: self
                .account
                .clone()
                .map_or_else(Self::default_account, Ok)?,
            #[cfg(target_os = "linux")]
            enrollment: match &self.enrollment {
                Some(path) => path.clone(),
                None => account_home()
                    .map_err(|_| Failure::Location)?
                    .join(".config/collective/linux-enrollment"),
            },
        })
    }
}
