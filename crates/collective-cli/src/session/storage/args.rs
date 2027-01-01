use std::collections::BTreeSet;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use collective_storage_fs::account_home;
use serde::{Deserialize, Serialize};

#[cfg(target_os = "linux")]
use super::enrollment::Fields;
use super::{Change, Failure, Target, terminal};

const USAGE: &str = "Expected 'collective storage init', 'storage status', 'storage rotate' or 'storage retire' with valid storage options. Never supply a password, key or vault filename.";
const SIZE: &str = "Use positive whole bytes, MiB or GiB. The disk limit must cover the logical limit and be at least 4 MiB. Check for overflow.";
const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;
const FLOOR: u64 = 4 * MIB;

#[derive(Clone, Copy, Deserialize, Serialize)]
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

pub(super) enum Intent {
    Status,
    Init(Setup),
    Change(Change),
}

pub(crate) struct Command {
    account: Option<PathBuf>,
    #[cfg(target_os = "linux")]
    enrollment: Option<PathBuf>,
    pub(super) intent: Intent,
    pub(super) non_interactive: bool,
}

impl Command {
    pub(crate) fn parse(mut args: impl Iterator<Item = OsString>) -> Result<Self, &'static str> {
        let verb = args.next().ok_or(USAGE)?;
        let init = verb == "init";
        let (mut account, mut non_interactive) = (None, false);
        let (mut logical, mut disk) = (None, None);
        #[cfg(target_os = "linux")]
        let (mut enrollment, mut fields) = (None, Fields::default());
        let mut seen = BTreeSet::new();
        while let Some(option) = args.next() {
            if !seen.insert(option.clone()) {
                return Err(USAGE);
            }
            if option == "--non-interactive" {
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
                "--store-dir" if valid_path(Path::new(&value)) => account = Some(value.into()),
                "--logical-limit" if init => logical = Some(bytes(&value)?),
                "--disk-limit" if init => disk = Some(bytes(&value)?),
                #[cfg(target_os = "linux")]
                "--enrollment-file" if super::enrollment::valid_file(Path::new(&value)) => {
                    enrollment = Some(value.into())
                }
                #[cfg(target_os = "linux")]
                name if init => fields.set(name, value).ok_or(USAGE)?,
                _ => return Err(USAGE),
            }
        }
        let intent = match verb.to_str() {
            Some("status") => Intent::Status,
            Some("rotate") => Intent::Change(Change::Rotate),
            Some("retire") => Intent::Change(Change::Retire),
            Some("init") => Intent::Init(Setup {
                limits: Ceilings::new(logical, disk).ok_or(SIZE)?,
                #[cfg(target_os = "linux")]
                fields,
            }),
            _ => return Err(USAGE),
        };
        Ok(Self {
            account,
            #[cfg(target_os = "linux")]
            enrollment,
            intent,
            non_interactive,
        })
    }

    pub(crate) fn require_terminal(&self) -> Result<(), Failure> {
        if self.non_interactive || !terminal() {
            match self.intent {
                Intent::Status => {}
                Intent::Init(_) => return Err(Failure::Terminal),
                Intent::Change(_) => return Err(Failure::ChangeTerminal),
            }
        }
        Ok(())
    }

    pub(super) fn target(&self) -> Result<Target, Failure> {
        let home = || account_home().map_err(|_| Failure::Location);
        let account = match &self.account {
            Some(path) => path.clone(),
            #[cfg(target_os = "linux")]
            None => home()?.join(".local/share/collective"),
            #[cfg(target_os = "macos")]
            None => home()?.join("Library/Application Support/Collective"),
        };
        Ok(Target {
            account,
            #[cfg(target_os = "linux")]
            enrollment: match &self.enrollment {
                Some(path) => path.clone(),
                None => home()?.join(".config/collective/linux-enrollment"),
            },
        })
    }
}
