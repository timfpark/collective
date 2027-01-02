//! KeePassXC settings are not a vault. Trust only the explicitly reviewed
//! four fields, installed outside the account and never overwritten.

use std::io::{self, Read, Write};
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use collective_storage_fs::{PrivateDirectory, PrivateLocation};
use serde::{Deserialize, Serialize};

use super::args::{valid_path, visible};
use super::owner::AccountStoreBackend;
use super::{Error, Failure, Stamp, Terminal};

const MAX_FILE: usize = 8192;
const COLLECTION: &str = "/org/freedesktop/secrets/collection/";
type FileId = (u64, u64);

pub(super) fn valid_file(path: &Path) -> bool {
    valid_path(path)
        && path
            .extension()
            .is_none_or(|ext| !ext.eq_ignore_ascii_case("kdbx") && !ext.eq_ignore_ascii_case("kdb"))
}

fn program(value: &str) -> bool {
    valid_path(Path::new(value)) && value.ends_with("/keepassxc")
}

fn collection(value: &str) -> bool {
    value.len() <= 1024
        && value.strip_prefix(COLLECTION).is_some_and(|name| {
            !name.is_empty()
                && !name.eq_ignore_ascii_case("session")
                && !name.eq_ignore_ascii_case("default")
                && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        })
}

fn label(value: &str) -> bool {
    visible(value)
        && value.len() <= 256
        && !value.contains(['/', '\\'])
        && !value.eq_ignore_ascii_case("session")
        && !value.to_ascii_lowercase().ends_with(".kdbx")
}

fn bus(value: &str) -> bool {
    value.len() <= 1024
        && value.strip_prefix("unix:path=").is_some_and(|path| {
            valid_path(Path::new(path))
                && path
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"/_-.".contains(&b))
        })
}

#[derive(Default)]
pub(super) struct Fields {
    executable: Option<String>,
    collection_path: Option<String>,
    collection_label: Option<String>,
    bus_address: Option<String>,
}

impl Fields {
    pub fn set(&mut self, name: &str, value: String) -> Option<()> {
        match name {
            "--keepassxc-bin" if program(&value) => self.executable = Some(value),
            "--secret-collection-path" if collection(&value) => self.collection_path = Some(value),
            "--secret-collection-label" if label(&value) => self.collection_label = Some(value),
            "--session-bus" if bus(&value) => self.bus_address = Some(value),
            _ => return None,
        }
        Some(())
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Enrollment {
    executable: String,
    collection_path: String,
    collection_label: String,
    bus_address: String,
}

impl Enrollment {
    fn valid(&self) -> bool {
        program(&self.executable)
            && collection(&self.collection_path)
            && label(&self.collection_label)
            && bus(&self.bus_address)
    }

    #[cfg(target_os = "linux")]
    pub fn provider(&self) -> collective_storage_fs::LinuxEnrollment {
        collective_storage_fs::LinuxEnrollment {
            executable: self.executable.clone().into(),
            collection_path: self.collection_path.clone(),
            collection_label: self.collection_label.clone(),
            bus_address: self.bus_address.clone(),
        }
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Proposal {
    parent: Stamp,
    previous: Option<FileId>,
    pub values: Enrollment,
}

#[derive(Eq, PartialEq)]
pub(super) struct Saved {
    id: FileId,
    pub values: Enrollment,
}

fn read(dir: &PrivateDirectory, name: &str) -> Result<Option<Saved>, Failure> {
    let mut file = match dir.open_file(name) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            dir.recheck().map_err(|_| Failure::Enrollment)?;
            return Ok(None);
        }
        Err(_) => return Err(Failure::Enrollment),
    };
    let mut bytes = Vec::new();
    (&mut file)
        .take((MAX_FILE + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| Failure::Enrollment)?;
    dir.recheck_file(name, &file)
        .map_err(|_| Failure::Enrollment)?;
    let stat = file.metadata().map_err(|_| Failure::Enrollment)?;
    if bytes.len() > MAX_FILE || stat.len() != bytes.len() as u64 {
        return Err(Failure::Enrollment);
    }
    let values: Enrollment = serde_json::from_slice(&bytes).map_err(|_| Failure::Enrollment)?;
    if !values.valid() {
        return Err(Failure::Enrollment);
    }
    Ok(Some(Saved {
        id: (stat.dev(), stat.ino()),
        values,
    }))
}

pub(super) struct Settings<'a> {
    parent: PrivateLocation,
    name: &'a str,
    pub saved: Option<Saved>,
}

impl<'a> Settings<'a> {
    pub fn inspect(backend: &dyn AccountStoreBackend, path: &'a Path) -> Result<Self, Failure> {
        if !valid_file(path) {
            return Err(Failure::Enrollment);
        }
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or(Failure::Enrollment)?;
        let parent = backend
            .inspect(path.parent().ok_or(Failure::Enrollment)?)
            .map_err(|_| Failure::Enrollment)?;
        let saved = match parent.existing().map_err(|_| Failure::Enrollment)? {
            Some(dir) => read(&dir, name)?,
            None => None,
        };
        Ok(Self {
            parent,
            name,
            saved,
        })
    }

    pub fn check(&self, proposal: &Proposal) -> Result<(), Failure> {
        if !proposal.values.valid()
            || self.parent.identity().map_err(|_| Failure::Enrollment)? != proposal.parent
            || self.saved.as_ref().map(|s| s.id) != proposal.previous
            || self
                .saved
                .as_ref()
                .is_some_and(|s| s.values != proposal.values)
        {
            return Err(Failure::Enrollment);
        }
        Ok(())
    }

    pub fn install(self, proposal: &Proposal) -> Result<Saved, Failure> {
        self.check(proposal)?;
        let dir = self.parent.prepare()?;
        if self.saved.is_none() {
            let bytes = serde_json::to_vec(&proposal.values).map_err(|_| Failure::Enrollment)?;
            if bytes.len() > MAX_FILE {
                return Err(Failure::Enrollment);
            }
            let mut file = dir
                .create_file(self.name)
                .map_err(|_| Failure::Enrollment)?;
            file.write_all(&bytes)
                .map_err(|_| Failure::UnknownOutcome)?;
            dir.sync_file(self.name, &file)?;
        } else {
            // A prior setup might have been interrupted at its sync barrier.
            let file = dir.open_file(self.name).map_err(|_| Failure::Enrollment)?;
            dir.sync_file(self.name, &file)?;
        }
        let saved = read(&dir, self.name)?.ok_or(Failure::Enrollment)?;
        if saved.values != proposal.values || proposal.previous.is_some_and(|id| id != saved.id) {
            return Err(Failure::Enrollment);
        }
        Ok(saved)
    }
}

async fn field(
    supplied: Option<String>,
    saved: Option<&str>,
    prompt: &str,
    tty: &mut impl Terminal,
) -> Result<String, Error> {
    match (supplied, saved) {
        (Some(value), _) => Ok(value),
        (None, Some(value)) => Ok(value.to_owned()),
        (None, None) => {
            let value = tty.ask(prompt).await?;
            if value.is_empty() {
                return Err(Failure::Declined.into());
            }
            Ok(value)
        }
    }
}

pub(super) async fn review(
    backend: &dyn AccountStoreBackend,
    path: &Path,
    fields: Fields,
    tty: &mut impl Terminal,
    notice: &mut String,
) -> Result<Proposal, Error> {
    let settings = Settings::inspect(backend, path)?;
    let saved = settings.saved.as_ref().map(|s| &s.values);
    let values = Enrollment {
        executable: field(
            fields.executable,
            saved.map(|s| s.executable.as_str()),
            "KeePassXC program: ",
            tty,
        )
        .await?,
        collection_path: field(
            fields.collection_path,
            saved.map(|s| s.collection_path.as_str()),
            "Collection path: ",
            tty,
        )
        .await?,
        collection_label: field(
            fields.collection_label,
            saved.map(|s| s.collection_label.as_str()),
            "Unlocked vault label (not a password or filename): ",
            tty,
        )
        .await?,
        bus_address: fields
            .bus_address
            .or_else(|| saved.map(|s| s.bus_address.clone()))
            .unwrap_or_else(|| {
                format!(
                    "unix:path=/run/user/{}/bus",
                    rustix::process::geteuid().as_raw()
                )
            }),
    };
    let proposal = Proposal {
        parent: settings
            .parent
            .identity()
            .map_err(|_| Failure::Enrollment)?,
        previous: settings.saved.as_ref().map(|s| s.id),
        values,
    };
    settings.check(&proposal)?;
    let values = &proposal.values;
    let action = if saved.is_none() {
        "Save these settings in"
    } else {
        "Use settings in"
    };
    notice.push_str(&format!(
        "KeePassXC program: {}\nCollection path: {}\nUnlocked vault label: {}\nSession bus: {}\n\
         {action} {}\nUse a dedicated, password-protected vault saved locally, not synchronized.\n",
        values.executable,
        values.collection_path,
        values.collection_label,
        values.bus_address,
        path.display()
    ));
    Ok(proposal)
}
