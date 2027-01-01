//! The account directory lock serializes selection, not session work. Each
//! owner holds its own subdirectory lock through teardown. No PID, address,
//! consent or session records are written to disk.

use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::time::{sleep, timeout};

use super::{
    Action, Error, Handlers, Operation, Owner, READER_ACTION, Role, STATUS, STOP, Sessions, Status,
    UNSERVE, reader, share,
    status::{STOPPED, Sharing},
    storage::Failure,
};
use crate::control::{self, Attachment, Endpoint, Lease, Rejection, Server};

const NOT_SERVING: &str = "Not serving. No snapshot to withdraw.";

// Check the OS directory itself as private, not just as an ancestor of
// the registry. Only the registry can be created by a starting session.
fn runtime_root(parent: &Path) -> io::Result<PathBuf> {
    control::directory(parent, false)?.ok_or(ErrorKind::NotFound)?;
    Ok(parent.join("collective"))
}

#[cfg(target_os = "linux")]
pub(super) fn default_root() -> io::Result<PathBuf> {
    linux_root(Path::new("/run/user"))
}

#[cfg(any(target_os = "linux", test))]
fn linux_root(users: &Path) -> io::Result<PathBuf> {
    let uid = rustix::process::geteuid().as_raw();
    match runtime_root(&users.join(uid.to_string())) {
        Err(error) if error.kind() == ErrorKind::NotFound => {
            Ok(PathBuf::from(format!("/tmp/collective-{uid}")))
        }
        result => result,
    }
}

#[cfg(target_os = "macos")]
pub(super) fn default_root() -> io::Result<PathBuf> {
    use std::process::{Command, Stdio};

    let output = Command::new("/usr/bin/getconf")
        .arg("DARWIN_USER_TEMP_DIR")
        .env_clear()
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()?;
    darwin_root(&output)
}

#[cfg(any(target_os = "macos", test))]
fn darwin_root(output: &std::process::Output) -> io::Result<PathBuf> {
    if !output.status.success() {
        return Err(io::Error::other("DARWIN_USER_TEMP_DIR lookup failed"));
    }
    runtime_root(&darwin_temp_dir(&output.stdout)?)
}

#[cfg(any(target_os = "macos", test))]
fn darwin_temp_dir(stdout: &[u8]) -> io::Result<PathBuf> {
    let dir = str::from_utf8(stdout)
        .map_err(|_| ErrorKind::InvalidData)?
        .strip_suffix('\n')
        .filter(|dir| dir.starts_with('/') && !dir.contains(['\n', '\r', '\0']))
        .ok_or(ErrorKind::InvalidData)?;
    // Spell out the system /var symlink without following any other links.
    let path = Path::new(dir);
    Ok(match path.strip_prefix("/var") {
        Ok(rest) => Path::new("/private/var").join(rest),
        Err(_) => path.to_owned(),
    })
}

impl Owner {
    const ALL: [Self; 4] = [
        Self::Host,
        Self::Standalone(Role::Reader),
        Self::Standalone(Role::Share),
        Self::Storage,
    ];

    fn directory(self) -> &'static str {
        match self {
            Self::Host => "host",
            Self::Standalone(Role::Reader) => "reader",
            Self::Standalone(Role::Share) => "share",
            Self::Storage => "storage",
        }
    }
}

pub(super) enum Selection {
    Output(Vec<u8>),
    Status(Status),
    Open(Option<(Attachment, Owner)>),
    Prepared(control::Prepared, Vec<u8>),
    Share(share::Pending),
    Own(Server, Owner, Vec<u8>),
}

pub(crate) async fn account_lock(root: &Path, create: bool) -> Result<Option<Lease>, Error> {
    let Some(mut gate) = control::directory(root, create)? else {
        return Ok(None);
    };
    timeout(control::DEADLINE, async {
        while !gate.try_lock()? {
            sleep(Duration::from_millis(5)).await;
        }
        Ok(Some(gate))
    })
    .await
    .map_err(|_| Error::Unknown)?
}

/// Discovery must not create so much as a runtime directory before review.
/// Keep a selected host connection, never its name for a later lookup.
pub(super) async fn storage_host(root: &Path) -> Result<Option<Attachment>, Error> {
    let Some(gate) = storage_selection(root).await? else {
        return Ok(None);
    };
    let client = Attachment::connect(&root.join(Owner::Host.directory())).await?;
    gate.verify(root)?;
    Ok(Some(client))
}

/// Recovery may probe for a running owner, but never connects or forwards
/// a request. Standalone reservation checks the selection again.
pub(super) async fn require_stopped_host(root: &Path) -> Result<(), Error> {
    if storage_selection(root).await?.is_some() {
        return Err(Failure::HostRunning.into());
    }
    Ok(())
}

async fn storage_selection(root: &Path) -> Result<Option<Lease>, Error> {
    let Some(gate) = account_lock(root, false).await? else {
        return Ok(None);
    };
    gate.verify(root)?;
    let host = root.join(Owner::Host.directory());
    let running = control::occupied(&host)?;
    if control::occupied(&root.join(Owner::Storage.directory()))? {
        return Err(if running {
            Error::Unknown
        } else {
            Failure::Busy.into()
        });
    }
    gate.verify(root)?;
    Ok(running.then_some(gate))
}

/// Recheck a standalone selection after consent. A new host cannot inherit
/// that consent. This slot protects selection, not the durable directory.
pub(super) async fn reserve_storage(root: &Path) -> Result<Server, Error> {
    let gate = account_lock(root, true).await?.ok_or(Error::Unknown)?;
    gate.verify(root)?;
    if control::occupied(&root.join(Owner::Host.directory()))? {
        return Err(Error::Unknown);
    }
    let dir = root.join(Owner::Storage.directory());
    if control::occupied(&dir)? {
        return Err(Failure::Busy.into());
    }
    let server = Server::bind(&dir)?;
    gate.verify(root)?;
    Ok(server)
}

pub(super) async fn select(
    root: &Path,
    operation: &Operation<'_>,
    verbose: bool,
) -> Result<Selection, Error> {
    let starting = matches!(
        operation,
        Operation::Start(..) | Operation::Join(_) | Operation::Serve { .. }
    );
    let Some(gate) = account_lock(root, starting).await? else {
        return match operation {
            Operation::OneShot(..) => Ok(Selection::Open(None)),
            Operation::Reader(_) => Err(Rejection::NotJoined.into()),
            Operation::Unserve(Some(_)) => Err(Error::WithdrawTarget),
            Operation::Unserve(None) => Ok(Selection::Output(
                format!("{NOT_SERVING} No sessions running.\n").into_bytes(),
            )),
            Operation::Status | Operation::Aliases | Operation::Shares | Operation::Link { .. } => {
                Ok(Selection::Status(Status::default()))
            }
            Operation::Stop { .. } => Ok(Selection::Output(format!("{STOPPED}\n").into_bytes())),
            _ => Err(Error::Unknown),
        };
    };

    gate.verify(root)?;
    if let Operation::Unserve(name) = operation {
        let result = unserve(root, name.as_deref()).await?;
        gate.verify(root)?;
        return Ok(result);
    }
    if let Operation::Stop { recover_stale } = operation {
        // A stale reader must not prevent withdrawal of a reachable share.
        // Keep the gate until all releases; never report partial success.
        let recovery = recover_stale.then_some(&gate);
        let mut result = Ok(());
        for owner in Owner::ALL {
            gate.verify(root)?;
            let stopped = stop(&root.join(owner.directory()), owner, recovery).await;
            result = result.and(stopped.map(|_| ()));
        }
        result?;
        gate.verify(root)?;
        for owner in Owner::ALL {
            if control::occupied(&root.join(owner.directory()))? {
                return Err(Error::Unknown);
            }
        }
        return Ok(Selection::Output(format!("{STOPPED}\n").into_bytes()));
    }

    let status = Status::load(root).await?;
    gate.verify(root)?;

    let (owner, input) = match operation {
        Operation::Start(owner, input) => (*owner, input.to_vec()),
        Operation::Join(join) => {
            if !status.host && status.readers.occupied() {
                return Err(Error::ReaderPrompt);
            }
            (Owner::Standalone(Role::Reader), join.encode())
        }
        Operation::Serve { path, name } => {
            let standalone = Owner::Standalone(Role::Share);
            if status.host || status.shares.occupied() {
                let owner = if status.host { Owner::Host } else { standalone };
                let client = Attachment::connect(&root.join(owner.directory())).await?;
                drop(gate);
                return Ok(Selection::Share(
                    share::attach(client, path, name.as_deref(), status.host, verbose).await?,
                ));
            }
            (standalone, Vec::new())
        }
        Operation::OneShot(..) => {
            if !status.host {
                return Ok(Selection::Open(None));
            }
            let client = Attachment::connect(&root.join(Owner::Host.directory())).await?;
            return Ok(Selection::Open(Some((client, Owner::Host))));
        }
        Operation::Reader(action) => {
            if status.readers.joined.is_empty() {
                return Err(Rejection::NotJoined.into());
            }
            let owner = if status.host {
                Owner::Host
            } else {
                Owner::Standalone(Role::Reader)
            };
            let dir = root.join(owner.directory());
            if matches!(action, Action::Leave(_)) {
                // As for stop, keep the account gate through endpoint release.
                return leave(root, &dir, status.host, action).await;
            }
            let client = Attachment::connect(&dir).await?;
            drop(gate);
            if let Action::Rename { old, new } = action {
                let reply = client.command(READER_ACTION, &action.encode()).await??;
                if reply != new.as_bytes() {
                    return Err(Error::Unknown);
                }
                return Ok(Selection::Output(
                    format!("{}\n", reader::renamed(old, new)).into_bytes(),
                ));
            }
            if matches!(action, Action::Open(_)) {
                return Ok(Selection::Open(Some((client, owner))));
            }
            let listing = client.listing(READER_ACTION, &action.encode()).await??;
            return Ok(Selection::Output(listing.output(verbose)?));
        }
        Operation::Status | Operation::Aliases | Operation::Shares | Operation::Link { .. } => {
            return Ok(Selection::Status(status));
        }
        Operation::Stop { .. } | Operation::Unserve(_) | Operation::Storage(_) => unreachable!(),
    };
    if owner == Owner::Standalone(Role::Reader) && status.host {
        let client = Attachment::connect(&root.join(Owner::Host.directory())).await?;
        drop(gate);
        let mut client = client.prepare(Role::Reader as u8, &input).await?;
        let proposal = client.proposal().await??;
        reader::check(&reader::Join::decode(&input)?, &proposal)?;
        return Ok(Selection::Prepared(client, proposal));
    }
    let conflict = match owner {
        Owner::Host => {
            status.host || status.storage || status.readers.occupied() || status.shares.occupied()
        }
        Owner::Storage => return Err(Error::Unknown),
        Owner::Standalone(Role::Reader) => status.readers.occupied(),
        Owner::Standalone(Role::Share) => status.shares.occupied(),
    };
    if conflict {
        return Err(Rejection::Conflict.into());
    }
    let server = Server::bind(&root.join(owner.directory()))?;
    Ok(Selection::Own(server, owner, input))
}

async fn stop(dir: &Path, owner: Owner, recovery: Option<&Lease>) -> Result<bool, Error> {
    match control::probe(dir)? {
        Endpoint::Absent => return Ok(false),
        Endpoint::Unleased(socket) => {
            socket
                .recover_stale(recovery.ok_or(Error::Unknown)?)
                .await?;
            return Ok(false);
        }
        Endpoint::Leased => {}
    }
    let ack = control::request(dir, STOP, &[owner.tag()]).await?;
    if !matches!(ack, Ok(bytes) if bytes.is_empty()) || control::occupied(dir)? {
        return Err(Error::Unknown);
    }
    Ok(true)
}

async fn leave(root: &Path, dir: &Path, host: bool, action: &Action) -> Result<Selection, Error> {
    let reply = control::request(dir, READER_ACTION, &action.encode()).await?;
    match (host, reply.as_deref()) {
        (true, Ok([state])) if control::occupied(dir)? => {
            Sharing::decode(*state)?;
        }
        (false, Ok([0])) if control::occupied(dir)? => {}
        (false, Ok([])) if !control::occupied(dir)? => {}
        (_, Err(Rejection::NotJoined)) => return Err(Rejection::NotJoined.into()),
        _ => return Err(Error::Unknown),
    }
    let left = Status::load(root).await?.left(action.alias());
    Ok(Selection::Output(format!("{left}\n").into_bytes()))
}

enum Withdrawal {
    NoOffer,
    CancelledReview,
    Withdrawn,
}

async fn unserve(root: &Path, name: Option<&str>) -> Result<Selection, Error> {
    let host = root.join(Owner::Host.directory());
    let standalone = root.join(Owner::Standalone(Role::Share).directory());
    // Withdraw first, even if the independent reader cannot be reached.
    // A name never resolves ambiguity about the owner.
    let withdrawn = match (control::occupied(&host)?, control::occupied(&standalone)?) {
        (true, true) => return Err(Error::Unknown),
        (true, false) => withdraw(&host, true, name).await?,
        (false, true) => withdraw(&standalone, false, name).await?,
        (false, false) if name.is_some() => return Err(Error::WithdrawTarget),
        (false, false) => Withdrawal::NoOffer,
    };
    let message = match (withdrawn, name) {
        (Withdrawal::Withdrawn, Some(name)) => format!(
            "Stopped sharing {name}. Bytes already sent cannot be recalled. Others may still have copies."
        ),
        (Withdrawal::Withdrawn, None) => {
            "Sharing withdrawn. Peer listener closed. Others may still have copies.".into()
        }
        (Withdrawal::CancelledReview, _) => {
            "Pending share cancelled. No permission granted.".into()
        }
        (Withdrawal::NoOffer, _) => NOT_SERVING.into(),
    };
    let status = Status::load(root).await?;
    let remaining = status.remaining();
    let next = if status.readers.joined.is_empty() {
        ""
    } else {
        " To close a reader: collective leave <alias>"
    };
    Ok(Selection::Output(
        format!("{message}\n{remaining}{next}\n").into_bytes(),
    ))
}

/// Keep the account gate and the selected stream through the stamped
/// receipt. Only a final standalone withdrawal can release the endpoint.
async fn withdraw(dir: &Path, host: bool, name: Option<&str>) -> Result<Withdrawal, Error> {
    let input = name.unwrap_or_default().as_bytes();
    let mut client = Attachment::connect(dir)
        .await?
        .prepare(UNSERVE, input)
        .await?;
    let rejected = |reason| match reason {
        Rejection::Conflict if name.is_none() => Error::NameRequired,
        Rejection::Conflict => Error::WithdrawTarget,
        _ => Error::Unknown,
    };
    let binding = client.proposal().await?.map_err(rejected)?;
    if binding.is_empty() {
        if !host
            || name.is_some()
            || !client.commit().await?.map_err(rejected)?.is_empty()
            || !control::occupied(dir)?
        {
            return Err(Error::Unknown);
        }
        return Ok(Withdrawal::NoOffer);
    }
    control::OfferId::parse(binding.strip_suffix(input).ok_or(Error::Unknown)?)?;
    let receipt = client.commit().await?.map_err(rejected)?;
    let Some([active @ 0..=1, released @ 0..=1]) = receipt.strip_prefix(binding.as_slice()) else {
        return Err(Error::Unknown);
    };
    if (host && *released == 1) || control::occupied(dir)? != (*released == 0) {
        return Err(Error::Unknown);
    }
    Ok(if *active == 1 {
        Withdrawal::Withdrawn
    } else {
        Withdrawal::CancelledReview
    })
}

impl Status {
    // The caller holds the account gate. Use a fresh view after a change:
    // a pending join or offer may have finished while a reader drained.
    async fn load(root: &Path) -> Result<Self, Error> {
        let mut status = Self::default();
        for owner in Owner::ALL {
            status.check(root, owner).await?;
        }
        Ok(status)
    }

    pub(super) async fn after_exit(root: &Path) -> Result<Self, Error> {
        let _gate = account_lock(root, false).await?.ok_or(Error::Unknown)?;
        Self::load(root).await
    }

    /// Use the prompt's own reader and check the independent share at
    /// reporting time, not just before starting a potentially slow join.
    pub(super) async fn for_reader(
        root: &Path,
        sessions: &Sessions<impl Handlers>,
    ) -> Result<Self, Error> {
        let _gate = account_lock(root, false).await?.ok_or(Error::Unknown)?;
        if control::occupied(&root.join(Owner::Host.directory()))?
            || !control::occupied(&root.join(sessions.owner.directory()))?
        {
            return Err(Error::Unknown);
        }
        let mut status = Self::default();
        let reply = sessions.status().await.map_err(|_| Error::Unknown)?;
        status.include(sessions.owner, &reply)?;
        status.check(root, Owner::Standalone(Role::Share)).await?;
        status.check(root, Owner::Storage).await?;
        Ok(status)
    }

    async fn check(&mut self, root: &Path, owner: Owner) -> Result<(), Error> {
        let dir = root.join(owner.directory());
        if control::occupied(&dir)? {
            let reply = control::request(&dir, STATUS, &[]).await?;
            self.include(owner, &reply.map_err(|_| Error::Unknown)?)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::fs::{self, Permissions};
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt, symlink};

    use super::*;
    use crate::control::PrivateDir;

    #[test]
    fn linux_falls_back_only_for_missing_runtime_directories() {
        let dir = PrivateDir::new();
        let users = dir.0.join("user");
        let uid = rustix::process::geteuid().as_raw();
        let runtime = users.join(uid.to_string());
        let fallback = PathBuf::from(format!("/tmp/collective-{uid}"));

        assert_eq!(linux_root(&users).unwrap(), fallback);
        fs::DirBuilder::new().mode(0o755).create(&users).unwrap();
        assert_eq!(linux_root(&users).unwrap(), fallback);
        assert!(!runtime.exists());

        fs::DirBuilder::new().mode(0o700).create(&runtime).unwrap();
        let root = linux_root(&users).unwrap();
        assert_eq!(root, runtime.join("collective"));
        assert!(!root.exists());

        // Acceptable as an ancestor, but not as the private runtime directory.
        fs::set_permissions(&runtime, Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            linux_root(&users).unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
    }

    #[test]
    fn unsafe_prefixes_do_not_count_as_a_missing_account() {
        let dir = PrivateDir::new();
        let users = dir.0.join("user");
        let denied = || {
            assert_eq!(
                linux_root(&users).unwrap_err().kind(),
                ErrorKind::PermissionDenied
            );
        };
        symlink("missing", &users).unwrap();
        denied();
        fs::remove_file(&users).unwrap();
        fs::create_dir(&users).unwrap();
        fs::set_permissions(&users, Permissions::from_mode(0o777)).unwrap();
        denied();
    }

    #[test]
    fn darwin_requires_one_absolute_path_and_expands_only_the_var_alias() {
        let expected = Path::new("/private/var/folders/ab/account/T");
        assert_eq!(
            darwin_temp_dir(b"/var/folders/ab/account/T/\n").unwrap(),
            expected
        );
        assert_eq!(
            darwin_temp_dir(b"/private/var/folders/ab/account/T/\n").unwrap(),
            expected
        );
        for invalid in ["", "undefined\n", "/var/one\n/var/two\n"] {
            assert!(darwin_temp_dir(invalid.as_bytes()).is_err());
        }
    }

    #[test]
    fn darwin_requires_a_successful_lookup_and_an_existing_private_parent() {
        use std::os::unix::process::ExitStatusExt;
        use std::process::{ExitStatus, Output};

        let dir = PrivateDir::new();
        let parent = dir.0.join("T");
        let lookup = |code| {
            darwin_root(&Output {
                status: ExitStatus::from_raw(code << 8),
                stdout: [parent.as_os_str().as_encoded_bytes(), b"/\n"].concat(),
                stderr: Vec::new(),
            })
        };

        assert_eq!(lookup(0).unwrap_err().kind(), ErrorKind::NotFound);
        fs::DirBuilder::new().mode(0o700).create(&parent).unwrap();
        assert_eq!(lookup(0).unwrap(), parent.join("collective"));
        assert!(lookup(1).is_err());
        fs::set_permissions(&parent, Permissions::from_mode(0o755)).unwrap();
        assert_eq!(lookup(0).unwrap_err().kind(), ErrorKind::PermissionDenied);
    }
}
