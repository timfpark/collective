//! The account directory lock serializes selection, not session work. Each
//! owner holds its own subdirectory lock through teardown. No PID, address,
//! consent or session records are written to disk.

use std::fs::{File, TryLockError};
use std::io;
use std::path::Path;
use std::time::Duration;

use tokio::time::{sleep, timeout};

use super::{
    Action, Error, Handlers, Operation, Owner, READER_ACTION, Role, STATUS, STOP, Sessions, Status,
    UNSERVE, reader, share, status,
};
use crate::control::{self, Attachment, Rejection, Server};

const STOPPED: &str = "Stopped. No peer listener. No automatic start.\n";
const NOT_SERVING: &str = "Not serving. No snapshot to withdraw.\n";

impl Owner {
    const ALL: [Self; 3] = [
        Self::Host,
        Self::Standalone(Role::Reader),
        Self::Standalone(Role::Share),
    ];

    fn directory(self) -> &'static str {
        match self {
            Self::Host => "host",
            Self::Standalone(Role::Reader) => "reader",
            Self::Standalone(Role::Share) => "share",
        }
    }
}

pub(super) enum Selection {
    Output(Vec<u8>),
    Open(Option<(Attachment, Owner)>),
    Prepared(control::Prepared),
    Share(share::Pending),
    Own(Server, Owner, Vec<u8>),
}

async fn lock(directory: &File) -> io::Result<()> {
    loop {
        match directory.try_lock() {
            Ok(()) => return Ok(()),
            Err(TryLockError::WouldBlock) => sleep(Duration::from_millis(5)).await,
            Err(TryLockError::Error(error)) => return Err(error),
        }
    }
}

async fn account_lock(root: &Path, create: bool) -> Result<Option<File>, Error> {
    let Some(gate) = control::directory(root, create)? else {
        return Ok(None);
    };
    timeout(control::DEADLINE, lock(&gate))
        .await
        .map_err(|_| Error::Unknown)??;
    Ok(Some(gate))
}

pub(super) async fn select(root: &Path, operation: &Operation<'_>) -> Result<Selection, Error> {
    let starting = matches!(
        operation,
        Operation::Start(..) | Operation::Join(_) | Operation::Serve(_)
    );
    let Some(gate) = account_lock(root, starting).await? else {
        return match operation {
            Operation::OneShot(..) => Ok(Selection::Open(None)),
            Operation::Reader(_) => Err(Rejection::NotJoined.into()),
            Operation::Unserve => Ok(Selection::Output(NOT_SERVING.into())),
            Operation::Status => Ok(Selection::Output(Status::default().display().into_bytes())),
            Operation::Stop => Ok(Selection::Output(STOPPED.into())),
            _ => Err(Error::Unknown),
        };
    };

    if matches!(operation, Operation::Unserve) {
        return unserve(root).await;
    }
    if matches!(operation, Operation::Stop) {
        // A stale reader must not prevent withdrawal of a reachable share.
        // Keep the gate until all releases; never report partial success.
        let mut result = Ok(());
        for owner in Owner::ALL {
            result = result.and(stop(&root.join(owner.directory()), owner).await.map(|_| ()));
        }
        result?;
        return Ok(Selection::Output(STOPPED.into()));
    }

    let mut status = Status::default();
    for owner in Owner::ALL {
        status.check(root, owner).await?;
    }

    let (owner, input) = match operation {
        Operation::Start(owner, input) => (*owner, input.to_vec()),
        Operation::Join(link) => (
            Owner::Standalone(Role::Reader),
            link.to_string().into_bytes(),
        ),
        Operation::Serve(path) => {
            if status.share != 0 {
                return Err(Rejection::Conflict.into());
            }
            if status.host {
                let client = Attachment::connect(&root.join(Owner::Host.directory())).await?;
                drop(gate);
                return Ok(Selection::Share(share::attach(client, path).await?));
            }
            (Owner::Standalone(Role::Share), Vec::new())
        }
        Operation::OneShot(..) => {
            if !status.host {
                return Ok(Selection::Open(None));
            }
            let client = Attachment::connect(&root.join(Owner::Host.directory())).await?;
            return Ok(Selection::Open(Some((client, Owner::Host))));
        }
        Operation::Reader(action) => {
            if status.reader != 1 {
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
                return leave(&dir, &status, action).await;
            }
            let client = Attachment::connect(&dir).await?;
            drop(gate);
            if matches!(action, Action::Open(_)) {
                return Ok(Selection::Open(Some((client, owner))));
            }
            let reply = if matches!(action, Action::List(_)) {
                client
                    .listing(READER_ACTION, &action.encode())
                    .await??
                    .output()?
            } else {
                client.command(READER_ACTION, &action.encode()).await??
            };
            return Ok(Selection::Output(reply));
        }
        Operation::Status => return Ok(Selection::Output(status.display().into_bytes())),
        Operation::Stop | Operation::Unserve => unreachable!(),
    };
    if let Owner::Standalone(role) = owner
        && status.host
    {
        let client = Attachment::connect(&root.join(Owner::Host.directory())).await?;
        drop(gate);
        return Ok(Selection::Prepared(
            client.prepare(role as u8, &input).await?,
        ));
    }
    let conflict = match owner {
        Owner::Host => status.host || status.reader != 0 || status.share != 0,
        Owner::Standalone(Role::Reader) => status.reader != 0,
        Owner::Standalone(Role::Share) => status.share != 0,
    };
    if conflict {
        return Err(Rejection::Conflict.into());
    }
    let server = Server::bind(&root.join(owner.directory()), false).await?;
    Ok(Selection::Own(server, owner, input))
}

async fn stop(dir: &Path, owner: Owner) -> Result<bool, Error> {
    if !control::occupied(dir)? {
        return Ok(false);
    }
    let ack = control::request(dir, STOP, &[owner.tag()]).await?;
    if !matches!(ack, Ok(bytes) if bytes.is_empty()) || control::occupied(dir)? {
        return Err(Error::Unknown);
    }
    Ok(true)
}

async fn leave(dir: &Path, status: &Status, action: &Action) -> Result<Selection, Error> {
    let reply = control::request(dir, READER_ACTION, &action.encode()).await?;
    let (owner, share) = match (status.host, reply.as_deref()) {
        (true, Ok([share @ 0..=2])) if control::occupied(dir)? => {
            ("Foreground host still running.", *share)
        }
        (false, Ok([])) if !control::occupied(dir)? => ("Standalone join ended.", status.share),
        (_, Err(Rejection::NotJoined)) => return Err(Rejection::NotJoined.into()),
        _ => return Err(Error::Unknown),
    };
    let left = reader::left(action.alias());
    let sharing = status::sharing(share);
    Ok(Selection::Output(
        format!("{left}\n{owner} {sharing}\n").into_bytes(),
    ))
}

async fn unserve(root: &Path) -> Result<Selection, Error> {
    let host = root.join(Owner::Host.directory());
    let message = if control::occupied(&host)? {
        match control::request(&host, UNSERVE, &[]).await??.as_slice() {
            [1] => "Foreground host still running.",
            [0] => return Ok(Selection::Output(NOT_SERVING.into())),
            _ => return Err(Error::Unknown),
        }
    } else {
        // A standalone share is the entire owner. Require its normal shutdown
        // acknowledgement and endpoint release, without probing the reader.
        let owner = Owner::Standalone(Role::Share);
        if !stop(&root.join(owner.directory()), owner).await? {
            return Ok(Selection::Output(NOT_SERVING.into()));
        }
        "Standalone serve ended."
    };
    Ok(Selection::Output(
        format!(
            "Sharing withdrawn. Peer listener and connections closed; snapshot discarded. \
         {message} Others may still have copies.\n"
        )
        .into_bytes(),
    ))
}

impl Status {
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
