//! The account directory lock serializes selection, not session work. Each
//! owner holds its own subdirectory lock through teardown. No PID, address,
//! consent or session records are written to disk.

use std::fs::{File, TryLockError};
use std::io;
use std::path::Path;
use std::time::Duration;

use tokio::time::{sleep, timeout};

use super::{Error, Operation, Owner, Role, STATUS, STOP};
use crate::control::{self, Attachment, Server};

const STOPPED: &str = "Stopped. No peer listener. No automatic start.\n";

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

pub(super) enum Selection<'a> {
    Output(String),
    Prepared(control::Prepared),
    Own(Server, Owner, &'a [u8]),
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

pub(super) async fn select<'a>(
    root: &Path,
    operation: Operation<'a>,
) -> Result<Selection<'a>, Error> {
    let starting = matches!(operation, Operation::Start(..));
    let Some(gate) = control::directory(root, starting)? else {
        return Ok(Selection::Output(STOPPED.into()));
    };
    timeout(control::DEADLINE, lock(&gate))
        .await
        .map_err(|_| Error::Unknown)??;

    if matches!(operation, Operation::Stop) {
        // A stale reader must not prevent withdrawal of a reachable share.
        // Keep the gate until all releases; never report partial success.
        let mut result = Ok(());
        for owner in Owner::ALL {
            result = result.and(stop(&root.join(owner.directory()), owner).await);
        }
        result?;
        return Ok(Selection::Output(STOPPED.into()));
    }

    let mut status = Status::default();
    for owner in Owner::ALL {
        let dir = root.join(owner.directory());
        if control::occupied(&dir)? {
            let reply = control::request(&dir, STATUS, &[]).await?;
            status.include(owner, &reply.map_err(|_| Error::Unknown)?)?;
        }
    }

    let Operation::Start(owner, input) = operation else {
        return Ok(Selection::Output(status.display()));
    };
    if let Owner::Standalone(role) = owner
        && status.host
    {
        let client = Attachment::connect(&root.join(Owner::Host.directory())).await?;
        drop(gate);
        return Ok(Selection::Prepared(
            client.prepare(role as u8, input).await?,
        ));
    }
    let conflict = match owner {
        Owner::Host => status.host || status.reader != 0 || status.share != 0,
        Owner::Standalone(Role::Reader) => status.reader != 0,
        Owner::Standalone(Role::Share) => status.share != 0,
    };
    if conflict {
        return Err(Error::Conflict);
    }
    let server = Server::bind(&root.join(owner.directory()), false).await?;
    Ok(Selection::Own(server, owner, input))
}

async fn stop(dir: &Path, owner: Owner) -> Result<(), Error> {
    if control::occupied(dir)? {
        let ack = control::request(dir, STOP, &[owner.tag()]).await?;
        if !matches!(ack, Ok(bytes) if bytes.is_empty()) || control::occupied(dir)? {
            return Err(Error::Unknown);
        }
    }
    Ok(())
}

#[derive(Default)]
struct Status {
    host: bool,
    reader: u8,
    share: u8,
}

impl Status {
    fn include(&mut self, owner: Owner, reply: &[u8]) -> Result<(), Error> {
        let &[tag, reader @ 0..=2, share @ 0..=2] = reply else {
            return Err(Error::Unknown);
        };
        if tag != owner.tag() || self.host {
            return Err(Error::Unknown);
        }
        match owner {
            Owner::Host if self.reader == 0 && self.share == 0 => {
                self.host = true;
                self.reader = reader;
                self.share = share;
            }
            Owner::Standalone(Role::Reader) if reader != 0 && share == 0 => self.reader = reader,
            Owner::Standalone(Role::Share) if share != 0 && reader == 0 => self.share = share,
            _ => return Err(Error::Unknown),
        }
        Ok(())
    }

    fn display(&self) -> String {
        let owner = if self.host {
            "Foreground host"
        } else if self.reader != 0 || self.share != 0 {
            "Standalone"
        } else {
            return STOPPED.into();
        };
        let reader = match self.reader {
            1 => "joined",
            2 => "joining",
            _ => "none",
        };
        let share = match self.share {
            1 => "Serving: 1 snapshot",
            2 => "Serving: pending",
            _ => "Peer listener: none | Serving: nothing",
        };
        format!(
            "DRAFT PUBLIC | {owner} | Reader: {reader} | {share}\n\
             Control: this account only | Donated: 0 B | Announcing: no\n"
        )
    }
}
