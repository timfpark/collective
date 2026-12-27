//! Consent belongs to the caller; the frozen store and peer listener belong
//! to exactly one foreground process. Never send the source path to a host.

mod peer;

use std::io::{self, Write};
use std::path::Path;
use std::process::ExitCode;

use collective_fs::draft::snapshot::Snapshot;
use collective_host::Host;
use collective_object::Cid;
use tokio::sync::RwLockWriteGuard;
use tokio::task::{spawn_blocking, yield_now};

use super::{Binding, Error, Handlers, Session, Sessions, engine, prompt, tor_only};
use crate::control::{Attachment, Confirmation, Prepared, Rejection, Reply};
use crate::import::{self, Capture};
use crate::link::{PublicLink, safe_alias};

async fn review(path: &Path, attached: bool) -> Result<(String, Capture), Error> {
    let path = path.to_owned();
    let capture = spawn_blocking(move || import::capture(&path))
        .await
        .map_err(|_| Error::Import)?
        .map_err(|_| Error::Import)?;
    let name = capture
        .path
        .file_name()
        .and_then(|part| part.to_str())
        .filter(|name| safe_alias(name))
        .unwrap_or("snapshot")
        .to_owned();
    show(&capture, &name, attached).map_err(|_| Error::Output)?;
    if !prompt::confirmed().await? {
        return Err(Error::Declined);
    }
    Ok((name, capture))
}

fn show(capture: &Capture, name: &str, attached: bool) -> io::Result<()> {
    let mut err = io::stderr().lock();
    let mode = if attached {
        "Attached to host"
    } else {
        "Standalone serve"
    };
    writeln!(
        err,
        "DRAFT PUBLIC | {mode} | Network: Direct (loopback only; not anonymous)"
    )?;
    writeln!(err, "Snapshot: {:?} | Link name: {name}", capture.path)?;
    let mut files = 0;
    let mut total = 0;
    for (path, contents) in &capture.entries {
        match contents {
            None => writeln!(err, "  {path}/")?,
            Some(bytes) => {
                files += 1;
                total += bytes.len();
                writeln!(err, "  {path} ({} B)", bytes.len())?;
            }
        }
    }
    writeln!(
        err,
        "Files: {files} | Size: {total} B (including hidden files)"
    )?;
    writeln!(
        err,
        "Anyone on this machine could read it. No live updates. Others may keep copies."
    )?;
    if attached {
        writeln!(err, "Closing this tab will NOT stop sharing.")?;
        write!(
            err,
            "Share until 'collective unserve' or the foreground host exits? [y/N] "
        )?;
    } else {
        write!(
            err,
            "Share until 'collective unserve', 'collective stop', Ctrl-C here or this terminal closes? [y/N] "
        )?;
    }
    err.flush()
}

pub(super) struct Pending {
    client: Prepared,
    name: String,
    root: Cid,
}

pub(super) async fn attach(client: Attachment, path: &Path) -> Result<Pending, Error> {
    let mut reservation = client.reserve().await??;
    let (name, capture) = match reservation.review(review(path, true)).await? {
        Ok(approved) => approved,
        Err(error) => {
            reservation.decline().await?;
            return Err(error);
        }
    };
    let root = capture.snapshot.root().cid().clone();
    drop(capture.snapshot);
    let client = reservation.transfer(&name, &root, capture.entries).await?;
    Ok(Pending { client, name, root })
}

impl Pending {
    pub(super) async fn commit(self) -> Result<Vec<u8>, Error> {
        let receipt = self.client.commit().await??;
        let link: PublicLink = str::from_utf8(&receipt)
            .ok()
            .and_then(|text| text.parse().ok())
            .ok_or(Error::Unknown)?;
        if link.root() != &self.root || link.available_alias(&[]) != self.name {
            return Err(Error::Unknown);
        }
        output(&link).map_err(|_| Error::Output)
    }
}

fn output(link: &PublicLink) -> io::Result<Vec<u8>> {
    writeln!(
        io::stderr(),
        "Serving {} at {}. No live updates. Use 'collective unserve' to withdraw.",
        link.available_alias(&[]),
        link.root()
    )?;
    Ok(format!("{link}\n").into_bytes())
}

impl<F: Handlers> Sessions<F> {
    pub(super) async fn serve(&self, path: &Path) -> Result<(), Error> {
        let slot = Self::reserve(&self.share)?;
        let (name, capture) = review(path, false).await?;
        drop(capture.entries);
        let ready = Ready::stage(None, name, capture.snapshot).await?;
        let link = ready.listen(slot, false).await?;
        if crate::write_output(&link)? != ExitCode::SUCCESS {
            return Err(Error::Output);
        }
        Ok(())
    }

    pub(super) async fn accept_share(&self, mut confirm: Confirmation<'_>) -> io::Result<Reply> {
        if tor_only() {
            return Ok(Err(Rejection::TorOnly));
        }
        let slot = match Self::reserve(&self.share) {
            Ok(slot) => slot,
            Err(reason) => return Ok(Err(reason)),
        };
        let Some((name, root, entries)) = confirm.receive().await? else {
            return Ok(Ok(Vec::new()));
        };
        let work = async {
            let snapshot = spawn_blocking(move || import::build(&entries))
                .await
                .map_err(|_| Rejection::Failed)?
                .map_err(|_| Rejection::Failed)?;
            if snapshot.root().cid() != &root {
                return Err(Rejection::Failed);
            }
            Ready::stage(self.foreground.as_ref(), name, snapshot).await
        };
        Ok(match confirm.run(work).await? {
            Ok(ready) => ready.listen(slot, true).await,
            Err(reason) => Err(reason),
        })
    }

    pub(super) async fn unserve(&self) -> io::Result<Reply> {
        self.withdraw.notify_waiters();
        let mut slot = self.share.write().await;
        let Some(session) = slot.take() else {
            return Ok(Ok(vec![0]));
        };
        session.host.shutdown();
        session.host.wait_idle().await;
        drop(session);
        writeln!(
            io::stderr(),
            "Sharing withdrawn | Peer listener and connections closed."
        )?;
        Ok(Ok(vec![1]))
    }
}

struct Ready {
    host: Host,
    root: Cid,
    name: String,
    bytes: u64,
}

impl Ready {
    async fn stage(
        parent: Option<&Host>,
        name: String,
        snapshot: Snapshot,
    ) -> Result<Self, Rejection> {
        let host = engine(parent, None)?;
        let (root, objects) = snapshot.into_parts();
        // This store is private until activation. No pin, flush, publication
        // or rollback is needed; cancellation drops the whole provisional role.
        let mut bytes = 0;
        for object in objects {
            let (cid, raw) = object.into_parts();
            bytes += raw.len() as u64;
            host.store()
                .put_object(&cid, raw.into())
                .await
                .map_err(|_| Rejection::Failed)?;
            yield_now().await;
        }
        Ok(Self {
            host,
            root: root.cid().clone(),
            name,
            bytes,
        })
    }

    async fn listen(
        self,
        mut slot: RwLockWriteGuard<'_, Option<Session>>,
        attached: bool,
    ) -> Reply {
        let address = peer::start(&self.host).await?;
        let link =
            PublicLink::new(self.root, &self.name, address).map_err(|_| Rejection::Failed)?;
        let receipt = if attached {
            writeln!(
                io::stderr(),
                "Sharing confirmed: 1 snapshot | Direct (loopback only) | Stored: {} B",
                self.bytes
            )
            .map_err(|_| Rejection::Failed)?;
            link.to_string().into_bytes()
        } else {
            output(&link).map_err(|_| Rejection::Failed)?
        };
        *slot = Some(Session {
            host: self.host,
            binding: Binding::Share(link),
        });
        Ok(receipt)
    }
}
