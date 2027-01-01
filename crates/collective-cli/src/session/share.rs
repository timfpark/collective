//! Consent belongs to the caller; the catalog and all peer sockets belong
//! to one foreground process. Never send the source path to a host.

mod catalog;
mod peer;
mod tree;

use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};
use std::process::ExitCode;

use collective_http::LoopbackTcpListener;
use collective_object::Cid;
use tokio::task::spawn_blocking;
use tokio::time::{Instant, timeout, timeout_at};

use super::{Error, Handlers, Owner, Sessions, prompt, status};
use crate::control::{Attachment, Confirmation, OfferId, Prepared, REVIEW, Rejection, Reply};
use crate::import::{self, Entries};
use crate::link::{PublicLink, safe_alias};
pub(super) use catalog::Catalog;
use catalog::Reservation;
use tree::Tree;

/// The offer protocol fixes the scope (one draft directory), audience
/// (anyone on loopback) and lifetime (withdrawal or owner exit).
struct Review {
    id: OfferId,
    name: String,
    root: Cid,
}

impl Review {
    fn binding(&self) -> Vec<u8> {
        [
            self.id.bytes(),
            self.root.as_canonical_bytes(),
            self.name.as_bytes(),
        ]
        .concat()
    }
}

/// Only a local yes or a matching COMMIT on the selected stream grants consent.
struct Consent(Review);

struct Frozen {
    path: PathBuf,
    entries: Entries,
    tree: Tree,
}

fn label(path: &Path) -> &str {
    path.file_name()
        .and_then(|part| part.to_str())
        .filter(|name| safe_alias(name))
        .unwrap_or("snapshot")
}

// Suggest a label without walking the source. The importer must still open
// the *original* path without following links, even through a/../b.
fn suggestion(path: &Path) -> Result<String, Error> {
    let mut location = PathBuf::new();
    for part in std::path::absolute(path)
        .map_err(|_| Error::Import)?
        .components()
    {
        if part == Component::ParentDir {
            location.pop();
        } else {
            location.push(part);
        }
    }
    Ok(label(&location).to_owned())
}

/// A dropped join handle does not stop a blocking worker. Keep the local
/// work lease or the attached caller's private stream until it returns.
async fn capture<T: Send + 'static>(
    path: &Path,
    guard: T,
) -> Result<(Result<Frozen, Error>, T), Error> {
    let path = path.to_owned();
    spawn_blocking(move || {
        let frozen = import::capture(&path)
            .map_err(|_| Error::Import)
            .and_then(|capture| {
                let tree =
                    Tree::verify(capture.snapshot, &capture.entries).map_err(|_| Error::Import)?;
                Ok(Frozen {
                    path: capture.path,
                    entries: capture.entries,
                    tree,
                })
            });
        (frozen, guard)
    })
    .await
    .map_err(|_| Error::Import)
}

async fn review(
    capture: Result<Frozen, Error>,
    name: String,
    id: OfferId,
    owner: Owner,
    verbose: bool,
) -> Result<(Consent, Entries, Tree), Error> {
    let frozen = capture?;
    if label(&frozen.path) != name {
        return Err(Error::Import);
    }
    show(&frozen, &name, owner, verbose).map_err(|_| Error::Output)?;
    if !prompt::confirmed().await? {
        return Err(Error::Declined {
            attached: owner == Owner::Host,
        });
    }
    let review = Review {
        id,
        name,
        root: frozen.tree.root().clone(),
    };
    Ok((Consent(review), frozen.entries, frozen.tree))
}

fn show(frozen: &Frozen, name: &str, owner: Owner, verbose: bool) -> io::Result<()> {
    let Frozen {
        path,
        entries,
        tree,
    } = frozen;
    let mut err = io::stderr().lock();
    let mode = if owner == Owner::Host {
        "Attached to host"
    } else {
        "Standalone serve"
    };
    writeln!(err, "Snapshot: {path:?} | Link name: {name} | {mode}")?;
    writeln!(
        err,
        "Root: {}\nActual folder. Ignore files and save exclusions do not apply.",
        tree.root()
    )?;
    let mut files = 0;
    let mut total = 0;
    for (path, contents) in entries {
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
        "Files: {files} | Size: {total} B (including hidden files). No live updates."
    )?;
    if verbose {
        writeln!(err, "Prepared {} objects in memory.", tree.claims().len())?;
    }
    writeln!(
        err,
        "{} | Donated: 0 B\nAnyone on this machine could read it and keep copies.",
        status::DIRECT
    )?;
    if owner == Owner::Host {
        writeln!(
            err,
            "Confirm within 5 minutes. Closing this tab will NOT stop sharing."
        )?;
        write!(
            err,
            "Share until 'collective unserve' or the foreground host exits? [y/N] "
        )?;
    } else {
        writeln!(err, "Capture and review expire after 5 minutes.")?;
        write!(
            err,
            "Share until 'collective unserve', Ctrl-C here or this terminal closes? [y/N] "
        )?;
    }
    err.flush()
}

pub(super) struct Pending {
    client: Prepared,
    review: Review,
}

pub(super) async fn attach(
    client: Attachment,
    path: &Path,
    verbose: bool,
) -> Result<Pending, Error> {
    let name = suggestion(path)?;
    let reservation = client.reserve(&name).await??;
    let (frozen, mut reservation) = capture(path, reservation).await?;
    let id = reservation.id;
    let (Consent(review), entries, tree) = match reservation
        .review(review(frozen, name, id, Owner::Host, verbose))
        .await?
    {
        Ok(approved) => approved,
        Err(error) => {
            reservation.decline().await?;
            return Err(error);
        }
    };
    drop(tree);
    let mut client = reservation.transfer(&review.root, entries).await?;
    if client.proposal().await?? != review.binding() {
        return Err(Error::Unknown);
    }
    Ok(Pending { client, review })
}

impl Pending {
    pub(super) async fn commit(self) -> Result<Vec<u8>, Error> {
        let receipt = self.client.commit().await??;
        let link: PublicLink = str::from_utf8(
            receipt
                .strip_prefix(self.review.id.bytes())
                .ok_or(Error::Unknown)?,
        )
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or(Error::Unknown)?;
        if link.root() != &self.review.root || link.available_alias(&[]) != self.review.name {
            return Err(Error::Unknown);
        }
        output(&link).map_err(|_| Error::Output)
    }
}

fn output(link: &PublicLink) -> io::Result<Vec<u8>> {
    writeln!(
        io::stderr(),
        "Serving {}. No live updates. To withdraw: collective unserve",
        link.available_alias(&[])
    )?;
    Ok(format!("{link}\n").into_bytes())
}

impl<F: Handlers> Sessions<F> {
    // Keep the unnamed commands atomic even for two clients that both saw
    // an idle host. Only the catalog, not the command surface, admits four.
    fn reserve_share(&self, name: &str) -> Reply<Reservation<'_>> {
        if self.shares.sole()?.is_some() {
            return Err(Rejection::Conflict);
        }
        self.shares.reserve(name)
    }

    pub(super) async fn serve(&self, path: &Path) -> Result<(), Error> {
        let name = suggestion(path)?;
        let slot = self.reserve_share(&name)?;
        let (consent, entries, tree) = timeout(REVIEW, async {
            let (frozen, _worker) = capture(path, slot.work.clone()).await?;
            review(frozen, name, slot.work.id, self.owner, self.verbose).await
        })
        .await
        .map_err(|_| Error::Import)??;
        drop(entries);
        slot.stage(&consent.0, tree)?;
        let grant = slot.activate(consent, LoopbackTcpListener::bind).await?;
        if crate::write_output(&output(&grant.link)?)? != ExitCode::SUCCESS {
            return Err(Error::Output);
        }
        Ok(())
    }

    pub(super) async fn accept_share(&self, mut confirm: Confirmation<'_>) -> io::Result<Reply> {
        let name = confirm.offer_name().await?;
        let slot = match self.reserve_share(&name) {
            Ok(slot) => slot,
            Err(reason) => return Ok(Err(reason)),
        };
        let stop = slot.work.stop.clone();
        let Some(deadline) = confirm.await_review(slot.work.id, &stop).await? else {
            return Ok(Ok(Vec::new()));
        };
        tokio::select! {
            biased;
            () = stop.cancelled() => Err(io::ErrorKind::ConnectionAborted.into()),
            reply = timeout_at(deadline, self.receive_share(slot, name, confirm, deadline)) => reply?,
        }
    }

    async fn receive_share(
        &self,
        slot: Reservation<'_>,
        name: String,
        mut confirm: Confirmation<'_>,
        deadline: Instant,
    ) -> io::Result<Reply> {
        let id = slot.work.id;
        let (root, entries) = confirm.receive(id).await?;
        let review = Review { id, name, root };
        let stage = async {
            let worker = slot.work.clone();
            let (tree, _worker) = spawn_blocking(move || {
                let snapshot = import::build(&entries).map_err(|_| Rejection::Failed)?;
                Ok((Tree::verify(snapshot, &entries)?, worker))
            })
            .await
            .map_err(|_| Rejection::Failed)??;
            slot.stage(&review, tree)?;
            Ok(review.binding())
        };
        if let Err(reason) = confirm.propose(stage, Vec::as_slice).await? {
            return Ok(Err(reason));
        }
        if Instant::now() >= deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let grant = match slot
            .activate(Consent(review), LoopbackTcpListener::bind)
            .await
        {
            Ok(grant) => grant,
            Err(reason) => return Ok(Err(reason)),
        };
        writeln!(
            io::stderr(),
            "Sharing confirmed: 1 snapshot | {}",
            status::DIRECT
        )?;
        if self.verbose {
            writeln!(io::stderr(), "Stored: {} B", grant.encoded_bytes())?;
        }
        let mut receipt = id.bytes().to_vec();
        receipt.extend_from_slice(grant.link.to_string().as_bytes());
        Ok(Ok(receipt))
    }

    pub(super) async fn unserve(&self, confirm: Confirmation<'_>) -> io::Result<Reply> {
        let selected = confirm
            .propose(std::future::ready(self.shares.sole()), |target| {
                target.as_ref().map_or(&[][..], OfferId::bytes)
            })
            .await?;
        let id = match selected {
            Ok(Some(id)) => id,
            Ok(None) => return Ok(Ok(Vec::new())),
            Err(reason) => return Ok(Err(reason)),
        };
        if let Err(reason) = self.shares.withdraw(id).await {
            return Ok(Err(reason));
        }
        writeln!(
            io::stderr(),
            "Sharing withdrawn | Peer listener and connections closed."
        )?;
        Ok(Ok(id.bytes().to_vec()))
    }
}
