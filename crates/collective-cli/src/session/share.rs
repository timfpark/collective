//! Consent belongs to the caller; the catalog and all peer sockets belong
//! to one foreground process. Never send the source path to a host.

mod catalog;
mod peer;
mod tree;

use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};

use collective_http::LoopbackTcpListener;
use collective_object::Cid;
use tokio::task::spawn_blocking;
use tokio::time::{Instant, timeout, timeout_at};

use super::{Error, Handlers, Response, Sessions, prompt, status};
use crate::control::{Attachment, Confirmation, OfferId, Prepared, REVIEW, Rejection, Reply};
use crate::import::{self, Entries};
use crate::link::{PublicLink, safe_alias};
use catalog::Reservation;
pub(super) use catalog::{Catalog, METADATA, SLOTS};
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

#[cfg(feature = "membership-trial")]
impl Catalog {
    /// The driver can confirm only this synthetic tree, never a path or reader bytes.
    pub(super) async fn trial_notices(&self, expected: Cid) -> Reply<()> {
        let entries = Entries::from([("hours.txt".into(), Some(b"9-12\n".to_vec()))]);
        let tree = Tree::verify(
            import::build(&entries).map_err(|_| Rejection::Failed)?,
            &entries,
        )?;
        let slot = self.reserve("notices")?;
        let review = Review {
            id: slot.work.id,
            name: "notices".into(),
            root: expected,
        };
        slot.stage(&review, tree)?;
        slot.activate(Consent(review), LoopbackTcpListener::bind)
            .await?;
        Ok(())
    }
}

struct Frozen {
    path: PathBuf,
    entries: Entries,
    tree: Tree,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Terminal {
    Here,
    Host,
    FirstShare,
}

fn label(path: &Path) -> &str {
    path.file_name()
        .and_then(|part| part.to_str())
        .filter(|name| safe_alias(name))
        .unwrap_or("snapshot")
}

// Suggest a label without walking the source. The importer must still open
// the *original* path without following links, even through a/../b.
fn share_name(path: &Path, explicit: Option<&str>) -> Result<String, Error> {
    if let Some(name) = explicit {
        return Ok(name.to_owned());
    }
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
    suggested: bool,
    id: OfferId,
    owner: Terminal,
    verbose: bool,
) -> Result<(Consent, Entries, Tree), Error> {
    let frozen = capture?;
    if suggested && label(&frozen.path) != name {
        return Err(Error::Import);
    }
    show(&frozen, &name, owner, verbose).map_err(|_| Error::Output)?;
    if !prompt::confirmed().await? {
        return Err(Error::Declined {
            host: owner == Terminal::Host,
        });
    }
    let review = Review {
        id,
        name,
        root: frozen.tree.root().clone(),
    };
    Ok((Consent(review), frozen.entries, frozen.tree))
}

fn show(frozen: &Frozen, name: &str, owner: Terminal, verbose: bool) -> io::Result<()> {
    let Frozen {
        path,
        entries,
        tree,
    } = frozen;
    let mut err = io::stderr().lock();
    let mode = match owner {
        Terminal::Here => "Standalone share. This terminal owns all shares.",
        Terminal::Host => "Attached to host",
        Terminal::FirstShare => "Attached to the first share terminal",
    };
    writeln!(
        err,
        "Snapshot: {path:?} | Link name: {name} | {mode}\n\
         Actual folder, not a saved edition. Working-folder exclusions and ignore rules do not apply.\n\
         Root: {}",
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
    if owner == Terminal::Here {
        writeln!(
            err,
            "Capture and review expire after 5 minutes. Closing this terminal ends all shares."
        )?;
        write!(
            err,
            "Share until 'collective unshare {name}', Ctrl-C here or this terminal closes? [y/N] "
        )?;
    } else {
        let terminal = if owner == Terminal::Host {
            "foreground host"
        } else {
            "first share terminal"
        };
        writeln!(
            err,
            "Confirm within 5 minutes. Closing this tab will NOT stop sharing."
        )?;
        write!(
            err,
            "Share until 'collective unshare {name}' or the {terminal} exits? [y/N] "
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
    explicit: Option<&str>,
    host: bool,
    verbose: bool,
) -> Result<Pending, Error> {
    let name = share_name(path, explicit)?;
    #[cfg(feature = "share-trial")]
    super::trial::reserving();
    let reservation = client.reserve(&name).await?.map_err(reservation_error)?;
    let (frozen, mut reservation) = capture(path, reservation).await?;
    let id = reservation.id;
    let owner = if host {
        Terminal::Host
    } else {
        Terminal::FirstShare
    };
    let (Consent(review), entries, tree) = match reservation
        .review(review(frozen, name, explicit.is_none(), id, owner, verbose))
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
        if link.root() != &self.review.root || link.name() != self.review.name {
            return Err(Error::Unknown);
        }
        output(&link).map_err(|_| Error::Output)
    }
}

fn output(link: &PublicLink) -> io::Result<Vec<u8>> {
    writeln!(
        io::stderr(),
        "Serving {0}. No live updates. To withdraw: collective unshare {0}",
        link.name()
    )?;
    Ok(format!("{link}\n").into_bytes())
}

fn reservation_error(reason: Rejection) -> Error {
    match reason {
        Rejection::Conflict => Error::ShareConflict,
        _ => reason.into(),
    }
}

impl<F: Handlers> Sessions<F> {
    pub(super) async fn serve(&self, path: &Path, explicit: Option<&str>) -> Result<(), Error> {
        let name = share_name(path, explicit)?;
        let slot = self.shares.reserve(&name).map_err(reservation_error)?;
        let stop = slot.work.stop.clone();
        tokio::select! {
            biased;
            () = stop.cancelled() => Ok(()),
            result = self.serve_local(path, name, explicit.is_none(), slot) => result,
        }
    }

    async fn serve_local(
        &self,
        path: &Path,
        name: String,
        suggested: bool,
        slot: Reservation<'_>,
    ) -> Result<(), Error> {
        let (consent, entries, tree) = timeout(REVIEW, async {
            let (frozen, _worker) = capture(path, slot.work.clone()).await?;
            review(
                frozen,
                name,
                suggested,
                slot.work.id,
                Terminal::Here,
                self.verbose,
            )
            .await
        })
        .await
        .map_err(|_| Error::Import)??;
        drop(entries);
        slot.stage(&consent.0, tree)?;
        let grant = slot.activate(consent, LoopbackTcpListener::bind).await?;
        crate::write_stdout(&output(&grant.link)?).map_err(|_| Error::Output)
    }

    pub(super) async fn accept_share(&self, mut confirm: Confirmation<'_>) -> io::Result<Reply> {
        let name = confirm.offer_name().await?;
        let slot = match self.shares.reserve(&name) {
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
        let (active, occupied) = self.shares.counts();
        writeln!(
            io::stderr(),
            "Sharing confirmed: {active} active | {occupied} slots occupied | {}",
            status::DIRECT
        )?;
        if self.verbose {
            writeln!(io::stderr(), "Stored: {} B", grant.encoded_bytes())?;
        }
        let mut receipt = id.bytes().to_vec();
        receipt.extend_from_slice(grant.link.to_string().as_bytes());
        Ok(Ok(receipt))
    }

    pub(super) async fn unserve(
        &self,
        input: &[u8],
        confirm: Confirmation<'_>,
    ) -> io::Result<Response> {
        let name = match str::from_utf8(input) {
            Ok("") => None,
            Ok(name) if safe_alias(name) => Some(name),
            _ => return Ok(Response::Reply(Err(Rejection::Malformed))),
        };
        let proposal = self
            .shares
            .select(name)
            .map(|target| target.map(|id| (id, [id.bytes(), input].concat())));
        let selected = confirm
            .propose(std::future::ready(proposal), |target| {
                target
                    .as_ref()
                    .map_or(&[][..], |(_, binding)| binding.as_slice())
            })
            .await?;
        let (id, mut receipt) = match selected {
            Ok(Some(target)) => target,
            Ok(None) => return Ok(Response::Reply(Ok(Vec::new()))),
            Err(reason) => return Ok(Response::Reply(Err(reason))),
        };
        let active = match self.shares.withdraw(id, name.is_none()).await {
            Ok(active) => active,
            Err(reason) => return Ok(Response::Reply(Err(reason))),
        };
        let closing = self.share_owner_done.is_cancelled();
        receipt.extend([u8::from(active), u8::from(closing)]);
        if closing {
            return Ok(Response::Stop(Ok(receipt)));
        }
        let (active, occupied) = self.shares.counts();
        writeln!(
            io::stderr(),
            "Sharing withdrawn | {active} active | {occupied} slots occupied."
        )?;
        Ok(Response::Reply(Ok(receipt)))
    }
}
