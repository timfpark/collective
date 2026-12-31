//! All file reads start at one public root. Only a named read borrows the
//! joined host, its cache and its single validated peer route.

use std::io::{self, Write};

use collective_fs::draft::directory::EntryKind;
use collective_fs::draft::path_components;
use collective_fs::draft::reader::{ReadError, Reader};
use collective_host::Host;
use collective_object::{Cid, FormatPolicy, ObjectRef};
use tokio::sync::oneshot;

use super::{
    Action, Error, Handlers, Operation, Owner, Rejection, Response, Sessions, engine, reader,
    status,
};
use crate::control::{Attachment, FileRead};
use crate::link::PublicLink;

pub(super) async fn run(
    operation: &Operation<'_>,
    client: Option<(Attachment, Owner)>,
    verbose: bool,
) -> Result<(), Error> {
    let (client, owner) = match client {
        Some(pair) => pair,
        None => {
            let Operation::OneShot(link, path) = operation else {
                return Err(Error::Unknown);
            };
            let read = once(None, link, path).await?;
            return output(read, path, "Standalone, one read", verbose).await;
        }
    };
    let mode = match owner {
        Owner::Host => "Attached to host",
        Owner::Standalone(_) => "Standalone reader",
        Owner::Storage => return Err(Error::Unknown),
    };
    match operation {
        Operation::OneShot(link, path) => {
            let read = client.open(format!("{link} {path}").as_bytes()).await??;
            if read.root != *link.root() {
                return Err(Error::Unknown);
            }
            output(read, path, "Attached to host, one read", verbose).await
        }
        Operation::Reader(Action::Open(target)) => {
            let read = client.open(target.as_bytes()).await??;
            output(read, target, mode, verbose).await
        }
        _ => Err(Error::Unknown),
    }
}

impl<F: Handlers> Sessions<F> {
    pub(super) async fn open(&self, input: &[u8]) -> io::Result<Response> {
        let Ok(input) = str::from_utf8(input) else {
            return Ok(Response::Reply(Err(Rejection::InvalidPath)));
        };
        // Neither the literal link grammar nor a file name permits spaces.
        let response = if let Some((link, path)) = input.split_once(' ') {
            let Some(parent) = &self.foreground else {
                return Ok(Response::Reply(Err(Rejection::Unsupported)));
            };
            let link = match reader::parse_link(link.as_bytes()) {
                Ok(link) => link,
                Err(reason) => return Ok(Response::Reply(Err(reason))),
            };
            match once(Some(parent), &link, path).await {
                Ok(read) => Response::File(read),
                Err(reason) => Response::Reply(Err(reason)),
            }
        } else if let Some(action) = Action::parse("open", input) {
            self.dispatch(&action).await?
        } else {
            Response::Reply(Err(Rejection::InvalidPath))
        };
        if self.owner == Owner::Host {
            match &response {
                Response::File(FileRead {
                    bytes: Ok(bytes), ..
                }) => {
                    writeln!(
                        io::stderr(),
                        "File verified by local reader: {} B",
                        bytes.len()
                    )?;
                }
                _ => writeln!(io::stderr(), "File read failed.")?,
            }
        }
        Ok(response)
    }
}

async fn once(parent: Option<&Host>, link: &PublicLink, path: &str) -> Result<FileRead, Rejection> {
    if path == "--tor-only" || path_components(path).is_err() {
        return Err(Rejection::InvalidPath);
    }
    // This engine never enters a session slot. Dropping the future also
    // drops its task group, temporary store and HTTP pool.
    let host = engine(parent, Some(link), None)?;
    Ok(read(&mut reader::Source::new(&host, None), link.root(), path).await)
}

pub(super) async fn read(source: &mut reader::Source<'_>, root: &Cid, path: &str) -> FileRead {
    let bytes = async {
        let mut fs = Reader::new(
            ObjectRef::public(root.clone()),
            FormatPolicy::AllowDraft,
            async |cid| source.fetch(cid).await,
        )
        .map_err(reader::object_error)?;
        fs.read_file(path).await.map_err(|error| match error {
            ReadError::InvalidPath(_) | ReadError::InvalidRange { .. } => Rejection::InvalidPath,
            ReadError::NameAbsent { .. } => Rejection::NameAbsent,
            ReadError::WrongKind {
                declared: EntryKind::Directory,
                ..
            } => Rejection::IsDirectory,
            ReadError::WrongKind { .. } => Rejection::NotDirectory,
            ReadError::Fetch { source, .. } => source,
            ReadError::Entity { source, .. } => reader::entity_error(source),
        })
    }
    .await;
    FileRead {
        root: root.clone(),
        network: source.network,
        bytes,
        delivery: None,
    }
}

pub(super) async fn output(
    read: FileRead,
    target: &str,
    mode: &str,
    verbose: bool,
) -> Result<(), Error> {
    // The prompt has received the complete result; stdout may block.
    drop(read.delivery);
    let bytes = match read.bytes {
        Ok(bytes) => bytes,
        Err(reason) => {
            return Err(Error::Read {
                reason,
                root: read.root,
                network: read.network,
            });
        }
    };
    writeln!(
        io::stderr(),
        "VERIFIED {target} against {} ({} B)\n{} | {mode}",
        read.root,
        bytes.len(),
        status::source(read.network)
    )?;
    if verbose {
        writeln!(
            io::stderr(),
            "Checked raw bytes against each CID before decoding, then the path, required links and file data."
        )?;
    }

    // Like prompt stdin, a full output pipe must not block signals, stop or
    // runtime shutdown. The writer owns verified bytes, never session state.
    let (send, done) = oneshot::channel();
    std::thread::Builder::new()
        .spawn(move || {
            let _ = send.send(crate::write_stdout(&bytes));
        })
        .map_err(|_| Error::Output)?;
    done.await
        .map_err(|_| Error::Output)?
        .map_err(|_| Error::Output)
}
