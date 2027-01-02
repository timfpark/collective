//! One account-local exchange per Unix stream. Ordinary commands and replies
//! are version, operation (reply: status), big-endian u16 length, body and EOF.
//! A successful listing uses LISTING, peer-use flag, big-endian u32 length,
//! lines and EOF: 256 names with directory markers can exceed even u16::MAX.
//! A staged operation instead holds the client's write half open during work.
//! Only READY -> COMMIT + EOF can promote that work to owner state. Reader
//! joins and share changes send a bounded binding after READY, before COMMIT.
//! Read-only file exchanges keep the same request cap but allow a bounded
//! file before the final receipt (see `file`).

mod endpoint;
mod file;
mod offer;
mod storage;
#[cfg(test)]
mod tests;
#[cfg(test)]
pub(super) use tests::PrivateDir;

use std::io::{self, ErrorKind, Write};
use std::path::Path;
use std::time::Duration;

use collective_fs::draft::directory::{MAX_ENTRIES, MAX_NAME_BYTES};
use collective_runtime::CancellationToken;
use futures_util::stream::{FuturesUnordered, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::sync::{OwnedRwLockReadGuard, OwnedSemaphorePermit};
use tokio::time::{Instant, timeout, timeout_at};

pub(super) use endpoint::{Endpoint, Lease, Server, directory, occupied, probe};
pub(super) use file::FileRead;
pub(super) use offer::{OfferId, REVIEW};
pub(super) use storage::{StorageClient, StorageQuestion, VaultQuestion};

const VERSION: u8 = 1;
const STAGED: u8 = 2;
const LISTING: u8 = 4;
const READY: u8 = b'R';
const COMMIT: u8 = b'C';
pub(super) const MAX_BODY: usize = 16 * 1024;
const MAX_LISTING_BYTES: usize = MAX_ENTRIES * (MAX_NAME_BYTES + 2);
pub(super) const MAX_EXCHANGES: usize = 16;
pub(super) const DEADLINE: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Rejection {
    Malformed = 1,
    Unsupported = 2,
    TooLarge = 3,
    Conflict = 4,
    Failed = 5,
    InvalidLink = 6,
    TorOnly = 7,
    UnsupportedCid = 8,
    Unreachable = 9,
    NotHeld = 10,
    TimedOut = 11,
    PeerFailure = 12,
    UnsupportedFormat = 13,
    Integrity = 14,
    InvalidDirectory = 15,
    LinkMismatch = 16,
    NotJoined = 17,
    Unavailable = 18,
    InvalidPath = 19,
    IsDirectory = 20,
    NotDirectory = 21,
    NameAbsent = 22,
    InvalidObject = 23,
    Busy = 24,
    ReaderLimit = 25,
    ShareLimit = 26,
    AliasTaken = 27,
    InvalidAlias = 28,
}

pub(super) type Reply<T = Vec<u8>> = Result<T, Rejection>;

pub(super) struct Listing {
    pub(super) from_peer: bool,
    pub(super) lines: Vec<u8>,
    pub(super) delivery: Option<Delivery>,
}

/// Owner-side only. A slow client must not free a read slot while the owner
/// still holds its output buffer. Leaving interrupts even a blocked handoff.
pub(super) struct Delivery {
    pub(super) _permit: OwnedSemaphorePermit,
    pub(super) _active: OwnedRwLockReadGuard<()>,
    pub(super) cancel: CancellationToken,
}

pub(super) async fn deliver(
    delivery: Option<Delivery>,
    send: impl Future<Output = io::Result<()>>,
) -> io::Result<()> {
    let Some(delivery) = delivery else {
        return send.await;
    };
    tokio::select! {
        biased;
        () = delivery.cancel.cancelled() => Err(ErrorKind::ConnectionAborted.into()),
        result = send => result,
    }
}

pub(super) enum Request<'a> {
    Command(u8, &'a [u8]),
    Stage(u8, &'a [u8], Confirmation<'a>),
    Offer(Confirmation<'a>),
    Storage(Confirmation<'a>),
    Open(&'a [u8]),
}

pub(super) enum Response {
    Reply(Reply),
    Listing(Reply<Listing>),
    File(FileRead),
    Stop(Reply),
}

async fn write_body(stream: &mut UnixStream, version: u8, tag: u8, body: &[u8]) -> io::Result<()> {
    if body.len() > MAX_BODY {
        return Err(ErrorKind::InvalidInput.into());
    }
    let length = u16::try_from(body.len()).map_err(|_| ErrorKind::InvalidInput)?;
    let [hi, lo] = length.to_be_bytes();
    stream.write_all(&[version, tag, hi, lo]).await?;
    stream.write_all(body).await
}

async fn write_frame(stream: &mut UnixStream, tag: u8, body: &[u8]) -> io::Result<()> {
    write_body(stream, VERSION, tag, body).await?;
    stream.shutdown().await
}

async fn read_frame(stream: &mut UnixStream) -> io::Result<Vec<u8>> {
    read_bounded(stream, 4 + MAX_BODY).await
}

async fn read_bounded(stream: &mut UnixStream, limit: usize) -> io::Result<Vec<u8>> {
    let mut frame = Vec::new();
    // Read one byte beyond the largest valid frame, never an unbounded EOF.
    stream
        .take((limit + 1) as u64)
        .read_to_end(&mut frame)
        .await?;
    Ok(frame)
}

fn decode(frame: &[u8]) -> Result<(u8, &[u8]), Rejection> {
    let [version, tag, hi, lo, body @ ..] = frame else {
        return Err(Rejection::Malformed);
    };
    if *version != VERSION {
        return Err(Rejection::Unsupported);
    }
    let length = usize::from(u16::from_be_bytes([*hi, *lo]));
    if length > MAX_BODY || body.len() > MAX_BODY {
        return Err(Rejection::TooLarge);
    }
    if length != body.len() {
        return Err(Rejection::Malformed);
    }
    Ok((*tag, body))
}

/// A rejection is a reply. An I/O error leaves the outcome unknown; it
/// neither proves the owner is absent nor authorizes a standalone retry.
pub(super) async fn request(dir: &Path, operation: u8, body: &[u8]) -> io::Result<Reply> {
    if body.len() > MAX_BODY {
        return Err(ErrorKind::InvalidInput.into());
    }
    Attachment::connect(dir)
        .await?
        .command(operation, body)
        .await
}

async fn read_reply(stream: &mut UnixStream) -> io::Result<Reply> {
    decode_reply(&read_frame(stream).await?)
}

fn decode_reply(frame: &[u8]) -> io::Result<Reply> {
    match decode(frame) {
        Ok((0, data)) => Ok(Ok(data.to_vec())),
        Ok((tag, [])) => Ok(Err(rejection(tag)?)),
        _ => Err(ErrorKind::InvalidData.into()),
    }
}

fn rejection(tag: u8) -> io::Result<Rejection> {
    Ok(match tag {
        1 => Rejection::Malformed,
        2 => Rejection::Unsupported,
        3 => Rejection::TooLarge,
        4 => Rejection::Conflict,
        5 => Rejection::Failed,
        6 => Rejection::InvalidLink,
        7 => Rejection::TorOnly,
        8 => Rejection::UnsupportedCid,
        9 => Rejection::Unreachable,
        10 => Rejection::NotHeld,
        11 => Rejection::TimedOut,
        12 => Rejection::PeerFailure,
        13 => Rejection::UnsupportedFormat,
        14 => Rejection::Integrity,
        15 => Rejection::InvalidDirectory,
        16 => Rejection::LinkMismatch,
        17 => Rejection::NotJoined,
        18 => Rejection::Unavailable,
        19 => Rejection::InvalidPath,
        20 => Rejection::IsDirectory,
        21 => Rejection::NotDirectory,
        22 => Rejection::NameAbsent,
        23 => Rejection::InvalidObject,
        24 => Rejection::Busy,
        25 => Rejection::ReaderLimit,
        26 => Rejection::ShareLimit,
        27 => Rejection::AliasTaken,
        28 => Rejection::InvalidAlias,
        _ => return Err(ErrorKind::InvalidData.into()),
    })
}

/// Connect under the account lock. Never resolve the name again after the
/// user has selected an owner, even if another host starts at the same path.
pub(super) struct Attachment(UnixStream, Instant);

impl Attachment {
    pub(super) async fn connect(dir: &Path) -> io::Result<Self> {
        let deadline = Instant::now() + DEADLINE;
        Ok(Self(
            timeout_at(deadline, endpoint::connect(dir)).await??,
            deadline,
        ))
    }

    pub(super) async fn command(mut self, op: u8, body: &[u8]) -> io::Result<Reply> {
        timeout_at(self.1, async {
            write_frame(&mut self.0, op, body).await?;
            read_reply(&mut self.0).await
        })
        .await?
    }

    pub(super) async fn listing(mut self, op: u8, body: &[u8]) -> io::Result<Reply<Listing>> {
        timeout_at(self.1, async {
            write_frame(&mut self.0, op, body).await?;
            let frame = read_bounded(&mut self.0, 6 + MAX_LISTING_BYTES).await?;
            match frame.as_slice() {
                [LISTING, peer @ 0..=1, a, b, c, d, lines @ ..]
                    if lines.len() <= MAX_LISTING_BYTES
                        && lines.len() == u32::from_be_bytes([*a, *b, *c, *d]) as usize =>
                {
                    Ok(Ok(Listing {
                        from_peer: *peer == 1,
                        lines: lines.to_vec(),
                        delivery: None,
                    }))
                }
                _ => match decode_reply(&frame)? {
                    Err(reason) => Ok(Err(reason)),
                    Ok(_) => Err(ErrorKind::InvalidData.into()),
                },
            }
        })
        .await?
    }

    pub(super) async fn prepare(mut self, op: u8, body: &[u8]) -> io::Result<Prepared> {
        timeout_at(self.1, async {
            write_body(&mut self.0, STAGED, op, body).await?;
            Prepared::ready(self.0, self.1).await
        })
        .await?
    }
}

pub(super) struct Prepared(UnixStream, Instant);

impl Prepared {
    async fn ready(mut stream: UnixStream, deadline: Instant) -> io::Result<Self> {
        if stream.read_u8().await? != READY {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(Self(stream, deadline))
    }

    /// A successful proposal keeps the stream open for confirmation. A
    /// rejection is already the final reply and must end with EOF.
    pub(super) async fn proposal(&mut self) -> io::Result<Reply> {
        timeout_at(self.1, async {
            let mut frame = vec![0; 4];
            self.0.read_exact(&mut frame).await?;
            let len = usize::from(u16::from_be_bytes([frame[2], frame[3]]));
            if len > MAX_BODY {
                return Err(ErrorKind::InvalidData.into());
            }
            frame.resize(4 + len, 0);
            self.0.read_exact(&mut frame[4..]).await?;
            let reply = decode_reply(&frame)?;
            if reply.is_err() && !read_frame(&mut self.0).await?.is_empty() {
                return Err(ErrorKind::InvalidData.into());
            }
            Ok(reply)
        })
        .await?
    }

    pub(super) async fn commit(mut self) -> io::Result<Reply> {
        timeout_at(self.1, async {
            self.0.write_u8(COMMIT).await?;
            self.0.shutdown().await?;
            read_reply(&mut self.0).await
        })
        .await?
    }
}

pub(super) struct Confirmation<'a>(&'a mut UnixStream);

async fn connected<T>(stream: &mut UnixStream, work: impl Future<Output = T>) -> io::Result<T> {
    tokio::select! {
        biased;
        _ = stream.read_u8() => Err(ErrorKind::ConnectionAborted.into()),
        result = work => Ok(result),
    }
}

impl Confirmation<'_> {
    pub(crate) async fn while_connected<T>(
        &mut self,
        work: impl Future<Output = T>,
    ) -> io::Result<T> {
        connected(self.0, work).await
    }

    /// Drop the provisional resources on disconnect, premature data, a
    /// malformed commit or cancellation. Never publish staged state in `work`.
    pub(super) async fn propose<T>(
        self,
        work: impl Future<Output = Reply<T>>,
        receipt: impl FnOnce(&T) -> &[u8],
    ) -> io::Result<Reply<T>> {
        let result = connected(self.0, work).await?;
        self.0.write_u8(READY).await?;
        if let Ok(proposed) = &result {
            write_body(self.0, VERSION, 0, receipt(proposed)).await?;
            self.committed().await?;
        }
        Ok(result)
    }

    async fn committed(self) -> io::Result<()> {
        if timeout(DEADLINE, read_frame(self.0)).await?? != [COMMIT] {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(())
    }
}

/// The final reply stays pending until the owner has shut down and
/// successfully removed its listening socket.
pub(super) struct StopReply(UnixStream, Reply);

impl StopReply {
    pub(super) async fn acknowledge(mut self) -> io::Result<()> {
        let (tag, body) = match &self.1 {
            Ok(body) => (0, body.as_slice()),
            Err(reason) => (*reason as u8, &[][..]),
        };
        timeout(DEADLINE, write_frame(&mut self.0, tag, body)).await?
    }
}

impl Server {
    #[cfg(feature = "membership-trial")]
    pub(super) async fn trial_client(&self) -> io::Result<UnixStream> {
        let (stream, _) = self.listener.accept().await?;
        endpoint::check_peer(&stream)?;
        Ok(stream)
    }

    /// Keep control responsive during an operation. All exchanges are owned
    /// by this future: returning or dropping it cancels every other client.
    pub(super) async fn serve(
        &self,
        handle: impl AsyncFn(Request<'_>) -> io::Result<Response>,
    ) -> io::Result<StopReply> {
        let mut exchanges = FuturesUnordered::new();
        loop {
            tokio::select! {
                Some(result) = exchanges.next(), if !exchanges.is_empty() => match result {
                    Ok(Some(stop)) => return Ok(stop),
                    Ok(None) => {}
                    Err(_) => writeln!(io::stderr(), "Control error: exchange cancelled or lost.")?,
                },
                result = self.listener.accept() => {
                    match result {
                        Ok((stream, _)) if exchanges.len() < MAX_EXCHANGES => {
                            exchanges.push(exchange(stream, &handle));
                        }
                        // Never queue an extra client behind a long review.
                        Ok((stream, _)) => drop(stream),
                        Err(error) if error.kind() == ErrorKind::ConnectionAborted => continue,
                        Err(error) => return Err(error),
                    }
                }
            }
        }
    }
}

async fn exchange(
    mut stream: UnixStream,
    handle: &impl AsyncFn(Request<'_>) -> io::Result<Response>,
) -> io::Result<Option<StopReply>> {
    let mut deadline = Instant::now() + DEADLINE;
    endpoint::check_peer(&stream)?;
    let mut frame = Vec::new();
    timeout_at(deadline, (&mut stream).take(4).read_to_end(&mut frame)).await??;
    if let [file::OPEN, 0, hi, lo] = frame.as_slice() {
        let length = usize::from(u16::from_be_bytes([*hi, *lo]));
        file::exchange(stream, length, deadline, handle).await?;
        return Ok(None);
    }
    if frame == offer::HEADER {
        deadline += offer::WINDOW;
    } else if frame == storage::HEADER {
        deadline += storage::WINDOW;
    }
    timeout_at(deadline, ordinary_exchange(stream, frame, handle)).await?
}

async fn ordinary_exchange(
    mut stream: UnixStream,
    mut frame: Vec<u8>,
    handle: &impl AsyncFn(Request<'_>) -> io::Result<Response>,
) -> io::Result<Option<StopReply>> {
    let response = if frame == offer::HEADER {
        handle(Request::Offer(Confirmation(&mut stream))).await?
    } else if frame == storage::HEADER {
        handle(Request::Storage(Confirmation(&mut stream))).await?
    } else if let [STAGED, op, hi, lo] = frame.as_slice() {
        let length = usize::from(u16::from_be_bytes([*hi, *lo]));
        if length > MAX_BODY {
            Response::Reply(Err(Rejection::TooLarge))
        } else {
            let mut body = vec![0; length];
            stream.read_exact(&mut body).await?;
            handle(Request::Stage(*op, &body, Confirmation(&mut stream))).await?
        }
    } else {
        (&mut stream)
            .take((MAX_BODY + 1) as u64)
            .read_to_end(&mut frame)
            .await?;
        match decode(&frame) {
            Ok((op, body)) => handle(Request::Command(op, body)).await?,
            Err(reason) => Response::Reply(Err(reason)),
        }
    };
    let rejection = match response {
        Response::Stop(reply) => return Ok(Some(StopReply(stream, reply))),
        Response::File(_) => return Err(ErrorKind::InvalidData.into()),
        Response::Reply(Ok(data)) if data.len() <= MAX_BODY => {
            write_frame(&mut stream, 0, &data).await?;
            return Ok(None);
        }
        Response::Listing(Ok(listing)) if listing.lines.len() <= MAX_LISTING_BYTES => {
            deliver(listing.delivery, async {
                stream
                    .write_all(&[LISTING, u8::from(listing.from_peer)])
                    .await?;
                stream.write_u32(listing.lines.len() as u32).await?;
                stream.write_all(&listing.lines).await?;
                stream.shutdown().await
            })
            .await?;
            return Ok(None);
        }
        Response::Reply(Ok(_)) | Response::Listing(Ok(_)) => Rejection::TooLarge,
        Response::Reply(Err(reason)) | Response::Listing(Err(reason)) => reason,
    };
    writeln!(io::stderr(), "Control error: request rejected.")?;
    write_frame(&mut stream, rejection as u8, &[]).await?;
    Ok(None)
}
