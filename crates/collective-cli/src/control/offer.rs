//! One interactive exception to the short control exchange. Reserve a share
//! before inviting the caller to review it. After consent, transfer only the
//! bounded, frozen snapshot inputs, never a path for the host to reopen.
//! The ordinary READY / COMMIT + EOF barrier still precedes listening.
//!
//! Version 3 allows attached clients of either foreground owner. Reserve
//! the name and return an owner instance and generation.
//! Then 0 + EOF declines. A 1 precedes that ID, root CID and u16 entry count.
//! Each entry is a path and u32 byte length followed by the bytes (all ones
//! denotes a directory).
//! Names, CIDs and paths use u16 lengths. All integers are big-endian.

use collective_fs::draft::MAX_PATH_BYTES;
use collective_object::Cid;

use super::*;
use crate::import::{Entries, LIMITS};
use crate::link::{is_preview_cid, safe_alias};

pub(super) const HEADER: [u8; 4] = [b'S', 3, 0, 0];
pub(crate) const REVIEW: Duration = Duration::from_secs(300);
const TRANSFER: Duration = Duration::from_secs(30);
pub(super) const WINDOW: Duration = REVIEW.saturating_add(TRANSFER);
const DIRECTORY: u32 = u32::MAX;

/// Local control only. Never part of a link or a peer operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct OfferId([u8; 24]);

impl OfferId {
    pub fn new(owner: [u8; 16], generation: u64) -> Self {
        let mut bytes = [0; 24];
        bytes[..16].copy_from_slice(&owner);
        bytes[16..].copy_from_slice(&generation.to_be_bytes());
        Self(bytes)
    }

    pub fn parse(bytes: &[u8]) -> io::Result<Self> {
        let id = Self(bytes.try_into().map_err(|_| ErrorKind::InvalidData)?);
        if id.0[16..] == [0; 8] {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(id)
    }

    pub fn bytes(&self) -> &[u8] {
        &self.0
    }
}

pub(crate) struct Reservation {
    stream: UnixStream,
    review_by: Instant,
    pub id: OfferId,
}

impl Attachment {
    pub(crate) async fn reserve(mut self, name: &str) -> io::Result<Reply<Reservation>> {
        timeout_at(self.1, async {
            self.0.write_all(&HEADER).await?;
            write_field(&mut self.0, name.as_bytes()).await?;
            let mut client = Prepared(self.0, self.1);
            let id = match client.proposal().await? {
                Ok(bytes) => OfferId::parse(&bytes)?,
                Err(reason) => return Ok(Err(reason)),
            };
            Ok(Ok(Reservation {
                stream: client.0,
                review_by: Instant::now() + REVIEW,
                id,
            }))
        })
        .await?
    }
}

impl Reservation {
    pub(crate) async fn review<T>(&mut self, work: impl Future<Output = T>) -> io::Result<T> {
        if Instant::now() >= self.review_by {
            return Err(ErrorKind::TimedOut.into());
        }
        timeout_at(self.review_by, connected(&mut self.stream, work)).await?
    }

    pub(crate) async fn decline(mut self) -> io::Result<()> {
        timeout(DEADLINE, async {
            self.stream.write_u8(0).await?;
            self.stream.shutdown().await?;
            if !matches!(read_reply(&mut self.stream).await?, Ok(body) if body.is_empty()) {
                return Err(ErrorKind::InvalidData.into());
            }
            Ok(())
        })
        .await?
    }

    pub(crate) async fn transfer(mut self, root: &Cid, entries: Entries) -> io::Result<Prepared> {
        if Instant::now() >= self.review_by {
            return Err(ErrorKind::TimedOut.into());
        }
        let deadline = Instant::now() + TRANSFER;
        timeout_at(deadline, async {
            let stream = &mut self.stream;
            stream.write_u8(1).await?;
            stream.write_all(&self.id.0).await?;
            write_field(stream, root.as_canonical_bytes()).await?;
            write_length(stream, entries.len()).await?;
            for (path, bytes) in entries {
                write_field(stream, path.as_bytes()).await?;
                if let Some(bytes) = bytes {
                    let len = u32::try_from(bytes.len()).map_err(|_| ErrorKind::InvalidInput)?;
                    stream.write_u32(len).await?;
                    stream.write_all(&bytes).await?;
                } else {
                    stream.write_u32(DIRECTORY).await?;
                }
            }
            Prepared::ready(self.stream, deadline).await
        })
        .await?
    }
}

async fn write_length(stream: &mut UnixStream, len: usize) -> io::Result<()> {
    stream
        .write_u16(u16::try_from(len).map_err(|_| ErrorKind::InvalidInput)?)
        .await
}

async fn write_field(stream: &mut UnixStream, field: &[u8]) -> io::Result<()> {
    write_length(stream, field.len()).await?;
    stream.write_all(field).await
}

async fn read_field(stream: &mut UnixStream) -> io::Result<Vec<u8>> {
    let len = usize::from(stream.read_u16().await?);
    if !(1..=MAX_PATH_BYTES).contains(&len) {
        return Err(ErrorKind::InvalidData.into());
    }
    let mut field = vec![0; len];
    stream.read_exact(&mut field).await?;
    Ok(field)
}

impl Confirmation<'_> {
    pub(crate) async fn offer_name(&mut self) -> io::Result<String> {
        let name = String::from_utf8(timeout(DEADLINE, read_field(self.0)).await??)
            .map_err(|_| ErrorKind::InvalidData)?;
        if !safe_alias(&name) {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(name)
    }

    pub(crate) async fn await_review(
        &mut self,
        id: OfferId,
        stop: &CancellationToken,
    ) -> io::Result<Option<Instant>> {
        write_body(self.0, VERSION, 0, &id.0).await?;
        let decision = tokio::select! {
            biased;
            () = stop.cancelled() => Err(ErrorKind::ConnectionAborted),
            () = tokio::time::sleep(REVIEW) => Err(ErrorKind::TimedOut),
            decision = self.0.read_u8() => Ok(decision?),
        };
        let decision = match decision {
            Ok(decision) => decision,
            Err(reason) => {
                // Wake a prompt. While capture is still running, its worker
                // owns the stream: no decision or EOF until it has drained.
                self.0.shutdown().await?;
                if self.0.read(&mut [0]).await? != 0 {
                    return Err(ErrorKind::InvalidData.into());
                }
                return Err(reason.into());
            }
        };
        match decision {
            0 if timeout(DEADLINE, read_frame(self.0)).await??.is_empty() => Ok(None),
            1 => Ok(Some(Instant::now() + TRANSFER)),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }

    pub(crate) async fn receive(&mut self, id: OfferId) -> io::Result<(Cid, Entries)> {
        receive_entries(self.0, id).await
    }
}

async fn receive_entries(stream: &mut UnixStream, expected: OfferId) -> io::Result<(Cid, Entries)> {
    let mut id = [0; 24];
    stream.read_exact(&mut id).await?;
    if OfferId(id) != expected {
        return Err(ErrorKind::InvalidData.into());
    }
    let root = Cid::from_canonical_bytes(&read_field(stream).await?)
        .map_err(|_| ErrorKind::InvalidData)?;
    if !is_preview_cid(&root) {
        return Err(ErrorKind::InvalidData.into());
    }
    let count = usize::from(stream.read_u16().await?);
    if count > LIMITS.max_entries {
        return Err(ErrorKind::InvalidData.into());
    }
    let mut remaining = LIMITS.max_content_bytes;
    let mut entries = Entries::new();
    for _ in 0..count {
        let path =
            String::from_utf8(read_field(stream).await?).map_err(|_| ErrorKind::InvalidData)?;
        let bytes = match stream.read_u32().await? {
            DIRECTORY => None,
            len => {
                remaining = remaining
                    .checked_sub(u64::from(len))
                    .ok_or(ErrorKind::InvalidData)?;
                let mut bytes = vec![0; len as usize];
                stream.read_exact(&mut bytes).await?;
                Some(bytes)
            }
        };
        if entries.insert(path, bytes).is_some() {
            return Err(ErrorKind::InvalidData.into());
        }
    }
    Ok((root, entries))
}
