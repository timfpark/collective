//! One interactive exception to the short control exchange. Reserve a share
//! before inviting the caller to review it. After consent, transfer only the
//! bounded, frozen snapshot inputs, never a path for the host to reopen.
//! The ordinary READY / COMMIT + EOF barrier still precedes listening.
//!
//! After the empty reservation acknowledgement, 0 + EOF declines. A 1
//! precedes the name, root CID and u16 entry count. Each entry is a path
//! and u32 byte length followed by the bytes (all ones denotes a directory).
//! Names, CIDs and paths use u16 lengths. All integers are big-endian.

use collective_fs::draft::MAX_PATH_BYTES;
use collective_object::Cid;

use super::*;
use crate::import::{Entries, LIMITS};
use crate::link::safe_alias;

pub(super) const HEADER: [u8; 4] = [b'S', VERSION, 0, 0];
const REVIEW: Duration = Duration::from_secs(300);
const TRANSFER: Duration = Duration::from_secs(30);
pub(super) const WINDOW: Duration = REVIEW.saturating_add(TRANSFER);
const DIRECTORY: u32 = u32::MAX;

pub(crate) struct Reservation(UnixStream);

impl Attachment {
    pub(crate) async fn reserve(mut self) -> io::Result<Result<Reservation, Rejection>> {
        timeout_at(self.1, async {
            self.0.write_all(&HEADER).await?;
            let mut reply = [0; 4];
            self.0.read_exact(&mut reply).await?;
            Ok(decode_reply(&reply)?.map(|_| Reservation(self.0)))
        })
        .await?
    }
}

impl Reservation {
    pub(crate) async fn review<T>(&mut self, work: impl Future<Output = T>) -> io::Result<T> {
        connected(&mut self.0, work).await
    }

    pub(crate) async fn decline(mut self) -> io::Result<()> {
        timeout(DEADLINE, async {
            self.0.write_u8(0).await?;
            self.0.shutdown().await?;
            if !matches!(read_reply(&mut self.0).await?, Ok(body) if body.is_empty()) {
                return Err(ErrorKind::InvalidData.into());
            }
            Ok(())
        })
        .await?
    }

    pub(crate) async fn transfer(
        mut self,
        name: &str,
        root: &Cid,
        entries: Entries,
    ) -> io::Result<Prepared> {
        let deadline = Instant::now() + TRANSFER;
        timeout_at(deadline, async {
            let stream = &mut self.0;
            stream.write_u8(1).await?;
            write_field(stream, name.as_bytes()).await?;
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
            Prepared::ready(self.0, deadline).await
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
    pub(crate) async fn receive(&mut self) -> io::Result<Option<(String, Cid, Entries)>> {
        write_body(self.0, VERSION, 0, &[]).await?;
        match timeout(REVIEW, self.0.read_u8()).await?? {
            0 if timeout(DEADLINE, read_frame(self.0)).await??.is_empty() => Ok(None),
            1 => timeout(TRANSFER, receive_entries(self.0)).await?.map(Some),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }
}

async fn receive_entries(stream: &mut UnixStream) -> io::Result<(String, Cid, Entries)> {
    let name = String::from_utf8(read_field(stream).await?).map_err(|_| ErrorKind::InvalidData)?;
    let root = Cid::from_canonical_bytes(&read_field(stream).await?)
        .map_err(|_| ErrorKind::InvalidData)?;
    let count = usize::from(stream.read_u16().await?);
    if !safe_alias(&name) || count > LIMITS.max_entries {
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
    Ok((name, root, entries))
}
