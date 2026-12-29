//! An open request leaves the client's write half open so a disconnect
//! cancels the read. The reply is a u32 length, verified bytes, then a normal
//! control frame carrying status, network use and edition. Require the whole
//! receipt and EOF before releasing even an empty file to the caller.

use std::io::{self, ErrorKind};
use std::time::Duration;

use collective_fs::draft::file::MAX_FILE_BYTES;
use collective_object::Cid;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::time::{Instant, timeout, timeout_at};

use super::{
    Attachment, Delivery, MAX_BODY, Rejection, Reply, Request, Response, decode, deliver,
    read_frame, rejection, write_body, write_frame,
};

pub(super) const OPEN: u8 = 3;
// Up to 64 directories, one file and 256 parts, each with a one-second
// peer deadline. Ordinary commands and incomplete requests keep their cap.
const READ_DEADLINE: Duration = Duration::from_secs(360);
const TRANSFER_DEADLINE: Duration = Duration::from_secs(15);

pub(crate) struct FileRead {
    pub root: Cid,
    pub network: bool,
    pub bytes: Reply,
    pub delivery: Option<Delivery>,
}

impl Attachment {
    pub(crate) async fn open(mut self, input: &[u8]) -> io::Result<Result<FileRead, Rejection>> {
        timeout_at(self.1, write_body(&mut self.0, OPEN, 0, input)).await??;
        timeout(READ_DEADLINE + TRANSFER_DEADLINE, receive(&mut self.0)).await?
    }
}

pub(super) async fn exchange(
    mut stream: UnixStream,
    length: usize,
    deadline: Instant,
    handle: &impl AsyncFn(Request<'_>) -> io::Result<Response>,
) -> io::Result<()> {
    let response = if length > MAX_BODY {
        Response::Reply(Err(Rejection::TooLarge))
    } else {
        let mut body = vec![0; length];
        timeout_at(deadline, stream.read_exact(&mut body)).await??;
        tokio::select! {
            biased;
            _ = stream.read_u8() => return Err(ErrorKind::ConnectionAborted.into()),
            result = timeout(READ_DEADLINE, handle(Request::Open(&body))) => result??,
        }
    };
    timeout(TRANSFER_DEADLINE, send(&mut stream, response)).await?
}

async fn send(stream: &mut UnixStream, response: Response) -> io::Result<()> {
    let mut receipt = Vec::new();
    let (result, delivery) = match response {
        Response::File(read) => {
            receipt.push(u8::from(read.network));
            receipt.extend_from_slice(read.root.as_canonical_bytes());
            (read.bytes, read.delivery)
        }
        Response::Reply(Err(reason)) => (Err(reason), None),
        _ => return Err(ErrorKind::InvalidData.into()),
    };
    let (tag, bytes) = match result {
        Ok(bytes) if bytes.len() as u64 <= MAX_FILE_BYTES => (0, bytes),
        Ok(_) => return Err(ErrorKind::InvalidData.into()),
        Err(reason) => (reason as u8, Vec::new()),
    };
    deliver(delivery, async {
        stream.write_u32(bytes.len() as u32).await?;
        stream.write_all(&bytes).await?;
        write_frame(stream, tag, &receipt).await
    })
    .await
}

async fn receive(stream: &mut UnixStream) -> io::Result<Result<FileRead, Rejection>> {
    let length = u64::from(stream.read_u32().await?);
    if length > MAX_FILE_BYTES {
        return Err(ErrorKind::InvalidData.into());
    }
    let mut bytes = Vec::new();
    (&mut *stream).take(length).read_to_end(&mut bytes).await?;
    let frame = read_frame(stream).await?;
    let (tag, receipt) = decode(&frame).map_err(|_| ErrorKind::InvalidData)?;
    let bytes = match tag {
        0 if bytes.len() as u64 == length => Ok(bytes),
        _ if length != 0 => return Err(ErrorKind::InvalidData.into()),
        _ if receipt.is_empty() => return Ok(Err(rejection(tag)?)),
        _ => Err(rejection(tag)?),
    };
    let [network @ 0..=1, root @ ..] = receipt else {
        return Err(ErrorKind::InvalidData.into());
    };
    let root = Cid::from_canonical_bytes(root).map_err(|_| ErrorKind::InvalidData)?;
    if !crate::link::is_preview_cid(&root) {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(Ok(FileRead {
        root,
        network: *network != 0,
        bytes,
        delivery: None,
    }))
}
