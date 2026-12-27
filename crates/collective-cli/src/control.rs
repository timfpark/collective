//! Account-local control, independent of the peer protocol. Each Unix stream
//! carries one request and one reply. Each side writes version, operation
//! (reply: status), big-endian u16 body length and body, then half-closes.
//! Require EOF before dispatch so a truncated or concatenated command cannot
//! have effects. Status zero carries data; rejections never echo input.

mod endpoint;
#[cfg(test)]
mod tests;

use std::io::{self, ErrorKind};
use std::path::Path;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::time::timeout;

pub(super) use endpoint::Server;

const VERSION: u8 = 1;
const MAX_BODY: usize = 16 * 1024;
const DEADLINE: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Rejection {
    Malformed = 1,
    Unsupported = 2,
    TooLarge = 3,
}

pub(super) type Reply = Result<Vec<u8>, Rejection>;

async fn write_frame(stream: &mut UnixStream, tag: u8, body: &[u8]) -> io::Result<()> {
    let length = u16::try_from(body.len()).map_err(|_| ErrorKind::InvalidInput)?;
    let [hi, lo] = length.to_be_bytes();
    stream.write_all(&[VERSION, tag, hi, lo]).await?;
    stream.write_all(body).await?;
    stream.shutdown().await
}

async fn read_frame(stream: &mut UnixStream) -> io::Result<Vec<u8>> {
    let mut frame = Vec::new();
    // Read one byte beyond the largest valid frame, never an unbounded EOF.
    stream
        .take((4 + MAX_BODY + 1) as u64)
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
    timeout(DEADLINE, async {
        let mut stream = endpoint::connect(dir).await?;
        write_frame(&mut stream, operation, body).await?;
        let frame = read_frame(&mut stream).await?;
        match decode(&frame) {
            Ok((0, data)) => Ok(Ok(data.to_vec())),
            Ok((1, [])) => Ok(Err(Rejection::Malformed)),
            Ok((2, [])) => Ok(Err(Rejection::Unsupported)),
            Ok((3, [])) => Ok(Err(Rejection::TooLarge)),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    })
    .await?
}

impl Server {
    /// Serve one bounded exchange at a time, without spawning tasks. The
    /// handler must reject unknown operations and validate the entire body
    /// before acting. It must yield and be safe to cancel on timeout or stop.
    pub(super) async fn serve(
        mut self,
        mut handle: impl AsyncFnMut(u8, &[u8]) -> Reply,
        stop: impl Future<Output = ()>,
    ) -> io::Result<()> {
        let result = tokio::select! {
            biased;
            () = stop => Ok(()),
            result = self.run(&mut handle) => result,
        };
        self.cleanup()?;
        result
    }

    async fn run(&self, handle: &mut impl AsyncFnMut(u8, &[u8]) -> Reply) -> io::Result<()> {
        loop {
            let stream = match self.listener.accept().await {
                Ok((stream, _)) => stream,
                Err(error) if error.kind() == ErrorKind::ConnectionAborted => continue,
                Err(error) => return Err(error),
            };
            // One absolute deadline includes the handler and reply. A slow,
            // disconnected or unauthorized client loses only its own stream.
            if let Ok(Err(error)) = timeout(DEADLINE, exchange(stream, handle)).await {
                match error.kind() {
                    ErrorKind::BrokenPipe
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::ConnectionReset
                    | ErrorKind::NotConnected
                    | ErrorKind::PermissionDenied => continue,
                    _ => return Err(error),
                }
            }
        }
    }
}

async fn exchange(
    mut stream: UnixStream,
    handle: &mut impl AsyncFnMut(u8, &[u8]) -> Reply,
) -> io::Result<()> {
    endpoint::check_peer(&stream)?;
    let frame = read_frame(&mut stream).await?;
    let reply = match decode(&frame) {
        Ok((op, body)) => handle(op, body).await,
        Err(reason) => Err(reason),
    };
    match reply {
        Ok(data) if data.len() <= MAX_BODY => write_frame(&mut stream, 0, &data).await,
        Ok(_) => write_frame(&mut stream, Rejection::TooLarge as u8, &[]).await,
        Err(reason) => write_frame(&mut stream, reason as u8, &[]).await,
    }
}
