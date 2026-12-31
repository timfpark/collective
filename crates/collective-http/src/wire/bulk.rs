//! Opt-in `/v1/stream` response framing.
//!
//! Until the handler accepts, failures use the ordinary empty HTTP error
//! response. Acceptance is `HTTP/1.1 200 OK`, [`MEDIA_TYPE`],
//! `Connection: close`, no length and no transfer coding. The close-delimited
//! body preserves chunk boundaries independently of reads or HTTP transfer coding:
//!
//! - `01 || u32be(length) || bytes` is exactly one opaque handler chunk,
//!   possibly empty. Length excludes the five framing bytes.
//! - `00 || u16be(status)` ends the stream. Only `00 00 c8` (200) followed
//!   immediately by EOF is clean completion. A producer error instead carries
//!   the same status as an open failure (see [`super::classify_status`]).
//!
//! Reject unknown tags, excess chunks/bytes, early clean EOF and trailing
//! bytes as `MalformedResponse`. A connection reset is `Unreachable`, not a
//! framing violation. Neither side reuses the connection, even on success.

use std::io;

use collective_runtime::DurationNs;
use collective_transport::{Bytes, StreamOptions, TransportError};
use futures_util::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use http::StatusCode;

use super::{classify_status, handler_status};
use crate::io_error;

/// Distinct from a close-delimited ordinary reply.
pub const MEDIA_TYPE: &str = "application/vnd.collective.stream";
/// Leave room for a full object plus its opaque peer framing.
pub const MAX_CHUNK_BYTES: usize = 8 * 1024 * 1024;
/// Hard cap even when the caller supplies no cumulative byte limit.
pub const MAX_TOTAL_BYTES: u64 = 64 * 1024 * 1024;
/// Bound framing overhead and runs of empty chunks independently of payload bytes.
pub const MAX_CHUNKS: usize = 4096;
/// Absolute lifetime including setup, irrespective of progress.
pub const MAX_DURATION: DurationNs = DurationNs::from_mins(5);

const DATA: u8 = 1;
const END: u8 = 0;

pub(crate) fn response_head() -> String {
    format!("HTTP/1.1 200 OK\r\nContent-Type: {MEDIA_TYPE}\r\nConnection: close\r\n\r\n")
}

pub(crate) struct Budget {
    max_chunk: usize,
    remaining: u64,
    chunks_left: usize,
}

impl Budget {
    pub const SERVER: Self = Self {
        max_chunk: MAX_CHUNK_BYTES,
        remaining: MAX_TOTAL_BYTES,
        chunks_left: MAX_CHUNKS,
    };

    pub fn client(opts: &StreamOptions) -> Self {
        Self {
            max_chunk: MAX_CHUNK_BYTES.min(opts.max_chunk_bytes),
            remaining: MAX_TOTAL_BYTES.min(opts.max_total_bytes.unwrap_or(MAX_TOTAL_BYTES)),
            ..Self::SERVER
        }
    }

    fn charge(&mut self, len: usize) -> Result<u32, TransportError> {
        let size = u32::try_from(len).map_err(|_| TransportError::MalformedResponse)?;
        if len > self.max_chunk || self.chunks_left == 0 || u64::from(size) > self.remaining {
            return Err(TransportError::MalformedResponse);
        }
        self.chunks_left -= 1;
        self.remaining -= u64::from(size);
        Ok(size)
    }
}

/// Flush one record before pulling another. Never emit a partial over-budget chunk.
pub(crate) async fn write_record(
    output: &mut (impl AsyncWrite + Unpin),
    budget: &mut Budget,
    item: Option<Result<Bytes, TransportError>>,
) -> io::Result<Option<StatusCode>> {
    let status = match item {
        Some(Ok(chunk)) => match budget.charge(chunk.len()) {
            Ok(size) => {
                output.write_all(&[DATA]).await?;
                output.write_all(&size.to_be_bytes()).await?;
                output.write_all(&chunk).await?;
                output.flush().await?;
                return Ok(None);
            }
            Err(error) => handler_status(error),
        },
        Some(Err(error)) => handler_status(error),
        None => StatusCode::OK,
    };
    finish(output, status).await?;
    Ok(Some(status))
}

pub(crate) async fn finish(
    output: &mut (impl AsyncWrite + Unpin),
    status: StatusCode,
) -> io::Result<()> {
    let [high, low] = status.as_u16().to_be_bytes();
    output.write_all(&[END, high, low]).await?;
    output.flush().await?;
    output.close().await
}

pub(crate) async fn read_record(
    input: &mut (impl AsyncRead + Unpin),
    budget: &mut Budget,
) -> Result<Option<Bytes>, TransportError> {
    use TransportError::MalformedResponse;

    let mut tag = [0];
    read_exact(input, &mut tag).await?;
    match tag[0] {
        DATA => {
            let mut size = [0; 4];
            read_exact(input, &mut size).await?;
            let len = usize::try_from(u32::from_be_bytes(size)).map_err(|_| MalformedResponse)?;
            budget.charge(len)?;
            let mut chunk = vec![0; len];
            read_exact(input, &mut chunk).await?;
            Ok(Some(chunk.into()))
        }
        END => {
            let mut code = [0; 2];
            read_exact(input, &mut code).await?;
            let status =
                StatusCode::from_u16(u16::from_be_bytes(code)).map_err(|_| MalformedResponse)?;
            if input.read(&mut tag).await.map_err(io_error)? != 0 {
                return Err(MalformedResponse);
            }
            classify_status(status)?;
            Ok(None)
        }
        _ => Err(MalformedResponse),
    }
}

// Only a clean short read is a framing violation. Keep errors from the
// underlying connection distinct, including a transport-reported unexpected EOF.
async fn read_exact(
    input: &mut (impl AsyncRead + Unpin),
    mut buf: &mut [u8],
) -> Result<(), TransportError> {
    while !buf.is_empty() {
        let n = input.read(buf).await.map_err(io_error)?;
        if n == 0 {
            return Err(TransportError::MalformedResponse);
        }
        buf = &mut buf[n..];
    }
    Ok(())
}
