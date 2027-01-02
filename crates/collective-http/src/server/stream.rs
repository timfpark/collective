use collective_runtime::{CancellationToken, Clock, InstantNs, select_biased};
use collective_transport::{
    BoxAsyncStream, BoxChunkStream, DEFAULT_STREAM_IDLE_CHUNK_TIMEOUT, DEFAULT_STREAM_OPEN_TIMEOUT,
    TransportError,
};
use futures_util::FutureExt;
use futures_util::io::{AsyncReadExt, AsyncWriteExt};

use crate::io_error;
use crate::wire::{self, bulk};

pub(super) async fn send(
    stream: &mut BoxAsyncStream,
    mut chunks: BoxChunkStream,
    clock: &dyn Clock,
    start: InstantNs,
    cancel: &CancellationToken,
) -> Result<(), TransportError> {
    let (mut input, mut output) = stream.split();
    let mut probe = [0];
    let mut head = Some(bulk::response_head());
    let mut budget = bulk::Budget::SERVER;
    let expires = start.saturating_add(bulk::MAX_DURATION);
    let mut deadline = start.saturating_add(DEFAULT_STREAM_OPEN_TIMEOUT);
    loop {
        let mut between_records = head.is_none();
        let send_one = async {
            if let Some(head) = head.take() {
                output.write_all(head.as_bytes()).await.map_err(io_error)?;
                output.flush().await.map_err(io_error)?;
                return Ok(None);
            }
            let item = chunks.next_chunk().await;
            if cancel.is_cancelled() {
                return Err(TransportError::Cancelled);
            }
            if clock.now() >= deadline {
                return Err(TransportError::TimedOut);
            }
            between_records = false;
            bulk::write_record(&mut output, &mut budget, item)
                .await
                .map_err(io_error)
        };
        // Keep watching the request half even if the producer never wakes.
        let result = select_biased! {
            () = cancel.cancelled() => return Err(TransportError::Cancelled),
            () = clock.sleep_until(deadline) => Err(TransportError::TimedOut),
            read = input.read(&mut probe) => return Err(match read {
                Ok(0) => TransportError::Unreachable,
                Ok(_) => TransportError::Rejected,
                Err(error) => io_error(error),
            }),
            sent = send_one => sent,
        };
        // Report a stalled producer without extending its deadline. Never
        // append a status to a partial record or wait for a blocked writer.
        if between_records && result == Err(TransportError::TimedOut) {
            let timeout = wire::handler_status(TransportError::TimedOut);
            if let Some(sent) = bulk::finish(&mut output, timeout).now_or_never() {
                sent.map_err(io_error)?;
            }
        }
        let status = result?;
        let now = clock.now();
        if now >= deadline {
            return Err(TransportError::TimedOut);
        }
        if let Some(status) = status {
            return wire::classify_status(status);
        }
        deadline = expires.min(now.saturating_add(DEFAULT_STREAM_IDLE_CHUNK_TIMEOUT));
    }
}
