use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use collective_runtime::{CancellationToken, Clock, DurationNs, InstantNs, select_biased};
use collective_transport::{
    BoxAsyncStream, BoxChunkStream, Bytes, ChunkStream, StreamOptions, TransportError,
};
use futures_util::io::BufReader;
use futures_util::stream::{BoxStream, try_unfold};

use super::pool::Slot;
use crate::wire::bulk;

pub(super) fn response(
    input: BufReader<BoxAsyncStream>,
    slot: Slot,
    clock: Arc<dyn Clock>,
    expires: InstantNs,
    opts: &StreamOptions,
    cancel: CancellationToken,
) -> BoxChunkStream {
    let reader = Reader {
        input,
        _slot: slot,
        clock,
        expires,
        idle: opts.idle_chunk_timeout,
        budget: bulk::Budget::client(opts),
    };
    // Keep the partial record and its timer across polls, without a reader task.
    let chunks = try_unfold(reader, Reader::next);
    BoxChunkStream::with_cancel_token(Chunks(Box::pin(chunks)), cancel)
}

struct Reader {
    input: BufReader<BoxAsyncStream>,
    _slot: Slot,
    clock: Arc<dyn Clock>,
    expires: InstantNs,
    idle: DurationNs,
    budget: bulk::Budget,
}

impl Reader {
    async fn next(mut self) -> Result<Option<(Bytes, Self)>, TransportError> {
        let deadline = self.expires.min(self.clock.now().saturating_add(self.idle));
        let item = select_biased! {
            () = self.clock.sleep_until(deadline) => return Err(TransportError::TimedOut),
            result = bulk::read_record(&mut self.input, &mut self.budget) => result?,
        };
        if self.clock.now() >= deadline {
            return Err(TransportError::TimedOut);
        }
        Ok(item.map(|chunk| (chunk, self)))
    }
}

struct Chunks(BoxStream<'static, Result<Bytes, TransportError>>);

impl ChunkStream for Chunks {
    fn poll_next_chunk(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, TransportError>>> {
        self.0.as_mut().poll_next(cx)
    }
}
