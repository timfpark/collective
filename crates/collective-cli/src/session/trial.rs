//! Count actual peer I/O, including failed calls and partial replies. Only the
//! trial owner writes samples, to its own diagnostic stream, never to IPC.

#[cfg(target_os = "macos")]
mod macos;

use std::future::poll_fn;
use std::io::{self, Write};
use std::path::Path;
use std::pin::Pin;
use std::process::ExitCode;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::task::{Context, Poll};
use std::time::Instant;

use collective_http::LoopbackTcpDialer;
use collective_runtime::{BoxFuture, CancellationToken};
use collective_transport::{
    AcceptedStream, BoxAsyncStream, EndpointDescriptor, StreamDialer, TransportError,
    TransportKind, box_async_stream,
};
use futures_util::io::{AsyncRead, AsyncWrite};
use nix::sys::resource::{UsageWho, getrusage};
use nix::sys::time::TimeValLike;

use super::{Operation, Owner, Preview};
use crate::{Command, command_error, finish_session, parse_command};

static RECORD: AtomicBool = AtomicBool::new(false);
static RESERVATION: OnceLock<Instant> = OnceLock::new();
static POLLS: AtomicU64 = AtomicU64::new(0);
static ACCEPTS: AtomicU64 = AtomicU64::new(0);
static DIALS: AtomicU64 = AtomicU64::new(0);
static TX: AtomicU64 = AtomicU64::new(0);
static RX: AtomicU64 = AtomicU64::new(0);
static CONNECTIONS: Gauge = Gauge::new();
static READS: Gauge = Gauge::new();

/// The prefix is mandatory on *each* invocation so that an ordinary release
/// binary rejects the command instead of operating on the caller's account.
pub(crate) fn command() -> io::Result<ExitCode> {
    let mut args = std::env::args_os().skip(2);
    let Some(root) = args.next().filter(|p| Path::new(p).is_absolute()) else {
        return Err(io::Error::other("missing isolated trial directory"));
    };
    let (operation, verbose) = match parse_command(args) {
        Ok((Command::Local(Operation::Storage(_)), _))
        | Ok((Command::Help | Command::Version, _)) => {
            return Err(io::Error::other("not a preview operation"));
        }
        Ok((Command::Local(op), verbose)) => (op, verbose),
        Err(error) => return command_error(error),
    };
    RECORD.store(
        matches!(operation, Operation::Start(Owner::Host, _)),
        Relaxed,
    );
    let result = super::run_in(Path::new(&root), operation, Preview, verbose);
    if let Some(start) = RESERVATION.get() {
        writeln!(
            io::stderr(),
            "share-reservation-ns {}",
            start.elapsed().as_nanos()
        )?;
    }
    finish_session(result, verbose)
}

pub(super) fn reserving() {
    RESERVATION.get_or_init(Instant::now);
}

pub(super) async fn observe_polls(server: impl Future<Output = ()>) {
    let mut server = std::pin::pin!(server);
    poll_fn(|cx| {
        POLLS.fetch_add(1, Relaxed);
        server.as_mut().poll(cx)
    })
    .await;
}

struct Gauge {
    active: AtomicU64,
    peak: AtomicU64,
}

impl Gauge {
    const fn new() -> Self {
        Self {
            active: AtomicU64::new(0),
            peak: AtomicU64::new(0),
        }
    }

    fn enter(&'static self) -> Lease {
        self.peak
            .fetch_max(self.active.fetch_add(1, Relaxed) + 1, Relaxed);
        Lease(self)
    }
}

pub(super) struct Lease(&'static Gauge);

impl Drop for Lease {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Relaxed);
    }
}

pub(super) fn accepted() {
    ACCEPTS.fetch_add(1, Relaxed);
}

pub(super) fn delivery() -> Lease {
    READS.enter()
}

pub(super) fn sample() -> io::Result<()> {
    if !RECORD.load(Relaxed) {
        return Ok(());
    }
    let usage = getrusage(UsageWho::RUSAGE_SELF).ok();
    #[cfg(target_os = "macos")]
    let (rss, allocated) = macos::memory();
    #[cfg(target_os = "linux")]
    let (rss, allocated) = (None::<u64>, None::<u64>);
    let counters = serde_json::json!({
        "debug_assertions": cfg!(debug_assertions),
        "resident_bytes": rss,
        "live_bytes": allocated,
        "cpu_us": usage.as_ref().map(|u| u.user_time().num_microseconds() + u.system_time().num_microseconds()),
        "peak_rss_bytes": usage.as_ref().map(|u| u.max_rss() * if cfg!(target_os = "macos") { 1 } else { 1024 }),
        "tasks": tokio::runtime::Handle::current().metrics().num_alive_tasks(),
        "server_polls": POLLS.load(Relaxed),
        "accepts": ACCEPTS.load(Relaxed),
        "dials": DIALS.load(Relaxed),
        "tx_bytes": TX.load(Relaxed),
        "rx_bytes": RX.load(Relaxed),
        "connections": CONNECTIONS.active.load(Relaxed),
        "peak_connections": CONNECTIONS.peak.load(Relaxed),
        "reads": READS.active.load(Relaxed),
        "peak_reads": READS.peak.load(Relaxed),
    });
    writeln!(io::stderr(), "share-trial-v1 {counters}")
}

pub(super) struct Dialer;

impl StreamDialer for Dialer {
    fn kind(&self) -> TransportKind {
        LoopbackTcpDialer.kind()
    }

    fn dial<'a>(
        &'a self,
        endpoint: &'a EndpointDescriptor,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<BoxAsyncStream, TransportError>> {
        Box::pin(async move {
            DIALS.fetch_add(1, Relaxed);
            let stream = LoopbackTcpDialer.dial(endpoint, cancel).await?;
            Ok(box_async_stream(Meter {
                stream,
                _connection: None,
            }))
        })
    }
}

pub(super) fn incoming(stream: AcceptedStream) -> AcceptedStream {
    if !RECORD.load(Relaxed) {
        return stream;
    }
    let kind = stream.transport();
    let meter = Meter {
        stream: stream.into_stream(),
        _connection: Some(CONNECTIONS.enter()),
    };
    AcceptedStream::new(box_async_stream(meter), kind)
}

struct Meter {
    stream: BoxAsyncStream,
    _connection: Option<Lease>,
}

impl AsyncRead for Meter {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let result = self.stream.as_mut().poll_read(cx, buf);
        if let Poll::Ready(Ok(n)) = result {
            RX.fetch_add(n as u64, Relaxed);
        }
        result
    }
}

impl AsyncWrite for Meter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = self.stream.as_mut().poll_write(cx, buf);
        if let Poll::Ready(Ok(n)) = result {
            TX.fetch_add(n as u64, Relaxed);
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.stream.as_mut().poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.stream.as_mut().poll_close(cx)
    }
}
