//! Plain TCP for the same-machine preview (ADR 0019). Only this adapter
//! interprets the address bytes; the HTTP layer still sees a byte stream.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use collective_runtime::{BoxFuture, CancellationToken, select_biased};
use collective_transport::{
    AcceptedStream, BoxAsyncStream, EndpointDescriptor, StreamDialer, StreamListener,
    TransportError, TransportKind, box_async_stream,
};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::compat::TokioAsyncReadCompatExt;

use crate::io_error;

fn require_loopback(ip: IpAddr) -> Result<(), TransportError> {
    match ip {
        IpAddr::V4(Ipv4Addr::LOCALHOST) | IpAddr::V6(Ipv6Addr::LOCALHOST) => Ok(()),
        _ => Err(TransportError::Rejected),
    }
}

fn destination(endpoint: &EndpointDescriptor) -> Result<SocketAddr, TransportError> {
    use TransportError::Rejected;

    if endpoint.kind != TransportKind::DirectTcp || endpoint.bytes.len() > "127.0.0.1:65535".len() {
        return Err(Rejected);
    }
    let text = str::from_utf8(endpoint.as_bytes()).map_err(|_| Rejected)?;
    let address: SocketAddr = text.parse().map_err(|_| Rejected)?;
    require_loopback(address.ip())?;
    // Rebuild without a scope ID and reject alternate spellings or padded ports.
    if address.port() == 0 || SocketAddr::new(address.ip(), address.port()).to_string() != text {
        return Err(Rejected);
    }
    Ok(address)
}

/// Dial only `DirectTcp` descriptors containing the exact ASCII spelling
/// `127.0.0.1:port` or `[::1]:port` with a nonzero decimal port. No name
/// resolution, proxy or transport fallback. Requires Tokio I/O.
#[derive(Clone, Copy, Debug, Default)]
pub struct LoopbackTcpDialer;

impl StreamDialer for LoopbackTcpDialer {
    fn kind(&self) -> TransportKind {
        TransportKind::DirectTcp
    }

    fn dial<'a>(
        &'a self,
        endpoint: &'a EndpointDescriptor,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<BoxAsyncStream, TransportError>> {
        Box::pin(async move {
            let address = destination(endpoint)?;
            let stream = select_biased! {
                () = cancel.cancelled() => return Err(TransportError::Cancelled),
                result = TcpStream::connect(address) => result.map_err(io_error)?,
            };
            Ok(box_async_stream(stream.compat()))
        })
    }
}

/// A listening socket on one explicit loopback address. Cancelling an
/// accept leaves the listener usable; dropping the listener closes it.
#[derive(Debug)]
pub struct LoopbackTcpListener {
    listener: TcpListener,
    address: SocketAddr,
}

impl LoopbackTcpListener {
    /// Bind `127.0.0.1` or `::1` on an OS-assigned port using Tokio I/O.
    /// On success the socket is already listening. Other addresses are
    /// rejected before binding.
    pub async fn bind(ip: IpAddr) -> Result<Self, TransportError> {
        require_loopback(ip)?;
        let listener = TcpListener::bind(SocketAddr::new(ip, 0))
            .await
            .map_err(io_error)?;
        let address = listener.local_addr().map_err(io_error)?;
        Ok(Self { listener, address })
    }

    /// The actual bound address, including the assigned port.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }
}

impl StreamListener for LoopbackTcpListener {
    fn kind(&self) -> TransportKind {
        TransportKind::DirectTcp
    }

    fn local_endpoints(&self) -> Vec<EndpointDescriptor> {
        vec![EndpointDescriptor::new(
            self.kind(),
            self.address.to_string(),
        )]
    }

    fn accept<'a>(
        &'a self,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Option<AcceptedStream>, TransportError>> {
        Box::pin(async move {
            let (stream, remote) = select_biased! {
                () = cancel.cancelled() => return Err(TransportError::Cancelled),
                result = self.listener.accept() => result.map_err(io_error)?,
            };
            require_loopback(remote.ip())?;
            Ok(Some(AcceptedStream::new(
                box_async_stream(stream.compat()),
                self.kind(),
            )))
        })
    }
}
