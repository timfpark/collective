//! Bounded HTTP/1.1 exchanges on transport-neutral byte streams.
//! [`HttpPeerTransport`] and [`serve_connection`] share the [`wire`] mapping.
//! Experimental bulk transfers require [`HttpPeerTransport::with_bulk_streams`]
//! and [`serve_connection_with_bulk_streams`] at the respective ends.
//! [`LoopbackTcpDialer`] and [`LoopbackTcpListener`] supply unauthenticated
//! streams for same-machine public previews only.

use std::io;

use collective_transport::TransportError;

mod client;
mod loopback;
mod server;
pub mod wire;

pub use client::HttpPeerTransport;
pub use loopback::{LoopbackTcpDialer, LoopbackTcpListener};
pub use server::{serve_connection, serve_connection_with_bulk_streams};

fn io_error(error: io::Error) -> TransportError {
    match error.kind() {
        io::ErrorKind::TimedOut => TransportError::TimedOut,
        _ => TransportError::Unreachable,
    }
}
