//! Bounded HTTP/1.1 exchanges on transport-neutral byte streams.
//! [`HttpPeerTransport`] and [`serve_connection`] share the [`wire`] mapping.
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
pub use server::serve_connection;

fn io_error(error: io::Error) -> TransportError {
    match error.kind() {
        io::ErrorKind::TimedOut => TransportError::TimedOut,
        _ => TransportError::Unreachable,
    }
}
