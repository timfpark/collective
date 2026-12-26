//! Bounded HTTP/1.1 exchanges on transport-neutral byte streams.
//! [`HttpPeerTransport`] and [`serve_connection`] share the [`wire`] mapping.

mod client;
mod server;
pub mod wire;

pub use client::HttpPeerTransport;
pub use server::serve_connection;
