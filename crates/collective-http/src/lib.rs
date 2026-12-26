//! Bounded HTTP/1.1 exchanges on transport-neutral, already accepted streams.
//! See [`wire`] for the peer protocol and [`serve_connection`] for admission,
//! deadlines and cancellation.

mod server;
pub mod wire;

pub use server::serve_connection;
