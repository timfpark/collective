//! Caller-side review. Bindings belong to the account, not to a CLI session.

pub use collective_working_folder::{Directory, Error, Registry, WorkingFolder};

pub mod review;

#[cfg(test)]
mod tests;
