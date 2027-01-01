//! Both the eight-reader preview and the membership trial use this grammar.

pub use collective_fs::draft::link::{LinkError, PublicLink, is_preview_cid, safe_alias};

#[cfg(test)]
use collective_fs::draft::link::MAX_ALIAS_BYTES;
#[cfg(test)]
mod tests;
