//! One frozen, public preview snapshot (ADR 0019).
//!
//! `collective://public/<cid>?draft=1&name=<alias>&peer=<socket>` is a
//! literal grammar, not a general URL. Never normalize paths, decode escapes,
//! resolve names or ignore extra fields. Parsing does not verify any bytes.
//! Limit input to 256 bytes before scanning. Only the canonical draft CID
//! and `127.0.0.1:port` or `[::1]:port` with a nonzero decimal port fit.

use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::str::FromStr;

use collective_object::{Cid, CidVersion, HashAlgorithm};

const PREFIX: &str = "collective://public/";
const DRAFT_NAME: &str = "?draft=1&name=";
const PEER: &str = "&peer=";
const MAX_LINK_BYTES: usize = 256;
pub const MAX_ALIAS_BYTES: usize = 32;

pub fn is_preview_cid(root: &Cid) -> bool {
    root.version() == CidVersion::DRAFT_V1
        && matches!(
            root.hash_algorithm(),
            HashAlgorithm::DRAFT_SHA256 | HashAlgorithm::DRAFT_SHA512
        )
}

/// No rejected input, including possible credentials, survives in an error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkError {
    Invalid,
    UnsupportedCid,
}

/// Only the bare root identifies the snapshot. The name and peer are hints.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublicLink {
    root: Cid,
    name: String,
    peer: SocketAddr,
}

impl PublicLink {
    /// Publishers and readers must pass the same checks before a link can
    /// be printed or its peer used. There is no field for a read key.
    pub fn new(root: Cid, name: &str, peer: SocketAddr) -> Result<Self, LinkError> {
        if !safe_alias(name) || !loopback_peer(peer) {
            return Err(LinkError::Invalid);
        }
        // Cid also preserves unknown identifiers for blind traversal.
        if !is_preview_cid(&root) {
            return Err(LinkError::UnsupportedCid);
        }
        Ok(Self {
            root,
            name: name.to_owned(),
            peer,
        })
    }

    pub fn root(&self) -> &Cid {
        &self.root
    }

    pub fn peer(&self) -> SocketAddr {
        self.peer
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Suggest the first free local name without changing the link or binding
    /// anything. Compare without ASCII case distinctions, shortening the
    /// ASCII stem as needed for `-2`, `-3`, ... within the same byte limit.
    /// A reader must verify the root before recording a binding.
    pub fn available_alias(&self, occupied: &[&str]) -> String {
        let taken = |alias: &str| occupied.iter().any(|name| name.eq_ignore_ascii_case(alias));
        if taken(&self.name) {
            self.free_suffix(2, taken).1
        } else {
            self.name.clone()
        }
    }

    pub(super) fn free_suffix(
        &self,
        mut next: usize,
        mut occupied: impl FnMut(&str) -> bool,
    ) -> (usize, String) {
        loop {
            let alias = self.numbered_alias(next);
            if !occupied(&alias) {
                return (next, alias);
            }
            next += 1;
        }
    }

    fn numbered_alias(&self, number: usize) -> String {
        let suffix = format!("-{number}");
        let keep = self.name.len().min(MAX_ALIAS_BYTES - suffix.len());
        format!("{}{suffix}", &self.name[..keep])
    }

    /// A 32-byte name ending in `-2`..=`-slots` collides with one numbered
    /// suffix, so `slots` distinct slots can reach `slots + 1`.
    pub fn allows_alias(&self, alias: &str, slots: usize) -> bool {
        alias == self.name
            || alias
                .rsplit_once('-')
                .and_then(|(_, suffix)| suffix.parse::<usize>().ok())
                .is_some_and(|number| {
                    (2..=slots.saturating_add(1)).contains(&number)
                        && alias == self.numbered_alias(number)
                })
    }
}

impl fmt::Display for PublicLink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{PREFIX}{}{DRAFT_NAME}{}{PEER}{}",
            self.root, self.name, self.peer
        )
    }
}

impl FromStr for PublicLink {
    type Err = LinkError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        if input.len() > MAX_LINK_BYTES {
            return Err(LinkError::Invalid);
        }
        let (root, hints) = input
            .strip_prefix(PREFIX)
            .and_then(|rest| rest.split_once(DRAFT_NAME))
            .ok_or(LinkError::Invalid)?;
        let (name, address) = hints.split_once(PEER).ok_or(LinkError::Invalid)?;
        let root = Cid::from_text(root).map_err(|_| LinkError::Invalid)?;
        let peer: SocketAddr = address.parse().map_err(|_| LinkError::Invalid)?;
        // SocketAddr accepts alternate IPv6 spellings and zero-padded ports.
        if address != peer.to_string() {
            return Err(LinkError::Invalid);
        }
        Self::new(root, name, peer)
    }
}

fn loopback_peer(peer: SocketAddr) -> bool {
    peer.port() != 0
        && match peer {
            SocketAddr::V4(v4) => *v4.ip() == Ipv4Addr::LOCALHOST,
            SocketAddr::V6(v6) => {
                *v6.ip() == Ipv6Addr::LOCALHOST && v6.scope_id() == 0 && v6.flowinfo() == 0
            }
        }
}

pub(super) fn alias_prefix(name: &str) -> bool {
    name.len() <= MAX_ALIAS_BYTES
        && name
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

pub fn safe_alias(name: &str) -> bool {
    alias_prefix(name)
        && !matches!(
            name.to_ascii_lowercase().as_bytes(),
            b"con"
                | b"prn"
                | b"aux"
                | b"nul"
                | [b'c', b'o', b'm', b'0'..=b'9']
                | [b'l', b'p', b't', b'0'..=b'9']
        )
}
