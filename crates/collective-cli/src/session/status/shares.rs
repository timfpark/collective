//! One bounded snapshot of the serving catalog. Only active grants disclose
//! names and links. Pending and draining work still occupies slots.

use std::io::{self, Write};

use super::{Error, STORE_BYTES, Status};
use crate::link::PublicLink;
use crate::session::share::{METADATA, SLOTS};

#[derive(Default)]
pub(in crate::session) struct Shares {
    pub active: Vec<ActiveShare>,
    pub pending: bool,
    pub draining: u8,
    pub stored: u64,
    pub metadata: u64,
}

pub(in crate::session) struct ActiveShare {
    pub link: PublicLink,
    pub bytes: u64,
}

/// The compact notice in join and leave receipts carries no serving hints.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::session) enum Sharing {
    Idle = 0,
    Single = 1,
    Pending = 2,
    Multiple = 3,
    Draining = 4,
}

impl Sharing {
    pub fn new(slots: usize, active: bool, pending: bool) -> Self {
        match (slots, active, pending) {
            (0, _, _) => Self::Idle,
            (1, true, _) => Self::Single,
            (_, true, _) => Self::Multiple,
            (_, _, true) => Self::Pending,
            _ => Self::Draining,
        }
    }

    pub fn decode(byte: u8) -> Result<Self, Error> {
        match byte {
            0 => Ok(Self::Idle),
            1 => Ok(Self::Single),
            2 => Ok(Self::Pending),
            3 => Ok(Self::Multiple),
            4 => Ok(Self::Draining),
            _ => Err(Error::Unknown),
        }
    }
}

impl Shares {
    fn slots(&self) -> usize {
        self.active.len() + usize::from(self.pending) + usize::from(self.draining)
    }

    pub fn occupied(&self) -> bool {
        self.slots() != 0
    }

    pub fn activity(&self) -> Sharing {
        Sharing::new(self.slots(), !self.active.is_empty(), self.pending)
    }

    pub(super) fn encode(&self, reply: &mut Vec<u8>) {
        reply.extend([u8::from(self.pending), self.draining]);
        reply.extend_from_slice(&self.stored.to_be_bytes());
        reply.extend_from_slice(&self.metadata.to_be_bytes());
        for share in &self.active {
            reply.extend_from_slice(&share.bytes.to_be_bytes());
            reply.extend_from_slice(share.link.to_string().as_bytes());
            reply.push(b'\n');
        }
    }

    pub(super) fn decode(count: u8, bytes: &[u8]) -> Result<Self, Error> {
        let [pending @ 0..=1, draining, rest @ ..] = bytes else {
            return Err(Error::Unknown);
        };
        let slots = usize::from(count) + usize::from(*pending) + usize::from(*draining);
        let (stored, rest) = rest.split_first_chunk().ok_or(Error::Unknown)?;
        let (metadata, mut rest) = rest.split_first_chunk().ok_or(Error::Unknown)?;
        let stored = u64::from_be_bytes(*stored);
        let metadata = u64::from_be_bytes(*metadata);
        if slots > SLOTS
            || stored > STORE_BYTES
            || metadata > METADATA
            || (slots == 0) != (metadata == 0)
        {
            return Err(Error::Unknown);
        }
        let mut active: Vec<ActiveShare> = Vec::new();
        for _ in 0..count {
            let (size, body) = rest.split_first_chunk().ok_or(Error::Unknown)?;
            let bytes = u64::from_be_bytes(*size);
            let end = body
                .iter()
                .position(|&b| b == b'\n')
                .ok_or(Error::Unknown)?;
            let link: PublicLink = str::from_utf8(&body[..end])
                .ok()
                .and_then(|text| text.parse().ok())
                .ok_or(Error::Unknown)?;
            if bytes == 0
                || bytes > stored
                || active.iter().any(|previous| {
                    previous.link.name() >= link.name()
                        || previous.link.name().eq_ignore_ascii_case(link.name())
                        || previous.link.peer() == link.peer()
                        || (previous.link.root() == link.root() && previous.bytes != bytes)
                })
            {
                return Err(Error::Unknown);
            }
            active.push(ActiveShare { link, bytes });
            rest = &body[end + 1..];
        }
        if !rest.is_empty()
            || (slots == active.len() && active.iter().map(|s| s.bytes).sum::<u64>() < stored)
        {
            return Err(Error::Unknown);
        }
        Ok(Self {
            active,
            pending: *pending != 0,
            draining: *draining,
            stored,
            metadata,
        })
    }

    pub(super) fn details(&self, out: &mut impl Write) -> io::Result<()> {
        writeln!(
            out,
            "Share slots: {}/{SLOTS} occupied ({} active, {} pending, {} draining)\n\
             Serving store: {} B / {STORE_BYTES} B (distinct, including reservations) | Catalog: {} B / {METADATA} B",
            self.slots(),
            self.active.len(),
            u8::from(self.pending),
            self.draining,
            self.stored,
            self.metadata
        )?;
        for share in &self.active {
            writeln!(
                out,
                "Peer listener: {} | {}: {} B encoded",
                share.link.peer(),
                share.link.name(),
                share.bytes
            )?;
        }
        Ok(())
    }

    pub(super) fn progress(&self) -> String {
        let mut remaining = String::new();
        if self.pending {
            remaining.push_str("Serving: pending (separate 'share' request). ");
        }
        if self.draining != 0 {
            remaining.push_str(&format!("Shares draining: {}. ", self.draining));
        }
        remaining
    }
}

impl Status {
    fn also_reading(&self, name: &str) -> bool {
        self.readers
            .joined
            .iter()
            .any(|reader| reader.alias == name)
    }

    pub(in crate::session) fn link(&self, name: &str, explicit: bool) -> Result<(), Error> {
        let share = self
            .shares
            .active
            .iter()
            .find(|s| s.link.name() == name)
            .ok_or(Error::NoShare)?;
        if !explicit && self.also_reading(name) {
            return Err(Error::AmbiguousLink);
        }
        crate::write_stdout(format!("{}\n", share.link).as_bytes()).map_err(|_| Error::Output)
    }

    fn reader_note(&self, name: &str) -> String {
        if self.also_reading(name) {
            format!(" (also a joined reader; use 'collective link --share {name}')")
        } else {
            String::new()
        }
    }

    pub(in crate::session) fn list_shares(&self, verbose: bool) -> Result<(), Error> {
        let owner = if self.host {
            "foreground host"
        } else {
            "first share terminal"
        };
        let mut listing = String::new();
        for share in &self.shares.active {
            let name = share.link.name();
            listing.push_str(&format!(
                "{name}  directory {}  anyone on this machine  {owner} until withdrawn or exit{}\n",
                share.link.root(),
                self.reader_note(name)
            ));
        }
        if listing.is_empty() {
            writeln!(io::stderr(), "No active shares. Check 'collective status'.")?;
        } else {
            crate::write_stdout(listing.as_bytes()).map_err(|_| Error::Output)?;
        }
        if verbose {
            self.shares.details(&mut io::stderr().lock())?;
        }
        Ok(())
    }

    pub(super) fn share_summary(&self) -> String {
        let count = self.shares.active.len();
        let mut summary = String::new();
        if count == 0 && self.shares.draining == 0 {
            summary.push_str("Peer listener: none | ");
            if !self.shares.occupied() {
                summary.push_str("Serving: nothing");
            }
        } else if count != 0 {
            let owner = if self.host {
                "host"
            } else {
                "first share terminal"
            };
            let suffix = if count == 1 { "" } else { "s" };
            let target = if self.shares.slots() == 1 {
                ""
            } else {
                " <name>"
            };
            summary.push_str(&format!(
                "Serving: {count} snapshot{suffix} until 'collective unshare{target}' or the {owner} exits.\n"
            ));
            for share in &self.shares.active {
                let name = share.link.name();
                summary.push_str(&format!(
                    "Snapshot: {name} at {}{}\n",
                    share.link.root(),
                    self.reader_note(name)
                ));
            }
            summary.push_str(&format!(
                "Peer listener{suffix}: {count} (anyone on this machine)\n"
            ));
        }
        summary.push_str(&self.shares.progress());
        summary.truncate(summary.trim_end().len());
        summary
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use collective_object::Cid;
    use std::net::Ipv4Addr;

    #[test]
    fn reject_ambiguous_or_incomplete_catalog_replies_before_printing_links() {
        let root = Cid::from_draft_sha256(b"same");
        let offer = |name, port| ActiveShare {
            link: PublicLink::new(root.clone(), name, (Ipv4Addr::LOCALHOST, port).into()).unwrap(),
            bytes: 100,
        };
        let encode = |other| {
            let mut bytes = Vec::new();
            Shares {
                active: vec![offer("Blog", 1), other],
                stored: 100,
                metadata: 9000,
                ..Shares::default()
            }
            .encode(&mut bytes);
            bytes
        };
        let valid = encode(offer("photos", 2));
        assert!(Shares::decode(2, &valid).is_ok());
        for other in [offer("blog", 2), offer("photos", 1), offer("Album", 2)] {
            assert!(Shares::decode(2, &encode(other)).is_err());
        }
        assert!(Shares::decode(1, &valid).is_err());
        assert!(Shares::decode(2, &valid[..valid.len() - 1]).is_err());
        let mut off_machine = valid;
        let peer = off_machine
            .windows(9)
            .position(|s| s == b"127.0.0.1")
            .unwrap();
        off_machine[peer] = b'2';
        assert!(Shares::decode(2, &off_machine).is_err());
    }
}
