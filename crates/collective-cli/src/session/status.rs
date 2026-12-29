//! Account-local status. Only active readers carry a CID, alias and overlapping
//! byte count. Only a confirmed share carries a public link. Never report
//! reader endpoints or provisional names.

use collective_object::Cid;

use super::{Error, Owner, Reply, Role, STORE_BYTES, Sessions, readers::SLOTS};
use crate::link::{PublicLink, is_preview_cid, safe_alias};

impl<F> Sessions<F> {
    pub(super) async fn status(&self) -> Reply {
        let readers = self.readers.status().await;
        let mut reply = vec![
            self.owner.tag(),
            readers.joined.len() as u8,
            0,
            u8::from(readers.joining),
            readers.leaving,
        ];
        reply.extend_from_slice(&readers.total.to_be_bytes());
        for reader in readers.joined {
            reply.extend_from_slice(&reader.used.to_be_bytes());
            reply.extend_from_slice(reader.root.as_canonical_bytes());
            reply.extend_from_slice(reader.alias.as_bytes());
            reply.push(b'/');
        }
        match self.share.try_read() {
            Ok(slot) => {
                if let Some(share) = &*slot {
                    reply[2] = 1;
                    reply.extend_from_slice(share.link.to_string().as_bytes());
                }
            }
            Err(_) => reply[2] = 2,
        }
        Ok(reply)
    }
}

#[derive(Default)]
pub(super) struct Status {
    pub(super) host: bool,
    pub(super) readers: ReaderStatus,
    pub(super) share: u8,
    link: Option<PublicLink>,
}

#[derive(Default)]
pub(super) struct ReaderStatus {
    pub(super) joined: Vec<Reading>,
    pub(super) joining: bool,
    pub(super) leaving: u8,
    pub(super) total: u64,
}

impl ReaderStatus {
    pub(super) fn occupied(&self) -> bool {
        !self.joined.is_empty() || self.joining || self.leaving != 0
    }
}

pub(super) struct Reading {
    pub(super) alias: String,
    pub(super) root: Cid,
    pub(super) used: u64,
}

impl Reading {
    fn decode(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
        let (used, bytes) = bytes.split_first_chunk().ok_or(Error::Unknown)?;
        let used = u64::from_be_bytes(*used);
        let (root, bytes) = Cid::decode_prefix(bytes).map_err(|_| Error::Unknown)?;
        let end = bytes
            .iter()
            .position(|b| *b == b'/')
            .ok_or(Error::Unknown)?;
        let alias = str::from_utf8(&bytes[..end]).map_err(|_| Error::Unknown)?;
        if !safe_alias(alias) || !is_preview_cid(&root) {
            return Err(Error::Unknown);
        }
        Ok((
            Self {
                alias: alias.into(),
                root,
                used,
            },
            &bytes[end + 1..],
        ))
    }
}

impl Status {
    pub(super) fn include(&mut self, owner: Owner, reply: &[u8]) -> Result<(), Error> {
        let &[
            tag,
            count,
            share @ 0..=2,
            joining @ 0..=1,
            leaving,
            ref details @ ..,
        ] = reply
        else {
            return Err(Error::Unknown);
        };
        let (total, mut remaining) = details.split_first_chunk().ok_or(Error::Unknown)?;
        let total = u64::from_be_bytes(*total);
        if tag != owner.tag()
            || self.host
            || total > STORE_BYTES
            || usize::from(count) + usize::from(joining) + usize::from(leaving) > SLOTS
        {
            return Err(Error::Unknown);
        }
        let mut readers = ReaderStatus {
            joining: joining == 1,
            leaving,
            total,
            ..ReaderStatus::default()
        };
        for _ in 0..count {
            let (reading, rest) = Reading::decode(remaining)?;
            if reading.used > total
                || readers.joined.iter().any(|previous| {
                    previous.alias.eq_ignore_ascii_case(&reading.alias)
                        || previous.root == reading.root
                })
            {
                return Err(Error::Unknown);
            }
            readers.joined.push(reading);
            remaining = rest;
        }
        if leaving == 0 && readers.joined.iter().map(|r| r.used).sum::<u64>() < total {
            return Err(Error::Unknown);
        }
        let link = if share == 1 {
            let text = str::from_utf8(remaining).map_err(|_| Error::Unknown)?;
            Some(text.parse().map_err(|_| Error::Unknown)?)
        } else if remaining.is_empty() {
            None
        } else {
            return Err(Error::Unknown);
        };
        match owner {
            Owner::Host if !self.readers.occupied() && self.share == 0 => {
                self.host = true;
                self.readers = readers;
                self.share = share;
                self.link = link;
            }
            Owner::Standalone(Role::Reader)
                if !self.readers.occupied() && readers.occupied() && share == 0 =>
            {
                self.readers = readers;
            }
            Owner::Standalone(Role::Share)
                if self.share == 0 && share != 0 && !readers.occupied() =>
            {
                self.share = share;
                self.link = link;
            }
            _ => return Err(Error::Unknown),
        }
        Ok(())
    }

    pub(super) fn display(&self) -> String {
        let readers = &self.readers;
        let owner = match (self.host, readers.occupied(), self.share != 0) {
            (true, false, false) => "Foreground host (idle)",
            (true, _, _) => "Foreground host",
            (false, true, true) => "Standalone reader and serve (separate terminals)",
            (false, true, false) => "Standalone reader (join terminal)",
            (false, false, true) => "Standalone serve",
            (false, false, false) => "none",
        };
        let network = if readers.occupied() || self.share == 1 {
            "Direct (loopback only; not anonymous)"
        } else {
            "inactive"
        };
        let mut status = String::new();
        if !self.host && !readers.occupied() && self.share == 0 {
            status.push_str("Stopped. No automatic start.\n");
        }
        status.push_str(&format!(
            "DRAFT PUBLIC | Owner: {owner} | Control: this account only\n\
             Readers: {} joined, {} joining, {} leaving | {SLOTS} slots\n",
            readers.joined.len(),
            u8::from(readers.joining),
            readers.leaving
        ));
        for joined in &readers.joined {
            status.push_str(&format!(
                "Joined {} at {} | root verified | {} B cached\n",
                joined.alias, joined.root, joined.used
            ));
        }
        status.push_str(&format!(
            "Cache: evictable RAM only | {} B used / {STORE_BYTES} B limit (16 MiB shared, never served)\n\
             Offline copies: none | Donated: 0 B | Announcing: no\n\
             Network: {network}\n\
             {}\n",
            readers.total,
            sharing(self.share)
        ));
        if let Some(link) = &self.link {
            status.push_str(&format!(
                "Snapshot: {} at {}\nPeer listener: {} (anyone on this machine)\n\
                 Until 'collective unserve' or the owning terminal exits.\n",
                link.available_alias(&[]),
                link.root(),
                link.peer()
            ));
        }
        status
    }
}

pub(super) fn sharing(state: u8) -> &'static str {
    match state {
        0 => "Peer listener: none | Serving: nothing",
        1 => "Serving: 1 snapshot (separately confirmed on this account)",
        2 => "Peer listener: none | Serving: pending (separate 'serve' request on this account)",
        _ => Error::Unknown.diagnostic().1,
    }
}
