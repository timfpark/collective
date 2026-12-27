//! Account-local status. After the owner and two slot tags (absent, active,
//! preparing), only an active reader carries cache counters, CID and alias.
//! Only an active share carries a public link. Never report the reader's peer.

use collective_object::Cid;

use super::{Binding, Error, Owner, Rejection, Reply, Role, STORE_BYTES, Sessions};
use crate::link::{PublicLink, safe_alias};

impl<F> Sessions<F> {
    pub(super) async fn status(&self) -> Reply {
        let mut reply = vec![self.owner.tag(), 0, 0];
        for (role, slot) in [(Role::Reader, &self.reader), (Role::Share, &self.share)] {
            let Ok(slot) = slot.try_read() else {
                reply[role as usize] = 2;
                continue;
            };
            let Some(session) = slot.as_ref() else {
                continue;
            };
            reply[role as usize] = 1;
            match &session.binding {
                Binding::Reader(reader) => {
                    let usage = session
                        .host
                        .store()
                        .storage_usage()
                        .await
                        .map_err(|_| Rejection::Failed)?;
                    reply.extend_from_slice(&usage.live_bytes().to_be_bytes());
                    reply.extend_from_slice(&usage.budget_bytes.to_be_bytes());
                    reply.extend_from_slice(reader.root.as_canonical_bytes());
                    reply.extend_from_slice(reader.alias.as_bytes());
                    reply.push(b'/');
                }
                Binding::Share(link) => reply.extend_from_slice(link.to_string().as_bytes()),
            }
        }
        Ok(reply)
    }
}

#[derive(Default)]
pub(super) struct Status {
    pub(super) host: bool,
    pub(super) reader: u8,
    pub(super) share: u8,
    joined: Option<Reading>,
    link: Option<PublicLink>,
}

struct Reading {
    alias: String,
    root: Cid,
    used: u64,
    limit: u64,
}

impl Reading {
    fn decode(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
        let (used, bytes) = bytes.split_first_chunk().ok_or(Error::Unknown)?;
        let (limit, bytes) = bytes.split_first_chunk().ok_or(Error::Unknown)?;
        let used = u64::from_be_bytes(*used);
        let limit = u64::from_be_bytes(*limit);
        let (root, bytes) = Cid::decode_prefix(bytes).map_err(|_| Error::Unknown)?;
        let (alias, rest) = str::from_utf8(bytes)
            .ok()
            .and_then(|text| text.split_once('/'))
            .ok_or(Error::Unknown)?;
        if !safe_alias(alias)
            || !root.version().is_supported()
            || !root.hash_algorithm().is_supported()
            || used > limit
            || limit != STORE_BYTES
        {
            return Err(Error::Unknown);
        }
        Ok((
            Self {
                alias: alias.into(),
                root,
                used,
                limit,
            },
            rest.as_bytes(),
        ))
    }
}

impl Status {
    pub(super) fn include(&mut self, owner: Owner, reply: &[u8]) -> Result<(), Error> {
        let &[tag, reader @ 0..=2, share @ 0..=2, ref details @ ..] = reply else {
            return Err(Error::Unknown);
        };
        if tag != owner.tag() || self.host {
            return Err(Error::Unknown);
        }
        match owner {
            Owner::Host if self.reader == 0 && self.share == 0 => {
                self.host = true;
                self.reader = reader;
                self.share = share;
            }
            Owner::Standalone(Role::Reader) if reader != 0 && share == 0 => self.reader = reader,
            Owner::Standalone(Role::Share) if share != 0 && reader == 0 => self.share = share,
            _ => return Err(Error::Unknown),
        }
        let mut remaining = details;
        if reader == 1 {
            let (joined, rest) = Reading::decode(details)?;
            self.joined = Some(joined);
            remaining = rest;
        }
        if share == 1 {
            let text = str::from_utf8(remaining).map_err(|_| Error::Unknown)?;
            self.link = Some(text.parse().map_err(|_| Error::Unknown)?);
        } else if !remaining.is_empty() {
            return Err(Error::Unknown);
        }
        Ok(())
    }

    pub(super) fn display(&self) -> String {
        let owner = match (self.host, self.reader != 0, self.share != 0) {
            (true, false, false) => "Foreground host (idle)",
            (true, _, _) => "Foreground host",
            (false, true, true) => "Standalone reader and serve (separate terminals)",
            (false, true, false) => "Standalone reader (join terminal)",
            (false, false, true) => "Standalone serve",
            (false, false, false) => "none",
        };
        let reader = match self.reader {
            1 => "joined (cache never served)",
            2 => "joining",
            _ => "none",
        };
        let network = if self.reader != 0 || self.share == 1 {
            "Direct (loopback only; not anonymous)"
        } else {
            "inactive"
        };
        let mut status = String::new();
        if !self.host && self.reader == 0 && self.share == 0 {
            status.push_str("Stopped. No automatic start.\n");
        }
        status.push_str(&format!(
            "DRAFT PUBLIC | Owner: {owner} | Control: this account only\n\
             Reader: {reader}\n"
        ));
        let (used, limit) = if let Some(joined) = &self.joined {
            status.push_str(&format!("Joined {} at {}\n", joined.alias, joined.root));
            (joined.used, joined.limit)
        } else {
            (0, STORE_BYTES)
        };
        status.push_str(&format!(
            "Cache: evictable RAM only | {used} B used / {limit} B limit per reader\n\
             Offline copies: none | Donated: 0 B | Announcing: no\n\
             Network: {network}\n\
             {}\n",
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
