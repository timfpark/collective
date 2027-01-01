//! Account-local status. Only active readers carry a CID, alias and overlapping
//! byte count. Only confirmed shares carry public links. Never report
//! reader endpoints or provisional names.

mod shares;

use std::io::{self, Write};

use collective_object::Cid;

use super::{Error, Owner, Reply, Role, STORE_BYTES, Sessions, readers::SLOTS};
use crate::link::{is_preview_cid, safe_alias};
pub(super) use shares::{ActiveShare, Shares, Sharing};

pub(super) const DIRECT: &str = "DRAFT PUBLIC | Network: Direct (loopback only; not anonymous)";
pub(super) const STOPPED: &str =
    "Stopped. No host, readers, shares or peer listener. No automatic start.";

pub(super) fn source(network: bool) -> &'static str {
    if network {
        DIRECT
    } else {
        "DRAFT PUBLIC | Local cache; 0 peer requests"
    }
}

impl<F> Sessions<F> {
    pub(super) async fn status(&self) -> Reply {
        let readers = self.readers.status().await;
        let shares = self.shares.status()?;
        let activity = u8::from(readers.joining) | (u8::from(self.storage.active()) << 1);
        let mut reply = vec![
            self.owner.tag(),
            readers.joined.len() as u8,
            shares.active.len() as u8,
            activity,
            readers.leaving,
        ];
        reply.extend_from_slice(&readers.total.to_be_bytes());
        for reader in readers.joined {
            reply.extend_from_slice(&reader.used.to_be_bytes());
            reply.extend_from_slice(reader.root.as_canonical_bytes());
            reply.extend_from_slice(reader.alias.as_bytes());
            reply.push(b'/');
        }
        shares.encode(&mut reply);
        Ok(reply)
    }
}

#[derive(Default)]
pub(super) struct Status {
    pub(super) host: bool,
    pub(super) storage: bool,
    pub(super) readers: ReaderStatus,
    pub(super) shares: Shares,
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

    pub(super) fn list(&self) -> Result<(), Error> {
        if self.joined.is_empty() {
            writeln!(
                io::stderr(),
                "No collections joined. Try collective join '<link>'."
            )?;
            return Ok(());
        }
        let mut names = String::new();
        for reader in &self.joined {
            names.push_str(&reader.alias);
            names.push('\n');
        }
        crate::write_stdout(names.as_bytes()).map_err(|_| Error::Output)
    }

    fn summary(&self) -> String {
        let mut counts = format!("Readers: {} joined", self.joined.len());
        if self.joining || self.leaving != 0 {
            counts.push_str(&format!(
                ", {} joining, {} leaving",
                u8::from(self.joining),
                self.leaving
            ));
        }
        counts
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
        if owner == Owner::Storage {
            if self.host || self.storage || reply != [owner.tag()] {
                return Err(Error::Unknown);
            }
            self.storage = true;
            return Ok(());
        }
        let &[
            tag,
            count,
            active_shares,
            activity @ 0..=3,
            leaving,
            ref details @ ..,
        ] = reply
        else {
            return Err(Error::Unknown);
        };
        let (total, mut remaining) = details.split_first_chunk().ok_or(Error::Unknown)?;
        let total = u64::from_be_bytes(*total);
        let joining = activity & 1;
        let storage = activity & 2 != 0;
        if tag != owner.tag()
            || self.host
            || (storage && owner != Owner::Host)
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
        let shares = Shares::decode(active_shares, remaining)?;
        match owner {
            Owner::Host if !self.readers.occupied() && !self.shares.occupied() && !self.storage => {
                self.host = true;
                self.storage = storage;
                self.readers = readers;
                self.shares = shares;
            }
            Owner::Standalone(Role::Reader)
                if !self.readers.occupied() && readers.occupied() && !shares.occupied() =>
            {
                self.readers = readers;
            }
            Owner::Standalone(Role::Share)
                if !self.shares.occupied() && shares.occupied() && !readers.occupied() =>
            {
                self.shares = shares;
            }
            _ => return Err(Error::Unknown),
        }
        Ok(())
    }

    fn summary(&self) -> String {
        let readers = &self.readers;
        let owner = match (self.host, readers.occupied(), self.shares.occupied()) {
            (true, false, false) if !self.storage => "Foreground host (idle)",
            (true, _, _) => "Foreground host",
            (false, true, true) => "Standalone reader and share (separate terminals)",
            (false, true, false) => "Standalone reader (join terminal)",
            (false, false, true) => "Standalone share",
            (false, false, false) if self.storage => "Standalone storage",
            (false, false, false) => {
                return format!(
                    "{STOPPED}\nDRAFT PUBLIC | Offline copies: none | Donated: 0 B | Announcing: no\n"
                );
            }
        };
        let mut status = format!("Owner: {owner} | {}\n", readers.summary());
        if self.storage {
            let owner = if self.host {
                "foreground host"
            } else {
                "standalone storage terminal"
            };
            status.push_str(&format!("Account storage owner: {owner}.\n"));
        }
        for joined in &readers.joined {
            status.push_str(&format!(
                "Joined {} at {} (root verified).\n",
                joined.alias, joined.root
            ));
        }
        status.push('\n');
        status.push_str(&self.share_summary());
        status.push('\n');
        let network = if readers.occupied() || !self.shares.active.is_empty() {
            DIRECT
        } else {
            "DRAFT PUBLIC | Network: inactive"
        };
        status.push_str(&format!(
            "\n{network} | Donated: 0 B\n\
             Evictable RAM cache, never served | Offline copies: none | Announcing: no\n"
        ));
        if !readers.joined.is_empty() {
            let alias = match readers.joined.as_slice() {
                [one] => one.alias.as_str(),
                _ => "<alias>",
            };
            status.push_str(&format!("Close one reader: collective leave {alias} | "));
        }
        status.push_str("End all: collective stop\n");
        status
    }

    pub(super) fn output(&self, verbose: bool) -> Result<(), Error> {
        crate::write_stdout(self.summary().as_bytes()).map_err(|_| Error::Output)?;
        if verbose {
            let readers = &self.readers;
            let mut err = io::stderr().lock();
            writeln!(
                err,
                "Control: this account only | Reader slots: {}/{SLOTS} occupied\n\
                 Cache: {} B used / {STORE_BYTES} B limit (16 MiB shared; counts can overlap)",
                readers.joined.len() + usize::from(readers.joining) + usize::from(readers.leaving),
                readers.total
            )?;
            for joined in &readers.joined {
                writeln!(err, "  {}: {} B cached", joined.alias, joined.used)?;
            }
            self.shares.details(&mut err)?;
        }
        Ok(())
    }

    /// Report what survived from a fresh account check, never a prior count.
    pub(super) fn remaining(&self) -> String {
        if !self.shares.occupied() && !self.readers.occupied() && !self.storage {
            return if self.host {
                "Foreground host still running (idle). To end it: collective stop.".into()
            } else {
                "No sessions running.".into()
            };
        }
        let mut remaining = String::new();
        if self.host {
            remaining.push_str("Foreground host still running. ");
        } else if self.readers.occupied() {
            remaining.push_str("Standalone reader still running. ");
        }
        if self.readers.occupied() {
            remaining.push_str(&self.readers.summary());
            if !self.readers.joined.is_empty() {
                let names = self
                    .readers
                    .joined
                    .iter()
                    .map(|r| r.alias.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                remaining.push_str(&format!(" ({names})"));
            }
            remaining.push_str(". ");
        }
        if self.storage {
            remaining.push_str(if self.host {
                "Host still owns account storage. "
            } else {
                "Standalone storage still running. "
            });
        }
        if !self.shares.occupied() {
            remaining.push_str("Sharing nothing.");
        } else {
            remaining.push_str(&self.shares.progress());
            let owner = if self.host {
                ""
            } else {
                " in the share terminal"
            };
            match self.shares.active.as_slice() {
                [] => {}
                [one] => remaining.push_str(&format!(
                    "Still serving 1 snapshot{owner}. To withdraw: collective unshare {}.",
                    one.link.name()
                )),
                many => {
                    let names = many
                        .iter()
                        .map(|s| s.link.name())
                        .collect::<Vec<_>>()
                        .join(", ");
                    remaining.push_str(&format!(
                        "Still serving {} snapshots{owner}: {names}. To withdraw one: collective unshare <name>.", many.len()
                    ));
                }
            }
        }
        remaining.truncate(remaining.trim_end().len());
        remaining
    }

    pub(super) fn left(&self, alias: &str) -> String {
        format!("Left {alias}. Reader closed. {}", self.remaining())
    }
}

pub(super) fn sharing(state: Sharing) -> &'static str {
    match state {
        Sharing::Idle => "Peer listener: none | Serving: nothing",
        Sharing::Single => "Serving: 1 snapshot (separately confirmed)",
        Sharing::Multiple => "Serving confirmed snapshots; check status for all offers.",
        Sharing::Pending => "Peer listener: none | Serving: pending (separate 'share' request)",
        Sharing::Draining => "No new deliveries. Withdrawal in progress.",
    }
}
