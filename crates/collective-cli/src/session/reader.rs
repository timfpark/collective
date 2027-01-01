//! Verify a public root before binding it. Every subsequent path starts at
//! that root and uses only the join's own route for cache misses.

use std::io::{self, Write};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use collective_fs::EntityError;
use collective_fs::draft::directory::{Directory, EntryKind, MAX_ENTRIES, validate_name};
use collective_fs::draft::path_components;
use collective_fs::draft::reader::{ReadError as PathError, Reader};
use collective_host::{Host, PeerClientError, ReadError};
use collective_object::{Cid, FormatPolicy, ObjectError, ObjectRef};
use collective_transport::TransportError;
use tokio::time::timeout;

use super::{Error, Rejection, cache::Cache, readers::SLOTS, status};
use crate::control::{DEADLINE, Listing, Reply};
use crate::link::{LinkError, PublicLink, safe_alias};

/// The requested local name is separate from the publisher's link. Only the
/// private control exchange carries it, never a peer request.
pub(crate) struct Join {
    pub(crate) link: PublicLink,
    pub(crate) requested: Option<String>,
}

impl Join {
    pub(super) fn encode(&self) -> Vec<u8> {
        match &self.requested {
            Some(name) => format!("--as {name} {}", self.link),
            None => self.link.to_string(),
        }
        .into_bytes()
    }

    pub(super) fn decode(input: &[u8]) -> Reply<Self> {
        let text = str::from_utf8(input).map_err(|_| Rejection::InvalidLink)?;
        match text.strip_prefix("--as ") {
            Some(fields) => {
                let (alias, link) = fields.split_once(' ').ok_or(Rejection::InvalidLink)?;
                Self::parse(link, Some(alias))
            }
            None => Self::parse(text, None),
        }
    }

    pub(super) fn parse(input: &str, requested: Option<&str>) -> Reply<Self> {
        if requested.is_some_and(|name| !safe_alias(name)) {
            return Err(Rejection::InvalidAlias);
        }
        Ok(Self {
            link: parse_link(input)?,
            requested: requested.map(str::to_owned),
        })
    }
}

pub(super) struct Joined {
    pub(super) root: Cid,
    pub(super) first_file: Option<String>,
}

pub(super) struct Root {
    pub(super) raw: Arc<[u8]>,
    pub(super) first_file: Option<String>,
    pub(super) transferred: u64,
}

/// Hold successful cache admissions for the whole walk. A one-shot read
/// uses its temporary host's own store and never claims shared objects.
pub(super) struct Source<'a> {
    pub(super) host: &'a Host,
    cache: Option<(&'a Cache, usize)>,
    pins: Vec<Rc<()>>,
    pub(super) network: bool,
}

impl<'a> Source<'a> {
    pub(super) fn new(host: &'a Host, cache: Option<(&'a Cache, usize)>) -> Self {
        Self {
            host,
            cache,
            pins: Vec::new(),
            network: false,
        }
    }

    pub(super) async fn fetch(&mut self, cid: &Cid) -> Reply<Arc<[u8]>> {
        let fetched = self.host.fetch_object_bytes(cid).await.map_err(|error| {
            let local = error.telemetry().local_hits != 0;
            let reason = fetch_error(error);
            self.network |= !local && reason != Rejection::UnsupportedCid;
            reason
        })?;
        self.network |= fetched.telemetry.remote_fetches != 0;
        if let Some((cache, slot)) = self.cache {
            if let Some(pin) = cache.admit(slot, cid, fetched.raw_bytes.clone()).await? {
                self.pins.push(pin);
            }
            // A long all-local walk must still yield to leave and stop.
            tokio::task::yield_now().await;
        }
        Ok(fetched.raw_bytes)
    }
}

async fn read_directory(source: &mut Source<'_>, root: &Cid, path: &str) -> Reply<Directory> {
    let mut reader = Reader::new(
        ObjectRef::public(root.clone()),
        FormatPolicy::AllowDraft,
        async |cid| source.fetch(cid).await,
    )
    .map_err(object_error)?;
    // Leave time to report a timeout even when several hops were slow.
    timeout(DEADLINE - Duration::from_millis(250), reader.list(path))
        .await
        .map_err(|_| Rejection::TimedOut)?
        .map_err(|error| match error {
            PathError::InvalidPath(_) | PathError::InvalidRange { .. } => Rejection::InvalidPath,
            PathError::NameAbsent { .. } => Rejection::NameAbsent,
            PathError::WrongKind { .. } => Rejection::NotDirectory,
            PathError::Fetch { source, .. } => source,
            PathError::Entity { source, .. } => directory_error(source),
        })
}

fn directory_error(error: EntityError) -> Rejection {
    match entity_error(error) {
        Rejection::InvalidObject => Rejection::InvalidDirectory,
        reason => reason,
    }
}

pub(super) fn parse_link(input: &str) -> Reply<PublicLink> {
    // The owner cannot rely on validation in a different process.
    input.parse::<PublicLink>().map_err(|error| match error {
        LinkError::Invalid => Rejection::InvalidLink,
        LinkError::UnsupportedCid => Rejection::UnsupportedCid,
    })
}

/// A provisional fetch may read the shared store, but cannot populate it,
/// claim another reader's object or change eviction order.
pub(super) async fn verify_root(host: &Host, root: &Cid) -> Reply<Root> {
    let fetched = host.fetch_object_bytes(root).await.map_err(fetch_error)?;
    let directory = Directory::decode(
        &ObjectRef::public(root.clone()),
        &fetched.raw_bytes,
        FormatPolicy::AllowDraft,
    )
    .map_err(directory_error)?;
    Ok(Root {
        raw: fetched.raw_bytes,
        transferred: fetched.telemetry.bytes_fetched,
        first_file: directory
            .entries()
            .iter()
            .find(|entry| entry.kind == EntryKind::File)
            .map(|entry| entry.name.clone()),
    })
}

impl Joined {
    pub(super) async fn list(&self, source: &mut Source<'_>, path: &str) -> Reply<Listing> {
        let directory = read_directory(source, &self.root, path).await?;
        let mut lines = Vec::new();
        for entry in directory.entries() {
            lines.extend_from_slice(entry.name.as_bytes());
            if entry.kind == EntryKind::Directory {
                lines.push(b'/');
            }
            lines.push(b'\n');
        }
        Ok(Listing {
            from_peer: source.network,
            lines,
            delivery: None,
        })
    }

    /// A private control reply, not a log message or a public link. Send no
    /// endpoint, file contents, other names or arbitrary terminal text.
    pub(super) fn receipt(&self, alias: &str, existing: bool) -> Vec<u8> {
        let mut reply = vec![u8::from(existing)];
        reply.extend_from_slice(self.root.as_canonical_bytes());
        reply.extend_from_slice(alias.as_bytes());
        reply.push(b'/');
        if !existing && let Some(name) = &self.first_file {
            reply.extend_from_slice(name.as_bytes());
        }
        reply
    }
}

impl Listing {
    /// Check the complete control reply before sending any names to a terminal.
    pub(super) fn output(self, verbose: bool) -> Result<Vec<u8>, Error> {
        let text = str::from_utf8(&self.lines).map_err(|_| Error::Unknown)?;
        if (!text.is_empty() && !text.ends_with('\n'))
            || text.split_terminator('\n').enumerate().any(|(i, line)| {
                i >= MAX_ENTRIES || validate_name(line.strip_suffix('/').unwrap_or(line)).is_err()
            })
        {
            return Err(Error::Unknown);
        }
        if text.is_empty() {
            writeln!(io::stderr(), "Verified empty directory.")?;
        }
        writeln!(io::stderr(), "{}", status::source(self.from_peer))?;
        if verbose {
            writeln!(
                io::stderr(),
                "Checked directory CIDs and required links without opening children. Entries: {}.",
                text.lines().count()
            )?;
        }
        Ok(self.lines)
    }
}

/// Check the proposed binding before an attached client sends COMMIT.
/// Only a repeat of the same root can carry an unrelated local name.
pub(super) fn check<'a>(
    join: &Join,
    receipt: &'a [u8],
) -> Result<(&'a str, Option<&'a str>, bool), Error> {
    let [existing @ 0..=1, body @ ..] = receipt else {
        return Err(Error::Unknown);
    };
    let (alias, name) = body
        .strip_prefix(join.link.root().as_canonical_bytes())
        .and_then(|bytes| str::from_utf8(bytes).ok())
        .and_then(|path| path.split_once('/'))
        .ok_or(Error::Unknown)?;
    let first_file = (!name.is_empty()).then_some(name);
    let existing = *existing == 1;
    let allowed = match &join.requested {
        Some(requested) => alias == requested,
        None => join.link.allows_alias(alias, SLOTS),
    };
    if !safe_alias(alias)
        || (!existing && !allowed)
        || (existing && first_file.is_some())
        || first_file.is_some_and(|name| validate_name(name).is_err())
    {
        return Err(Error::Unknown);
    }
    Ok((alias, first_file, existing))
}

pub(super) struct Prompt {
    pub(super) share: status::Sharing,
    pub(super) at_root: bool,
}

pub(super) fn report(
    join: &Join,
    receipt: &[u8],
    prompt: Option<Prompt>,
    verbose: bool,
) -> Result<(), Error> {
    let [share, body @ ..] = receipt else {
        return Err(Error::Unknown);
    };
    let share = status::Sharing::decode(*share)?;
    let (alias, first_file, existing) = check(join, body)?;
    let (prefix, sharing) = match &prompt {
        Some(state) => ("", state.share),
        None => ("collective ", share),
    };
    let mut err = io::stderr().lock();
    let joined = if existing { "Already joined" } else { "Joined" };
    writeln!(
        err,
        "{joined} {alias} at {} (root verified).",
        join.link.root()
    )?;
    if existing {
        writeln!(err, "Peer hint unchanged. Leave and rejoin to change it.")?;
        if let Some(name) = &join.requested
            && name != alias
        {
            writeln!(
                err,
                "To change the local name: {prefix}rename {alias} {name}"
            )?;
        }
    } else if prompt.as_ref().is_some_and(|p| !p.at_root) {
        writeln!(err, "To browse it, use 'cd /' then 'ls {alias}'.")?;
    } else if let Some(name) = first_file {
        writeln!(err, "Try: {prefix}open {alias}/{name}")?;
    } else {
        writeln!(err, "List: {prefix}ls {alias}")?;
    }
    if prompt.is_some() {
        writeln!(
            err,
            "Standalone reader. To close it: 'leave {alias}'. More: 'help'."
        )?;
    } else {
        writeln!(
            err,
            "Foreground host keeps this reader until 'collective leave {alias}' or host exit."
        )?;
    }
    writeln!(err, "{} | Donated: 0 B", status::DIRECT)?;
    if matches!(sharing, status::Sharing::Single | status::Sharing::Multiple) {
        let owner = if prompt.is_some() {
            "'collective share' in another terminal"
        } else {
            "the same foreground host"
        };
        if sharing == status::Sharing::Single {
            writeln!(
                err,
                "Separate confirmed share for anyone on this machine. It may differ; check '{prefix}status'.\n\
                 Share owner: {owner}. Leaving does not withdraw it.\n\
                 Ends on owner exit or 'collective unshare' in a shell."
            )?;
        } else {
            writeln!(
                err,
                "Separate public shares for anyone on this machine. Check '{prefix}status'.\n\
                 Share owner: {owner}. Leaving does not withdraw any share.\n\
                 Each ends on owner exit or 'collective unshare <name>' in a shell."
            )?;
        }
    } else if sharing == status::Sharing::Idle {
        writeln!(err, "No listener. Sharing nothing.")?;
    } else {
        writeln!(err, "{}", status::sharing(sharing))?;
    }
    if verbose {
        if existing {
            writeln!(err, "Reused the verified binding. No new peer requests.")?;
        } else {
            writeln!(
                err,
                "Checked the root CID, directory and required links. No file contents fetched."
            )?;
        }
        writeln!(
            err,
            "Reader cache: evictable RAM only, never served | Announcing: no"
        )?;
    }
    Ok(())
}

pub(super) fn leave_details() -> io::Result<()> {
    writeln!(
        io::stderr(),
        "Released the name, peer hint and cache entries unused by other readers."
    )
}

pub(super) fn renamed(old: &str, new: &str) -> String {
    if old == new {
        format!("Reader already named {old}.")
    } else {
        format!("Renamed {old} to {new} locally.")
    }
}

/// The prompt qualifies paths before using the same grammar as shell and IPC.
/// A link is never a valid alias or a way to change the reader's source.
pub(crate) enum Action {
    Open(String),
    List(String),
    Leave(String),
    Rename { old: String, new: String },
}

pub(super) fn alias(target: &str) -> &str {
    target.split_once('/').map_or(target, |(alias, _)| alias)
}

impl Action {
    pub(crate) fn parse(verb: &str, target: &str) -> Option<Self> {
        let mut components = target.splitn(2, '/');
        let alias = components.next()?;
        let path = components.next();
        if !safe_alias(alias) {
            return None;
        }
        if path.is_some_and(|path| path_components(path).is_err()) {
            return None;
        }
        match verb {
            "open" if path.is_some() => Some(Self::Open(target.into())),
            "ls" => Some(Self::List(target.into())),
            "leave" if path.is_none() => Some(Self::Leave(target.into())),
            _ => None,
        }
    }

    pub(crate) fn rename(old: &str, new: &str) -> Option<Self> {
        (safe_alias(old) && safe_alias(new)).then(|| Self::Rename {
            old: old.into(),
            new: new.into(),
        })
    }

    pub(crate) fn needs_network(&self) -> bool {
        matches!(self, Self::List(_) | Self::Open(_))
    }

    pub(super) fn target(&self) -> &str {
        match self {
            Self::Open(target) | Self::List(target) | Self::Leave(target) => target,
            Self::Rename { old, .. } => old,
        }
    }

    pub(super) fn alias(&self) -> &str {
        alias(self.target())
    }

    pub(super) fn encode(&self) -> Vec<u8> {
        match self {
            Self::Open(target) => format!("open {target}"),
            Self::List(target) => format!("ls {target}"),
            Self::Leave(target) => format!("leave {target}"),
            Self::Rename { old, new } => format!("rename {old} {new}"),
        }
        .into_bytes()
    }

    pub(super) fn decode(input: &[u8]) -> Option<Self> {
        let (verb, target) = str::from_utf8(input).ok()?.split_once(' ')?;
        if verb == "rename" {
            let (old, new) = target.split_once(' ')?;
            return Self::rename(old, new);
        }
        Self::parse(verb, target)
    }
}

pub(super) fn entity_error(error: EntityError) -> Rejection {
    match error {
        EntityError::UnsupportedSchema { .. } => Rejection::UnsupportedFormat,
        EntityError::Object(source) => object_error(source),
        EntityError::ConflictingDecoders { .. } => Rejection::Failed,
    }
}

pub(super) fn object_error(error: ObjectError) -> Rejection {
    match error {
        ObjectError::UnsupportedCidVersion { .. }
        | ObjectError::UnsupportedHashAlgorithm { .. } => Rejection::UnsupportedCid,
        ObjectError::UnknownEnvelopeVersion { .. } | ObjectError::UnsupportedCodec { .. } => {
            Rejection::UnsupportedFormat
        }
        ObjectError::CidMismatch { .. } | ObjectError::RawObjectTooLarge { .. } => {
            Rejection::Integrity
        }
        ObjectError::LinkMismatch { .. } => Rejection::LinkMismatch,
        _ => Rejection::InvalidObject,
    }
}

pub(super) fn fetch_error(error: ReadError) -> Rejection {
    match error {
        ReadError::UnavailableLocally { .. } => Rejection::Unreachable,
        ReadError::Object { source, .. } => object_error(source),
        ReadError::FetchFailed { last_error, .. } => match last_error {
            PeerClientError::IntegrityMismatch { .. } => Rejection::Integrity,
            PeerClientError::Transport(TransportError::NotFound) => Rejection::NotHeld,
            PeerClientError::Transport(TransportError::Unreachable) => Rejection::Unreachable,
            PeerClientError::Transport(TransportError::TimedOut) => Rejection::TimedOut,
            PeerClientError::Transport(_) => Rejection::PeerFailure,
            PeerClientError::UnknownEnvelopeVersion { .. } => Rejection::UnsupportedFormat,
            PeerClientError::InvalidEnvelope(error) | PeerClientError::UnverifiableCid(error) => {
                object_error(error)
            }
            PeerClientError::IncompatibleResponseCap { .. } => Rejection::Failed,
        },
        ReadError::Cancelled { .. } | ReadError::Recovery { .. } | ReadError::LocalStore { .. } => {
            Rejection::Failed
        }
    }
}

pub(super) fn diagnostic(reason: Rejection) -> (u8, &'static str) {
    match reason {
        Rejection::Conflict => (1, "Ownership conflict. Check 'collective status'."),
        Rejection::Busy => (1, "Busy. Try again after another operation finishes."),
        Rejection::ReaderLimit => (1, "Reader limit reached. Leave a collection first."),
        Rejection::AliasTaken => (
            1,
            "Reader name already in use. Check 'collective ls' and choose another name.",
        ),
        Rejection::InvalidAlias => (2, crate::INVALID_ALIAS),
        Rejection::ShareLimit => (
            1,
            "Share limit reached. Check the snapshot size and 'collective status'.",
        ),
        Rejection::Failed => (1, "Cannot start this session. Check 'collective status'."),
        Rejection::NotJoined => (
            1,
            "Not joined. Check 'collective ls', use 'collective join <public-link>' or read once with 'collective open <public-link> <path>'.",
        ),
        Rejection::InvalidLink => (
            2,
            "Invalid link. No connection attempted. Copy the whole public link or use a compatible client.",
        ),
        Rejection::InvalidPath => (
            2,
            "Invalid or unsafe path. Check names with 'status' and list the directory. No connection attempted.",
        ),
        Rejection::IsDirectory => (2, "Cannot open a directory as a file. List it with 'ls'."),
        Rejection::TorOnly => (
            2,
            "Tor-only policy unsupported. No connection attempted. Use a compatible client.",
        ),
        Rejection::Unavailable => (
            2,
            "Not available in draft preview. No connection attempted.",
        ),
        Rejection::NameAbsent => (
            3,
            "No such name in the verified directory. List it with 'ls' and check spelling and case.",
        ),
        Rejection::NotDirectory => (
            3,
            "Not a directory. A path component names a file. Check the parent with 'ls'.",
        ),
        Rejection::Unreachable => (
            4,
            "Unavailable from peers: unreachable. Ask for a fresh link to the same snapshot.",
        ),
        Rejection::NotHeld => (
            4,
            "Unavailable from peers: not held. Ask for another source of the same snapshot.",
        ),
        Rejection::TimedOut => (4, "Unavailable from peers: timed out. Reconnect and retry."),
        Rejection::PeerFailure => (
            4,
            "Unavailable from peers: request failed. Check the source and retry.",
        ),
        Rejection::UnsupportedCid => (5, "Unsupported CID format; update required."),
        Rejection::UnsupportedFormat => {
            (5, "Bytes intact; cannot read this format. Update required.")
        }
        Rejection::Integrity => (
            6,
            "Integrity failure: peer bytes did not match the CID; discarded. Check the source.",
        ),
        Rejection::InvalidDirectory => (
            7,
            "Bytes intact; expected a valid public directory. Request a corrected snapshot.",
        ),
        Rejection::InvalidObject => (
            7,
            "Bytes intact; malformed or inconsistent filesystem data. Request a corrected snapshot.",
        ),
        Rejection::LinkMismatch => (
            7,
            "Bytes intact; object references disagree with links. Request a corrected snapshot.",
        ),
        Rejection::Malformed | Rejection::Unsupported | Rejection::TooLarge => {
            Error::Unknown.diagnostic()
        }
    }
}
