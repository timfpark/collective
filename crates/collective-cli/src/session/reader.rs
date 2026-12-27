//! The public preview binds exactly one name, after checking just the root.
//! The reader's host retains the verified raw bytes and its sole peer route.

use std::io::{self, Write};
use std::time::Duration;

use collective_fs::EntityError;
use collective_fs::draft::directory::{Directory, EntryKind, MAX_ENTRIES, validate_name};
use collective_fs::draft::path_components;
use collective_fs::draft::reader::{ReadError as PathError, Reader};
use collective_host::{Host, PeerClientError, ReadError};
use collective_object::{Cid, FormatPolicy, ObjectError, ObjectRef};
use collective_transport::TransportError;
use tokio::time::timeout;

use super::{Binding, Error, Rejection, Session, engine, status};
use crate::control::{DEADLINE, Listing, Reply};
use crate::link::{LinkError, PublicLink, safe_alias};

pub(super) struct Joined {
    pub(super) alias: String,
    pub(super) root: Cid,
    pub(super) first_file: Option<String>,
}

/// The same root-relative walk verifies a join (`""`) and a later listing.
/// Count only bytes fetched from the peer, not lookups satisfied from RAM.
async fn read_directory(host: &Host, root: &Cid, path: &str) -> Reply<(Directory, u64)> {
    let mut transferred = 0;
    let mut reader = Reader::new(
        ObjectRef::public(root.clone()),
        FormatPolicy::AllowDraft,
        async |cid| {
            let fetched = host.fetch_object_bytes(cid).await?;
            transferred += fetched.telemetry.bytes_fetched;
            Ok::<_, ReadError>(fetched.raw_bytes)
        },
    )
    .map_err(object_error)?;
    // Leave time to report a timeout even when several hops were slow.
    let directory = timeout(DEADLINE - Duration::from_millis(250), reader.list(path))
        .await
        .map_err(|_| Rejection::TimedOut)?
        .map_err(|error| match error {
            PathError::InvalidPath(_) | PathError::InvalidRange { .. } => Rejection::InvalidPath,
            PathError::NameAbsent { .. } => Rejection::NameAbsent,
            PathError::WrongKind { .. } => Rejection::NotDirectory,
            PathError::Fetch { source, .. } => fetch_error(source),
            PathError::Entity { source, .. } => match entity_error(source) {
                Rejection::InvalidObject => Rejection::InvalidDirectory,
                reason => reason,
            },
        })?;
    Ok((directory, transferred))
}

pub(super) fn parse_link(input: &[u8]) -> Result<PublicLink, Rejection> {
    // The owner cannot rely on validation in a different process.
    str::from_utf8(input)
        .map_err(|_| Rejection::InvalidLink)?
        .parse::<PublicLink>()
        .map_err(|error| match error {
            LinkError::Invalid => Rejection::InvalidLink,
            LinkError::UnsupportedCid => Rejection::UnsupportedCid,
        })
}

pub(super) async fn join(input: &[u8], parent: Option<&Host>) -> Result<(Session, u64), Rejection> {
    let link = parse_link(input)?;
    let host = engine(parent, Some(&link))?;
    let (directory, transferred) = read_directory(&host, link.root(), "").await?;
    let reader = Joined {
        // The exclusive reader reservation rules out every occupied alias.
        alias: link.available_alias(&[]),
        root: link.root().clone(),
        first_file: directory
            .entries()
            .iter()
            .find(|entry| entry.kind == EntryKind::File)
            .map(|entry| entry.name.clone()),
    };
    Ok((
        Session {
            host,
            binding: Binding::Reader(reader),
        },
        transferred,
    ))
}

impl Joined {
    pub(super) async fn list(&self, host: &Host, path: &str) -> Reply<Listing> {
        let (directory, transferred) = read_directory(host, &self.root, path).await?;
        let mut lines = Vec::new();
        for entry in directory.entries() {
            lines.extend_from_slice(entry.name.as_bytes());
            if entry.kind == EntryKind::Directory {
                lines.push(b'/');
            }
            lines.push(b'\n');
        }
        Ok(Listing {
            from_peer: transferred != 0,
            lines,
        })
    }

    /// A private control reply, not a log message or a public link. Send no
    /// endpoint, file contents, other names or arbitrary terminal text.
    pub(super) fn receipt(&self, share: u8) -> Vec<u8> {
        let mut reply = vec![share];
        reply.extend_from_slice(self.root.as_canonical_bytes());
        reply.extend_from_slice(self.alias.as_bytes());
        reply.push(b'/');
        if let Some(name) = &self.first_file {
            reply.extend_from_slice(name.as_bytes());
        }
        reply
    }
}

impl Listing {
    /// Check the complete control reply before sending any names to a terminal.
    pub(super) fn output(self) -> Result<Vec<u8>, Error> {
        let text = str::from_utf8(&self.lines).map_err(|_| Error::Unknown)?;
        if (!text.is_empty() && !text.ends_with('\n'))
            || text.split_terminator('\n').enumerate().any(|(i, line)| {
                i >= MAX_ENTRIES || validate_name(line.strip_suffix('/').unwrap_or(line)).is_err()
            })
        {
            return Err(Error::Unknown);
        }
        let source = if self.from_peer {
            "Network: Direct (loopback only; not anonymous)"
        } else {
            "Local cache; 0 peer requests"
        };
        writeln!(io::stderr(), "DRAFT PUBLIC | {source}")?;
        if text.is_empty() {
            writeln!(io::stderr(), "Verified empty directory.")?;
        }
        Ok(self.lines)
    }
}

/// Check the join receipt before using its alias and optional file suggestion.
pub(super) fn report<'a>(
    link: &PublicLink,
    receipt: &'a [u8],
    standalone_share: Option<u8>,
) -> Result<(&'a str, Option<&'a str>), Error> {
    let [share @ 0..=2, body @ ..] = receipt else {
        return Err(Error::Unknown);
    };
    let (alias, name) = body
        .strip_prefix(link.root().as_canonical_bytes())
        .and_then(|bytes| str::from_utf8(bytes).ok())
        .and_then(|path| path.split_once('/'))
        .ok_or(Error::Unknown)?;
    let first_file = (!name.is_empty()).then_some(name);
    if alias != link.available_alias(&[])
        || first_file.is_some_and(|name| validate_name(name).is_err())
    {
        return Err(Error::Unknown);
    }
    let (mode, prefix, sharing) = match standalone_share {
        Some(state @ 0..=2) => ("Standalone reader", "", state),
        Some(_) => return Err(Error::Unknown),
        None => ("Attached to host", "collective ", *share),
    };
    let mut err = io::stderr().lock();
    writeln!(
        err,
        "DRAFT PUBLIC | {mode} | Network: Direct (loopback only; not anonymous)\n\
        Joined {alias} at {} (root verified).\n\
        Reader only: never serves its temporary RAM cache | Donated: 0 B | Announcing: no",
        link.root()
    )?;
    if sharing == 1 {
        let owner = if standalone_share.is_some() {
            "'collective serve' in another terminal"
        } else {
            "the same foreground host"
        };
        writeln!(
            err,
            "This account is already serving a separately confirmed snapshot.\n\
             It may not be the one you joined.\n\
             Share owner: {owner}. Check with '{prefix}status'.\n\
             '{prefix}leave {alias}' closes the reader, not the share.\n\
             To withdraw the share, run 'collective unserve' in a shell."
        )?;
    } else {
        writeln!(err, "{}", status::sharing(sharing))?;
    }
    if let Some(name) = first_file {
        writeln!(err, "Try: {prefix}open {alias}/{name}")?;
    }
    Ok((alias, first_file))
}

pub(super) fn left(alias: &str) -> String {
    format!("Left {alias}. Reader closed; name, hints and cache discarded.")
}

/// The prompt expands shorthand before using the same grammar as shell and IPC.
/// A link is never a valid alias or a way to change the reader's source.
pub(crate) enum Action {
    Open(String),
    List(String),
    Leave(String),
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

    pub(crate) fn needs_network(&self) -> bool {
        !matches!(self, Self::Leave(_))
    }

    pub(super) fn target(&self) -> &str {
        match self {
            Self::Open(target) | Self::List(target) | Self::Leave(target) => target,
        }
    }

    pub(super) fn alias(&self) -> &str {
        let target = self.target();
        target.split_once('/').map_or(target, |(alias, _)| alias)
    }

    pub(super) fn encode(&self) -> Vec<u8> {
        match self {
            Self::Open(target) => format!("open {target}"),
            Self::List(target) => format!("ls {target}"),
            Self::Leave(target) => format!("leave {target}"),
        }
        .into_bytes()
    }

    pub(super) fn decode(input: &[u8]) -> Option<Self> {
        let (verb, target) = str::from_utf8(input).ok()?.split_once(' ')?;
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
        Rejection::Failed => (1, "Cannot start this session."),
        Rejection::NotJoined => (
            1,
            "Not joined. Try 'collective join <public-link>' or 'collective open <public-link> <path>'.",
        ),
        Rejection::InvalidLink => (2, "Invalid link. No connection attempted."),
        Rejection::InvalidPath => (2, "Invalid or unsafe path. No connection attempted."),
        Rejection::IsDirectory => (2, "Cannot open a directory as a file."),
        Rejection::TorOnly => (2, "Tor-only policy unsupported. No connection attempted."),
        Rejection::Unavailable => (
            2,
            "Not available in draft preview. No connection attempted.",
        ),
        Rejection::NameAbsent => (
            3,
            "No such name in the verified directory. Check spelling and case.",
        ),
        Rejection::NotDirectory => (3, "Not a directory. A path component names a file."),
        Rejection::Unreachable => (4, "Unavailable from peers: unreachable."),
        Rejection::NotHeld => (4, "Unavailable from peers: not held."),
        Rejection::TimedOut => (4, "Unavailable from peers: timed out."),
        Rejection::PeerFailure => (4, "Unavailable from peers: request failed."),
        Rejection::UnsupportedCid => (5, "Unsupported CID format; update required."),
        Rejection::UnsupportedFormat => {
            (5, "Bytes intact; cannot read this format. Update required.")
        }
        Rejection::Integrity => (
            6,
            "Integrity failure: peer bytes did not match the CID; discarded.",
        ),
        Rejection::InvalidDirectory => (7, "Bytes intact; expected a valid public directory."),
        Rejection::InvalidObject => (
            7,
            "Bytes intact; malformed or inconsistent filesystem data.",
        ),
        Rejection::LinkMismatch => (7, "Bytes intact; object references disagree with links."),
        Rejection::Malformed | Rejection::Unsupported | Rejection::TooLarge => {
            Error::Unknown.diagnostic()
        }
    }
}
