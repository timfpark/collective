//! Private local file helpers and the loopback-only rehearsal permission.

use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddrV4};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_lc_rs::digest::{Context, SHA256, digest};
use aws_lc_rs::signature::{ED25519, UnparsedPublicKey};
use collective_transport::{ContactEndpoint, EndpointDescriptor, TransportError, TransportKind};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tempfile::NamedTempFile;

use super::fixture::{REPLY, REQUEST, Sign};
use super::{Result, Role};
use TransportError::{Cancelled, Rejected};

const MAX_FILE: u64 = 16 * 1024;
const WINDOW_SECS: u64 = 30;

fn private(meta: &fs::Metadata) -> bool {
    meta.uid() == rustix::process::geteuid().as_raw() && meta.mode() & 0o077 == 0
}

pub fn check_directory(dir: &Path) -> Result<()> {
    let meta = fs::symlink_metadata(dir).map_err(|_| Rejected)?;
    if !meta.is_dir() || !private(&meta) {
        return Err(Rejected);
    }
    Ok(())
}

pub fn read<T: DeserializeOwned>(dir: &Path, name: &str) -> Result<T> {
    serde_json::from_slice(&read_bytes(dir, name)?).map_err(|_| Rejected)
}

pub fn read_bytes(dir: &Path, name: &str) -> Result<Vec<u8>> {
    let file = File::options()
        .read(true)
        .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
        .open(dir.join(name))
        .map_err(|_| Rejected)?;
    let meta = file.metadata().map_err(|_| Rejected)?;
    if !meta.is_file() || !private(&meta) || meta.len() > MAX_FILE {
        return Err(Rejected);
    }
    let mut bytes = Vec::new();
    file.take(MAX_FILE + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Rejected)?;
    if bytes.len() as u64 > MAX_FILE {
        return Err(Rejected);
    }
    Ok(bytes)
}

/// Publish only complete records. A second invocation cannot replace a
/// participant, renew a permission or reuse the directory for a retry.
pub fn publish(dir: &Path, name: &str, value: &impl Serialize) -> Result<()> {
    let bytes = serde_json::to_vec(value).map_err(|_| Rejected)?;
    let mut file = NamedTempFile::new_in(dir).map_err(|_| Rejected)?;
    file.write_all(&bytes).map_err(|_| Rejected)?;
    file.persist_noclobber(dir.join(name))
        .map_err(|_| Rejected)?;
    Ok(())
}

pub async fn wait_for(dir: &Path, name: &str) -> Result<()> {
    let file = dir.join(name);
    loop {
        match fs::symlink_metadata(&file) {
            Ok(meta) if meta.is_file() && private(&meta) => return Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => (),
            _ => return Err(Rejected),
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub fn stop(dir: &Path) -> Result<()> {
    match File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(dir.join("stop"))
    {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(_) => Err(Rejected),
    }
}

pub type Fingerprint = [u8; 32];

pub fn sha256(bytes: &[u8]) -> Fingerprint {
    digest(&SHA256, bytes).as_ref().try_into().expect("SHA-256")
}

pub fn build() -> Result<Fingerprint> {
    let mut binary =
        File::open(std::env::current_exe().map_err(|_| Rejected)?).map_err(|_| Rejected)?;
    let mut hash = Context::new(&SHA256);
    let mut buffer = [0; 16 * 1024];
    loop {
        let n = binary.read(&mut buffer).map_err(|_| Rejected)?;
        if n == 0 {
            return Ok(hash.finish().as_ref().try_into().expect("SHA-256"));
        }
        hash.update(&buffer[..n]);
    }
}

pub fn now() -> Result<Duration> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Rejected)
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Offer {
    pub role: Role,
    pub build: Fingerprint,
    pub name: Fingerprint,
    pub key: [u8; 32],
}

impl Offer {
    pub fn server_name(key: &[u8]) -> Fingerprint {
        sha256(key)
    }

    pub fn check_pair(responder: &Self, reader: &Self) -> Result<()> {
        if responder.role != Role::Responder
            || reader.role != Role::Reader
            || responder.name != Self::server_name(&responder.key)
            || responder.name == reader.name
            || responder.key == reader.key
            || responder.key == [0; 32]
            || reader.key == [0; 32]
            || reader.name == [0; 32]
        {
            return Err(Rejected);
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Permit {
    pub responder: Offer,
    pub reader: Offer,
    pub start: u64,
    pub end: u64,
    operator: bool,
    participants: bool,
    scope: String,
    route: String,
    endpoint: Ipv4Addr,
    fixture: String,
    attempts: u8,
    request_bytes: usize,
    reply_bytes: usize,
}

impl Permit {
    fn rehearsal(dir: &Path, build: Fingerprint, start: u64) -> Result<Self> {
        if dir.join("stop").try_exists().map_err(|_| Rejected)? {
            return Err(Cancelled);
        }
        let responder: Offer = read(dir, "responder")?;
        let reader: Offer = read(dir, "reader")?;
        Offer::check_pair(&responder, &reader)?;
        if responder.build != build || reader.build != build {
            return Err(Rejected);
        }
        Ok(Self {
            responder,
            reader,
            start,
            end: start.checked_add(WINDOW_SECS).ok_or(Rejected)?,
            operator: true,
            participants: true,
            scope: "public-direct".into(),
            route: "loopback-tcp-tls13-assigned-port".into(),
            endpoint: Ipv4Addr::LOCALHOST,
            fixture: "r1-public-page-v1".into(),
            attempts: 1,
            request_bytes: REQUEST.len(),
            reply_bytes: REPLY.len(),
        })
    }

    pub fn prepare(dir: &Path, build: Fingerprint) -> Result<()> {
        let grant = Self::rehearsal(dir, build, now()?.as_secs())?;
        publish(dir, "permission", &grant)
    }

    pub fn preflight(dir: &Path, build: Fingerprint) -> Result<Self> {
        let grant: Self = read(dir, "permission")?;
        if grant != Self::rehearsal(dir, build, grant.start)? {
            return Err(Rejected);
        }
        grant.remaining()?;
        Ok(grant)
    }

    pub fn released(dir: &Path, own: &Offer) -> Result<Self> {
        let grant = Self::preflight(dir, own.build)?;
        let expected = match own.role {
            Role::Responder => &grant.responder,
            Role::Reader => &grant.reader,
        };
        if expected != own || read::<Self>(dir, "start")? != grant {
            return Err(Rejected);
        }
        Ok(grant)
    }

    pub fn remaining(&self) -> Result<Duration> {
        let now = now()?;
        if !(self.start..self.end).contains(&now.as_secs()) {
            return Err(Rejected);
        }
        Ok(Duration::from_secs(self.end) - now)
    }
}

/// The only permitted bind is OS-assigned. Pin its one actual port, trust
/// root and leaf key to both offers and this window before the first dial.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ready {
    pub address: SocketAddrV4,
    pub root: Vec<u8>,
    pub adapter: Vec<u8>,
    signature: Vec<u8>,
}

impl Ready {
    fn statement(&self, permit: &Permit) -> Result<Vec<u8>> {
        serde_json::to_vec(&(
            "collective-parity/r1/loopback-ready",
            permit,
            self.address,
            &self.root,
            &self.adapter,
        ))
        .map_err(|_| Rejected)
    }

    pub fn new(
        address: SocketAddrV4,
        root: Vec<u8>,
        adapter: Vec<u8>,
        permit: &Permit,
        sign: &Sign,
    ) -> Result<Self> {
        let mut ready = Self {
            address,
            root,
            adapter,
            signature: Vec::new(),
        };
        ready.signature = sign(&ready.statement(permit)?).to_vec();
        Ok(ready)
    }

    pub fn endpoint(&self, permit: &Permit) -> Result<ContactEndpoint> {
        if *self.address.ip() != Ipv4Addr::LOCALHOST
            || *self.address.ip() != permit.endpoint
            || self.address.port() == 0
            || self.adapter.is_empty()
            || self.root.is_empty()
        {
            return Err(Rejected);
        }
        UnparsedPublicKey::new(&ED25519, permit.responder.key)
            .verify(&self.statement(permit)?, &self.signature)
            .map_err(|_| Rejected)?;
        Ok(ContactEndpoint {
            descriptor: EndpointDescriptor::new(TransportKind::DirectTcp, self.address.to_string()),
            adapter_id: Some(self.adapter.clone().into()),
        })
    }
}
