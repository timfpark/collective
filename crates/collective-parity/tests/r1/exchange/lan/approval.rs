//! A plan is not permission. The separate human record pins the exact
//! bytes of the plan and both signed introductions. Only the two processes
//! holding those ephemeral keys can subsequently release this attempt.

use std::fs;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::num::NonZeroU32;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use aws_lc_rs::signature::{ED25519, UnparsedPublicKey};
use collective_transport::{ContactEndpoint, EndpointDescriptor, TransportError, TransportKind};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio_rustls::rustls::time_provider::DefaultTimeProvider;

use super::super::super::preflight::{check_directory, read_bytes, sha256};
use super::super::{Fingerprint, OPEN, Offer, Result, Role, Sign, fixture, now, read, tls};
use super::{Local, Route};
use TransportError::{Cancelled, Rejected, TimedOut};

const PREP_SECS: u64 = 300;

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(result, "{byte:02x}").expect("writing to a string");
    }
    result
}

fn record<T: DeserializeOwned>(dir: &Path, file: &str) -> Result<(T, Fingerprint)> {
    let bytes = read_bytes(dir, file)?;
    Ok((
        serde_json::from_slice(&bytes).map_err(|_| Rejected)?,
        sha256(&bytes),
    ))
}

pub(super) fn absent(dir: &Path, name: &str) -> Result<()> {
    match fs::symlink_metadata(dir.join(name)) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        _ => Err(Rejected),
    }
}

pub(super) fn not_stopped(dir: &Path) -> Result<()> {
    check_directory(dir)?;
    absent(dir, "stop").map_err(|_| Cancelled)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Host {
    role: Role,
    build_sha256: String,
    pub interface: String,
    pub ip: Ipv4Addr,
}

impl Host {
    fn validate(&self, role: Role) -> Result<()> {
        if self.role != role
            || self.build_sha256.len() != 64
            || !self
                .build_sha256
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            || self.build_sha256 == "0".repeat(64)
            || !(1..=15).contains(&self.interface.len())
            || !self
                .interface
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            || !self.ip.is_private()
        {
            return Err(Rejected);
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Plan {
    revision: String,
    mac: Host,
    linux: Host,
    prefix: u8,
    port: u16,
    scope: String,
    route: String,
    fixture: String,
    attempts: u8,
    setup_secs: u64,
    http_secs: u64,
    pub start_utc: u64,
    end_utc: u64,
    pub max_tcp_bytes: usize,
}

impl Plan {
    pub fn host(&self, role: Role) -> &Host {
        match role {
            Role::Responder => &self.mac,
            Role::Reader => &self.linux,
        }
    }

    pub fn period(&self) -> Range<u64> {
        self.start_utc..self.end_utc
    }

    pub fn path(&self) -> Route {
        Route {
            responder: SocketAddrV4::new(self.mac.ip, self.port),
            reader: self.linux.ip,
        }
    }

    pub fn mask(&self) -> Ipv4Addr {
        Ipv4Addr::from_bits(u32::MAX << (32 - self.prefix))
    }

    pub fn descriptor(&self) -> EndpointDescriptor {
        EndpointDescriptor::new(TransportKind::DirectTcp, self.path().responder.to_string())
    }

    pub fn load(dir: &Path, local: &Local) -> Result<(Self, Fingerprint, NonZeroU32)> {
        not_stopped(dir)?;
        let (plan, id) = record::<Self>(dir, "lan-plan")?;
        plan.validate(local)?;
        let interface = local.network.interface(&plan, local.role)?;
        Ok((plan, id, interface))
    }

    fn validate(&self, local: &Local) -> Result<()> {
        self.mac.validate(Role::Responder)?;
        self.linux.validate(Role::Reader)?;
        if self.revision != local.revision
            || self.revision.len() != 40
            || !self.revision.bytes().all(|b| b.is_ascii_hexdigit())
            || self.host(local.role).build_sha256 != hex(&local.build)
            || self.mac.build_sha256 == self.linux.build_sha256
            || self.scope != "public-direct"
            || self.route != "linux-to-mac-tcp-tls13"
            || self.fixture != "r1-public-page-v1"
            || self.attempts != 1
            || self.setup_secs != OPEN.as_secs()
            || self.http_secs != OPEN.as_secs()
            || !(1024..=65536).contains(&self.max_tcp_bytes)
            || !self.max_tcp_bytes.is_multiple_of(2)
            || self.start_utc >= self.end_utc
            || self.end_utc - self.start_utc > fixture::LIFETIME.as_secs()
            || !(8..=30).contains(&self.prefix)
            || self.port < 49152
            || self.mac.ip == self.linux.ip
        {
            return Err(Rejected);
        }
        let mask = self.mask().to_bits();
        let network = self.mac.ip.to_bits() & mask;
        let broadcast = network | !mask;
        if !Ipv4Addr::from_bits(network).is_private()
            || !Ipv4Addr::from_bits(broadcast).is_private()
            || [self.mac.ip, self.linux.ip].iter().any(|ip| {
                ip.to_bits() & mask != network || [network, broadcast].contains(&ip.to_bits())
            })
        {
            return Err(Rejected);
        }
        self.remaining().map(drop)
    }

    pub fn remaining(&self) -> Result<Duration> {
        let time = now()?;
        if self.start_utc > time.as_secs() + PREP_SECS {
            return Err(Rejected);
        }
        Duration::from_secs(self.end_utc)
            .checked_sub(time)
            .filter(|d| !d.is_zero())
            .ok_or(TimedOut)
    }

    pub fn live(&self) -> Result<Duration> {
        let time = now()?;
        if time.as_secs() < self.start_utc {
            return Err(Rejected);
        }
        if time.as_secs() >= self.end_utc {
            return Err(TimedOut);
        }
        Ok(time)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Introduction {
    pub identity: Offer,
    pub root: Vec<u8>,
    pub adapter: Vec<u8>,
    pub signature: Vec<u8>,
}

impl Introduction {
    pub fn statement(&self, plan: &Plan, server: Option<&Self>) -> Result<Vec<u8>> {
        serde_json::to_vec(&(
            "collective-parity/r1-lan/234/offer-v1",
            plan,
            &self.identity,
            &self.root,
            &self.adapter,
            server,
        ))
        .map_err(|_| Rejected)
    }

    pub fn load(dir: &Path, plan: &Plan, server: Option<&Self>) -> Result<(Self, Fingerprint)> {
        let (role, file) = match server {
            None => (Role::Responder, "lan-responder"),
            Some(_) => (Role::Reader, "lan-reader"),
        };
        let (intro, id) = record::<Self>(dir, file)?;
        if intro.identity.role != role || hex(&intro.identity.build) != plan.host(role).build_sha256
        {
            return Err(Rejected);
        }
        UnparsedPublicKey::new(&ED25519, intro.identity.key)
            .verify(&intro.statement(plan, server)?, &intro.signature)
            .map_err(|_| Rejected)?;
        if let Some(server) = server {
            Offer::check_pair(&server.identity, &intro.identity)?;
            if !intro.root.is_empty() || !intro.adapter.is_empty() {
                return Err(Rejected);
            }
        } else {
            if intro.identity.name != Offer::server_name(&intro.identity.key)
                || intro.adapter.is_empty()
                || intro.adapter.len() > 512
            {
                return Err(Rejected);
            }
            tls::client(Arc::new(DefaultTimeProvider), intro.root.clone().into())?;
        }
        Ok((intro, id))
    }
}

#[derive(PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct Approval {
    issue: u16,
    authorized: bool,
    mac_consents: bool,
    linux_consents: bool,
    plan_sha256: String,
    responder_sha256: String,
    reader_sha256: String,
}

pub(super) struct Grant {
    pub plan: Plan,
    pub responder: Introduction,
    pub reader: Introduction,
    pub id: Fingerprint,
    pub interface: NonZeroU32,
    sources: [(&'static str, Fingerprint); 4],
}

impl Grant {
    pub fn load(dir: &Path, local: &Local) -> Result<Self> {
        let (plan, plan_id, interface) = Plan::load(dir, local)?;
        let (responder, mac_id) = Introduction::load(dir, &plan, None)?;
        let (reader, linux_id) = Introduction::load(dir, &plan, Some(&responder))?;
        let (approval, id) = record::<Approval>(dir, "lan-approval")?;
        let expected = Approval {
            issue: 234,
            authorized: true,
            mac_consents: true,
            linux_consents: true,
            plan_sha256: hex(&plan_id),
            responder_sha256: hex(&mac_id),
            reader_sha256: hex(&linux_id),
        };
        if approval != expected {
            return Err(Rejected);
        }
        Ok(Self {
            plan,
            responder,
            reader,
            id,
            interface,
            sources: [
                ("lan-plan", plan_id),
                ("lan-responder", mac_id),
                ("lan-reader", linux_id),
                ("lan-approval", id),
            ],
        })
    }

    pub fn checked(dir: &Path, local: &Local) -> Result<Self> {
        let grant = Self::load(dir, local)?;
        grant.check_receipt(dir)?;
        Ok(grant)
    }

    fn check_receipt(&self, dir: &Path) -> Result<()> {
        let receipt: (Fingerprint, NonZeroU32) = read(dir, "lan-checked")?;
        if receipt != (self.id, self.interface) {
            return Err(Rejected);
        }
        Ok(())
    }

    pub fn unchanged(&self, dir: &Path) -> Result<()> {
        not_stopped(dir)?;
        for (file, pin) in self.sources {
            if sha256(&read_bytes(dir, file)?) != pin {
                return Err(Cancelled);
            }
        }
        self.check_receipt(dir)
    }

    pub fn identity(&self, role: Role) -> &Offer {
        match role {
            Role::Responder => &self.responder.identity,
            Role::Reader => &self.reader.identity,
        }
    }

    pub fn endpoint(&self) -> ContactEndpoint {
        ContactEndpoint {
            descriptor: self.plan.descriptor(),
            adapter_id: Some(self.responder.adapter.clone().into()),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Release {
    role: Role,
    at_utc: u64,
    signature: Vec<u8>,
}

impl Release {
    fn statement(&self, grant: &Grant) -> Result<Vec<u8>> {
        serde_json::to_vec(&(
            "collective-parity/r1-lan/234/release-v1",
            grant.id,
            self.role,
            self.at_utc,
        ))
        .map_err(|_| Rejected)
    }

    pub fn sign(grant: &Grant, role: Role, sign: &Sign) -> Result<Self> {
        let mut release = Self {
            role,
            at_utc: grant.plan.live()?.as_secs(),
            signature: Vec::new(),
        };
        release.signature = sign(&release.statement(grant)?).to_vec();
        release.verify(grant, role)?;
        Ok(release)
    }

    pub fn verify(&self, grant: &Grant, role: Role) -> Result<()> {
        if self.role != role
            || !grant.plan.period().contains(&self.at_utc)
            || self.at_utc > grant.plan.live()?.as_secs()
        {
            return Err(Rejected);
        }
        UnparsedPublicKey::new(&ED25519, grant.identity(role).key)
            .verify(&self.statement(grant)?, &self.signature)
            .map_err(|_| Rejected)
    }
}
