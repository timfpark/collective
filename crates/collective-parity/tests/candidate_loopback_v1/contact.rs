use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use serde_json::{Value, json};

use super::{Ed25519KeyPair, Key, certificate, ed25519, example_key, hash, hex, public_key};

const CONTACT: &[u8] = b"collective/loopback/1/contact\0";
const WITHDRAWAL: &[u8] = b"collective/loopback/1/withdrawal\0";
const SCOPE: &[u8] = b"PublicDirectServerEd25519";

pub struct Record {
    pub serving: Key,
    pub revision: u64,
    pub issue: u64,
    pub end: u64,
    pub body_id: [u8; 32],
    route: Option<Route>,
}

pub struct Route {
    ip: IpAddr,
    port: u16,
    pub ca: Key,
    pub adapter: Key,
    pub ca_hash: [u8; 32],
    pub adapter_name: [u8; 32],
}

fn endpoint(ip: IpAddr, port: u16) -> Vec<u8> {
    let mut bytes = b"DirectTcp".to_vec();
    match ip {
        IpAddr::V4(ip) => {
            bytes.push(4);
            bytes.extend(ip.octets());
        }
        IpAddr::V6(ip) => {
            bytes.push(6);
            bytes.extend(ip.octets());
        }
    }
    bytes.extend(port.to_be_bytes());
    bytes
}

impl Route {
    pub fn endpoint(&self) -> Vec<u8> {
        endpoint(self.ip, self.port)
    }

    fn read(ip: IpAddr, port: u16, binding: &[u8], record: &Record) -> Result<Self, &'static str> {
        let (raw_ca, spki) = binding[2..].split_at(410);
        let ca = certificate::read(raw_ca, None, record.issue, record.end)?;
        let adapter = *spki.last_chunk::<32>().unwrap();
        if spki != certificate::spki(&adapter) || !ed25519::canonical_point(&adapter) {
            return Err("adapter.spki");
        }
        if ca == adapter || ca == record.serving || adapter == record.serving {
            return Err("adapter.distinct");
        }
        Ok(Self {
            ip,
            port,
            ca,
            adapter,
            ca_hash: hash(&[raw_ca]),
            adapter_name: hash(&[b"collective/loopback/1/adapter\0", binding]),
        })
    }
}

impl Record {
    pub fn read(raw: &[u8], now: u64) -> Result<Self, &'static str> {
        if raw.len() > 16_384 {
            return Err("contact.size");
        }
        let (domain, ip) = if raw.starts_with(CONTACT) {
            let ip = match raw.len() {
                679 => IpAddr::V4(Ipv4Addr::LOCALHOST),
                691 => IpAddr::V6(Ipv6Addr::LOCALHOST),
                _ => return Err("contact.layout"),
            };
            (CONTACT, Some(ip))
        } else if raw.starts_with(WITHDRAWAL) {
            if raw.len() != 210 {
                return Err("contact.layout");
            }
            (WITHDRAWAL, None)
        } else {
            return Err("contact.domain");
        };
        let (body, signature) = raw.split_last_chunk::<64>().unwrap();
        let (common, extra) = body[domain.len()..].split_at(113);
        let (address, binding) = extra.split_at(extra.len().saturating_sub(2 + 410 + 44));
        if ip.is_some() && !binding.starts_with(&410_u16.to_be_bytes()) {
            return Err("contact.layout");
        }
        if !common.starts_with(SCOPE) {
            return Err("contact.scope");
        }
        let mut port = 0;
        if let Some(ip) = ip {
            port = u16::from_be_bytes(*address.last_chunk().unwrap());
            if port == 0 || address != endpoint(ip, port) {
                return Err("contact.endpoint");
            }
        }
        let (scoped, rest) = common.split_at(SCOPE.len() + 32);
        let (peer, times) = rest.split_first_chunk::<32>().unwrap();
        let number = |i| u64::from_be_bytes(times[i..i + 8].try_into().unwrap());
        let (revision, issue, end) = (number(0), number(8), number(16));
        if revision == 0 {
            return Err("contact.revision");
        }
        let serving = *scoped.last_chunk::<32>().unwrap();
        if !ed25519::canonical_point(&serving) {
            return Err("contact.key");
        }
        if *peer != hash(&[b"collective/loopback/1/peer\0", scoped]) {
            return Err("contact.peer");
        }
        if !ed25519::verify(&serving, body, signature) {
            return Err("contact.signature");
        }
        if end > 2_524_607_999 || issue >= end || end - issue > 300 {
            return Err("contact.interval");
        }
        if now < issue {
            return Err("contact.future");
        }
        if now >= end {
            return Err("contact.expired");
        }
        let mut record = Self {
            serving,
            revision,
            issue,
            end,
            body_id: hash(&[b"collective/loopback/1/body\0", body]),
            route: None,
        };
        if let Some(ip) = ip {
            record.route = Some(Route::read(ip, port, binding, &record)?);
        }
        Ok(record)
    }

    pub fn identity(&self) -> (u64, [u8; 32]) {
        (self.revision, self.body_id)
    }

    pub fn scoped(&self) -> Vec<u8> {
        [SCOPE, &self.serving].concat()
    }

    pub fn peer(&self) -> [u8; 32] {
        hash(&[b"collective/loopback/1/peer\0", &self.scoped()])
    }

    pub fn key_pin(&self) -> String {
        hex(&hash(&[b"collective/loopback/1/key\0", &self.scoped()]))
    }

    pub fn route(&self) -> &Route {
        self.route
            .as_ref()
            .expect("withdrawal cannot start a session")
    }

    pub fn check_leaf(&self, raw: &[u8]) -> Result<(), &'static str> {
        let route = self.route();
        let key = certificate::read(raw, Some((&route.ca, route.ip)), self.issue, self.end)?;
        if key != route.adapter {
            return Err("leaf.adapter");
        }
        Ok(())
    }

    pub fn fields(&self) -> Value {
        let mut fields = json!({
            "kind": if self.route.is_some() { "contact" } else { "withdrawal" },
            "serving": hex(&self.serving), "peer": hex(&self.peer()),
            "revision": self.revision.to_string(), "issued": self.issue, "expires": self.end,
            "k": self.key_pin(), "f": hex(&self.body_id),
        });
        if let Some(route) = &self.route {
            fields["ip"] = json!(route.ip.to_string());
            fields["port"] = json!(route.port);
            fields["ca"] = json!(hex(&route.ca));
            fields["adapter"] = json!(hex(&route.adapter));
            fields["adapter_name"] = json!(hex(&route.adapter_name));
        }
        fields
    }

    pub fn encode(&self, owner: &Ed25519KeyPair, credential: &str) -> (Vec<u8>, Option<Vec<u8>>) {
        assert!(self.serving == public_key(owner));
        let mut bytes = if self.route.is_some() {
            CONTACT
        } else {
            WITHDRAWAL
        }
        .to_vec();
        bytes.extend(self.scoped());
        bytes.extend(self.peer());
        for n in [self.revision, self.issue, self.end] {
            bytes.extend(n.to_be_bytes());
        }
        let leaf = self.route.as_ref().map(|route| {
            let ca = example_key(&format!("ca/{credential}"));
            let adapter = public_key(&example_key(&format!("adapter/{credential}")));
            assert!(public_key(&ca) == route.ca && adapter == route.adapter);
            let (anchor, leaf) = certificate::issue(&ca, &adapter, route.ip, self.issue, self.end);
            bytes.extend(route.endpoint());
            bytes.extend(u16::try_from(anchor.len()).unwrap().to_be_bytes());
            bytes.extend(anchor);
            bytes.extend(certificate::spki(&adapter));
            leaf
        });
        bytes.extend(owner.sign(&bytes).as_ref());
        (bytes, leaf)
    }
}

#[derive(Default)]
pub struct History {
    last: Option<Record>,
    now: u64,
    time_lost: bool,
    frozen: bool,
    used: BTreeSet<Key>,
}

impl History {
    pub fn active(&self) -> Option<(u64, [u8; 32])> {
        let last = self.last.as_ref()?;
        (!self.time_lost && !self.frozen && last.route.is_some() && self.now < last.end)
            .then(|| last.identity())
    }

    pub fn apply(&mut self, raw: &[u8], now: Option<u64>) -> &'static str {
        let Some(now) = now.filter(|&now| !self.time_lost && now >= self.now) else {
            self.time_lost = true;
            return "history.clock";
        };
        self.now = now;
        let next = match Record::read(raw, now) {
            Ok(record) => record,
            Err(error) => return error,
        };
        if let Some(old) = &self.last {
            if next.serving != old.serving {
                return "history.key";
            }
            if old.route.is_none() {
                return "history.retired";
            }
            if self.frozen {
                return "history.frozen";
            }
            if next.revision < old.revision {
                return "history.rollback";
            }
            if next.revision == old.revision {
                if next.body_id == old.body_id {
                    return "history.duplicate";
                }
                self.frozen = true;
                return "history.conflict";
            }
        } else if next.route.is_none() {
            return "history.unknown";
        }
        let decision = if let Some(route) = &next.route {
            if self.used.contains(&route.ca) || self.used.contains(&route.adapter) {
                return "history.reused";
            }
            self.used.extend([route.ca, route.adapter]);
            "history.installed"
        } else {
            "history.withdrawn"
        };
        self.last = Some(next);
        decision
    }
}
