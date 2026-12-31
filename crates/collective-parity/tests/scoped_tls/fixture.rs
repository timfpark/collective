//! Locally pinned statements and temporary keys, not a contact wire format.

use std::sync::{Arc, OnceLock};

use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
use collective_runtime::{CancellationToken, Clock, DurationNs, InstantNs, RngSource};
use collective_tokio::os_rng_source;
use collective_transport::{
    Bytes, ClientWindows, ContactBody, ContactEndpoint, ContactLimits, ContactRecord,
    ContactRevision, ContactRoutes, ContactVerifier, Permission, RoutingPolicy, ScopedPeer,
};
use tokio::io::{AsyncRead, AsyncReadExt};

pub const OPEN: DurationNs = DurationNs::from_secs(5);
pub const LIFETIME: DurationNs = DurationNs::from_secs(60);
pub const REQUEST: &[u8] = b"public test page";
pub const REPLY: &[u8] = b"fixed public test bytes";

pub type Sign = Arc<dyn Fn(&[u8]) -> [u8; 64] + Send + Sync>;

#[derive(Clone)]
pub struct Credential {
    pub public: Bytes,
    pub permission: Permission,
}

struct KnownContacts(Vec<(ContactBody, Bytes)>);

pub fn contacts(bodies: Vec<ContactBody>) -> ContactRoutes {
    contacts_by_id(
        bodies
            .into_iter()
            .enumerate()
            .map(|(slot, body)| (body, Bytes::from(format!("contact-{slot}"))))
            .collect(),
    )
}

/// R1 can pin the checked handoff's digest instead of a process-local slot.
pub fn contacts_by_id(bodies: Vec<(ContactBody, Bytes)>) -> ContactRoutes {
    ContactRoutes::new(
        RoutingPolicy::direct_only(),
        ContactLimits {
            max_endpoints: 1,
            max_bytes: 1024,
            max_lifetime: LIFETIME,
        },
        Arc::new(KnownContacts(bodies)),
    )
}

impl ContactVerifier for KnownContacts {
    fn active_key(&self, peer: &ScopedPeer, key: &[u8]) -> bool {
        self.0
            .iter()
            .any(|(b, _)| peer == &b.subject && key == b.verification_key)
    }

    fn adapter_matches(&self, peer: &ScopedPeer, endpoint: &ContactEndpoint) -> bool {
        self.0
            .iter()
            .any(|(b, _)| peer == &b.subject && b.endpoints.contains(endpoint))
    }

    fn verify_owner(&self, body: &ContactBody, evidence: &[u8]) -> Option<Bytes> {
        if evidence != b"fixture" {
            return None;
        }
        let (_, id) = self.0.iter().find(|(b, _)| b == body)?;
        Some(id.clone())
    }

    fn independently_confirmed(
        &self,
        _: &ScopedPeer,
        _: &ContactRecord,
        _: &ContactRevision,
    ) -> bool {
        false
    }
}

pub fn windows(clock: Arc<dyn Clock>) -> ClientWindows {
    windows_for(clock, LIFETIME)
}

pub fn windows_for(clock: Arc<dyn Clock>, lifetime: DurationNs) -> ClientWindows {
    ClientWindows::new(
        clock,
        os_rng_source().unwrap().crypto_stream("parity reader"),
        lifetime,
        lifetime,
    )
}

pub fn credential(until: InstantNs) -> (Credential, Sign) {
    let key = Ed25519KeyPair::generate().unwrap();
    let credential = Credential {
        public: Bytes::copy_from_slice(key.public_key().as_ref()),
        permission: Permission {
            until,
            revoked: CancellationToken::new(),
        },
    };
    (
        credential,
        Arc::new(move |message| key.sign(message).as_ref().try_into().unwrap()),
    )
}

pub fn replay(sign: Sign) -> Sign {
    let first = OnceLock::new();
    Arc::new(move |message| *first.get_or_init(|| sign(message)))
}

pub async fn expect_closed(io: &mut (impl AsyncRead + Unpin)) {
    match io.read(&mut [0]).await {
        Ok(0) => (),
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => (),
        _ => panic!("expected closure without another proof or application byte"),
    }
}
