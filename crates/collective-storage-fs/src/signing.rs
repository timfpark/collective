//! Daily public-collection-v1 credentials. The provider item protects both
//! the role and the independent Ed25519 seed. Only the account's encrypted
//! records associate a random lookup name with a verification key.

use alkali::asymmetric::sign::ed25519;
use collective_object::FormatPolicy::DurableOnly;
use collective_object::public_collection::{Authority, Endorsement, Head, Key, Signature};
use collective_storage::ProtectionError::{CannotVerifyStore, Denied, Unavailable};
use guarded_memory::GuardedKey;
use subtle::ConstantTimeEq;
use zeroize::Zeroize;

use crate::Result;
use crate::keys::{Locked, disable_dumps, random};

pub type Lookup = [u8; 32];
pub(crate) const ITEM_BYTES: usize = 33;

pub(crate) fn opaque_name(id: &Lookup) -> String {
    use std::fmt::Write;
    let mut name = String::with_capacity(64);
    for b in id {
        write!(name, "{b:02x}").expect("writing a string");
    }
    name
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Publisher = 1,
    Governance = 2,
}

/// Use under the exclusive account lock. A successful insert includes a
/// fresh read of the persisted item. Never replace or search for a signer.
/// A loaded key is borrowed for one local operation, not a session lease.
pub trait SigningProvider {
    fn insert(&self, key: DailyKey) -> Result<()>;
    fn with_key<T>(&self, id: &Lookup, use_key: impl FnOnce(&DailyKey) -> Result<T>) -> Result<T>;
}

/// A proposed key stays in protected memory until explicit confirmation.
/// There is no secret import/export, arbitrary-message signing or offline
/// recovery key generation API.
pub struct DailyKey {
    lookup: Lookup,
    item: GuardedKey<ITEM_BYTES>,
    public: Key,
}

impl DailyKey {
    pub fn generate(role: Role) -> Result<Self> {
        let mut lookup = [0; 32];
        random(&mut lookup)?;
        Self::load(lookup, |bytes| {
            bytes[0] = role as u8;
            Ok(random(&mut bytes[1..])?)
        })
    }

    pub(crate) fn load(
        lookup: Lookup,
        read: impl FnOnce(&mut [u8; ITEM_BYTES]) -> Result<()>,
    ) -> Result<Self> {
        disable_dumps()?;
        let mut item = GuardedKey::allocate_transient().map_err(|_| Unavailable)?;
        item.with_key_bytes_mut(read)?;
        let public = item.with_key_bytes(|bytes| {
            if !matches!(bytes[0], 1 | 2) || bool::from(bytes[1..].ct_eq(&[0; 32])) {
                return Err(CannotVerifyStore.into());
            }
            with_pair(bytes, |pair| Ok(pair.public_key))
        })?;
        Ok(Self {
            lookup,
            item,
            public,
        })
    }

    pub(crate) fn persist(
        self,
        add: impl FnOnce(&[u8; ITEM_BYTES]) -> Result<()>,
        reopen: impl FnOnce() -> Result<Self>,
    ) -> Result<()> {
        let expected = (self.public, self.role());
        self.item.with_key_bytes(add)?;
        drop(self);
        let fresh = reopen()?;
        if (fresh.public, fresh.role()) != expected {
            return Err(CannotVerifyStore.into());
        }
        Ok(())
    }

    /// For the protected account record only. Not a public identifier.
    pub fn lookup(&self) -> Lookup {
        self.lookup
    }

    pub fn public(&self) -> Key {
        self.public
    }

    pub fn role(&self) -> Role {
        self.item.with_key_bytes(|bytes| match bytes[0] {
            1 => Role::Publisher,
            2 => Role::Governance,
            _ => unreachable!("validated provider item"),
        })
    }

    pub fn check(&self, role: Role, expected: &Key) -> Result<()> {
        if self.role() != role || &self.public != expected {
            return Err(Denied.into());
        }
        Ok(())
    }

    /// Only the governance transcript for the reviewed successor.
    pub fn endorse(&self, expected: &Key, authority: Authority) -> Result<Endorsement> {
        self.check(Role::Governance, expected)?;
        let mut certificate = Endorsement {
            authority,
            signatures: Vec::new(),
        };
        let input = certificate.transcript(DurableOnly).map_err(|_| Denied)?;
        certificate
            .signatures
            .push((self.public, self.sign(&input)?));
        Ok(certificate)
    }

    /// Only the publisher transcript. The release coordinator must verify
    /// authority, reserve this exact body and obtain separate signing consent.
    pub fn sign_head(&self, expected: &Key, head: &Head) -> Result<Signature> {
        self.check(Role::Publisher, expected)?;
        self.sign(&head.transcript(DurableOnly).map_err(|_| Denied)?)
    }

    fn sign(&self, input: &[u8]) -> Result<Signature> {
        self.item.with_key_bytes(|bytes| {
            with_pair(bytes, |pair| {
                let signature = ed25519::sign_detached(input, pair).map_err(|_| Unavailable)?;
                Ok(signature.0)
            })
        })
    }
}

fn with_pair<T>(
    bytes: &[u8; ITEM_BYTES],
    action: impl FnOnce(&ed25519::Keypair) -> Result<T>,
) -> Result<T> {
    let mut seed = Locked::empty(ed25519::Seed::new_empty())?;
    seed.key.copy_from_slice(&bytes[1..]);
    let mut pair = ed25519::Keypair::from_seed(&seed.key).map_err(|_| Unavailable)?;
    drop(seed);
    // Sodium allocates and wipes the expanded secret. Check the lock too
    // and erase it before releasing our additional lock guard.
    let _lock =
        region::lock(pair.private_key.as_ptr(), pair.private_key.len()).map_err(|_| Unavailable)?;
    let result = action(&pair);
    pair.private_key.as_mut().zeroize();
    result
}
