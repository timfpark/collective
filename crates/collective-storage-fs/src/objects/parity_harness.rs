//! Non-shipping instrumentation for `collective-parity` only. Substitute
//! custody of one disposable item, not protection, the engine or the lock.

mod offline;

use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex, MutexGuard};

use collective_storage::{ProtectionError, StoreIdentity, StoreKeyProvider, StoreProtection};
use guarded_memory::GuardedKey;
use sha2::{Digest, Sha256};

pub use super::cuts::{EXIT, Effect, Event, Point, acknowledged, observe};
use super::{Custody, FsLocalStore, Limits, ObjectStore};
use crate::{PrivateDirectory, Result, SodiumProtection, keys};
pub use offline::{Damage, Row, Snapshot, engine_version};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum KeyFault {
    Denied,
    Locked,
    Removed,
    Replaced,
    Unavailable,
}

struct Item {
    identity: StoreIdentity,
    key: GuardedKey<32>,
}

#[derive(Default)]
struct State {
    item: Option<Item>,
    fault: Option<KeyFault>,
    epoch: u64,
    provisions: usize,
    unlocks: usize,
}

impl State {
    fn check(&self, epoch: u64) -> Result<(), ProtectionError> {
        match self.fault {
            Some(KeyFault::Denied) => Err(ProtectionError::Denied),
            Some(KeyFault::Locked) => Err(ProtectionError::Locked),
            Some(KeyFault::Removed) => Err(ProtectionError::MissingKey),
            Some(KeyFault::Unavailable) => Err(ProtectionError::Unavailable),
            Some(KeyFault::Replaced) if epoch != self.epoch => {
                Err(ProtectionError::CannotVerifyStore)
            }
            _ if epoch != self.epoch => Err(ProtectionError::Locked),
            _ => Ok(()),
        }
    }
}

/// A fresh instance starts without a key. Restoring access never revives a
/// previously issued lease. No production provider implements this interface.
#[derive(Clone, Default)]
pub struct DisposableProvider(Arc<Mutex<State>>);

impl Custody for DisposableProvider {}

impl DisposableProvider {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().expect("disposable provider lock poisoned")
    }

    pub fn create_confirmed(
        &self,
        account: &PrivateDirectory,
        limits: Limits,
    ) -> Result<FsLocalStore> {
        ObjectStore::create_confirmed(account, self, limits).map(FsLocalStore::new)
    }

    pub fn open(&self, account: &PrivateDirectory) -> Result<FsLocalStore> {
        ObjectStore::open(account, self).map(FsLocalStore::new)
    }

    pub fn set_fault(&self, fault: Option<KeyFault>) {
        let mut state = self.state();
        state.epoch += 1;
        state.fault = fault;
    }

    /// Count attempts, including refusals, not only successful operations.
    pub fn attempts(&self) -> (usize, usize) {
        let state = self.state();
        (state.provisions, state.unlocks)
    }

    fn lease(&self, identity: StoreIdentity) -> Result<SodiumProtection> {
        let epoch = self.state().epoch;
        let provider = self.clone();
        SodiumProtection::unlock(
            identity,
            |id, out| {
                let state = self.state();
                state.check(epoch)?;
                let item = state
                    .item
                    .as_ref()
                    .filter(|i| i.identity == id)
                    .ok_or(ProtectionError::MissingKey)?;
                item.key
                    .with_key_bytes(|key| out.as_bytes_mut().copy_from_slice(key));
                // Exercise real header authentication with a wrong item under
                // the correct selectors, not a scripted authentication result.
                if state.fault == Some(KeyFault::Replaced) {
                    out.as_bytes_mut()[0] ^= 1;
                }
                Ok(())
            },
            move || provider.state().check(epoch),
        )
    }

    /// Binary and hexadecimal canaries for the generation and four role
    /// keys. Never hand a key or a decryptor to the image scanner.
    pub fn fingerprints(&self) -> Result<Vec<Fingerprint>> {
        let (identity, mut marks) = {
            let state = self.state();
            state.check(state.epoch)?;
            let item = state.item.as_ref().ok_or(ProtectionError::MissingKey)?;
            (
                item.identity,
                item.key.with_key_bytes(Fingerprint::forms)?.to_vec(),
            )
        };
        self.lease(identity)?
            .with_keys(|keys| keys.fingerprints(&mut marks))?;
        Ok(marks)
    }

    /// Hand off only a disposable item over the harness's private socket pair.
    pub fn send(&self, pipe: &mut UnixStream) -> Result<()> {
        check_pipe(pipe)?;
        let state = self.state();
        state.check(state.epoch)?;
        let item = state.item.as_ref().ok_or(ProtectionError::MissingKey)?;
        pipe.write_all(&item.identity.store)
            .map_err(super::io_error)?;
        pipe.write_all(&item.identity.generation)
            .map_err(super::io_error)?;
        item.key
            .with_key_bytes(|key| pipe.write_all(key))
            .map_err(super::io_error)
    }

    pub fn receive(pipe: &mut UnixStream) -> Result<Self> {
        check_pipe(pipe)?;
        keys::disable_dumps()?;
        let mut identity = StoreIdentity {
            format_version: keys::VERSION,
            store: [0; 16],
            generation: [0; 16],
        };
        let mut key = GuardedKey::allocate_transient().map_err(|_| ProtectionError::Unavailable)?;
        pipe.read_exact(&mut identity.store)
            .map_err(super::io_error)?;
        pipe.read_exact(&mut identity.generation)
            .map_err(super::io_error)?;
        key.with_key_bytes_mut(|bytes| pipe.read_exact(bytes))
            .map_err(super::io_error)?;
        let provider = Self::default();
        provider.state().item = Some(Item { identity, key });
        Ok(provider)
    }
}

fn check_pipe(pipe: &UnixStream) -> Result<()> {
    if !pipe.local_addr().map_err(super::io_error)?.is_unnamed()
        || !pipe.peer_addr().map_err(super::io_error)?.is_unnamed()
    {
        return Err(ProtectionError::Denied.into());
    }
    Ok(())
}

impl StoreKeyProvider for DisposableProvider {
    fn verify_uninitialized(&self) -> Result<()> {
        let state = self.state();
        state.check(state.epoch)?;
        if state.item.is_some() {
            return Err(ProtectionError::IncompleteCreation.into());
        }
        Ok(())
    }

    fn provision(&self, previous: Option<StoreIdentity>) -> Result<Box<dyn StoreProtection>> {
        self.state().provisions += 1;
        if previous.is_some() {
            return Err(ProtectionError::Denied.into());
        }
        self.verify_uninitialized()?;
        let epoch = self.state().epoch;
        let provider = self.clone();
        Ok(Box::new(SodiumProtection::provision(
            None,
            |identity, secret| {
                let mut state = self.state();
                state.check(epoch)?;
                if state.item.is_some() {
                    return Err(ProtectionError::IncompleteCreation);
                }
                let mut key =
                    GuardedKey::allocate_transient().map_err(|_| ProtectionError::Unavailable)?;
                key.with_key_bytes_mut(|bytes| bytes.copy_from_slice(secret.as_bytes()));
                state.item = Some(Item { identity, key });
                Ok(())
            },
            move || provider.state().check(epoch),
        )?))
    }

    fn unlock(&self, identity: StoreIdentity) -> Result<Box<dyn StoreProtection>> {
        self.state().unlocks += 1;
        Ok(Box::new(self.lease(identity)?))
    }

    fn retire(&self, _: StoreIdentity) -> Result<()> {
        Err(ProtectionError::Denied.into())
    }
}

/// A cheap search bucket is only a prefilter; confirm every hit by digest.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Fingerprint {
    pub bucket: u16,
    length: usize,
    digest: [u8; 32],
}

impl Fingerprint {
    pub fn bucket(prefix: &[u8; 6]) -> u16 {
        let [a, b, c, d, e, f] = *prefix;
        let tag = u16::from_le_bytes([
            a ^ c.rotate_left(1) ^ e.rotate_left(2),
            b ^ d.rotate_left(1) ^ f.rotate_left(2),
        ]);
        // A random canary must not force hashing every byte of a zero page.
        if tag == 0 && *prefix != [0; 6] {
            1
        } else {
            tag
        }
    }

    pub fn of(bytes: &[u8]) -> Self {
        Self {
            bucket: Self::bucket(bytes.first_chunk().expect("short scanner canary")),
            length: bytes.len(),
            digest: Sha256::digest(bytes).into(),
        }
    }

    pub fn forms(bytes: &[u8; 32]) -> Result<[Self; 3]> {
        let mut text =
            GuardedKey::<64>::allocate_transient().map_err(|_| ProtectionError::Unavailable)?;
        Ok(text.with_key_bytes_mut(|out| {
            const HEX: &[u8] = b"0123456789abcdef";
            for (pair, byte) in out.as_chunks_mut::<2>().0.iter_mut().zip(bytes) {
                pair[0] = HEX[usize::from(byte >> 4)];
                pair[1] = HEX[usize::from(byte & 15)];
            }
            let lower = Self::of(out);
            out.make_ascii_uppercase();
            [Self::of(bytes), lower, Self::of(out)]
        }))
    }

    pub fn matches(&self, tail: &[u8]) -> bool {
        tail.get(..self.length)
            .is_some_and(|bytes| Sha256::digest(bytes)[..] == self.digest)
    }
}
