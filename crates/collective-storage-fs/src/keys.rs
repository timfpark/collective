//! The provider lends a generation key only during construction. Keep only
//! the four derived keys between calls, in a locked, non-inherited mapping.

use std::fmt;
use std::sync::Mutex;

use alkali::hash::kdf;
use alkali::mem::FullAccess;
use alkali::symmetric::{aead::xchacha20poly1305_ietf as aead, auth::hmacsha256 as hmac};
use collective_storage::{
    LocalStoreError, LookupToken, ProtectionError, RecordPurpose, StoreIdentity,
};
use guarded_memory::{Guarded, GuardedKey};
use rustix::process::{Resource, Rlimit, setrlimit};
use subtle::ConstantTimeEq;
use zeroize::{Zeroize, Zeroizing};

use crate::Result;

pub(crate) const VERSION: u32 = 1;
pub(crate) const OVERHEAD: usize = aead::NONCE_LENGTH + aead::MAC_LENGTH;

pub(crate) fn disable_dumps() -> Result<(), ProtectionError> {
    setrlimit(
        Resource::Core,
        Rlimit {
            current: Some(0),
            maximum: Some(0),
        },
    )
    .map_err(|_| ProtectionError::Unavailable)?;
    // A piped Linux core handler can bypass RLIMIT_CORE.
    #[cfg(target_os = "linux")]
    rustix::process::set_dumpable_behavior(rustix::process::DumpableBehavior::NotDumpable)
        .map_err(|_| ProtectionError::Unavailable)?;
    Ok(())
}

pub(crate) fn random(bytes: &mut [u8]) -> Result<(), ProtectionError> {
    getrandom::fill(bytes).map_err(|_| ProtectionError::EntropyUnavailable)
}

// Sodium's secure allocator *attempts* mlock. Check it before writing any
// key bytes and wipe before the lock guard (then the allocation) drops.
pub(crate) struct Locked<K: AsMut<[u8; 32]>> {
    _lock: region::LockGuard,
    pub(crate) key: K,
}

impl<K: AsMut<[u8; 32]>> Locked<K> {
    pub(crate) fn empty(key: Result<K, alkali::AlkaliError>) -> Result<Self> {
        let mut key = key.map_err(|_| ProtectionError::Unavailable)?;
        let bytes = key.as_mut();
        let lock =
            region::lock(bytes.as_ptr(), bytes.len()).map_err(|_| ProtectionError::Unavailable)?;
        Ok(Self { _lock: lock, key })
    }
}

impl<K: AsMut<[u8; 32]>> Drop for Locked<K> {
    fn drop(&mut self) {
        self.key.as_mut().zeroize();
    }
}

/// Short-lived, provider-only storage key. Never send this through the
/// storage contract. The provider must also wipe any copies it owns.
pub struct GenerationKey<'a>(&'a mut [u8; 32]);

impl GenerationKey<'_> {
    /// Borrow for creating a new, non-replacing provider item.
    pub fn as_bytes(&self) -> &[u8; 32] {
        self.0
    }

    /// Fill directly from the one matching, persisted provider item.
    pub fn as_bytes_mut(&mut self) -> &mut [u8; 32] {
        self.0
    }
}

impl fmt::Debug for GenerationKey<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GenerationKey(<redacted>)")
    }
}

impl fmt::Display for GenerationKey<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

/// An exclusive owner's capability for one generation. The access check
/// must cover the original lease, including intervening lock/unlock events.
/// It runs synchronously under the capability lock and must not reenter it.
///
/// Establish credentials first. Opening permanently disables core dumps for
/// the process. Do not fork without immediate exec or run pre-exec callbacks
/// while provisioning or using keys, including on another thread.
pub struct SodiumProtection {
    pub(crate) identity: StoreIdentity,
    owner: u32,
    keys: Mutex<Option<Keys>>,
}

type Material = Guarded<[[u8; 32]; 4]>;
type AccessCheck = dyn Fn(&Material) -> Result<()> + Send + Sync;

impl fmt::Debug for SodiumProtection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SodiumProtection(<redacted>)")
    }
}

impl SodiumProtection {
    /// Only after explicit confirmation and checking for prior state. Preserve
    /// the store selector on rotation, never the generation selector or key.
    /// `save` must create, not replace. Reopen the persisted pair separately
    /// before selecting it; success here does not prove persistence.
    pub fn provision(
        previous: Option<StoreIdentity>,
        save: impl FnOnce(StoreIdentity, &GenerationKey<'_>) -> Result<(), ProtectionError>,
        access: impl Fn() -> Result<(), ProtectionError> + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::provision_at(Self::fresh_identity(previous)?, save, access)
    }

    // A rotating owner must durably record the selector *before* the
    // provider can create an item, including on a lost creation reply.
    pub(crate) fn fresh_identity(previous: Option<StoreIdentity>) -> Result<StoreIdentity> {
        let mut identity = StoreIdentity {
            format_version: VERSION,
            store: [0; 16],
            generation: [0; 16],
        };
        if let Some(old) = previous {
            if old.format_version != VERSION {
                return Err(ProtectionError::CannotVerifyStore.into());
            }
            identity.store = old.store;
        } else {
            random(&mut identity.store)?;
        }
        random(&mut identity.generation)?;
        if previous == Some(identity) {
            return Err(ProtectionError::EntropyUnavailable.into());
        }
        Ok(identity)
    }

    pub(crate) fn provision_at(
        identity: StoreIdentity,
        save: impl FnOnce(StoreIdentity, &GenerationKey<'_>) -> Result<(), ProtectionError>,
        access: impl Fn() -> Result<(), ProtectionError> + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::unlock(
            identity,
            |id, key| {
                random(key.as_bytes_mut())?;
                if bool::from(key.as_bytes().ct_eq(&[0; 32])) {
                    return Err(ProtectionError::EntropyUnavailable);
                }
                save(id, key)
            },
            access,
        )
    }

    /// `load` must fill all 32 bytes or fail. No creation, fallback or key
    /// search. Authenticate the selected checkpoint before trusting any data.
    pub fn unlock(
        identity: StoreIdentity,
        load: impl FnOnce(StoreIdentity, &mut GenerationKey<'_>) -> Result<(), ProtectionError>,
        access: impl Fn() -> Result<(), ProtectionError> + Send + Sync + 'static,
    ) -> Result<Self> {
        if identity.format_version != VERSION {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        disable_dumps()?;
        access()?;
        let material = Keys::load(identity, load)?;
        access()?;
        Ok(Self {
            identity,
            owner: std::process::id(),
            keys: Mutex::new(Some(Keys {
                material,
                access: Box::new(move |_| access().map_err(Into::into)),
            })),
        })
    }

    // Bind a live item to this lease without caching the master or a separate
    // verifier. The first comparison also checks the persisted result of add.
    #[cfg(any(target_os = "macos", test))]
    pub(crate) fn require_reopen(
        mut self,
        load: impl Fn(StoreIdentity, &mut GenerationKey<'_>) -> Result<(), ProtectionError>
        + Send
        + Sync
        + 'static,
    ) -> Result<Self> {
        let identity = self.identity;
        let slot = self.keys.get_mut().map_err(|_| ProtectionError::Locked)?;
        let Keys { material, access } = slot.take().ok_or(ProtectionError::Locked)?;
        let check = move |keys: &Material| {
            access(keys)?;
            let fresh = Keys::load(identity, &load)?;
            let same = keys.with(|resident| {
                fresh.with(|current| resident.as_flattened().ct_eq(current.as_flattened()))
            });
            if !bool::from(same) {
                return Err(ProtectionError::CannotVerifyStore.into());
            }
            Ok(())
        };
        check(&material)?;
        *slot = Some(Keys {
            material,
            access: Box::new(check),
        });
        Ok(self)
    }

    // Verify once that `load` reopens the exact resident derived keys without
    // caching the master key, then bind `access` as the recurring lease check.
    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn verify_reopen_and_bind(
        mut self,
        load: impl FnOnce(StoreIdentity, &mut GenerationKey<'_>) -> Result<(), ProtectionError>,
        access: impl Fn() -> Result<(), ProtectionError> + Send + Sync + 'static,
    ) -> Result<Self> {
        let identity = self.identity;
        let slot = self.keys.get_mut().map_err(|_| ProtectionError::Locked)?;
        let Keys { material, .. } = slot.take().ok_or(ProtectionError::Locked)?;
        access()?;
        let fresh = Keys::load(identity, load)?;
        let same = material.with(|resident| {
            fresh.with(|current| resident.as_flattened().ct_eq(current.as_flattened()))
        });
        if !bool::from(same) {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        access()?;
        *slot = Some(Keys {
            material,
            access: Box::new(move |_| access().map_err(Into::into)),
        });
        Ok(self)
    }

    /// Wait for an in-flight operation and erase the lease permanently.
    pub fn close(&self) {
        let mut slot = self
            .keys
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *slot = None;
    }

    pub(crate) fn with_keys<T>(&self, use_keys: impl FnOnce(&Keys) -> Result<T>) -> Result<T> {
        if self.owner != std::process::id() {
            return Err(ProtectionError::Locked.into());
        }
        let mut slot = self.keys.lock().map_err(|_| ProtectionError::Locked)?;
        // On any error or unwind, drop both keys and provider authorization.
        let keys = slot.take().ok_or(ProtectionError::Locked)?;
        keys.check_access()?;
        let result = use_keys(&keys)?;
        keys.check_access()?;
        *slot = Some(keys);
        Ok(result)
    }
}

pub(crate) struct Keys {
    material: Material,
    access: Box<AccessCheck>,
}

impl Keys {
    #[cfg(feature = "parity-harness")]
    pub(crate) fn fingerprints(
        &self,
        out: &mut Vec<crate::parity_harness::Fingerprint>,
    ) -> Result<()> {
        self.material.with(|keys| {
            for key in keys {
                out.extend(crate::parity_harness::Fingerprint::forms(key)?);
            }
            Ok(())
        })
    }

    pub(crate) fn check_access(&self) -> Result<()> {
        (self.access)(&self.material)
    }

    fn load(
        identity: StoreIdentity,
        load: impl FnOnce(StoreIdentity, &mut GenerationKey<'_>) -> Result<(), ProtectionError>,
    ) -> Result<Material> {
        let mut master =
            GuardedKey::allocate_transient().map_err(|_| ProtectionError::Unavailable)?;
        master.with_key_bytes_mut(|bytes| load(identity, &mut GenerationKey(bytes)))?;
        Self::derive(master)
    }

    fn derive(master: GuardedKey<32>) -> Result<Material> {
        let mut source = Locked::empty(kdf::Key::new_empty())?;
        master.with_key_bytes(|bytes| source.key.copy_from_slice(bytes));
        drop(master);
        if bool::from(source.key.as_ref().ct_eq(&[0; 32])) {
            return Err(ProtectionError::MissingKey.into());
        }
        let mut keys = Material::allocate().map_err(|_| ProtectionError::Unavailable)?;
        keys.with_mut(|[object, metadata, control, lookup]| {
            for (context, output) in [
                (b"ClObj001", object),
                (b"ClMet001", metadata),
                (b"ClCtr001", control),
                (b"ClLkp001", lookup),
            ] {
                kdf::derive_subkey(&source.key, context, 1, output)?;
            }
            Ok::<_, alkali::AlkaliError>(())
        })
        .map_err(|_| ProtectionError::Unavailable)?;
        Ok(keys)
    }

    pub(crate) fn token(&self, name: &[u8]) -> Result<LookupToken> {
        let mut key = Locked::empty(hmac::Key::new_empty())?;
        self.material
            .with(|[_, _, _, lookup]| key.key.copy_from_slice(lookup));
        let tag = hmac::authenticate(name, &key.key).map_err(|_| ProtectionError::Unavailable)?;
        Ok(LookupToken(tag.0))
    }

    fn cipher(&self, purpose: RecordPurpose) -> Result<Locked<aead::Key<FullAccess>>> {
        let mut key = Locked::empty(aead::Key::new_empty())?;
        self.material.with(|[object, metadata, control, _]| {
            key.key.copy_from_slice(match purpose {
                RecordPurpose::Object => object,
                RecordPurpose::Metadata | RecordPurpose::Pin => metadata,
                RecordPurpose::Control => control,
            });
        });
        Ok(key)
    }

    pub(crate) fn encrypt(
        &self,
        purpose: RecordPurpose,
        ad: &[u8],
        plain: &[u8],
        sealed: &mut [u8],
    ) -> Result<()> {
        let mut nonce = [0; aead::NONCE_LENGTH];
        random(&mut nonce)?;
        let (prefix, body) = sealed.split_at_mut(nonce.len());
        prefix.copy_from_slice(&nonce);
        aead::encrypt(
            plain,
            Some(ad),
            &self.cipher(purpose)?.key,
            Some(&nonce),
            body,
        )
        .map_err(|_| ProtectionError::Unavailable)?;
        Ok(())
    }

    pub(crate) fn decrypt(
        &self,
        purpose: RecordPurpose,
        ad: &[u8],
        sealed: &[u8],
    ) -> Result<Zeroizing<Vec<u8>>> {
        let len = sealed.len().checked_sub(OVERHEAD).ok_or_else(corrupt)?;
        let (nonce, body) = sealed
            .split_first_chunk::<{ aead::NONCE_LENGTH }>()
            .ok_or_else(corrupt)?;
        let mut plain = Zeroizing::new(vec![0; len]);
        aead::decrypt(
            body,
            Some(ad),
            &self.cipher(purpose)?.key,
            nonce,
            &mut plain,
        )
        .map_err(|_| corrupt())?;
        Ok(plain)
    }
}

pub(crate) fn corrupt() -> LocalStoreError {
    LocalStoreError::CorruptLocalData("record authentication failed".into())
}
