//! Local v1 records. The protected store authenticates the namespace, key
//! and value together. Decode the same layout for recovery and blind GC.

use std::ffi::OsStr;
use std::fmt;
use std::io;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use collective_runtime::CryptoRng;
use collective_storage::{PendingLocalCommitTip, decode_pending_local_commit_tip};
use zeroize::Zeroize;

use super::{
    Cid, Directory, EDITIONS, Edition, Error, FOLDERS, FormatPolicy, GcRetention,
    LOCAL_COMMITS_NAMESPACE, LocalStoreError, MAX_EXCLUSIONS, MetadataNamespace, MetadataPut,
    Receipt,
};
use crate::{Identity, inaccessible, validate_exclusions};

const VERSION: u8 = 1;
// A reserved first byte keeps these keys disjoint from the host's CID keys.
const PREFIX: &[u8] = b"\0folder:";
const KEY_BYTES: usize = PREFIX.len() + 16;

pub(super) fn corrupt() -> LocalStoreError {
    LocalStoreError::CorruptLocalData("invalid retained working-folder history".into())
}

/// Stable local name, unrelated to the path, data root or a network identity.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct FolderKey([u8; KEY_BYTES]);

impl fmt::Debug for FolderKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FolderKey(<redacted>)")
    }
}

impl FolderKey {
    pub(super) fn new(rng: &mut dyn CryptoRng) -> Self {
        let mut bytes = [0; KEY_BYTES];
        bytes[..PREFIX.len()].copy_from_slice(PREFIX);
        rng.fill_bytes(&mut bytes[PREFIX.len()..]);
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub(super) fn reserved(key: &[u8]) -> bool {
        key.starts_with(PREFIX)
    }

    pub(super) fn decode(key: &[u8]) -> Result<Self, LocalStoreError> {
        if !Self::reserved(key) {
            return Err(corrupt());
        }
        Ok(Self(key.try_into().map_err(|_| corrupt())?))
    }
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Scope {
    pub path: PathBuf,
    id: Identity,
    created: u128,
    pub exclusions: Vec<String>,
}

impl Drop for Scope {
    fn drop(&mut self) {
        std::mem::take(&mut self.path)
            .into_os_string()
            .into_vec()
            .zeroize();
        self.exclusions.zeroize();
    }
}

impl Scope {
    // Unlike a live descriptor, device and inode alone cannot rule out
    // reuse after exit. Don't substitute a mutable directory mtime.
    fn created(root: &Directory) -> Result<u128, Error> {
        let created = root.file.metadata().and_then(|meta| meta.created());
        #[cfg(test)]
        let created = super::tests::observed_creation(created);
        let created = created.map_err(inaccessible(&root.path))?;
        created
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .map_err(|e| inaccessible(&root.path)(io::Error::other(e)))
    }

    pub fn reopen(&self) -> Result<Directory, Error> {
        let root = Directory::open(&self.path)?;
        let id = root.id;
        #[cfg(test)]
        let id = super::tests::observed_identity(id);
        if id != self.id || Self::created(&root)? != self.created {
            return Err(Error::Changed(self.path.clone()));
        }
        Ok(root)
    }
}

/// One authenticated `working.folders` row for recovery diagnostics.
/// Decoding never opens the saved path. Even a matching location does
/// not replace the full catalog, overlap and history checks.
#[derive(Clone, PartialEq, Eq)]
pub struct BindingRecord {
    pub(super) key: FolderKey,
    pub(super) scope: Scope,
    pub(super) revision: u64,
    pub(super) base: Option<Edition>,
}

impl BindingRecord {
    pub fn path(&self) -> &Path {
        &self.scope.path
    }

    pub fn saved_base(&self) -> Option<&Edition> {
        self.base.as_ref()
    }

    pub fn check_location(&self) -> Result<(), Error> {
        self.scope.reopen().map(drop)
    }

    pub(super) fn new(
        key: FolderKey,
        root: &Directory,
        exclusions: &[&str],
    ) -> Result<Self, Error> {
        Ok(Self {
            key,
            scope: Scope {
                path: root.path.clone(),
                id: root.id,
                created: Scope::created(root)?,
                exclusions: exclusions.iter().map(|s| (*s).to_owned()).collect(),
            },
            revision: 1,
            base: None,
        })
    }

    pub(super) fn put(&self) -> MetadataPut {
        let mut value = vec![VERSION];
        value.extend(self.revision.to_be_bytes());
        put_field(&mut value, self.scope.path.as_os_str().as_bytes());
        value.extend(self.scope.id.0.to_be_bytes());
        value.extend(self.scope.id.1.to_be_bytes());
        value.extend(self.scope.created.to_be_bytes());
        value.extend((self.scope.exclusions.len() as u64).to_be_bytes());
        for name in &self.scope.exclusions {
            put_field(&mut value, name.as_bytes());
        }
        put_base(&mut value, self.base.as_ref());
        MetadataPut {
            namespace: FOLDERS,
            key: self.key.as_bytes().to_vec(),
            value: value.into(),
        }
    }

    pub fn decode(key: &[u8], value: &[u8]) -> Result<Self, LocalStoreError> {
        let key = FolderKey::decode(key)?;
        let mut input = Input::new(value)?;
        let revision = input.number()?;
        let path = Path::new(OsStr::from_bytes(input.field()?));
        let id = (input.number()?, input.number()?);
        let created = u128::from_be_bytes(input.take()?);
        let count = input.number()?;
        if !Directory::valid_location(path) || count > MAX_EXCLUSIONS as u64 {
            return Err(corrupt());
        }
        let mut exclusions = Vec::new();
        for _ in 0..count {
            exclusions.push(str::from_utf8(input.field()?).map_err(|_| corrupt())?);
        }
        validate_exclusions(&exclusions).map_err(|_| corrupt())?;
        let base = input.base(revision)?;
        input.end()?;
        Ok(Self {
            key,
            scope: Scope {
                path: path.to_owned(),
                id,
                created,
                exclusions: exclusions.into_iter().map(str::to_owned).collect(),
            },
            revision,
            base,
        })
    }
}

impl Receipt {
    pub(super) fn put(&self, folder: FolderKey) -> MetadataPut {
        let mut key = folder.as_bytes().to_vec();
        key.extend(self.edition.number.to_be_bytes());
        let mut value = vec![VERSION];
        value.extend(self.operation);
        value.extend(self.expected_revision.to_be_bytes());
        put_base(&mut value, self.previous.as_ref());
        value.extend(self.edition.commit.as_canonical_bytes());
        MetadataPut {
            namespace: EDITIONS,
            key,
            value: value.into(),
        }
    }

    pub(super) fn decode(key: &[u8], value: &[u8]) -> Result<(FolderKey, Self), LocalStoreError> {
        let (folder, label) = key.split_last_chunk().ok_or_else(corrupt)?;
        let folder = FolderKey::decode(folder)?;
        let number = u64::from_be_bytes(*label);
        let mut input = Input::new(value)?;
        let operation = input.take()?;
        let expected_revision = input.number()?;
        let previous = input.base(expected_revision)?;
        let commit = input.cid()?;
        input.end()?;
        if number == 0
            || previous
                .as_ref()
                .is_some_and(|p| p.number >= number || p.commit == commit)
        {
            return Err(corrupt());
        }
        Ok((
            folder,
            Self {
                operation,
                expected_revision,
                previous,
                edition: Edition { number, commit },
            },
        ))
    }
}

fn put_field(value: &mut Vec<u8>, bytes: &[u8]) {
    value.extend((bytes.len() as u64).to_be_bytes());
    value.extend(bytes);
}

fn put_base(value: &mut Vec<u8>, base: Option<&Edition>) {
    value.extend(base.map_or(0, |b| b.number).to_be_bytes());
    if let Some(base) = base {
        value.extend(base.commit.as_canonical_bytes());
    }
}

struct Input<'a>(&'a [u8]);

impl<'a> Input<'a> {
    fn new(bytes: &'a [u8]) -> Result<Self, LocalStoreError> {
        let rest = bytes.strip_prefix(&[VERSION]).ok_or_else(corrupt)?;
        Ok(Self(rest))
    }

    fn take<const N: usize>(&mut self) -> Result<[u8; N], LocalStoreError> {
        let (field, rest) = self.0.split_first_chunk().ok_or_else(corrupt)?;
        self.0 = rest;
        Ok(*field)
    }

    fn number(&mut self) -> Result<u64, LocalStoreError> {
        Ok(u64::from_be_bytes(self.take()?))
    }

    fn field(&mut self) -> Result<&'a [u8], LocalStoreError> {
        let len = usize::try_from(self.number()?).map_err(|_| corrupt())?;
        let (field, rest) = self.0.split_at_checked(len).ok_or_else(corrupt)?;
        self.0 = rest;
        Ok(field)
    }

    fn cid(&mut self) -> Result<Cid, LocalStoreError> {
        let (cid, rest) = Cid::decode_public_prefix(self.0).map_err(|_| corrupt())?;
        cid.check_verifiable(FormatPolicy::DurableOnly)
            .map_err(|_| corrupt())?;
        self.0 = rest;
        Ok(cid)
    }

    fn base(&mut self, revision: u64) -> Result<Option<Edition>, LocalStoreError> {
        let number = self.number()?;
        match (revision, number) {
            (1, 0) => Ok(None),
            (0 | 1, _) | (_, 0) => Err(corrupt()),
            _ => Ok(Some(Edition {
                number,
                commit: self.cid()?,
            })),
        }
    }

    fn end(self) -> Result<(), LocalStoreError> {
        if !self.0.is_empty() {
            return Err(corrupt());
        }
        Ok(())
    }
}

pub(super) fn decode_tip(
    key: &[u8],
    value: &[u8],
) -> Result<PendingLocalCommitTip, LocalStoreError> {
    let tip = decode_pending_local_commit_tip(value)?;
    if FolderKey::reserved(key) {
        FolderKey::decode(key)?;
        if tip.envelope_cid.is_some() {
            return Err(corrupt());
        }
    }
    for cid in std::iter::once(&tip.commit_cid).chain(&tip.envelope_cid) {
        cid.check_verifiable(FormatPolicy::DurableOnly)
            .map_err(|_| corrupt())?;
    }
    Ok(tip)
}

/// Project one authenticated catalog or pending-tip record to graph roots
/// without opening a file or calling back into the store. Dispatch unrelated
/// namespaces to their owners; never treat unknown metadata as non-retaining.
pub fn metadata_retention(
    namespace: &MetadataNamespace,
    key: &[u8],
    value: &[u8],
) -> Result<Vec<GcRetention>, LocalStoreError> {
    if namespace == &FOLDERS {
        let binding = BindingRecord::decode(key, value)?;
        return Ok(binding
            .base
            .into_iter()
            .map(|b| GcRetention::Root(b.commit))
            .collect());
    }
    if namespace == &EDITIONS {
        let (_, receipt) = Receipt::decode(key, value)?;
        return Ok(vec![GcRetention::Root(receipt.edition.commit)]);
    }
    if namespace == &LOCAL_COMMITS_NAMESPACE {
        let tip = decode_tip(key, value)?;
        return Ok(std::iter::once(tip.commit_cid)
            .chain(tip.envelope_cid)
            .map(GcRetention::Root)
            .collect());
    }
    Err(LocalStoreError::Io("unclassified account metadata".into()))
}
