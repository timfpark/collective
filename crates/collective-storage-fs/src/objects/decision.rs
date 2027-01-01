//! A stable header names one exact authenticated inventory. Before COMMIT,
//! persist the *only* other permitted result. The pair is not a commit bit:
//! SQLite's WAL decides which member to keep, even on a second recovery.

use std::fs::File;
use std::io::{self, Write};
use std::os::unix::fs::FileExt;

use collective_storage::{
    CapacityBudget, CheckpointId, LocalStoreError, ProtectionError, RecordContext, RecordKey,
    RecordPurpose, StoreIdentity, StoreProtection, StoreRecord,
};
use rustix::fs::{RenameFlags, renameat, renameat_with};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::index::Value;
use super::{AccountLock, Custody, HEAD, SELECTORS, io_error, optional, sync, sync_dir, take};
use crate::keys::VERSION;
use crate::record::FRAME_OVERHEAD;
use crate::{PrivateDirectory, Result};

pub(super) const SWITCH: &str = "switch";
const CONTROL: &[u8] = b"transaction-1";
const STATE_LEN: usize = 8 + 8 + 32;
const STABLE_LEN: usize = SELECTORS + FRAME_OVERHEAD + CONTROL.len() + 8 + STATE_LEN;

#[derive(Clone, Copy, PartialEq, Eq)]
struct State {
    revision: u64,
    pages: u64,
    digest: [u8; 32],
}

impl State {
    fn new(revision: u64, root: &[u8], pages: u64) -> Self {
        Self {
            revision,
            pages,
            digest: Sha256::digest(root).into(),
        }
    }

    fn encode(self, bytes: &mut Vec<u8>) {
        bytes.extend(self.revision.to_be_bytes());
        bytes.extend(self.pages.to_be_bytes());
        bytes.extend(self.digest);
    }

    fn decode(bytes: &mut &[u8]) -> Result<Self> {
        let state = Self {
            revision: u64::from_be_bytes(take(bytes)?),
            pages: u64::from_be_bytes(take(bytes)?),
            digest: take(bytes)?,
        };
        if !(3..u64::from(u32::MAX)).contains(&state.pages) {
            return Err(LocalStoreError::OutcomeUnknown);
        }
        Ok(state)
    }
}

#[derive(Clone, Copy)]
pub(super) struct Decision {
    pub disk: CapacityBudget,
    base: State,
    next: Option<State>,
}

impl Decision {
    pub(super) fn initial(disk: CapacityBudget, revision: u64, root: &[u8], pages: u64) -> Self {
        Self {
            disk,
            base: State::new(revision, root, pages),
            next: None,
        }
    }

    pub(super) fn propose(self, revision: u64, root: &[u8], pages: u64) -> Result<Self> {
        if self.pending() || self.base.revision.checked_add(1) != Some(revision) {
            return Err(LocalStoreError::OutcomeUnknown);
        }
        Ok(Self {
            next: Some(State::new(revision, root, pages)),
            ..self
        })
    }

    pub(super) fn pending(self) -> bool {
        self.next.is_some()
    }

    pub(super) fn max_pages(self) -> u64 {
        self.next
            .map_or(self.base.pages, |n| n.pages.max(self.base.pages))
    }

    pub(super) fn base_pages(self) -> u64 {
        self.base.pages
    }

    pub(super) fn select(self, revision: u64, root: &[u8], pages: u64) -> Result<Self> {
        let selected = State::new(revision, root, pages);
        if selected != self.base && Some(selected) != self.next {
            return Err(LocalStoreError::OutcomeUnknown);
        }
        Ok(Self {
            base: selected,
            next: None,
            ..self
        })
    }

    fn decode(mut bytes: &[u8]) -> Result<Self> {
        let disk = CapacityBudget::new(u64::from_be_bytes(take(&mut bytes)?));
        let base = State::decode(&mut bytes)?;
        let next = if bytes.is_empty() {
            None
        } else {
            let next = State::decode(&mut bytes)?;
            if base.revision.checked_add(1) != Some(next.revision) || !bytes.is_empty() {
                return Err(LocalStoreError::OutcomeUnknown);
            }
            Some(next)
        };
        Ok(Self { disk, base, next })
    }
}

fn context(lease: &dyn StoreProtection) -> Result<RecordContext> {
    // One fixed control location per key generation. Both transaction
    // revisions are inside the authenticated body, not untrusted selectors.
    Ok(RecordContext {
        checkpoint: CheckpointId {
            identity: lease.identity(),
            revision: 0,
        },
        purpose: RecordPurpose::Control,
        token: lease.lookup_token(&RecordKey::Control(CONTROL.into()))?,
    })
}

fn read(file: &File) -> Result<Vec<u8>> {
    let len = file.metadata().map_err(io_error)?.len();
    if len != STABLE_LEN as u64 && len != (STABLE_LEN + STATE_LEN) as u64 {
        return Err(ProtectionError::CannotVerifyStore.into());
    }
    let mut bytes = vec![0; len as usize];
    file.read_exact_at(&mut bytes, 0).map_err(io_error)?;
    Ok(bytes)
}

pub(super) struct Head {
    file: File,
    bytes: Vec<u8>,
    pub decision: Decision,
}

impl Head {
    pub(super) fn open(
        dir: &PrivateDirectory,
        provider: &impl Custody,
    ) -> Result<(Self, Box<dyn StoreProtection>)> {
        let file = optional(dir, HEAD)?.ok_or(ProtectionError::IncompleteCreation)?;
        let bytes = read(&file)?;
        let mut fields = bytes.as_slice();
        let identity = StoreIdentity {
            format_version: u32::from_be_bytes(take(&mut fields)?),
            store: take(&mut fields)?,
            generation: take(&mut fields)?,
        };
        if identity.format_version != VERSION {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        let lease = provider.unlock(identity)?;
        let record = lease
            .open(context(lease.as_ref())?, fields)
            .map_err(|error| {
                if error.is_corrupt_local_data() {
                    ProtectionError::CannotVerifyStore.into()
                } else {
                    error
                }
            })?;
        let value = Value(record.value);
        if lease.identity() != identity || record.key != RecordKey::Control(CONTROL.into()) {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        let decision = Decision::decode(&value.0)?;
        let head = Self {
            file,
            bytes,
            decision,
        };
        head.check(dir)?;
        Ok((head, lease))
    }

    pub(super) fn check(&self, dir: &PrivateDirectory) -> Result<()> {
        dir.recheck_file(HEAD, &self.file).map_err(io_error)?;
        if read(&self.file)? != self.bytes {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        Ok(())
    }

    pub(super) fn barrier(&self, dir: &PrivateDirectory) -> Result<()> {
        self.check(dir)?;
        sync(&self.file)?;
        sync_dir(dir)
    }

    pub(super) fn install(
        dir: &PrivateDirectory,
        lease: &dyn StoreProtection,
        owner: &AccountLock,
        previous: Option<&Self>,
        decision: Decision,
    ) -> Result<Self> {
        let mut plain = Zeroizing::new(Vec::with_capacity(8 + 2 * STATE_LEN));
        plain.extend(decision.disk.budget_bytes().to_be_bytes());
        decision.base.encode(&mut plain);
        if let Some(next) = decision.next {
            next.encode(&mut plain);
        }
        let value = Value(plain.as_slice().into());
        let sealed = lease.seal(
            context(lease)?,
            &StoreRecord {
                key: RecordKey::Control(CONTROL.into()),
                value: value.0.clone(),
            },
        )?;
        let id = lease.identity();
        let mut bytes = Vec::with_capacity(SELECTORS + sealed.len());
        bytes.extend(id.format_version.to_be_bytes());
        bytes.extend(id.store);
        bytes.extend(id.generation);
        bytes.extend_from_slice(&sealed);
        #[cfg(feature = "parity-harness")]
        super::cuts::sealed(&sealed);

        let mut file = dir.create_file(SWITCH).map_err(io_error)?;
        cut!(BeforeMarkerWrite);
        file.write_all(&bytes).map_err(io_error)?;
        cut!(AfterMarkerWrite);
        sync(&file)?;
        cut!(AfterMarkerSync);
        sync_dir(dir)?;
        lease.recheck()?;
        if let Some(previous) = previous {
            previous.check(dir)?;
        } else if optional(dir, HEAD)?.is_some() {
            return Err(ProtectionError::IncompleteCreation.into());
        }
        let parent = dir.reopen().map_err(io_error)?;
        dir.recheck_file(SWITCH, &file).map_err(io_error)?;
        if read(&file)? != bytes {
            return Err(LocalStoreError::OutcomeUnknown);
        }
        cut!(BeforeRename);
        owner.check()?;
        // Always within the same directory: one barrier covers both names.
        if previous.is_some() {
            renameat(&parent, SWITCH, &parent, HEAD)
        } else {
            renameat_with(&parent, SWITCH, &parent, HEAD, RenameFlags::NOREPLACE)
        }
        .map_err(io::Error::from)
        .map_err(io_error)?;
        cut!(AfterRename);
        sync(&parent)?;
        cut!(AfterRenameSync);
        let head = Self {
            file,
            bytes,
            decision,
        };
        head.check(dir)?;
        Ok(head)
    }
}
