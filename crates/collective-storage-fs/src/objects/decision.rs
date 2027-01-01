//! A stable header names one generation and its authenticated inventory. Before COMMIT,
//! persist the *only* other permitted result. The pair is not a commit bit:
//! SQLite's WAL decides which revision to keep within the selected generation.
//! Only the durable header rename can select a different generation.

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
use super::{
    AccountLock, Custody, HEAD, PendingRotation, SELECTORS, database, io_error, optional, sync,
    sync_dir, take,
};
use crate::keys::VERSION;
use crate::record::FRAME_OVERHEAD;
use crate::{PrivateDirectory, Result};

pub(super) const SWITCH: &str = "switch";
const CONTROL: &[u8] = b"transaction-1";
const CONTROL_V2: &[u8] = b"transaction-2";
const V2: u32 = 2;
const LAYOUT_LEN: usize = 1 + 16;
const STATE_LEN: usize = 8 + 8 + 32;
const STABLE_LEN: usize = SELECTORS + FRAME_OVERHEAD + CONTROL.len() + 8 + STATE_LEN;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Generation {
    pub id: StoreIdentity,
    pub legacy: bool,
}

impl Generation {
    pub fn name(self) -> String {
        if self.legacy {
            database::DATA.to_owned()
        } else {
            format!("{:032x}", u128::from_be_bytes(self.id.generation))
        }
    }
}

// The store and record format are shared. Only the generation selector
// changes. A v1 image stays at `data` until the first successful switch.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Layout {
    pub active: Generation,
    pub spare: Option<(PendingRotation, Generation)>,
}

impl Layout {
    fn version(self) -> u32 {
        if self.active.legacy && self.spare.is_none() {
            VERSION
        } else {
            V2
        }
    }

    fn encode(self, plain: &mut Vec<u8>) {
        use PendingRotation::*;
        let (tag, generation) = match self.spare {
            None if self.active.legacy => return,
            None => (0, [0; 16]),
            Some((OriginalSelected, next)) => {
                (1 + u8::from(self.active.legacy), next.id.generation)
            }
            Some((ReplacementSelected, old)) => (3 + u8::from(old.legacy), old.id.generation),
        };
        plain.push(tag);
        plain.extend(generation);
    }

    fn decode(version: u32, id: StoreIdentity, plain: &mut &[u8]) -> Result<Self> {
        let mut active = Generation {
            id,
            legacy: version == VERSION,
        };
        let spare = if version == V2 {
            let [tag] = take(plain)?;
            let generation = take(plain)?;
            let other = Generation {
                id: StoreIdentity { generation, ..id },
                legacy: tag == 4,
            };
            match tag {
                0 if generation == [0; 16] => None,
                1 | 2 if id != other.id => {
                    active.legacy = tag == 2;
                    Some((PendingRotation::OriginalSelected, other))
                }
                3 | 4 if id != other.id => Some((PendingRotation::ReplacementSelected, other)),
                _ => return Err(ProtectionError::CannotVerifyStore.into()),
            }
        } else {
            None
        };
        Ok(Self { active, spare })
    }
}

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
    pub(super) fn stable(disk: CapacityBudget, revision: u64, root: &[u8], pages: u64) -> Self {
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

pub(super) fn context(lease: &dyn StoreProtection, control: &[u8]) -> Result<RecordContext> {
    // One fixed control location per key generation. Both transaction
    // revisions are inside the authenticated body, not untrusted selectors.
    Ok(RecordContext {
        checkpoint: CheckpointId {
            identity: lease.identity(),
            revision: 0,
        },
        purpose: RecordPurpose::Control,
        token: lease.lookup_token(&RecordKey::Control(control.into()))?,
    })
}

fn read(file: &File) -> Result<Vec<u8>> {
    let len = file.metadata().map_err(io_error)?.len();
    if ![STABLE_LEN, STABLE_LEN + LAYOUT_LEN]
        .iter()
        .any(|&base| len == base as u64 || len == (base + STATE_LEN) as u64)
    {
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
    pub layout: Layout,
}

impl Head {
    pub(super) fn open(
        dir: &PrivateDirectory,
        provider: &impl Custody,
    ) -> Result<(Self, Box<dyn StoreProtection>)> {
        let file = optional(dir, HEAD)?.ok_or(ProtectionError::IncompleteCreation)?;
        let bytes = read(&file)?;
        let mut fields = bytes.as_slice();
        // Header v2 changes selection, not the provider or record format.
        let version = u32::from_be_bytes(take(&mut fields)?);
        let control = match version {
            VERSION => CONTROL,
            V2 => CONTROL_V2,
            _ => return Err(ProtectionError::CannotVerifyStore.into()),
        };
        let identity = StoreIdentity {
            format_version: VERSION,
            store: take(&mut fields)?,
            generation: take(&mut fields)?,
        };
        let lease = provider.unlock(identity)?;
        let record = lease
            .open(context(lease.as_ref(), control)?, fields)
            .map_err(|error| {
                if error.is_corrupt_local_data() {
                    ProtectionError::CannotVerifyStore.into()
                } else {
                    error
                }
            })?;
        let value = Value(record.value);
        if lease.identity() != identity || record.key != RecordKey::Control(control.into()) {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        let mut plain = value.0.as_ref();
        let layout = Layout::decode(version, identity, &mut plain)?;
        let decision = Decision::decode(plain)?;
        let head = Self {
            file,
            bytes,
            decision,
            layout,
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
        let layout = previous.map_or(
            Layout {
                active: Generation {
                    id: lease.identity(),
                    legacy: true,
                },
                spare: None,
            },
            |head| head.layout,
        );
        Self::write(dir, lease, owner, previous, decision, layout)
    }

    pub(super) fn transition(
        &self,
        dir: &PrivateDirectory,
        lease: &dyn StoreProtection,
        owner: &AccountLock,
        decision: Decision,
        layout: Layout,
    ) -> Result<Self> {
        if self.decision.pending() || decision.pending() {
            return Err(LocalStoreError::OutcomeUnknown);
        }
        Self::write(dir, lease, owner, Some(self), decision, layout)
            .map_err(|_| LocalStoreError::OutcomeUnknown)
    }

    fn write(
        dir: &PrivateDirectory,
        lease: &dyn StoreProtection,
        owner: &AccountLock,
        previous: Option<&Self>,
        decision: Decision,
        layout: Layout,
    ) -> Result<Self> {
        let id = lease.identity();
        if id != layout.active.id {
            return Err(ProtectionError::CannotVerifyStore.into());
        }
        let version = layout.version();
        let control = if version == VERSION {
            CONTROL
        } else {
            CONTROL_V2
        };
        let mut plain = Zeroizing::new(Vec::with_capacity(LAYOUT_LEN + 8 + 2 * STATE_LEN));
        layout.encode(&mut plain);
        plain.extend(decision.disk.budget_bytes().to_be_bytes());
        decision.base.encode(&mut plain);
        if let Some(next) = decision.next {
            next.encode(&mut plain);
        }
        let value = Value(plain.as_slice().into());
        let sealed = lease.seal(
            context(lease, control)?,
            &StoreRecord {
                key: RecordKey::Control(control.into()),
                value: value.0.clone(),
            },
        )?;
        let mut bytes = Vec::with_capacity(SELECTORS + sealed.len());
        bytes.extend(version.to_be_bytes());
        bytes.extend(id.store);
        bytes.extend(id.generation);
        bytes.extend_from_slice(&sealed);
        #[cfg(feature = "parity-harness")]
        super::cuts::sealed(&sealed);

        let file = Self::replace(dir, lease, owner, previous, &bytes)?;
        let head = Self {
            file,
            bytes,
            decision,
            layout,
        };
        head.check(dir)?;
        Ok(head)
    }

    pub(super) fn replace(
        dir: &PrivateDirectory,
        lease: &dyn StoreProtection,
        owner: &AccountLock,
        previous: Option<&Self>,
        bytes: &[u8],
    ) -> Result<File> {
        let mut file = dir.create_file(SWITCH).map_err(io_error)?;
        cut!(BeforeMarkerWrite);
        file.write_all(bytes).map_err(io_error)?;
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
        let mut written = vec![0; bytes.len()];
        file.read_exact_at(&mut written, 0).map_err(io_error)?;
        if file.metadata().map_err(io_error)?.len() != bytes.len() as u64 || written != bytes {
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
        dir.recheck_file(HEAD, &file).map_err(io_error)?;
        Ok(file)
    }
}
