//! Only closed categories and space counts cross control. In particular,
//! never format a database, provider or deserialization error for a client.

use std::io::{self, Write};

use collective_storage::{LocalStoreError, ProtectionError};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) enum Failure {
    Terminal,
    RecoveryTerminal,
    RecoveryDeclined,
    HostRunning,
    KeyPipe,
    Archive,
    NewTarget,
    InvalidBackup,
    Limits,
    Pending,
    Evidence,
    NotRestored,
    Output,
    Declined,
    Already,
    Location,
    Enrollment,
    Changed,
    Busy,
    Locked,
    Denied,
    Cancelled,
    Unavailable,
    Unsupported,
    Missing,
    Mismatch,
    Corrupt,
    UnknownOutcome,
    Space {
        needed: u64,
        available: u64,
        budget: u64,
    },
}

impl From<ProtectionError> for Failure {
    fn from(error: ProtectionError) -> Self {
        match error {
            ProtectionError::Locked => Self::Locked,
            ProtectionError::Denied => Self::Denied,
            ProtectionError::Cancelled => Self::Cancelled,
            ProtectionError::Unavailable | ProtectionError::EntropyUnavailable => Self::Unavailable,
            ProtectionError::Unsupported => Self::Unsupported,
            ProtectionError::MissingKey | ProtectionError::IncompleteCreation => Self::Missing,
            ProtectionError::CannotVerifyStore => Self::Mismatch,
            ProtectionError::LookupCollision => Self::Corrupt,
            ProtectionError::InvalidBackupKey => Self::KeyPipe,
            ProtectionError::CannotVerifyBackup => Self::InvalidBackup,
            ProtectionError::ReconciliationRequired => Self::Pending,
        }
    }
}

impl From<LocalStoreError> for Failure {
    fn from(error: LocalStoreError) -> Self {
        match error {
            LocalStoreError::Busy => Self::Busy,
            LocalStoreError::Protection(error) => error.into(),
            LocalStoreError::OutcomeUnknown => Self::UnknownOutcome,
            LocalStoreError::CorruptLocalData(_) => Self::Corrupt,
            LocalStoreError::CapacityExceeded {
                requested_bytes,
                available_bytes,
                budget_bytes,
            } => Self::Space {
                needed: requested_bytes,
                available: available_bytes,
                budget: budget_bytes,
            },
            LocalStoreError::UnavailableLocally => Self::Missing,
            LocalStoreError::Io(_) | LocalStoreError::Pinned(_) => Self::Location,
        }
    }
}

impl Failure {
    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::Terminal => "Run collective storage init in a terminal first.",
            Self::RecoveryTerminal => {
                "Run storage restore or storage reconcile in a terminal. No piped approval."
            }
            Self::RecoveryDeclined => "Declined. No store or key changed.",
            Self::HostRunning => {
                "Stop the foreground host before backup, restore or reconciliation."
            }
            Self::KeyPipe => {
                "Use --key-fd above 2 for a private readable pipe from a separate vault. Send exactly 32 random bytes then EOF."
            }
            Self::Archive => {
                "Cannot safely access the archive. Use a private 0700 directory on a mounted local volume, no links or ACLs, and a new name for export. An existing archive must be a 0600 regular file. Keep the archive and store outside working folders."
            }
            Self::NewTarget => {
                "Restore needs a new, empty --store-dir. Preserve existing stores, keys and files."
            }
            Self::InvalidBackup => {
                "Cannot verify this backup with this key. Check the archive and its separate recovery key. Preserve both."
            }
            Self::Limits => {
                "The restored data must fit the logical limit. Disk must cover that limit, recovery and at least 4 MiB."
            }
            Self::Pending => {
                "Restored store remains read-only. Check folder identities, history and rollback evidence with collective storage reconcile."
            }
            Self::Evidence => {
                "Cannot prove this snapshot matches the current original. Check --known-store-dir, newer saves and rollback limits. The restored store stays read-only."
            }
            Self::NotRestored => "This store has no pending restore. Nothing changed.",
            Self::Output => {
                "Cannot write the recovery report. Check storage status before retrying."
            }
            Self::Declined => "Storage not prepared. Nothing written.",
            Self::Already => "Already initialized. Run collective storage status.",
            Self::Location => {
                "Cannot safely access account storage. Check the account, machine, volume and private permissions. Preserve both sides. Recover the original store and key or restore a verified backup."
            }
            Self::Enrollment => {
                "Missing, changed or unsafe KeePassXC enrollment. Check the account, machine, volume and enrollment file. Preserve the original store and key; recover the pair or restore a verified backup."
            }
            Self::Changed => {
                "Storage location or settings changed. Preserve all parts. Run collective storage status with the same paths before retrying."
            }
            Self::Busy => {
                "Account store busy. Check the owning terminal and collective status. Do not break the lock or switch targets."
            }
            Self::Locked => {
                "Account store locked. Unlock the key service in the owning login and reopen interactively."
            }
            Self::Denied => {
                "Key access denied. Restore access in the owning login and reopen interactively."
            }
            Self::Cancelled => {
                "Key access cancelled. Restore access in the owning login. Keep all parts and check collective storage status before retrying."
            }
            Self::Unavailable => {
                "Local protection unavailable. Restore access to the key service in the owning login and reopen."
            }
            #[cfg(target_os = "macos")]
            Self::Unsupported => {
                "Unsupported key service. Use the signed Collective app bundle with its private macOS Data Protection Keychain access group and unlocked login."
            }
            #[cfg(target_os = "linux")]
            Self::Unsupported => {
                "Unsupported key service. Use an enrolled, unlocked local KeePassXC vault and Secret Service in the owning login."
            }
            Self::Missing => {
                "Missing store or key, or interrupted setup. Check the account, machine, volume and enrollment. Preserve both sides. Recover the original pair or restore a verified independent backup. Never delete a key to retry."
            }
            Self::Mismatch => {
                "Cannot verify this store with this key. Wrong credentials and damaged bytes can look alike. Do not reset either. Check that this build supports the store version."
            }
            Self::Corrupt => {
                "CorruptLocalData: local verification failed. Stop writes and recover from a known good copy."
            }
            Self::UnknownOutcome => {
                "Outcome unknown. Preserve the store and key. Reopen with collective storage status and verify the recorded outcome before retrying. Keep writes blocked if uncertain."
            }
            Self::Space { budget: 0, .. } => {
                "Insufficient disk space or quota for recovery. Free space outside the store."
            }
            Self::Space { .. } => {
                "Insufficient space for storage and recovery. Check the configured limit and free space outside the store."
            }
        }
    }

    pub(crate) fn details(self, out: &mut impl Write) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        if matches!(self, Self::Locked | Self::Denied) {
            writeln!(out, "In KeePassXC, choose Allow, not Allow Once.")?;
        }
        if let Self::Space {
            needed,
            available,
            budget,
        } = self
            && budget != 0
        {
            writeln!(
                out,
                "Need {needed} B; {available} B available (limit {budget} B)."
            )?;
        }
        Ok(())
    }
}
