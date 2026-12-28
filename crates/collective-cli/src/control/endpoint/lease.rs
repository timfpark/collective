use std::fs::{File, TryLockError};
use std::io;

/// Closing a directory descriptor alone leaves its lock held if a concurrent
/// fork inherited a copy. Explicitly unlock only leases we acquired.
pub(crate) struct Lease {
    pub(super) file: File,
    held: bool,
}

impl Lease {
    pub(super) fn new(file: File) -> Self {
        Self { file, held: false }
    }

    /// Return false on contention so the caller can choose whether to wait.
    pub(crate) fn try_lock(&mut self) -> io::Result<bool> {
        match self.file.try_lock() {
            Ok(()) => {
                self.held = true;
                Ok(true)
            }
            Err(TryLockError::WouldBlock) => Ok(false),
            Err(TryLockError::Error(error)) => Err(error),
        }
    }

    pub(super) fn release(&mut self) -> io::Result<()> {
        if self.held {
            self.file.unlock()?;
            self.held = false;
        }
        Ok(())
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Err(error) = self.release() {
            eprintln!("Cannot unlock local control directory ({})", error.kind());
        }
    }
}
