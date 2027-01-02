//! Synchronous observation before cleanup or unwinding. The hook lives on
//! the thread polling the store; it must not reenter the store.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::rc::Rc;

use collective_storage::LocalStoreError;

use super::capacity;
use crate::Result;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum Point {
    BeforeCreateDirectory,
    AfterCreateDirectory,
    BeforeDirectorySync,
    AfterDirectorySync,
    BeforeUnlink,
    AfterUnlink,
    BeforeWrite,
    AfterRows,
    AfterWrite,
    BeforeMarkerWrite,
    AfterMarkerWrite,
    AfterMarkerSync,
    BeforeRename,
    AfterRename,
    AfterRenameSync,
    BeforeCommit,
    AfterCommit,
    BeforeWalSync,
    AfterWalSync,
    BeforeCheckpoint,
    AfterCheckpoint,
    AfterDataSync,
    AfterTruncate,
    BeforeStableMarker,
    AfterStableMarker,
    BeforeCopyWrite,
    AfterCopyWrite,
    BeforeReplay,
    AfterReplay,
    AfterVerify,
    BeforeLiveReplay,
    AfterLiveReplay,
    BeforeRecoveryMarker,
    AfterRecoveryMarker,
    AfterMark,
    VacuumPage,
    // Last: the caller has actually received success.
    Acknowledged,
    // Owner lifecycle tests use a multi-item provider, not the single
    // disposable item of the public parity harness.
    #[cfg(test)]
    BeforeKeyCreation,
    #[cfg(test)]
    AfterKeyCreation,
    #[cfg(test)]
    BeforeGenerationSwitch,
    #[cfg(test)]
    AfterGenerationSwitch,
    #[cfg(test)]
    BeforeKeyDeletion,
    #[cfg(test)]
    AfterKeyDeletion,
    #[cfg(test)]
    RetirementStarted,
    #[cfg(test)]
    FinalKeyOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Effect {
    Io,
    Full,
    Exit,
}

pub enum Event {
    Barrier(Point),
    #[cfg(feature = "parity-harness")]
    CiphertextHash([u8; 32]),
    #[cfg(feature = "parity-harness")]
    Reservation {
        requested: u64,
        allocated: u64,
        limit: u64,
    },
    /// Raw bytes returned by a successful LocalStore::get_object.
    #[cfg(feature = "parity-harness")]
    ObjectRead(usize),
    /// One value fetched from SQLite, including repeated checkpoint lookups.
    #[cfg(feature = "parity-harness")]
    SqlRead(usize),
    /// A full inventory pass. Object rows are a subset of SqlRead, not
    /// additional reads. Their lengths include record protection.
    #[cfg(feature = "parity-harness")]
    Inventory {
        elapsed: std::time::Duration,
        objects: usize,
        object_bytes: usize,
    },
}

#[cfg(feature = "parity-harness")]
pub(super) struct InventoryReads {
    started: std::time::Instant,
    objects: usize,
    object_bytes: usize,
}

#[cfg(feature = "parity-harness")]
impl InventoryReads {
    pub(super) fn start() -> Self {
        Self {
            started: std::time::Instant::now(),
            objects: 0,
            object_bytes: 0,
        }
    }

    pub(super) fn record(&mut self, purpose: collective_storage::RecordPurpose, bytes: usize) {
        if purpose == collective_storage::RecordPurpose::Object {
            self.objects += 1;
            self.object_bytes += bytes;
        }
    }

    pub(super) fn finish(self) {
        report(|| Event::Inventory {
            elapsed: self.started.elapsed(),
            objects: self.objects,
            object_bytes: self.object_bytes,
        });
    }
}

pub const EXIT: i32 = 72;
type Observer = Box<dyn FnMut(Event) -> Option<Effect>>;

thread_local! {
    static OBSERVER: RefCell<Option<Observer>> = const { RefCell::new(None) };
}

/// Keep the returned guard on this thread until the operation finishes.
#[must_use]
pub fn observe(observer: impl FnMut(Event) -> Option<Effect> + 'static) -> impl Drop {
    struct Guard(PhantomData<Rc<()>>);

    impl Drop for Guard {
        fn drop(&mut self) {
            OBSERVER.take();
        }
    }

    OBSERVER.with_borrow_mut(|slot| {
        assert!(slot.is_none(), "nested storage observer");
        *slot = Some(Box::new(observer));
    });
    Guard(PhantomData)
}

#[cfg(feature = "parity-harness")]
pub(super) fn sealed(bytes: &[u8]) {
    use sha2::{Digest, Sha256};
    report(|| Event::CiphertextHash(Sha256::digest(bytes).into()));
}

#[cfg(feature = "parity-harness")]
pub(super) fn report(event: impl FnOnce() -> Event) {
    OBSERVER.with_borrow_mut(|slot| {
        if let Some(observer) = slot {
            assert!(observer(event()).is_none(), "inject only at barriers");
        }
    });
}

pub(super) fn hit(point: Point) -> Result<()> {
    let effect = OBSERVER.with_borrow_mut(|slot| slot.as_mut()?(Event::Barrier(point)));
    match effect {
        None => Ok(()),
        Some(Effect::Io) => Err(LocalStoreError::Io("injected interruption".into())),
        Some(Effect::Full) => Err(capacity::full(1)),
        Some(Effect::Exit) => std::process::exit(EXIT),
    }
}

/// Only call after the adapter has returned success, never inside a flush.
pub fn acknowledged() -> Result<()> {
    hit(Point::Acknowledged)
}
