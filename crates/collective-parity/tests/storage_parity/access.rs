//! Provider failures and budget refusals are not failed lookups. Check the
//! durable view again with the original item after each refusal.

use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;

use collective_storage::{LocalStore, LocalStoreError as Error, ProtectionError};
use collective_storage_fs::Limits;
use collective_storage_fs::parity_harness::{DisposableProvider, Event, KeyFault, Point, observe};

use super::account::{Account, disposable};
use super::disk::fenced;
use super::scan::{Recorder, Scanner};
use super::trace::{BEFORE, NOTE, NS, Trace, Version::*};
use super::{Failure, Result, require};

pub async fn key_faults(account: &Account, keys: &DisposableProvider, trace: &Trace) -> Result<u8> {
    let mut scanner = Scanner::new(trace)?;
    scanner.add_all(keys.fingerprints()?);
    let initial = account.capture()?;
    let provisions = keys.attempts().0;
    let mut cases = 0;
    for (fault, expected) in [
        (KeyFault::Denied, ProtectionError::Denied),
        (KeyFault::Locked, ProtectionError::Locked),
        (KeyFault::Removed, ProtectionError::MissingKey),
        (KeyFault::Replaced, ProtectionError::CannotVerifyStore),
        (KeyFault::Unavailable, ProtectionError::Unavailable),
    ] {
        keys.set_fault(Some(fault));
        let error = account
            .open(keys)
            .err()
            .ok_or(Failure::Check("unearned access"))?;
        scanner.diagnostic(&error)?;
        require(
            error == expected.into() && account.capture()?.files == initial.files,
            "failed unlock modified the store",
        )?;
        keys.set_fault(None);
        account.verify(keys, trace, First).await?;
        cases += 1;
    }

    for (point, expected, selected) in [
        (Point::AfterRows, ProtectionError::Unavailable.into(), First),
        (Point::AfterCommit, Error::OutcomeUnknown, Edited),
    ] {
        let store = account.open(keys)?;
        trace.edit(&store).await?;
        let provider = keys.clone();
        let fired = Rc::new(Cell::new(false));
        let seen = fired.clone();
        let guard = observe(move |event| {
            if matches!(event, Event::Barrier(p) if p == point) {
                seen.set(true);
                provider.set_fault(Some(KeyFault::Unavailable));
            }
            None
        });
        let result = store.flush().await;
        drop(guard);
        require(
            fired.get() && result == Err(expected.clone()),
            "service loss during flush",
        )?;
        scanner.diagnostic(&expected)?;
        keys.set_fault(None);
        if expected == Error::OutcomeUnknown {
            fenced(&store, trace).await?;
        }
        require(
            store.get_object(&trace.old).await == Err(expected),
            "revived a lost lease",
        )?;
        drop(store);
        scanner.scan(&account.capture()?)?;
        account.verify(keys, trace, selected).await?;
        cases += 1;
    }
    require(keys.attempts().0 == provisions, "key replacement")?;
    Ok(cases)
}

pub async fn capacity(scanner: &mut Scanner) -> Result<u64> {
    disposable(async |account| {
        let keys = DisposableProvider::default();
        let create = |bytes| keys.create_confirmed(&account.dir, Limits::new(2 << 20, bytes));
        // Derive the exact first-use reservation on this filesystem, not
        // an assumed 4 KiB allocation unit.
        let Some(Error::CapacityExceeded {
            requested_bytes: need,
            ..
        }) = create(0).err()
        else {
            return Err(Failure::Check("zero physical budget"));
        };
        require(
            need > 0
                && create(need - 1).is_err_and(|e| e.is_capacity_exceeded())
                && keys.attempts() == (0, 0)
                && account.capture()?.files.is_empty(),
            "failed preflight created state",
        )?;
        let record = Recorder::default();
        let guard = record.start(account, None);
        let store = create(need)?;
        let before = store.storage_usage().await?;
        let large: Arc<[u8]> = BEFORE.repeat(32 * 1024).into();
        require(
            large.len() < before.available_bytes() as usize
                && matches!(store.put_metadata(&NS, NOTE, large).await,
                Err(Error::CapacityExceeded { budget_bytes, .. }) if budget_bytes == need),
            "physical overcommit",
        )?;
        store.flush().await?;
        drop(store);
        let store = account.open(&keys)?;
        require(
            store.checkpoint()?.revision == 0 && store.storage_usage().await? == before,
            "physical refusal changed the inventory",
        )?;
        drop(guard);
        scanner.add_all(keys.fingerprints()?);
        for frame in record.finish(scanner)? {
            require(frame.image.allocated <= need, "exceeded tight disk limit")?;
        }
        Ok(need)
    })
    .await
}
