//! Damage closed, isolated copies below the adapter. Never rewrite the
//! authenticated inventory or decision to match the altered records.

use std::collections::BTreeSet;

use collective_storage::{LocalStore, LocalStoreError as Error, ProtectionError, RecordKey};
use collective_storage_fs::parity_harness::{Damage, DisposableProvider, Row, Snapshot};

use super::account::{Account, Image, disposable};
use super::disk::Fixture;
use super::scan::{Recorder, Scanner};
use super::trace::{AFTER, BEFORE, NOTE, NS, PATH, Trace, Version::Edited};
use super::{Failure, Result, require};

fn rejection(account: &Account, keys: &DisposableProvider, scanner: &mut Scanner) -> Result<Error> {
    let damaged = account.capture()?;
    scanner.scan(&damaged)?;
    let provisions = keys.attempts().0;
    let error = account
        .open(keys)
        .err()
        .ok_or(Failure::Check("opened unauthenticated image"))?;
    scanner.diagnostic(&error)?;
    require(
        keys.attempts().0 == provisions && account.capture()?.files == damaged.files,
        "modified suspect store or provisioned a key",
    )?;
    Ok(error)
}

#[cfg(test)]
pub async fn missing_pin(fixture: &Fixture, trace: &Trace, scanner: &mut Scanner) -> Result {
    use collective_storage_fs::parity_harness::KeyFault;
    disposable(async |account| {
        fixture.edited.restore(account)?;
        fixture.keys.set_fault(Some(KeyFault::Replaced));
        require(
            rejection(account, &fixture.keys, scanner)?
                == ProtectionError::CannotVerifyStore.into(),
            "wrong key was not rejected",
        )?;
        fixture.keys.set_fault(None);
        account.verify(&fixture.keys, trace, Edited).await?;
        let pin = Row::Named(RecordKey::Pin(trace.old.clone()));
        fixture.keys.damage(&account.dir, &pin, Damage::Omit)?;
        require(
            rejection(account, &fixture.keys, scanner)?.is_corrupt_local_data(),
            "omitted pin looked absent",
        )
    })
    .await
}

fn snapshot(
    account: &Account,
    keys: &DisposableProvider,
    scanner: &mut Scanner,
) -> Result<Snapshot> {
    let rows = keys.snapshot(&account.dir)?;
    for hash in rows.ciphertext_hashes() {
        scanner.ciphertext(&hash)?;
    }
    scanner.scan(&account.capture()?)?;
    Ok(rows)
}

async fn exchange(
    image: &Image,
    correct: &DisposableProvider,
    wrong: &DisposableProvider,
    trace: &Trace,
    scanner: &mut Scanner,
) -> Result<Snapshot> {
    disposable(async |copy| {
        image.restore(copy)?;
        require(
            rejection(copy, wrong, scanner)? == ProtectionError::MissingKey.into(),
            "foreign store did not require its own item",
        )?;
        copy.verify(correct, trace, Edited).await?;
        snapshot(copy, correct, scanner)
    })
    .await
}

pub async fn independent(fixture: &Fixture, trace: &Trace, scanner: &mut Scanner) -> Result {
    let other = DisposableProvider::default();
    let second = disposable(async |account| {
        let record = Recorder::default();
        let guard = record.start(account, None);
        let store = account.create(&other, trace)?;
        trace.first(&store).await?;
        trace.edit(&store).await?;
        store.flush().await?;
        drop(store);
        drop(guard);
        let marks = other.fingerprints()?;
        let first = fixture.keys.fingerprints()?;
        require(
            !first.is_empty()
                && first.len() == marks.len()
                && !marks.iter().any(|mark| first.contains(mark)),
            "shared key material",
        )?;
        scanner.add_all(marks);
        record.finish(scanner)?;
        account.capture()
    })
    .await?;
    let a = exchange(&fixture.edited, &fixture.keys, &other, trace, scanner).await?;
    let b = exchange(&second, &other, &fixture.keys, trace, scanner).await?;
    let tokens: BTreeSet<_> = a.tokens().collect();
    let hashes: BTreeSet<_> = a.ciphertext_hashes().collect();
    require(
        !tokens.is_empty()
            && tokens.len() == b.tokens().count()
            && !b.tokens().any(|t| tokens.contains(t))
            && hashes.len() == tokens.len() + 1
            && !b.ciphertext_hashes().any(|h| hashes.contains(&h)),
        "shared token or ciphertext",
    )
}

pub async fn matrix(fixture: &Fixture, trace: &Trace, scanner: &mut Scanner) -> Result<usize> {
    let keys = &fixture.keys;
    let (previous, fresh) = disposable(async |account| {
        fixture.edited.restore(account)?;
        let previous = snapshot(account, keys, scanner)?;
        let store = account.open(keys)?;
        // Legitimate old ciphertext for the *same* object and pin. Reused
        // immutable rows otherwise remain byte-identical across saves.
        store.unpin_object(&trace.old).await?;
        store.put_metadata(&NS, NOTE, BEFORE.into()).await?;
        store.flush().await?;
        store.delete_object(&trace.old).await?;
        store.flush().await?;
        store
            .put_object(&trace.old, trace.raw[&trace.old].clone())
            .await?;
        store.pin_object(&trace.old).await?;
        store.put_metadata(&NS, NOTE, AFTER.into()).await?;
        store.flush().await?;
        drop(store);
        let store = account.open(keys)?;
        trace.verify(&store, Edited, Edited).await?;
        drop(store);
        snapshot(account, keys, scanner)?;
        Ok((previous, account.capture()?))
    })
    .await?;
    let note = RecordKey::Metadata(NS, NOTE.into());
    let mut cases = 0;
    for (row, peer) in [
        (
            Row::Named(RecordKey::Object(trace.old.clone())),
            RecordKey::Object(trace.new.clone()),
        ),
        (
            Row::Named(RecordKey::Pin(trace.old.clone())),
            RecordKey::Pin(trace.new.clone()),
        ),
        (
            Row::Named(note.clone()),
            RecordKey::Metadata(NS, PATH.into()),
        ),
        (Row::Index, note),
    ] {
        for damage in [
            Damage::Flip,
            Damage::Truncate,
            Damage::Omit,
            Damage::Swap(&peer),
            Damage::Replay(&previous),
        ] {
            disposable(async |copy| {
                fresh.restore(copy)?;
                let proof_changed = matches!((&row, &damage), (Row::Index, Damage::Swap(_)));
                keys.damage(&copy.dir, &row, damage)?;
                let error = rejection(copy, keys, scanner)?;
                require(
                    if proof_changed {
                        error == ProtectionError::CannotVerifyStore.into()
                    } else {
                        error.is_corrupt_local_data()
                    },
                    "wrong row damage classification",
                )
            })
            .await?;
            cases += 1;
        }
    }
    let head = &fresh.files["store/head"];
    let mut flipped = head.clone();
    *flipped.last_mut().expect("sealed header") ^= 1;
    for (replacement, swap, expected) in [
        (
            Some(flipped),
            false,
            ProtectionError::CannotVerifyStore.into(),
        ),
        (
            Some(head[..head.len() - 1].to_vec()),
            false,
            ProtectionError::CannotVerifyStore.into(),
        ),
        (
            Some(fresh.files["store/data"].clone()),
            true,
            ProtectionError::CannotVerifyStore.into(),
        ),
        (None, false, ProtectionError::IncompleteCreation.into()),
        (
            Some(fixture.edited.files["store/head"].clone()),
            false,
            Error::OutcomeUnknown,
        ),
    ] {
        disposable(async |copy| {
            let mut damaged = Image {
                files: fresh.files.clone(),
                ..Image::default()
            };
            if let Some(value) = replacement {
                damaged.files.insert("store/head".into(), value);
            } else {
                damaged.files.remove("store/head");
            }
            if swap {
                damaged.files.insert("store/data".into(), head.clone());
            }
            damaged.restore(copy)?;
            require(
                rejection(copy, keys, scanner)? == expected,
                "wrong header damage classification",
            )
        })
        .await?;
        cases += 1;
    }
    Ok(cases)
}
