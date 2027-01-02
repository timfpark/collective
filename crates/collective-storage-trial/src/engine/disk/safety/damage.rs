//! Replace individual sealed rows below the authenticated inventory, never
//! recompute the checkpoint to match the damage.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write;
use std::path::Path;

use collective_storage::LookupToken;
use collective_storage_fs::PrivateDirectory;

use super::super::directory::filename;
use super::{Disk, Exercise, Image, Item, Probe, Results, Rig, TrialEngine};
use crate::telemetry::{Failure, Result};
use crate::trial;
use crate::workload::{Buffer, Key, digest};

#[derive(Clone, PartialEq, Eq)]
enum Address {
    Row(Vec<u8>),
    File(LookupToken),
}

struct Sealed {
    address: Address,
    bytes: Buffer,
}

fn rows(disk: &Disk) -> Result<BTreeMap<Key, Sealed>> {
    let session = disk.session()?;
    let mut rows = BTreeMap::new();
    for (&key, page) in &disk.index {
        let (address, bytes) = if disk.files() {
            (Address::File(page.token), session.dir.read(page.token)?)
        } else {
            (
                Address::Row(page.token.0.to_vec()),
                session.db.get(&page.token.0)?,
            )
        };
        rows.insert(
            key,
            Sealed {
                address,
                bytes: bytes.ok_or(Failure::IncorrectInventory)?,
            },
        );
    }
    let [index, catalog] = disk.protection.selectors()?;
    for (name, token) in [
        (b"index".as_slice(), index.0.as_slice()),
        (b"catalog", &catalog.0),
        (b"proof", &[]),
    ] {
        rows.insert(
            digest(name),
            Sealed {
                address: Address::Row(token.to_vec()),
                bytes: session.db.get(token)?.ok_or(Failure::IncorrectInventory)?,
            },
        );
    }
    Ok(rows)
}

fn replace(disk: &mut Disk, path: &Path, target: &Address, value: Option<&[u8]>) -> Result<()> {
    let session = disk.session.as_mut().ok_or(Failure::Durability)?;
    match target {
        Address::Row(token) => session
            .db
            .write(&disk.meter.syncs, &Probe::default(), |tx| match value {
                Some(bytes) => tx.put(token, bytes, true),
                None => tx.remove(token),
            }),
        Address::File(token) => {
            if let Some(bytes) = value {
                let dir = PrivateDirectory::anchor(path, &File::open(path)?)?;
                let mut file = dir.open_file(&filename(*token))?;
                file.set_len(0)?;
                file.write_all(bytes)?;
            } else {
                session.dir.remove(*token)?;
            }
            Ok(())
        }
    }
}

fn reject(rig: &Rig<'_>, image: &Image, expected: Failure) -> Result<()> {
    image.isolated(|path| match rig.recover(path, 3..=3, &Probe::default()) {
        Err(error) if error == expected => Ok(()),
        Err(other) => Err(other),
        Ok(_) => Err(Failure::CorruptAcceptance),
    })
}

fn independence(
    rig: &Rig<'_>,
    results: &mut Results<'_>,
    image: &Image,
    first: &BTreeMap<Key, Sealed>,
) -> Result<()> {
    let mut other = Rig {
        trace: rig.trace,
        candidate: rig.candidate,
        item: Item::new()?,
    };
    let mut scanner = other.scanner();
    let (copy, second) = trial::disposable(|path, _| {
        let mut disk = Disk::create(path, other.candidate, other.item.unlock(false)?)?;
        for n in 1..=3 {
            other.trace.apply(&mut disk, n)?;
        }
        disk.reopen()?;
        other.trace.compare(&mut disk, 3)?;
        let second = rows(&disk)?;
        disk.finish_phase()?;
        Ok((Image::capture(path)?, second))
    })?;
    for row in second.values() {
        scanner.hash(&digest(&row.bytes));
    }
    results.case(Exercise::ColdImages, scanner.scan(&copy));
    let shared = rig
        .item
        .key
        .with_key_bytes(|a| other.item.key.with_key_bytes(|b| a == b));
    if shared
        || rig.item.id == other.item.id
        || first.len() != second.len()
        || first.iter().any(|(key, a)| {
            second.get(key).is_none_or(|b| {
                a.bytes == b.bytes || (*key != digest(b"proof") && a.address == b.address)
            })
        })
    {
        return Err(Failure::SharedProtection);
    }
    results.case(Exercise::KeyAccess, reject(rig, &copy, Failure::Protection));
    results.case(
        Exercise::KeyAccess,
        reject(&other, image, Failure::Protection),
    );
    // Supply a wrong key even with the right public identity.
    other.item.id = rig.item.id;
    results.case(
        Exercise::KeyAccess,
        reject(&other, image, Failure::Protection),
    );
    results.case(
        Exercise::KeyAccess,
        image.isolated(|path| {
            let before = Image::capture(path)?;
            let open = rig
                .item
                .unlock(true)
                .and_then(|p| Disk::cold(path, rig.candidate, p, 3).begin_phase());
            if open != Err(Failure::MissingKey) || Image::capture(path)? != before {
                return Err(Failure::Protection);
            }
            Ok(())
        }),
    );
    rig.restart(image, 3..=3).map(|_| ())
}

pub(super) fn exercise(rig: &Rig<'_>, results: &mut Results<'_>, images: &[Image]) -> Result<()> {
    let image = &images[3];
    let current = image.isolated(|path| rows(&rig.recover(path, 3..=3, &Probe::default())?))?;
    let mut old =
        images[2].isolated(|path| rows(&rig.recover(path, 2..=2, &Probe::default())?))?;
    let independent = independence(rig, results, image, &current);
    results.case(Exercise::IndependentStores, independent);

    let photo = rig.trace.input.leaf(1, 1);
    let post = rig.trace.input.leaf(1, 0);
    // A shared immutable row is normally reused byte-for-byte. A different
    // legitimate sealing of the same bytes must still fail its page proof.
    old.get_mut(&photo)
        .ok_or(Failure::IncorrectInventory)?
        .bytes = rig
        .item
        .unlock(false)?
        .page(1, &photo, &rig.trace.input.nodes[&photo].bytes)?
        .1;
    let index = digest(b"index");
    let catalog = digest(b"catalog");
    let proof = digest(b"proof");
    for (key, peer) in [
        (photo, post),
        (index, catalog),
        (catalog, index),
        (proof, catalog),
    ] {
        let row = &current[&key];
        let mut flipped = row.bytes.to_vec();
        flipped[row.bytes.len() / 2] ^= 1;
        for (value, swap) in [
            (Some(flipped.as_slice()), false),
            (Some(&row.bytes[..row.bytes.len() / 2]), false),
            (None, false),
            (Some(current[&peer].bytes.as_ref()), true),
            (Some(old[&key].bytes.as_ref()), false),
        ] {
            let result = image.isolated(|path| {
                let mut disk = rig.recover(path, 3..=3, &Probe::default())?;
                replace(&mut disk, path, &row.address, value)?;
                if swap {
                    replace(&mut disk, path, &current[&peer].address, Some(&row.bytes))?;
                }
                disk.finish_phase()?;
                let damaged = Image::capture(path)?;
                results.scan(&damaged);
                reject(
                    rig,
                    &damaged,
                    if key == photo {
                        Failure::CorruptLocalData
                    } else if key == proof && value.is_none() {
                        Failure::IncorrectInventory
                    } else {
                        Failure::Protection
                    },
                )
            });
            results.case(Exercise::CorruptRecords, result);
        }
    }
    // Exercise the actual database header and an on-page checkpoint as
    // well as logical removals which the engine itself considers valid.
    let mut header = image.clone();
    header
        .0
        .get_mut("data")
        .ok_or(Failure::IncorrectInventory)?[0] ^= 1;
    results.case(
        Exercise::CorruptRecords,
        reject(rig, &header, Failure::CorruptLocalData),
    );
    let mut page = image.clone();
    let data = page.0.get_mut("data").ok_or(Failure::IncorrectInventory)?;
    let bytes = &current[&proof].bytes;
    let offsets = data
        .windows(bytes.len())
        .enumerate()
        .filter_map(|(i, w)| (w == bytes.as_ref()).then_some(i))
        .collect::<Vec<_>>();
    if offsets.is_empty() {
        return Err(Failure::FaultNotExercised);
    }
    for offset in offsets {
        data[offset] ^= 1;
    }
    results.case(
        Exercise::CorruptRecords,
        reject(rig, &page, Failure::Protection),
    );
    Ok(())
}
