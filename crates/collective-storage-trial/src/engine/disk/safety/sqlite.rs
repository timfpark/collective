//! Safe-Rust SQLite VFS proxy. Each flush starts with a checkpointed base
//! and a fresh WAL. Replay prefixes of the observed write set *as if* the
//! FULL sync had not yet returned, never damage an earlier durable frame.

use super::{Event, Exercise, Image, Journal, Results, Rig};
use crate::telemetry::{Failure, Result};

const HEADER: usize = 32;
const FRAME: usize = 24;

fn number(bytes: &[u8]) -> usize {
    u32::from_be_bytes(*bytes.first_chunk().unwrap()) as usize
}

pub(super) fn replay(
    rig: &Rig<'_>,
    results: &mut Results<'_>,
    revision: u64,
    journal: &Journal,
) -> Result<()> {
    let (_, image) = journal
        .cuts
        .iter()
        .find(|(p, _)| p.event == Event::SqliteSyncProxy && p.after)
        .ok_or(Failure::FaultNotExercised)?;
    let wal = image
        .0
        .get("data-wal")
        .filter(|w| w.len() >= HEADER)
        .ok_or(Failure::FaultNotExercised)?;
    let page = number(&wal[8..]);
    if !matches!(number(wal), 0x377f0682 | 0x377f0683)
        || !page.is_power_of_two()
        || !(512..=65536).contains(&page)
    {
        return Err(Failure::IncorrectBytes);
    }
    let stride = FRAME + page;
    // FULL may pad the last sector with duplicate commit frames.
    let count = wal[HEADER..]
        .chunks_exact(stride)
        .position(|f| number(&f[4..]) != 0)
        .ok_or(Failure::Durability)?
        + 1;
    let end = HEADER + count * stride;
    let before = revision - 1;
    let first = if results.self_test {
        end - stride
    } else {
        HEADER
    };
    let mut interrupted = (**image).clone();
    let mut test = |bytes: Vec<u8>| {
        interrupted.0.insert("data-wal".into(), bytes);
        results.cut(rig, Exercise::WalFrames, &interrupted, before..=before);
    };
    test(wal[..HEADER / 2].to_vec());
    let mut damaged = wal[..end].to_vec();
    damaged[0] ^= 1;
    test(damaged);
    for start in (first..end).step_by(stride) {
        // Before the write, short frame header, torn body, damaged page.
        for n in [start, start + FRAME / 2, start + FRAME + page / 2] {
            test(wal[..n].to_vec());
        }
        let mut torn = wal[..end].to_vec();
        torn[start + FRAME + page / 2] ^= 1;
        test(torn);
    }
    if count > 1 {
        test([&wal[..HEADER], &wal[HEADER + stride..end]].concat());
        let mut reordered = wal[..end].to_vec();
        let (first, later) = reordered[HEADER..].split_at_mut(stride);
        first.swap_with_slice(&mut later[..stride]);
        test(reordered);
    }

    // Once the WAL barrier returned, even an incomplete checkpoint must
    // yield the new generation. Keep the WAL intact and vary only main-file
    // pages SQLite would copy from those frames, including extension pages.
    let frames = &wal[HEADER..end];
    let mut pages = std::collections::BTreeMap::new();
    for frame in frames.chunks_exact(stride) {
        let index = number(frame)
            .checked_sub(1)
            .ok_or(Failure::IncorrectBytes)?;
        let offset = index
            .checked_mul(page)
            .filter(|&n| n < 1 << 24)
            .ok_or(Failure::IncorrectBytes)?;
        pages.insert(offset, &frame[FRAME..]);
    }
    let mut partial = (**image).clone();
    for (&offset, bytes) in &pages {
        write_page(&mut partial, offset, &bytes[..page / 2])?;
        results.cut(
            rig,
            Exercise::CheckpointPages,
            &partial,
            revision..=revision,
        );
        if results.self_test {
            break;
        }
        write_page(&mut partial, offset, bytes)?;
        results.cut(
            rig,
            Exercise::CheckpointPages,
            &partial,
            revision..=revision,
        );
    }
    if pages.len() > 1 {
        let mut reordered = (**image).clone();
        for (&offset, bytes) in pages.iter().rev().take(pages.len() - 1) {
            write_page(&mut reordered, offset, bytes)?;
        }
        results.cut(
            rig,
            Exercise::CheckpointPages,
            &reordered,
            revision..=revision,
        );
    }
    Ok(())
}

fn write_page(image: &mut Image, offset: usize, bytes: &[u8]) -> Result<()> {
    let data = image.0.get_mut("data").ok_or(Failure::IncorrectInventory)?;
    let end = offset + bytes.len();
    if end > data.len() {
        data.resize(end, 0);
    }
    data[offset..end].copy_from_slice(bytes);
    Ok(())
}
