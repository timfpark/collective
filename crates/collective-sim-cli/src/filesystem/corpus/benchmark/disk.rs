//! No object store here. Only source contents and, separately, an independent
//! byte stream sliced at observed access lengths may reach anonymous files.

use std::fs::File;
use std::io::{BufWriter, Read, Seek, Write};

use collective_runtime::{ChaCha20Rng, DeterministicRng};
use sha2::{Digest, Sha256};
use tempfile::tempfile;

use super::super::{Image, MIB, Node, WINDOW};
use super::cancel;
use super::measure::{summary, time};
use super::{Error, Json, object};

const MAX_BYTES: usize = 257 * MIB;
const MAX_ACCESSES: usize = 1_100_000;
const BUFFER_SEED: u64 = 296;

/// Pack only logical content, not even the generated names. This measures
/// reading a local input stream, not opening a million separate OS files.
pub fn input(image: &Image, repeats: usize) -> Result<Json, Error> {
    let mut file = tempfile()?;
    let mut source = Sha256::new();
    let mut length = 0;
    {
        let mut out = BufWriter::with_capacity(WINDOW, &mut file);
        for (_, node) in image.entries() {
            if let Node::File(content) = node {
                if content.len() > MAX_BYTES - length {
                    return Err("benchmark input exceeds temporary storage bound".into());
                }
                length += content.len();
                for batch in content.batches() {
                    out.write_all(&batch)?;
                    source.update(&batch);
                }
            }
        }
        out.flush()?;
    }
    file.sync_all()?;
    let expected = source.finalize();
    let mut read = vec![0; length];
    let mut samples = Vec::new();
    for i in 0..=repeats {
        cancel::check()?;
        file.rewind()?;
        let (_, sample) = time(|| {
            for chunk in read.chunks_mut(WINDOW) {
                file.read_exact(chunk)?;
            }
            Ok(())
        })?;
        if Sha256::digest(&read) != expected {
            return Err("local input read differs from the generated source".into());
        }
        if i > 0 {
            samples.push(sample);
        }
    }
    Ok(object([
        ("content_sha256", Json::string(format!("{expected:x}"))),
        ("block_bytes", Json::uint(WINDOW as u64)),
        ("read", summary(&samples, "source_bytes", length as u64)),
    ]))
}

/// Replay each distinct ordered length sequence once, after application
/// measurements. No CID, raw object, path or session is an input to replay.
#[derive(Default)]
pub struct Proxies(Vec<Vec<usize>>);

impl Proxies {
    pub(super) fn shapes(&self) -> &[Vec<usize>] {
        &self.0
    }

    pub fn register(&mut self, sizes: Vec<usize>) -> Result<Json, Error> {
        if sizes.is_empty() || sizes.len() > MAX_ACCESSES || sizes.contains(&0) {
            return Err("invalid number or size of filesystem accesses".into());
        }
        if let Some(index) = self.0.iter().position(|s| s == &sizes) {
            return Ok(Json::uint(index as u64));
        }
        let index = self.0.len();
        self.0.push(sizes);
        Ok(Json::uint(index as u64))
    }

    pub(in crate::filesystem::corpus) fn run(self, repeats: usize) -> Result<Json, Error> {
        self.0
            .into_iter()
            .map(|sizes| proxy(&sizes, repeats))
            .collect::<Result<_, _>>()
            .map(Json::Array)
    }
}

fn read_shape(file: &mut File, sizes: &[usize], received: &mut [u8]) -> Result<(), Error> {
    let mut start = 0;
    for &size in sizes {
        file.read_exact(&mut received[start..start + size])?;
        start += size;
    }
    Ok(())
}

fn proxy(sizes: &[usize], repeats: usize) -> Result<Json, Error> {
    let mut digest = Sha256::new();
    let mut len = 0;
    for &size in sizes {
        if size > MAX_BYTES - len {
            return Err("benchmark proxy exceeds temporary storage bound".into());
        }
        len += size;
        digest.update((size as u64).to_be_bytes());
    }
    let mut rng = ChaCha20Rng::from_seed_u64(BUFFER_SEED);
    let mut source = vec![0; len];
    let mut received = vec![0; len];
    let (mut writes, mut flushes, mut reads) = (Vec::new(), Vec::new(), Vec::new());
    for i in 0..=repeats {
        cancel::check()?;
        let mut file = tempfile()?;
        rng.fill_bytes(&mut source);
        let (_, write) = time(|| {
            let mut start = 0;
            for &size in sizes {
                file.write_all(&source[start..start + size])?;
                start += size;
            }
            Ok(())
        })?;
        let (_, flush) = time(|| Ok(file.sync_all()?))?;
        file.rewind()?;
        let (_, read) = time(|| read_shape(&mut file, sizes, &mut received))?;
        if received != source {
            return Err("synthetic I/O readback mismatch".into());
        }
        if i > 0 {
            writes.push(write);
            flushes.push(flush);
            reads.push(read);
        }
    }
    Ok(object([
        ("buffer_seed", Json::uint(BUFFER_SEED)),
        ("accesses", Json::uint(sizes.len() as u64)),
        ("bytes", Json::uint(len as u64)),
        (
            "sizes_sha256",
            Json::string(format!("{:x}", digest.finalize())),
        ),
        ("write", summary(&writes, "bytes", len as u64)),
        ("sync_all", summary(&flushes, "flush", 1)),
        ("read", summary(&reads, "bytes", len as u64)),
    ]))
}
