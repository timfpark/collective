//! The editor sees only the old graph and the splice. FSX-04 publishes by
//! recutting the encoded draft. FSX-06 replays the same splice against the
//! last canonical publication, never a draft's cuts or the clean oracle.

use std::ops::Range;

use collective_fs::draft::EncodeEntity;
use collective_fs::draft::directory::{Directory, EntryKind};
use collective_fs::draft::file::{FilePart, MAX_DATA_BYTES, MAX_FILE_PARTS};
use collective_object::ObjectRef;

use super::super::chunks::{Policy, Scan};
use super::super::graph::{self, Graph, Objects};
use super::super::{Edit, Error, SCAN};
use crate::filesystem::DRAFT;

/// Encoder work, including writes whose CID was already present. The graph
/// closure audit and independent reader checks are not part of the writer.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub(in crate::filesystem::corpus) struct Work {
    pub prior_bytes_decoded: u64,
    pub bytes_scanned: u64,
    pub parts_encoded: u64,
    pub data_bytes_encoded: u64,
    pub ancestors_touched: u64,
    pub metadata_bytes_encoded: u64,
}

impl Work {
    pub(in crate::filesystem::corpus) fn ancestor(
        &mut self,
        store: &mut Objects,
        node: &impl EncodeEntity,
    ) -> Result<ObjectRef, Error> {
        let reference = graph::write(store, node)?;
        self.ancestors_touched += 1;
        self.metadata_bytes_encoded += store[reference.cid()].len() as u64;
        Ok(reference)
    }
}

#[derive(PartialEq, Eq)]
pub(in crate::filesystem::corpus) struct Layout {
    pub graph: Graph,
    pub work: Work,
    /// Half-open byte interval replaced in the prior edition.
    pub replaced: Range<usize>,
    /// Input actually fed to the FSX-05 cutter (not local growth).
    pub cutter_bytes: usize,
}

impl Layout {
    pub fn imported(graph: Graph) -> Self {
        Self {
            graph,
            work: Work::default(),
            replaced: 0..0,
            cutter_bytes: 0,
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::filesystem::corpus) enum Pass {
    Fixed(Edit),
    Local(Edit),
    Publish,
    Hybrid(Edit),
    Incremental(Edit),
}

impl Pass {
    fn splice(self) -> Result<(Range<usize>, Vec<u8>), Error> {
        let change = match self {
            Self::Publish => return Ok((0..0, Vec::new())),
            Self::Fixed(change)
            | Self::Local(change)
            | Self::Hybrid(change)
            | Self::Incremental(change) => change,
        };
        let Edit::Splice {
            path: SCAN,
            offset,
            remove,
            insert,
            copies,
        } = change
        else {
            return Err("fill requires a splice of the scan".into());
        };
        let end = offset.checked_add(remove).ok_or("splice offset overflow")?;
        if insert
            .len()
            .checked_mul(copies)
            .is_none_or(|n| n > MAX_DATA_BYTES)
        {
            return Err("fill splice exceeds one part of new content".into());
        }
        Ok((offset..end, insert.as_bytes().repeat(copies)))
    }
}

/// Half-open part indices. Inserting exactly at a cut (including byte
/// zero and EOF) consumes no existing part.
fn touched(cuts: &[usize], edit: &Range<usize>) -> Range<usize> {
    let first = cuts.partition_point(|&cut| cut <= edit.start) - 1;
    let end = cuts.partition_point(|&cut| cut < edit.end);
    first..end
}

pub(in crate::filesystem::corpus) fn incremental_window(
    cuts: &[usize],
    edit: &Range<usize>,
) -> Range<usize> {
    let mut range = touched(cuts, edit);
    // EOF may have flushed a short part, not reset the cutter. On
    // append conservatively restart at the start of the last part.
    range.start = range.start.min(cuts.len() - 2);
    range
}

fn local_window(
    cuts: &[usize],
    edit: &Range<usize>,
    inserted: usize,
    target: usize,
) -> Range<usize> {
    let Range {
        start: mut first,
        mut end,
    } = touched(cuts, edit);
    if inserted < edit.len() {
        // On shrink, try one neighbor per side, left first. Do not collapse
        // two intentionally half-full parts just because they would fit.
        let fits = |a: usize, b: usize| a + b <= MAX_DATA_BYTES && a.min(b) < target;
        let mut size = cuts[end] - cuts[first] - edit.len() + inserted;
        if size == 0 {
            if first > 0
                && end + 1 < cuts.len()
                && fits(cuts[first] - cuts[first - 1], cuts[end + 1] - cuts[end])
            {
                first -= 1;
                end += 1;
            }
        } else {
            if first > 0 && fits(size, cuts[first] - cuts[first - 1]) {
                size += cuts[first] - cuts[first - 1];
                first -= 1;
            }
            if end + 1 < cuts.len() && fits(size, cuts[end + 1] - cuts[end]) {
                end += 1;
            }
        }
    }
    first..end
}

/// `bytes` starts at a prior reset and already contains the entire splice
/// through the end of the last touched part. Thus each next input is an
/// untouched old part in order, even for a shift in a run of equal CIDs.
/// Test *before* decoding it: only here do both streams have the very same
/// remaining input, and only `at_cut` proves equal length/hash/window state.
/// Without such a join, keep scanning to EOF and flush the remainder once.
pub(in crate::filesystem::corpus) fn resume_cuts(
    policy: Policy,
    old: &Graph,
    parts: &[FilePart],
    end: &mut usize,
    bytes: &mut Vec<u8>,
    work: &mut Work,
) -> Result<Scan, Error> {
    let mut cutter = policy.cutter();
    cutter.feed(bytes);
    while *end < parts.len() && !cutter.at_cut() {
        let part = &parts[*end];
        let data = old.profile.decode_part(part, old.raw(&part.child)?)?;
        work.prior_bytes_decoded += part.length;
        cutter.feed(data.as_bytes());
        bytes.extend_from_slice(data.as_bytes());
        *end += 1;
    }
    Ok(cutter.finish())
}

pub(in crate::filesystem::corpus) enum Output {
    Written(Layout),
    Unsupported(usize),
}

pub(in crate::filesystem::corpus) fn rewrite(old: &Graph, pass: Pass) -> Result<Output, Error> {
    let local = matches!(pass, Pass::Local(_) | Pass::Hybrid(_));
    let (edit, patch) = pass.splice()?;
    let mut entries = old.listing()?.entries().to_vec();
    let entry = entries
        .iter_mut()
        .find(|e| e.name == SCAN && e.kind == EntryKind::File)
        .ok_or("missing scan file")?;
    let file = old.file(&entry.child)?;
    let length = usize::try_from(file.byte_len())?;
    if edit.end > length {
        return Err("splice outside scan".into());
    }
    let schema = old.profile.file_schema();
    if file.parts().is_empty() || length - edit.len() + patch.len() <= schema.inline_limit() {
        return Err("fill comparisons require multipart inputs and outputs".into());
    }

    let parts = file.parts();
    let mut cuts = vec![0];
    let mut offset = 0;
    for part in parts {
        offset += usize::try_from(part.length)?;
        cuts.push(offset);
    }
    let target = old.profile.target();
    let mut window = if local {
        local_window(&cuts, &edit, patch.len(), target)
    } else if matches!(pass, Pass::Incremental(_)) {
        incremental_window(&cuts, &edit)
    } else {
        0..parts.len()
    };
    let size = cuts[window.end] - cuts[window.start] - edit.len() + patch.len();
    let pieces = size.div_ceil(if local { MAX_DATA_BYTES } else { target });
    let required = parts.len() - window.len() + pieces;
    if !matches!(pass, Pass::Hybrid(_) | Pass::Incremental(_)) && required > MAX_FILE_PARTS {
        return Ok(Output::Unsupported(required));
    }

    let mut work = Work::default();
    let mut bytes = Vec::with_capacity(size);
    for i in window.clone() {
        let len = cuts[i + 1] - cuts[i];
        let keep = edit.start.saturating_sub(cuts[i]).min(len);
        let resume = edit.end.saturating_sub(cuts[i]).min(len);
        if keep != 0 || resume != len {
            let data = parts[i].decode_data(old.raw(&parts[i].child)?, DRAFT)?;
            work.prior_bytes_decoded += data.as_bytes().len() as u64;
            bytes.extend_from_slice(&data.as_bytes()[..keep]);
            bytes.extend_from_slice(&data.as_bytes()[resume..]);
        }
    }
    let pos = edit.start - cuts[window.start];
    bytes.splice(pos..pos, patch);

    let scan = match (pass, old.profile.chunk_policy()) {
        (Pass::Incremental(_), Some(policy)) => Some(resume_cuts(
            policy,
            old,
            parts,
            &mut window.end,
            &mut bytes,
            &mut work,
        )?),
        (Pass::Hybrid(_), Some(policy)) => (size > policy.max).then(|| policy.scan([&bytes])),
        (Pass::Incremental(_) | Pass::Hybrid(_), _) => {
            return Err("rechunking requires a versioned chunk policy".into());
        }
        _ => None,
    };
    let pieces = scan.as_ref().map_or(pieces, |s| s.lengths.len());
    let required = parts.len() - window.len() + pieces;
    if required > MAX_FILE_PARTS {
        return Ok(Output::Unsupported(required));
    }
    let mut store = old.objects.clone();
    let mut updated = parts[..window.start].to_vec();
    let mut rest = bytes.as_slice();
    for remaining in (1..=pieces).rev() {
        // At most two surviving edges plus one patch. Divide local overflow
        // evenly, giving the extra bytes to the first pieces.
        let len = if let Some(scan) = &scan {
            scan.lengths[pieces - remaining]
        } else if local {
            rest.len().div_ceil(remaining)
        } else {
            target.min(rest.len())
        };
        let (chunk, tail) = rest
            .split_at_checked(len)
            .ok_or("cut outside edit window")?;
        let part = graph::part(&mut store, chunk)?;
        work.bytes_scanned += chunk.len() as u64;
        work.parts_encoded += 1;
        work.data_bytes_encoded += store[part.child.cid()].len() as u64;
        updated.push(part);
        rest = tail;
    }
    if !rest.is_empty()
        || scan
            .as_ref()
            .is_some_and(|s| s.bytes_scanned != bytes.len())
    {
        return Err("incomplete edit window scan".into());
    }
    updated.extend_from_slice(&parts[window.end..]);
    entry.child = work.ancestor(&mut store, &schema.multipart(updated)?)?;
    let root = work.ancestor(&mut store, &Directory::new(entries)?)?;
    Ok(Output::Written(Layout {
        graph: Graph::reachable(old.profile, root, store)?,
        work,
        replaced: cuts[window.start]..cuts[window.end],
        cutter_bytes: scan.map_or(0, |s| s.bytes_scanned),
    }))
}
