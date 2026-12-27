//! The editor sees only the old graph and the splice. Publication is a
//! separate pass over the encoded draft, never a copy of the clean oracle.

use std::ops::Range;

use collective_fs::draft::EncodeEntity;
use collective_fs::draft::directory::{Directory, EntryKind};
use collective_fs::draft::file::{File, MAX_DATA_BYTES, MAX_FILE_PARTS, MAX_INLINE_BYTES};
use collective_object::ObjectRef;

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
    fn ancestor(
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
}

pub(super) enum Pass {
    Fixed(Edit),
    Local(Edit),
    Publish,
}

impl Pass {
    fn splice(self) -> Result<(Range<usize>, Vec<u8>), Error> {
        let change = match self {
            Self::Publish => return Ok((0..0, Vec::new())),
            Self::Fixed(change) | Self::Local(change) => change,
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
/// zero and EOF) consumes no existing part. Otherwise include both edges
/// of the splice, but never propagate an overflow into the suffix.
fn local_window(
    cuts: &[usize],
    edit: &Range<usize>,
    inserted: usize,
    target: usize,
) -> Range<usize> {
    let mut first = cuts.partition_point(|&cut| cut <= edit.start) - 1;
    let mut end = cuts.partition_point(|&cut| cut < edit.end);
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

pub(super) enum Output {
    Written(Layout),
    Unsupported(usize),
}

pub(super) fn rewrite(old: &Graph, pass: Pass) -> Result<Output, Error> {
    let local = matches!(pass, Pass::Local(_));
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
    if file.parts().is_empty() || length - edit.len() + patch.len() <= MAX_INLINE_BYTES {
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
    let window = if local {
        local_window(&cuts, &edit, patch.len(), target)
    } else {
        0..parts.len()
    };
    let size = cuts[window.end] - cuts[window.start] - edit.len() + patch.len();
    let pieces = size.div_ceil(if local { MAX_DATA_BYTES } else { target });
    let required = parts.len() - window.len() + pieces;
    if required > MAX_FILE_PARTS {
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

    let mut store = old.objects.clone();
    let mut updated = parts[..window.start].to_vec();
    let mut rest = bytes.as_slice();
    for remaining in (1..=pieces).rev() {
        // At most two surviving edges plus one patch. Divide local overflow
        // evenly, giving the extra bytes to the first pieces.
        let len = if local {
            rest.len().div_ceil(remaining)
        } else {
            target.min(rest.len())
        };
        let (chunk, tail) = rest.split_at(len);
        let part = graph::part(&mut store, chunk)?;
        work.bytes_scanned += chunk.len() as u64;
        work.parts_encoded += 1;
        work.data_bytes_encoded += store[part.child.cid()].len() as u64;
        updated.push(part);
        rest = tail;
    }
    updated.extend_from_slice(&parts[window.end..]);
    entry.child = work.ancestor(&mut store, &File::from_parts(updated)?)?;
    let root = work.ancestor(&mut store, &Directory::new(entries)?)?;
    Ok(Output::Written(Layout {
        graph: Graph::reachable(old.profile, root, store)?,
        work,
    }))
}
