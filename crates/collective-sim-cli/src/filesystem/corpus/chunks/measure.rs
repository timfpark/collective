//! Suffix reuse is positional, not a set intersection. In a constant file
//! many old CIDs can survive a shift without a single boundary realigning.

use std::fmt::Write as _;

use collective_fs::draft::file::File;

use super::super::Edit;
use super::super::fill::measure::{Delta, part_bytes};
use super::super::identity::parts_json;
use super::{Edition, Error, Graph, Json, Profile, SCAN, object, scan, sizes};

pub(in crate::filesystem::corpus) struct Suffix {
    pub unchanged: u64,
    pub reused: u64,
    parts: u64,
}

impl Suffix {
    pub fn between(before: &File, after: &File, edit: Edit) -> Result<Self, Error> {
        let Edit::Splice {
            path: SCAN,
            offset,
            remove,
            insert,
            copies,
        } = edit
        else {
            return Err("chunk comparison requires a splice of the scan".into());
        };
        let unchanged = before
            .byte_len()
            .checked_sub(offset as u64 + remove as u64)
            .ok_or("splice past EOF")?;
        if after.byte_len() != offset as u64 + (insert.len() * copies) as u64 + unchanged {
            return Err("inconsistent suffix length".into());
        }
        // Each cut resets the fingerprint. From the first shared cut in
        // unchanged bytes, every subsequent length and CID must match.
        let mut reused = 0;
        let mut parts = 0;
        for (a, b) in before.parts().iter().rev().zip(after.parts().iter().rev()) {
            if a != b || reused + a.length > unchanged {
                break;
            }
            reused += a.length;
            parts += 1;
        }
        Ok(Self {
            unchanged,
            reused,
            parts,
        })
    }

    fn distance(&self) -> Option<u64> {
        (self.reused != 0).then_some(self.unchanged - self.reused)
    }

    pub fn json(&self) -> Json {
        let status = if self.unchanged == 0 {
            "no_suffix"
        } else if self.reused == 0 {
            "no_resync"
        } else {
            "realigned"
        };
        object([
            ("status", Json::string(status)),
            ("unchanged_bytes", Json::uint(self.unchanged)),
            ("bytes_until_resync", Json::opt_uint(self.distance())),
            ("reused_bytes", Json::uint(self.reused)),
            ("reused_parts", Json::uint(self.parts)),
        ])
    }
}

pub(super) fn row(
    id: &str,
    graph: &Graph,
    edition: &Edition,
    parent: Option<(&Graph, Edit)>,
    checked: u64,
    summary: &mut String,
) -> Result<Json, Error> {
    let cuts = &edition.cuts;
    let prior = parent.map(|(prior, _)| prior);
    let mut delta = Delta::between(prior, graph)?;
    let (cid, file) = scan(graph)?;
    let sizing = matches!(graph.profile, Profile::Sizes(..));
    let mut new_inline = 0;
    if sizing {
        new_inline = sizes::new_inline_bytes(prior, graph)?;
        delta.new_unique_metadata_bytes -= new_inline;
    }
    let count = file.parts().len() as u64;
    let (mean, distribution) = if file.inline_bytes().is_some() {
        write!(summary, "  {id}: inline")?;
        (Json::Null, Json::Null)
    } else {
        let distribution = part_bytes(file.parts().iter().map(|p| p.length).collect())?;
        let mean = file.byte_len() as f64 / count as f64;
        write!(summary, "  {id}: {count} parts, mean {mean:.1} B")?;
        if !sizing {
            write!(summary, ", scanned {} B", cuts.bytes_scanned)?;
        }
        (Json::float(mean), distribution)
    };
    let suffix = if let Some((prior, edit)) = parent {
        let (_, before) = scan(prior)?;
        let suffix = Suffix::between(&before, &file, edit)?;
        match suffix.distance() {
            Some(n) => write!(
                summary,
                ", realigned after {n} B, reused {} B of suffix",
                suffix.reused
            )?,
            None if suffix.unchanged == 0 => write!(summary, ", no suffix")?,
            None => write!(summary, ", no resync")?,
        }
        suffix.json()
    } else {
        Json::Null
    };
    if sizing {
        if let Some(scanned) = edition.publication_scan {
            write!(
                summary,
                ", cutter {scanned} B vs {} B fresh",
                cuts.bytes_scanned
            )?;
        }
        write!(summary, ", new {new_inline} B inline")?;
    }
    writeln!(
        summary,
        ", new {} B data + {} B metadata",
        delta.new_unique_data_bytes, delta.new_unique_metadata_bytes
    )?;
    let mut row = object([
        ("id", Json::string(id)),
        ("status", Json::string("verified")),
        ("requests_checked", Json::uint(checked)),
        ("root_cid", Json::string(graph.root.cid().to_text())),
        ("file_cid", Json::string(cid.to_text())),
        ("reachable_sha256", Json::string(graph.digest())),
        (
            if sizing {
                "fresh_scan_bytes"
            } else {
                "bytes_scanned"
            },
            Json::uint(cuts.bytes_scanned as u64),
        ),
        ("forced_cuts", Json::uint(cuts.forced_cuts as u64)),
        ("parts", parts_json(file.parts())),
        ("part_count", Json::uint(count)),
        ("mean_part_bytes", mean),
        ("part_bytes", distribution),
        ("suffix", suffix),
        (
            "new_unique_data_objects",
            Json::uint(delta.new_unique_data_objects),
        ),
        (
            "new_unique_metadata_objects",
            Json::uint(delta.new_unique_metadata_objects),
        ),
        ("delta", delta.json()),
    ]);
    if sizing && let Json::Object(fields) = &mut row {
        let inline = file.inline_bytes().map_or(0, |b| b.len() as u64);
        fields.extend([
            ("file_bytes".into(), Json::uint(file.byte_len())),
            ("inline".into(), Json::Bool(file.inline_bytes().is_some())),
            ("inline_payload_bytes".into(), Json::uint(inline)),
            (
                "file_metadata_bytes".into(),
                Json::uint(graph.objects[&cid].len() as u64 - inline),
            ),
            ("new_unique_inline_bytes".into(), Json::uint(new_inline)),
            (
                "publication_scan_bytes".into(),
                Json::opt_uint(edition.publication_scan.map(|n| n as u64)),
            ),
        ]);
    }
    Ok(row)
}
