//! Measure each pass against its own parent. Independently reconstruct the
//! possible aligned suffix from the encoded files; CID retention alone does
//! not tell us whether the incremental cutter actually skipped those bytes.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use super::super::chunks::Suffix;
use super::super::fill::layout::Work;
use super::super::fill::measure::{Delta, scan};
use super::{Edit, Edition, Error, Graph, Json, Layout, object};

/// The one-shot importer writes each top-level entry and the root once.
/// Charge every part occurrence, even if several encode to the same CID.
fn fresh_work(graph: &Graph) -> Result<Work, Error> {
    let (_, file) = scan(graph)?;
    let mut work = Work {
        bytes_scanned: file.byte_len(),
        ancestors_touched: 1,
        metadata_bytes_encoded: graph.raw(&graph.root)?.len() as u64,
        ..Work::default()
    };
    for part in file.parts() {
        work.parts_encoded += 1;
        work.data_bytes_encoded += graph.raw(&part.child)?.len() as u64;
    }
    for entry in graph.listing()?.entries() {
        work.ancestors_touched += 1;
        work.metadata_bytes_encoded += graph.raw(&entry.child)?.len() as u64;
    }
    Ok(work)
}

#[derive(Default)]
struct Peak {
    scanned: u64,
    decoded: u64,
    encoded: u64,
    parts: u64,
    extra: u64,
}

impl Peak {
    fn measure(&mut self, layout: &Layout, prior: &Graph, fresh: Work) -> Result<Json, Error> {
        let (Json::Object(mut row), delta) = layout.report(Some(prior))? else {
            return Err("missing layout report".into());
        };
        let (_, file) = scan(&layout.graph)?;
        let start = layout.replaced.start as u64;
        let old_end = layout.replaced.end as u64;
        let work = layout.work;
        let new_end = start + work.bytes_scanned;
        if old_end > delta.old_bytes
            || new_end > file.byte_len()
            || file.byte_len() - new_end != delta.old_bytes - old_end
        {
            return Err("edit window does not preserve the suffix length".into());
        }
        let count = file.parts().len() as u64;
        let extra = count.saturating_sub(fresh.parts_encoded);
        self.scanned = self.scanned.max(work.bytes_scanned);
        self.decoded = self.decoded.max(work.prior_bytes_decoded);
        self.encoded = self
            .encoded
            .max(work.data_bytes_encoded + work.metadata_bytes_encoded);
        self.parts = self.parts.max(count);
        self.extra = self.extra.max(extra);
        row.insert(
            "part_count_growth".into(),
            Json::uint(count.saturating_sub(delta.old_parts)),
        );
        row.insert("extra_parts_over_fresh".into(), Json::uint(extra));
        row.insert(
            "window".into(),
            object([
                ("start", Json::uint(start)),
                ("old_end", Json::uint(old_end)),
                ("new_end", Json::uint(new_end)),
                ("cutter_bytes", Json::uint(layout.cutter_bytes as u64)),
                ("prefix_bytes_skipped", Json::uint(start)),
                (
                    "suffix_bytes_skipped",
                    Json::uint(file.byte_len() - new_end),
                ),
            ]),
        );
        Ok(Json::Object(row))
    }

    fn json(&self) -> Json {
        object([
            ("bytes_scanned", Json::uint(self.scanned)),
            ("prior_bytes_decoded", Json::uint(self.decoded)),
            ("encoded_bytes", Json::uint(self.encoded)),
            ("part_count", Json::uint(self.parts)),
            ("extra_parts_over_fresh", Json::uint(self.extra)),
        ])
    }
}

#[derive(Default)]
pub(super) struct Costs {
    edits: u64,
    prefix_restarts: u64,
    realigned: u64,
    no_resync: u64,
    no_suffix: u64,
    full_scans: u64,
    full_scan_bytes: u64,
    reuse_mismatches: u64,
    local: Peak,
    draft: Peak,
    published: Peak,
}

impl Costs {
    pub fn row(
        &mut self,
        id: &str,
        checked: u64,
        edition: &Edition,
        parent: Option<(&Edition, Edit)>,
        fresh: &Graph,
    ) -> Result<Json, Error> {
        let clean = fresh_work(fresh)?;
        let published = &edition.published;
        let mut fields = BTreeMap::from([
            ("id".into(), Json::string(id)),
            ("status".into(), Json::string("verified")),
            ("requests_checked".into(), Json::uint(checked)),
            ("fresh_work".into(), clean.json()),
        ]);
        match (parent, &edition.local, &edition.draft) {
            (None, None, None) => {
                fields.insert("published".into(), published.report(None)?.0);
            }
            (Some((old, edit)), Some(local), Some(draft)) => {
                self.edits += 1;
                let prior = &old.published.graph;
                let (_, before) = scan(prior)?;
                let (_, after) = scan(&published.graph)?;
                let suffix = Suffix::between(&before, &after, edit)?;
                let skipped = before
                    .byte_len()
                    .checked_sub(published.replaced.end as u64)
                    .ok_or("publication window extends past EOF")?;
                if suffix.reused != skipped
                    || published.cutter_bytes as u64 != published.work.bytes_scanned
                {
                    self.reuse_mismatches += 1;
                }
                if skipped > 0 {
                    self.realigned += 1;
                } else if suffix.unchanged == 0 {
                    self.no_suffix += 1;
                } else {
                    self.no_resync += 1;
                }
                if published.replaced.start > 0 {
                    self.prefix_restarts += 1;
                } else if skipped == 0 {
                    self.full_scans += 1;
                    self.full_scan_bytes += published.work.bytes_scanned;
                }
                fields.insert(
                    "local".into(),
                    self.local.measure(local, old.local(), clean)?,
                );
                fields.insert(
                    "draft".into(),
                    self.draft.measure(draft, old.draft(), clean)?,
                );
                fields.insert(
                    "published".into(),
                    self.published.measure(published, prior, clean)?,
                );
                fields.insert("suffix".into(), suffix.json());
                fields.insert(
                    "total_work".into(),
                    draft.work.combined(published.work).json(),
                );
                fields.insert(
                    "publication_delta_from_draft".into(),
                    Delta::between(Some(&draft.graph), &published.graph)?.json(),
                );
            }
            _ => return Err(format!("{id}: missing or unexpected working history").into()),
        }
        Ok(Json::Object(fields))
    }

    pub fn demonstrated_reuse(&self) -> bool {
        self.prefix_restarts > 0 && self.realigned > 0 && self.reuse_mismatches == 0
    }

    pub fn summarize(&self, summary: &mut String, eligible: bool) -> Result<(), Error> {
        if !self.demonstrated_reuse() {
            writeln!(
                summary,
                "  Missing incremental reuse evidence or inconsistent scan windows"
            )?;
        }
        let verdict = if eligible {
            "eligible"
        } else {
            "comparison-only, ineligible"
        };
        writeln!(
            summary,
            "  Incremental publication: {verdict}; {} edits, {} realigned, {} without resync, {} without suffix",
            self.edits, self.realigned, self.no_resync, self.no_suffix
        )?;
        writeln!(
            summary,
            "  {} full scans ({} B); peak scanned: local {} B, hybrid {} B, publication {} B",
            self.full_scans,
            self.full_scan_bytes,
            self.local.scanned,
            self.draft.scanned,
            self.published.scanned
        )?;
        Ok(())
    }

    pub fn json(&self) -> Json {
        object([
            ("edits", Json::uint(self.edits)),
            ("prefix_restarts", Json::uint(self.prefix_restarts)),
            ("realigned", Json::uint(self.realigned)),
            ("no_resync", Json::uint(self.no_resync)),
            ("no_suffix", Json::uint(self.no_suffix)),
            ("full_scans", Json::uint(self.full_scans)),
            ("full_scan_bytes", Json::uint(self.full_scan_bytes)),
            ("reuse_mismatches", Json::uint(self.reuse_mismatches)),
            (
                "peaks",
                object([
                    ("local", self.local.json()),
                    ("draft", self.draft.json()),
                    ("published", self.published.json()),
                ]),
            ),
        ])
    }
}
