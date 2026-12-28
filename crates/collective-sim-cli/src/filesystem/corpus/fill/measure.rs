//! Compare two reachable inventories, not their allocation logs. A repeated
//! CID occupies space once but can preserve several old part occurrences.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use collective_fs::draft::file::{File, FilePart, MAX_DATA_BYTES};
use collective_object::Cid;

use super::super::graph::Graph;
use super::super::identity::parts_json;
use super::super::{Error, Json, SCAN, object};
use super::Edition;
use super::layout::{Layout, Work};

pub(in crate::filesystem::corpus) fn scan(graph: &Graph) -> Result<(Cid, File), Error> {
    let directory = graph.listing()?;
    let entry = directory.lookup(SCAN)?.ok_or("missing scan")?;
    Ok((entry.child.cid().clone(), graph.file(&entry.child)?))
}

#[derive(Default, Debug, PartialEq, Eq)]
pub(in crate::filesystem::corpus) struct Delta {
    pub old_parts: u64,
    pub old_bytes: u64,
    pub retained_cids: u64,
    pub retained_parts: u64,
    pub retained_bytes: u64,
    pub new_unique_content_bytes: u64,
    pub new_unique_data_objects: u64,
    pub new_unique_data_bytes: u64,
    pub new_unique_metadata_objects: u64,
    pub new_unique_metadata_bytes: u64,
}

impl Delta {
    pub fn between(prior: Option<&Graph>, graph: &Graph) -> Result<Self, Error> {
        let old = prior.map(scan).transpose()?;
        let (_, file) = scan(graph)?;
        Ok(Self::from_parts(
            prior,
            graph,
            old.iter().flat_map(|(_, file)| file.parts()),
            file.parts(),
        ))
    }

    pub fn from_parts<'a>(
        prior: Option<&Graph>,
        graph: &Graph,
        before: impl IntoIterator<Item = &'a FilePart>,
        after: impl IntoIterator<Item = &'a FilePart>,
    ) -> Self {
        let mut delta = Self::default();
        let mut remaining = BTreeMap::new();
        for part in before {
            *remaining.entry(part.child.cid().clone()).or_insert(0) += 1;
            delta.old_parts += 1;
            delta.old_bytes += part.length;
        }
        let mut data = BTreeSet::new();
        for part in after {
            let cid = part.child.cid();
            if data.insert(cid) {
                if remaining.contains_key(cid) {
                    delta.retained_cids += 1;
                } else {
                    delta.new_unique_content_bytes += part.length;
                }
            }
            if let Some(count) = remaining.get_mut(cid)
                && *count > 0
            {
                *count -= 1;
                delta.retained_parts += 1;
                delta.retained_bytes += part.length;
            }
        }
        // Other nodes (including inline files) are charged as metadata here.
        for (cid, bytes) in &graph.objects {
            if prior.is_some_and(|old| old.objects.contains_key(cid)) {
                continue;
            }
            if data.contains(cid) {
                delta.new_unique_data_objects += 1;
                delta.new_unique_data_bytes += bytes.len() as u64;
            } else {
                delta.new_unique_metadata_objects += 1;
                delta.new_unique_metadata_bytes += bytes.len() as u64;
            }
        }
        delta
    }

    pub(in crate::filesystem::corpus) fn json(&self) -> Json {
        object([
            ("old_parts", Json::uint(self.old_parts)),
            ("old_bytes", Json::uint(self.old_bytes)),
            ("retained_cids", Json::uint(self.retained_cids)),
            ("retained_parts", Json::uint(self.retained_parts)),
            ("retained_bytes", Json::uint(self.retained_bytes)),
            (
                "new_unique_content_bytes",
                Json::uint(self.new_unique_content_bytes),
            ),
            (
                "new_unique_data_bytes",
                Json::uint(self.new_unique_data_bytes),
            ),
            (
                "new_unique_metadata_bytes",
                Json::uint(self.new_unique_metadata_bytes),
            ),
        ])
    }
}

impl Work {
    pub(in crate::filesystem::corpus) fn combined(mut self, other: Self) -> Self {
        self.prior_bytes_decoded += other.prior_bytes_decoded;
        self.bytes_scanned += other.bytes_scanned;
        self.parts_encoded += other.parts_encoded;
        self.data_bytes_encoded += other.data_bytes_encoded;
        self.ancestors_touched += other.ancestors_touched;
        self.metadata_bytes_encoded += other.metadata_bytes_encoded;
        self
    }

    pub(in crate::filesystem::corpus) fn json(&self) -> Json {
        object([
            ("prior_bytes_decoded", Json::uint(self.prior_bytes_decoded)),
            ("bytes_scanned", Json::uint(self.bytes_scanned)),
            ("parts_encoded", Json::uint(self.parts_encoded)),
            ("data_bytes_encoded", Json::uint(self.data_bytes_encoded)),
            ("ancestors_touched", Json::uint(self.ancestors_touched)),
            (
                "metadata_bytes_encoded",
                Json::uint(self.metadata_bytes_encoded),
            ),
        ])
    }
}

pub(in crate::filesystem::corpus) fn part_bytes(mut sizes: Vec<u64>) -> Result<Json, Error> {
    if sizes.is_empty() {
        return Err("expected multipart scan".into());
    }
    sizes.sort_unstable();
    let percentile = |p: usize| Json::uint(sizes[(p * sizes.len()).div_ceil(100) - 1]);
    Ok(object([
        ("min", Json::uint(sizes[0])),
        ("median", percentile(50)),
        ("p95", percentile(95)),
        ("max", percentile(100)),
    ]))
}

impl Layout {
    pub(in crate::filesystem::corpus) fn report(
        &self,
        prior: Option<&Graph>,
    ) -> Result<(Json, Delta), Error> {
        let graph = &self.graph;
        let delta = Delta::between(prior, graph)?;
        let (cid, file) = scan(graph)?;
        let sizes: Vec<_> = file.parts().iter().map(|part| part.length).collect();
        let bound = MAX_DATA_BYTES as u64;
        let count = sizes.len() as u64;
        let mergeable = sizes.windows(2).filter(|w| w[0] + w[1] <= bound).count();
        let fixed = graph.profile.fixed_parts(usize::try_from(file.byte_len())?);
        let json = object([
            ("root_cid", Json::string(graph.root.cid().to_text())),
            ("file_cid", Json::string(cid.to_text())),
            ("reachable_sha256", Json::string(graph.digest())),
            (
                "reachable_raw_bytes",
                Json::uint(graph.objects.values().map(|b| b.len() as u64).sum()),
            ),
            ("parts", parts_json(file.parts())),
            ("part_count", Json::uint(count)),
            ("part_bytes", part_bytes(sizes)?),
            (
                "fragmentation",
                object([
                    ("fixed_part_count", Json::uint(fixed as u64)),
                    (
                        "extra_parts_over_minimum",
                        Json::uint(count - file.byte_len().div_ceil(bound)),
                    ),
                    (
                        "unused_capacity_bytes",
                        Json::uint(count * bound - file.byte_len()),
                    ),
                    ("mergeable_pairs", Json::uint(mergeable as u64)),
                ]),
            ),
            ("delta", delta.json()),
            (
                "work",
                if prior.is_some() {
                    self.work.json()
                } else {
                    Json::Null
                },
            ),
        ]);
        Ok((json, delta))
    }
}

impl Edition {
    pub fn total_work(&self) -> Work {
        let work = self.published.work;
        self.draft
            .as_ref()
            .map_or(work, |draft| work.combined(draft.work))
    }

    pub(super) fn report(
        &self,
        id: &str,
        parent: Option<&Self>,
        checked: u64,
        summary: &mut String,
    ) -> Result<Json, Error> {
        let (published, after) = self.published.report(parent.map(|p| &p.published.graph))?;
        let draft = self
            .draft
            .as_ref()
            .map(|d| d.report(parent.map(Self::working)))
            .transpose()?;
        let from_draft = match &self.draft {
            Some(d) => Delta::between(Some(&d.graph), &self.published.graph)?.json(),
            None => Json::Null,
        };
        let total = if parent.is_some() {
            let edited = draft.as_ref().map_or(&after, |(_, delta)| delta);
            let edit = self.draft.as_ref().unwrap_or(&self.published);
            let total = self.total_work();
            writeln!(
                summary,
                "  {id}: retained {} of {} B at edit, {} B published; scanned {} + {} B",
                edited.retained_bytes,
                edited.old_bytes,
                after.retained_bytes,
                edit.work.bytes_scanned,
                total.bytes_scanned - edit.work.bytes_scanned,
            )?;
            total.json()
        } else {
            Json::Null
        };
        Ok(object([
            ("id", Json::string(id)),
            ("status", Json::string("verified")),
            ("requests_checked", Json::uint(checked)),
            ("draft", draft.map_or(Json::Null, |(json, _)| json)),
            ("publication_delta_from_draft", from_draft),
            ("published", published),
            ("total_work", total),
        ]))
    }
}
