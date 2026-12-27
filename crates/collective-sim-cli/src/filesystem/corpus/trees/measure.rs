//! Count churn in the reachable map once per CID. The work to produce that
//! map is separate, including repeated leaf encodes and regrouping scans.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use collective_fs::draft::file_index::BuildWork;
use sha2::{Digest, Sha256};

use super::{Edition, Error, Json, Leaves, object};

#[derive(Default)]
struct Tally {
    count: u64,
    bytes: u64,
    new_count: u64,
    new_bytes: u64,
}

impl Tally {
    fn add(&mut self, bytes: u64, new: bool) {
        self.count += 1;
        self.bytes += bytes;
        if new {
            self.new_count += 1;
            self.new_bytes += bytes;
        }
    }
}

impl Edition {
    fn work(&self, leaves: &Leaves, directories: &Tally) -> Result<Json, Error> {
        let work = match &self.index {
            Some(tree) => tree.work(),
            None => BuildWork {
                references_scanned: leaves.parts.len() as u64,
                groups: 1,
                nodes_reused: 0,
                nodes_encoded: 1,
                bytes_encoded: self.graph.raw(&self.file)?.len() as u64,
            },
        };
        Ok(object([
            ("content_bytes_scanned", Json::uint(leaves.scanned)),
            ("leaves_encoded", Json::uint(leaves.encoded)),
            ("data_bytes_encoded", Json::uint(leaves.encoded_bytes)),
            ("references_scanned", Json::uint(work.references_scanned)),
            ("file_groups", Json::uint(work.groups)),
            ("file_nodes_reused", Json::uint(work.nodes_reused)),
            ("file_nodes_encoded", Json::uint(work.nodes_encoded)),
            ("file_bytes_encoded", Json::uint(work.bytes_encoded)),
            ("directories_encoded", Json::uint(directories.count)),
            ("directory_bytes_encoded", Json::uint(directories.bytes)),
        ]))
    }

    pub(super) fn measure(
        &self,
        id: &str,
        leaves: &Leaves,
        parent: Option<&Self>,
        fresh: (&Self, &Leaves),
        text: &mut String,
    ) -> Result<Json, Error> {
        let mut ordered = Sha256::new();
        let mut data = BTreeSet::new();
        for part in &leaves.parts {
            ordered.update(part.length.to_be_bytes());
            ordered.update(part.child.cid().as_canonical_bytes());
            data.insert(part.child.cid());
        }
        let layout = self.graph.file_layout(&self.file)?;
        let interior: BTreeSet<_> = layout
            .levels
            .iter()
            .flatten()
            .map(|e| e.child.cid())
            .collect();
        let mut payload = Tally::default();
        let mut indexes = Tally::default();
        let mut file = Tally::default();
        let mut directories = Tally::default();
        for (cid, raw) in &self.graph.objects {
            let tally = if data.contains(cid) {
                &mut payload
            } else if cid == self.file.cid() {
                &mut file
            } else if interior.contains(cid) {
                &mut indexes
            } else {
                &mut directories
            };
            tally.add(
                raw.len() as u64,
                parent.is_some_and(|p| !p.graph.objects.contains_key(cid)),
            );
        }
        let metadata = file.bytes + indexes.bytes + directories.bytes;
        let delta = if parent.is_some() {
            let new_metadata = file.new_bytes + indexes.new_bytes + directories.new_bytes;
            writeln!(
                text,
                "  {id}: new intermediate nodes {} ({} B), total metadata {} B, data {} B",
                indexes.new_count, indexes.new_bytes, new_metadata, payload.new_bytes
            )?;
            object([
                ("new_data_objects", Json::uint(payload.new_count)),
                ("new_data_bytes", Json::uint(payload.new_bytes)),
                ("new_intermediate_nodes", Json::uint(indexes.new_count)),
                ("new_intermediate_bytes", Json::uint(indexes.new_bytes)),
                ("new_file_root_bytes", Json::uint(file.new_bytes)),
                ("new_directory_bytes", Json::uint(directories.new_bytes)),
                ("new_metadata_bytes", Json::uint(new_metadata)),
            ])
        } else {
            Json::Null
        };
        let widths = layout
            .levels
            .iter()
            .map(|v| Json::uint(v.len() as u64))
            .chain([Json::uint(1)])
            .collect();
        Ok(object([
            ("id", Json::string(id)),
            ("status", Json::string("verified")),
            ("root_cid", Json::string(self.graph.root.cid().to_text())),
            ("file_cid", Json::string(self.file.cid().to_text())),
            ("reachable_sha256", Json::string(self.graph.digest())),
            ("part_count", Json::uint(leaves.parts.len() as u64)),
            (
                "ordered_parts_sha256",
                Json::string(format!("{:x}", ordered.finalize())),
            ),
            ("file_level_widths", Json::Array(widths)),
            ("intermediate_nodes", Json::uint(indexes.count)),
            ("intermediate_bytes", Json::uint(indexes.bytes)),
            ("metadata_bytes", Json::uint(metadata)),
            ("data_bytes", Json::uint(payload.bytes)),
            ("delta", delta),
            ("work", self.work(leaves, &directories)?),
            ("fresh_work", fresh.0.work(fresh.1, &directories)?),
        ]))
    }
}
