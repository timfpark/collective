//! Check every logical row, including bytes outside the timed ranges. Count
//! repeated part occurrences for reuse but charge writes only once per CID.

use std::collections::BTreeSet;

use collective_object::ObjectRef;

use super::super::fill::measure::Delta;
use super::super::identity::Nodes;
use super::super::{Checkpoint, Origin};
use super::{Edition, Error, Json, Node, Profile, REEL, object};
use crate::filesystem::DRAFT;

impl Edition {
    pub fn measure(&self, c: &Checkpoint, prior: Option<&Self>) -> Result<Json, Error> {
        let graph = &self.graph;
        let nodes = Nodes::read(graph)?;
        if nodes.files.len() + nodes.directories.len() != c.inventory.entries {
            return Err(format!("{}: wrong combined entry count", c.id).into());
        }
        let mut files = Vec::new();
        let mut inline = 0;
        let mut seen = BTreeSet::new();
        for (path, node) in c.image.entries() {
            let Node::File(content) = node else {
                if !nodes.directories.contains_key(&path) {
                    return Err(format!("{}: missing directory {path}", c.id).into());
                }
                continue;
            };
            let cid = nodes
                .files
                .get(&path)
                .ok_or_else(|| format!("missing file {path}"))?;
            let parts = &nodes.parts[&path];
            let length = content.len();
            let representation = if parts.is_empty() {
                let file = graph.file(&ObjectRef::public(cid.clone()))?;
                if file.inline_bytes() != Some(content.range(0..length).as_ref()) {
                    return Err(format!("{}: incorrect inline bytes at {path}", c.id).into());
                }
                if seen.insert(cid) && !prior.is_some_and(|old| old.graph.objects.contains_key(cid))
                {
                    inline += length as u64;
                }
                "inline"
            } else {
                let mut offset = 0;
                for part in parts {
                    let data = part.decode_data(graph.raw(&part.child)?, DRAFT)?;
                    let end = offset + data.as_bytes().len();
                    if end > length || data.as_bytes() != content.range(offset..end).as_ref() {
                        return Err(format!("{}: incorrect part at {path}:{offset}", c.id).into());
                    }
                    offset = end;
                }
                if offset != length || length <= graph.profile.file_schema().inline_limit() {
                    return Err(
                        format!("{}: incorrect combined file length at {path}", c.id).into(),
                    );
                }
                if path == REEL {
                    let count = if c.id == "parts-257" { 257 } else { 256 };
                    if parts.len() != count || parts.last().is_none_or(|p| p.length != 17) {
                        return Err("capacity witness has the wrong part count or tail".into());
                    }
                }
                if graph.profile == Profile::Combined {
                    "file-index"
                } else {
                    "flat"
                }
            };
            if !path.starts_with("item-") {
                files.push(object([
                    ("path", Json::string(&path)),
                    ("cid", Json::string(cid.to_text())),
                    ("representation", Json::string(representation)),
                    ("length", Json::uint(length as u64)),
                    ("part_count", Json::uint(parts.len() as u64)),
                    ("tail_bytes", Json::opt_uint(parts.last().map(|p| p.length))),
                    (
                        "file_levels",
                        Json::uint(1 + nodes.indexes[&path].len() as u64),
                    ),
                ]));
            }
        }

        let (build, delta, work) = if let Some(old) = prior {
            (
                "incremental",
                self.delta(old, &nodes, inline)?,
                self.edit_work(),
            )
        } else {
            let source = if matches!(c.origin, Origin::Change(..)) {
                "reimport_after_unsupported"
            } else {
                "import"
            };
            (source, Json::Null, Json::Null)
        };
        Ok(object([
            ("id", Json::string(c.id)),
            ("status", Json::string("verified")),
            ("build", Json::string(build)),
            ("root_cid", Json::string(graph.root.cid().to_text())),
            ("reachable_sha256", Json::string(graph.digest())),
            ("objects", Json::uint(graph.objects.len() as u64)),
            ("widest_directory", Json::uint(c.inventory.widest.1 as u64)),
            ("files", Json::Array(files)),
            ("delta", delta),
            ("work", work),
        ]))
    }

    fn delta(&self, old: &Self, nodes: &Nodes, inline: u64) -> Result<Json, Error> {
        let graph = &self.graph;
        let previous = Nodes::read(&old.graph)?;
        let changes = Delta::from_parts(
            Some(&old.graph),
            graph,
            previous.parts.values().flatten(),
            nodes.parts.values().flatten(),
        );
        let mut delta = changes.json();
        let Json::Object(fields) = &mut delta else {
            unreachable!()
        };
        let mut pages: BTreeSet<_> = nodes.pages.iter().collect();
        pages.extend(nodes.directories.values());
        pages.insert(graph.root.cid());
        let mut interior = BTreeSet::new();
        for entry in nodes.indexes.values().flatten().flatten() {
            interior.insert(entry.child.cid());
        }
        let new_bytes = |ids: BTreeSet<_>| {
            ids.into_iter()
                .filter(|cid| !old.graph.objects.contains_key(*cid))
                .map(|cid| graph.objects[cid].len() as u64)
                .sum()
        };
        fields.extend([
            (
                "objects_changed".into(),
                Json::uint(changes.new_unique_data_objects + changes.new_unique_metadata_objects),
            ),
            (
                "new_object_bytes".into(),
                Json::uint(changes.new_unique_data_bytes + changes.new_unique_metadata_bytes),
            ),
            ("new_inline_bytes".into(), Json::uint(inline)),
            (
                "new_metadata_bytes".into(),
                Json::uint(changes.new_unique_metadata_bytes - inline),
            ),
            ("new_directory_bytes".into(), Json::uint(new_bytes(pages))),
            (
                "new_intermediate_bytes".into(),
                Json::uint(new_bytes(interior)),
            ),
        ]);
        Ok(delta)
    }

    fn edit_work(&self) -> Json {
        let mut work = self.work.json();
        let Json::Object(fields) = &mut work else {
            unreachable!()
        };
        fields.extend([
            (
                "references_scanned".into(),
                Json::uint(self.groups.references_scanned),
            ),
            (
                "index_nodes_reused".into(),
                Json::uint(self.groups.nodes_reused),
            ),
            (
                "index_nodes_encoded".into(),
                Json::uint(self.groups.nodes_encoded),
            ),
        ]);
        work
    }
}
