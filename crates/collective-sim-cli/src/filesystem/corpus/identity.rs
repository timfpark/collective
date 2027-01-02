//! Compare only histories of the same public logical image and policy. Decode
//! ordered references for diagnosis; hashes of the inventory are not evidence
//! of byte equality.

use std::collections::BTreeMap;
use std::ops::Range;

use collective_fs::draft::catalog::Layout;
use collective_fs::draft::directory::{EntryKind, MAX_ENTRIES};
use collective_fs::draft::file::FilePart;
use collective_fs::draft::file_index::IndexEntry;
use collective_object::Cid;
use sha2::{Digest, Sha256};

use super::graph::{Graph, Profile};
use super::{Case, DATA_SEED, Error, Json, combined, object};

#[derive(Default)]
pub(super) struct Nodes {
    pub parts: BTreeMap<String, Vec<FilePart>>,
    pub indexes: BTreeMap<String, Vec<Vec<IndexEntry>>>,
    pub files: BTreeMap<String, Cid>,
    pub directories: BTreeMap<String, Cid>,
    pub pages: Vec<Cid>,
    /// Name count and preorder page range for each directory, including root.
    pub catalogs: BTreeMap<String, (usize, Range<usize>)>,
}

impl Nodes {
    pub fn read(graph: &Graph) -> Result<Self, Error> {
        let mut nodes = Self::default();
        if graph.profile.page_capacity().is_some() {
            let index = graph.directory(&graph.root)?;
            nodes.pages = index
                .entries()
                .iter()
                .map(|e| e.child.cid().clone())
                .collect();
        }
        let mut pending = vec![(String::new(), graph.root.clone())];
        while let Some((parent, reference)) = pending.pop() {
            let entries = if graph.profile.catalog_layout().is_some() {
                let directory = combined::Directory::load(graph, &reference)?;
                if graph.profile.catalog_layout() == Some(Layout::Adaptive)
                    && (directory.pages.len() == 1) != (directory.entries.len() <= MAX_ENTRIES)
                {
                    return Err(format!("noncanonical adaptive directory at '{parent}'").into());
                }
                let start = nodes.pages.len();
                nodes.pages.extend(directory.pages);
                if matches!(graph.profile, Profile::Catalog(_)) {
                    nodes.catalogs.insert(
                        parent.clone(),
                        (directory.entries.len(), start..nodes.pages.len()),
                    );
                }
                directory.entries
            } else if parent.is_empty() {
                graph.listing()?.entries().to_vec()
            } else {
                graph.directory(&reference)?.entries().to_vec()
            };
            for entry in entries {
                let path = if parent.is_empty() {
                    entry.name.clone()
                } else {
                    format!("{parent}/{}", entry.name)
                };
                let child = &entry.child;
                match entry.kind {
                    EntryKind::File => {
                        let file = graph.file_layout(child)?;
                        nodes.parts.insert(path.clone(), file.parts);
                        nodes.indexes.insert(path.clone(), file.levels);
                        nodes.files.insert(path, child.cid().clone());
                    }
                    EntryKind::Directory => {
                        nodes.directories.insert(path.clone(), child.cid().clone());
                        pending.push((path, entry.child));
                    }
                }
            }
        }
        Ok(nodes)
    }
}

fn first_key<'a, K: Ord, V: PartialEq>(
    left: &'a BTreeMap<K, V>,
    right: &'a BTreeMap<K, V>,
) -> Option<&'a K> {
    left.keys()
        .chain(right.keys())
        .filter(|k| left.get(k) != right.get(k))
        .min()
}

fn first_index<T: PartialEq>(left: &[T], right: &[T]) -> usize {
    left.iter().zip(right).take_while(|(a, b)| a == b).count()
}

fn cid_json(cid: Option<&Cid>) -> Json {
    cid.map_or(Json::Null, |v| Json::string(v.to_text()))
}

pub(super) fn parts_json(parts: &[FilePart]) -> Json {
    Json::Array(
        parts
            .iter()
            .map(|part| {
                object([
                    ("length", Json::uint(part.length)),
                    ("cid", Json::string(part.child.cid().to_text())),
                ])
            })
            .collect(),
    )
}

pub(super) fn ordered_parts_sha256(parts: &[FilePart]) -> Json {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update(part.length.to_be_bytes());
        hash.update(part.child.cid().as_canonical_bytes());
    }
    Json::string(format!("{:x}", hash.finalize()))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Difference {
    FileParts,
    DirectoryPages,
    Other,
}

pub(super) struct Comparison {
    pub failure: Option<(Difference, String)>,
    pub evidence: Json,
}

#[derive(Default)]
pub(super) struct Gate {
    pub comparisons: Vec<Json>,
    pub failures: Vec<String>,
}

impl Gate {
    pub fn check(
        &mut self,
        case: Case,
        left: (&str, &Graph),
        right: (&str, &Graph),
    ) -> Result<Option<Difference>, Error> {
        self.check_with_seed(case, DATA_SEED, left, right)
    }

    pub fn check_with_seed(
        &mut self,
        case: Case,
        data_seed: u64,
        left: (&str, &Graph),
        right: (&str, &Graph),
    ) -> Result<Option<Difference>, Error> {
        let check = compare_with_seed(case, data_seed, left, right)?;
        self.comparisons.push(check.evidence);
        Ok(check.failure.map(|(kind, reason)| {
            self.failures.push(reason);
            kind
        }))
    }

    pub fn independent(&self) -> bool {
        self.failures.is_empty() && !self.comparisons.is_empty()
    }
}

impl Comparison {
    pub fn require_match(self) -> Result<(), Error> {
        match self.failure {
            None => Ok(()),
            Some((_, reason)) => Err(format!("{reason}; comparison-only, ineligible").into()),
        }
    }
}

/// The hard gate shared by small diagnostic trees and streaming catalogs.
/// Compare the actual reachable bytes, never a digest or just the roots.
pub(super) fn exact<P: PartialEq>(
    left: &Graph<P>,
    right: &Graph<P>,
) -> Result<(bool, bool), Error> {
    if left.profile != right.profile {
        return Err("different public policies are not an identity comparison".into());
    }
    Ok((left.root == right.root, left.objects == right.objects))
}

pub(super) fn compare(
    case: Case,
    left: (&str, &Graph),
    right: (&str, &Graph),
) -> Result<Comparison, Error> {
    compare_with_seed(case, DATA_SEED, left, right)
}

/// Check each layer independently, even when an earlier layer already
/// differs. Name a differing part or interior node before its changed ancestors.
pub(super) fn compare_with_seed(
    case: Case,
    data_seed: u64,
    (left_name, left): (&str, &Graph),
    (right_name, right): (&str, &Graph),
) -> Result<Comparison, Error> {
    let (root_equal, reachable_equal) = exact(left, right)?;
    let inspect = |name: &str, graph: &Graph| {
        Nodes::read(graph).map_err(|e| {
            format!(
                "{} seed {data_seed} {} {name} {}: invalid snapshot: {e}; comparison-only, ineligible",
                case.name(),
                graph.profile.id(),
                graph.root.cid()
            )
        })
    };
    let a = inspect(left_name, left)?;
    let b = inspect(right_name, right)?;
    let parts_equal = a.parts == b.parts;
    let indexes_equal = a.indexes == b.indexes;
    let files_equal = a.files == b.files && indexes_equal;
    let pages_equal = a.pages == b.pages;
    let directories_equal = a.directories == b.directories && pages_equal;

    let first = if parts_equal && files_equal && directories_equal && root_equal && reachable_equal
    {
        None
    } else if let Some(path) = first_key(&a.parts, &b.parts)
        && let (Some(x), Some(y)) = (a.parts.get(path), b.parts.get(path))
    {
        Some((
            path.as_str(),
            format!("part[{}]", first_index(x, y)),
            parts_json(x),
            parts_json(y),
        ))
    } else if let Some(path) = first_key(&a.indexes, &b.indexes)
        && let (Some(x), Some(y)) = (a.indexes.get(path), b.indexes.get(path))
    {
        let level = first_index(x, y);
        let left = x.get(level).map_or(&[][..], Vec::as_slice);
        let right = y.get(level).map_or(&[][..], Vec::as_slice);
        let index = first_index(left, right);
        Some((
            path.as_str(),
            format!("file_index[{}][{index}]", level + 1),
            cid_json(left.get(index).map(|e| e.child.cid())),
            cid_json(right.get(index).map(|e| e.child.cid())),
        ))
    } else if let Some(path) = first_key(&a.files, &b.files) {
        Some((
            path.as_str(),
            "file".into(),
            cid_json(a.files.get(path)),
            cid_json(b.files.get(path)),
        ))
    } else if let Some(path) = first_key(&a.directories, &b.directories) {
        Some((
            path.as_str(),
            "directory".into(),
            cid_json(a.directories.get(path)),
            cid_json(b.directories.get(path)),
        ))
    } else if !pages_equal {
        let i = first_index(&a.pages, &b.pages);
        Some((
            "",
            format!("directory_page[{i}]"),
            cid_json(a.pages.get(i)),
            cid_json(b.pages.get(i)),
        ))
    } else if !root_equal {
        Some(("", "root".into(), Json::Null, Json::Null))
    } else {
        let cid =
            first_key(&left.objects, &right.objects).ok_or("unexplained identity mismatch")?;
        Some(("", format!("raw[{cid}]"), Json::Null, Json::Null))
    };
    let profile = left.profile.id();
    let left_root = left.root.cid().to_text();
    let right_root = right.root.cid().to_text();
    let failure = first.as_ref().map(|(path, node, ..)| {
        let kind = if !root_equal && !reachable_equal && !parts_equal && !files_equal {
            Difference::FileParts
        } else if !root_equal && !reachable_equal && !pages_equal && parts_equal && files_equal
            && a.directories == b.directories
        {
            Difference::DirectoryPages
        } else {
            Difference::Other
        };
        let location = if path.is_empty() { "root" } else { path };
        let reason = format!(
            "{} seed {data_seed} {profile}: {left_name} {left_root} vs {right_name} {right_root}: first difference at {location} {node}",
            case.name(),
        );
        (kind, reason)
    });
    let difference = first.map_or(Json::Null, |(path, node, x, y)| {
        object([
            ("path", Json::string(path)),
            ("node", Json::string(node)),
            ("left", x),
            ("right", y),
        ])
    });
    let bytes =
        |graph: &Graph| Json::uint(graph.objects.values().map(|raw| raw.len() as u64).sum());
    let mut evidence = object([
        ("left_history", Json::string(left_name)),
        ("right_history", Json::string(right_name)),
        ("left_root", Json::string(left_root)),
        ("right_root", Json::string(right_root)),
        ("left_raw_bytes", bytes(left)),
        ("right_raw_bytes", bytes(right)),
        ("root_equal", Json::Bool(root_equal)),
        ("ordered_parts_equal", Json::Bool(parts_equal)),
        ("file_nodes_equal", Json::Bool(files_equal)),
        ("directory_nodes_equal", Json::Bool(directories_equal)),
        ("reachable_bytes_equal", Json::Bool(reachable_equal)),
        ("first_difference", difference),
    ]);
    if matches!(
        case,
        Case::Trees
            | Case::Combined
            | Case::Catalogs
            | Case::Manifests
            | Case::Parallel
            | Case::Batch
    ) && let Json::Object(fields) = &mut evidence
    {
        fields.insert("file_index_levels_equal".into(), Json::Bool(indexes_equal));
        if matches!(
            case,
            Case::Combined | Case::Catalogs | Case::Manifests | Case::Parallel | Case::Batch
        ) {
            fields.insert("directory_pages_equal".into(), Json::Bool(pages_equal));
        }
    }
    Ok(Comparison { failure, evidence })
}
