//! The clean writer sees only final logical rows. The editor sees only the
//! previous reachable graph and one change. Never seed the next edit with
//! the clean writer's output, or compare just the two inventories' hashes.

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_fs::draft::catalog::{Edit, Layout, Reader};
use collective_fs::draft::directory::{DirectoryEntry, EntryKind};
use collective_object::{EncodedObject, ObjectRef};
use collective_storage::LocalStoreError;

use super::{
    Catalog, DRAFT, Error, Goal, Graph, Image, Json, Node, Objects, Probe, Profile, Publication,
    Source, Update, flat, identity, join, object, split, work_json,
};

type Snapshot = Graph<Layout>;
type Row = (String, Node);

pub(in crate::filesystem::corpus) fn store_batch(
    store: &mut Objects,
    batch: Vec<EncodedObject>,
) -> Result<ObjectRef, Error> {
    let root = batch.last().ok_or("empty directory batch")?.public_ref();
    for object in batch {
        let (cid, raw) = object.into_parts();
        store.entry(cid).or_insert_with(|| raw.into());
    }
    Ok(root)
}

pub(in crate::filesystem::corpus) fn build(
    layout: Layout,
    rows: impl Iterator<Item = Row>,
    reverse: bool,
) -> Result<Snapshot, Error> {
    if layout == Layout::Flat && !reverse {
        let graph = flat::build(rows)?;
        return Ok(Graph {
            profile: layout,
            root: graph.root,
            objects: graph.objects,
        });
    }
    build_with(
        layout,
        layout,
        rows,
        reverse,
        |store, name, node| Profile::Flat.entry(store, name, node),
        store_batch,
    )
}

pub(in crate::filesystem::corpus) fn build_with<P: Copy + Into<Profile>>(
    profile: P,
    layout: Layout,
    rows: impl Iterator<Item = Row>,
    reverse: bool,
    file: impl FnMut(&mut Objects, String, Node) -> Result<DirectoryEntry, Error>,
    mut pages: impl FnMut(&mut Objects, Vec<EncodedObject>) -> Result<ObjectRef, Error>,
) -> Result<Graph<P>, Error> {
    let mut store = Objects::new();
    let root = assemble(&mut store, rows, reverse, file, |store, entries| {
        pages(store, layout.encode(entries, DRAFT)?)
    })?;
    Graph::reachable(profile, root, store)
}

pub(in crate::filesystem::corpus) fn assemble(
    store: &mut Objects,
    rows: impl Iterator<Item = Row>,
    reverse: bool,
    mut file: impl FnMut(&mut Objects, String, Node) -> Result<DirectoryEntry, Error>,
    mut directory: impl FnMut(&mut Objects, Vec<DirectoryEntry>) -> Result<ObjectRef, Error>,
) -> Result<ObjectRef, Error> {
    let mut directories = BTreeMap::from([(String::new(), Vec::new())]);
    for (path, node) in rows {
        let (parent, name) = split(&path);
        match node {
            Node::Directory => {
                directories.entry(path).or_default();
            }
            Node::File(_) => {
                let entry = file(store, name.into(), node)?;
                directories.entry(parent.into()).or_default().push(entry);
            }
        }
    }
    // Every path sorts after its parent. Encode children before their names.
    while let Some((path, mut entries)) = directories.pop_last() {
        if reverse {
            entries.reverse();
        }
        let child = directory(store, entries)?;
        if path.is_empty() {
            return Ok(child);
        }
        let (parent, name) = split(&path);
        directories
            .entry(parent.into())
            .or_default()
            .push(DirectoryEntry {
                name: name.into(),
                kind: EntryKind::Directory,
                child,
            });
    }
    Err("missing filesystem root".into())
}

fn require_match(fresh: &Snapshot, edited: &Snapshot) -> Result<(), Error> {
    let (root, bytes) = identity::exact(fresh, edited)?;
    if !root || !bytes {
        return Err(format!(
            "fresh {} vs edited {}: root_equal={root}, reachable_bytes_equal={bytes}",
            fresh.root.cid(),
            edited.root.cid()
        )
        .into());
    }
    Ok(())
}

pub(in crate::filesystem::corpus) enum Change<'a> {
    Insert(&'a str, &'a Node),
    Delete(&'a str),
    Rename(&'a str, &'a str),
}

pub(in crate::filesystem::corpus) struct History<'a> {
    directory: &'a str,
    pub(in crate::filesystem::corpus) edits: Vec<Json>,
    probes: Vec<Probe>,
    pages: Objects,
}

impl<'a> History<'a> {
    pub(in crate::filesystem::corpus) fn new(directory: &'a str) -> Self {
        Self {
            directory,
            edits: Vec::new(),
            probes: Vec::new(),
            pages: Objects::new(),
        }
    }

    pub(in crate::filesystem::corpus) async fn apply(
        &mut self,
        prior: &Snapshot,
        change: Change<'_>,
        fresh: &Snapshot,
    ) -> Result<Snapshot, Error> {
        let mut writes = Objects::new();
        let (op, name, to, edit) = match change {
            Change::Insert(name, node) => {
                let entry = Profile::Flat.entry(&mut writes, name.into(), node.clone())?;
                ("insert", name, Json::Null, Edit::Insert(entry))
            }
            Change::Delete(name) => ("delete", name, Json::Null, Edit::Remove(name.into())),
            Change::Rename(from, to) => (
                "rename",
                from,
                Json::string(to),
                Edit::Rename {
                    from: from.into(),
                    to: to.into(),
                },
            ),
        };
        let mut reader = Reader::new(prior.profile, prior.root.clone(), DRAFT, async |cid| {
            prior
                .objects
                .get(cid)
                .cloned()
                .ok_or(LocalStoreError::UnavailableLocally)
        })?;
        let batch = reader.edit(self.directory, edit.clone()).await?;
        let encodes = batch.len();
        let encoded_bytes = batch.iter().map(|p| p.raw_bytes().len() as u64).sum();
        let encoded: Vec<_> = batch.iter().map(|p| p.cid().clone()).collect();
        let delta = |objects: &Objects| {
            objects
                .iter()
                .filter(|(cid, _)| !prior.objects.contains_key(*cid))
                .fold((0u64, 0u64), |(n, bytes), (_, raw)| {
                    (n + 1, bytes + raw.len() as u64)
                })
        };
        let (file_objects, file_bytes) = delta(&writes);
        let root = store_batch(&mut writes, batch)?;
        let (rewritten, bytes) = delta(&writes);
        let mut objects = prior.objects.clone();
        objects.extend(writes);
        let next = Graph::reachable(prior.profile, root, objects)?;
        require_match(fresh, &next).map_err(|e| format!("{op} {name}: {e}"))?;
        for cid in &encoded {
            let raw = next.objects.get(cid).ok_or("unreachable directory write")?;
            self.pages
                .entry(cid.clone())
                .or_insert_with(|| Arc::clone(raw));
        }
        self.probes.push(Probe {
            path: self.directory.into(),
            goal: Goal::Edit(Update {
                index: self.edits.len(),
                before: prior.root.clone(),
                edit,
                encoded,
                rewritten_objects: rewritten,
                rewritten_bytes: bytes,
            }),
        });
        self.edits.push(object([
            ("operation", Json::string(op)),
            ("name", Json::string(name)),
            ("to", to),
            ("from_root", Json::string(prior.root.cid().to_text())),
            ("root_cid", Json::string(next.root.cid().to_text())),
            ("fresh_root_cid", Json::string(fresh.root.cid().to_text())),
            ("reachable_bytes_equal", Json::Bool(true)),
            ("work", work_json(prior.profile, reader.work())),
            ("directory_encodes", Json::uint(encodes as u64)),
            ("directory_encoded_bytes", Json::uint(encoded_bytes)),
            ("new_directory_pages", Json::uint(rewritten - file_objects)),
            ("new_directory_bytes", Json::uint(bytes - file_bytes)),
            ("rewritten_objects", Json::uint(rewritten)),
            ("rewritten_bytes", Json::uint(bytes)),
        ]));
        Ok(next)
    }

    async fn exercise(&mut self, image: &Image, base: &Snapshot) -> Result<(), Error> {
        use Change::{Delete, Insert, Rename};

        let layout = base.profile;
        let directory = self.directory;
        let large = matches!(image, Image::Catalog(1_000_000));
        let mut files = image
            .entries()
            .filter(|(p, n)| split(p).0 == directory && matches!(n, Node::File(_)));
        let first = files.next();
        let last = files.last();
        // Bound the separate million-name run to one tail edit and its undo.
        let (first, last) = if large {
            (last.or(first), None)
        } else {
            (first, last)
        };
        let Some((path, file)) = first else {
            let added = Source::Text("added", 1).node();
            let rows = image
                .entries()
                .chain([(join(directory, "added"), added.clone())]);
            let fresh = build(layout, rows, false)?;
            let grown = self.apply(base, Insert("added", &added), &fresh).await?;
            self.apply(&grown, Delete("added"), base).await?;
            return Ok(());
        };
        let a = split(&path).1;
        let without_a = || image.entries().filter(|(p, _)| p != &path);
        let clean_reduced = build(layout, without_a(), false)?;
        let mut reduced = self.apply(base, Delete(a), &clean_reduced).await?;
        if let Some((last, other)) = last {
            let b = split(&last).1;
            let fresh = build(layout, without_a().filter(|(p, _)| p != &last), false)?;
            let neither = self.apply(&reduced, Delete(b), &fresh).await?;
            let fresh = build(layout, image.entries().filter(|(p, _)| p != &last), false)?;
            let a_first = self.apply(&neither, Insert(a, &file), &fresh).await?;
            self.apply(&a_first, Insert(b, &other), base).await?;
            reduced = self
                .apply(&neither, Insert(b, &other), &clean_reduced)
                .await?;
        }
        drop(clean_reduced);
        self.apply(&reduced, Insert(a, &file), base).await?;
        if !large {
            let direct = without_a().chain([(join(directory, "moved"), file)]);
            let fresh = build(layout, direct, false)?;
            let renamed = self.apply(base, Rename(a, "moved"), &fresh).await?;
            self.apply(&renamed, Rename("moved", a), base).await?;
        }
        Ok(())
    }
}

/// Reopen all directories, comparing one row at a time with the independent
/// path model. Derive each expected file reference from the fixed file policy,
/// not the directory writer. Retain only verified directory pages for timing.
pub(in crate::filesystem::corpus) async fn metadata(
    image: &Image,
    graph: &Snapshot,
) -> Result<Objects, Error> {
    let mut pages = Objects::new();
    let mut directories = vec![""];
    if let Image::Tree(rows) = image {
        directories.extend(
            rows.iter()
                .filter(|(_, n)| **n == Node::Directory)
                .map(|(p, _)| p.as_str()),
        );
    }
    for path in directories {
        let mut expected = image.entries().filter(|(p, _)| split(p).0 == path);
        let mut reader = Reader::new(graph.profile, graph.root.clone(), DRAFT, async |cid| {
            let raw = graph
                .objects
                .get(cid)
                .ok_or(LocalStoreError::UnavailableLocally)?;
            pages.insert(cid.clone(), Arc::clone(raw));
            Ok::<_, LocalStoreError>(Arc::clone(raw))
        })?;
        let mut cursor = reader.list(path).await?;
        while let Some(window) = cursor.next().await? {
            for entry in window {
                let (key, node) = expected.next().ok_or("extra catalog entry")?;
                let name = split(&key).1;
                if name != entry.name
                    || match node {
                        Node::Directory => entry.kind != EntryKind::Directory,
                        Node::File(_) => {
                            *entry != Profile::Flat.entry(&mut Objects::new(), name.into(), node)?
                        }
                    }
                {
                    return Err(format!("directory disagrees with logical entry {key}").into());
                }
            }
        }
        if expected.next().is_some() {
            return Err(format!("incomplete directory at '{path}'").into());
        }
    }
    Ok(pages)
}

pub(in crate::filesystem::corpus) fn policy(layout: Layout) -> String {
    match layout {
        Layout::Flat => Profile::Flat.id(),
        Layout::Ordered => "public-ordered-v0-32x8-fixed-1mib-v1".into(),
        Layout::Prefix => "public-prefix-v0-sha256-5x3-32-256-fixed-1mib-v1".into(),
        Layout::Adaptive => "public-adaptive-flat256-ordered32x8-fixed-1mib-v1".into(),
    }
}

pub(super) async fn check(
    catalog: &Catalog<'_>,
    layout: Layout,
) -> Result<(Publication, Json, Snapshot), Error> {
    let image = catalog.image;
    let base = build(layout, image.entries(), false)?;
    require_match(&base, &build(layout, image.entries(), true)?)?;
    let mut history = History {
        probes: catalog.probes.clone(),
        ..History::new(catalog.directory)
    };
    history.exercise(image, &base).await?;
    let mut pages = metadata(image, &base).await?;
    let evidence = object([
        ("policy", Json::string(policy(layout))),
        ("root_cid", Json::string(base.root.cid().to_text())),
        ("reachable_sha256", Json::string(base.digest())),
        ("objects", Json::uint(base.objects.len() as u64)),
        ("directory_pages", Json::uint(pages.len() as u64)),
        (
            "directory_bytes",
            Json::uint(pages.values().map(|raw| raw.len() as u64).sum()),
        ),
        ("reversed_import_equal", Json::Bool(true)),
        ("edits", Json::Array(history.edits)),
        ("history_independent", Json::Bool(true)),
        ("eligible", Json::Bool(true)),
    ]);
    pages.extend(history.pages);
    Ok((
        Publication {
            layout,
            root: base.root.clone(),
            pages,
            probes: history.probes,
        },
        evidence,
        base,
    ))
}

#[cfg(test)]
mod tests {
    use super::super::{ready, skewed};
    use super::*;

    #[test]
    fn matching_root_cannot_hide_one_different_page_ancestor_or_file() {
        let image = skewed().unwrap();
        for layout in [Layout::Ordered, Layout::Prefix] {
            let fresh = build(layout, image.entries(), false).unwrap();
            let mut other = build(layout, image.entries(), true).unwrap();
            require_match(&fresh, &other).unwrap();
            for cid in fresh.objects.keys().filter(|cid| *cid != fresh.root.cid()) {
                let saved = other.objects.insert(cid.clone(), Arc::from([0])).unwrap();
                assert!(require_match(&fresh, &other).is_err(), "{cid}");
                other.objects.insert(cid.clone(), saved);
            }
            let pages = ready(metadata(&image, &fresh)).unwrap();
            assert!(pages.len() > 1 && pages.len() < fresh.objects.len());
            other.profile = Layout::Flat;
            assert!(require_match(&fresh, &other).is_err());
        }
    }
}
