//! Only the caller's complete, verified directory closure can become a grant.
//! The peer side gets a sorted bare-CID index, not a filesystem or host.

use std::sync::Arc;

use collective_fs::draft::directory::{Directory, EntryKind};
use collective_fs::draft::file::File;
use collective_fs::draft::snapshot::Snapshot;
use collective_object::{Cid, FormatPolicy, ObjectRef};
use collective_transport::DEFAULT_MAX_RESPONSE_BYTES;

use crate::control::{Rejection, Reply};
use crate::import::Entries;

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;

pub(super) struct Tree {
    root: Cid,
    objects: Box<[(Cid, Arc<[u8]>)]>,
}

impl Tree {
    pub fn verify(snapshot: Snapshot, entries: &Entries) -> Reply<Self> {
        let (root, objects) = snapshot.into_parts();
        let mut objects: Box<[_]> = objects
            .into_iter()
            .map(|object| {
                let (cid, raw) = object.into_parts();
                (cid, Arc::<[u8]>::from(raw))
            })
            .collect();
        objects.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let tree = Self {
            root: root.cid().clone(),
            objects,
        };
        tree.check(root, entries)?;
        Ok(tree)
    }

    pub fn root(&self) -> &Cid {
        &self.root
    }

    pub fn claims(&self) -> &[(Cid, Arc<[u8]>)] {
        &self.objects
    }

    pub fn encoded_bytes(&self) -> u64 {
        self.objects
            .iter()
            .map(|(_, bytes)| bytes.len() as u64)
            .sum()
    }

    /// Pool storage without ever adding a CID to a verified index.
    pub fn deduplicate<'a>(&mut self, find: impl Fn(&Cid) -> Option<&'a Arc<[u8]>>) -> Reply<()> {
        for (cid, raw) in &mut self.objects {
            if let Some(existing) = find(cid) {
                if existing != raw {
                    return Err(Rejection::Failed);
                }
                *raw = existing.clone();
            }
        }
        Ok(())
    }

    fn index(&self, cid: &Cid) -> Option<usize> {
        self.objects.binary_search_by(|o| o.0.cmp(cid)).ok()
    }

    pub fn get(&self, cid: &Cid) -> Option<&Arc<[u8]>> {
        self.index(cid).map(|index| &self.objects[index].1)
    }

    // The draft decoders check the raw CID first, then schema, kind, lengths
    // and visible links. Check every occurrence, even for a shared subtree.
    fn check(&self, root: ObjectRef, entries: &Entries) -> Reply<()> {
        let mut seen = vec![false; self.objects.len()];
        let mut raw = |reference: &ObjectRef| {
            let index = self.index(reference.cid()).ok_or(Rejection::Failed)?;
            seen[index] = true;
            let bytes = &self.objects[index].1;
            if bytes.len() > DEFAULT_MAX_RESPONSE_BYTES {
                return Err(Rejection::ShareLimit);
            }
            Ok(bytes.as_ref())
        };
        let mut remaining = entries.len();
        let mut pending = vec![("", root)];
        while let Some((prefix, directory)) = pending.pop() {
            let directory = Directory::decode(&directory, raw(&directory)?, DRAFT)
                .map_err(|_| Rejection::Failed)?;
            for entry in directory.entries() {
                remaining = remaining.checked_sub(1).ok_or(Rejection::Failed)?;
                let path = if prefix.is_empty() {
                    entry.name.clone()
                } else {
                    format!("{prefix}/{}", entry.name)
                };
                // The builder allows implicit parents. A reviewed capture must
                // explicitly include every directory, empty or otherwise.
                let (path, input) = entries.get_key_value(&path).ok_or(Rejection::Failed)?;
                match (entry.kind, input) {
                    (EntryKind::Directory, None) => pending.push((path, entry.child.clone())),
                    (EntryKind::File, Some(input)) => {
                        let file = File::decode(&entry.child, raw(&entry.child)?, DRAFT)
                            .map_err(|_| Rejection::Failed)?;
                        let mut rest = input.as_slice();
                        if file.byte_len() != rest.len() as u64 {
                            return Err(Rejection::Failed);
                        }
                        if let Some(bytes) = file.inline_bytes() {
                            rest = rest.strip_prefix(bytes).ok_or(Rejection::Failed)?;
                        }
                        for part in file.parts() {
                            let data = part
                                .decode_data(raw(&part.child)?, DRAFT)
                                .map_err(|_| Rejection::Failed)?;
                            rest = rest
                                .strip_prefix(data.as_bytes())
                                .ok_or(Rejection::Failed)?;
                        }
                        if !rest.is_empty() {
                            return Err(Rejection::Failed);
                        }
                    }
                    _ => return Err(Rejection::Failed),
                }
            }
        }
        if remaining != 0 || seen.contains(&false) {
            return Err(Rejection::Failed);
        }
        Ok(())
    }
}
