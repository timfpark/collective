//! The one public, uncompressed flat policy. Fresh imports use the production
//! snapshot builder. Incremental changes keep the parent's untouched children,
//! rebuild a changed file with that same writer, and replace the directory.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use collective_fs::draft::directory::{Directory, EntryKind, MAX_ENTRIES};
use collective_fs::draft::encode_entity;
use collective_fs::draft::file::{MAX_DATA_BYTES, MAX_FILE_PARTS, MAX_INLINE_BYTES};
use collective_fs::draft::reader::{ReadError, Reader, Resolved};
use collective_fs::draft::snapshot::{SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_object::{
    Cid, CompressionCodec, ObjectBounds, ObjectError, ObjectRef, WriteEncryption,
    verify_and_decode_envelope,
};
use collective_storage::LocalStoreError;
use sha2::{Digest, Sha256};

use super::{Answer, Edit, Error, FIXTURE_ID, Inventory, Json, Node, Op, Origin, Workload, object};
use crate::filesystem::{DRAFT, PATH_CIDS};

const POLICY: &str = "public-flat-v0-fixed-1mib-v1";
pub(super) type Objects = BTreeMap<Cid, Arc<[u8]>>;
type Fetch = Result<Arc<[u8]>, LocalStoreError>;

fn parts(length: usize) -> usize {
    if length <= MAX_INLINE_BYTES {
        0
    } else {
        length.div_ceil(MAX_DATA_BYTES)
    }
}

struct Limit {
    path: String,
    unit: &'static str,
    required: usize,
    maximum: usize,
}

fn unsupported(inventory: &Inventory) -> Option<Limit> {
    let (directory, width) = &inventory.widest;
    let (file, length) = &inventory.largest;
    if *width > MAX_ENTRIES {
        Some(Limit {
            path: directory.clone(),
            unit: "directory_entries",
            required: *width,
            maximum: MAX_ENTRIES,
        })
    } else if parts(*length) > MAX_FILE_PARTS {
        Some(Limit {
            path: file.clone(),
            unit: "file_parts",
            required: parts(*length),
            maximum: MAX_FILE_PARTS,
        })
    } else {
        None
    }
}

pub(super) struct Graph {
    pub(super) root: ObjectRef,
    pub(super) objects: Objects,
}

impl Graph {
    fn build(rows: impl Iterator<Item = (String, Node)>) -> Result<Self, Error> {
        let rows: Vec<_> = rows.collect();
        // The flat writer needs contiguous slices. Expand only a supported
        // checkpoint, releasing its input before building the next one.
        let data: Vec<_> = rows
            .iter()
            .map(|(_, node)| match node {
                Node::Directory => None,
                Node::File(file) => Some(file.range(0..file.len())),
            })
            .collect();
        let limits = SnapshotLimits {
            max_entries: rows.len(),
            max_content_bytes: data.iter().flatten().map(|d| d.len() as u64).sum(),
        };
        let inputs: Vec<_> = rows
            .iter()
            .zip(&data)
            .map(|((path, _), content)| match content {
                None => SnapshotEntry::Directory { path },
                Some(bytes) => SnapshotEntry::File { path, bytes },
            })
            .collect();
        let (root, batch) = build_snapshot(&inputs, limits, DRAFT)?.into_parts();
        let objects = batch
            .into_iter()
            .map(|o| {
                let (cid, raw) = o.into_parts();
                (cid, raw.into())
            })
            .collect();
        Self::reachable(root, objects)
    }

    /// Keep every interior node, not temporary roots or retired descendants.
    fn reachable(root: ObjectRef, mut store: Objects) -> Result<Self, Error> {
        let mut objects = BTreeMap::new();
        let mut pending = vec![root.cid().clone()];
        while let Some(cid) = pending.pop() {
            if objects.contains_key(&cid) {
                continue;
            }
            let bytes = store
                .remove(&cid)
                .ok_or_else(|| format!("missing reachable object {cid}"))?;
            let envelope =
                verify_and_decode_envelope(&cid, &bytes, &ObjectBounds::DRAFT_DEFAULT, DRAFT)?;
            pending.extend_from_slice(envelope.links());
            objects.insert(cid, bytes);
        }
        Ok(Self { root, objects })
    }

    fn reader(&self) -> Result<Reader<impl AsyncFnMut(&Cid) -> Fetch>, ObjectError> {
        Reader::new(self.root.clone(), DRAFT, async |cid| {
            self.objects
                .get(cid)
                .cloned()
                .ok_or(LocalStoreError::UnavailableLocally)
        })
    }

    /// Replay against the old encoded edition, never the oracle's final tree.
    async fn apply(&self, edit: Edit) -> Result<Self, Error> {
        let mut reader = self.reader()?;
        let mut entries = reader.list("").await?.entries().to_vec();
        let position = |name: &str| {
            entries
                .iter()
                .position(|e| e.name == name)
                .ok_or_else(|| format!("missing edit target {name}"))
        };
        let addition = match edit {
            Edit::Create(name, source) => Some((name, source.node())),
            Edit::Remove(name) => {
                entries.remove(position(name)?);
                None
            }
            Edit::Rename(old, new) => {
                let index = position(old)?;
                entries[index].name = new.into();
                None
            }
            Edit::Splice {
                path,
                offset,
                remove,
                insert,
            } => {
                let mut bytes = reader.read_file(path).await?;
                let end = offset
                    .checked_add(remove)
                    .filter(|&n| n <= bytes.len())
                    .ok_or("splice outside draft file")?;
                bytes.splice(offset..end, insert.bytes());
                entries.remove(position(path)?);
                Some((path, Node::file(bytes)))
            }
        };
        let mut store = self.objects.clone();
        if let Some((name, node)) = addition {
            let changed = Self::build(std::iter::once((name.into(), node)))?;
            entries.extend_from_slice(changed.reader()?.list("").await?.entries());
            store.extend(changed.objects);
        }
        let root = encode_entity(
            &Directory::new(entries)?,
            CompressionCodec::NONE,
            WriteEncryption::None,
            DRAFT,
        )?;
        let reference = root.public_ref();
        let (cid, bytes) = root.into_parts();
        store.insert(cid, bytes.into());
        Self::reachable(reference, store)
    }

    fn require_same(&self, other: &Self, id: &str) -> Result<(), Error> {
        if self.root != other.root || self.objects != other.objects {
            return Err(format!(
                "{id}: history-dependent root or reachable bytes under {POLICY}; comparison-only, ineligible"
            ).into());
        }
        Ok(())
    }

    fn digest(&self) -> String {
        let mut hash = Sha256::new();
        for (cid, raw) in &self.objects {
            hash.update(cid.as_canonical_bytes());
            hash.update((raw.len() as u64).to_be_bytes());
            hash.update(raw);
        }
        format!("{:x}", hash.finalize())
    }
}

pub(super) async fn answer<F, E>(
    reader: &mut Reader<F>,
    path: &str,
    op: &Op,
) -> Result<Answer, Error>
where
    F: AsyncFnMut(&Cid) -> Result<Arc<[u8]>, E>,
    E: std::error::Error + Send + Sync + 'static,
{
    Ok(match op {
        Op::Lookup => match reader.resolve(path).await {
            Ok(Resolved::File(file)) => {
                if file.parts().len() != parts(usize::try_from(file.byte_len())?) {
                    return Err(format!("unexpected flat part count at {path}").into());
                }
                Answer::File(file.byte_len())
            }
            Ok(Resolved::Directory(_)) => Answer::Directory,
            Err(ReadError::NameAbsent { name, .. }) if path.rsplit('/').next() == Some(&name) => {
                Answer::Absent
            }
            Err(error) => return Err(error.into()),
        },
        Op::List(limit) => {
            let listing = reader.list(path).await?;
            let names = listing
                .entries()
                .iter()
                .map(|e| (&e.name, e.kind == EntryKind::Directory));
            Answer::listing(names, *limit)
        }
        Op::Read => Answer::Bytes(reader.read_file(path).await?),
        Op::Range(r, _) => Answer::Bytes(
            reader
                .read_range(path, r.start as u64..r.end as u64)
                .await?,
        ),
    })
}

pub(super) struct Report {
    pub summary: String,
    pub json: Json,
    pub graphs: Vec<Option<Graph>>,
}

pub(super) fn check(workload: &Workload) -> Result<Report, Error> {
    let Poll::Ready(result) = pin!(run(workload)).poll(&mut Context::from_waker(Waker::noop()))
    else {
        return Err("in-memory corpus reader unexpectedly blocked".into());
    };
    result
}

async fn run(workload: &Workload) -> Result<Report, Error> {
    let mut editions: Vec<Result<Graph, Limit>> = Vec::new();
    for checkpoint in &workload.checkpoints {
        if let Some(limit) = unsupported(&checkpoint.inventory) {
            editions.push(Err(limit));
            continue;
        }
        let id = checkpoint.id;
        let prior = |index: usize| {
            editions[index]
                .as_ref()
                .map_err(|_| format!("{id}: unsupported history dependency"))
        };
        let fresh = Graph::build(checkpoint.image.entries())?;
        if id == FIXTURE_ID
            && (fresh.root.cid().to_text() != PATH_CIDS[0] || fresh.objects.len() != 7)
        {
            return Err(format!("{id}: known snapshot drift").into());
        }
        let graph = if let Origin::Change(parent, edit) = checkpoint.origin {
            let incremental = prior(parent)?.apply(edit).await?;
            incremental.require_same(&fresh, id)?;
            incremental
        } else {
            fresh
        };
        if let Some(index) = checkpoint.same_as {
            graph.require_same(prior(index)?, id)?;
        }
        editions.push(Ok(graph));
    }

    let mut checked = vec![0; editions.len()];
    for request in &workload.requests {
        if let Ok(graph) = &editions[request.target] {
            let actual = answer(&mut graph.reader()?, &request.path, &request.op).await?;
            if actual != request.expected {
                let id = workload.checkpoints[request.target].id;
                return Err(
                    format!("{id}: incorrect {:?} at '{}'", request.op, request.path).into(),
                );
            }
            checked[request.target] += 1;
        }
    }
    let mut summary = String::new();
    let mut rows = Vec::new();
    let mut graphs = Vec::new();
    for ((checkpoint, edition), count) in workload.checkpoints.iter().zip(editions).zip(checked) {
        let id = checkpoint.id;
        rows.push(match &edition {
            Err(Limit {
                path,
                unit,
                required,
                maximum,
            }) => {
                let location = if path.is_empty() { "root" } else { path };
                writeln!(
                    summary,
                    "{id}: unsupported {unit} {required} > {maximum} at {location}"
                )?;
                object([
                    ("id", Json::string(id)),
                    ("status", Json::string("unsupported")),
                    ("path", Json::string(path)),
                    ("limit", Json::string(*unit)),
                    ("required", Json::uint(*required as u64)),
                    ("maximum", Json::uint(*maximum as u64)),
                ])
            }
            Ok(graph) => {
                let root = graph.root.cid().to_text();
                write!(summary, "{id}: {count} requests verified")?;
                if let Some(prior) = checkpoint.same_as {
                    write!(summary, ", matches {}", workload.checkpoints[prior].id)?;
                }
                writeln!(summary, ", root {root}")?;
                object([
                    ("id", Json::string(id)),
                    ("status", Json::string("verified")),
                    (
                        "build",
                        Json::string(if matches!(checkpoint.origin, Origin::Change(..)) {
                            "incremental_matches_fresh"
                        } else {
                            "fresh"
                        }),
                    ),
                    ("requests_checked", Json::uint(count)),
                    ("root_cid", Json::string(root)),
                    ("objects", Json::uint(graph.objects.len() as u64)),
                    ("reachable_sha256", Json::string(graph.digest())),
                ])
            }
        });
        graphs.push(edition.ok());
    }
    let json = object([
        ("policy", Json::string(POLICY)),
        ("checkpoints", Json::Array(rows)),
    ]);
    Ok(Report {
        summary,
        json,
        graphs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filesystem::corpus::{Image, Source};

    #[test]
    fn history_gate_checks_the_root_and_all_reachable_bytes() {
        let image = Image::import(&[("pages/one", Source::Fill(1, 4097))]).unwrap();
        let fresh = Graph::build(image.entries()).unwrap();
        let root = &fresh.root;
        let directory = Directory::decode(root, &fresh.objects[root.cid()], DRAFT).unwrap();
        let pages = &directory.entries()[0].child;
        let mut other = Graph {
            root: pages.clone(),
            objects: fresh.objects.clone(),
        };
        assert!(fresh.require_same(&other, "wrong-root").is_err());
        other.root = root.clone();
        for cid in fresh.objects.keys().filter(|&cid| cid != root.cid()) {
            let original = other.objects.insert(cid.clone(), Arc::from([0])).unwrap();
            let error = fresh.require_same(&other, "wrong-bytes").unwrap_err();
            assert!(error.to_string().contains("comparison-only, ineligible"));
            other.objects.insert(cid.clone(), original);
        }
        other.objects.remove(pages.cid());
        assert!(Graph::reachable(other.root, other.objects).is_err());
    }

    #[test]
    fn an_edit_that_disagrees_with_the_fresh_tree_fails_before_reads() {
        let mut workload = Workload::default();
        let base = workload.add("base", Origin::Import(vec![])).unwrap();
        let add = |name| Origin::Change(base, Edit::Create(name, Source::Directory));
        let child = workload.add("child", add("intended")).unwrap();
        workload.checkpoints[child].origin = add("different");
        let error = check(&workload).err().expect("divergent replay");
        assert!(error.to_string().contains("comparison-only, ineligible"));
    }

    #[test]
    fn a_wrong_expected_answer_is_not_a_verified_request() {
        let mut workload = Workload::default();
        workload.add("small", Origin::Catalog(3)).unwrap();
        workload.schedule().unwrap();
        workload.requests[0].expected = Answer::Absent;
        assert!(check(&workload).is_err());
    }
}
