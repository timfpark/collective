//! Public paths, file bytes and logical answers, independent of the writer.
//! The root is implicit. Every other directory, even an empty one, is a row.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use collective_runtime::{ChaCha20Rng, DeterministicRng};
use sha2::{Digest, Sha256};

use super::{DATA_SEED, Error, Json, object};
use crate::config::sha256_hex;

#[derive(Clone, Copy)]
pub(super) enum Source {
    Directory,
    Text(&'static str, usize),
    Binary(usize),
    Stream(&'static str, usize),
    Fill(u8, usize),
}

fn repeated_text(text: &str, copies: usize) -> Json {
    object([
        ("text", Json::string(text)),
        ("copies", Json::uint(copies as u64)),
    ])
}

impl Source {
    pub fn node(self) -> Node {
        self.node_with_seed(DATA_SEED)
    }

    pub fn node_with_seed(self, seed: u64) -> Node {
        match self {
            Self::Directory => Node::Directory,
            Self::Text(text, copies) => Node::file(text.as_bytes().repeat(copies)),
            Self::Binary(length) | Self::Stream(_, length) => {
                let mut rng = ChaCha20Rng::from_seed_u64(seed);
                if let Self::Stream(tag, _) = self {
                    rng = rng.derive_substream(tag);
                }
                let mut bytes = vec![0; length];
                rng.fill_bytes(&mut bytes);
                Node::file(bytes)
            }
            Self::Fill(byte, length) => Node::File(Content::Fill(byte, length)),
        }
    }

    pub fn json(self, path: &str) -> Json {
        let source = match self {
            Self::Directory => Json::string("directory"),
            Self::Text(text, copies) => repeated_text(text, copies),
            Self::Binary(length) => object([("chacha20_bytes", Json::uint(length as u64))]),
            Self::Stream(tag, length) => object([
                ("chacha20_bytes", Json::uint(length as u64)),
                ("substream", Json::string(tag)),
            ]),
            Self::Fill(byte, length) => object([
                ("byte", Json::uint(byte.into())),
                ("copies", Json::uint(length as u64)),
            ]),
        };
        object([("path", Json::string(path)), ("source", source)])
    }
}

#[derive(Clone)]
pub(super) enum Content {
    Bytes(Arc<Vec<u8>>),
    Fill(u8, usize),
}

impl Content {
    pub fn len(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.len(),
            Self::Fill(_, length) => *length,
        }
    }

    pub fn range(&self, range: Range<usize>) -> Cow<'_, [u8]> {
        match self {
            Self::Bytes(bytes) => Cow::Borrowed(&bytes[range]),
            Self::Fill(byte, _) => Cow::Owned(vec![*byte; range.len()]),
        }
    }

    // Bound scratch space even for inputs that no current writer can accept.
    pub(super) fn batches(&self) -> impl Iterator<Item = Cow<'_, [u8]>> {
        const BATCH: usize = 64 * 1024;
        (0..self.len())
            .step_by(BATCH)
            .map(|start| self.range(start..(start + BATCH).min(self.len())))
    }
}

impl PartialEq for Content {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.batches().eq(other.batches())
    }
}

#[derive(Clone, PartialEq)]
pub(super) enum Node {
    Directory,
    File(Content),
}

impl Node {
    pub fn file(bytes: Vec<u8>) -> Self {
        Self::File(Content::Bytes(Arc::new(bytes)))
    }
}

/// One entry change per checkpoint. Splice offsets address the parent,
/// not the original import. A zero-length removal inserts; empty text deletes.
#[derive(Clone, Copy)]
pub(super) enum Edit {
    Create(&'static str, Source),
    Remove(&'static str),
    Rename(&'static str, &'static str),
    Splice {
        path: &'static str,
        offset: usize,
        remove: usize,
        insert: &'static str,
        copies: usize,
    },
}

impl Edit {
    pub fn json(self) -> Json {
        match self {
            Self::Create(path, source) => object([("create", source.json(path))]),
            Self::Remove(path) => object([("remove", Json::string(path))]),
            Self::Rename(old, new) => {
                object([("rename", Json::string(old)), ("to", Json::string(new))])
            }
            Self::Splice {
                path,
                offset,
                remove,
                insert,
                copies,
            } => object([
                ("splice", Json::string(path)),
                ("offset", Json::uint(offset as u64)),
                ("remove_bytes", Json::uint(remove as u64)),
                (
                    "insert_text",
                    if copies == 1 {
                        Json::string(insert)
                    } else {
                        repeated_text(insert, copies)
                    },
                ),
            ]),
        }
    }
}

pub(super) enum Image {
    Tree(BTreeMap<String, Node>),
    Catalog(u32),
}

pub(super) struct Inventory {
    pub entries: usize,
    pub bytes: u64,
    pub sha256: String,
    pub widest: (String, usize),
    pub largest: (String, usize),
}

pub(super) fn split(path: &str) -> (&str, &str) {
    path.rsplit_once('/').unwrap_or(("", path))
}

pub(super) fn hash_name(hash: &mut Sha256, name: &str, directory: bool) {
    hash.update((name.len() as u64).to_be_bytes());
    hash.update(name.as_bytes());
    hash.update(if directory { b"d" } else { b"f" });
}

impl Image {
    pub fn import(inputs: &[(&str, Source)]) -> Result<Self, Error> {
        Self::import_with_seed(inputs, DATA_SEED)
    }

    pub fn import_with_seed(inputs: &[(&str, Source)], seed: u64) -> Result<Self, Error> {
        let mut rows = BTreeMap::new();
        for &(path, source) in inputs {
            if rows
                .insert(path.to_owned(), source.node_with_seed(seed))
                .is_some()
            {
                return Err(format!("duplicate corpus path {path}").into());
            }
        }
        for &(path, _) in inputs {
            let mut parent = split(path).0;
            while !parent.is_empty() {
                if !matches!(
                    rows.entry(parent.to_owned()).or_insert(Node::Directory),
                    Node::Directory
                ) {
                    return Err(format!("file used as parent of {path}").into());
                }
                parent = split(parent).0;
            }
        }
        Ok(Self::Tree(rows))
    }

    pub fn edit(&self, edit: Edit) -> Result<Self, Error> {
        self.edit_with_seed(edit, DATA_SEED)
    }

    pub fn edit_with_seed(&self, edit: Edit, seed: u64) -> Result<Self, Error> {
        let mut rows = match self {
            Self::Tree(rows) => rows.clone(),
            Self::Catalog(_) => self.entries().collect(),
        };
        let (name, value) = match edit {
            Edit::Create(path, source) => (path, source.node_with_seed(seed)),
            Edit::Remove(path) => {
                rows.remove(path).ok_or("cannot remove absent entry")?;
                return Ok(Self::Tree(rows));
            }
            Edit::Rename(old, new) => (new, rows.remove(old).ok_or("cannot rename absent entry")?),
            Edit::Splice {
                path,
                offset,
                remove,
                insert,
                copies,
            } => {
                let Some(Node::File(file)) = rows.remove(path) else {
                    return Err(format!("not a file: {path}").into());
                };
                let end = offset
                    .checked_add(remove)
                    .filter(|&n| n <= file.len())
                    .ok_or("splice outside file")?;
                // Keep the repeated capacity probe compact across append/undo.
                if let Content::Fill(byte, length) = file
                    && insert.bytes().all(|b| b == byte)
                {
                    let size = insert
                        .len()
                        .checked_mul(copies)
                        .and_then(|n| n.checked_add(length - remove))
                        .ok_or("splice length overflow")?;
                    (path, Node::File(Content::Fill(byte, size)))
                } else {
                    let mut bytes = file.range(0..offset).into_owned();
                    for _ in 0..copies {
                        bytes.extend_from_slice(insert.as_bytes());
                    }
                    bytes.extend_from_slice(&file.range(end..file.len()));
                    (path, Node::file(bytes))
                }
            }
        };
        if rows.insert(name.into(), value).is_some() {
            return Err(format!("edit would replace {name}").into());
        }
        Ok(Self::Tree(rows))
    }

    /// Canonical path order. Generated catalogs never allocate a name table.
    pub fn entries(&self) -> Box<dyn Iterator<Item = (String, Node)> + '_> {
        match self {
            Self::Tree(rows) => Box::new(rows.iter().map(|(p, n)| (p.clone(), n.clone()))),
            Self::Catalog(count) => Box::new(
                (0..*count).map(|i| (format!("item-{i:06}"), Node::file(i.to_le_bytes().to_vec()))),
            ),
        }
    }

    pub fn inventory(&self) -> Inventory {
        let mut hash = Sha256::new();
        let mut entries = 0;
        let mut bytes = 0;
        let mut widths = BTreeMap::new();
        let mut largest = (String::new(), 0);
        for (path, node) in self.entries() {
            entries += 1;
            *widths.entry(split(&path).0.to_owned()).or_insert(0) += 1;
            hash_name(&mut hash, &path, node == Node::Directory);
            if let Node::File(file) = node {
                let length = file.len();
                if length > largest.1 {
                    largest = (path, length);
                }
                bytes += length as u64;
                hash.update((length as u64).to_be_bytes());
                for batch in file.batches() {
                    hash.update(batch);
                }
            }
        }
        Inventory {
            entries,
            bytes,
            largest,
            widest: widths
                .into_iter()
                .max_by_key(|(_, n)| *n)
                .unwrap_or_default(),
            sha256: format!("{:x}", hash.finalize()),
        }
    }

    pub fn answer(&self, path: &str, op: &Op) -> Result<Answer, Error> {
        let target = if path.is_empty() {
            Some(Node::Directory)
        } else {
            self.entries()
                .find(|(p, _)| p == path)
                .map(|(_, node)| node)
        };
        Ok(match (op, target) {
            (Op::Lookup, None) => Answer::Absent,
            (Op::Lookup, Some(Node::Directory)) => Answer::Directory,
            (Op::Lookup, Some(Node::File(file))) => Answer::File(file.len() as u64),
            (Op::List(limit), Some(Node::Directory)) => {
                let names = self.entries().filter_map(|(p, node)| {
                    let (parent, name) = split(&p);
                    (parent == path).then(|| (name.to_owned(), node == Node::Directory))
                });
                Answer::listing(names, *limit)
            }
            (Op::Read, Some(Node::File(file))) => {
                Answer::Bytes(file.range(0..file.len()).into_owned())
            }
            (Op::Range(r, _), Some(Node::File(file)))
                if r.start <= r.end && r.end <= file.len() =>
            {
                Answer::Bytes(file.range(r.clone()).into_owned())
            }
            _ => return Err(format!("invalid corpus request {op:?} at {path}").into()),
        })
    }
}

#[derive(Clone, Debug)]
pub(super) enum Op {
    Lookup,
    List(Option<usize>),
    Read,
    Range(Range<usize>, &'static str),
}

impl Op {
    pub fn json(&self) -> Json {
        match self {
            Self::Lookup => Json::string("lookup"),
            Self::List(limit) => object([("list", Json::opt_uint(limit.map(|n| n as u64)))]),
            Self::Read => Json::string("read"),
            Self::Range(r, _) => object([
                ("start", Json::uint(r.start as u64)),
                ("end", Json::uint(r.end as u64)),
            ]),
        }
    }
}

#[derive(Clone, PartialEq)]
pub(super) enum Answer {
    Absent,
    Directory,
    File(u64),
    /// A directory-only hit. The catalog fixture fixes the public file
    /// encoding before it hands the logical rows to any directory writer.
    FileReference {
        name: String,
        cid: String,
    },
    Listing(usize, String),
    Bytes(Vec<u8>),
}

impl Answer {
    pub fn listing(
        names: impl Iterator<Item = (impl AsRef<str>, bool)>,
        limit: Option<usize>,
    ) -> Self {
        let mut hash = Sha256::new();
        let mut count = 0;
        for (name, directory) in names.take(limit.unwrap_or(usize::MAX)) {
            hash_name(&mut hash, name.as_ref(), directory);
            count += 1;
        }
        Self::Listing(count, format!("{:x}", hash.finalize()))
    }

    pub fn json(&self) -> Json {
        match self {
            Self::Absent => Json::string("absent"),
            Self::Directory => Json::string("directory"),
            Self::File(length) => object([("file_bytes", Json::uint(*length))]),
            Self::FileReference { name, cid } => object([
                ("name", Json::string(name)),
                ("kind", Json::string("file")),
                ("child_cid", Json::string(cid)),
            ]),
            Self::Listing(count, digest) => object([
                ("names", Json::uint(*count as u64)),
                ("sha256", Json::string(digest)),
            ]),
            Self::Bytes(bytes) => object([
                ("bytes", Json::uint(bytes.len() as u64)),
                ("sha256", Json::string(sha256_hex(bytes))),
            ]),
        }
    }
}
