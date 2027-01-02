//! Freeze the two approved imports independently of the folder history.
//! Private IDs are questions for the auditor, never inputs to a reader.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_fs::draft::directory::EntryKind;
use collective_object::{
    Cid, Commit, CommitBounds, CommitParentRef, CompressionCodec, EncodedObject, HistoryIndex,
    ObjectBounds, ObjectRef, WriteEncryption, decode_commit_object, decode_history_index_object,
    encode_commit_object, encode_history_index_object,
};
use collective_sim::SimLocalStore;

use super::super::graph::{Graph, Objects, Profile};
use super::super::{Answer, Image, Node, Op, Workload, flat, personal_web};
use super::{Case, DRAFT, Error, GENESIS, Json, object, ready, sha256_hex};

const BOUNDS: CommitBounds = CommitBounds::DRAFT_DEFAULT;
const OBJECTS: ObjectBounds = ObjectBounds::DRAFT_DEFAULT;
pub(super) const POST: &str = "posts/hello-world.html";

pub(super) struct Save {
    pub number: u64,
    pub tree: Graph,
    pub cid: Cid,
    pub note: String,
}

#[derive(Clone)]
pub(super) struct Release {
    pub number: u64,
    pub title: &'static str,
    pub tree: Graph,
    pub post: Vec<u8>,
    pub commit: Cid,
    pub parent: Option<Cid>,
    pub index: Option<Cid>,
    pub grant: Objects,
    review: Json,
}

pub(super) struct Plan {
    pub case: Case,
    pub saves: Vec<Save>,
    pub releases: [Release; 2],
    pub photo: Graph,
    pub content: BTreeMap<Cid, u64>,
    pub private: BTreeSet<Cid>,
    tokens: BTreeMap<usize, BTreeSet<Vec<u8>>>,
}

fn encode(root: &ObjectRef, parent: Option<&Cid>, note: &str) -> Result<EncodedObject, Error> {
    let parents = parent
        .cloned()
        .map(CommitParentRef::bare)
        .into_iter()
        .collect();
    let commit = Commit::new(root.clone(), parents, None, note, None, &BOUNDS)?;
    Ok(encode_commit_object(
        &commit,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &OBJECTS,
        &BOUNDS,
        DRAFT,
    )?)
}

type Rows = BTreeMap<String, Node>;

pub(super) fn label(number: u64, title: &str) -> String {
    if title.is_empty() {
        format!("Publication {number}")
    } else {
        format!("Publication {number}: {title}")
    }
}

fn blog(rows: &Rows) -> Image {
    Image::Tree(
        rows.iter()
            .filter_map(|(path, node)| Some((path.strip_prefix("blog/")?.into(), node.clone())))
            .collect(),
    )
}

impl Release {
    pub(super) fn approved(
        rows: &Rows,
        old: Option<(&Rows, &Self)>,
        title: &'static str,
        archive: bool,
    ) -> Result<Self, Error> {
        let image = blog(rows);
        let tree = flat::build(image.entries())?;
        let mut review = Vec::new();
        let paths = std::iter::once((String::new(), Node::Directory)).chain(image.entries());
        for (path, node) in paths {
            let op = if node == Node::Directory {
                Op::List(None)
            } else {
                Op::Read
            };
            let expected = image.answer(&path, &op)?;
            if ready(tree.answer(&path, &op))? != expected {
                return Err("approved import disagrees with blog files".into());
            }
            let source = if path.is_empty() {
                "blog".into()
            } else {
                format!("blog/{path}")
            };
            let change = match old.and_then(|(rows, _)| rows.get(&source)) {
                None => "add",
                Some(before) if before == &node => "keep",
                Some(_) => "replace",
            };
            review.push(object([
                ("path", Json::string(path)),
                (
                    "kind",
                    Json::string(if node == Node::Directory {
                        "directory"
                    } else {
                        "file"
                    }),
                ),
                ("change", Json::string(change)),
                ("approved", expected.json()),
            ]));
        }
        let Answer::Bytes(post) = image.answer(POST, &Op::Read)? else {
            return Err("blog post is not a file".into());
        };
        let parent = old.map(|(_, p)| p.commit.clone());
        let (commit, raw) = encode(&tree.root, parent.as_ref(), title)?.into_parts();
        let mut grant = tree.objects.clone();
        grant.insert(commit.clone(), raw.into());
        grant.insert(Cid::from_draft_sha256(GENESIS), Arc::from(GENESIS));
        let index = if archive {
            let previous = old.and_then(|(_, p)| p.index.clone());
            let page = HistoryIndex::new(vec![commit.clone()], previous, &BOUNDS)?;
            let encoded = encode_history_index_object(
                &page,
                CompressionCodec::NONE,
                &OBJECTS,
                &BOUNDS,
                DRAFT,
            )?;
            let (cid, raw) = encoded.into_parts();
            grant.insert(cid.clone(), raw.into());
            if let Some((_, prior)) = old {
                grant.extend(prior.grant.clone());
            }
            Some(cid)
        } else {
            None
        };
        Ok(Self {
            number: old.map_or(1, |(_, prior)| prior.number + 1),
            title,
            tree,
            post,
            commit,
            parent,
            index,
            grant,
            review: Json::Array(review),
        })
    }

    pub fn label(&self) -> String {
        label(self.number, self.title)
    }

    fn json(&self) -> Json {
        object([
            ("number", Json::uint(self.number)),
            ("label", Json::string(self.label())),
            ("review", self.review.clone()),
            ("root", Json::string(self.tree.root.cid().to_text())),
            ("tree_sha256", Json::string(self.tree.digest())),
            ("commit", Json::string(self.commit.to_text())),
            (
                "commit_bytes",
                Json::uint(self.grant[&self.commit].len() as u64),
            ),
            (
                "parent",
                self.parent
                    .as_ref()
                    .map_or(Json::Null, |c| Json::string(c.to_text())),
            ),
            (
                "index",
                self.index
                    .as_ref()
                    .map_or(Json::Null, |c| Json::string(c.to_text())),
            ),
            ("grant_objects", Json::uint(self.grant.len() as u64)),
            (
                "grant_bytes",
                Json::uint(self.grant.values().map(|v| v.len() as u64).sum()),
            ),
        ])
    }
}

// Inline bytes live in file objects. For multipart files only the data
// objects carry content. Repeated paths or parts are not additional CIDs.
fn classify(graph: &Graph, content: &mut BTreeMap<Cid, u64>) -> Result<(), Error> {
    let mut dirs = vec![graph.root.clone()];
    while let Some(dir) = dirs.pop() {
        for entry in graph.directory(&dir)?.entries() {
            if entry.kind == EntryKind::Directory {
                dirs.push(entry.child.clone());
            } else {
                let file = graph.file(&entry.child)?;
                if let Some(bytes) = file.inline_bytes() {
                    content.insert(entry.child.cid().clone(), bytes.len() as u64);
                }
                for part in file.parts() {
                    content.insert(part.child.cid().clone(), part.length);
                }
            }
        }
    }
    Ok(())
}

impl Plan {
    pub fn new(case: Case) -> Result<Self, Error> {
        let mut w = Workload::default();
        let [start, correction, both, _, _, heading, reverse] =
            personal_web::blog(&mut w, case.tiny)?;
        let rows = |i: usize| w.checkpoints[i].image.entries().collect::<Rows>();
        let first = rows(start);
        let next = if case.tiny {
            first[personal_web::INDEX].clone()
        } else {
            Node::file(b"Next\n".to_vec())
        };
        let second = |i| {
            let mut files = rows(i);
            files.insert("blog/next.html".into(), next.clone());
            files
        };
        let p1 = Release::approved(&first, None, "", case.archive)?;
        let p2 = Release::approved(
            &second(if case.tiny { both } else { correction }),
            Some((&first, &p1)),
            if case.tiny { "A trip to the coast" } else { "" },
            case.archive,
        )?;
        let mut saves = Vec::<Save>::new();
        let mut private = BTreeSet::new();
        let mut content = BTreeMap::new();
        for i in 0..case.skipped + 2 {
            let mut files = if i == 0 {
                first.clone()
            } else if i == case.skipped + 1 {
                second(if case.tiny { reverse } else { correction })
            } else {
                let mut draft = second(if case.tiny { heading } else { start });
                if i < case.skipped {
                    draft.insert(
                        "blog/draft.html".into(),
                        Node::file(format!("private:draft:{i}").into_bytes()),
                    );
                }
                draft
            };
            files.insert("other.txt".into(), Node::file(b"private:sibling".to_vec()));
            let tree = flat::build(files.into_iter())?;
            classify(&tree, &mut content)?;
            let note = format!("private:note:E{}", i + 1);
            let cid = encode(&tree.root, saves.last().map(|s| &s.cid), &note)?
                .cid()
                .clone();
            private.extend(tree.objects.keys().cloned());
            private.insert(cid.clone());
            saves.push(Save {
                number: i as u64 + 1,
                tree,
                cid,
                note,
            });
        }
        private.retain(|cid| !p1.grant.contains_key(cid) && !p2.grant.contains_key(cid));
        let mut tokens = BTreeMap::<usize, BTreeSet<Vec<u8>>>::new();
        for cid in &private {
            for token in [
                cid.as_canonical_bytes().to_vec(),
                cid.to_text().into_bytes(),
            ] {
                tokens.entry(token.len()).or_default().insert(token);
            }
        }
        let photo = flat::build(std::iter::once((
            "cover.jpg".into(),
            personal_web::photo(case.tiny, 0).1.node(),
        )))?;
        Ok(Self {
            case,
            saves,
            releases: [p1, p2],
            photo,
            content,
            private,
            tokens,
        })
    }

    /// Resolve the saved commit, not a working copy. A root match alone is
    /// insufficient: require the exact reviewed selection and every byte.
    pub fn select(
        store: &SimLocalStore,
        save: &Save,
        release: &Release,
    ) -> Result<ObjectRef, Error> {
        let raw = store
            .get_durable_object(&save.cid)
            .ok_or("missing chosen save")?;
        let (_, commit) = decode_commit_object(&save.cid, &raw, None, &OBJECTS, &BOUNDS, DRAFT)?;
        let objects = save
            .tree
            .objects
            .keys()
            .map(|cid| {
                let raw = store.get_durable_object(cid).ok_or("missing saved file")?;
                Ok((cid.clone(), raw))
            })
            .collect::<Result<Objects, Error>>()?;
        let folder = Graph::reachable(Profile::Flat, commit.data_root().clone(), objects)?;
        let listing = folder.listing()?;
        let blog = listing.lookup("blog")?.ok_or("no saved blog")?;
        let selected = Graph::reachable(Profile::Flat, blog.child.clone(), folder.objects)?;
        if selected != release.tree {
            return Err("unreviewed file, missing file or changed blog bytes".into());
        }
        Ok(selected.root)
    }

    fn contains_id(&self, raw: &[u8]) -> bool {
        self.tokens
            .iter()
            .any(|(&n, tokens)| raw.windows(n).any(|w| tokens.contains(w)))
    }

    pub fn check_raw(&self, raw: &[u8]) -> Result<(), Error> {
        if self.contains_id(raw) || private_text(raw) {
            return Err("private marker or identifier in public bytes".into());
        }
        Ok(())
    }

    pub fn audit_commit(&self, cid: &Cid, raw: &[u8], expected: &Release) -> Result<Leaks, Error> {
        let (decoded, commit) = decode_commit_object(cid, raw, None, &OBJECTS, &BOUNDS, DRAFT)?;
        if decoded.links() != std::slice::from_ref(expected.tree.root.cid())
            || commit.data_root() != &expected.tree.root
            || commit.author().is_some()
            || commit.committed_at().is_some()
        {
            return Err("unexpected public commit root, links or attribution".into());
        }
        let leaks = Leaks {
            note: private_text(raw) && private_text(commit.message().as_bytes()),
            parent: self.contains_id(raw)
                && commit
                    .parents()
                    .iter()
                    .any(|p| self.private.contains(p.cid())),
        };
        if !leaks.note && !leaks.parent {
            self.check_raw(raw)?;
            if commit.message() != expected.title
                || commit
                    .parents()
                    .iter()
                    .map(CommitParentRef::cid)
                    .ne(expected.parent.iter())
                || commit.parents().iter().any(|p| !p.is_bare())
            {
                return Err("unapproved public title or ancestry".into());
            }
        }
        Ok(leaks)
    }

    pub fn audit(&self) -> Result<Json, Error> {
        let [p1, p2] = &self.releases;
        for release in &self.releases {
            self.check_raw(release.label().as_bytes())?;
            for raw in release.grant.values() {
                self.check_raw(raw)?;
            }
            self.audit_commit(&release.commit, &release.grant[&release.commit], release)?
                .require_clean()?;
            if let Some(cid) = &release.index {
                let (_, page) = decode_history_index_object(
                    cid,
                    &release.grant[cid],
                    &OBJECTS,
                    &BOUNDS,
                    DRAFT,
                )?;
                if page.entries() != std::slice::from_ref(&release.commit)
                    || page.prev_index() != release.parent.as_ref().and(p1.index.as_ref())
                {
                    return Err("non-public history index".into());
                }
            }
        }
        let other = encode(&p2.tree.root, None, p2.title)?;
        let (_, alternate) = decode_commit_object(
            other.cid(),
            other.raw_bytes(),
            None,
            &OBJECTS,
            &BOUNDS,
            DRAFT,
        )?;
        if other.cid() == &p2.commit
            || alternate.data_root() != &p2.tree.root
            || !alternate.parents().is_empty()
        {
            return Err("changing only ancestry did not change the commit".into());
        }
        // Never install this object. Even its perfectly correct visible
        // links and a denial of the parent cannot hide these two fields.
        let skipped = &self.saves[self.case.skipped];
        let bad = encode(&p2.tree.root, Some(&skipped.cid), &skipped.note)?;
        let leaks = self.audit_commit(bad.cid(), bad.raw_bytes(), p2)?;
        if !leaks.note || !leaks.parent || p2.grant.contains_key(&skipped.cid) {
            return Err("missed disclosing negative control".into());
        }
        Ok(object([
            (
                "same_tree_parentless_commit",
                Json::string(other.cid().to_text()),
            ),
            (
                "negative_commit_bytes",
                Json::uint(bad.raw_bytes().len() as u64),
            ),
            ("private_note_detected", Json::Bool(leaks.note)),
            ("private_parent_detected", Json::Bool(leaks.parent)),
            ("private_only_ids", Json::uint(self.private.len() as u64)),
            ("negative_verdict", Json::string("veto_disclosure")),
        ]))
    }

    pub fn inputs(&self) -> Json {
        let saves = self
            .saves
            .iter()
            .map(|s| {
                object([
                    ("edition", Json::uint(s.number)),
                    ("folder_sha256", Json::string(s.tree.digest())),
                    ("note_sha256", Json::string(sha256_hex(s.note.as_bytes()))),
                ])
            })
            .collect();
        object([
            ("case", Json::string(self.case.name())),
            ("skipped", Json::uint(self.case.skipped as u64)),
            ("archive", Json::Bool(self.case.archive)),
            ("ordered_saves", Json::Array(saves)),
            (
                "approved_releases",
                Json::Array(self.releases.each_ref().map(Release::json).into()),
            ),
            ("photo_sha256", Json::string(self.photo.digest())),
        ])
    }
}

fn private_text(raw: &[u8]) -> bool {
    [
        b"private:".as_slice(),
        b"other.txt",
        b"draft.html",
        b"Edition ",
        b"Local saves:",
    ]
    .iter()
    .any(|marker| raw.windows(marker.len()).any(|w| w == *marker))
}

pub(super) struct Leaks {
    pub note: bool,
    pub parent: bool,
}

impl Leaks {
    pub fn require_clean(&self) -> Result<(), Error> {
        if self.note || self.parent {
            return Err("private note or parent in released commit".into());
        }
        Ok(())
    }
}
