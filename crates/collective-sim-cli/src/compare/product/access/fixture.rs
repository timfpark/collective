//! Two sibling subtrees. Change one leaf, keep the other subtree byte for
//! byte, and omit the last recipient from the second commit's envelope.
//! The driver holds the expected answers; the reader navigates from a grant.

use std::collections::BTreeMap;

use collective_host::{
    CommitOptions, CommitParentRef, DagNode, DagNodeEdit, DagTraversalError,
    DraftAccessGrantResolver, EditOptions, Host, ObjectEncryption, PublishAccessEnvelope,
    PublishOptions, ReadError,
};
use collective_object::{Cid, CompressionCodec, ObjectError, ObjectKey, ObjectRef};
use collective_sim::SimLocalStore;
use collective_storage::LocalStoreError;

use super::{Error, Json, object};

const ORIGINAL: &[u8] = b"synthetic page: 1890";
const CORRECTION: &[u8] = b"synthetic page: 1891";
const UNCHANGED: &[u8] = b"synthetic shared page";
const EDIT: [&str; 2] = ["private", "page"];

pub(super) struct Edition {
    pub envelope: Cid,
    pub recipients: u64,
    pub envelope_bytes: u64,
    pub commit_bytes: u64,
    pub dag_bytes: u64,
    commit: ObjectRef,
    root: ObjectRef,
    branch: ObjectRef,
    protected: ObjectRef,
    shared_branch: ObjectRef,
    shared: ObjectRef,
    answer: &'static [u8],
}

async fn initial(host: &Host) -> Result<(ObjectRef, u64), Error> {
    let mut batch = Vec::new();
    let mut add = |node| -> Result<ObjectRef, Error> {
        let (object, reference) =
            host.encode_dag_node(&node, CompressionCodec::NONE, ObjectEncryption::Keyed)?;
        batch.push(object);
        Ok(reference)
    };
    let protected = add(DagNode::leaf(ORIGINAL))?;
    let shared = add(DagNode::leaf(UNCHANGED))?;
    let left = add(DagNode::branch([("page", protected)]))?;
    let right = add(DagNode::branch([("page", shared)]))?;
    let root = add(DagNode::branch([("private", left), ("shared", right)]))?;
    let published = host
        .publish_dag(batch, root, &PublishOptions::new())
        .await?;
    Ok((published.root_ref, published.bytes_written))
}

fn child(node: &DagNode, name: &str) -> Result<ObjectRef, Error> {
    node.child(name)
        .filter(|r| r.is_keyed())
        .cloned()
        .ok_or_else(|| "missing keyed child".into())
}

impl Edition {
    pub async fn save(
        host: &Host,
        members: &[ObjectKey],
        prior: Option<&Self>,
    ) -> Result<Self, Error> {
        let (root, dag_bytes, parents, answer) = if let Some(old) = prior {
            let edit = host
                .edit_dag_node(
                    &old.root,
                    DagNodeEdit::set_leaf(EDIT, CORRECTION),
                    &EditOptions::new().with_require_exact_diff(true),
                )
                .await?;
            if edit.exact_changed_objects() != Some(3)
                || edit.exact_new_bytes() != Some(edit.bytes_written)
            {
                return Err("inexact protected edit".into());
            }
            (
                edit.root_ref,
                edit.bytes_written,
                vec![CommitParentRef::bare(old.commit.cid().clone())],
                CORRECTION,
            )
        } else {
            let (root, bytes) = initial(host).await?;
            (root, bytes, Vec::new(), ORIGINAL)
        };
        let grant = PublishAccessEnvelope::for_draft_recipients(members.iter().cloned());
        let saved = host
            .commit_edition(
                parents,
                root.clone(),
                "synthetic edition",
                &CommitOptions::new().with_access_envelope(grant),
            )
            .await?;
        let grant = saved.access_envelope.ok_or("missing commit envelope")?;
        let envelope_bytes = host.store().object_size(&grant.cid).await?;
        let commit_bytes = host.store().object_size(saved.commit_ref.cid()).await?;
        if grant.envelope.slots().len() != members.len()
            || grant.envelope.target_cid() != saved.commit_ref.cid()
            || saved.bytes_written != envelope_bytes + commit_bytes
        {
            return Err("inconsistent commit or membership".into());
        }
        let tree = host.read_dag_node(&root).await?.node;
        let branch = child(&tree, "private")?;
        let shared_branch = child(&tree, "shared")?;
        let protected = child(&host.read_dag_node(&branch).await?.node, "page")?;
        let shared = child(&host.read_dag_node(&shared_branch).await?.node, "page")?;
        if prior.is_some_and(|old| old.shared_branch != shared_branch || old.shared != shared) {
            return Err("lost unchanged subtree during forward revocation".into());
        }
        Ok(Self {
            envelope: grant.cid,
            recipients: grant.envelope.slots().len() as u64,
            envelope_bytes,
            commit_bytes,
            dag_bytes,
            commit: saved.commit_ref,
            root,
            branch,
            protected,
            shared_branch,
            shared,
            answer,
        })
    }

    fn restricted(&self) -> [(&'static str, &ObjectRef); 4] {
        [
            ("commit", &self.commit),
            ("root", &self.root),
            ("branch", &self.branch),
            ("protected", &self.protected),
        ]
    }

    pub fn encrypted(&self) -> impl Iterator<Item = (&'static str, &ObjectRef)> {
        self.restricted().into_iter().chain([
            ("shared_branch", &self.shared_branch),
            ("shared", &self.shared),
        ])
    }

    pub fn publisher_pins(&self) -> [&Cid; 3] {
        [&self.envelope, self.commit.cid(), self.root.cid()]
    }

    /// The two cold readers differ only in whether the commit capability
    /// is already available. Both must verify the identical edited page.
    pub async fn cold_open(&self, reader: &Host, key: Option<&ObjectKey>) -> Result<u64, Error> {
        let opened = match key {
            Some(key) => {
                reader
                    .read_commit_via_envelope(
                        &self.envelope,
                        &DraftAccessGrantResolver::new(key.clone()),
                    )
                    .await?
            }
            None => reader.read_commit(&self.commit).await?,
        };
        let page = reader
            .resolve_dag_node_path(opened.commit.data_root(), &EDIT)
            .await?;
        if opened.cid != *self.commit.cid()
            || page.value.as_leaf() != Some(self.answer)
            || page.path_cids.last() != Some(self.protected.cid())
            || opened.telemetry.local_hits + page.telemetry.local_hits != 0
        {
            return Err("[INVARIANT_FAIL] incomplete cold access control".into());
        }
        Ok(opened.telemetry.remote_fetches + page.telemetry.remote_fetches)
    }
}

fn failure(err: ReadError) -> Result<Json, Error> {
    Ok(Json::string(match err {
        ReadError::Object {
            source: ObjectError::MissingPermission,
            ..
        } => "missing_permission",
        ReadError::Object {
            source: ObjectError::DecryptionFailed,
            ..
        } => "wrong_key",
        ReadError::UnavailableLocally { .. } => "unavailable",
        _ => return Err("[INVARIANT_FAIL] unknown retained read result".into()),
    }))
}

async fn page(
    reader: &Host,
    root: &ObjectRef,
    path: &[&str],
    expected: &[u8],
) -> Result<Json, Error> {
    match reader.resolve_dag_node_path(root, path).await {
        Ok(read) if read.value.as_leaf() == Some(expected) => Ok(Json::string("verified")),
        Err(DagTraversalError::Read { source, .. }) => failure(source),
        _ => Err("[INVARIANT_FAIL] incorrect protected path or content".into()),
    }
}

async fn full(reader: &Host, edition: &Edition, key: &ObjectKey) -> Result<Json, Error> {
    let resolver = DraftAccessGrantResolver::new(key.clone());
    let mut answers = BTreeMap::new();
    for (label, path, expected) in [
        ("protected", EDIT, edition.answer),
        ("shared", ["shared", "page"], UNCHANGED),
    ] {
        let answer = match reader
            .read_commit_via_envelope(&edition.envelope, &resolver)
            .await
        {
            Ok(read) if read.encrypted && read.cid == *edition.commit.cid() => {
                page(reader, read.commit.data_root(), &path, expected).await?
            }
            Ok(_) => return Err("[INVARIANT_FAIL] incorrect wrapped commit".into()),
            Err(err) => failure(err)?,
        };
        answers.insert(label.into(), answer);
    }
    Ok(Json::Object(answers))
}

fn opened<T>(result: Result<T, ReadError>) -> Result<Json, Error> {
    match result {
        Ok(_) => Ok(Json::string("verified")),
        Err(err) => failure(err),
    }
}

/// A delegated reader starts with just the shared branch. A former member
/// additionally retains the old edition's capabilities at every level.
async fn limited(
    reader: &Host,
    edition: &Edition,
    shared: &ObjectRef,
    former: Option<(&Edition, &ObjectKey)>,
) -> Result<Json, Error> {
    let mut answers = BTreeMap::new();
    answers.insert(
        "shared".into(),
        page(reader, shared, &["page"], UNCHANGED).await?,
    );
    if let Some((_, key)) = former {
        let resolver = DraftAccessGrantResolver::new(key.clone());
        answers.insert(
            "envelope".into(),
            opened(
                reader
                    .read_commit_via_envelope(&edition.envelope, &resolver)
                    .await,
            )?,
        );
    }
    for (index, (label, target)) in edition.restricted().into_iter().enumerate() {
        let held = former.map_or(shared, |(old, _)| old.restricted()[index].1);
        let key = held.key().ok_or("missing prior capability")?;
        let attempt = ObjectRef::keyed(target.cid().clone(), key.clone());
        answers.insert(
            label.into(),
            opened(reader.local_reader().read_object(&attempt).await)?,
        );
    }
    Ok(Json::Object(answers))
}

pub(super) async fn probe(
    reader: &Host,
    helper: &Host,
    members: &[ObjectKey],
    edition: &Edition,
    prior: Option<&Edition>,
) -> Result<Json, Error> {
    let revoked = members.last().ok_or("empty membership")?;
    let shared = &prior.unwrap_or(edition).shared_branch;
    let former = match prior {
        None => full(reader, edition, revoked).await?,
        Some(old) => limited(reader, edition, shared, Some((old, revoked))).await?,
    };
    let mut blind = BTreeMap::new();
    for (name, target) in edition.encrypted() {
        let bare = ObjectRef::public(target.cid().clone());
        blind.insert(
            name.into(),
            opened(helper.local_reader().read_object(&bare).await)?,
        );
    }
    Ok(object([
        ("authorized", full(reader, edition, &members[0]).await?),
        ("retained", full(reader, edition, &members[1]).await?),
        ("revoked", former),
        ("subtree", limited(reader, edition, shared, None).await?),
        ("blind_helper", Json::Object(blind)),
    ]))
}

/// Use the actual plaintext outer envelope for the downgrade, then damage
/// the retained reader's copy only, after the successful path checks.
pub(super) async fn controls(
    reader: &Host,
    store: &SimLocalStore,
    edition: &Edition,
) -> Result<(u64, u64), Error> {
    let local = reader.local_reader();
    let key = edition.commit.key().ok_or("missing commit key")?;
    local
        .read_object(&ObjectRef::public(edition.envelope.clone()))
        .await?;
    let keyed = ObjectRef::keyed(edition.envelope.clone(), key.clone());
    let downgrade = match local.read_object(&keyed).await {
        Err(ReadError::Object {
            source: ObjectError::ReferenceCodecMismatch,
            ..
        }) => 0,
        Ok(_) => 1,
        _ => return Err("[INVARIANT_FAIL] inconclusive downgrade control".into()),
    };
    local.read_object(&edition.protected).await?;
    if !store.corrupt_stored_object(edition.protected.cid()) {
        return Err("missing corruption control".into());
    }
    let corrupt = match local.read_object(&edition.protected).await {
        Err(ReadError::LocalStore {
            source: LocalStoreError::CorruptLocalData(_),
            ..
        }) => 0,
        Ok(_) => 1,
        _ => return Err("[INVARIANT_FAIL] inconclusive corruption control".into()),
    };
    Ok((downgrade, corrupt))
}
