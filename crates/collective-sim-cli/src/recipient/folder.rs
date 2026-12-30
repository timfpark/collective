//! One fixed encrypted graph, independent of recipient count and wrapping.
//! Only the edited leaf and its two ancestors get new keys in edition two.

use collective_host::{DagNode, decode_dag_node_for_ref};
use collective_object::{EncodedObject, ObjectError, ObjectKey, ObjectRef, WriteEncryption};
use collective_runtime::{ChaCha20Rng, DeterministicRngExt};

use super::{Archive, BOUNDS, DRAFT, Result, raw};
use crate::dag_workload::encode_fixture_node;

const ORIGINAL: &[u8] = b"synthetic photo v1";
const CORRECTION: &[u8] = b"synthetic photo v2";
const UNCHANGED: &[u8] = b"unchanged second photo";
const SIBLING: &[u8] = b"private music recording";

pub(super) struct Edition {
    pub root: ObjectRef,
    pub album: ObjectRef,
    pub photo: ObjectRef,
}

pub(super) struct Folder {
    pub first: Edition,
    pub next: Edition,
    pub objects: Vec<EncodedObject>,
    pub sibling: ObjectRef,
    unchanged: ObjectRef,
}

impl Folder {
    pub fn build() -> Result<Self> {
        let mut random = ChaCha20Rng::from_seed_u64(541);
        let mut objects = Vec::new();
        let mut store = |node| -> Result<ObjectRef> {
            let key = ObjectKey::from_array(random.fill_array());
            let object = encode_fixture_node(
                &node,
                WriteEncryption::DraftAeadV1 {
                    key: &key,
                    nonce: random.fill_array(),
                },
            )?;
            let reference = ObjectRef::keyed(object.cid().clone(), key);
            objects.push(object);
            Ok(reference)
        };
        let unchanged = store(DagNode::leaf(UNCHANGED))?;
        let sibling = store(DagNode::leaf(SIBLING))?;
        let mut edition = |bytes: &[u8]| -> Result<Edition> {
            let photo = store(DagNode::leaf(bytes))?;
            let album = store(DagNode::branch([
                (b"photo", photo.clone()),
                (b"other", unchanged.clone()),
            ]))?;
            let root = store(DagNode::branch([
                (b"album", album.clone()),
                (b"music", sibling.clone()),
            ]))?;
            Ok(Edition { root, album, photo })
        };
        Ok(Self {
            first: edition(ORIGINAL)?,
            next: edition(CORRECTION)?,
            objects,
            sibling,
            unchanged,
        })
    }

    pub fn private_markers(&self) -> impl Iterator<Item = &[u8]> {
        [&self.first, &self.next]
            .into_iter()
            .flat_map(|e| [&e.root, &e.album, &e.photo])
            .chain([&self.sibling, &self.unchanged])
            .map(|r| r.key().expect("encrypted fixture").as_bytes())
            .chain([ORIGINAL, UNCHANGED, SIBLING])
    }

    pub fn check_blind(&self, archive: &Archive) -> Result<()> {
        for object in &self.objects {
            let bytes = raw(archive, object.cid())?;
            if !matches!(
                decode_dag_node_for_ref(&object.public_ref(), bytes, &BOUNDS, DRAFT),
                Err(ObjectError::MissingPermission)
            ) {
                return Err("bare CID did not require read permission".into());
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) enum Scope {
    Original,
    Album,
    Edited,
}

/// Start with just the recovered capability. Every further key must come
/// from a verified parent, never from the fixture or a peer.
pub(super) fn read(archive: &Archive, grant: ObjectRef, scope: Scope) -> Result<Vec<ObjectRef>> {
    let mut recovered = Vec::new();
    let mut open = |reference: &ObjectRef| -> Result<DagNode> {
        if !reference.is_keyed() {
            return Err("unexpected public child".into());
        }
        let bytes = raw(archive, reference.cid())?;
        let (_, node) = decode_dag_node_for_ref(reference, bytes, &BOUNDS, DRAFT)?;
        if node.as_branch().is_some_and(|children| children.len() != 2) {
            return Err("unexpected child in granted scope".into());
        }
        recovered.push(reference.clone());
        Ok(node)
    };
    let album = if matches!(scope, Scope::Album) {
        grant
    } else {
        let root = open(&grant)?;
        let sibling = root.child(b"music").ok_or("missing sibling")?;
        if open(sibling)?.as_leaf() != Some(SIBLING) {
            return Err("wrong sibling content".into());
        }
        root.child(b"album").ok_or("missing album")?.clone()
    };
    let album = open(&album)?;
    let photo = open(album.child(b"photo").ok_or("missing edited path")?)?;
    let other = open(album.child(b"other").ok_or("missing shared path")?)?;
    let expected = match scope {
        Scope::Original | Scope::Album => ORIGINAL,
        Scope::Edited => CORRECTION,
    };
    if photo.as_leaf() != Some(expected) || other.as_leaf() != Some(UNCHANGED) {
        return Err("wrong album content".into());
    }
    Ok(recovered)
}

/// Give the former reader all the new bytes and every key recovered
/// from the old edition. Missing bytes are not evidence of denial.
pub(super) fn require_denial(
    archive: &Archive,
    recovered: &[ObjectRef],
    forbidden: &[&ObjectRef],
) -> Result<()> {
    for target in forbidden {
        let bytes = raw(archive, target.cid())?;
        for prior in recovered {
            let key = prior.key().ok_or("expected a recovered key")?;
            let attempted = ObjectRef::keyed(target.cid().clone(), key.clone());
            if !matches!(
                decode_dag_node_for_ref(&attempted, bytes, &BOUNDS, DRAFT),
                Err(ObjectError::DecryptionFailed)
            ) {
                return Err("out-of-scope object did not reject key".into());
            }
        }
    }
    Ok(())
}
