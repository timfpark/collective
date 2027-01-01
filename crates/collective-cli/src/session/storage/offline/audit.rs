//! Inspect application records without repairing them. A missing volume
//! must not prevent a verified restore, or authorize writing a new history.

use std::collections::BTreeMap;
use std::path::Path;

use collective_object::public_collection::{self, Endorsement, Head, Outcome, Reader, Request};
use collective_object::{
    Cid, CollectionId, FormatPolicy::DurableOnly, HeadPosition, decode_uvarint,
};
use collective_storage::protection::TemporaryValue as Bytes;
use collective_storage::{LocalStore, LocalStoreError, MetadataNamespace as Namespace};
use collective_working_folder::catalog::{BindingRecord, EDITIONS, FOLDERS};
use collective_working_folder::{Catalog, Error as FolderError};
use zeroize::Zeroize;

use super::{Failure, overlap};

const POLICIES: Namespace = Namespace::COLLECTION_POLICIES;
const HEADS: Namespace = Namespace::COLLECTION_HEADS;

type Result<T> = std::result::Result<T, LocalStoreError>;

async fn row(store: &dyn LocalStore, ns: &Namespace, key: &[u8]) -> Result<Bytes> {
    store
        .get_metadata(ns, key)
        .await?
        .map(Bytes)
        .ok_or_else(|| {
            LocalStoreError::CorruptLocalData("missing authenticated recovery metadata".into())
        })
}

pub(super) async fn check_destination(
    store: &dyn LocalStore,
    path: &Path,
) -> std::result::Result<(), Failure> {
    for key in store.list_metadata_keys(&FOLDERS).await? {
        let bytes = row(store, &FOLDERS, &key).await?;
        if overlap(BindingRecord::decode(&key, &bytes.0)?.path(), path) {
            return Err(Failure::Archive);
        }
    }
    Ok(())
}

pub(super) struct Review {
    pub text: String,
    pub ready: bool,
}

impl Drop for Review {
    fn drop(&mut self) {
        self.text.zeroize();
    }
}

pub(super) async fn inspect(store: &dyn LocalStore, account: &Path) -> Result<Review> {
    let mut review = Review {
        text: String::new(),
        ready: false,
    };
    let text = &mut review.text;
    let mut ready = true;
    let folders = store.list_metadata_keys(&FOLDERS).await?;
    for (i, key) in folders.iter().enumerate() {
        let bytes = row(store, &FOLDERS, key).await?;
        let binding = BindingRecord::decode(key, &bytes.0)?;
        drop(bytes);
        let location = binding.check_location();
        ready &= location.is_ok();
        let state = match location {
            Ok(()) => "matched",
            Err(FolderError::Changed(_)) => "changed",
            Err(FolderError::Inaccessible { .. }) => "missing or inaccessible",
            Err(_) => "unverified",
        };
        let last = binding
            .saved_base()
            .map_or_else(|| "none".into(), |e| e.number.to_string());
        text.push_str(&format!(
            "Folder {} {:?}: {state}; last recorded edition: {last}.\n",
            i + 1,
            binding.path()
        ));
    }
    let editions = store.list_metadata_keys(&EDITIONS).await?.len();
    let tips = store
        .list_metadata_keys(&Namespace::COLLECTION_LOCAL_COMMITS)
        .await?;
    let history_pins = store
        .list_metadata_keys(&Namespace::COLLECTION_HISTORY_PINS)
        .await?;
    // The catalog verifies receipts, parentage, pins, graphs and exact
    // pending tips. Don't silently ignore a tip outside its key space.
    let catalog = match Catalog::open(account, store).await {
        Ok(_) => true,
        Err(FolderError::Storage(e)) if !e.is_corrupt_local_data() => return Err(e),
        Err(_) => false,
    };
    let history =
        catalog && tips.iter().all(|k| folders.binary_search(k).is_ok()) && history_pins.is_empty();
    ready &= history;
    text.push_str(&format!(
        "Local history: {} folders, {editions} receipts, {} tips, {} independent history pins; {}.\n",
        folders.len(), tips.len(), history_pins.len(), if history { "verified" } else { "proof incomplete" }
    ));

    let conflicts = store
        .list_metadata_keys(&Namespace::COLLECTION_EQUIVOCATIONS)
        .await?
        .len();
    let mut collections = BTreeMap::<CollectionId, Floors>::new();
    let mut invalid = 0;
    for ns in [&POLICIES, &HEADS] {
        for key in store.list_metadata_keys(ns).await? {
            let bytes = row(store, ns, &key).await?;
            if add_floor(&mut collections, ns, &key, &bytes.0).is_none() {
                invalid += 1;
            }
        }
    }
    ready &= conflicts == 0 && invalid == 0;
    text.push_str(&format!(
        "Policy/head floors: {} collections, {conflicts} conflicts, {invalid} unrecognized records.\n",
        collections.len()
    ));
    for (id, floors) in collections {
        let verified = floors.verify(store, &id).await?;
        ready &= verified;
        let policy = floors
            .anchor
            .as_ref()
            .map_or_else(|| "missing".into(), |(seq, cid)| format!("{seq} ({cid})"));
        let head = floors.latest.map_or_else(
            || "none".into(),
            |pos| format!("{}:{}", pos.policy_seq, pos.seq),
        );
        text.push_str(&format!(
            "{}: policy {policy}; latest head {head}; {}.\n",
            id.to_text(),
            if verified {
                "verified"
            } else {
                "missing or conflicting proof"
            }
        ));
    }
    review.ready = ready;
    Ok(review)
}

// Keep the verified rollback floor distinct from the readable pointer.
// Map the host's policy selectors to the frozen public verifier; never
// interpret a draft certificate or an unverified numeric floor as proof.
#[derive(Default)]
struct Floors {
    anchor: Option<(u64, Cid)>,
    trusted: Option<(u64, Cid)>,
    genesis: Option<Cid>,
    certificates: BTreeMap<u64, Cid>,
    latest: Option<HeadPosition>,
    active: Option<HeadPosition>,
}

fn add_floor(
    all: &mut BTreeMap<CollectionId, Floors>,
    ns: &Namespace,
    key: &[u8],
    bytes: &[u8],
) -> Option<()> {
    let (id, suffix) = CollectionId::decode_prefix(key).ok()?;
    id.check_verifiable(DurableOnly).ok()?;
    let floors = all.entry(id.clone()).or_default();
    if *ns == HEADS {
        let head = Head::decode(bytes, DurableOnly).ok()?;
        if head.authority.collection != id {
            return None;
        }
        match suffix {
            [] => floors.latest = Some(head.position()),
            [1] => floors.active = Some(head.position()),
            _ => return None,
        }
    } else if suffix.is_empty() || suffix == [1] {
        let (seq, rest) = decode_uvarint(bytes).ok()?;
        let anchor = (
            seq,
            Cid::from_canonical_bytes_with_policy(rest, DurableOnly).ok()?,
        );
        if suffix.is_empty() {
            floors.anchor = Some(anchor);
        } else {
            floors.trusted = Some(anchor);
        }
    } else if suffix == [0; 8] {
        floors.genesis = Some(Cid::from_canonical_bytes_with_policy(bytes, DurableOnly).ok()?);
    } else {
        let authority = Endorsement::decode(bytes, DurableOnly).ok()?.authority;
        if authority.collection != id
            || authority.policy.as_canonical_bytes() != suffix
            || floors
                .certificates
                .insert(authority.epoch, authority.policy)
                .is_some()
        {
            return None;
        }
    }
    Some(())
}

impl Floors {
    async fn verify(&self, store: &dyn LocalStore, id: &CollectionId) -> Result<bool> {
        match self.proof(store, id).await {
            Err(LocalStoreError::UnavailableLocally) => Ok(false),
            result => result,
        }
    }

    async fn proof(&self, store: &dyn LocalStore, id: &CollectionId) -> Result<bool> {
        let (Some((last, accepted)), Some(genesis)) = (&self.anchor, &self.genesis) else {
            return Ok(false);
        };
        if *last >= public_collection::MAX_CHAIN as u64
            || self.certificates.len() as u64 != *last
            || self.active > self.latest
        {
            return Ok(false);
        }
        let budget = 2 * public_collection::MAX_CHAIN * public_collection::MAX_RECORD
            + 2 * collective_object::ObjectBounds::PUBLIC_V1.max_raw_object_bytes;
        let raw = Bytes(store.get_object(genesis).await?);
        let Ok(mut proof) = Reader::start(id.clone(), &raw.0, budget, DurableOnly) else {
            return Ok(false);
        };
        drop(raw);
        for epoch in 0..=*last {
            if epoch != 0 {
                let Some(cid) = self.certificates.get(&epoch) else {
                    return Ok(false);
                };
                let key = [id.as_canonical_bytes(), cid.as_canonical_bytes()].concat();
                let cert = row(store, &POLICIES, &key).await?;
                let raw = Bytes(store.get_object(cid).await?);
                if !matches!(
                    proof.policy(epoch, Some(&raw.0), Some(&cert.0)),
                    Ok(Outcome::Advance)
                ) {
                    return Ok(false);
                }
            }
            for (position, active) in [(self.active, true), (self.latest, false)] {
                let Some(pos) = position.filter(|p| p.policy_seq == epoch) else {
                    continue;
                };
                let mut key = id.as_canonical_bytes().to_vec();
                if active {
                    key.push(1);
                }
                let raw = row(store, &HEADS, &key).await?;
                let Ok(head) = Head::decode(&raw.0, DurableOnly) else {
                    return Ok(false);
                };
                let commit = Bytes(store.get_object(&head.target).await?);
                let request = Request {
                    now: 0,
                    historical: false,
                    minimum: None,
                };
                if !matches!(
                    proof.head(&raw.0, Some(&commit.0), request),
                    Ok(Outcome::Advance | Outcome::Replay | Outcome::Refresh)
                ) || proof.floor() != Some(pos)
                {
                    return Ok(false);
                }
            }
        }
        let matches = |epoch, cid: &Cid| proof.policy_at(epoch).is_some_and(|(got, _)| got == cid);
        Ok(matches(0, genesis)
            && matches(*last, accepted)
            && self
                .trusted
                .as_ref()
                .is_none_or(|(epoch, cid)| matches(*epoch, cid))
            && proof.floor() == self.latest)
    }
}
