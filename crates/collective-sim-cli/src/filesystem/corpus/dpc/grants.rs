//! Only the application gets credentials. The helper receives the same bare
//! roots and raw objects as it does for the public controls.

use std::collections::{BTreeMap, BTreeSet};

use chacha20::ChaCha20Rng;
use collective_fs::draft::directory::{DIRECTORY_V1, EntryKind};
use collective_fs::draft::file::{DATA_V1, FILE_V1};
use collective_host::GetObjectRequest;
use collective_object::{Cid, ObjectError, ObjectRef};
use collective_runtime::DeterministicRng;
use hpke::{
    Deserializable, Kem, Serializable,
    kem::{MlKem768, XWing},
    rand_core::SeedableRng,
};
use zeroize::Zeroizing;

use super::super::graph::Objects;
use super::codec::{BOUNDS, CIPHER, Policy};
use super::fixture::{ALBUM, FAMILY, Files, Inputs, REVOKED, SIBLING};
use super::{Arm, Json, Recipients, Result, count, local, object};
use crate::recipient::{credential, envelope};

#[derive(Default)]
pub(super) struct Grants {
    pub roots: BTreeMap<Cid, Cid>,
    pub extras: Vec<Cid>,
    pub objects: Objects,
    pub card_bytes: usize,
    pub key_bytes: usize,
    pub slots: usize,
    pub record_bytes: usize,
    pub audit: Vec<Json>,
    pub benchmark: Vec<Json>,
    recovery: Zeroizing<Vec<u8>>,
}

impl Grants {
    pub fn issue(arm: Arm, input: &Inputs, files: &Files, bench: bool) -> Result<Self> {
        match arm.recipients {
            Recipients::Public => Ok(Self::default()),
            Recipients::MlKem(n) => issue::<MlKem768>(arm, input, files, n, bench),
            Recipients::XWing(n) => issue::<XWing>(arm, input, files, n, bench),
        }
    }

    pub fn open(&self, recipients: Recipients, cid: &Cid, raw: &[u8]) -> Result<ObjectRef> {
        fn recover<K: Kem>(cid: &Cid, raw: &[u8], bytes: &[u8], n: usize) -> Result<ObjectRef> {
            let key =
                K::PrivateKey::from_bytes(bytes).map_err(|_| "invalid recovery credential")?;
            let (reference, attempts) = envelope::scan::<K>(cid, raw, &key)?;
            if n != attempts {
                return Err("incomplete grant scan".into());
            }
            reference.ok_or_else(|| "recovery credential denied".into())
        }
        match recipients {
            Recipients::Public => Err("public control has no envelope".into()),
            Recipients::MlKem(n) => recover::<MlKem768>(cid, raw, &self.recovery, n),
            Recipients::XWing(n) => recover::<XWing>(cid, raw, &self.recovery, n),
        }
    }
}

/// Sort only after checking the sender's complete card-to-slot assignment.
/// The actual opener always scans the entire canonical envelope.
fn issue<K: Kem>(arm: Arm, input: &Inputs, files: &Files, n: usize, bench: bool) -> Result<Grants> {
    let seed = (u64::from(K::KEM_ID) << 48) | ((n as u64) << 16) | 544;
    let mut rng = ChaCha20Rng::seed_from_u64(seed);
    let (keys, cards): (Vec<_>, Vec<_>) = (0..n + 3)
        .map(|_| K::gen_keypair_with_rng(&mut rng))
        .unzip();
    let (added, guest, stranger) = (n, n + 1, n + 2);
    let mut grants = Grants {
        card_bytes: (n + 2) * K::PublicKey::size(),
        key_bytes: (n + 2) * K::PrivateKey::size(),
        recovery: credential::<K>(&keys[0]),
        ..Grants::default()
    };
    let policy = arm.policy();
    let mut old = None;
    let mut delegated = None;
    // Match cards across encodings, but don't reuse sender coins for
    // different capabilities. Neither stream depends on network draws.
    let mut sender = collective_runtime::ChaCha20Rng::from_seed_u64(input.w.draw.data)
        .derive_crypto_stream(&format!("dpc-5/{}/{}/grants", input.case.name(), arm.id()));
    for (c, frame) in input.w.checkpoints.iter().zip(&files.frames) {
        let Some(frame) = frame else { continue };
        let mut targets = vec![(c.id, frame.root.clone(), 0..n, 0)];
        if c.id == FAMILY {
            let album = child(policy, &files.objects, &frame.root, ALBUM)?;
            targets.push(("add", frame.root.clone(), 0..n + 1, added));
            targets.push(("delegate", album, guest..guest + 1, guest));
        }
        for (j, (action, target, range, reader)) in targets.into_iter().enumerate() {
            let slots_seed = sender.next_u64();
            let cards = &cards[range.clone()];
            let slots =
                envelope::wrap::<K>(&target, cards, &mut ChaCha20Rng::seed_from_u64(slots_seed))?;
            for (slot, key) in slots.iter().zip(&keys[range]) {
                if envelope::unwrap_slot::<K>(target.cid(), slot, key)?.as_ref() != Some(&target) {
                    return Err("recipient did not recover the intended scope".into());
                }
            }
            let encoded = envelope::encode(target.cid(), slots)?;
            let cid = encoded.cid();
            let raw = encoded.raw_bytes();
            let layout = envelope::Layout::new::<K>(target.cid())?;
            if raw.len() != layout.bytes(cards.len()) {
                return Err("unreconciled access record".into());
            }
            grants.slots += cards.len();
            grants.record_bytes += cards.len() * layout.record;
            let open = |index: usize| -> Result<Option<ObjectRef>> {
                let (result, scanned) = envelope::scan::<K>(cid, raw, &keys[index])?;
                if scanned != cards.len() {
                    return Err("partial recipient scan".into());
                }
                Ok(result)
            };
            let recovered = open(reader)?.ok_or("reader missing from grant")?;
            if recovered != target || (reader != guest && open(guest)?.is_some()) {
                return Err("wrong or overly broad grant".into());
            }
            let checked = match action {
                FAMILY => {
                    if open(added)?.is_some() {
                        return Err("reader authorized before add".into());
                    }
                    Some("original readers only; added reader and guest denied")
                }
                "add" => {
                    old = Some(recovered);
                    Some("added reader opens unchanged root; guest denied")
                }
                "delegate" => {
                    delegated = Some(recovered);
                    Some("guest opens album only")
                }
                REVOKED => {
                    if open(added)?.is_some() || open(stranger)?.is_some() {
                        return Err("revoked or unrelated credential opened new grant".into());
                    }
                    grants.audit.push(audit_scopes(
                        policy,
                        &files.objects,
                        old.as_ref().ok_or("missing added reader")?,
                        delegated.as_ref().ok_or("missing delegation")?,
                        &recovered,
                    )?);
                    Some("revoked, guest and unrelated credentials denied")
                }
                _ => None,
            };
            if let Some(checked) = checked {
                grants.audit.push(object([
                    ("action", Json::string(action)),
                    ("scanned_slots", count(cards.len())),
                    ("envelope_bytes", count(raw.len())),
                    ("checked_policies", Json::string(checked)),
                ]));
                if bench {
                    grants.benchmark.push(local::grant::<K>(
                        action,
                        &target,
                        cards,
                        &keys[reader],
                        slots_seed,
                        &encoded,
                    )?);
                }
            }
            if j == 0 {
                if grants
                    .roots
                    .insert(target.cid().clone(), cid.clone())
                    .is_some()
                {
                    return Err("new private edition reused an earlier root".into());
                }
            } else {
                grants.extras.push(cid.clone());
            }
            grants.objects.insert(cid.clone(), raw.into());
        }
    }
    if grants.extras.len() != 2 || grants.audit.len() != 5 {
        return Err("incomplete membership lifecycle".into());
    }
    let mut markers = Zeroizing::new(Vec::new());
    for key in &keys {
        markers.push(prefix(&credential::<K>(key))?);
    }
    for card in &cards {
        markers.push(prefix(&card.to_bytes())?);
    }
    let mut distinct = BTreeMap::new();
    for reference in files.frames.iter().flatten().flat_map(|f| f.refs.values()) {
        let key = reference.key().ok_or("plaintext private object")?;
        if let Some(previous) = distinct.insert(reference.cid(), key) {
            if previous != key {
                return Err("inconsistent reused key".into());
            }
        } else {
            markers.push(prefix(key.as_bytes())?);
        }
    }
    markers.sort_unstable();
    if distinct.len() != files.objects.len() || markers.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err("incomplete key audit or duplicate key material".into());
    }
    for (cid, raw) in &files.objects {
        let bare = ObjectRef::public(cid.clone());
        if !matches!(CIPHER.open(&bare, raw, policy.codec.header().compression(), &BOUNDS),
            Err(e) if e.downcast_ref() == Some(&ObjectError::MissingPermission))
        {
            return Err("bare helper CID did not require permission".into());
        }
    }
    markers.extend([
        prefix(b"hello-world.html")?,
        prefix(b"Private notes outside")?,
        prefix(b"<p>2025 post from")?,
    ]);
    audit_visible(&mut markers, &files.objects, &grants.objects)?;
    grants.audit.push(object([
        ("action", Json::string("blind_helper")),
        ("bare_denials", count(distinct.len())),
        ("literal_markers_checked", count(markers.len())),
        ("disclosures", Json::uint(0)),
    ]));
    Ok(grants)
}

fn prefix(bytes: &[u8]) -> Result<[u8; 16]> {
    Ok(*bytes.first_chunk().ok_or("short marker")?)
}

/// A literal-disclosure check, not evidence of anonymity. Pre-filter on
/// the first two bytes to keep scans linear in the size of the archive.
pub(super) fn audit_visible(
    markers: &mut [[u8; 16]],
    files: &Objects,
    grants: &Objects,
) -> Result<()> {
    markers.sort_unstable();
    let mut possible = Zeroizing::new(vec![0u8; 65536]);
    let index = |w: &[u8]| usize::from(u16::from_le_bytes([w[0], w[1]]));
    for marker in markers.iter() {
        possible[index(marker)] = 1;
    }
    let leaks = |raw: &[u8]| {
        raw.windows(16).any(|w| {
            possible[index(w)] != 0 && markers.binary_search_by(|m| m.as_slice().cmp(w)).is_ok()
        })
    };
    if !leaks(markers.first().ok_or("empty disclosure audit")?) {
        return Err("missed synthetic disclosure".into());
    }
    for (cid, bytes) in files.iter().chain(grants) {
        if leaks(bytes) || leaks(&GetObjectRequest::new(cid.clone()).encode()) {
            return Err("private marker in host-visible bytes".into());
        }
    }
    Ok(())
}

fn child(policy: Policy, objects: &Objects, root: &ObjectRef, path: &str) -> Result<ObjectRef> {
    let mut reference = root.clone();
    for name in path.split('/') {
        let dir = policy.decode(&reference, &objects[reference.cid()], &DIRECTORY_V1)?;
        reference = dir
            .lookup(name)?
            .ok_or("missing delegated path")?
            .child
            .clone();
    }
    Ok(reference)
}

/// Recover the actual authority of a grant from checked parents, not from
/// the writer's table. Verify every leaf even when no probe requested it.
fn walk(policy: Policy, objects: &Objects, root: &ObjectRef) -> Result<BTreeMap<Cid, ObjectRef>> {
    let mut pending = vec![(EntryKind::Directory, root.clone())];
    let mut held = BTreeMap::new();
    while let Some((kind, r)) = pending.pop() {
        let raw = objects.get(r.cid()).ok_or("incomplete permission audit")?;
        match kind {
            EntryKind::Directory => {
                let dir = policy.decode(&r, raw, &DIRECTORY_V1)?;
                pending.extend(dir.entries().iter().map(|e| (e.kind, e.child.clone())));
            }
            EntryKind::File => {
                let file = policy.decode(&r, raw, &FILE_V1)?;
                for part in file.parts() {
                    let cid = part.child.cid();
                    let raw = objects.get(cid).ok_or("missing delegated data")?;
                    part.check_length(policy.decode(&part.child, raw, &DATA_V1)?)?;
                    held.insert(cid.clone(), part.child.clone());
                }
            }
        }
        held.insert(r.cid().clone(), r);
    }
    Ok(held)
}

fn audit_scopes(
    policy: Policy,
    objects: &Objects,
    prior: &ObjectRef,
    album: &ObjectRef,
    next: &ObjectRef,
) -> Result<Json> {
    let guest = walk(policy, objects, album)?;
    let before = walk(policy, objects, prior)?;
    let after = walk(policy, objects, next)?;
    let changed: BTreeSet<_> = after.keys().filter(|c| !before.contains_key(*c)).collect();
    let outside = [
        prior.cid().clone(),
        child(policy, objects, prior, "photos")?.cid().clone(),
        child(policy, objects, prior, SIBLING)?.cid().clone(),
    ];
    if guest.len() < 2
        || changed.len() < 4
        || !guest.keys().any(|c| after.contains_key(c))
        || !guest
            .iter()
            .all(|(cid, reference)| before.get(cid) == Some(reference))
    {
        return Err("missing changed path or retained sibling".into());
    }
    let changed_targets = changed.len();
    for (held, forbidden) in [(&guest, outside.iter().collect()), (&before, changed)] {
        for cid in forbidden {
            let raw = &objects[cid];
            for reference in held.values() {
                let key = reference.key().ok_or("unkeyed private child")?;
                let wrong = ObjectRef::keyed(cid.clone(), key.clone());
                if !matches!(CIPHER.open(&wrong, raw, policy.codec.header().compression(), &BOUNDS),
                    Err(e) if e.downcast_ref() == Some(&ObjectError::DecryptionFailed))
                {
                    return Err("out-of-scope target did not reject prior authority".into());
                }
            }
        }
    }
    Ok(object([
        ("action", Json::string("offline_scope_check")),
        ("album_objects", count(guest.len())),
        (
            "parent_and_sibling_denials",
            count(guest.len() * outside.len()),
        ),
        ("fresh_objects", count(changed_targets)),
        ("old_key_denials", count(before.len() * changed_targets)),
    ]))
}
