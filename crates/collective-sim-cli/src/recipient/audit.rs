//! Driver-only checks. No recipient list, oracle, private key or decrypted
//! reference is passed into the storage or transport harness.

use collective_object::{Cid, EncodedObject, ObjectRef};
use hpke::{Deserializable, Kem, Serializable};
use zeroize::Zeroizing;

use super::folder::{self, Folder, Scope};
use super::{Archive, Grant, Json, Result, count, credential, envelope, object, raw};

/// Detect literal disclosure, not cryptographic linkability. Check short
/// prefixes so the scan need not compare every byte with a thousand keys.
pub(super) fn disclosure<K: Kem>(
    folder: &Folder,
    objects: &[EncodedObject],
    cards: &[K::PublicKey],
    keys: &[K::PrivateKey],
) -> Result<()> {
    let mut markers = Zeroizing::new(Vec::<[u8; 16]>::new());
    let mut add = |bytes: &[u8]| -> Result<()> {
        markers.push(*bytes.first_chunk().ok_or("short private marker")?);
        Ok(())
    };
    for bytes in folder.private_markers() {
        add(bytes)?;
    }
    for card in cards {
        add(&card.to_bytes())?;
    }
    for key in keys {
        add(&credential::<K>(key))?;
    }
    markers.sort_unstable();
    for item in objects {
        if item.raw_bytes().windows(16).any(|window| {
            markers
                .binary_search_by(|bytes| bytes.as_slice().cmp(window))
                .is_ok()
        }) {
            return Err("synthetic private marker in host-visible bytes".into());
        }
    }
    Ok(())
}

pub(super) fn read<K: Kem>(
    archive: &Archive,
    id: &Cid,
    key: &K::PrivateKey,
    scope: Scope,
) -> Result<(Vec<ObjectRef>, usize)> {
    let (grant, attempts) = envelope::scan::<K>(id, raw(archive, id)?, key)?;
    let grant = grant.ok_or("missing authorized grant")?;
    Ok((folder::read(archive, grant, scope)?, attempts))
}

pub(super) fn recover<K: Kem>(
    archive: &Archive,
    id: &Cid,
    backup_key: &[u8],
) -> Result<(Vec<ObjectRef>, usize)> {
    let key = K::PrivateKey::from_bytes(backup_key).map_err(|_| "invalid recovery material")?;
    read::<K>(archive, id, &key, Scope::Edited)
}

pub(super) fn check_read<K: Kem>(grant: &Grant<K>, result: &(Vec<ObjectRef>, usize)) -> Result<()> {
    if result.0.first() != Some(grant.target) || result.1 != grant.cards.len() {
        return Err("wrong capability or incomplete recipient scan".into());
    }
    Ok(())
}

fn denied<K: Kem>(archive: &Archive, grant: &Grant<K>, key: &K::PrivateKey) -> Result<usize> {
    let id = grant.encoded.cid();
    let (capability, attempts) = envelope::scan::<K>(id, raw(archive, id)?, key)?;
    if capability.is_some() || attempts != grant.cards.len() {
        return Err("unexpected grant or incomplete denial".into());
    }
    Ok(attempts)
}

pub(super) fn offline<K: Kem>(
    folder: &Folder,
    grants: &[Grant<K>],
    retained: &Archive,
    recovered: &Archive,
    backup_key: &[u8],
    stranger: &K::PrivateKey,
) -> Result<Json> {
    let [initial, added, album, next] = grants else {
        return Err("incomplete grant exercise".into());
    };
    folder.check_blind(retained)?;
    let mut scans = Vec::new();
    for grant in grants {
        let result = read::<K>(retained, grant.encoded.cid(), grant.opener, grant.scope)?;
        check_read(grant, &result)?;
        let (refs, attempts) = result;
        scans.push(object([
            ("operation", Json::string(grant.name)),
            ("authorized_attempts", count(attempts)),
            (
                "non_recipient_attempts",
                count(denied(retained, grant, stranger)?),
            ),
            ("content_objects_opened", count(refs.len())),
        ]));
        match grant.scope {
            Scope::Album => folder::require_denial(
                retained,
                &refs,
                &[
                    &folder.first.root,
                    &folder.sibling,
                    &folder.next.album,
                    &folder.next.photo,
                ],
            )?,
            Scope::Original => folder::require_denial(
                retained,
                &refs,
                &[&folder.next.root, &folder.next.album, &folder.next.photo],
            )?,
            Scope::Edited => {}
        }
    }
    denied(retained, initial, added.opener)?;
    for whole in [initial, added, next] {
        denied(retained, whole, album.opener)?;
    }
    let revoked = denied(retained, next, added.opener)?;
    let restore = recover::<K>(recovered, next.encoded.cid(), backup_key)?;
    check_read(next, &restore)?;
    if recovered.len() != restore.0.len() + 1 {
        return Err("recovery did not fetch exactly the new edition".into());
    }
    Ok(object([
        ("reopens", Json::Array(scans)),
        ("round_trips", Json::uint(0)),
        ("revoked_attempts", count(revoked)),
        ("recovery_attempts", count(restore.1)),
        ("recovery_objects_opened", count(recovered.len())),
        ("recovery_credential_bytes", count(backup_key.len())),
        (
            "wrong_recovery_attempts",
            count(denied(recovered, next, stranger)?),
        ),
        (
            "revocation",
            Json::string("old and reused objects readable; fresh edit and ancestors denied"),
        ),
        (
            "delegation",
            Json::string("album only; parent and sibling denied"),
        ),
        (
            "blind_storage",
            Json::string("verified bytes alone did not open content"),
        ),
    ]))
}
