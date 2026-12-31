//! Direct grants only. HPKE owns the entire one-shot operation, including
//! the hybrid KEM. Neither the profile nor a recipient hint goes on the wire.

use chacha20::ChaCha20Rng;
use collective_object::{
    AccessEnvelope, AccessSlot, Cid, CompressionCodec, EncodedObject, ObjectKey, ObjectRef,
    decode_access_envelope_object, decode_object_ref, encode_access_envelope_object,
    encode_object_ref, uvarint_encoded_len,
};
use hpke::{
    Deserializable, HpkeError, Kem, OpModeR, OpModeS, Serializable,
    aead::{AeadTag, ChaCha20Poly1305},
    kdf::HkdfSha256,
    single_shot_open, single_shot_seal_with_rng,
};
use zeroize::Zeroizing;

use super::{BOUNDS, DRAFT, Json, Result, count, object};

const INFO: &[u8] = b"Collective DPC-4 synthetic access grant";

pub(crate) fn encode(target: &Cid, mut slots: Vec<AccessSlot>) -> Result<EncodedObject> {
    slots.sort_unstable();
    let envelope = AccessEnvelope::new(target.clone(), slots, Vec::new(), None)?;
    Ok(encode_access_envelope_object(
        &envelope,
        CompressionCodec::NONE,
        &BOUNDS,
        DRAFT,
    )?)
}

/// Price the existing draft framing, including both copies of the target
/// CID. Only the count and the length-prefixed slots vary with the audience.
pub(crate) struct Layout {
    fixed: usize,
    grant: usize,
    encapsulation: usize,
    tag: usize,
    pub slot: usize,
    pub record: usize,
    pub capacity: usize,
}

impl Layout {
    pub fn new<K: Kem>(target: &Cid) -> Result<Self> {
        let fixed = encode(target, vec![])?.raw_bytes().len() - uvarint_encoded_len(0);
        let key = ObjectKey::RECOMMENDED_LEN;
        let grant = 1 + target.as_canonical_bytes().len() + uvarint_encoded_len(key as u64) + key;
        let encapsulation = K::EncappedKey::size();
        let tag = AeadTag::<ChaCha20Poly1305>::size();
        let slot = encapsulation + grant + tag;
        let record = uvarint_encoded_len(slot as u64) + slot;
        let available = BOUNDS.max_raw_object_bytes - fixed;
        let mut capacity = available / record;
        while capacity * record + uvarint_encoded_len(capacity as u64) > available {
            capacity -= 1;
        }
        Ok(Self {
            fixed,
            grant,
            encapsulation,
            tag,
            slot,
            record,
            capacity,
        })
    }

    pub fn bytes(&self, n: usize) -> usize {
        self.fixed + uvarint_encoded_len(n as u64) + self.record * n
    }

    pub fn check(&self, n: usize) -> Result<()> {
        if !(1..=self.capacity).contains(&n) {
            return Err("unsupported direct recipient count".into());
        }
        Ok(())
    }

    pub fn json(&self) -> Json {
        object([
            ("encapsulation_bytes", count(self.encapsulation)),
            ("wrapped_capability_bytes", count(self.grant)),
            ("tag_bytes", count(self.tag)),
            ("slot_bytes", count(self.slot)),
            ("length_prefixed_slot_bytes", count(self.record)),
            ("max_direct_slots", count(self.capacity)),
            ("max_envelope_bytes", count(self.bytes(self.capacity))),
            ("first_unsupported_slots", count(self.capacity + 1)),
            (
                "oversize_bytes_required",
                count(self.bytes(self.capacity + 1)),
            ),
        ])
    }
}

/// Return slots in sender order for an independent per-card check before
/// sorting. The sender's correspondence is never available to a reader.
pub(crate) fn wrap<K: Kem>(
    target: &ObjectRef,
    cards: &[K::PublicKey],
    rng: &mut ChaCha20Rng,
) -> Result<Vec<AccessSlot>> {
    if target.key().map(ObjectKey::len) != Some(ObjectKey::RECOMMENDED_LEN) {
        return Err("expected a keyed draft target".into());
    }
    let layout = Layout::new::<K>(target.cid())?;
    layout.check(cards.len())?;
    let plaintext = Zeroizing::new(encode_object_ref(target));
    let aad = target.cid().as_canonical_bytes();
    let mut slots = Vec::with_capacity(cards.len());
    for card in cards {
        let (enc, ciphertext) = single_shot_seal_with_rng::<ChaCha20Poly1305, HkdfSha256, K>(
            &OpModeS::Base,
            card,
            INFO,
            &plaintext,
            aad,
            rng,
        )
        .map_err(|_| "HPKE grant creation failed")?;
        let mut bytes = Vec::with_capacity(layout.slot);
        bytes.extend_from_slice(&enc.to_bytes());
        bytes.extend_from_slice(&ciphertext);
        if bytes.len() != layout.slot {
            return Err("unexpected wrapped grant size".into());
        }
        slots.push(AccessSlot::new(bytes)?);
    }
    Ok(slots)
}

pub(crate) fn unwrap_slot<K: Kem>(
    target: &Cid,
    slot: &AccessSlot,
    key: &K::PrivateKey,
) -> Result<Option<ObjectRef>> {
    let (enc, ciphertext) = slot
        .as_bytes()
        .split_at_checked(K::EncappedKey::size())
        .ok_or("truncated encapsulation")?;
    let enc = K::EncappedKey::from_bytes(enc).map_err(|_| "invalid encapsulation")?;
    let plaintext = match single_shot_open::<ChaCha20Poly1305, HkdfSha256, K>(
        &OpModeR::Base,
        key,
        &enc,
        INFO,
        ciphertext,
        target.as_canonical_bytes(),
    ) {
        Ok(bytes) => Zeroizing::new(bytes),
        Err(HpkeError::OpenError) => return Ok(None),
        Err(_) => return Err("HPKE grant operation failed".into()),
    };
    let grant = decode_object_ref(&plaintext)?;
    if grant.cid() != target || grant.key().map(ObjectKey::len) != Some(ObjectKey::RECOMMENDED_LEN)
    {
        return Err("invalid or misbound capability".into());
    }
    Ok(Some(grant))
}

/// Do the same number of trials for a hit anywhere and a miss. This is a
/// work bound, not a claim of constant time or recipient anonymity.
pub(crate) fn scan<K: Kem>(
    cid: &Cid,
    raw: &[u8],
    key: &K::PrivateKey,
) -> Result<(Option<ObjectRef>, usize)> {
    let (decoded, envelope) = decode_access_envelope_object(cid, raw, 1, &BOUNDS, DRAFT)?;
    let target = envelope.target_cid();
    let layout = Layout::new::<K>(target)?;
    let slots = envelope.slots();
    layout.check(slots.len())?;
    if decoded.codec_header().compression() != CompressionCodec::NONE
        || envelope.roster().is_some()
        || !envelope.subgroup_links().is_empty()
        || raw.len() != layout.bytes(slots.len())
        || slots.iter().any(|slot| slot.len() != layout.slot)
    {
        return Err("not a direct trial envelope".into());
    }
    let mut found = None;
    let mut attempts = 0;
    for slot in slots {
        attempts += 1;
        if let Some(grant) = unwrap_slot::<K>(target, slot, key)?
            && found.replace(grant).is_some()
        {
            return Err("ambiguous recipient grant".into());
        }
    }
    Ok((found, attempts))
}
