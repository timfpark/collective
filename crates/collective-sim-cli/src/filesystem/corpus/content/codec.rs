//! DPC-3b only. These two draft encryption tags are local to this experiment.
//! Neither the public codec nor the simulation placeholder can open them.

use aegis::aegis256::Aegis256;
use collective_object::{
    Cid, CompressionCodec, DecodedObject, EncryptionCodec, EnvelopeVersion, FormatPolicy,
    HashAlgorithm, ObjectBounds, ObjectEnvelope, ObjectError, ObjectKey, ObjectRef,
    PayloadCodecHeader, PayloadCodecVersion, SerializationCodec, WriteEncryption,
    decode_object_for_ref, decode_object_ref_prefix, decode_payload_codec_header,
    decode_public_ref_prefix, encode_envelope_with_policy, encode_object,
    verify_and_decode_envelope,
};
use collective_runtime::{ChaCha20Rng, DeterministicRng};
use orion::hazardous::cae::xchacha20poly1305blake2b as ctx;
use zeroize::Zeroizing;

use super::Error;
use super::fixture::{BOUNDS, PUBLIC};
use crate::filesystem::DRAFT;

pub(in crate::filesystem::corpus) const TAG_BYTES: usize = 32;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::filesystem::corpus) enum Suite {
    OrionCtx,
    Aegis256,
}

impl Suite {
    pub const ALL: [Self; 2] = [Self::OrionCtx, Self::Aegis256];

    pub fn id(self) -> &'static str {
        match self {
            Self::OrionCtx => "orion_ctx",
            Self::Aegis256 => "aegis_256",
        }
    }

    pub fn nonce_bytes(self) -> usize {
        match self {
            Self::OrionCtx => 24,
            Self::Aegis256 => 32,
        }
    }

    fn header(self, compression: CompressionCodec) -> PayloadCodecHeader {
        let tag = match self {
            Self::OrionCtx => 0xd1,
            Self::Aegis256 => 0xd2,
        };
        PayloadCodecHeader::from_raw_parts(
            PayloadCodecVersion::DRAFT_V1,
            SerializationCodec::DRAFT_NAMESPACED_V1,
            compression,
            EncryptionCodec::from_u8(tag),
        )
    }

    pub(in crate::filesystem::corpus) fn seal(
        self,
        rng: &mut ChaCha20Rng,
        links: Vec<Cid>,
        entity: &[u8],
        compression: CompressionCodec,
        bounds: &ObjectBounds,
    ) -> Result<(ObjectRef, Vec<u8>), Error> {
        let prefix = ObjectEnvelope::new(
            EnvelopeVersion::DRAFT_V1,
            links,
            self.header(compression).to_bytes().to_vec(),
        )?;
        let mut raw = encode_envelope_with_policy(&prefix, bounds, DRAFT)?;
        let ad_len = raw.len();
        let size = ad_len + self.nonce_bytes() + entity.len() + TAG_BYTES;
        if size > bounds.max_raw_object_bytes {
            return Err(ObjectError::RawObjectTooLarge {
                actual: size,
                limit: bounds.max_raw_object_bytes,
            }
            .into());
        }
        let mut key = vec![0; ObjectKey::RECOMMENDED_LEN];
        rng.fill_bytes(&mut key);
        let key = ObjectKey::from_vec(key)?;
        raw.resize(size, 0);
        let (ad, body) = raw.split_at_mut(ad_len);
        let (nonce, sealed) = body.split_at_mut(self.nonce_bytes());
        rng.fill_bytes(nonce);
        match self {
            Self::OrionCtx => {
                let (key, nonce) = ctx_parameters(&key, nonce)?;
                ctx::seal(&key, &nonce, entity, Some(ad), sealed)
                    .map_err(|_| "CTX encryption failed")?;
            }
            Self::Aegis256 => {
                let (ciphertext, tag) = sealed.split_at_mut(entity.len());
                ciphertext.copy_from_slice(entity);
                let cipher = aegis(&key, nonce)?;
                tag.copy_from_slice(&cipher.encrypt_in_place(ciphertext, ad));
            }
        }
        Ok((ObjectRef::keyed(Cid::from_draft_sha256(&raw), key), raw))
    }

    pub(in crate::filesystem::corpus) fn open(
        self,
        reference: &ObjectRef,
        raw: &[u8],
        allowed: CompressionCodec,
        bounds: &ObjectBounds,
    ) -> Result<Opened, Error> {
        let envelope = verify_and_decode_envelope(reference.cid(), raw, bounds, DRAFT)?;
        let (header, body) = decode_payload_codec_header(envelope.payload_section())?;
        header.check_object_ref(reference)?;
        if envelope.version() != EnvelopeVersion::DRAFT_V1
            || (header != self.header(CompressionCodec::NONE) && header != self.header(allowed))
        {
            return Err("outside the selected content encryption suite".into());
        }
        let key = private_key(reference)?;
        // Authenticate the original bytes, including the canonical link count.
        let ad = &raw[..raw.len() - body.len()];
        let (nonce, sealed) = body
            .split_at_checked(self.nonce_bytes())
            .ok_or(ObjectError::DecryptionFailed)?;
        let len = sealed
            .len()
            .checked_sub(TAG_BYTES)
            .ok_or(ObjectError::DecryptionFailed)?;
        let mut entity = Zeroizing::new(vec![0; len]);
        match self {
            Self::OrionCtx => {
                let (key, nonce) = ctx_parameters(key, nonce)?;
                ctx::open(&key, &nonce, sealed, Some(ad), &mut entity)
                    .map_err(|_| ObjectError::DecryptionFailed)?;
            }
            Self::Aegis256 => {
                let (ciphertext, tag) = sealed.split_at(len);
                entity.copy_from_slice(ciphertext);
                aegis(key, nonce)?
                    .decrypt_in_place(&mut entity, tag.try_into()?, ad)
                    .map_err(|_| ObjectError::DecryptionFailed)?;
            }
        }
        Ok(Opened::Private(envelope, entity))
    }
}

fn ctx_parameters(key: &ObjectKey, nonce: &[u8]) -> Result<(ctx::SecretKey, ctx::Nonce), Error> {
    Ok((
        ctx::SecretKey::try_from(key.as_bytes()).map_err(|_| "invalid CTX key length")?,
        ctx::Nonce::try_from(nonce).map_err(|_| "invalid CTX nonce length")?,
    ))
}

fn aegis(key: &ObjectKey, nonce: &[u8]) -> Result<Aegis256<TAG_BYTES>, Error> {
    Ok(Aegis256::new(key.as_bytes().try_into()?, nonce.try_into()?))
}

fn private_key(reference: &ObjectRef) -> Result<&ObjectKey, Error> {
    let key = reference.key().ok_or(ObjectError::MissingPermission)?;
    reference.cid().check_verifiable(DRAFT)?;
    if reference.cid().hash_algorithm() != HashAlgorithm::DRAFT_SHA256
        || key.len() != ObjectKey::RECOMMENDED_LEN
    {
        return Err("invalid private object reference".into());
    }
    Ok(key)
}

/// The caller pins one arm for the entire graph, never inferred from a child.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Arm {
    PublicV1,
    Private(Suite),
}

impl Arm {
    pub fn policy(self) -> FormatPolicy {
        match self {
            Self::PublicV1 => PUBLIC,
            Self::Private(_) => DRAFT,
        }
    }

    pub fn validate_child(self, reference: &ObjectRef) -> Result<(), Error> {
        match self {
            Self::PublicV1 => reference.validate_public()?,
            Self::Private(_) => {
                private_key(reference)?;
            }
        }
        Ok(())
    }

    pub fn child(self, fields: &[u8]) -> Result<(ObjectRef, &[u8]), Error> {
        match self {
            Self::PublicV1 => Ok(decode_public_ref_prefix(fields)?),
            Self::Private(_) => {
                let (child, rest) = decode_object_ref_prefix(fields)?;
                private_key(&child)?;
                Ok((child, rest))
            }
        }
    }

    pub fn open(self, reference: &ObjectRef, raw: &[u8]) -> Result<Opened, Error> {
        match self {
            Self::PublicV1 => Ok(Opened::Public(decode_object_for_ref(
                reference, raw, &BOUNDS, PUBLIC,
            )?)),
            Self::Private(suite) => suite.open(reference, raw, CompressionCodec::NONE, &BOUNDS),
        }
    }
}

pub(in crate::filesystem::corpus) enum Opened {
    Public(DecodedObject),
    Private(ObjectEnvelope, Zeroizing<Vec<u8>>),
}

impl Opened {
    pub fn parts(&self) -> (&ObjectEnvelope, &[u8]) {
        match self {
            Self::Public(decoded) => (decoded.envelope(), decoded.entity_bytes()),
            Self::Private(envelope, entity) => (envelope, entity),
        }
    }
}

pub(super) struct Writer {
    pub arm: Arm,
    rng: ChaCha20Rng,
}

impl Writer {
    /// Reproducible, disposable synthetic material only. Keep drawing across
    /// edits and benchmark repetitions; never reset at an object boundary.
    pub fn new(arm: Arm, size: usize, purpose: &str) -> Self {
        let id = match arm {
            Arm::PublicV1 => "public_v1",
            Arm::Private(suite) => suite.id(),
        };
        let rng = ChaCha20Rng::from_seed_u64(604)
            .derive_crypto_stream(&format!("dpc-3b/{id}/{size}/{purpose}"));
        Self { arm, rng }
    }

    pub fn encode(
        &mut self,
        links: Vec<Cid>,
        entity: Vec<u8>,
    ) -> Result<(ObjectRef, Vec<u8>), Error> {
        match self.arm {
            Arm::PublicV1 => {
                let (cid, raw) = encode_object(
                    &links,
                    &entity,
                    CompressionCodec::NONE,
                    WriteEncryption::None,
                    &BOUNDS,
                    PUBLIC,
                )?
                .into_parts();
                Ok((ObjectRef::public(cid), raw))
            }
            Arm::Private(suite) => suite.seal(
                &mut self.rng,
                links,
                &Zeroizing::new(entity),
                CompressionCodec::NONE,
                &BOUNDS,
            ),
        }
    }
}
