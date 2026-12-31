//! Public v1 handles object framing, CID verification, schema syntax and
//! links. Only the policy fields and detached records have candidate layouts.

use super::*;
use collective_object::{
    COLLECTION_RECORD_DOMAIN_MAGIC, CidVersion, CodecStage, CompressionCodec, EncodedObject,
    FormatPolicy::DurableOnly, HeadPosition, ObjectBounds, SIGNED_HEAD_SIGNING_DOMAIN,
    WriteEncryption, decode_object, decode_public_ref_prefix, decode_uvarint, encode_object,
    encode_uvarint, policy_endorsement_signing_transcript,
};

const BOUNDS: ObjectBounds = ObjectBounds::PUBLIC_V1;
const CID_FORMAT: [u8; 2] = [CidVersion::V1.as_u8(), HashAlgorithm::SHA256.as_u8()];
pub const PUBLIC_FORMAT: [u8; 5] = [1, 1, 1, 1, 1];

struct Input<'a>(&'a [u8]);

impl<'a> Input<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (bytes, rest) = self.0.split_at_checked(n).ok_or(Error::MalformedEncoding)?;
        self.0 = rest;
        Ok(bytes)
    }

    fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().expect("exact length"))
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u(&mut self) -> Result<u64> {
        let (n, rest) = decode_uvarint(self.0)?;
        self.0 = rest;
        Ok(n)
    }

    fn positive(&mut self) -> Result<u64> {
        match self.u()? {
            0 => Err(Error::MalformedEncoding),
            n => Ok(n),
        }
    }

    fn count(&mut self) -> Result<usize> {
        match self.u()? {
            n if n > MAX_KEYS as u64 => Err(Error::BoundsExceeded),
            n => Ok(n as usize),
        }
    }

    fn optional<T>(&mut self, read: impl FnOnce(&mut Self) -> Result<T>) -> Result<Option<T>> {
        match self.byte()? {
            0 => Ok(None),
            1 => read(self).map(Some),
            _ => Err(Error::MalformedEncoding),
        }
    }

    fn end(self) -> Result<()> {
        if !self.0.is_empty() {
            return Err(Error::MalformedEncoding);
        }
        Ok(())
    }

    fn collection(&mut self) -> Result<CollectionId> {
        let (id, rest) =
            CollectionId::decode_prefix(self.0).map_err(|_| Error::MalformedEncoding)?;
        check_id(&id)?;
        self.0 = rest;
        Ok(id)
    }

    fn cid(&mut self) -> Result<Cid> {
        let (cid, rest) = Cid::decode_public_prefix(self.0)?;
        self.0 = rest;
        Ok(cid)
    }

    fn target(&mut self) -> Result<Cid> {
        let cid = self.cid()?;
        cid.check_verifiable(DurableOnly)?;
        Ok(cid)
    }

    fn previous_hash(&mut self) -> Result<HeadHash> {
        let (hash, rest) = HeadHash::decode_prefix(self.0).map_err(|_| Error::MalformedEncoding)?;
        pinned(hash.hash_algorithm().as_u8(), HashAlgorithm::SHA256.as_u8())?;
        self.0 = rest;
        Ok(hash)
    }

    fn time(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.fixed()?))
    }

    fn schema(&mut self) -> Result<PolicySchema> {
        let (schema, rest) = Schema::decode_public_prefix(self.0)?;
        self.0 = rest;
        PolicySchema::new(schema).map_err(|_| Error::MalformedEncoding)
    }

    fn unknown_bytes(&mut self, cap: usize) -> Result<()> {
        let len = self.positive()?;
        if len > cap as u64 {
            return Err(Error::BoundsExceeded);
        }
        self.take(len as usize)?;
        Ok(())
    }

    fn key(&mut self, paired: bool) -> Result<Key> {
        match supported(self.byte()?, ED25519) {
            Err(Error::UnsupportedFormat) => {
                self.unknown_bytes(MAX_KEY_BYTES)?;
                if paired {
                    self.unknown_bytes(MAX_SIG_BYTES)?;
                }
                return Err(Error::UnsupportedFormat);
            }
            result => result?,
        }
        if self.u()? != 32 {
            return Err(Error::MalformedEncoding);
        }
        self.fixed()
    }

    fn quorum(&mut self) -> Result<Quorum> {
        let threshold = self.u()?;
        let count = self.count()?;
        if !(1..=count as u64).contains(&threshold) {
            return Err(Error::InvalidThreshold);
        }
        let mut keys = Vec::new();
        for _ in 0..count {
            let key = self.key(false)?;
            check_order(keys.last(), &key)?;
            keys.push(key);
        }
        Ok(Quorum { threshold, keys })
    }

    fn signatures(&mut self) -> Result<Signatures> {
        let count = self.count()?;
        if count == 0 {
            return Err(Error::MalformedEncoding);
        }
        let mut signatures = Signatures::new();
        for _ in 0..count {
            let key = self.key(true)?;
            check_order(signatures.last().map(|(k, _)| k), &key)?;
            if self.u()? != 64 {
                return Err(Error::MalformedEncoding);
            }
            signatures.push((key, self.fixed()?));
        }
        Ok(signatures)
    }

    fn detached(raw: &'a [u8], kind: u8, version: u8) -> Result<Self> {
        if raw.len() > MAX_RECORD {
            return Err(Error::BoundsExceeded);
        }
        let mut input = Self(
            raw.strip_prefix(COLLECTION_RECORD_DOMAIN_MAGIC)
                .ok_or(Error::MalformedEncoding)?,
        );
        let actual = input.byte()?;
        if matches!(actual, HEAD | ENDORSEMENT) && actual != kind {
            return Err(Error::UnexpectedRecordKind);
        }
        supported(actual, kind)?;
        supported(input.byte()?, version)?;
        Ok(input)
    }

    fn authority(&mut self, endorsement: bool) -> Result<Authority> {
        Ok(Authority {
            collection: self.collection()?,
            epoch: if endorsement {
                self.positive()?
            } else {
                self.u()?
            },
            policy: self.cid()?,
        })
    }
}

fn pinned(id: u8, expected: u8) -> Result<()> {
    match supported(id, expected) {
        Err(Error::UnsupportedFormat) => Err(Error::NonCanonicalFormat),
        result => result,
    }
}

fn check_order(previous: Option<&Key>, key: &Key) -> Result<()> {
    // Every supported key has exactly the same two-octet tag and length.
    if previous.is_some_and(|prev| prev >= key) {
        return Err(Error::UnsortedOrDuplicateKeys);
    }
    Ok(())
}

fn put_key(out: &mut Vec<u8>, key: &Key) {
    out.extend_from_slice(&[ED25519, 32]);
    out.extend_from_slice(key);
}

fn put_signatures(out: &mut Vec<u8>, signatures: &Signatures) {
    encode_uvarint(signatures.len() as u64, out);
    for (key, signature) in signatures {
        put_key(out, key);
        out.push(64);
        out.extend_from_slice(signature);
    }
}

fn put_optional<T>(out: &mut Vec<u8>, value: Option<T>, write: impl FnOnce(&mut Vec<u8>, T)) {
    out.push(u8::from(value.is_some()));
    if let Some(value) = value {
        write(out, value);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Quorum {
    pub threshold: u64,
    pub keys: Vec<Key>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Linkage {
    Genesis([u8; 32]),
    Successor {
        collection: CollectionId,
        previous: Cid,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Policy {
    pub epoch: u64,
    pub linkage: Linkage,
    pub next_format: [u8; 5],
    pub next_schema: PolicySchema,
    pub governance: Quorum,
    pub publishers: Quorum,
    pub minimum: u64,
}

impl Policy {
    pub fn encode(&self) -> Result<EncodedObject> {
        let mut entity = Vec::new();
        POLICY.encode_prefix(&mut entity)?;
        encode_uvarint(self.epoch, &mut entity);
        let links = match &self.linkage {
            Linkage::Genesis(salt) => {
                entity.extend_from_slice(salt);
                entity.extend_from_slice(&CID_FORMAT);
                &[][..]
            }
            Linkage::Successor {
                collection,
                previous,
            } => {
                entity.extend_from_slice(collection.as_canonical_bytes());
                entity.push(0);
                entity.extend_from_slice(previous.as_canonical_bytes());
                core::slice::from_ref(previous)
            }
        };
        entity.extend_from_slice(&self.next_format);
        self.next_schema.as_schema().encode_prefix(&mut entity)?;
        for quorum in [&self.governance, &self.publishers] {
            encode_uvarint(quorum.threshold, &mut entity);
            encode_uvarint(quorum.keys.len() as u64, &mut entity);
            for key in &quorum.keys {
                put_key(&mut entity, key);
            }
        }
        encode_uvarint(self.minimum, &mut entity);
        Ok(encode_object(
            links,
            &entity,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &BOUNDS,
            DurableOnly,
        )?)
    }

    pub fn genesis(expected: &CollectionId, raw: &[u8]) -> Result<(Cid, Self)> {
        check_id(expected)?;
        if raw.len() > BOUNDS.max_raw_object_bytes {
            return Err(Error::RawObjectTooLarge);
        }
        if collection_id(raw) != *expected {
            return Err(Error::GenesisBindingMismatch);
        }
        let cid = Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, raw)?;
        let policy = Self::decode(&cid, raw, false)?;
        if policy.epoch != 0 {
            return Err(Error::PolicySequenceMismatch);
        }
        Ok((cid, policy))
    }

    pub fn check_schedule(&self) -> Result<()> {
        if self.next_format != PUBLIC_FORMAT {
            return Err(Error::UnsupportedFormat);
        }
        if self.next_schema.as_schema() != POLICY {
            return Err(Error::UnsupportedSchema(self.next_schema.clone()));
        }
        Ok(())
    }

    pub fn successor(cid: &Cid, raw: &[u8]) -> Result<Self> {
        Self::decode(cid, raw, true)
    }

    fn decode(cid: &Cid, raw: &[u8], pinned_schema: bool) -> Result<Self> {
        let object = decode_object(cid, raw, None, &BOUNDS, DurableOnly).map_err(|error| {
            let pin_violation = matches!(
                &error,
                ObjectError::UnknownEnvelopeVersion { .. }
                    | ObjectError::UnsupportedCodec {
                        stage: CodecStage::PayloadCodecVersion
                            | CodecStage::Compression
                            | CodecStage::Encryption,
                        ..
                    }
            );
            match Error::from(error) {
                Error::UnsupportedFormat if pinned_schema && pin_violation => {
                    Error::NonCanonicalFormat
                }
                other => other,
            }
        })?;
        let mut input = Input(object.entity_bytes());
        let actual = input.schema()?;
        if actual.as_schema() != POLICY {
            return Err(if pinned_schema {
                Error::NonCanonicalSchema {
                    expected: PolicySchema::new(POLICY).unwrap(),
                    actual,
                }
            } else {
                Error::UnsupportedSchema(actual)
            });
        }
        let epoch = input.u()?;
        let linkage = if epoch == 0 {
            let salt = input.fixed()?;
            supported(input.byte()?, CID_FORMAT[0])?;
            pinned(input.byte()?, CID_FORMAT[1])?;
            Linkage::Genesis(salt)
        } else {
            let collection = input.collection()?;
            let (reference, rest) = decode_public_ref_prefix(input.0)?;
            input.0 = rest;
            Linkage::Successor {
                collection,
                previous: reference.cid().clone(),
            }
        };
        let next_format = input.fixed::<5>()?;
        for id in next_format {
            match id {
                0 | 0xff => return Err(Error::MalformedEncoding),
                _ if is_draft_id(id) => return Err(Error::DraftNotAllowed),
                _ => {}
            }
        }
        let policy = Self {
            epoch,
            linkage,
            next_format,
            next_schema: input.schema()?,
            governance: input.quorum()?,
            publishers: input.quorum()?,
            minimum: input.positive()?,
        };
        input.end()?;
        object.verify_required_links(match &policy.linkage {
            Linkage::Genesis(_) => None,
            Linkage::Successor { previous, .. } => Some(previous),
        })?;
        Ok(policy)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Authority {
    pub collection: CollectionId,
    pub epoch: u64,
    pub policy: Cid,
}

impl Authority {
    pub fn check_format(&self) -> Result<()> {
        if self.policy.version() != CidVersion::V1
            || self.policy.hash_algorithm() != HashAlgorithm::SHA256
        {
            return Err(Error::NonCanonicalFormat);
        }
        Ok(())
    }

    fn append(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self.collection.as_canonical_bytes());
        encode_uvarint(self.epoch, out);
        out.extend_from_slice(self.policy.as_canonical_bytes());
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Endorsement {
    pub authority: Authority,
    pub signatures: Signatures,
}

impl Endorsement {
    pub fn decode(raw: &[u8]) -> Result<Self> {
        let mut input = Input::detached(raw, ENDORSEMENT, ENDORSEMENT_V1)?;
        let value = Self {
            authority: input.authority(true)?,
            signatures: input.signatures()?,
        };
        input.end()?;
        Ok(value)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = COLLECTION_RECORD_DOMAIN_MAGIC.to_vec();
        out.extend_from_slice(&[ENDORSEMENT, ENDORSEMENT_V1]);
        self.authority.append(&mut out);
        put_signatures(&mut out, &self.signatures);
        out
    }

    pub fn transcript(&self) -> Vec<u8> {
        let a = &self.authority;
        policy_endorsement_signing_transcript(&a.collection, a.epoch, &a.policy)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Head {
    pub authority: Authority,
    pub seq: u64,
    pub publication_number: u64,
    pub target: Cid,
    pub previous: Option<HeadHash>,
    pub history_index: Option<Cid>,
    pub issued_at: Option<u64>,
    pub valid_until: Option<u64>,
    pub signatures: Signatures,
}

impl Head {
    pub fn decode(raw: &[u8]) -> Result<Self> {
        let mut input = Input::detached(raw, HEAD, HEAD_V1)?;
        let authority = input.authority(false)?;
        let seq = input.positive()?;
        let publication_number = input.positive()?;
        let target = input.target()?;
        let previous = input.optional(Input::previous_hash)?;
        let history_index = input.optional(Input::target)?;
        let issued_at = input.optional(Input::time)?;
        let valid_until = input.optional(Input::time)?;
        if valid_until.is_some() && (issued_at.is_none() || issued_at > valid_until) {
            return Err(Error::MalformedEncoding);
        }
        let signatures = input.signatures()?;
        input.end()?;
        Ok(Self {
            authority,
            seq,
            publication_number,
            target,
            previous,
            history_index,
            issued_at,
            valid_until,
            signatures,
        })
    }

    pub fn position(&self) -> HeadPosition {
        HeadPosition::new(self.authority.epoch, self.seq)
    }

    pub fn body(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.push(HEAD_V1);
        self.authority.append(&mut out);
        encode_uvarint(self.seq, &mut out);
        encode_uvarint(self.publication_number, &mut out);
        out.extend_from_slice(self.target.as_canonical_bytes());
        put_optional(&mut out, self.previous.as_ref(), |out, hash| {
            out.extend_from_slice(hash.as_canonical_bytes())
        });
        put_optional(&mut out, self.history_index.as_ref(), |out, cid| {
            out.extend_from_slice(cid.as_canonical_bytes())
        });
        for time in [self.issued_at, self.valid_until] {
            put_optional(&mut out, time, |out, t| {
                out.extend_from_slice(&t.to_be_bytes())
            });
        }
        out
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = COLLECTION_RECORD_DOMAIN_MAGIC.to_vec();
        out.push(HEAD);
        out.extend_from_slice(&self.body());
        put_signatures(&mut out, &self.signatures);
        out
    }

    pub fn transcript(&self) -> Vec<u8> {
        let mut out = SIGNED_HEAD_SIGNING_DOMAIN.to_vec();
        out.extend_from_slice(&self.body());
        out
    }
}
