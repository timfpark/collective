//! Public v1 handles object framing, CID verification, schema syntax and links.
//! Detached messages are not objects. Framing a record never authorizes it.

use super::*;
use crate::{
    COLLECTION_RECORD_DOMAIN_MAGIC, CidVersion, CodecStage, CompressionCodec, EncodedObject,
    EnvelopeVersion, FormatPolicy::DurableOnly, HeadPosition, ObjectBounds, PayloadCodecVersion,
    SIGNED_HEAD_SIGNING_DOMAIN, SerializationCodec, WriteEncryption, decode_object,
    decode_public_ref_prefix, decode_uvarint, encode_object, encode_uvarint,
    policy_endorsement_signing_transcript,
};

const BOUNDS: ObjectBounds = ObjectBounds::PUBLIC_V1;
const CID_FORMAT: [u8; 2] = [CidVersion::V1.as_u8(), HashAlgorithm::SHA256.as_u8()];

/// The five public-object-v1 identifiers in the supported successor pin.
pub const PUBLIC_FORMAT: [u8; 5] = [
    CID_FORMAT[0],
    CID_FORMAT[1],
    EnvelopeVersion::V1.as_u8(),
    PayloadCodecVersion::V1.as_u8(),
    SerializationCodec::NAMESPACED_V1.as_u8(),
];

/// Decode one supported binary ID, with no trailing bytes.
pub fn decode_collection_id(raw: &[u8], format: FormatPolicy) -> Result<CollectionId> {
    durable(format)?;
    let mut input = Input(raw);
    let id = input.collection()?;
    input.end()?;
    Ok(id)
}

/// Accept only `col-` followed by the 70 lowercase hex digits of a v1 ID.
pub fn decode_collection_text(text: &str, format: FormatPolicy) -> Result<CollectionId> {
    durable(format)?;
    if text.len() != 74 {
        return Err(Error::MalformedEncoding);
    }
    let bytes = CollectionId::decode_text_bytes(text).map_err(|_| Error::MalformedEncoding)?;
    decode_collection_id(&bytes, format)
}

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

    fn count(&mut self, threshold: Option<u64>) -> Result<usize> {
        let count = check_count(self.u()?, threshold)?;
        if count > self.0.len() {
            return Err(Error::MalformedEncoding);
        }
        Ok(count)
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
        let &[version, hash, _] = self.0.first_chunk().ok_or(Error::MalformedEncoding)?;
        registry(version)?;
        registry(hash)?;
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
        let &[hash, _] = self.0.first_chunk().ok_or(Error::MalformedEncoding)?;
        registry(hash)?;
        let (hash, rest) = HeadHash::decode_prefix(self.0).map_err(|_| Error::MalformedEncoding)?;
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
        let count = self.count(Some(threshold))?;
        let mut keys = Vec::new();
        for _ in 0..count {
            let key = self.key(false)?;
            check_order(keys.last(), &key)?;
            keys.push(key);
        }
        Ok(Quorum { threshold, keys })
    }

    fn signatures(&mut self) -> Result<Signatures> {
        let count = self.count(None)?;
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

fn check_count(count: u64, threshold: Option<u64>) -> Result<usize> {
    if count > MAX_KEYS as u64 {
        return Err(Error::BoundsExceeded);
    }
    if threshold.is_some_and(|n| !(1..=count).contains(&n)) {
        return Err(Error::InvalidThreshold);
    }
    if count == 0 {
        return Err(Error::MalformedEncoding);
    }
    Ok(count as usize)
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

fn put_signatures(out: &mut Vec<u8>, signatures: &Signatures) -> Result<()> {
    check_count(signatures.len() as u64, None)?;
    encode_uvarint(signatures.len() as u64, out);
    let mut previous = None;
    for (key, signature) in signatures {
        check_order(previous, key)?;
        previous = Some(key);
        put_key(out, key);
        out.push(64);
        out.extend_from_slice(signature);
    }
    if out.len() > MAX_RECORD {
        return Err(Error::BoundsExceeded);
    }
    Ok(())
}

fn put_optional<T>(out: &mut Vec<u8>, value: Option<T>, write: impl FnOnce(&mut Vec<u8>, T)) {
    out.push(u8::from(value.is_some()));
    if let Some(value) = value {
        write(out, value);
    }
}

/// A policy's strictly increasing verification keys and required signer count.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Quorum {
    pub threshold: u64,
    pub keys: Vec<Key>,
}

/// Supply a fresh 32-byte salt at genesis. A successor requires just the
/// previous policy as a visible child.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Linkage {
    Genesis([u8; 32]),
    Successor {
        collection: CollectionId,
        previous: Cid,
    },
}

/// Signature-free policy fields. `next_format` and `next_schema` schedule
/// the successor, not this record. `minimum` is the epoch's first sequence.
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
    /// Encode the canonical policy object, deriving links and its CID.
    /// Key validity, role separation and endorsements are checked by [`Reader`].
    pub fn encode(&self, format: FormatPolicy) -> Result<EncodedObject> {
        durable(format)?;
        let mut entity = Vec::new();
        POLICY.encode_prefix(&mut entity)?;
        encode_uvarint(self.epoch, &mut entity);
        let links = match (&self.linkage, self.epoch) {
            (Linkage::Genesis(salt), 0) => {
                entity.extend_from_slice(salt);
                entity.extend_from_slice(&CID_FORMAT);
                &[][..]
            }
            (
                Linkage::Successor {
                    collection,
                    previous,
                },
                1..,
            ) => {
                check_id(collection)?;
                previous.validate_public_reference()?;
                entity.extend_from_slice(collection.as_canonical_bytes());
                entity.push(0);
                entity.extend_from_slice(previous.as_canonical_bytes());
                core::slice::from_ref(previous)
            }
            _ => return Err(Error::PolicySequenceMismatch),
        };
        self.next_format.into_iter().try_for_each(registry)?;
        entity.extend_from_slice(&self.next_format);
        self.next_schema.as_schema().check_public_namespace()?;
        self.next_schema.as_schema().encode_prefix(&mut entity)?;
        for quorum in [&self.governance, &self.publishers] {
            check_count(quorum.keys.len() as u64, Some(quorum.threshold))?;
            encode_uvarint(quorum.threshold, &mut entity);
            encode_uvarint(quorum.keys.len() as u64, &mut entity);
            let mut previous = None;
            for key in &quorum.keys {
                check_order(previous, key)?;
                previous = Some(key);
                put_key(&mut entity, key);
            }
        }
        if self.minimum == 0 {
            return Err(Error::MalformedEncoding);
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

    /// Verify the expected ID against the received bytes before parsing.
    /// Returns the separate genesis CID and the decoded fields, not authority.
    pub fn decode_genesis(
        expected: &CollectionId,
        raw: &[u8],
        format: FormatPolicy,
    ) -> Result<(Cid, Self)> {
        durable(format)?;
        let (cid, policy) = Self::bound_genesis(expected, raw)?;
        if policy.epoch != 0 {
            return Err(Error::PolicySequenceMismatch);
        }
        Ok((cid, policy))
    }

    pub(super) fn bound_genesis(expected: &CollectionId, raw: &[u8]) -> Result<(Cid, Self)> {
        check_id(expected)?;
        if collection_id(raw, DurableOnly)? != *expected {
            return Err(Error::GenesisBindingMismatch);
        }
        let cid = Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, raw)?;
        let policy = Self::decode(&cid, raw, false)?;
        Ok((cid, policy))
    }

    /// Check the entire successor pin before requesting another policy page.
    /// An unsupported schedule does not invalidate this policy's own heads.
    pub fn check_schedule(&self) -> Result<()> {
        if self.next_format != PUBLIC_FORMAT {
            return Err(Error::UnsupportedFormat);
        }
        if self.next_schema.as_schema() != POLICY {
            return Err(Error::UnsupportedSchema(self.next_schema.clone()));
        }
        Ok(())
    }

    /// Decode a policy against the supported v1 pin and expected CID.
    /// Use [`Reader::policy`] to check the predecessor's actual pin first.
    pub fn decode_successor(cid: &Cid, raw: &[u8], format: FormatPolicy) -> Result<Self> {
        durable(format)?;
        check_policy_cid(cid)?;
        let policy = Self::decode(cid, raw, true)?;
        if policy.epoch == 0 {
            return Err(Error::PolicySequenceMismatch);
        }
        Ok(policy)
    }

    pub(super) fn decode(cid: &Cid, raw: &[u8], pinned_schema: bool) -> Result<Self> {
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
                    expected: PolicySchema::new(POLICY).expect("public policy schema"),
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
        next_format.into_iter().try_for_each(registry)?;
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

fn check_policy_cid(cid: &Cid) -> Result<()> {
    cid.validate_public_reference()?;
    if cid.version() != CidVersion::V1 || cid.hash_algorithm() != HashAlgorithm::SHA256 {
        return Err(Error::NonCanonicalFormat);
    }
    Ok(())
}

/// The policy being endorsed or the policy authorizing a head.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Authority {
    pub collection: CollectionId,
    pub epoch: u64,
    pub policy: Cid,
}

impl Authority {
    pub(super) fn check_format(&self) -> Result<()> {
        check_policy_cid(&self.policy)
    }

    fn validate(&self, endorsement: bool) -> Result<()> {
        check_id(&self.collection)?;
        if endorsement && self.epoch == 0 {
            return Err(Error::MalformedEncoding);
        }
        self.policy.validate_public_reference()?;
        Ok(())
    }

    fn append(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self.collection.as_canonical_bytes());
        encode_uvarint(self.epoch, out);
        out.extend_from_slice(self.policy.as_canonical_bytes());
    }
}

/// Detached governance signatures over one successor policy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Endorsement {
    pub authority: Authority,
    pub signatures: Signatures,
}

impl Endorsement {
    /// Decode one complete certificate without assuming the signers are authorized.
    pub fn decode(raw: &[u8], format: FormatPolicy) -> Result<Self> {
        durable(format)?;
        let mut input = Input::detached(raw, ENDORSEMENT, ENDORSEMENT_V1)?;
        let value = Self {
            authority: input.authority(true)?,
            signatures: input.signatures()?,
        };
        input.end()?;
        Ok(value)
    }

    /// Frame an already signed record. This never signs or grants authority.
    pub fn encode(&self, format: FormatPolicy) -> Result<Vec<u8>> {
        durable(format)?;
        self.authority.validate(true)?;
        let mut out = COLLECTION_RECORD_DOMAIN_MAGIC.to_vec();
        out.extend_from_slice(&[ENDORSEMENT, ENDORSEMENT_V1]);
        self.authority.append(&mut out);
        put_signatures(&mut out, &self.signatures)?;
        Ok(out)
    }

    /// Exact governance input, with an eight-byte epoch. Signatures may be empty.
    pub fn transcript(&self, format: FormatPolicy) -> Result<Vec<u8>> {
        durable(format)?;
        let a = &self.authority;
        a.validate(true)?;
        Ok(policy_endorsement_signing_transcript(
            &a.collection,
            a.epoch,
            &a.policy,
        ))
    }
}

/// A detached public head. The publication number is independent of the
/// epoch-local sequence, and is never a field in the target commit.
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
    /// Decode one complete head. Use [`Reader::head`] to verify authority,
    /// rollback, evidence and ancestry before relying on any field.
    pub fn decode(raw: &[u8], format: FormatPolicy) -> Result<Self> {
        durable(format)?;
        let (head, _) = Self::parse(raw)?;
        head.check_previous_hash()?;
        Ok(head)
    }

    pub(super) fn parse(raw: &[u8]) -> Result<(Self, &[u8])> {
        let mut input = Input::detached(raw, HEAD, HEAD_V1)?;
        let authority = input.authority(false)?;
        let seq = input.positive()?;
        let publication_number = input.positive()?;
        let target = input.target()?;
        let previous = input.optional(Input::previous_hash)?;
        let history_index = input.optional(Input::target)?;
        let issued_at = input.optional(Input::time)?;
        let valid_until = input.optional(Input::time)?;
        check_times(issued_at, valid_until)?;
        let body = &raw[COLLECTION_RECORD_DOMAIN_MAGIC.len() + 1..raw.len() - input.0.len()];
        let signatures = input.signatures()?;
        input.end()?;
        Ok((
            Self {
                authority,
                seq,
                publication_number,
                target,
                previous,
                history_index,
                issued_at,
                valid_until,
                signatures,
            },
            body,
        ))
    }

    pub(super) fn check_previous_hash(&self) -> Result<()> {
        if let Some(hash) = &self.previous {
            pinned(hash.hash_algorithm().as_u8(), HashAlgorithm::SHA256.as_u8())?;
        }
        Ok(())
    }

    #[must_use]
    pub fn position(&self) -> HeadPosition {
        HeadPosition::new(self.authority.epoch, self.seq)
    }

    /// Canonical signed portion, starting at the head version. A signing
    /// caller may leave the signature list empty until encoding the record.
    pub fn body(&self, format: FormatPolicy) -> Result<Vec<u8>> {
        durable(format)?;
        self.authority.validate(false)?;
        if self.seq == 0 || self.publication_number == 0 {
            return Err(Error::MalformedEncoding);
        }
        check_target(&self.target)?;
        self.check_previous_hash()?;
        if let Some(index) = &self.history_index {
            check_target(index)?;
        }
        check_times(self.issued_at, self.valid_until)?;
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
        Ok(out)
    }

    /// Frame an already signed head. Signatures are not part of the body hash.
    pub fn encode(&self, format: FormatPolicy) -> Result<Vec<u8>> {
        let body = self.body(format)?;
        let mut out = COLLECTION_RECORD_DOMAIN_MAGIC.to_vec();
        out.push(HEAD);
        out.extend_from_slice(&body);
        put_signatures(&mut out, &self.signatures)?;
        Ok(out)
    }

    /// Exact domain-separated publisher input, without a prehash.
    pub fn transcript(&self, format: FormatPolicy) -> Result<Vec<u8>> {
        Ok(publisher_input(&self.body(format)?))
    }

    /// Value to bind as the next head's predecessor, even across a rotation.
    pub fn hash(&self, format: FormatPolicy) -> Result<HeadHash> {
        Ok(head_hash(&self.body(format)?))
    }
}

pub(super) fn publisher_input(body: &[u8]) -> Vec<u8> {
    [SIGNED_HEAD_SIGNING_DOMAIN, body].concat()
}

fn check_times(issued_at: Option<u64>, valid_until: Option<u64>) -> Result<()> {
    if valid_until.is_some() && (issued_at.is_none() || issued_at > valid_until) {
        return Err(Error::MalformedEncoding);
    }
    Ok(())
}

fn check_target(cid: &Cid) -> Result<()> {
    cid.validate_public_reference()?;
    cid.check_verifiable(DurableOnly)?;
    Ok(())
}
