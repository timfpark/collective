//! The application fixes protection for the whole traversal. Only a
//! reference-free leaf can enter DPC-2; CTX authenticates the actual header.

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_fs::draft::directory::{DIRECTORY_V1, EntryKind};
use collective_fs::draft::file::{DATA_V1, Data, FILE_V1, FilePart};
use collective_fs::draft::reader::{DataReader, PageSource, ReadError};
use collective_fs::draft::{Decoder, EncodeEntity, path_components};
use collective_fs::{EntityError, RequiredRefs};
use collective_object::{
    Cid, CompressionCodec, ObjectBounds, ObjectError, ObjectKey, ObjectRef,
    canonical_links_from_refs, decode_payload_codec_header,
};
use collective_runtime::ChaCha20Rng;
use zeroize::Zeroizing;

use super::super::compression::{Codec, Leaf, SIZE};
use super::super::content::codec::{Suite, TAG_BYTES};
use super::super::{Answer, Op, personal_web};
use super::Result;

pub(super) const CIPHER: Suite = Suite::OrionCtx;
pub(super) const BOUNDS: ObjectBounds = ObjectBounds {
    max_links: 256,
    ..ObjectBounds::DRAFT_DEFAULT
};

#[derive(Clone, Copy)]
pub(super) struct Policy {
    pub codec: Codec,
    pub private: bool,
}

pub(super) struct LeafObject {
    pub reference: ObjectRef,
    pub raw: Vec<u8>,
    pub decision: &'static str,
    pub body: u64,
}

impl Policy {
    pub fn overhead(self) -> usize {
        if self.private {
            CIPHER.nonce_bytes() + TAG_BYTES
        } else {
            0
        }
    }

    pub fn encode(self, leaf: Leaf<'_>, rng: &mut ChaCha20Rng) -> Result<LeafObject> {
        let (payload, decision, _) = self.codec.prepare(leaf, self.overhead())?;
        let mut payload = Zeroizing::new(payload);
        let (header, bytes) = decode_payload_codec_header(&payload)?;
        let body = if header.is_compressed() {
            bytes
                .len()
                .checked_sub(SIZE)
                .ok_or("short compressed leaf")? as u64
        } else {
            leaf.bytes().len() as u64
        };
        let (reference, raw) = if self.private {
            CIPHER.seal(rng, vec![], bytes, header.compression(), &BOUNDS)?
        } else {
            let raw = Codec::frame(std::mem::take(&mut *payload))?;
            (ObjectRef::public(Cid::from_draft_sha256(&raw)), raw)
        };
        Ok(LeafObject {
            reference,
            raw,
            decision,
            body,
        })
    }

    pub fn decode<T: RequiredRefs>(
        self,
        reference: &ObjectRef,
        raw: &[u8],
        decoder: &Decoder<T>,
    ) -> std::result::Result<T, EntityError> {
        if !self.private {
            return self.codec.decode(reference, raw, decoder);
        }
        let opened = CIPHER
            .open(reference, raw, self.codec.header().compression(), &BOUNDS)
            .map_err(|e| match e.downcast::<ObjectError>() {
                Ok(source) => *source,
                Err(_) => ObjectError::MalformedEncoding {
                    detail: "outside the DPC-5 private profile",
                },
            })?;
        let (envelope, authenticated) = opened.parts();
        let (header, _) = decode_payload_codec_header(envelope.payload_section())?;
        let value = self.codec.decode_verified(
            reference.cid(),
            envelope,
            header,
            authenticated,
            decoder,
        )?;
        let mut seen = BTreeMap::new();
        for child in value.required_refs() {
            if child.key().map(ObjectKey::len) != Some(ObjectKey::RECOMMENDED_LEN)
                || seen
                    .insert(child.cid(), child)
                    .is_some_and(|old| old != child)
            {
                return Err(ObjectError::MalformedEncoding {
                    detail: "invalid private child capability",
                }
                .into());
            }
        }
        Ok(value)
    }

    pub fn content(self, reference: &ObjectRef, raw: &[u8], leaf: Leaf<'_>) -> Result<Vec<u8>> {
        Ok(match leaf {
            Leaf::Inline(_) => self
                .decode(reference, raw, &FILE_V1)?
                .inline_bytes()
                .ok_or("expected inline file")?
                .to_vec(),
            Leaf::Data(_) => self.decode(reference, raw, &DATA_V1)?.as_bytes().to_vec(),
        })
    }

    pub async fn answer<F: PageSource<Bytes = Arc<[u8]>>>(
        self,
        root: ObjectRef,
        path: &str,
        op: &Op,
        mut fetch: F,
        first: impl FnMut(),
    ) -> Result<Answer>
    where
        F::Error: std::error::Error + Send + Sync + 'static,
    {
        let mut components = (!path.is_empty())
            .then(|| path_components(path))
            .transpose()?
            .into_iter()
            .flatten()
            .peekable();
        let mut child = root;
        loop {
            let raw = fetch.fetch_page(child.cid(), &[]).await?;
            let dir = self.decode(&child, &raw, &DIRECTORY_V1)?;
            let Some(name) = components.next() else {
                let Op::List(limit) = op else {
                    return Err("expected directory listing".into());
                };
                return Ok(Answer::listing(
                    dir.entries()
                        .iter()
                        .map(|e| (&e.name, e.kind == EntryKind::Directory)),
                    *limit,
                ));
            };
            let Some(entry) = dir.lookup(name)? else {
                if matches!(op, Op::Lookup) && components.peek().is_none() {
                    return Ok(Answer::Absent);
                }
                return Err("missing required name".into());
            };
            child = entry.child.clone();
            if entry.kind == EntryKind::File {
                if components.peek().is_some() {
                    return Err("file used as an ancestor".into());
                }
                break;
            }
        }
        let raw = fetch.fetch_page(child.cid(), &[]).await?;
        let file = self.decode(&child, &raw, &FILE_V1)?;
        let mut parts = Parts {
            policy: self,
            fetch,
        };
        match op {
            Op::List(_) => Err("file used as directory".into()),
            Op::Lookup => Ok(Answer::File(file.byte_len())),
            Op::Read => personal_web::read(&mut parts, &file, path, first).await,
            Op::Range(range, _) => Ok(Answer::Bytes(
                file.read_verified_range(Some(range.start as u64..range.end as u64), &mut parts)
                    .await?,
            )),
        }
    }
}

struct Parts<F> {
    policy: Policy,
    fetch: F,
}

impl<F: PageSource> DataReader for Parts<F> {
    type Error = F::Error;

    async fn read_data(
        &mut self,
        part: &FilePart,
    ) -> std::result::Result<Data, ReadError<F::Error>> {
        let cid = part.child.cid();
        let raw = self.fetch.fetch_page(cid, &[]).await?;
        self.policy
            .decode(&part.child, raw.as_ref(), &DATA_V1)
            .and_then(|data| part.check_length(data))
            .map_err(|source| ReadError::Entity {
                cid: cid.clone(),
                source,
            })
    }
}

pub(super) fn metadata(
    rng: &mut ChaCha20Rng,
    entity: &impl EncodeEntity,
) -> Result<(ObjectRef, Vec<u8>)> {
    let mut bytes = Zeroizing::new(Vec::new());
    entity.schema().encode_prefix(&mut bytes)?;
    entity.encode_fields(&mut bytes)?;
    let links = canonical_links_from_refs(entity.required_refs());
    CIPHER.seal(rng, links, &bytes, CompressionCodec::NONE, &BOUNDS)
}
