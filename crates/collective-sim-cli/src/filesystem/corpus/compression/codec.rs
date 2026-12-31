//! In-memory DPC-2 encodings only. The three private draft tags are not
//! registered with the object library, the preview or any durable reader.

use std::io::Read;

use brotli::{BrotliDecompressStream, BrotliResult, BrotliState, HeapAlloc};
use collective_fs::draft::file::{DATA_V1, Data, FILE_V1, File, MAX_DATA_BYTES, MAX_INLINE_BYTES};
use collective_fs::draft::{Decoder, EncodeEntity};
use collective_fs::{EntityError, RequiredRefs};
use collective_object::{
    Cid, CompressionCodec, EncryptionCodec, EnvelopeVersion, HashAlgorithm, ObjectBounds,
    ObjectEnvelope, ObjectError, ObjectRef, PayloadCodecHeader, PayloadCodecVersion,
    SerializationCodec, decode_payload_codec_header, encode_envelope_with_policy,
    verify_and_decode_envelope,
};
use ruzstd::decoding::{FrameDecoder, StreamingDecoder};
use ruzstd::encoding::{CompressionLevel, compress_to_vec};

use super::{Error, MIB};
use crate::filesystem::DRAFT;

// "file" and "data" have 22-byte schema prefixes. The largest data length
// needs three octets; inline needs two and one representation octet.
pub(super) const MAX_ENTITY: usize = MAX_DATA_BYTES + 25;
pub(super) const LEAF_HEADER: usize = 2 + PayloadCodecHeader::WIRE_LEN;
pub(in crate::filesystem::corpus) const SIZE: usize = 4;
pub(super) const MAX_FRAME: usize = 2 * MIB;
pub(in crate::filesystem::corpus) const BOUNDS: ObjectBounds = ObjectBounds {
    max_raw_object_bytes: LEAF_HEADER + MAX_ENTITY,
    max_links: 256,
    max_decompressed_bytes: MAX_ENTITY,
};
pub(super) const MIN_INPUT: usize = 128;
pub(super) const MIN_BYTES: usize = 64;
pub(super) const MIN_PERCENT: usize = 5;
pub(super) const SAMPLE: usize = 1024;
pub(super) const DENSE_SYMBOLS: usize = 220;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Codec {
    None,
    Zstd,
    Lz4,
    Brotli,
}

/// Only these two constructors can reach a compressor. Neither carries a
/// reference. Directories, manifests and all key material stay out of it.
#[derive(Clone, Copy)]
pub(in crate::filesystem::corpus) enum Leaf<'a> {
    Inline(&'a [u8]),
    Data(&'a [u8]),
}

impl<'a> Leaf<'a> {
    pub(in crate::filesystem::corpus) fn bytes(self) -> &'a [u8] {
        match self {
            Self::Inline(bytes) | Self::Data(bytes) => bytes,
        }
    }

    pub(super) fn serialize(self) -> Result<Vec<u8>, Error> {
        fn entity(value: impl EncodeEntity) -> Result<Vec<u8>, Error> {
            let mut bytes = Vec::new();
            value.schema().encode_prefix(&mut bytes)?;
            value.encode_fields(&mut bytes)?;
            Ok(bytes)
        }
        match self {
            Self::Inline(bytes) => entity(File::inline(bytes)?),
            Self::Data(bytes) => entity(Data::new(bytes)?),
        }
    }
}

pub(in crate::filesystem::corpus) struct Encoded {
    pub raw: Vec<u8>,
    pub decision: &'static str,
    pub attempted_bytes: Option<usize>,
}

fn dense(bytes: &[u8]) -> bool {
    if bytes.starts_with(b"\xff\xd8\xff") || bytes.starts_with(b"fLaC") {
        return true;
    }
    if bytes.len() < SAMPLE {
        return false;
    }
    let start = (bytes.len() - SAMPLE) / 2;
    let mut seen = [false; 256];
    for &byte in &bytes[start..start + SAMPLE] {
        seen[usize::from(byte)] = true;
    }
    seen.into_iter().filter(|&v| v).count() >= DENSE_SYMBOLS
}

fn malformed(detail: &'static str) -> ObjectError {
    ObjectError::MalformedEncoding { detail }
}

impl Codec {
    pub(in crate::filesystem::corpus) const ALL: [Self; 4] =
        [Self::None, Self::Zstd, Self::Lz4, Self::Brotli];

    pub(in crate::filesystem::corpus) fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Zstd => "zstd",
            Self::Lz4 => "lz4",
            Self::Brotli => "brotli",
        }
    }

    pub(in crate::filesystem::corpus) fn settings(self) -> &'static str {
        match self {
            Self::None => "identity",
            Self::Zstd => "ruzstd 0.9.1 Fastest, single frame, checksum",
            Self::Lz4 => "lz4_flex 1.0.1 independent block, no dictionary",
            Self::Brotli => "brotli 9.1.6 quality 4, lgwin 20",
        }
    }

    pub(in crate::filesystem::corpus) fn header(self) -> PayloadCodecHeader {
        let tag = match self {
            Self::None => CompressionCodec::NONE,
            Self::Zstd => CompressionCodec::from_u8(0xd1),
            Self::Lz4 => CompressionCodec::from_u8(0xd2),
            Self::Brotli => CompressionCodec::from_u8(0xd3),
        };
        PayloadCodecHeader::from_raw_parts(
            PayloadCodecVersion::DRAFT_V1,
            SerializationCodec::DRAFT_NAMESPACED_V1,
            tag,
            EncryptionCodec::NONE,
        )
    }

    pub(super) fn compress(self, mut input: &[u8]) -> Result<Vec<u8>, Error> {
        if input.is_empty() || input.len() > MAX_ENTITY {
            return Err("invalid compression input length".into());
        }
        let frame = match self {
            Self::None => return Err("identity has no compressed frame".into()),
            Self::Zstd => compress_to_vec(input, CompressionLevel::Fastest),
            Self::Lz4 => lz4_flex::block::compress(input),
            Self::Brotli => {
                let params = brotli::enc::BrotliEncoderParams {
                    quality: 4,
                    lgwin: 20,
                    ..Default::default()
                };
                let mut output = Vec::new();
                brotli::BrotliCompress(&mut input, &mut output, &params)?;
                output
            }
        };
        if frame.is_empty() || frame.len() > MAX_FRAME {
            return Err("trial frame exceeds staging budget or is empty".into());
        }
        Ok(frame)
    }

    /// Require one complete frame and consume it exactly. Never allocate
    /// based on a codec's own advertised output size or window.
    pub(super) fn expand(self, frame: &[u8], length: usize) -> Result<Vec<u8>, ObjectError> {
        if !(1..=MAX_ENTITY).contains(&length) || !(1..=MAX_FRAME).contains(&frame.len()) {
            return Err(malformed("trial frame or output outside bounds"));
        }
        let mut out = vec![0; length];
        let valid = match self {
            Self::None => false,
            Self::Zstd => {
                let mut decoder = FrameDecoder::new();
                decoder.set_max_window_size(MIB as u64);
                let mut stream = StreamingDecoder::new_with_decoder(frame, decoder)
                    .map_err(|_| malformed("invalid Zstandard header or window"))?;
                let size = stream.decoder.content_size();
                (size == 0 || size == length as u64)
                    && stream.read_exact(&mut out).is_ok()
                    && matches!(stream.read(&mut [0]), Ok(0))
                    && stream.decoder.is_finished()
                    && stream.get_ref().is_empty()
                    && stream.decoder.get_checksum_from_data().is_some()
                    && stream.decoder.get_checksum_from_data()
                        == stream.decoder.get_calculated_checksum()
            }
            Self::Lz4 => lz4_flex::block::decompress_into(frame, &mut out)
                .is_ok_and(|written| written == length),
            Self::Brotli => {
                // RFC 7932 WBITS=20, in least-significant-bit order. Reject
                // larger windows (and the large-window extension) before decode.
                if frame[0] & 0x0f != 0x07 {
                    return Err(malformed("unexpected Brotli window"));
                }
                let mut state = BrotliState::new_strict(
                    HeapAlloc::default(),
                    HeapAlloc::default(),
                    HeapAlloc::default(),
                );
                let (mut input, mut output) = (frame.len(), length);
                let status = BrotliDecompressStream(
                    &mut input,
                    &mut 0,
                    frame,
                    &mut output,
                    &mut 0,
                    &mut out,
                    &mut 0,
                    &mut state,
                );
                matches!(status, BrotliResult::ResultSuccess) && input == 0 && output == 0
            }
        };
        if !valid {
            return Err(malformed(
                "invalid, trailing or wrong-length compressed data",
            ));
        }
        Ok(out)
    }

    pub(in crate::filesystem::corpus) fn encode(self, leaf: Leaf<'_>) -> Result<Encoded, Error> {
        let (payload, decision, attempted_bytes) = self.prepare(leaf, 0)?;
        Ok(Encoded {
            raw: Self::frame(payload)?,
            decision,
            attempted_bytes,
        })
    }

    pub(in crate::filesystem::corpus) fn frame(payload: Vec<u8>) -> Result<Vec<u8>, Error> {
        let envelope = ObjectEnvelope::new(EnvelopeVersion::DRAFT_V1, vec![], payload)?;
        Ok(encode_envelope_with_policy(&envelope, &BOUNDS, DRAFT)?)
    }

    /// Return the selected header and body before optional encryption.
    /// Both sides of the savings test include any nonce and tag.
    pub(in crate::filesystem::corpus) fn prepare(
        self,
        leaf: Leaf<'_>,
        overhead: usize,
    ) -> Result<(Vec<u8>, &'static str, Option<usize>), Error> {
        let entity = leaf.serialize()?;
        let bytes = leaf.bytes();
        let mut attempted_bytes = None;
        let mut selected = Self::None;
        let mut payload = Vec::new();
        let decision = if self == Self::None {
            "off"
        } else if bytes.len() < MIN_INPUT {
            "small"
        } else if dense(bytes) {
            "dense"
        } else {
            let frame = self.compress(&entity)?;
            let plain = overhead + LEAF_HEADER + entity.len();
            let trial = overhead + LEAF_HEADER + SIZE + frame.len();
            attempted_bytes = Some(trial);
            if trial + MIN_BYTES.max((plain * MIN_PERCENT).div_ceil(100)) <= plain {
                selected = self;
                payload.extend_from_slice(&self.header().to_bytes());
                payload.extend_from_slice(&u32::try_from(entity.len())?.to_le_bytes());
                payload.extend(frame);
                "compressed"
            } else {
                "below_margin"
            }
        };
        if selected == Self::None {
            payload.extend_from_slice(&Self::None.header().to_bytes());
            payload.extend(entity);
        }
        Ok((payload, decision, attempted_bytes))
    }

    pub(in crate::filesystem::corpus) fn write(
        self,
        store: &mut super::Objects,
        leaf: Leaf<'_>,
    ) -> Result<ObjectRef, Error> {
        let raw = self.encode(leaf)?.raw;
        let cid = Cid::from_draft_sha256(&raw);
        store.entry(cid.clone()).or_insert_with(|| raw.into());
        Ok(ObjectRef::public(cid))
    }

    pub(in crate::filesystem::corpus) fn decode<T: RequiredRefs>(
        self,
        reference: &ObjectRef,
        raw: &[u8],
        decoder: &Decoder<T>,
    ) -> Result<T, EntityError> {
        let cid = reference.cid();
        let envelope = verify_and_decode_envelope(cid, raw, &BOUNDS, DRAFT)?;
        let (header, payload) = decode_payload_codec_header(envelope.payload_section())?;
        if cid.hash_algorithm() != HashAlgorithm::DRAFT_SHA256
            || envelope.version() != EnvelopeVersion::DRAFT_V1
            || (header != Self::None.header() && header != self.header())
        {
            return Err(malformed("outside the selected compression policy").into());
        }
        header.check_object_ref(reference)?;
        self.decode_verified(cid, &envelope, header, payload, decoder)
    }

    pub(in crate::filesystem::corpus) fn decode_verified<T: RequiredRefs>(
        self,
        cid: &Cid,
        envelope: &ObjectEnvelope,
        header: PayloadCodecHeader,
        payload: &[u8],
        decoder: &Decoder<T>,
    ) -> Result<T, EntityError> {
        let expanded;
        let entity = if header.is_compressed() {
            if !envelope.links().is_empty()
                || (decoder.schema != FILE_V1.schema && decoder.schema != DATA_V1.schema)
            {
                return Err(malformed("compressed metadata").into());
            }
            let (size, frame) = payload
                .split_first_chunk()
                .ok_or_else(|| malformed("missing decoded length"))?;
            let length = u32::from_le_bytes(*size) as usize;
            if decoder.schema == FILE_V1.schema && length > MAX_INLINE_BYTES + 25 {
                return Err(malformed("oversized compressed inline file").into());
            }
            expanded = self.expand(frame, length)?;
            &expanded[..]
        } else {
            payload
        };
        let fields = decoder.schema.fields(cid, entity)?;
        let (value, tail) = (decoder.decode_fields)(fields)?;
        if !tail.is_empty()
            || value
                .required_refs()
                .any(|r| r.is_keyed() != header.is_encrypted())
        {
            return Err(malformed("invalid trial entity or child protection").into());
        }
        envelope.verify_required_refs(value.required_refs())?;
        Ok(value)
    }

    pub(in crate::filesystem::corpus) fn file(
        self,
        reference: &ObjectRef,
        raw: &[u8],
    ) -> Result<File, EntityError> {
        self.decode(reference, raw, &FILE_V1)
    }

    pub(in crate::filesystem::corpus) fn data(
        self,
        reference: &ObjectRef,
        raw: &[u8],
    ) -> Result<Data, EntityError> {
        self.decode(reference, raw, &DATA_V1)
    }

    /// Charge the complete compressed frame (including its internal framing)
    /// as body; its decoded length, envelope and codec header are overhead.
    pub(in crate::filesystem::corpus) fn stored_body(
        self,
        cid: &Cid,
        raw: &[u8],
        logical: u64,
    ) -> Result<u64, Error> {
        let envelope = verify_and_decode_envelope(cid, raw, &BOUNDS, DRAFT)?;
        let (header, payload) = decode_payload_codec_header(envelope.payload_section())?;
        if header == Self::None.header() {
            Ok(logical)
        } else if header == self.header() {
            Ok(payload.len().checked_sub(SIZE).ok_or("short frame")? as u64)
        } else {
            Err("unexpected content encoding in byte audit".into())
        }
    }
}
