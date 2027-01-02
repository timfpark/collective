//! `draft-recovery-v0` shares the shard suite's JSON and hex readers, not its
//! fixtures. Expected symbols were computed by an independent matrix encoder.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use collective_object::{
    Cid, FormatPolicy, ManifestEntry, ObjectError, RecoveryError, RecoveryInventory, ShardBounds,
    ShardError, ShardFormat, build_shard, encode_recovery_record,
    verify_and_decode_recovery_record,
};

use super::{Json, JsonParser, decode_hex, encode_hex, parse_policy};

const VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../spec/vectors/draft-recovery-v0"
);
const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;

fn fixture(row: &Json, file_field: &str, hex_field: &str) -> Vec<u8> {
    let file = row.field(file_field).as_str();
    let raw = fs::read(Path::new(VECTORS).join(file)).unwrap();
    assert_eq!(encode_hex(&raw), row.field(hex_field).as_str(), "{file}");
    raw
}

fn inventory(shard: &Json) -> (RecoveryInventory, BTreeMap<Cid, Vec<u8>>) {
    let mut objects = BTreeMap::new();
    let mut entries = Vec::new();
    for entry in shard.field("entries").as_array() {
        let cid = Cid::from_text(entry.field("object_cid").as_str()).unwrap();
        let raw = decode_hex(entry.field("raw_hex").as_str());
        cid.verify_raw_bytes(&raw).unwrap();
        entries.push(
            ManifestEntry::new(cid.clone(), entry.field("raw_byte_length").as_u64()).unwrap(),
        );
        assert!(objects.insert(cid, raw).is_none());
    }
    let built = build_shard(
        ShardFormat::DRAFT_V1,
        entries,
        objects.keys().cloned(),
        [],
        &ShardBounds::DRAFT_DEFAULT,
        DRAFT,
    )
    .unwrap();
    assert_eq!(built.shard_id().to_text(), shard.field("shard_id").as_str());
    let verified = RecoveryInventory::verify(
        built.shard_id(),
        built.descriptor_bytes(),
        built.manifest().pages(),
        DRAFT,
    )
    .unwrap();
    (verified, objects)
}

fn check_vector(row: &Json, shards: &Json) -> Result<(), RecoveryError> {
    let raw = fixture(row, "file", "raw_hex");
    let cid = Cid::from_text(row.field("record_cid").as_str()).unwrap();
    let decoded = verify_and_decode_recovery_record(&cid, &raw, parse_policy(row));
    let Some(shard) = row.opt_field("shard") else {
        return decoded.map(drop);
    };
    let record = decoded.expect("reconstruction vectors require a valid recovery record");
    assert_eq!(encode_recovery_record(&record, DRAFT).unwrap(), raw);

    let (input, objects) = inventory(shards.field(shard.as_str()));
    let symbols = fixture(row, "symbols_file", "symbols_hex");
    let width = row.field("symbol_len").as_usize();
    let k = row.field("k").as_usize();
    let m = row.field("m").as_usize();
    assert_eq!((record.k(), record.m(), record.symbol_len()), (k, m, width));
    assert_eq!(symbols.len(), (k + m) * width);
    assert_eq!(
        encode_hex(&symbols[..record.frame_len()]),
        row.field("frame_hex").as_str()
    );
    let fragments: Vec<_> = symbols.chunks_exact(width).enumerate().collect();
    for &(index, bytes) in &fragments {
        assert_eq!(record.fragment_cids()[index], Cid::from_draft_sha256(bytes));
    }

    let received: Vec<_> = if let Some(indices) = row.opt_field("survivors") {
        indices
            .as_array()
            .iter()
            .map(|i| fragments[i.as_usize()])
            .collect()
    } else {
        let encoded = input
            .encode(k, m, |id| objects.get(id).map(Vec::as_slice), DRAFT)
            .unwrap();
        assert_eq!(encoded.record_cid(), &cid);
        assert_eq!(encoded.record_bytes(), raw);
        assert!(encoded.fragments().eq(symbols.chunks_exact(width)));
        fragments.into_iter().rev().take(k).collect()
    };
    assert_eq!(input.reconstruct(&record, &received, DRAFT)?, objects);
    Ok(())
}

fn error_name(error: &RecoveryError) -> &'static str {
    match error {
        RecoveryError::DraftNotAllowed => "DraftNotAllowed",
        RecoveryError::UnsupportedFormat { .. } => "UnsupportedFormat",
        RecoveryError::InvalidParameters { .. } => "InvalidParameters",
        RecoveryError::BoundsExceeded(_) => "BoundsExceeded",
        RecoveryError::Wire(ObjectError::CidMismatch { .. }) => "CidMismatch",
        RecoveryError::Wire(ObjectError::MalformedEncoding { .. }) => "MalformedEncoding",
        RecoveryError::ReconstructedObject(ShardError::IntegrityMismatch { .. }) => {
            "ObjectCidMismatch"
        }
        RecoveryError::ReconstructedObject(ShardError::EntryByteLengthMismatch { .. }) => {
            "EntryByteLengthMismatch"
        }
        other => panic!("unexpected recovery error: {other}"),
    }
}

#[test]
fn draft_recovery_v0_records_and_codewords() {
    let raw = fs::read_to_string(Path::new(VECTORS).join("manifest.json")).unwrap();
    let manifest = JsonParser::parse(&raw);
    assert_eq!(manifest.field("format").as_str(), "draft-recovery-v0");
    assert_eq!(manifest.field("status").as_str(), "unstable-draft");
    for group in ["valid", "boundary", "malformed"] {
        let rows = manifest.field(group).as_array();
        assert!(!rows.is_empty());
        for row in rows {
            let id = row.field("id").as_str();
            let result = check_vector(row, manifest.field("shards"));
            if group == "malformed" {
                let error = result.expect_err(id);
                assert_eq!(error_name(&error), row.field("error").as_str(), "{id}");
                assert_eq!(
                    format!("{:?}", error.fault_attribution()),
                    row.field("fault").as_str(),
                    "{id}"
                );
            } else {
                result.unwrap_or_else(|e| panic!("{id}: {e}"));
            }
        }
    }
}
