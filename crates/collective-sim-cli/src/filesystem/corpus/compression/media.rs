//! Additional inputs, never replacements for the named ChaCha20 streams in
//! personal-web. Encode synthetic pixels and samples, not user files.

use std::collections::BTreeMap;
use std::fmt::Write;

use collective_runtime::{ChaCha20Rng, DeterministicRng};
use flacenc::component::BitRepr;
use flacenc::error::Verify;
use jpeg_encoder::{ColorType, Encoder};

use super::super::{Image, Node, Op, Origin, Request, WINDOW};
use super::{Error, Json, MIB, Workload, object};
use crate::config::sha256_hex;

const DOCUMENT: &str = "journal.txt";
const PHOTO: &str = "image.jpg";
const TRACK: &str = "song.flac";
const VIDEO: &str = "pan.mjpg";
const NOISE: &str = "random.bin";

fn jpeg(
    rng: &mut ChaCha20Rng,
    (width, height): (u16, u16),
    frame: usize,
    output: &mut Vec<u8>,
) -> Result<(), Error> {
    let mut pixels = vec![0; usize::from(width) * usize::from(height) * 3];
    rng.fill_bytes(&mut pixels);
    for (i, rgb) in pixels.as_chunks_mut::<3>().0.iter_mut().enumerate() {
        let x = i % usize::from(width) + frame * 3;
        let y = i / usize::from(width);
        for (channel, gradient) in rgb.iter_mut().zip([x, y, x / 2 + y]) {
            *channel = (gradient % 192) as u8 + (*channel >> 2);
        }
    }
    Encoder::new(output, 85).encode(&pixels, width, height, ColorType::Rgb)?;
    Ok(())
}

fn music(mut rng: ChaCha20Rng, count: usize) -> Result<Vec<u8>, Error> {
    // A sequence of plucked notes with a quieter second voice and dither.
    // Integer samples and fixed prediction avoid platform-specific LPC fits.
    let triangle = |i: usize, period| {
        let phase = (i % period) * 4_096 / period;
        (phase as i32 - 2_048).abs() - 1_024
    };
    let mut noise = vec![0; count];
    rng.fill_bytes(&mut noise);
    let samples: Vec<_> = noise
        .into_iter()
        .enumerate()
        .map(|(i, n)| {
            let period = [169, 134, 112, 84][i / 11_025 % 4];
            let envelope = 11_025 - (i % 11_025) as i32;
            (triangle(i, period) * 12 + triangle(i, 200) * 3) * envelope / 11_025 + i32::from(n)
                - 128
        })
        .collect();
    let mut config = flacenc::config::Encoder::default();
    config.subframe_coding.use_lpc = false;
    let config = config.into_verified().map_err(|(_, e)| e)?;
    let source = flacenc::source::MemSource::from_samples(&samples, 1, 16, 44_100);
    let stream = flacenc::encode_with_fixed_block_size(&config, source, config.block_size)
        .map_err(|e| format!("cannot generate FLAC sample: {e}"))?;
    let mut sink = flacenc::bitsink::ByteSink::new();
    stream.write(&mut sink)?;
    Ok(sink.as_slice().to_vec())
}

fn frames(tiny: bool) -> usize {
    if tiny { 4 } else { 96 }
}

pub(in crate::filesystem::corpus) fn generate(tiny: bool, seed: u64) -> Result<Image, Error> {
    let rng = ChaCha20Rng::from_seed_u64(seed);
    let mut photo = Vec::new();
    let size = if tiny { (192, 128) } else { (640, 360) };
    jpeg(&mut rng.derive_substream(PHOTO), size, 0, &mut photo)?;
    let mut video = Vec::new();
    let mut motion = rng.derive_substream(VIDEO);
    for frame in 0..frames(tiny) {
        let size = if tiny { (128, 96) } else { (320, 192) };
        jpeg(&mut motion, size, frame, &mut video)?;
    }
    let samples = if tiny { 8_192 } else { 24 * 44_100 };
    let music = music(rng.derive_substream(TRACK), samples)?;
    let mut document = String::new();
    for i in 0..if tiny { 1_024 } else { 32_768 } {
        writeln!(
            document,
            "Entry {i}: at marker {} on the coastal trail we counted {} gulls on the rocks.",
            i % 239,
            i * 47 % 89
        )?;
    }
    let journal = Node::file(document.into_bytes());
    let mut noise = vec![0; if tiny { 512 } else { MIB + 512 }];
    rng.derive_substream(NOISE).fill_bytes(&mut noise);
    Ok(Image::Tree(BTreeMap::from([
        (PHOTO.into(), Node::file(photo)),
        (VIDEO.into(), Node::file(video)),
        (TRACK.into(), Node::file(music)),
        (DOCUMENT.into(), journal.clone()),
        ("duplicate.txt".into(), journal),
        (NOISE.into(), Node::file(noise)),
    ])))
}

pub(in crate::filesystem::corpus) fn description(tiny: bool, image: &Image) -> Json {
    let files = image.entries().filter_map(|(path, node)| {
        let Node::File(file) = node else { return None };
        Some(object([
            ("path", Json::string(path)),
            ("length", Json::uint(file.len() as u64)),
            (
                "sha256",
                Json::string(sha256_hex(&file.range(0..file.len()))),
            ),
        ]))
    });
    object([
        ("generator", Json::string("dpc2-encoded-mix-v1")),
        ("jpeg", Json::string("jpeg-encoder 0.7.1 RGB quality 85")),
        ("motion_jpeg_frames", Json::uint(frames(tiny) as u64)),
        (
            "flac",
            Json::string("flacenc 0.5.1 mono 44100 Hz 16-bit fixed prediction"),
        ),
        ("files", Json::Array(files.collect())),
    ])
}

pub(in crate::filesystem::corpus) fn operation(path: &str) -> Option<&'static str> {
    match path {
        PHOTO => Some("encoded_photo"),
        TRACK => Some("encoded_music"),
        VIDEO => Some("encoded_video"),
        DOCUMENT => Some("large_document"),
        NOISE => Some("incompressible"),
        _ => None,
    }
}

pub(super) fn append(w: &mut Workload, tiny: bool) -> Result<(), Error> {
    let target = w.add("mixed", Origin::EncodedMedia { tiny })?;
    let mut ask = |path: &str, op: Op| -> Result<(), Error> {
        w.requests.push(Request {
            target,
            path: path.into(),
            expected: w.checkpoints[target].image.answer(path, &op)?,
            op,
            fault: None,
        });
        Ok(())
    };
    ask("", Op::List(None))?;
    for path in [DOCUMENT, PHOTO, TRACK, VIDEO, NOISE] {
        ask(path, Op::Read)?;
    }
    if !tiny {
        for (path, operation) in [
            (VIDEO, "encoded_video_boundary"),
            (DOCUMENT, "document_boundary"),
        ] {
            ask(
                path,
                Op::Range(MIB - WINDOW / 2..MIB + WINDOW / 2, operation),
            )?;
        }
    }
    Ok(())
}
