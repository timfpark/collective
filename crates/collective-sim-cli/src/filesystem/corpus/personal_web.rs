//! Ordinary file operations, not a population model or a layout trial. All
//! offsets, including the fixed MiB crossings, precede the first writer.

use std::sync::LazyLock;

use collective_fs::draft::file::File;
use collective_fs::draft::reader::DataReader;
use collective_runtime::{ChaCha20Rng, DeterministicRng, DeterministicRngExt};

use super::Edit::{Create, Rename};
use super::Origin::{Change, Import};
use super::Source::{Directory, Fill, Stream, Text};
use super::{
    Answer, Error, Fault, Json, MIB, Op, Request, WINDOW, Workload, object, reads, splice,
};

const POST: &str = "blog/posts/hello-world.html";
pub(super) const INDEX: &str = "blog/index.html";
const INTRO: &str = "<h1>Our visit to the coast</h1>\n";
const ALBUM: &str = "photos/coast";
const COVER: &str = "photos/coast/cover.jpg";
const TRACK: &str = "music/track.flac";
const VIDEO: &str = "videos/coast.mp4";
static PHOTOS: LazyLock<[String; 257]> =
    LazyLock::new(|| std::array::from_fn(|i| format!("{ALBUM}/photo-{i:03}.jpg")));

pub(super) const READ_WINDOW: usize = MIB;

fn photo_sizes(tiny: bool) -> [usize; 4] {
    let unit = if tiny { 256 } else { 16 * 1024 };
    [unit, 2 * unit, 4 * unit, 8 * unit]
}

fn strata(tiny: bool) -> usize {
    if tiny { 4 } else { 16 }
}

pub(super) fn operation(request: &Request) -> &'static str {
    match (&request.op, request.path.as_str()) {
        (Op::Read, POST) => "blog_post",
        (Op::Read, INDEX) => "blog_index",
        (Op::Read, TRACK) => "music_playback",
        (Op::Read, path) if path.starts_with("photos/") => "photo_read",
        (Op::List(None), ALBUM) => "album_listing",
        #[cfg(feature = "compression-trial")]
        (Op::Read, path) => {
            super::compression::media::operation(path).unwrap_or_else(|| request.kind())
        }
        _ => request.kind(),
    }
}

pub(super) fn schedule(tiny: bool) -> Json {
    let phases = reads::PHASES.map(|(phase, cache)| {
        object([
            ("phase", Json::string(phase)),
            ("cache_state", Json::string(cache)),
            (
                "request",
                Json::string(if phase == "cold_list" {
                    "parent_listing"
                } else {
                    "target"
                }),
            ),
        ])
    });
    object([
        ("phases", Json::Array(phases.into())),
        ("cache_policy", Json::string(reads::CACHE_NAME)),
        ("max_retries_per_peer", Json::uint(reads::RETRIES.into())),
        ("sequential_window_bytes", Json::uint(READ_WINDOW as u64)),
        (
            "photo_size_cycle_bytes",
            Json::Array(photo_sizes(tiny).map(|n| Json::uint(n as u64)).into()),
        ),
        ("video_strata", Json::uint(strata(tiny) as u64)),
        (
            "video_scatter",
            Json::string("uniform_window_per_stratum_then_shuffle"),
        ),
    ])
}

pub(super) fn blog(w: &mut Workload, tiny: bool) -> Result<[usize; 7], Error> {
    let blog = w.add(
        "blog",
        Import(vec![
            (
                INDEX,
                Text("<a href=\"posts/hello-world.html\">Hello</a>\n", 1),
            ),
            (
                POST,
                Text(
                    "<p>2025 post from the coast</p>\n",
                    if tiny { 8 } else { 256 },
                ),
            ),
        ]),
    )?;
    let year = "<p>202".len();
    let corrected = w.add("correction", Change(blog, splice(POST, year, 1, "6")))?;
    let prepend = splice(POST, 0, 0, INTRO);
    let both = w.add("prepend", Change(corrected, prepend))?;
    let back = w.add(
        "undo-prepend",
        Change(both, splice(POST, 0, INTRO.len(), "")),
    )?;
    let undo = w.add("undo-correction", Change(back, splice(POST, year, 1, "5")))?;
    let first = w.add("prepend-first", Change(blog, prepend))?;
    let alternate = w.add(
        "correct-last",
        Change(first, splice(POST, INTRO.len() + year, 1, "6")),
    )?;

    Ok([blog, corrected, both, back, undo, first, alternate])
}

pub(super) fn photo(tiny: bool, i: usize) -> (&'static str, super::Source) {
    let sizes = photo_sizes(tiny);
    let path = PHOTOS[i].as_str();
    (path, Stream(path, sizes[i % sizes.len()]))
}

pub(super) fn generate(mut w: Workload, tiny: bool) -> Result<Workload, Error> {
    let [blog, corrected, both, back, undo, first, alternate] = blog(&mut w, tiny)?;
    let photo = |i| photo(tiny, i);
    let width = if tiny { 33 } else { 256 };
    let album = w.add("album", Import((0..width).map(photo).collect()))?;
    let original = PHOTOS[32].as_str();
    let renamed = w.add("rename", Change(album, Rename(original, COVER)))?;
    let restored = w.add("undo-rename", Change(renamed, Rename(COVER, original)))?;
    let mut albums = vec![
        (album, original, COVER),
        (renamed, COVER, original),
        (restored, original, COVER),
    ];

    let folders = w.add(
        "media",
        Import(vec![("music", Directory), ("videos", Directory)]),
    )?;
    let track_bytes = if tiny { MIB + 17 } else { 8 * MIB + 17 };
    let video_bytes = if tiny { 2 * MIB } else { 16 * MIB };
    let music = w.add(
        "music",
        Change(folders, Create(TRACK, Stream(TRACK, track_bytes))),
    )?;
    let video = w.add(
        "video",
        Change(music, Create(VIDEO, Stream(VIDEO, video_bytes))),
    )?;

    // Keep capacity probes separate so neither can disqualify the other reads.
    let oversized = if tiny {
        None
    } else {
        let (path, source) = photo(256);
        let wide = w.add("album-257", Change(album, Create(path, source)))?;
        albums.push((wide, path, COVER));
        Some(w.add(
            "video-overflow",
            Import(vec![(VIDEO, Fill(b'Z', 256 * MIB + 1))]),
        )?)
    };

    let mut ask = |target: usize, path: &str, op: Op, fault| -> Result<(), Error> {
        w.requests.push(Request {
            target,
            path: path.into(),
            expected: w.checkpoints[target].image.answer(path, &op)?,
            op,
            fault,
        });
        Ok(())
    };
    for target in [blog, corrected, both, back, undo, first, alternate] {
        for dir in ["", "blog", "blog/posts"] {
            ask(target, dir, Op::List(None), None)?;
        }
        ask(target, POST, Op::Read, None)?;
        ask(target, INDEX, Op::Read, None)?;
    }
    for (target, hit, miss) in albums {
        for dir in ["", "photos", ALBUM] {
            ask(target, dir, Op::List(None), None)?;
        }
        ask(target, ALBUM, Op::List(Some(32)), None)?;
        ask(target, hit, Op::Lookup, None)?;
        ask(target, miss, Op::Lookup, None)?;
        ask(target, hit, Op::Read, None)?;
        ask(target, &PHOTOS[0], Op::Read, None)?;
    }
    ask(album, COVER, Op::Lookup, Some(Fault::Missing))?;
    ask(album, original, Op::Lookup, Some(Fault::Missing))?;

    ask(folders, "", Op::List(None), None)?;
    ask(music, "", Op::List(None), None)?;
    ask(music, "music", Op::List(None), None)?;
    ask(music, TRACK, Op::Read, None)?;
    ask(video, "", Op::List(None), None)?;
    ask(video, "music", Op::List(None), None)?;
    ask(video, TRACK, Op::Range(0..WINDOW, "music_prefix"), None)?;
    ask(video, "videos", Op::List(None), None)?;

    let mut rng = ChaCha20Rng::from_seed_u64(w.draw.request);
    let span = video_bytes / strata(tiny);
    let mut starts: Vec<_> = (0..video_bytes)
        .step_by(span)
        .map(|lo| rng.gen_range_usize(lo, lo + span - WINDOW + 1))
        .collect();
    rng.shuffle(&mut starts);
    for start in starts {
        ask(
            video,
            VIDEO,
            Op::Range(start..start + WINDOW, "video_scattered"),
            None,
        )?;
    }
    let crossing = |offset| Op::Range(offset - WINDOW / 2..offset + WINDOW / 2, "video_boundary");
    for mark in (MIB..video_bytes).step_by(2 * MIB) {
        ask(video, VIDEO, crossing(mark), None)?;
    }
    ask(video, VIDEO, crossing(MIB), Some(Fault::Corrupt))?;
    ask(video, VIDEO, crossing(MIB), Some(Fault::DropOnce))?;
    if let Some(target) = oversized {
        let end = 256 * MIB + 1;
        ask(target, "", Op::List(None), None)?;
        ask(target, "videos", Op::List(None), None)?;
        ask(
            target,
            VIDEO,
            Op::Range(end - WINDOW..end, "video_tail"),
            None,
        )?;
    }

    // Reopen the actual earlier citations, not just the equivalent undo roots.
    ask(blog, POST, Op::Read, None)?;
    ask(album, original, Op::Read, None)?;
    Ok(w)
}

/// Open once, then play contiguous windows through EOF on the same reader.
/// The verified file, not the oracle or a nominal part count, supplies EOF.
pub(super) async fn read<E>(
    reader: &mut impl DataReader<Error = E>,
    file: &File,
    path: &str,
    mut first_window: impl FnMut(),
) -> Result<Answer, Error>
where
    E: std::error::Error + Send + Sync + 'static,
{
    let mut bytes = Vec::new();
    for start in (0..file.byte_len()).step_by(READ_WINDOW) {
        let end = (start + READ_WINDOW as u64).min(file.byte_len());
        let window = file.read_verified_range(Some(start..end), reader).await?;
        if window.len() as u64 != end - start {
            return Err(format!("incomplete read at {path}:{start}..{end}").into());
        }
        bytes.extend(window);
        if start == 0 {
            first_window();
        }
    }
    Ok(Answer::Bytes(bytes))
}
