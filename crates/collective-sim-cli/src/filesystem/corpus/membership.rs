//! SCM-2: a stream of independent public roots, not one large directory.
//! The machine and simulation drivers can regenerate any binding by ordinal.
//! Only the driver sees the answers; generating metadata never counts as a join.

pub(super) mod operations;
#[cfg(test)]
mod tests;
pub(crate) mod trial;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use collective_fs::draft::directory::{Directory, DirectoryEntry, EntryKind};
use collective_fs::draft::file::{File, MAX_DATA_BYTES};
use collective_object::Cid;
use collective_runtime::{ChaCha20Rng, DeterministicRng};
use sha2::{Digest, Sha256};

use super::graph::{Graph, Objects, Profile, write};
use super::logical::split;
use super::{Answer, Draw, Error, Image, Json, Node, Op, Source, flat, hash, object, ready};

pub(crate) const MAX_MEMBERSHIPS: u32 = 1_000_000;
const CONTROL: u32 = 8;
const GENERATOR: &str = "public-membership-v1";
const PAGE: &str = "page-07.txt";
const BAND: &str = "music/page-07.txt";
const NOTES: &str = "archive/notes.txt";
const HOURS: &str = "hours.txt";
const BAND_TEXT: &str = "Band\n";
const BRANCHES: [(&str, Source); 2] = [
    (NOTES, Source::Fill(b'N', MAX_DATA_BYTES + 1)),
    (BAND, Source::Text(BAND_TEXT, 1)),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Archive {
    Town,
    Music,
    Revision,
    Numbered(u32),
    Notices,
}

impl Archive {
    fn at(index: u32) -> Self {
        match index {
            0 => Self::Town,
            1 => Self::Music,
            2 => Self::Revision,
            i => Self::Numbered(i),
        }
    }

    fn alias(self) -> String {
        match self {
            Self::Town => "town".into(),
            Self::Music => "music".into(),
            Self::Revision => "town-2".into(),
            Self::Numbered(i) => format!("archive-{i:06}"),
            Self::Notices => "notices".into(),
        }
    }

    fn branches(self) -> &'static [(&'static str, Source)] {
        match self {
            Self::Town | Self::Revision => &BRANCHES,
            Self::Numbered(_) => &BRANCHES[..1],
            Self::Music | Self::Notices => &[],
        }
    }

    fn path(self) -> &'static str {
        if self == Self::Notices { HOURS } else { PAGE }
    }
}

/// One generated binding and its inline answer. Sources are logical roles,
/// not endpoints. The notices offer is never in the membership stream.
#[derive(Clone)]
pub(super) struct Member {
    archive: Archive,
    pub alias: String,
    pub source: &'static str,
    pub root: Cid,
    /// Root and inline page only. Serve a root-only join by CID without
    /// expanding the shared files or retaining a graph per binding.
    pub inline: Objects,
    page: Cid,
    text: String,
    logical_bytes: u64,
}

impl Member {
    pub fn suggestion(&self) -> &str {
        if self.archive == Archive::Revision {
            "town"
        } else {
            &self.alias
        }
    }

    fn json(&self) -> Json {
        object([
            ("alias", Json::string(&self.alias)),
            ("suggestion", Json::string(self.suggestion())),
            ("source", Json::string(self.source)),
            ("root_cid", Json::string(self.root.to_text())),
            ("logical_bytes", Json::uint(self.logical_bytes)),
        ])
    }

    /// Expand one requested snapshot with the ordinary public writer. Never
    /// hand a driver bytes that disagree with the streamed root or page.
    pub fn materialize(&self) -> Result<Graph, Error> {
        let mut rows: BTreeMap<_, _> = Image::import(self.archive.branches())?.entries().collect();
        let path = self.archive.path();
        rows.insert(path.into(), Node::file(self.text.as_bytes().to_vec()));
        let graph = flat::build(rows.into_iter())?;
        if graph.root.cid() != &self.root
            || self
                .inline
                .iter()
                .any(|(cid, bytes)| graph.objects.get(cid) != Some(bytes))
            || graph.listing()?.lookup(path)?.map(|e| e.child.cid()) != Some(&self.page)
            || ready(graph.answer(path, &Op::Read))? != Answer::Bytes(self.text.as_bytes().to_vec())
        {
            return Err(format!("{}: membership snapshot mismatch", self.alias).into());
        }
        Ok(graph)
    }
}

pub(super) struct Population {
    count: u32,
    draw: Draw,
    tag: u64,
    shared: Directory,
}

pub(super) enum Generation {
    Complete(Json),
    Truncated { generated: u32 },
}

impl Population {
    pub fn new(count: u32, draw: Draw) -> Result<Self, Error> {
        if count > MAX_MEMBERSHIPS {
            return Err(format!("{count} memberships exceeds {MAX_MEMBERSHIPS}").into());
        }
        let tag = ChaCha20Rng::from_seed_u64(draw.data)
            .derive_substream(GENERATOR)
            .next_u64();
        // Encode the two common subtrees once. Keep only their references.
        let branches = if count == 0 { &[][..] } else { &BRANCHES[..] };
        let shared = flat::build(Image::import(branches)?.entries())?.listing()?;
        Ok(Self {
            count,
            draw,
            tag,
            shared,
        })
    }

    pub fn member(&self, index: u32) -> Result<Member, Error> {
        if index >= self.count {
            return Err(format!("membership ordinal {index} outside {}", self.count).into());
        }
        self.make(Archive::at(index))
    }

    fn make(&self, archive: Archive) -> Result<Member, Error> {
        let (source, text) = match archive {
            Archive::Town => ("town", "1890\n".into()),
            Archive::Music => ("music", "Waltz\n".into()),
            Archive::Revision => ("archives", "1891\n".into()),
            Archive::Numbered(i) => ("archives", format!("{i:06} {:016x}\n", self.tag)),
            Archive::Notices => ("notices", "9-12\n".into()),
        };
        let mut inline = Objects::new();
        let page = write(&mut inline, &File::inline(text.as_bytes())?)?;
        let mut entries = vec![DirectoryEntry {
            name: archive.path().into(),
            kind: EntryKind::File,
            child: page.clone(),
        }];
        let mut logical_bytes = text.len() as u64;
        for &(path, source) in archive.branches() {
            let directory = self
                .shared
                .lookup(split(path).0)?
                .ok_or("missing shared branch")?;
            entries.push(directory.clone());
            let Node::File(file) = source.node() else {
                return Err("expected a shared file".into());
            };
            logical_bytes += file.len() as u64;
        }
        let root = write(&mut inline, &Directory::new(entries)?)?;
        Ok(Member {
            archive,
            alias: archive.alias(),
            source,
            root: root.cid().clone(),
            inline,
            page: page.cid().clone(),
            text,
            logical_bytes,
        })
    }

    /// Byte order without storing or sorting a table of names.
    pub fn aliases(&self) -> impl Iterator<Item = String> {
        (3..self.count)
            .chain([1, 0, 2].into_iter().filter(|&i| i < self.count))
            .map(|i| Archive::at(i).alias())
    }

    /// Hash every binding in join order, retaining only the first nine
    /// and last as examples. Never issue a workload for a partial stream.
    pub fn generate(&self, limit: u32) -> Result<Generation, Error> {
        let mut stream = Sha256::new();
        let mut bytes = 0;
        let mut files = 0;
        let mut examples = Vec::new();
        for i in 0..self.count {
            if i == limit {
                return Ok(Generation::Truncated { generated: i });
            }
            let member = self.member(i)?;
            for label in [&member.alias, member.suggestion(), member.source] {
                stream.update((label.len() as u64).to_be_bytes());
                stream.update(label);
            }
            stream.update(member.root.as_canonical_bytes());
            bytes += member.logical_bytes;
            files += 1 + member.archive.branches().len() as u64;
            if i <= CONTROL || i + 1 == self.count {
                examples.push(object([
                    ("ordinal", Json::uint(i.into())),
                    ("binding", member.json()),
                ]));
            }
        }
        let notices = self.make(Archive::Notices)?;
        let inputs = object([
            ("generator", Json::string(GENERATOR)),
            ("profile", Json::string(Profile::Flat.id())),
            ("data_seed", Json::uint(self.draw.data)),
            ("expected_distinct_roots", Json::uint(self.count.into())),
            ("files", Json::uint(files)),
            ("logical_bytes", Json::uint(bytes)),
            (
                "bindings_sha256",
                Json::string(format!("{:x}", stream.finalize())),
            ),
            ("examples", Json::Array(examples)),
            ("unchanged_share", notices.json()),
        ]);

        let phases = operations::schedule(self)?;
        let count = phases.iter().map(|p| p.steps.len() as u64).sum();
        let operations = Json::Array(phases.into_iter().map(operations::Phase::json).collect());
        Ok(Generation::Complete(object([
            ("corpus", Json::string(GENERATOR)),
            ("case", Json::string("membership")),
            ("request_seed", Json::uint(self.draw.request)),
            (
                "paired_seeds",
                Json::Array(self.draw.paired.iter().copied().map(Json::uint).collect()),
            ),
            ("input_sha256", Json::string(hash(&inputs)?)),
            ("inputs", inputs),
            (
                "cold_setup",
                object([
                    ("expected_root_requests", Json::uint(self.count.into())),
                    ("expected_child_requests", Json::uint(0)),
                    ("control_slots", Json::uint(CONTROL.into())),
                    ("join_permits", Json::uint(1)),
                    ("read_permits", Json::uint(2)),
                    (
                        "alias_page_names",
                        Json::uint(operations::ALIAS_PAGE as u64),
                    ),
                    ("cache_bytes", Json::uint(16 << 20)),
                ]),
            ),
            ("operations_sha256", Json::string(hash(&operations)?)),
            ("operation_count", Json::uint(count)),
            ("operations", operations),
        ])))
    }
}

pub(crate) fn execute(count: u32, limit: u32, output: Option<&Path>) -> Result<(), Error> {
    let population = Population::new(count, Draw::default())?;
    let (generated, workload, fingerprint) = match population.generate(limit)? {
        Generation::Complete(workload) => {
            let fingerprint = hash(&workload)?;
            (count, workload, Some(fingerprint))
        }
        Generation::Truncated { generated } => (generated, Json::Null, None),
    };
    let truncated = generated != count;
    let setup = object([
        ("requested", Json::uint(count.into())),
        ("max_generated", Json::uint(limit.into())),
        ("synthetic_metadata", Json::uint(generated.into())),
        ("verified_joins", Json::uint(0)),
        (
            "status",
            Json::string(if truncated {
                "truncated"
            } else {
                "metadata_only"
            }),
        ),
        (
            "stop_reason",
            if truncated {
                Json::string("max_generated")
            } else {
                Json::Null
            },
        ),
        ("stress_probe", Json::Bool(count > 10_000)),
        ("eight_join_control_supported", Json::Bool(count <= CONTROL)),
    ]);
    if let Some(path) = output {
        let report = object([
            ("kind", Json::string("filesystem_corpus")),
            ("schema_version", Json::uint(1)),
            ("generator", Json::string(GENERATOR)),
            ("setup", setup),
            (
                "fixture_sha256",
                fingerprint.as_ref().map_or(Json::Null, Json::string),
            ),
            ("workload", workload),
        ]);
        fs::write(path, report.to_canonical_pretty()?)
            .map_err(|e| format!("failed to write '{}': {e}", path.display()))?;
    }
    let Some(fingerprint) = fingerprint else {
        return Err(format!(
            "membership fixture truncated at {generated}/{count}: --max-generated {limit}"
        )
        .into());
    };
    println!(
        "{GENERATOR} {fingerprint} ({count} synthetic bindings, 0 verified joins; not scored)"
    );
    Ok(())
}
