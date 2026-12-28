//! Fixed ADR 0016 citations, separate from the Stage 1 runner and its RNG streams.

mod format;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use collective_host::{CachePolicy, Host};
use collective_object::{
    Cid, CompressionCodec, EncodedObject, FormatPolicy, ObjectBounds, ObjectError, ObjectKey,
    ObjectRef, WriteEncryption,
};
use collective_sim::{HostConfig as SimHostConfig, Simulator, TraceFingerprint};

use crate::experiment::object;
use crate::fixture::{Book, Collection, Page};
use crate::json::JsonValue as Json;
use crate::read_sim::{Links, PROFILES, host};
use format::LibraryFormat::{Legacy, NamespacedV1};
use format::{LibraryEntity, LibraryFormat};

type Error = Box<dyn std::error::Error + Send + Sync>;
type Paths = BTreeMap<&'static str, Vec<Cid>>;

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const BOUNDS: ObjectBounds = ObjectBounds::DRAFT_DEFAULT;
const TITLE: &str = "Town History";
const ATLAS: &str = "8181208470efaa487166b26a2b18b6152f524103c0afd3783c2b8d8cdc202aea5def0a";
const P: &[u8] = b"1890";
const Q: &[u8] = b"page 8 text";

struct Library {
    objects: Vec<EncodedObject>,
    roots: [(&'static str, ObjectRef); 4],
}

fn build() -> Result<Library, ObjectError> {
    let mut objects = Vec::new();
    // Public test inputs from the vector suite, never real credentials.
    let mut add = |format: LibraryFormat, entity, marker: Option<u8>| {
        let write =
            |mode| format.encode_object(&entity, CompressionCodec::NONE, mode, &BOUNDS, DRAFT);
        let (encoded, reference) = if let Some(byte) = marker {
            let key = ObjectKey::from_array([byte; 32]);
            let encoded = write(WriteEncryption::DraftAeadV1 {
                key: &key,
                nonce: [byte; 16],
            })?;
            let reference = ObjectRef::keyed(encoded.cid().clone(), key);
            (encoded, reference)
        } else {
            let encoded = write(WriteEncryption::None)?;
            let reference = encoded.public_ref();
            (encoded, reference)
        };
        objects.push(encoded);
        Ok::<_, ObjectError>(reference)
    };
    let page = |bytes: &[u8]| LibraryEntity::Page(Page::new(bytes));
    let old_p = add(Legacy, page(P), None)?;
    let old_q = add(Legacy, page(Q), None)?;
    let p = add(NamespacedV1, page(P), None)?;
    let q = add(NamespacedV1, page(Q), None)?;
    let private_p = add(NamespacedV1, page(P), Some(0x11))?;

    let atlas = Cid::from_text(ATLAS)?;
    let book = |p: &ObjectRef, q: &ObjectRef| {
        let pages = BTreeMap::from([(7, p.clone()), (8, q.clone()), (9, p.clone())]);
        LibraryEntity::Book(Book::new(TITLE, pages).with_mentions([atlas.clone()]))
    };
    let old = add(Legacy, book(&old_p, &old_q), None)?;
    let public = add(NamespacedV1, book(&p, &q), None)?;
    let mixed = add(NamespacedV1, book(&old_p, &q), None)?;
    let keyed = add(NamespacedV1, book(&private_p, &q), Some(0x22))?;
    let catalog = |book: ObjectRef| {
        LibraryEntity::Collection(Collection::new(BTreeMap::from([
            ("History".into(), book.clone()),
            (TITLE.into(), book),
        ])))
    };
    let roots = [
        ("legacy", add(Legacy, catalog(old), None)?),
        ("public", add(NamespacedV1, catalog(public), None)?),
        ("mixed", add(Legacy, catalog(mixed), None)?),
        ("keyed", add(NamespacedV1, catalog(keyed), Some(0x33))?),
    ];
    Ok(Library { objects, roots })
}

async fn read(reader: &Host, root: &ObjectRef) -> Result<Vec<Cid>, Error> {
    let open = async |reference: &ObjectRef| -> Result<LibraryEntity, Error> {
        let fetched = reader.fetch_object_bytes(reference.cid()).await?;
        let config = reader.config();
        let (_, entity) = LibraryEntity::decode_object(
            reference,
            &fetched.raw_bytes,
            &config.bounds,
            config.policy,
        )?;
        Ok(entity)
    };
    let wrong_kind = ObjectError::MalformedEncoding {
        detail: "library object does not match the required kind",
    };
    let LibraryEntity::Collection(collection) = open(root).await? else {
        return Err(wrong_kind.into());
    };
    let book_ref = collection.book(TITLE).ok_or("missing Town History")?;
    if collection.books().len() != 2 || collection.book("History") != Some(book_ref) {
        return Err("library catalog alias changed".into());
    }
    let LibraryEntity::Book(book) = open(book_ref).await? else {
        return Err(wrong_kind.into());
    };
    let expected = Book::new(TITLE, book.pages().clone()).with_mentions([Cid::from_text(ATLAS)?]);
    if book.pages().len() != 3 || book != expected {
        return Err("library title, pages or atlas mention changed".into());
    }
    let mut path = vec![root.cid().clone(), book_ref.cid().clone()];
    for (number, expected) in [(7, P), (8, Q), (9, P)] {
        let page_ref = book.page(number).ok_or("missing library page")?;
        let LibraryEntity::Page(page) = open(page_ref).await? else {
            return Err(wrong_kind.into());
        };
        if page.content() != expected {
            return Err(format!("incorrect library page {number}").into());
        }
        path.push(page_ref.cid().clone());
    }
    if book.page(7) != book.page(9) {
        return Err("repeated library page changed".into());
    }
    Ok(path)
}

fn run(seed: u64, config: &SimHostConfig) -> Result<(TraceFingerprint, Paths), Error> {
    let mut sim = Simulator::with_seed(seed);
    let source = sim.add_host(config.clone())?;
    let destination = sim.add_host(config.clone())?;
    let publisher = host(&source, 0, CachePolicy::Opportunistic)?;
    let reader = host(&destination, 0, CachePolicy::Opportunistic)?;
    reader.set_known_peers([source.peer_id().clone()]);
    if !source.register_handler(publisher.peer_handler()) {
        return Err("could not register library publisher".into());
    }
    let paths = sim.block_on(async move {
        let library = build()?;
        let pins = library.roots.each_ref().map(|(_, root)| root.cid().clone());
        publisher.write_objects(library.objects, &pins).await?;
        let mut paths = Paths::new();
        for (name, root) in library.roots {
            paths.insert(name, read(&reader, &root).await?);
        }
        reader.shutdown();
        publisher.shutdown();
        Ok::<_, Error>(paths)
    })??;
    Ok((sim.trace_fingerprint(), paths))
}

pub(crate) fn execute(seeds: &[u64], output: Option<&Path>) -> Result<(), Error> {
    let links = Links::load()?;
    let mut runs = Vec::new();
    for (name, _) in PROFILES {
        let (profile_sha256, config) = links.broadband(name, 1 << 20)?;
        for &seed in seeds {
            let first = run(seed, &config)?;
            if first != run(seed, &config)? {
                return Err(format!("library replay mismatch: {name} seed {seed}").into());
            }
            let (trace, paths) = first;
            let mut verified = BTreeMap::new();
            for (case, path) in paths {
                let cids = path.iter().map(|cid| Json::string(cid.to_text())).collect();
                verified.insert(case.to_owned(), Json::Array(cids));
                println!(
                    "{name} seed {seed} {case}: verified pages 7, 8, 9 under {}",
                    path[0]
                );
            }
            runs.push(object([
                ("profile", Json::string(name)),
                ("link_profile_sha256", Json::string(profile_sha256)),
                ("seed", Json::uint(seed)),
                ("trace_fingerprint", Json::string(trace.to_hex())),
                ("paths", Json::Object(verified)),
            ]));
        }
    }
    if let Some(path) = output {
        let report = object([
            ("kind", Json::string("library_replay")),
            ("schema_version", Json::uint(1)),
            ("runs", Json::Array(runs)),
        ]);
        fs::write(path, report.to_canonical_pretty()?)
            .map_err(|e| format!("failed to write '{}': {e}", path.display()))?;
    }
    Ok(())
}
