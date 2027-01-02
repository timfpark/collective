//! DPC-4: measure complete, in-memory draft envelopes. The two HPKE profiles
//! are comparison subjects, not eligible formats or production choices.

mod audit;
pub(crate) mod benchmark;
pub(crate) mod envelope;
mod folder;
mod network;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::Path;
use std::sync::Arc;

use chacha20::ChaCha20Rng;
use collective_object::{Cid, EncodedObject, FormatPolicy, ObjectBounds, ObjectRef};
use hpke::{
    Deserializable, Kem, Serializable,
    kem::{MlKem768, XWing},
    rand_core::SeedableRng,
};
use zeroize::Zeroizing;

use crate::config::sha256_hex;
use crate::experiment::object;
use crate::json::JsonValue as Json;
use crate::read_sim::{COHORT, Links};
use crate::scorecard::SIMULATOR_VERSION;
use folder::{Folder, Scope};

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;
type Archive = BTreeMap<Cid, Arc<[u8]>>;
const BOUNDS: ObjectBounds = ObjectBounds::DRAFT_DEFAULT;
const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
pub(crate) const AUDIENCES: [usize; 3] = [1, 5, 1_000];

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    Simulation(Vec<u64>),
    BenchmarkMlKem768,
    BenchmarkXWing,
}

fn count(n: usize) -> Json {
    Json::uint(n as u64)
}

fn raw<'a>(archive: &'a Archive, cid: &Cid) -> Result<&'a [u8]> {
    archive
        .get(cid)
        .map(AsRef::as_ref)
        .ok_or_else(|| "incomplete archive".into())
}

fn fingerprint(objects: &[EncodedObject]) -> String {
    let ids: Vec<_> = objects
        .iter()
        .flat_map(|o| o.cid().as_canonical_bytes().iter().copied())
        .collect();
    sha256_hex(&ids)
}

pub(crate) fn credential<K: Kem>(key: &K::PrivateKey) -> Zeroizing<Vec<u8>> {
    let mut bytes = Zeroizing::new(vec![0; K::PrivateKey::size()]);
    key.write_exact(&mut bytes);
    bytes
}

/// Sender inputs and answer key stay in the driver. Only the encoded
/// object goes to the simulated publisher.
struct Grant<'a, K: Kem> {
    name: &'static str,
    scope: Scope,
    target: &'a ObjectRef,
    cards: &'a [K::PublicKey],
    new_cards: usize,
    opener: &'a K::PrivateKey,
    seed: u64,
    encoded: EncodedObject,
}

impl<K: Kem> Grant<'_, K> {
    fn accounting(&self, layout: &envelope::Layout) -> Result<Json> {
        let n = self.cards.len();
        let bytes = self.encoded.raw_bytes().len();
        if bytes != layout.bytes(n) {
            return Err("envelope byte accounting mismatch".into());
        }
        let public = n * K::PublicKey::size();
        let private = n * K::PrivateKey::size();
        let total = bytes + public + private;
        Ok(object([
            ("recipients", count(n)),
            ("public_key_bytes", count(public)),
            ("private_key_bytes", count(private)),
            (
                "new_card_bytes",
                count(self.new_cards * K::PublicKey::size()),
            ),
            ("slot_records_bytes", count(n * layout.record)),
            ("envelope_framing_bytes", count(bytes - n * layout.record)),
            ("envelope_bytes", count(bytes)),
            ("envelope_and_keys_bytes", count(total)),
            ("bytes_per_recipient", Json::float(total as f64 / n as f64)),
        ]))
    }
}

fn trial<K: Kem>(
    folder: &Folder,
    n: usize,
    layout: &envelope::Layout,
    simulation: Option<(&Links, &[u64])>,
) -> Result<Json> {
    layout.check(n)?;
    layout.check(n + 1)?;
    // Fixed synthetic streams, independent of the simulator's link draws.
    let keygen_seed = (u64::from(K::KEM_ID) << 32) | ((n as u64) << 8);
    let mut rng = ChaCha20Rng::seed_from_u64(keygen_seed);
    let (keys, cards): (Vec<_>, Vec<_>) = (0..n + 3)
        .map(|_| K::gen_keypair_with_rng(&mut rng))
        .unzip();
    let cards = cards
        .iter()
        .map(|card| {
            K::PublicKey::from_bytes(&card.to_bytes()).map_err(|_| "invalid synthetic reader card")
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let added = n;
    let guest = n + 1;
    let stranger = n + 2;
    let original = &folder.first.root;
    // Each grant fixes the card range, the reader doing a cold scan and
    // how many public cards must be exchanged for the first time.
    let steps = [
        ("initial", Scope::Original, original, 0..n, 0, n),
        ("add", Scope::Original, original, 0..n + 1, added, 1),
        (
            "album",
            Scope::Album,
            &folder.first.album,
            guest..guest + 1,
            guest,
            1,
        ),
        ("revoke", Scope::Edited, &folder.next.root, 0..n, 0, 0),
    ];
    let mut grants = Vec::new();
    let mut accounting = BTreeMap::new();
    for (index, (name, scope, target, range, reader, new_cards)) in steps.into_iter().enumerate() {
        let seed = keygen_seed + index as u64 + 1;
        let recipients = &cards[range.clone()];
        let slots = envelope::wrap::<K>(target, recipients, &mut ChaCha20Rng::seed_from_u64(seed))?;
        for (slot, key) in slots.iter().zip(&keys[range]) {
            if envelope::unwrap_slot::<K>(target.cid(), slot, key)?.as_ref() != Some(target) {
                return Err("a provisioned recipient did not recover the target".into());
            }
        }
        let grant = Grant::<K> {
            name,
            scope,
            target,
            cards: recipients,
            new_cards,
            opener: &keys[reader],
            seed,
            encoded: envelope::encode(target.cid(), slots)?,
        };
        accounting.insert(name.to_owned(), grant.accounting(layout)?);
        grants.push(grant);
    }

    let objects: Vec<_> = folder
        .objects
        .iter()
        .cloned()
        .chain(grants.iter().map(|g| g.encoded.clone()))
        .collect();
    audit::disclosure::<K>(folder, &objects, &cards, &keys)?;
    let backup_key = credential::<K>(&keys[0]);
    let observations = if let Some((links, seeds)) = simulation {
        let roots: Vec<_> = grants
            .iter()
            .map(|g| (g.name, g.encoded.cid().clone()))
            .collect();
        let (traffic, retained, recovered) = network::replay(links, seeds, &objects, &roots)?;
        let offline = audit::offline(
            folder,
            &grants,
            &retained,
            &recovered,
            &backup_key,
            &keys[stranger],
        )?;
        object([("profiles", traffic), ("offline", offline)])
    } else {
        let archive = objects
            .iter()
            .map(|o| (o.cid().clone(), Arc::from(o.raw_bytes())))
            .collect();
        benchmark::run(&grants, &archive, &backup_key, &keys[stranger], keygen_seed)?
    };
    Ok(object([
        ("initial_readers", count(n)),
        ("archive_sha256", Json::string(fingerprint(&objects))),
        ("grants", Json::Object(accounting)),
        ("observations", observations),
    ]))
}

fn profile<K: Kem>(
    name: &str,
    folder: &Folder,
    simulation: Option<(&Links, &[u64])>,
) -> Result<Json> {
    let layout = envelope::Layout::new::<K>(folder.first.root.cid())?;
    let mut cases = Vec::new();
    for n in AUDIENCES {
        cases.push(trial::<K>(folder, n, &layout, simulation)?);
    }
    Ok(object([
        ("profile", Json::string(name)),
        ("eligibility", Json::string("blocked")),
        ("public_key_bytes_each", count(K::PublicKey::size())),
        ("private_key_bytes_each", count(K::PrivateKey::size())),
        ("direct", layout.json()),
        ("cases", Json::Array(cases)),
    ]))
}

pub(crate) fn execute(mode: Mode, output: Option<&Path>) -> Result<()> {
    let folder = Folder::build()?;
    let (kind, environment, profiles) = match mode {
        Mode::Simulation(seeds) => {
            let links = Links::load()?;
            let inputs = Some((&links, seeds.as_slice()));
            let profiles = vec![
                profile::<MlKem768>("mlkem768", &folder, inputs)?,
                profile::<XWing>("xwing", &folder, inputs)?,
            ];
            let environment = object([
                ("simulator_version", Json::string(SIMULATOR_VERSION)),
                ("cohort", Json::string(COHORT)),
                ("profile_sha256", links.hashes()),
                ("store_limit_bytes", Json::uint(network::BUDGET)),
                ("passes_per_seed", Json::uint(2)),
            ]);
            ("recipient_experiment", environment, profiles)
        }
        Mode::BenchmarkMlKem768 | Mode::BenchmarkXWing => {
            let profile = match mode {
                Mode::BenchmarkMlKem768 => profile::<MlKem768>("mlkem768", &folder, None)?,
                _ => profile::<XWing>("xwing", &folder, None)?,
            };
            (
                "recipient_benchmark",
                benchmark::environment()?,
                vec![profile],
            )
        }
    };
    let report = object([
        ("kind", Json::string(kind)),
        ("schema_version", Json::uint(1)),
        ("decision", Json::string("no_go")),
        (
            "blockers",
            Json::Array(vec![
                Json::string("recipient anonymity of complete envelope not established"),
                Json::string("independent review of exact profiles missing"),
                Json::string("full cross-language envelope conformance not established"),
            ]),
        ),
        (
            "subgroups",
            Json::string("unsupported: no reviewed role-key distribution and rotation profile"),
        ),
        (
            "wrapping",
            Json::string("hpke 0.15.3 Base / HKDF-SHA256 / ChaCha20Poly1305"),
        ),
        (
            "payload",
            Json::string("fixed uncompressed synthetic draft DAG, DRAFT_AEAD_V1"),
        ),
        ("payload_sha256", Json::string(fingerprint(&folder.objects))),
        (
            "distinct_payload_object_bytes",
            count(folder.objects.iter().map(|o| o.raw_bytes().len()).sum()),
        ),
        ("object_limit_bytes", count(BOUNDS.max_raw_object_bytes)),
        ("environment", environment),
        ("candidates", Json::Array(profiles)),
    ])
    .to_canonical_pretty()?;
    if let Some(path) = output {
        crate::evidence::save(path, &report)?;
        println!(
            "DPC-4 {kind}: NO-GO (recipient anonymity, independent review and full cross-language conformance unconfirmed)"
        );
    } else {
        io::stdout().write_all(report.as_bytes())?;
    }
    Ok(())
}
