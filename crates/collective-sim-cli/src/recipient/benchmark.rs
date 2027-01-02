//! One profile per process. Run the same deterministic inputs as the
//! transfer exercise, but never instantiate a simulator or time a network.

use std::env::consts::{ARCH, OS};

use chacha20::ChaCha20Rng;
use hpke::{Kem, rand_core::SeedableRng};

use super::{Archive, Grant, Json, Result, audit, count, envelope, object, raw};
use crate::filesystem::corpus::benchmark::measure;

const REPEATS: usize = 9;
const RSS_LIMIT: u64 = 256 << 20;
pub(crate) const CPU_LIMIT_US: u64 = 1_000_000;
pub(crate) const WALL_LIMIT_NS: u64 = 2_000_000_000;

pub(super) fn environment() -> Result<Json> {
    let peak = measure::peak_rss_bytes()?.ok_or("unsupported process counters")?;
    if peak == 0 || peak > RSS_LIMIT {
        return Err("missing or over-budget recipient benchmark peak RSS".into());
    }
    Ok(object([
        ("os", Json::string(OS)),
        ("arch", Json::string(ARCH)),
        ("debug_assertions", Json::Bool(cfg!(debug_assertions))),
        ("warmups", count(1)),
        ("repeats", count(REPEATS)),
        ("tail", Json::string("nearest-rank p95 = max of nine")),
        ("process_peak_rss_bytes", Json::uint(peak)),
        ("rss_limit_bytes", Json::uint(RSS_LIMIT)),
        ("cpu_limit_us_per_operation", Json::uint(CPU_LIMIT_US)),
        ("wall_limit_ns_per_operation", Json::uint(WALL_LIMIT_NS)),
    ]))
}

fn samples<T>(
    n: usize,
    unit: &str,
    run: impl FnMut() -> Result<T>,
    check: impl FnMut(&T) -> Result<()>,
) -> Result<Json> {
    let (_, timing) = measure::repeat(REPEATS, unit, n as u64, run, check)?;
    for (field, limit) in [("wall_ns", WALL_LIMIT_NS), ("cpu_us", CPU_LIMIT_US)] {
        let tail = timing
            .as_object()
            .and_then(|t| t.get(field))
            .and_then(Json::as_object)
            .and_then(|t| t.get("max"))
            .and_then(Json::as_u64)
            .ok_or("missing recipient benchmark counter; use Linux or macOS")?;
        if tail > limit {
            return Err(
                format!("recipient benchmark {unit} p95 {field}: {tail} exceeds {limit}").into(),
            );
        }
    }
    Ok(timing)
}

pub(super) fn run<K: Kem>(
    grants: &[Grant<K>],
    archive: &Archive,
    backup_key: &[u8],
    stranger: &K::PrivateKey,
    keygen_seed: u64,
) -> Result<Json> {
    let first = grants.first().ok_or("missing initial grant")?;
    let n = first.cards.len();
    let provision = samples(
        n,
        "reader_keys",
        || {
            let mut rng = ChaCha20Rng::seed_from_u64(keygen_seed);
            Ok((0..n)
                .map(|_| K::gen_keypair_with_rng(&mut rng).1)
                .collect::<Vec<_>>())
        },
        |cards| {
            if cards != first.cards {
                return Err("key generation replay mismatch".into());
            }
            Ok(())
        },
    )?;
    let mut stages = Vec::new();
    for grant in grants {
        let n = grant.cards.len();
        let id = grant.encoded.cid();
        let create = samples(
            n,
            "slots_created",
            || {
                let mut rng = ChaCha20Rng::seed_from_u64(grant.seed);
                let slots = envelope::wrap::<K>(grant.target, grant.cards, &mut rng)?;
                envelope::encode(grant.target.cid(), slots)
            },
            |encoded| {
                if encoded != &grant.encoded {
                    return Err("measured envelope differs from simulation input".into());
                }
                Ok(())
            },
        )?;
        let open = samples(
            n,
            "slots_tried",
            || audit::read::<K>(archive, id, grant.opener, grant.scope),
            |result| audit::check_read(grant, result),
        )?;
        let miss = samples(
            n,
            "slots_tried",
            || envelope::scan::<K>(id, raw(archive, id)?, stranger),
            |(key, attempts)| {
                if key.is_some() || *attempts != n {
                    return Err("invalid non-recipient benchmark".into());
                }
                Ok(())
            },
        )?;
        stages.push(object([
            ("operation", Json::string(grant.name)),
            ("create", create),
            ("open_and_read", open),
            ("non_recipient", miss),
        ]));
    }
    let latest = grants.last().ok_or("missing recovery grant")?;
    let recovery = samples(
        latest.cards.len(),
        "slots_tried",
        || audit::recover::<K>(archive, latest.encoded.cid(), backup_key),
        |result| audit::check_read(latest, result),
    )?;
    Ok(object([
        ("provision", provision),
        ("operations", Json::Array(stages)),
        ("recover_and_read", recovery),
    ]))
}
