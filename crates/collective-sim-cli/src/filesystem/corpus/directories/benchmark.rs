//! Use the very same catalog, prior edit roots, lookup proofs, listing
//! digests and exact ordered edit batches as `directory-experiment`.

use collective_storage::LocalStoreError;
use sha2::{Digest, Sha256};

use super::super::benchmark::disk::{self, Proxies};
use super::super::benchmark::measure::{repeat, time};
use super::super::benchmark::{hash, require_match};
use super::{
    Answer, Case, Catalog, Cid, DRAFT, Error, Goal, Json, Layout, Probe, Profile, Publication,
    Reader, Reply, Work, Workload, catalogs, flat, history, object, ready,
};

async fn query(data: &Publication, probe: &Probe) -> Result<(Reply, Work, Vec<Cid>), Error> {
    let mut lookups = Vec::new();
    let mut reader = Reader::new(data.layout, probe.root(data), DRAFT, async |cid| {
        lookups.push(cid.clone());
        data.pages
            .get(cid)
            .cloned()
            .ok_or(LocalStoreError::UnavailableLocally)
    })?;
    let reply = probe.run(&mut reader).await?;
    Ok((reply, reader.work(), lookups))
}

fn measure(
    catalog: Catalog<'_>,
    layout: Layout,
    repeats: usize,
    proxies: &mut Proxies,
) -> Result<Json, Error> {
    let inventory = catalog.image.inventory();
    if layout == Layout::Flat
        && let Some(limit) = flat::unsupported(Profile::Flat, &inventory)
    {
        return limit.report(catalog.id, &mut String::new());
    }
    let ((data, evidence, base), setup) = time(|| ready(history::check(&catalog, layout)))?;
    let (_, build) = repeat(
        repeats,
        "entries",
        inventory.entries as u64,
        || history::build(layout, catalog.image.entries(), false),
        |actual| require_match(&base, actual),
    )?;
    let sizes = base.objects.values().map(|bytes| bytes.len()).collect();
    let build_proxy = proxies.register(sizes)?;
    let mut operations = Vec::new();
    for (i, probe) in data.probes.iter().enumerate() {
        let (unit, count, writes) = match &probe.goal {
            Goal::Edit(update) => {
                let sizes: Vec<_> = update
                    .encoded
                    .iter()
                    .map(|cid| data.pages[cid].len())
                    .collect();
                (
                    "encoded_page_bytes",
                    sizes.iter().sum::<usize>() as u64,
                    proxies.register(sizes)?,
                )
            }
            Goal::List {
                expected: Answer::Listing(n, _),
                ..
            } => ("entries", *n as u64, Json::Null),
            Goal::List { .. } => return Err("missing expected listing".into()),
            Goal::Lookup(_) => ("lookup", 1, Json::Null),
        };
        let mut expected_path = None;
        let ((_, _, path), costs) = repeat(
            repeats,
            unit,
            count,
            || ready(query(&data, probe)),
            |(reply, work, lookups)| {
                probe.verify(&data, reply)?;
                if work.pages_read != lookups.len()
                    || work.metadata_bytes
                        != lookups
                            .iter()
                            .map(|cid| data.pages[cid].len())
                            .sum::<usize>()
                    || expected_path.get_or_insert_with(|| lookups.clone()) != lookups
                {
                    return Err("directory access path or size changed".into());
                }
                Ok(())
            },
        )?;
        let mut digest = Sha256::new();
        let lengths = path
            .iter()
            .map(|cid| {
                digest.update(cid.as_canonical_bytes());
                data.pages[cid].len()
            })
            .collect();
        operations.push(object([
            ("probe_index", Json::uint(i as u64)),
            ("operation", Json::string(probe.operation())),
            ("edit_index", Json::opt_uint(probe.rewrites().0)),
            ("measurement", costs),
            (
                "lookup_cids_sha256",
                Json::string(format!("{:x}", digest.finalize())),
            ),
            ("lookup_proxy", proxies.register(lengths)?),
            ("encoded_pages_proxy", writes),
        ]));
    }
    Ok(object([
        ("id", Json::string(catalog.id)),
        ("status", Json::string("verified")),
        ("logical_sha256", Json::string(inventory.sha256)),
        ("root_cid", Json::string(base.root.cid().to_text())),
        ("reachable_sha256", Json::string(base.digest())),
        ("history_independent", Json::Bool(true)),
        ("control_sha256", Json::string(hash(&evidence)?)),
        ("control_setup", setup.json()),
        ("fresh_build", build),
        ("reachable_objects_proxy", build_proxy),
        ("operations", Json::Array(operations)),
        ("original_input_io", disk::input(catalog.image, repeats)?),
    ]))
}

pub(in crate::filesystem::corpus) fn run(
    workload: &Workload,
    case: Case,
    layout: Layout,
    repeats: usize,
    proxies: &mut Proxies,
) -> Result<Json, Error> {
    let rows = catalogs(case, workload, |catalog| {
        let id = catalog.id;
        measure(catalog, layout, repeats, proxies).map_err(|e| format!("{id}: {e}").into())
    })?;
    Ok(object([("catalogs", Json::Array(rows))]))
}
