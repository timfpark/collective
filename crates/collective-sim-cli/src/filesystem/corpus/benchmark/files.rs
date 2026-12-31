//! Repeat the real writers separately from corpus generation, the independent
//! history gate and answer checks. Reopen the retained citations after editing.

use std::cell::RefCell;
use std::collections::BTreeMap;

use collective_fs::draft::reader::Reader;
use collective_object::Cid;
use collective_storage::LocalStoreError;

use super::super::graph::reader_answer;
use super::super::{Answer, Case, Edit, Image, Origin, Request, combined, ready, trees};
use super::cancel;
use super::disk::{self, Proxies};
use super::measure::{repeat, time};
use super::{Error, Graph, Json, Profile, Workload, fsx19, hash, object, require_match, sizes};
use crate::filesystem::DRAFT;

enum Published {
    Sizes(Graph),
    Tree(Graph, Box<trees::Writer>),
    Combined(Box<combined::Edition>),
}

impl Published {
    fn graph(&self) -> &Graph {
        match self {
            Self::Sizes(graph) | Self::Tree(graph, _) => graph,
            Self::Combined(edition) => &edition.graph,
        }
    }

    fn import(profile: Profile, image: &Image) -> Result<Self, Error> {
        Ok(match profile {
            Profile::Sizes(..) => Self::Sizes(profile.import(image.entries())?),
            Profile::Trees(grouping) => {
                let (graph, state) = trees::Writer::import(grouping, image)?;
                Self::Tree(graph, Box::new(state))
            }
            Profile::Flat | Profile::Combined(..) => {
                Self::Combined(Box::new(combined::Edition::import(profile, image, false)?))
            }
            _ => return Err("not a benchmark file policy".into()),
        })
    }

    fn edit(&self, edit: Edit, seed: u64) -> Result<Self, Error> {
        Ok(match self {
            Self::Sizes(graph) => Self::Sizes(ready(sizes::publish(graph, edit))?.0),
            Self::Tree(_, state) => {
                let (graph, next) = state.edit(edit)?;
                Self::Tree(graph, Box::new(next))
            }
            Self::Combined(edition) => Self::Combined(Box::new(ready(edition.edit(edit, seed))?)),
        })
    }
}

async fn read(graph: &Graph, request: &Request) -> Result<(Answer, Vec<Cid>), Error> {
    if graph.profile.catalog_layout().is_some() {
        let lookups = RefCell::new(Vec::new());
        let answer = combined::answer(
            graph.profile,
            graph.root.clone(),
            &request.path,
            &request.op,
            async |cid| {
                lookups.borrow_mut().push(cid.clone());
                graph
                    .objects
                    .get(cid)
                    .cloned()
                    .ok_or(LocalStoreError::UnavailableLocally)
            },
        )
        .await?;
        return Ok((answer, lookups.into_inner()));
    }
    let mut lookups = Vec::new();
    let mut reader = Reader::new(graph.root.clone(), DRAFT, async |cid| {
        lookups.push(cid.clone());
        graph
            .objects
            .get(cid)
            .cloned()
            .ok_or(LocalStoreError::UnavailableLocally)
    })?
    .with_file_schema(graph.profile.file_schema());
    let answer = reader_answer(&mut reader, graph.profile, &request.path, &request.op).await?;
    Ok((answer, lookups))
}

fn request_cost(
    graph: &Graph,
    request: &Request,
    repeats: usize,
    proxies: &mut Proxies,
) -> Result<Json, Error> {
    let (unit, count) = match &request.expected {
        Answer::Listing(n, _) => ("entries", *n as u64),
        Answer::Bytes(b) => ("returned_bytes", b.len() as u64),
        _ => ("lookup", 1),
    };
    let path = request.planned_lookups(graph)?;
    let (_, measurement) = repeat(
        repeats,
        unit,
        count,
        || ready(read(graph, request)),
        |(answer, lookups)| {
            if *answer != request.expected || *lookups != path {
                return Err(
                    format!("incorrect result or lookup path at '{}'", request.path).into(),
                );
            }
            Ok(())
        },
    )?;
    let sizes = path.iter().map(|cid| graph.objects[cid].len()).collect();
    Ok(object([
        ("measurement", measurement),
        ("lookup_proxy", proxies.register(sizes)?),
    ]))
}

pub(super) fn run(
    workload: &Workload,
    profile: Profile,
    repeats: usize,
    proxies: &mut Proxies,
    plan: Option<&fsx19::Plan>,
) -> Result<Json, Error> {
    let (control, setup) = time(|| match profile {
        Profile::Sizes(..) => ready(sizes::evaluate(profile, workload)),
        Profile::Trees(grouping) => ready(trees::evaluate(workload, [grouping]))?
            .pop()
            .ok_or_else(|| "missing tree control".into()),
        Profile::Flat | Profile::Combined(..) => {
            ready(combined::replayed(Case::Combined, profile, workload))
        }
        _ => Err("missing file control".into()),
    })?;
    if !control.report.passed {
        return Err(control.report.summary.into());
    }
    let control_sha256 = hash(&control.report.json)?;
    let mut results = BTreeMap::new();
    if let Some(plan) = plan {
        let history = plan.check_control(profile, &control.report.json, &control_sha256)?;
        results.insert("history_sha256".into(), Json::string(history));
    }
    let rows = control
        .report
        .json
        .as_object()
        .and_then(|report| report.get("checkpoints"))
        .and_then(Json::as_array)
        .ok_or("missing simulation checkpoints")?;
    if control.graphs.len() != workload.checkpoints.len() || rows.len() != control.graphs.len() {
        return Err("incomplete simulation control".into());
    }
    let mut publications: Vec<Option<Published>> = Vec::new();
    let mut checkpoints = Vec::new();
    for (i, c) in workload.checkpoints.iter().enumerate() {
        cancel::check()?;
        let Some(reference) = &control.graphs[i] else {
            checkpoints.push(rows[i].clone());
            publications.push(None);
            continue;
        };
        let check = |p: &Published| require_match(reference, p.graph());
        let (fresh, build) = repeat(
            repeats,
            "source_bytes",
            c.inventory.bytes,
            || Published::import(profile, &c.image),
            check,
        )?;
        let mut incremental = Json::Null;
        let published = if let Origin::Change(parent, edit) = c.origin {
            if let Some(old) = &publications[parent] {
                let delta: Vec<_> = reference
                    .objects
                    .iter()
                    .filter(|(cid, _)| !old.graph().objects.contains_key(*cid))
                    .map(|(_, raw)| raw.len())
                    .collect();
                let bytes = delta.iter().sum::<usize>() as u64;
                let (result, costs) = repeat(
                    repeats,
                    "new_object_bytes",
                    bytes,
                    || old.edit(edit, workload.draw.data),
                    check,
                )?;
                incremental = object([
                    ("status", Json::string("verified")),
                    ("measurement", costs),
                    ("new_objects_proxy", proxies.register(delta)?),
                ]);
                result
            } else {
                // The flat tree can represent collapse, but not its 257-part parent.
                incremental = object([("status", Json::string("unsupported_parent"))]);
                fresh
            }
        } else {
            fresh
        };
        let sizes = reference.objects.values().map(|raw| raw.len()).collect();
        checkpoints.push(object([
            ("id", Json::string(c.id)),
            ("status", Json::string("verified")),
            ("logical_sha256", Json::string(&c.inventory.sha256)),
            ("root_cid", Json::string(reference.root.cid().to_text())),
            ("reachable_sha256", Json::string(reference.digest())),
            ("fresh_build", build),
            ("reachable_objects_proxy", proxies.register(sizes)?),
            ("incremental_edit", incremental),
        ]));
        publications.push(Some(published));
    }
    let mut requests = Vec::new();
    for (i, request) in workload.requests.iter().enumerate() {
        cancel::check()?;
        let costs = publications[request.target]
            .as_ref()
            .map(|p| request_cost(p.graph(), request, repeats, proxies))
            .transpose()?;
        requests.push(object([
            ("target_index", Json::uint(i as u64)),
            (
                "checkpoint",
                Json::string(workload.checkpoints[request.target].id),
            ),
            ("operation", Json::string(request.kind())),
            ("verified", Json::Bool(costs.is_some())),
            ("costs", costs.unwrap_or(Json::Null)),
        ]));
    }
    let original = workload
        .checkpoints
        .iter()
        .find(|c| c.id == "original")
        .ok_or("missing original")?;
    if let Some(plan) = plan {
        drop(publications);
        drop(control);
        let probes = plan.measure(&requests, proxies, original.inventory.bytes)?;
        results.insert("fsx19".into(), probes);
    }
    results.extend([
        ("history_independent".into(), Json::Bool(true)),
        ("control_sha256".into(), Json::string(control_sha256)),
        ("control_setup".into(), setup.json()),
        ("checkpoints".into(), Json::Array(checkpoints)),
        ("requests".into(), Json::Array(requests)),
        (
            "original_input_io".into(),
            disk::input(&original.image, repeats)?,
        ),
    ]);
    Ok(Json::Object(results))
}
