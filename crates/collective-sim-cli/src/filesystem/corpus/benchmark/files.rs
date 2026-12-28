//! Repeat the real writers separately from corpus generation, the independent
//! history gate and answer checks. Reopen the retained citations after editing.

use collective_fs::draft::reader::Reader;
use collective_object::Cid;
use collective_storage::LocalStoreError;

use super::super::graph::reader_answer;
use super::super::{Answer, Edit, Image, Origin, Request, ready, trees};
use super::disk::{self, Proxies};
use super::measure::{repeat, time};
use super::{Error, Graph, Json, Profile, Workload, hash, object, require_match, sizes};
use crate::filesystem::DRAFT;

struct Published {
    graph: Graph,
    tree: Option<trees::Writer>,
}

impl Published {
    fn import(profile: Profile, image: &Image) -> Result<Self, Error> {
        let (graph, tree) = match profile {
            Profile::Sizes(..) => (profile.import(image.entries())?, None),
            Profile::Trees(grouping) => {
                let (graph, state) = trees::Writer::import(grouping, image)?;
                (graph, Some(state))
            }
            _ => return Err("not a benchmark file policy".into()),
        };
        Ok(Self { graph, tree })
    }

    fn edit(&self, edit: Edit) -> Result<Self, Error> {
        let (graph, tree) = match &self.tree {
            None => (ready(sizes::publish(&self.graph, edit))?.0, None),
            Some(state) => {
                let (graph, next) = state.edit(edit)?;
                (graph, Some(next))
            }
        };
        Ok(Self { graph, tree })
    }
}

async fn read(graph: &Graph, request: &Request) -> Result<(Answer, Vec<Cid>), Error> {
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
) -> Result<Json, Error> {
    let (control, setup) = time(|| match profile {
        Profile::Sizes(..) => ready(sizes::evaluate(profile, workload)),
        Profile::Trees(grouping) => ready(trees::evaluate(workload, [grouping]))?
            .pop()
            .ok_or_else(|| "missing tree control".into()),
        _ => Err("missing file control".into()),
    })?;
    if !control.report.passed {
        return Err(control.report.summary.into());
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
        let Some(reference) = &control.graphs[i] else {
            checkpoints.push(rows[i].clone());
            publications.push(None);
            continue;
        };
        let check = |p: &Published| require_match(reference, &p.graph);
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
                    .filter(|(cid, _)| !old.graph.objects.contains_key(*cid))
                    .map(|(_, raw)| raw.len())
                    .collect();
                let bytes = delta.iter().sum::<usize>() as u64;
                let (result, costs) =
                    repeat(repeats, "new_object_bytes", bytes, || old.edit(edit), check)?;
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
        let costs = publications[request.target]
            .as_ref()
            .map(|p| request_cost(&p.graph, request, repeats, proxies))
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
    let original = workload.checkpoints.first().ok_or("missing original")?;
    Ok(object([
        ("history_independent", Json::Bool(true)),
        ("control_sha256", Json::string(hash(&control.report.json)?)),
        ("control_setup", setup.json()),
        ("checkpoints", Json::Array(checkpoints)),
        ("requests", Json::Array(requests)),
        ("original_input_io", disk::input(&original.image, repeats)?),
    ]))
}
